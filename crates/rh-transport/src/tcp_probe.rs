//! 跨平台 TCP 内核健康探针抽象与 Linux `TCP_INFO` 实现。
//!
//! - 非 Linux 平台（Windows / macOS）不引入任何 `std::os::fd` / `libc` 依赖，
//!   `try_capture_tcp_probe` 恒返回 `None`；
//! - Linux 平台经 `F_DUPFD_CLOEXEC` 复制底层 TCP socket 的只读探针 fd，
//!   由 [`YamuxMultiplexer`](crate::mux::YamuxMultiplexer) 的关停路径与收发
//!   driver 退出守卫同步关闭，绝不推迟内核 TCP FIN。

use std::sync::Arc;

/// 单次底层 TCP 内核状态采样快照（跨平台无 OS 依赖）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TcpInfoSnapshot {
    /// 平滑往返时延（微秒，Linux `tcpi_rtt`）。
    pub rtt_us: u32,
    /// 最小观测往返时延（微秒，Linux 4.6+ `tcpi_min_rtt`；不可用时为 0）。
    pub min_rtt_us: u32,
    /// 当前连续 RTO 重传退避次数（Linux `tcpi_retransmits`，>0 即正在卡死重传）。
    pub retransmits: u8,
    /// 当前 RTO 指数退避阶数（Linux `tcpi_backoff`）。
    pub backoff: u8,
    /// 累计重传段数（Linux `tcpi_total_retrans`）。
    pub total_retrans: u32,
    /// 累计发送数据段数：优先取 Linux 4.6+ `tcpi_data_segs_out`（避免纯 ACK
    /// 稀释重传率），旧内核返回长度不足时回退至 `tcpi_segs_out`。
    pub data_segs_out: u32,
    /// 在途未确认段数（Linux `tcpi_unacked`）。
    pub unacked: u32,
    /// 内核判定丢失段数（Linux `tcpi_lost`）。
    pub lost: u32,
    /// TCP 连接状态（Linux `tcpi_state`，`TCP_ESTABLISHED == 1`；未知为 0）。
    pub state: u8,
}

/// 跨平台 TCP 健康数据源抽象（Linux 生产走 `TcpProbeSlot`，测试可注入 Mock）。
pub trait TcpHealthSource: Send + Sync {
    /// 读取当前 TCP 健康快照；探针已关闭或读取失败返回 `None`。
    fn snapshot(&self) -> Option<TcpInfoSnapshot>;

    /// 立即释放底层探针资源（幂等；Linux 上关闭 dup fd，杜绝拖延 FIN）。
    fn close(&self) {}
}

/// 单个载体的 1s 健康评分状态机（R2.1 纯数据结构，全平台编译与单测）。
#[derive(Clone, Debug, Default)]
pub struct CarrierHealthState {
    /// 上一拍快照；首拍为 `None`，此时仅评估绝对指标（RTO/状态/相对 RTT），
    /// 不拿历史累计 `total_retrans / data_segs_out` 当作单秒增量。
    pub prev: Option<TcpInfoSnapshot>,
    /// 平滑后的当前惩罚档位（`0..=3`）。
    pub penalty: u8,
    /// 连续低档冷却拍数。
    pub cool_streak: u8,
    /// 连续 `penalty >= 2` 拍数（Degraded 轮换触发计数）。
    pub degraded_streak: u32,
    /// 连续 `penalty >= 3` 拍数（Emergency 轮换与控制黑洞快重连计数）。
    pub emergency_streak: u32,
    /// 连续 `retrans_rate >= 3%` 拍数（M3 弱网扩容信号 B）。
    pub retrans3_streak: u32,
    /// 连续 `retransmits >= 1` 拍数（M3 弱网扩容信号 B）。
    pub rto_streak: u32,
    /// 最近一拍计算出的重传率（仅诊断日志）。
    pub last_retrans_rate: f64,
    /// 最近一拍观测到的 `retransmits`。
    pub last_retransmits: u8,
    /// 是否已输出过劣化告警（用于在恢复到 `0` 时精确输出一次恢复日志，支持 `2 -> 1 -> 0` 路径）。
    pub warned_degraded: bool,
}

/// 单拍 `evaluate_carrier_health` 评估输出。
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HealthEvalOutcome {
    pub prev_penalty: u8,
    pub penalty: u8,
    pub raw_penalty: u8,
    pub retrans_rate: f64,
    pub should_log_degraded: bool,
    pub should_log_recovered: bool,
}

/// 判定单次快照是否仍处于严重停滞/紧急黑洞态（用于 `evaluate_carrier_health` 与
/// R2.4 Emergency 60s 恢复复查共享口径）。
#[inline]
pub fn is_snapshot_emergency(cur: &TcpInfoSnapshot) -> bool {
    cur.retransmits >= 3 || cur.backoff >= 2 || (cur.state != 0 && cur.state != 1)
}

/// R2.1 确定性 1s 载体健康评分与平滑转移内核（纯函数，无 IO/时钟/锁）。
///
/// 严格执行确定性 5 行平滑转移表：
/// - `raw > cur`：立即升档，`cool_streak = 0`；
/// - `raw == cur`：维持 `cur`，`cool_streak = 0`；
/// - `raw == 0 && cur > 0`：连续 3 拍降为 `0`；
/// - `raw == 1 && cur >= 2`：连续 2 拍降为 `1`；
/// - `raw == 2 && cur == 3`：连续 2 拍降为 `2`。
pub fn evaluate_carrier_health(
    state: &mut CarrierHealthState,
    cur: TcpInfoSnapshot,
    pool_min_rtt_us: u32,
) -> HealthEvalOutcome {
    let (delta_retrans, delta_segs) = match state.prev {
        Some(prev) => (
            cur.total_retrans.wrapping_sub(prev.total_retrans),
            cur.data_segs_out.wrapping_sub(prev.data_segs_out),
        ),
        None => (0, 0),
    };
    state.prev = Some(cur);

    // 抗噪声门控：1s 内发送数据段 < 20 时不按重传率升档，避免低流量抖动误杀。
    let retrans_rate = if delta_segs >= 20 {
        delta_retrans as f64 / delta_segs as f64
    } else {
        0.0
    };

    // 相对 RTT 劣化阈值：高于池内最小 RTT 的 max(2.5x, +40ms)。
    let rtt_degraded = pool_min_rtt_us > 0 && {
        let min_rtt = pool_min_rtt_us as u64;
        let threshold = (min_rtt * 5 / 2).max(min_rtt + 40_000);
        (cur.rtt_us as u64) > threshold
    };

    let raw_penalty = if is_snapshot_emergency(&cur) {
        3
    } else if retrans_rate >= 0.05 || cur.retransmits >= 1 || (cur.lost >= 4 && delta_retrans >= 4)
    {
        2
    } else if retrans_rate >= 0.02 || rtt_degraded {
        1
    } else {
        0
    };

    let prev_penalty = state.penalty;
    let (new_penalty, new_cool) = if raw_penalty > prev_penalty {
        (raw_penalty, 0)
    } else if raw_penalty == prev_penalty {
        (prev_penalty, 0)
    } else if raw_penalty == 0 && prev_penalty > 0 {
        if state.cool_streak.saturating_add(1) >= 3 {
            (0, 0)
        } else {
            (prev_penalty, state.cool_streak.saturating_add(1))
        }
    } else if raw_penalty == 1 && prev_penalty >= 2 {
        if state.cool_streak.saturating_add(1) >= 2 {
            (1, 0)
        } else {
            (prev_penalty, state.cool_streak.saturating_add(1))
        }
    } else {
        // 唯一剩余分支：raw_penalty == 2 && prev_penalty == 3
        if state.cool_streak.saturating_add(1) >= 2 {
            (2, 0)
        } else {
            (3, state.cool_streak.saturating_add(1))
        }
    };

    state.penalty = new_penalty;
    state.cool_streak = new_cool;
    state.last_retrans_rate = retrans_rate;
    state.last_retransmits = cur.retransmits;

    state.degraded_streak = if new_penalty >= 2 {
        state.degraded_streak.saturating_add(1)
    } else {
        0
    };
    state.emergency_streak = if new_penalty >= 3 {
        state.emergency_streak.saturating_add(1)
    } else {
        0
    };
    state.retrans3_streak = if retrans_rate >= 0.03 {
        state.retrans3_streak.saturating_add(1)
    } else {
        0
    };
    state.rto_streak = if cur.retransmits >= 1 {
        state.rto_streak.saturating_add(1)
    } else {
        0
    };

    let should_log_degraded = if new_penalty >= 2 && !state.warned_degraded {
        state.warned_degraded = true;
        true
    } else {
        false
    };
    let should_log_recovered = if new_penalty == 0 && state.warned_degraded {
        state.warned_degraded = false;
        true
    } else {
        false
    };

    HealthEvalOutcome {
        prev_penalty,
        penalty: new_penalty,
        raw_penalty,
        retrans_rate,
        should_log_degraded,
        should_log_recovered,
    }
}

/// Linux 只读 `TCP_INFO` 探针槽：持有底层 TCP socket 的 `OwnedFd` 副本，
/// 在载体 `shutdown()` / driver 退出时立即 `take()` 关闭，绝不推迟内核 FIN。
#[cfg(target_os = "linux")]
pub struct TcpProbeSlot {
    fd: std::sync::Mutex<Option<std::os::fd::OwnedFd>>,
}

#[cfg(target_os = "linux")]
impl TcpProbeSlot {
    /// 从已建立的 `TcpStream` 复制只读探针 fd（`F_DUPFD_CLOEXEC`）。
    /// 复制失败返回 `None`，调用方静默降级为无探针模式。
    pub fn from_tcp(stream: &tokio::net::TcpStream) -> Option<Arc<Self>> {
        use std::os::fd::AsFd as _;
        let owned = stream.as_fd().try_clone_to_owned().ok()?;
        Some(Arc::new(Self {
            fd: std::sync::Mutex::new(Some(owned)),
        }))
    }
}

#[cfg(target_os = "linux")]
impl TcpHealthSource for TcpProbeSlot {
    fn snapshot(&self) -> Option<TcpInfoSnapshot> {
        let guard = self.fd.lock().unwrap_or_else(|e| e.into_inner());
        let fd = guard.as_ref()?;
        read_linux_tcp_info(fd)
    }

    fn close(&self) {
        let _ = self.fd.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

/// 在已持锁保护的 `OwnedFd` 上执行 `getsockopt(IPPROTO_TCP, TCP_INFO)`。
///
/// 兼容 glibc 与 musl `libc::tcp_info` 以及不同版本 Linux 内核：
/// - 使用 `MaybeUninit::<libc::tcp_info>::zeroed()` 零初始化，避免短返回留脏内存；
/// - 逐字段使用 `core::mem::offset_of! + size_of <= len` 判定内核实际写入范围；
/// - 至少需覆盖至 `tcpi_total_retrans` 才视为有效快照；
/// - 优先读取 `tcpi_data_segs_out`，不足时回退 `tcpi_segs_out`。
#[cfg(target_os = "linux")]
fn read_linux_tcp_info(fd: &std::os::fd::OwnedFd) -> Option<TcpInfoSnapshot> {
    use std::mem::{offset_of, size_of, MaybeUninit};
    use std::os::fd::AsRawFd as _;

    let mut raw = MaybeUninit::<libc::tcp_info>::zeroed();
    let mut len = size_of::<libc::tcp_info>() as libc::socklen_t;
    // SAFETY: `fd` 在调用方持锁期间有效且未关闭；`raw` 已零初始化，
    // 传入长度 `len` 严格等于 `size_of::<libc::tcp_info>()`。
    let rc = unsafe {
        libc::getsockopt(
            fd.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            raw.as_mut_ptr().cast(),
            &mut len,
        )
    };
    if rc != 0 {
        return None;
    }
    let written = len as usize;
    let min_required = offset_of!(libc::tcp_info, tcpi_total_retrans) + size_of::<u32>();
    if written < min_required {
        return None;
    }
    // SAFETY: `raw` 已预先全零初始化，`getsockopt` 成功写回了前 `written` 字节，
    // `libc::tcp_info` 全为整数标量字段，零位模式对所有字段均合法。
    let info = unsafe { raw.assume_init() };

    let has_data_segs =
        offset_of!(libc::tcp_info, tcpi_data_segs_out) + size_of::<u32>() <= written;
    let has_segs_out = offset_of!(libc::tcp_info, tcpi_segs_out) + size_of::<u32>() <= written;
    let data_segs_out = if has_data_segs {
        info.tcpi_data_segs_out
    } else if has_segs_out {
        info.tcpi_segs_out
    } else {
        0
    };
    let has_min_rtt = offset_of!(libc::tcp_info, tcpi_min_rtt) + size_of::<u32>() <= written;
    let min_rtt_us = if has_min_rtt { info.tcpi_min_rtt } else { 0 };

    Some(TcpInfoSnapshot {
        rtt_us: info.tcpi_rtt,
        min_rtt_us,
        retransmits: info.tcpi_retransmits,
        backoff: info.tcpi_backoff,
        total_retrans: info.tcpi_total_retrans,
        data_segs_out,
        unacked: info.tcpi_unacked,
        lost: info.tcpi_lost,
        state: info.tcpi_state,
    })
}

/// 捕获底层 TCP socket 的只读健康探针（仅 Linux 生效；非 Linux 恒返回 `None`）。
#[cfg(target_os = "linux")]
pub fn try_capture_tcp_probe(stream: &tokio::net::TcpStream) -> Option<Arc<dyn TcpHealthSource>> {
    TcpProbeSlot::from_tcp(stream).map(|s| s as Arc<dyn TcpHealthSource>)
}

/// 非 Linux 平台无操作（守住 Windows MSVC / macOS 编译门禁）。
#[cfg(not(target_os = "linux"))]
pub fn try_capture_tcp_probe(_stream: &tokio::net::TcpStream) -> Option<Arc<dyn TcpHealthSource>> {
    None
}

#[cfg(all(test, target_os = "linux"))]
mod linux_tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn tcp_probe_slot_reads_established_loopback_and_closes_cleanly() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (mut srv, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            srv.read_exact(&mut buf).await.unwrap();
            srv.write_all(&buf).await.unwrap();
            srv
        });

        let mut cli = tokio::net::TcpStream::connect(addr).await.unwrap();
        let probe = try_capture_tcp_probe(&cli).expect("linux tcp probe must succeed");

        let payload = [0xABu8; 1024];
        cli.write_all(&payload).await.unwrap();
        let mut echo = [0u8; 1024];
        cli.read_exact(&mut echo).await.unwrap();
        assert_eq!(echo, payload);

        let snap = probe.snapshot().expect("snapshot must succeed");
        assert_eq!(
            snap.state, 1,
            "expected TCP_ESTABLISHED (1), got {:?}",
            snap
        );
        assert!(snap.rtt_us > 0, "expected rtt_us > 0, got {:?}", snap);
        assert!(
            snap.data_segs_out > 0,
            "expected data_segs_out > 0, got {:?}",
            snap
        );

        probe.close();
        assert!(probe.snapshot().is_none(), "closed probe must return None");
        let _srv = server_task.await.unwrap();
    }
}

#[cfg(test)]
mod health_eval_tests {
    use super::*;

    fn base_snap(rtt_us: u32, total_retrans: u32, data_segs_out: u32) -> TcpInfoSnapshot {
        TcpInfoSnapshot {
            rtt_us,
            min_rtt_us: rtt_us,
            retransmits: 0,
            backoff: 0,
            total_retrans,
            data_segs_out,
            unacked: 0,
            lost: 0,
            state: 1,
        }
    }

    /// R2.1:完整验证 5 行确定性平滑转移表(即时升档、同档清零 cool_streak、
    /// `raw=0` 连续 3 拍降为 0、`raw=1` 对 `cur>=2` 连续 2 拍降为 1、`raw=2` 对 `cur=3` 连续 2 拍降为 2)
    /// 以及日志边缘降噪(仅跃升至 >=2 与恢复到 0 时触发)。
    #[test]
    fn r2_1_deterministic_5_row_smoothing_table_and_log_edges() {
        let mut st = CarrierHealthState::default();
        // 基线初始化
        let o0 = evaluate_carrier_health(&mut st, base_snap(10_000, 0, 100), 10_000);
        assert_eq!(o0.penalty, 0);
        assert!(!o0.should_log_degraded && !o0.should_log_recovered);

        // Row 1: raw > cur 立即升档到 3 (retransmits >= 3), 触发劣化日志
        let mut s_em = base_snap(10_000, 3, 200);
        s_em.retransmits = 3;
        let o1 = evaluate_carrier_health(&mut st, s_em, 10_000);
        assert_eq!(o1.raw_penalty, 3);
        assert_eq!(o1.penalty, 3);
        assert_eq!(st.cool_streak, 0);
        assert_eq!(st.emergency_streak, 1);
        assert_eq!(st.degraded_streak, 1);
        assert!(o1.should_log_degraded);
        assert!(!o1.should_log_recovered);

        // Row 2: raw == cur 维持 3, 不重复打劣化日志, cool_streak 归零
        let o2 = evaluate_carrier_health(&mut st, s_em, 10_000);
        assert_eq!(o2.penalty, 3);
        assert_eq!(st.cool_streak, 0);
        assert_eq!(st.emergency_streak, 2);
        assert!(!o2.should_log_degraded);

        // Row 5: raw == 2 && cur == 3 → 需连续 2 拍降为 2
        let mut s_p2 = base_snap(10_000, 3, 200);
        s_p2.retransmits = 1;
        let o3 = evaluate_carrier_health(&mut st, s_p2, 10_000);
        assert_eq!(o3.raw_penalty, 2);
        assert_eq!(o3.penalty, 3);
        assert_eq!(st.cool_streak, 1);
        let o4 = evaluate_carrier_health(&mut st, s_p2, 10_000);
        assert_eq!(o4.penalty, 2);
        assert_eq!(st.cool_streak, 0);
        assert_eq!(st.emergency_streak, 0);
        assert!(st.degraded_streak >= 4);

        // Row 4: raw == 1 && cur >= 2 → 需连续 2 拍降为 1
        // (用相对 RTT 触发 raw=1: 100ms > max(25ms, 50ms))
        let s_p1 = base_snap(100_000, 3, 200);
        let o5 = evaluate_carrier_health(&mut st, s_p1, 10_000);
        assert_eq!(o5.raw_penalty, 1);
        assert_eq!(o5.penalty, 2);
        assert_eq!(st.cool_streak, 1);
        let o6 = evaluate_carrier_health(&mut st, s_p1, 10_000);
        assert_eq!(o6.penalty, 1);
        assert_eq!(st.cool_streak, 0);
        assert_eq!(st.degraded_streak, 0);
        assert!(!o6.should_log_recovered, "尚未恢复至 0 时不应打恢复日志");

        // Row 3: raw == 0 && cur > 0 → 需连续 3 拍降为 0, 且跨越 2->1->0 仍能精确触发一次恢复日志
        let s_ok = base_snap(10_000, 3, 200);
        assert_eq!(evaluate_carrier_health(&mut st, s_ok, 10_000).penalty, 1);
        assert_eq!(st.cool_streak, 1);
        assert_eq!(evaluate_carrier_health(&mut st, s_ok, 10_000).penalty, 1);
        assert_eq!(st.cool_streak, 2);
        let o_rec = evaluate_carrier_health(&mut st, s_ok, 10_000);
        assert_eq!(o_rec.penalty, 0);
        assert_eq!(st.cool_streak, 0);
        assert!(o_rec.should_log_recovered);
        // 下一拍保持 0 不再重复打恢复日志
        let o_rec2 = evaluate_carrier_health(&mut st, s_ok, 10_000);
        assert!(!o_rec2.should_log_recovered);
    }

    /// R2.1:`< 20 segs` 抗噪声、`2% / 3% / 5%` 重传率档位与 `data_segs_out` 分母不被纯 ACK 稀释。
    #[test]
    fn r2_1_noise_guard_and_retrans_rate_thresholds() {
        let mut st = CarrierHealthState::default();
        evaluate_carrier_health(&mut st, base_snap(20_000, 10, 100), 20_000);

        // 1) delta_segs = 19 (< 20): 即使 5/19 = 26% 重传率也被抗噪声门控忽略
        let o_low = evaluate_carrier_health(&mut st, base_snap(20_000, 15, 119), 20_000);
        assert_eq!(o_low.raw_penalty, 0);
        assert_eq!(o_low.retrans_rate, 0.0);

        // 2) delta_segs = 100, delta_retrans = 2 (2.0%) → raw=1, retrans3_streak=0
        let o_2pct = evaluate_carrier_health(&mut st, base_snap(20_000, 17, 219), 20_000);
        assert_eq!(o_2pct.raw_penalty, 1);
        assert_eq!(st.retrans3_streak, 0);

        // 3) delta_segs = 100, delta_retrans = 3 (3.0%) → raw=1, retrans3_streak=1
        let o_3pct = evaluate_carrier_health(&mut st, base_snap(20_000, 20, 319), 20_000);
        assert_eq!(o_3pct.raw_penalty, 1);
        assert_eq!(st.retrans3_streak, 1);

        // 4) delta_segs = 100, delta_retrans = 5 (5.0%) → raw=2, retrans3_streak=2
        let o_5pct = evaluate_carrier_health(&mut st, base_snap(20_000, 25, 419), 20_000);
        assert_eq!(o_5pct.raw_penalty, 2);
        assert_eq!(o_5pct.penalty, 2);
        assert_eq!(st.retrans3_streak, 2);

        // 5) 非 TCP_ESTABLISHED 状态(如 CLOSE_WAIT=8)直接 raw=3
        let mut s_closed = base_snap(20_000, 25, 419);
        s_closed.state = 8;
        let o_st = evaluate_carrier_health(&mut st, s_closed, 20_000);
        assert_eq!(o_st.raw_penalty, 3);
        assert_eq!(o_st.penalty, 3);
    }

    /// R2.1:相对 RTT 区分单载体异常与全池集体涨延迟。
    #[test]
    fn r2_1_relative_rtt_distinguishes_single_carrier_spike_from_pool_wide_rise() {
        // 全池集体涨延迟(全部载体 120ms, pool_min_rtt_us = 120_000): 自身 120ms 不应误判劣化
        let mut st_pool = CarrierHealthState::default();
        let o_all = evaluate_carrier_health(&mut st_pool, base_snap(120_000, 0, 50), 120_000);
        assert_eq!(o_all.raw_penalty, 0);

        // 单载体暴涨(pool_min=20ms, 阈值=max(50ms, 60ms)=60ms): 55ms 正常, 65ms 判 raw=1
        let mut st_one = CarrierHealthState::default();
        assert_eq!(
            evaluate_carrier_health(&mut st_one, base_snap(55_000, 0, 50), 20_000).raw_penalty,
            0
        );
        assert_eq!(
            evaluate_carrier_health(&mut st_one, base_snap(65_000, 0, 50), 20_000).raw_penalty,
            1
        );
    }
}
