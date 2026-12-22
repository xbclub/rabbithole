//! 数据面:TCP 转发(池/取一补一/自包含指派)与 UDP 通道(服务端负责制)。
//! vhost http/https/tcpmux 与 visitor 中继复用 get_channel + assign 指派。

use crate::session::{RequestPurpose, Session};
use crate::state::{AppState, ProxyRuntime};
use rh_core::ratelimit::TokenBucket;
use rh_protocol::message::{ChannelEntity, StartForward};
use rh_protocol::{forward_flags, FrameType, ProxySpec};
use rh_transport::{compress_stream, BoxedIo};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tracing::{debug, warn};

// ---------------- 绑定 ----------------

pub async fn bind_tcp_listener(
    _state: &Arc<AppState>,
    spec: &ProxySpec,
    bind_ip: std::net::IpAddr,
) -> std::io::Result<TcpListener> {
    let addr = SocketAddr::new(bind_ip, spec.bind_port);
    rh_transport::bind_tcp_listener_addr(addr, rh_transport::DEFAULT_TCP_LISTEN_BACKLOG)
}

pub async fn bind_udp_socket(
    _state: &Arc<AppState>,
    spec: &ProxySpec,
    bind_ip: std::net::IpAddr,
) -> std::io::Result<Arc<UdpSocket>> {
    let addr = SocketAddr::new(bind_ip, spec.bind_port);
    let std_sock = std::net::UdpSocket::bind(addr)?;
    std_sock.set_nonblocking(true)?;
    Ok(Arc::new(UdpSocket::from_std(std_sock)?))
}

pub async fn close_proxy_channels(rt: &Arc<ProxyRuntime>) {
    // 池与通道由取消/关闭级联;此处显式清空 TCP 池与 HTTP 上游空闲连接池。
    if let Some(p) = rt.pool.get() {
        p.clear_ready();
    }
    rt.http_upstream.clear();
    // ★A2:UDP 通道 sender **不置 None**。
    //
    // 置 None 会让 udp_serve_loop 的 `new_rx.recv()` 立刻返回 None,泵直接
    // return;而泵只在 spawn_runtime / bind_error_retry 时启动,客户端重连
    // 不会重建运行时 —— 于是重连后 UDP 规则永久收不到包(且 udp_on_channel
    // 见 None 时**静默丢流**,线上完全没有痕迹)。
    //
    // 正确语义:泵的生死与**规则运行态**(rule_cancel)绑定,与会话在线解耦。
    // 队列里可能残留旧会话的通道(对端已失效),但那由 pump 首帧读写失败
    // 自然淘汰,不需要在这里主动清空 —— 主动清空反而会丢掉刚抵达的新通道。
    //
    // 注意:这里刻意只做"什么都不改"。字段保留 Some(sender),泵继续等下一个。
}

// ---------------- TCP 池 ----------------

/// 执行已原子预占的 `n` 条补池签发;任一条签发失败时把剩余未签发的 `(n - i)` 名额一次归还。
async fn issue_refill_batch(
    state: &Arc<AppState>,
    sess: &Arc<Session>,
    proxy_id: u64,
    pool: &Arc<crate::state::TcpPool>,
    n: u64,
) {
    for i in 0..n {
        let pool_for_expire = pool.clone();
        let hook: Box<dyn FnOnce() + Send> = Box::new(move || {
            pool_for_expire.release_inflight(1);
        });
        match state
            .issue_create_channel_with(
                sess,
                ChannelEntity::Proxy { proxy_id },
                RequestPurpose::TcpPool { proxy_id },
                Some(hook),
            )
            .await
        {
            Some(_rid) => {}
            None => {
                // 归还本条及之后所有已预占但未签发的名额
                pool.release_inflight(n - i);
                break;
            }
        }
    }
}

/// 池水位维持(取一补一):原子预占差额后签发 CREATE,杜绝并发 TOCTOU 超额签发。
pub async fn tcp_refill(state: &Arc<AppState>, sess: &Arc<Session>, rt: &Arc<ProxyRuntime>) {
    let Some(pool) = rt.pool.get().cloned() else {
        return;
    };
    let n = pool.reserve_refill(sess.epoch);
    if n == 0 {
        return;
    }
    issue_refill_batch(state, sess, rt.id, &pool, n).await;
}

/// 数据通道抵达:在锁内校验 epoch、减 inflight 并 FIFO 顺延交付存活等待者,否则入池。
pub async fn tcp_on_channel(
    state: &Arc<AppState>,
    sess: &Arc<Session>,
    proxy_id: u64,
    request_id: u64,
    carrier_id: u64,
    stream: BoxedIo,
) {
    let Some(rt) = state.proxies.get(proxy_id) else {
        return;
    };
    let Some(pool) = rt.pool.get().cloned() else {
        return;
    };
    let (accepted, dead_filtered) =
        pool.deliver_or_push_counted(sess.epoch, request_id, carrier_id, stream);
    if dead_filtered > 0 {
        state.metrics.count_tcp_pool_dead_filtered(dead_filtered);
    }
    if !accepted {
        return; // 旧会话晚到的通道:已在锁内拒绝并锁外关闭
    }
    // 取一补一(仅水位不足且抢到预占名额时才签发)
    if pool.needs_refill() {
        let n = pool.reserve_refill(sess.epoch);
        if n > 0 {
            issue_refill_batch(state, sess, rt.id, &pool, n).await;
        }
    }
}

/// 获取一条到客户端的数据通道(≤ pool_wait_timeout)。
pub async fn get_channel(state: &Arc<AppState>, rt: &Arc<ProxyRuntime>) -> Option<BoxedIo> {
    let wait_ms = state.pool_wait_timeout_ms.load(Ordering::Relaxed);
    get_channel_with_timeout(state, rt, wait_ms).await
}

/// 取消安全的 `TcpPool` 等待者 RAII 守卫:
/// 防止外层 future 被取消时遗漏 `remove_waiter(waiter_id)` 或未签发前的 `release_inflight(1)`。
struct PoolWaiterGuard {
    pool: Arc<crate::state::TcpPool>,
    waiter_id: u64,
    release_inflight: bool,
    armed: bool,
}

impl Drop for PoolWaiterGuard {
    fn drop(&mut self) {
        if self.armed {
            if self.release_inflight {
                self.pool.release_inflight(1);
            }
            self.pool.remove_waiter(self.waiter_id);
        }
    }
}

async fn get_channel_with_timeout(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    wait_ms: u64,
) -> Option<BoxedIo> {
    let sess = state.sessions.get(&rt.client_id)?;
    let pool = rt.pool.get()?.clone();
    // 同一同步临界区内完成 epoch 认领 + 「取就绪通道 或 原子登记 waiter 并 inflight += 1」。
    let (pop_res, dead_filtered) = pool.pop_ready_or_wait_counted(sess.epoch);
    if dead_filtered > 0 {
        state.metrics.count_tcp_pool_dead_filtered(dead_filtered);
    }
    let (waiter_id, rx) = match pop_res {
        Ok(s) => {
            // 命中就绪通道立即返回给用户转发;先原子预占补池名额并同步 try_send
            // 零 spawn 入队(99.9% 无阻塞无调度延迟),仅在控制队列满时才 spawn 异步补发。
            if pool.needs_refill() {
                let n = pool.reserve_refill(sess.epoch);
                for i in 0..n {
                    let pool_for_expire = pool.clone();
                    let hook: Box<dyn FnOnce() + Send> = Box::new(move || {
                        pool_for_expire.release_inflight(1);
                    });
                    match state.try_issue_create_channel_with(
                        &sess,
                        ChannelEntity::Proxy { proxy_id: rt.id },
                        RequestPurpose::TcpPool { proxy_id: rt.id },
                        Some(hook),
                    ) {
                        Ok(_rid) => {}
                        Err(true) => {
                            // 队列满:当前及剩余名额(n - i)一并转交异步补发,无悬空 pending
                            let rem = n - i;
                            let st = state.clone();
                            let se = sess.clone();
                            let pid = rt.id;
                            let pl = pool.clone();
                            tokio::spawn(async move {
                                issue_refill_batch(&st, &se, pid, &pl, rem).await;
                            });
                            break;
                        }
                        Err(false) => {
                            pool.release_inflight(n - i);
                            break;
                        }
                    }
                }
            }
            return Some(s);
        }
        Err(w) => w,
    };
    let mut guard = PoolWaiterGuard {
        pool: pool.clone(),
        waiter_id,
        release_inflight: true,
        armed: true,
    };
    // 签发。R5:等待路径必须带过期回收钩子(inflight 已在 pop_ready_or_wait 锁内预增)。
    let pool_for_expire = pool.clone();
    let wid_for_expire = waiter_id;
    let hook: Box<dyn FnOnce() + Send> = Box::new(move || {
        pool_for_expire.release_inflight(1);
        pool_for_expire.remove_waiter(wid_for_expire);
    });
    let issued = state
        .issue_create_channel_with(
            &sess,
            ChannelEntity::Proxy { proxy_id: rt.id },
            RequestPurpose::TcpPool { proxy_id: rt.id },
            Some(hook),
        )
        .await
        .is_some();
    if !issued {
        // Drop(guard) 统一回收 inflight 与 waiter_id
        return None;
    }
    // 签发成功后 inflight 所有权移交给 pending_requests 过期钩子;守卫仍负责在取消/超时时清理 waiter_id
    guard.release_inflight = false;
    // 若刚才过滤掉了全部死预热流导致池空,并行异步补齐剩余 `pool.size - 1` 槽位,
    // 避免轮换后预热池退化为逐条串行回填(R1.2)。
    if pool.size > 1 && pool.needs_refill() {
        let extra = pool.reserve_refill(sess.epoch);
        if extra > 0 {
            let st = state.clone();
            let se = sess.clone();
            let pid = rt.id;
            let pl = pool.clone();
            tokio::spawn(async move {
                issue_refill_batch(&st, &se, pid, &pl, extra).await;
            });
        }
    }
    match tokio::time::timeout(Duration::from_millis(wait_ms), rx).await {
        Ok(Ok(s)) => {
            guard.armed = false;
            Some(s)
        }
        _ => None,
    }
}

/// R1.2:共享的数据通道获取 + `START_FORWARD` 指派(含首次写失败时 ≤2s 限时单次重试)。
/// 统一覆盖 `assign_forward` 与 `vhost.rs` 全部 4 处转发入口,闭合载体轮换/掉线瞬间
/// 弹出死流的微秒级竞态窗口,同时防止离线时把等待超时翻倍到 20s。
pub async fn acquire_assigned_channel(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    initial_channel: Option<BoxedIo>,
    payload: &[u8],
) -> Option<BoxedIo> {
    let mut channel = match initial_channel {
        Some(ch) => ch,
        None => get_channel(state, rt).await?,
    };
    if rh_protocol::write_frame(&mut channel, FrameType::START_FORWARD, payload)
        .await
        .is_ok()
    {
        return Some(channel);
    }
    // 立即释放死通道(归还 QuotaIo 占用)再重试一次,超时上限钳至 min(2s, pool_wait_timeout_ms)
    drop(channel);
    let retry_ms = state
        .pool_wait_timeout_ms
        .load(Ordering::Relaxed)
        .clamp(1, 2_000);
    let Some(mut retry_ch) = get_channel_with_timeout(state, rt, retry_ms).await else {
        state.metrics.count_start_forward_retry(false);
        return None;
    };
    if rh_protocol::write_frame(&mut retry_ch, FrameType::START_FORWARD, payload)
        .await
        .is_ok()
    {
        state.metrics.count_start_forward_retry(true);
        Some(retry_ch)
    } else {
        state.metrics.count_start_forward_retry(false);
        None
    }
}

/// START_FORWARD 指派(数据连接最后一帧)+ 桥接到用户连接。
/// 半关闭:双向独立复制。
pub async fn assign_forward(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    channel: BoxedIo,
    user: BoxedIo,
    user_src: &str,
) {
    let spec = rt.spec.read().await.clone();
    let target_host = spec.target_host.clone();
    let target_port = spec.target_port;
    let mut flags: u8 = 0;
    if spec.transport.use_compression {
        flags |= forward_flags::COMPRESSED;
    }
    let fwd = StartForward {
        proxy_id: rt.id,
        user_src: user_src.to_string(),
        target_host,
        target_port,
        flags,
        proxy_proto: conv_proxy_proto(spec.transport.proxy_proto),
        proxy_name: spec.name.clone(),
        xtcp_auth: String::new(),
    };
    let payload = match serde_json::to_vec(&fwd) {
        Ok(p) => p,
        Err(e) => {
            // G5 1/N 归因:此前零留痕(实践中仅 OOM 级,计数求全)
            state.metrics.count_session_failure("start_forward_encode");
            debug!(proxy = rt.id, user_src = %user_src, error = %e, "session failed: encode START_FORWARD");
            return;
        }
    };
    let Some(channel) = acquire_assigned_channel(state, rt, Some(channel), &payload).await else {
        // G5 1/N 归因:死通道指派及单次重试均失败
        state.metrics.count_session_failure("start_forward_write");
        debug!(proxy = rt.id, user_src = %user_src, "session failed: START_FORWARD write (dead channel after retry)");
        return;
    };
    // B1:剥 QuotaIo 壳(route_data_stream 包装;仅 TcpPool→assign_forward
    // 路径)。零拷贝资格判定需要具体类型;限额占用随 quota_guard 存活至
    // 转发结束,与 QuotaIo::Drop 等价,不得提前释放。
    let (channel, quota_guard) = crate::control::QuotaIo::peel(channel);
    let _quota_guard = quota_guard; // 存活至本函数(转发)结束

    // 注:此绑定不可 mut —— chunk 快路径的回落(channel = fallback)已随
    // try_chunk_relay 抽出,函数体内无再赋值;留 mut 会撞 -D warnings。
    let channel: BoxedIo = if spec.transport.use_compression {
        compress_stream(channel).await
    } else {
        channel
    };
    // 规则级 + 客户端级限速桶装配(主路径与次级 relay_user_channel 共用)
    let (bucket, client_bucket) = relay_buckets(state, rt, &spec);
    // Y1 chunk 快路径(gate:非压缩且 relay_mode != copy,B7 的 copy 对照
    // 语义)。主路径不含 kill-switch,保持现状行为;内核见 try_chunk_relay。
    let (user, channel) = if !spec.transport.use_compression && state.cfg.relay_mode != "copy" {
        match try_chunk_relay(state, rt, user, channel, &bucket, &client_bucket).await {
            Ok(()) => return,
            Err(fb) => fb,
        }
    } else {
        (user, channel)
    };
    // 零拷贝快路径:两端裸 TCP(裸模式明文载体)时走内核 splice。
    // 计量/限速/半关闭语义与下方用户态路径一致;资源不可用则原样回落。
    #[cfg(target_os = "linux")]
    {
        if state.cfg.relay_mode != "copy" && !spec.transport.use_compression {
            let user_tcp = user
                .as_any()
                .downcast_ref::<CountedUserIo<tokio::net::TcpStream>>()
                .map(|w| w.inner_ref());
            // QuotaIo 已在上方 :308 无条件剥壳,这里不会再出现(修前还有一个
            // 恒 None 的 QuotaIo downcast 分支,与实际时序矛盾)。
            // mux_steal_or_rewrap 回落时会把残留字节回包成 PrependedIo,
            // 该包装不匹配裸 TCP 判定,自然回落 copy(尚有 prefix 的流不得
            // 走 splice)。
            let chan_tcp = rh_transport::splice::plain_tcp(&channel);
            if let (Some(utcp), Some(ctcp)) = (user_tcp, chan_tcp) {
                state.metrics.count_relay_path("splice");
                debug!(proxy = rt.id, "relay path: splice");
                if splice_forward(state, rt, utcp, ctcp, &bucket, &client_bucket)
                    .await
                    .is_ok()
                {
                    return;
                }
            }
        }
    }
    state.metrics.count_relay_path("copy");
    debug!(proxy = rt.id, "relay path: copy");
    copy_relay_pair(
        user,
        channel,
        bucket,
        client_bucket,
        rt.rule_cancel.clone(),
        RelayFailCtx {
            metrics: state.metrics.clone(),
            proxy: rt.id,
            user_src: user_src.to_string(),
        },
    )
    .await;
}

/// 规则级(Server 带宽模式解析,失败告警不静默)+ 客户端级限速桶装配
/// (主路径 assign_forward 与次级 relay_user_channel 共用;自 :345-370 抽出,
/// 行为逐行等价)。
fn relay_buckets(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    spec: &rh_protocol::ProxySpec,
) -> (Option<Arc<TokenBucket>>, Option<Arc<TokenBucket>>) {
    // 带宽限制(server 模式)
    // ★解析失败要告警,不能静默关闭限速(与 rh-client 的 forward.rs 同修)。
    //
    // 修前 `.and_then(parse)` 失败直接得到 None:配置写错时规则级限速
    // **完全不生效**,而运维以为已经限了 —— 没有任何信号。
    let bucket = if matches!(
        spec.transport.bandwidth_mode,
        rh_protocol::BandwidthMode::Server
    ) {
        match spec
            .transport
            .bandwidth_limit
            .as_ref()
            .map(|s| rh_core::BandwidthQuantity::parse(s))
        {
            Some(Some(q)) => Some(Arc::new(TokenBucket::new(q.bytes_per_sec() as f64))),
            Some(None) => {
                tracing::warn!(
                    proxy = rt.id,
                    limit = ?spec.transport.bandwidth_limit,
                    "带宽限速配置无法解析,规则级限速**未生效**(检查 bandwidth_limit 格式)"
                );
                None
            }
            None => None,
        }
    } else {
        None
    };
    // F2 客户端级限速(服务端侧,与规则级限速叠加)
    let client_bucket = rt.usage(state).bucket();
    (bucket, client_bucket)
}

/// Y1 chunk 快路径尝试(主路径 assign_forward 与次级 relay_user_channel
/// 共用内核,自 :377-394 抽出):PrependedIo 剥壳(空 prefix 亦同构走)→
/// mux_steal_or_rewrap → 命中计 relay_path=chunk 并执行 mux_forward_chunked。
/// Ok(())=已走 chunk 完成;Err((user, channel))=未命中(channel 已回包
/// prefix),调用方按各自回落路径继续。B7 gate(!use_compression &&
/// relay_mode != "copy")与 kill-switch 由调用方判定(主路径不含 kill-switch,
/// 保持现状行为;次级含 S6 开关)。
async fn try_chunk_relay(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    user: rh_transport::BoxedIo,
    channel: rh_transport::BoxedIo,
    rule_bucket: &Option<Arc<TokenBucket>>,
    client_bucket: &Option<Arc<TokenBucket>>,
) -> Result<(), (rh_transport::BoxedIo, rh_transport::BoxedIo)> {
    // Y1 零拷贝 mux 中继:通道为 RhMuxStream(mux 模式常态;QuotaIo/
    // PrependedIo 壳已由调用方剥开)时,数据以 Bytes 引用直达帧体/内核,
    // 消除两次中间拷贝。计量经 CountedUserIo 透明进行;限速/取消/半关闭
    // 语义与拷贝路径一致。
    // B7:relay_mode=copy 是同二进制 A/B 开关,同样关闭 chunk 快路径
    //(benchmark README:93 承诺的 copy 对照语义;gate 在调用方)。
    //
    // B1:PrependedIo(同批抵达的残留字节)剥壳——前缀字节是
    // 通道→用户方向的先行数据,注入读半 front 最先交付,
    // 与 PrependedIo 读语义逐字节等价。
    let (prefix, ch) = rh_transport::PrependedIo::peel(channel);
    match mux_steal_or_rewrap(prefix, ch) {
        Ok((b_r, b_w)) => {
            state.metrics.count_relay_path("chunk");
            debug!(proxy = rt.id, "relay path: chunk");
            mux_forward_chunked(state, rt, user, b_r, b_w, rule_bucket, client_bucket).await;
            Ok(())
        }
        // 非 mux / 偷取失败:prefix 已原样回包(见 mux_steal_or_rewrap),
        // 调用方回落各自拷贝/splice 路径——回包后的 PrependedIo 不是裸 TCP,
        // splice 资格判定必然回落 copy,prefix 不经内核 splice 丢失
        Err(fallback) => Err((user, fallback)),
    }
}

/// S6 服务端半:RH_SECONDARY_FASTPATH=0 禁用次级数据面(vhost/visitor)
/// 的 chunk 快路径接线。形态仿 rh-transport lib.rs halfclose_grace 的
/// RH_* env + OnceLock 惯例;默认(未设置)=true,仅 trim 后 =="0" 为 false。
/// OnceLock 进程内只解析一次;真值表由 secondary_fastpath_from_env 纯函数
/// 覆盖(env 不可重置,无法二次驱动)。
pub(crate) fn secondary_fastpath_enabled() -> bool {
    static E: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *E.get_or_init(|| {
        secondary_fastpath_from_env(std::env::var("RH_SECONDARY_FASTPATH").ok().as_deref())
    })
}

/// 纯函数形态供真值表测试(OnceLock 进程内只解析一次,env 不可重置)。
fn secondary_fastpath_from_env(v: Option<&str>) -> bool {
    !v.map(|s| s.trim() == "0").unwrap_or(false)
}

/// 次级数据面快路径接线入口(S1/S2/S3):形态 A「用户计量流 ↔ mux 通道」,
/// 与主路径 assign_forward 同构。命中 → try_chunk_relay chunk 泵(计量经
/// CountedUserIo 透明、限速双桶、规则取消 rule_cancel、count_relay_path 全部
/// 对齐主路径,S4);未命中/禁用 → copy_bidirectional_bounded(现状行为)。
///
/// 【编译期位次护栏】user 位收泛型 CountedUserIo<T>、channel 位收裸通道——
/// 实参互换时(裸通道/计量流对调)在编译期 E0308 失败:双向中继交换实参
/// 数据仍穿透且无任何断言红,位次错误必须靠类型系统拦截(vhost 三接线点
/// 无端到端单测,运行时层无防护可依赖)。
///
/// 通道侧 QuotaIo 壳(route_data_stream 包装;主路径 assign_forward 已剥,
/// 次级路径在此剥)剥壳后 QuotaGuard 保活至本函数返回=转发结束
/// (B1:data_conn_count 不得提前递减)。kill-switch=0 时不计 relay_path
/// (与现状一致)。
pub(crate) async fn relay_user_channel<T: rh_transport::Io + 'static>(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    user: CountedUserIo<T>,
    channel: rh_transport::BoxedIo,
) {
    relay_user_channel_impl_with_spec(
        state,
        rt,
        None,
        Box::new(user) as rh_transport::BoxedIo,
        channel,
        secondary_fastpath_enabled(),
    )
    .await
}

/// 已持有 `Arc<ProxySpec>` 时的次级数据面快路径入口,省去重复读取 `rt.spec` RwLock。
pub(crate) async fn relay_user_channel_with_spec<T: rh_transport::Io + 'static>(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    spec: Arc<rh_protocol::ProxySpec>,
    user: CountedUserIo<T>,
    channel: rh_transport::BoxedIo,
) {
    relay_user_channel_impl_with_spec(
        state,
        rt,
        Some(spec),
        Box::new(user) as rh_transport::BoxedIo,
        channel,
        secondary_fastpath_enabled(),
    )
    .await
}

/// enabled 参数化形态(kill-switch 测试注入;生产恒经 secondary_fastpath_enabled)。
#[cfg(test)]
async fn relay_user_channel_impl(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    user: rh_transport::BoxedIo,
    channel: rh_transport::BoxedIo,
    enabled: bool,
) {
    relay_user_channel_impl_with_spec(state, rt, None, user, channel, enabled).await
}

async fn relay_user_channel_impl_with_spec(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    spec: Option<Arc<rh_protocol::ProxySpec>>,
    user: rh_transport::BoxedIo,
    channel: rh_transport::BoxedIo,
    enabled: bool,
) {
    if !enabled {
        // S6:=0 时行为与现状完全等价(同函数同参数,不计 relay_path)
        let _ = copy_bidirectional_bounded(user, channel).await;
        return;
    }
    let spec = match spec {
        Some(s) => s,
        None => rt.spec.read().await.clone(), // Arc<ProxySpec>
    };
    if !spec.transport.use_compression && state.cfg.relay_mode != "copy" {
        // B1:剥 QuotaIo 壳(route_data_stream 包装),guard 保活至本函数
        // 返回=转发结束,与 QuotaIo::Drop 等价,不得提前释放。非 QuotaIo
        // 包装时 peel 为 no-op(裸通道直过)。
        let (channel, quota_guard) = crate::control::QuotaIo::peel(channel);
        let _quota_guard = quota_guard; // B1:保活至转发结束
        let (bucket, client_bucket) = relay_buckets(state, rt, &spec);
        match try_chunk_relay(state, rt, user, channel, &bucket, &client_bucket).await {
            Ok(()) => return,
            Err((u, ch)) => {
                // Linux 裸 TCP 次级路径(如非 mux HTTPS / tcpmux 透传):尝试 splice 零拷贝
                // (外层已校验 !use_compression && relay_mode != "copy",与主路径 assign_forward 对齐)
                #[cfg(target_os = "linux")]
                {
                    let dynio: &dyn rh_transport::Io = &*u;
                    let user_tcp = dynio
                        .as_any()
                        .downcast_ref::<CountedUserIo<tokio::net::TcpStream>>()
                        .filter(|c| !c.reversed)
                        .map(|c| c.inner_ref());
                    let chan_tcp = rh_transport::splice::plain_tcp(&ch);
                    if let (Some(utcp), Some(ctcp)) = (user_tcp, chan_tcp) {
                        state.metrics.count_relay_path("splice");
                        debug!(proxy = rt.id, "relay path: splice (secondary)");
                        if splice_forward(state, rt, utcp, ctcp, &bucket, &client_bucket)
                            .await
                            .is_ok()
                        {
                            return;
                        }
                        debug!(
                            proxy = rt.id,
                            "relay path: secondary splice failed, fallback copy"
                        );
                    }
                }
                // steal 未命中(非 mux 通道/包装流):回落现状 copy。
                // S4:对齐主路径未命中即计 copy 的口径。
                state.metrics.count_relay_path("copy");
                debug!(proxy = rt.id, "relay path: copy (secondary fallback)");
                let _ = copy_bidirectional_bounded(u, ch).await;
                return;
            }
        }
    }
    // 压缩规则/B7 copy 模式:现状行为。S4:对齐主路径 :422 的 copy 计数。
    state.metrics.count_relay_path("copy");
    let _ = copy_bidirectional_bounded(user, channel).await;
}

/// 规则取消后的收尾(shutdown)等待上限:poll_shutdown 可能永久 Pending
/// (对端不读且发送缓冲满、自定义 IO 直接 Pending)。取消(规则禁用/删除)
/// 路径必须收敛释放 IO;EOF 路径不设上限,正常半关闭语义保持(红线)。
/// 与 rh-transport mux::CANCEL_CLOSE_GRACE 同值同义。
const CANCEL_CLOSE_GRACE: Duration = Duration::from_secs(1);

/// mux 偷取或 prefix 回包(goal-repair B1 + prefix 兜底):
/// * mux 流且偷取成功 → Ok(halves),非空 prefix 注入读半 front(最先交付);
/// * 非 mux / 偷取失败 → Err(回包后的通道):**剩余 prefix 必须原样回包**
///   (剥出的残留是「通道→用户」方向最先到达的字节,回包后仍最先交付,
///   嵌套 PrependedIo 顺序保持:外层残留先于内层残留先于流数据),
///   绝不丢弃——修前回落直接 `channel = ch` 把 prefix 丢掉。
///   回包产物是 PrependedIo 包装,裸 TCP/splice 资格判定天然不匹配,
///   必回落 copy 路径(尚有 prefix 的流不得走 splice)。
fn mux_steal_or_rewrap(
    prefix: Vec<u8>,
    mut ch: rh_transport::BoxedIo,
) -> Result<
    (
        rh_transport::mux::RhMuxStreamRead,
        rh_transport::mux::RhMuxStreamWrite,
    ),
    rh_transport::BoxedIo,
> {
    if rh_transport::mux::is_mux_stream(&ch) {
        if let Some((mut b_r, b_w)) = rh_transport::mux::steal_mux_halves(&mut ch) {
            if !prefix.is_empty() {
                b_r.set_front_prefix(bytes::Bytes::from(prefix));
            }
            drop(ch); // 壳(halves 已偷出)
            return Ok((b_r, b_w));
        }
    }
    Err(if prefix.is_empty() {
        ch
    } else {
        rh_transport::PrependedIo::wrap(ch, prefix)
    })
}

/// copy 路径收尾等待与规则取消的合流(与 rh-transport mux.rs
/// `close_with_late_cancel` 同义):
/// * 未取消:无界等待完整半关闭(红线——不硬加短超时防截断);
/// * 收尾期间取消抵达:仅在 CANCEL_CLOSE_GRACE 内继续等待已推进的
///   shutdown,超时即放弃并释放 IO(cancel-after-eof 复现:泵先 EOF
///   进入 shutdown 后取消永不再被监听 → relay 卡死、IO 不释放)。
async fn shutdown_with_late_cancel<F>(sd: F, cancel: impl std::future::Future<Output = ()>)
where
    F: std::future::Future<Output = std::io::Result<()>>,
{
    let mut sd = std::pin::pin!(sd);
    tokio::select! {
        _ = &mut sd => {}
        _ = cancel => {
            let _ = tokio::time::timeout(CANCEL_CLOSE_GRACE, &mut sd).await;
        }
    }
}

/// copy 路径双向泵(自 assign_forward 抽出的同一段代码;A1(c) 修复位点)。
/// 半关闭:双向各自运行到结束;规则取消(禁用/删除)级联关闭在途转发。
/// final-gaps 补修:错误路径(非 panic IO 错误)与 mux_relay 对齐——
/// 有界收尾(CANCEL_CLOSE_GRACE)+ 先完成侧异常(panic/错误)立即
/// 终止对向泵(对向可能在等一个永远不来的数据/EOF,不得永存)。
/// round-51:clean EOF 的半关闭等待也改走 [`rh_transport::join_relay_pumps`]
/// 的有界兜底(round-40 在 mux_relay/splice_relay 上做过、这里漏改)——
/// 对端永不回 FIN 时 socket 永久停 `FIN-WAIT-2`/`CLOSING`;等对向自然
/// 结束的语义保留,只是把上限交给 halfclose_grace(默认 30s)。
/// c84 G5 1/N 归因:异常终止(IO 错误/panic)经 rabbithole_session_
/// failures_total 计数 + 单条 debug;规则取消与 clean EOF 不计。
async fn copy_relay_pair(
    user: BoxedIo,
    channel: BoxedIo,
    bucket: Option<Arc<TokenBucket>>,
    client_bucket: Option<Arc<TokenBucket>>,
    rule_cancel: tokio_util::sync::CancellationToken,
    fail: RelayFailCtx,
) {
    use std::sync::atomic::Ordering;
    // R1(第 1 轮扫描):copy 路径同样先试无锁拆半 —— 非_mux TCP 载体
    // 的主路径就在这里(DialPerStream 下 channel 是裸 TcpStream),
    // 且 splice 仅 Linux 可用,macOS/Windows 的非 mux 模式 100% 走本函数。
    // user 侧剥 CountedUserIo 计量壳(A-2 同款),channel 侧走
    // split_boxed_io;包装类型(压缩流等)照旧回落同步锁拆分。
    let ((mut u_r, mut u_w), _user_quota_guard) = split_user_halves(user);
    let (mut c_r, mut c_w) = split_channel_halves(channel);
    let bucket2 = bucket.clone();
    let cb2 = client_bucket.clone();
    let cancel = rule_cancel.clone();
    let cancel_tail = rule_cancel.clone();
    // 本向以错误(非 EOF、非取消)结束时置位:对向数据通路已死
    //(用户侧/通道侧错误),继续等对向只会在已死通路上永存
    //(与 rh-transport mux.rs mux_relay 同款收敛保证)。
    let up_errored = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dn_errored = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // 规则取消与 IO 错误同置 *_errored(现有收敛语义不动);单独记取消,
    // 供失败计数剔除管理操作(禁用/删除规则不是会话失败)。
    let up_cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dn_cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let up_cancel_flag = up_cancelled.clone();
    let up_err = up_errored.clone();
    let t1 = tokio::spawn(async move {
        // 规则取消(禁用/删除)级联关闭在途转发(§4.1);取消路径收尾
        // 有界等待(shutdown 永久 Pending 不得卡死,rule-cancel 回归)
        let (by_cancel, clean) = tokio::select! {
            res = rh_transport::copy::copy_batched(&mut u_r, &mut c_w, mk_limiter(&bucket2, &cb2)) => (false, res.is_ok()),
            _ = cancel.cancelled() => (true, false),
        };
        if by_cancel {
            up_cancel_flag.store(true, Ordering::SeqCst);
        }
        if !clean {
            up_err.store(true, Ordering::SeqCst);
        }
        if by_cancel || !clean {
            // 取消/错误路径:有界收尾(IO 已不可用/连接已坏,等完整
            // shutdown 无意义;永久 Pending 不得扣住 IO)
            let _ = tokio::time::timeout(CANCEL_CLOSE_GRACE, c_w.shutdown()).await;
        } else {
            // 正常 EOF:无界等完整半关闭(红线,不加硬超时防截断);但收尾
            // 期间规则取消仍必须被听见(cancel-after-eof 复现同款缺陷)
            shutdown_with_late_cancel(c_w.shutdown(), cancel_tail.cancelled()).await;
        }
    });
    let cancel2 = rule_cancel;
    let cancel2_tail = cancel2.clone();
    let dn_cancel_flag = dn_cancelled.clone();
    let dn_err = dn_errored.clone();
    let t2 = tokio::spawn(async move {
        let (by_cancel, clean) = tokio::select! {
            res = rh_transport::copy::copy_batched(&mut c_r, &mut u_w, mk_limiter(&bucket, &client_bucket)) => (false, res.is_ok()),
            _ = cancel2.cancelled() => (true, false),
        };
        if by_cancel {
            dn_cancel_flag.store(true, Ordering::SeqCst);
        }
        if !clean {
            dn_err.store(true, Ordering::SeqCst);
        }
        if by_cancel || !clean {
            let _ = tokio::time::timeout(CANCEL_CLOSE_GRACE, u_w.shutdown()).await;
        } else {
            shutdown_with_late_cancel(u_w.shutdown(), cancel2_tail.cancelled()).await;
        }
    });
    // A1(c):父任务取消(本 future 被 drop)→ 守卫 Drop → abort 双向子泵,
    // 不再随 join future 移动句柄而 detach;单向子泵 panic 时对向泵
    // 立即终止(不永存)
    let mut g1 = rh_transport::AbortOnDropHandle::new(t1);
    let mut g2 = rh_transport::AbortOnDropHandle::new(t2);
    // 收敛 join(mux_relay 同款):先完成侧 panic 或 IO 错误 → 立即返回
    //(守卫 Drop → abort 对向);clean EOF → 等对向自然结束(半关闭红线)。
    let first = tokio::select! {
        _ = &mut g1 => 1,
        _ = &mut g2 => 2,
    };
    let abnormal = match first {
        1 => g1.panicked() || up_errored.load(Ordering::SeqCst),
        _ => g2.panicked() || dn_errored.load(Ordering::SeqCst),
    };
    if abnormal {
        count_relay_failure(
            &fail,
            first == 1,
            if first == 1 {
                g1.panicked()
            } else {
                g2.panicked()
            },
            if first == 1 {
                up_errored.load(Ordering::SeqCst)
            } else {
                dn_errored.load(Ordering::SeqCst)
            },
            if first == 1 {
                up_cancelled.load(Ordering::SeqCst)
            } else {
                dn_cancelled.load(Ordering::SeqCst)
            },
        );
        return;
    }
    // 半关闭有界兜底(round-51):修前此处是裸 `tokio::join!`,对端永不回
    // FIN 时永久挂起——socket 钉死在 FIN-WAIT-2/CLOSING,流与 IO 都不释放
    // (round-40 在 mux_relay/splice_relay 上实测:10 轮 -P8 累积 22 条、
    // 20s 后仍不消失、吞吐 2.4G 逐轮衰减到 0.5G)。join_relay_pumps 保留
    // 「clean EOF → 等对向自然结束」语义,只把无界等待换成 halfclose_grace
    // 内的有界等待(默认 30s,RH_HALFCLOSE_GRACE_SECS 可覆盖,0 = 旧行为)。
    //
    // 不动 abnormal 分支的提前 return:那里先完成侧已异常,等待本身已经被
    // 跳过。g1/g2 以 `&mut` 传入(句柄未被 move),返回后仍可读 panicked()
    // ——下游 count_relay_failure 的四个入参语义逐字不变。
    rh_transport::join_relay_pumps(&mut g1, &mut g2).await;
    // 先完成侧 clean EOF:对向(后完成)若以 IO 错误/panic 结束同样计数
    //(clean EOF 与规则取消不计,见 count_relay_failure)。
    let second_up = first == 2;
    count_relay_failure(
        &fail,
        second_up,
        if second_up {
            g1.panicked()
        } else {
            g2.panicked()
        },
        if second_up {
            up_errored.load(Ordering::SeqCst)
        } else {
            dn_errored.load(Ordering::SeqCst)
        },
        if second_up {
            up_cancelled.load(Ordering::SeqCst)
        } else {
            dn_cancelled.load(Ordering::SeqCst)
        },
    );
}

/// G5 1/N 归因:relay 异常终止计数。IO 错误/panic 计为会话失败
/// (rabbithole_session_failures_total{reason} + 单条 debug 明细);
/// 规则取消(禁用/删除)与 clean EOF 不计——管理操作/正常结束
/// 不得淹没单连接 1/N 信号(c84 diagnostics README:36-40)。
fn count_relay_failure(
    ctx: &RelayFailCtx,
    dir_up: bool,
    panicked: bool,
    errored: bool,
    cancelled: bool,
) {
    let reason = if panicked {
        "relay_pump_panic"
    } else if errored && !cancelled {
        if dir_up {
            "relay_up_error"
        } else {
            "relay_down_error"
        }
    } else {
        return; // 规则取消(或仅取消触发的收敛):非会话失败
    };
    let dir = if dir_up { "up" } else { "down" };
    ctx.metrics.count_session_failure(reason);
    debug!(proxy = ctx.proxy, user_src = %ctx.user_src, dir, reason, "session failed: relay abnormal end");
}

/// 会话失败归因上下文(计数器 + debug 明细字段)。
struct RelayFailCtx {
    metrics: Arc<crate::state::Metrics>,
    proxy: u64,
    user_src: String,
}

/// 双桶限速适配(goal-repair A5:预留式取消安全;两桶串行预留,
/// 中途取消时已预留部分由 Reservation::drop 自动退还)。
fn mk_limiter(
    b1: &Option<Arc<TokenBucket>>,
    b2: &Option<Arc<TokenBucket>>,
) -> Option<Arc<dyn rh_transport::ChunkLimiter>> {
    if b1.is_none() && b2.is_none() {
        return None; // 双桶皆空:零热路径开销(F3 同款)
    }
    struct BucketLimiter {
        rule: Option<Arc<TokenBucket>>,
        client: Option<Arc<TokenBucket>>,
    }
    struct BothReservation {
        r1: Option<rh_core::ratelimit::Reservation>,
        r2: Option<rh_core::ratelimit::Reservation>,
    }
    impl rh_transport::ChunkReservation for BothReservation {
        fn consume(&mut self, n: usize) {
            if let Some(r) = &mut self.r1 {
                r.consume(n);
            }
            if let Some(r) = &mut self.r2 {
                r.consume(n);
            }
        }
    }
    impl rh_transport::ChunkLimiter for BucketLimiter {
        fn reserve(
            &self,
            n: usize,
        ) -> futures::future::BoxFuture<'static, Box<dyn rh_transport::ChunkReservation>> {
            let b1 = self.rule.clone();
            let b2 = self.client.clone();
            Box::pin(async move {
                let r1 = match &b1 {
                    Some(b) => Some(b.clone().acquire_reserved(n).await),
                    None => None,
                };
                let r2 = match &b2 {
                    Some(b) => Some(b.clone().acquire_reserved(n).await),
                    None => None,
                };
                Box::new(BothReservation { r1, r2 }) as Box<dyn rh_transport::ChunkReservation>
            })
        }
    }
    Some(Arc::new(BucketLimiter {
        rule: b1.clone(),
        client: b2.clone(),
    }))
}

/// P2-5:剥用户侧 `CountedUserIo<BoxedIo>`(+ 可选内层 `QuotaIo`)壳并偷出
/// `RhMuxStream` 读/写半,供两端均为 yamux 流的零拷贝 `mux_relay_mux` 使用。
///
/// 非 `CountedUserIo<BoxedIo>` / `reversed`(`upstream` 反向计量)/ 内层非 mux
/// 时无损还原(含 `QuotaGuard::rewrap`)并返回 `Err`,绝不提前递减 `data_conn_count`。
fn peel_mux_user(
    io: BoxedIo,
) -> Result<
    (
        rh_transport::mux::RhMuxStreamRead,
        rh_transport::mux::RhMuxStreamWrite,
        CountState,
        Option<crate::control::QuotaGuard>,
    ),
    BoxedIo,
> {
    let (mut inner, st, quota_guard) = peel_counted_user_boxed(io)?;
    match rh_transport::mux::steal_mux_halves(&mut inner) {
        Some((a_r, a_w)) => Ok((a_r, a_w, st, quota_guard)),
        None => Err(rewrap_counted_user(inner, st, quota_guard)),
    }
}

/// P2-5:装配 `mux_relay_mux` 双向计量、双桶限速与 `flow_cut` 熔断钩子,
/// 与 `CountedUserIo` (`poll_read` 计 in、`poll_write` 计 out、超限断流) 同口径。
fn mk_mux_hooks(
    st: CountState,
    rule_bucket: &Option<Arc<TokenBucket>>,
    client_bucket: &Option<Arc<TokenBucket>>,
    cancel: rh_transport::CancelFuture,
) -> rh_transport::mux::MuxRelayHooks {
    let limiter = mk_limiter(rule_bucket, client_bucket);
    let st_up = st.clone();
    let st_dn = st.clone();
    rh_transport::mux::MuxRelayHooks {
        up: Some(rh_transport::mux::MuxDirHook {
            on_bytes: Some(Arc::new(move |n| st_up.count_in(n as usize))),
            meter_on_fill: true,
            limiter: limiter.clone(),
        }),
        down: Some(rh_transport::mux::MuxDirHook {
            on_bytes: Some(Arc::new(move |n| st_dn.count_out(n as usize))),
            meter_on_fill: false,
            limiter,
        }),
        abort: Some(Arc::new(move || st.flow_cut())),
        cancel: Some(cancel),
    }
}

/// Y1 零拷贝 mux 中继装配:限速双桶(皆空不装,预留式取消安全)+
/// 规则取消级联。与 splice_forward 的钩子装配同构;计量由 CountedUserIo 承担。
async fn mux_forward_chunked(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    user: BoxedIo,
    b_r: rh_transport::mux::RhMuxStreamRead,
    b_w: rh_transport::mux::RhMuxStreamWrite,
    rule_bucket: &Option<Arc<TokenBucket>>,
    client_bucket: &Option<Arc<TokenBucket>>,
) {
    // 规则禁用/删除级联(与用户态/splice 路径同语义)
    let rc = rt.rule_cancel.clone();
    let cancel: rh_transport::CancelFuture = futures::FutureExt::shared(futures::FutureExt::boxed(
        async move { rc.cancelled().await },
    ));
    // P2-5:两端均为 yamux 流(S3a tcpmux / S3b stcp / S3c sudp)时,
    // 剥 user 侧 CountedUserIo(+QuotaIo)并偷出 RhMuxStream 读/写半,
    // 走零拷贝 mux_relay_mux(消除池化拷贝与 tokio::io::split 互斥锁)。
    let user = match peel_mux_user(user) {
        Ok((a_r, a_w, st, _user_quota_guard)) => {
            state.metrics.count_relay_path("chunk_mux");
            note_server_user_lockless();
            let hooks = mk_mux_hooks(st, rule_bucket, client_bucket, cancel);
            rh_transport::mux::mux_relay_mux(a_r, a_w, b_r, b_w, hooks).await;
            return;
        }
        Err(user) => user,
    };
    let limiter = mk_limiter(rule_bucket, client_bucket);
    // A2:先剥 CountedUserIo 壳无锁拆半(into_split 两个独立 fd),
    // 按方向重包计量;失败(非该包装)回落 mux_relay 自带的
    // split_boxed_io / tokio::io::split 逻辑。修前服务端用户侧 100%
    // 走 tokio::io::split 的同步锁拆半。
    match split_counted_user(user) {
        Ok(((a_r, a_w), _user_quota_guard)) => {
            note_server_user_lockless();
            // P0-3:S3b/S3c 的 visitor 侧在 CountedUserIo<BoxedIo> 内层还包着 QuotaIo,
            // _user_quota_guard 保活至 mux_relay_split 结束,限额占用期与原 QuotaIo::Drop 等价。
            rh_transport::mux::mux_relay_split(a_r, a_w, b_r, b_w, limiter, Some(cancel)).await
        }
        Err(user) => rh_transport::mux::mux_relay(user, b_r, b_w, limiter, Some(cancel)).await,
    }
}

/// 零拷贝指派中继(splice 快路径钩子装配)。
/// 语义对齐 CountedUserIo + copy_limited:up(user→carrier)计 in、
/// down(carrier→user)计 out,两向都叠加客户端用量;限速双桶按搬运字节扣减;
/// flow_cut 触发双向断连。资源申请失败返回 Err(调用方回落用户态拷贝)。
#[cfg(target_os = "linux")]
async fn splice_forward(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    user: &tokio::net::TcpStream,
    carrier: &tokio::net::TcpStream,
    rule_bucket: &Option<Arc<TokenBucket>>,
    client_bucket: &Option<Arc<TokenBucket>>,
) -> std::io::Result<()> {
    use futures::FutureExt as _;
    use rh_transport::splice::{DirHook, SpliceHooks};

    // 双桶皆空时不装 limiter:免每块一次 BoxFuture 分配与虚调用
    // (基准与绝大多数规则都不配限速,不应为其付热路径成本)
    let limiter = mk_limiter(rule_bucket, client_bucket);

    let metrics_up = state.metrics.clone();
    let metrics_dn = state.metrics.clone();
    let rt_up = rt.clone();
    let rt_dn = rt.clone();
    // `state` 在本函数已是 `&Arc<AppState>`,直接传即可;多一层 `&` 是
    // clippy::needless_borrow。★注意这段在 `#[cfg(target_os = "linux")]`
    // 内,开发机(macOS)的 clippy 根本不编译它 —— 只有 CI 的 linux job 能发现。
    let usage_up = rt.usage(state);
    let usage_dn = usage_up.clone();
    let usage_cut = usage_up.clone();

    let hooks = SpliceHooks {
        // B6:up=读侧口径(fill 完成即计,先于限速等待——与 copy 路径
        // CountedUserIo.poll_read 先计、copy_limited 后 acquire 一致);
        // down=送达口径(排空后计)。
        up: Some(DirHook {
            on_bytes: Some(Arc::new(move |n| {
                metrics_up.count_user_in(n as usize);
                rt_up.bytes_in.fetch_add(n, Ordering::Relaxed);
                usage_up.add_bytes(n);
            })),
            meter_on_fill: true,
            limiter: limiter.clone(),
        }),
        down: Some(DirHook {
            on_bytes: Some(Arc::new(move |n| {
                metrics_dn.count_user_out(n as usize);
                rt_dn.bytes_out.fetch_add(n, Ordering::Relaxed);
                usage_dn.add_bytes(n);
            })),
            meter_on_fill: false,
            limiter,
        }),
        abort: Some(Arc::new(move || usage_cut.flow_cut.load(Ordering::Relaxed))),
        // 规则禁用/删除级联:与用户态路径的 select-cancelled 语义一致,
        // 阻塞在就绪等待/限速等待中的泵都能被立即拆除(abort 只在块边界检查)。
        cancel: {
            let rc = rt.rule_cancel.clone();
            Some(async move { rc.cancelled().await }.boxed().shared())
        },
    };
    rh_transport::splice::splice_relay(user, carrier, hooks).await
}

/// F1 计量状态(全局 Metrics + 所属规则 + 客户端用量)。
/// CountedUserIo 与拆半计量包装(CountedTcpReadHalf/WriteHalf)共享,
/// 保证拆半前后计量逐字节等价。
#[derive(Clone)]
struct CountState {
    metrics: Arc<crate::state::Metrics>,
    proxy: Option<Arc<crate::state::ProxyRuntime>>,
    usage: Option<Arc<crate::state::ClientUsage>>,
}

impl CountState {
    fn new(state: &AppState, proxy: Option<Arc<crate::state::ProxyRuntime>>) -> Self {
        let usage = proxy.as_ref().map(|rt| rt.usage(state));
        Self {
            metrics: state.metrics.clone(),
            proxy,
            usage,
        }
    }

    fn flow_cut(&self) -> bool {
        self.usage
            .as_ref()
            .map(|u| u.flow_cut.load(std::sync::atomic::Ordering::Relaxed))
            .unwrap_or(false)
    }

    fn count_in(&self, n: usize) {
        if n == 0 {
            return;
        }
        self.metrics.count_user_in(n);
        if let Some(rt) = &self.proxy {
            rt.bytes_in
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(u) = &self.usage {
            u.add_bytes(n as u64);
        }
    }

    fn count_out(&self, n: usize) {
        if n == 0 {
            return;
        }
        self.metrics.count_user_out(n);
        if let Some(rt) = &self.proxy {
            rt.bytes_out
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(u) = &self.usage {
            u.add_bytes(n as u64);
        }
    }
}

/// F1 计量:IO 透明包装,不改任何 IO 行为。
/// user 模式:read→入站、write→出站(用户侧连接)。
/// upstream 模式:read→出站、write→入站(上游通道,http vhost 反向归因)。
/// 同时计入全局 Metrics 与所属规则(可选)。
pub struct CountedUserIo<T> {
    inner: T,
    st: CountState,
    reversed: bool,
}

impl<T> CountedUserIo<T> {
    pub fn new(inner: T, metrics: Arc<crate::state::Metrics>) -> Self {
        Self {
            inner,
            st: CountState {
                metrics,
                proxy: None,
                usage: None,
            },
            reversed: false,
        }
    }

    /// 内部流引用(splice 快路径:提取裸 TCP 做零拷贝判定)。
    #[cfg(target_os = "linux")]
    pub fn inner_ref(&self) -> &T {
        &self.inner
    }

    /// 用户侧连接(归属到规则;state 派生客户端用量)。
    pub fn user(
        inner: T,
        state: &AppState,
        proxy: Option<Arc<crate::state::ProxyRuntime>>,
    ) -> Self {
        Self {
            inner,
            st: CountState::new(state, proxy),
            reversed: false,
        }
    }

    /// 上游通道(http vhost:连接层无法归因单规则,按请求通道计量)。
    pub fn upstream(
        inner: T,
        state: &AppState,
        proxy: Option<Arc<crate::state::ProxyRuntime>>,
    ) -> Self {
        Self {
            inner,
            st: CountState::new(state, proxy),
            reversed: true,
        }
    }

    fn flow_cut(&self) -> bool {
        self.st.flow_cut()
    }

    fn count_in(&self, n: usize) {
        self.st.count_in(n)
    }

    fn count_out(&self, n: usize) {
        self.st.count_out(n)
    }
}

impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for CountedUserIo<T> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.flow_cut() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "client flow limit exceeded",
            )));
        }
        let before = buf.filled().len();
        match std::pin::Pin::new(&mut self.inner).poll_read(cx, buf) {
            std::task::Poll::Ready(Ok(())) => {
                let n = buf.filled().len() - before;
                if self.reversed {
                    self.count_out(n);
                } else {
                    self.count_in(n);
                }
                std::task::Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for CountedUserIo<T> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.flow_cut() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "client flow limit exceeded",
            )));
        }
        match std::pin::Pin::new(&mut self.inner).poll_write(cx, buf) {
            std::task::Poll::Ready(Ok(n)) => {
                if self.reversed {
                    self.count_in(n);
                } else {
                    self.count_out(n);
                }
                std::task::Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    // C5:向量写透传 + 一次计量(按实际写出的聚合字节数)——
    // 未来引入 writev 优化时计量不缺失、能力位不退化。
    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.flow_cut() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "client flow limit exceeded",
            )));
        }
        match std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs) {
            std::task::Poll::Ready(Ok(n)) => {
                if self.reversed {
                    self.count_in(n);
                } else {
                    self.count_out(n);
                }
                std::task::Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// A2 / P0-3:拆半后的读侧计量(user 模式:read → 入站)。
/// 与 CountedUserIo.poll_read 的行为逐字节等价(flow_cut 检查 + 计 in)。
struct CountedReadHalf<R> {
    inner: R,
    st: CountState,
}

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for CountedReadHalf<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        if self.st.flow_cut() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "client flow limit exceeded",
            )));
        }
        let before = buf.filled().len();
        match std::pin::Pin::new(&mut self.inner).poll_read(cx, buf) {
            std::task::Poll::Ready(Ok(())) => {
                let n = buf.filled().len() - before;
                self.st.count_in(n);
                std::task::Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

/// A2 / P0-3:拆半后的写侧计量(user 模式:write → 出站)。
/// 与 CountedUserIo.poll_write/poll_write_vectored 行为等价
/// (flow_cut 检查 + 计 out + 向量写透传)。
struct CountedWriteHalf<W> {
    inner: W,
    st: CountState,
}

impl<W: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for CountedWriteHalf<W> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.st.flow_cut() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "client flow limit exceeded",
            )));
        }
        match std::pin::Pin::new(&mut self.inner).poll_write(cx, buf) {
            std::task::Poll::Ready(Ok(n)) => {
                self.st.count_out(n);
                std::task::Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        if self.st.flow_cut() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "client flow limit exceeded",
            )));
        }
        match std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs) {
            std::task::Poll::Ready(Ok(n)) => {
                self.st.count_out(n);
                std::task::Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn is_write_vectored(&self) -> bool {
        // 透传内层能力位:OwnedWriteHalf 为 true,BoxedIo 按实际内层如实上报。
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// A2:拆半后的读写半类型(a 侧中继输入)。
type RelayHalves = (
    Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
);

fn peel_counted_user_boxed(
    io: BoxedIo,
) -> Result<(BoxedIo, CountState, Option<crate::control::QuotaGuard>), BoxedIo> {
    let is_boxed = {
        let dynio: &dyn rh_transport::Io = &*io;
        dynio.as_any().is::<CountedUserIo<rh_transport::BoxedIo>>()
    };
    if !is_boxed {
        return Err(io);
    }
    let any = io.into_any_box();
    let boxed = any
        .downcast::<CountedUserIo<rh_transport::BoxedIo>>()
        .expect("probed above: concrete type is CountedUserIo<BoxedIo>");
    let CountedUserIo {
        inner,
        st,
        reversed,
    } = *boxed;
    if reversed {
        return Err(Box::new(CountedUserIo {
            inner,
            st,
            reversed,
        }) as rh_transport::BoxedIo);
    }
    // P0-3:S3b(stcp)/S3c(sudp) 的 visitor_stream 经 route_data_stream 包了 QuotaIo,
    // 须先剥二层壳再交内层拆半/偷半;失败时经 QuotaGuard::rewrap 无损还原。
    let (inner, quota_guard) = crate::control::QuotaIo::peel(inner);
    Ok((inner, st, quota_guard))
}

fn rewrap_counted_user(
    inner: BoxedIo,
    st: CountState,
    quota_guard: Option<crate::control::QuotaGuard>,
) -> BoxedIo {
    let inner = match quota_guard {
        Some(g) => g.rewrap(inner),
        None => inner,
    };
    Box::new(CountedUserIo {
        inner,
        st,
        reversed: false,
    }) as rh_transport::BoxedIo
}

/// A2 / P0-3:剥 `CountedUserIo<TcpStream>` 或 `CountedUserIo<BoxedIo>` 壳
/// (后者同时剥内层 `QuotaIo` 二层壳,对应 S3b stcp / S3c sudp 的 visitor 流)→
/// 无锁拆半 → 按方向重包计量(user 模式:读半计 in、写半计 out)。
///
/// 非该类型 / upstream(reversed)模式 / 内层不支持无锁拆半时无损重建原样返还
/// (包含 QuotaGuard 经 `rewrap` 还原,不提前递减 `data_conn_count`)。
fn split_counted_user(
    io: rh_transport::BoxedIo,
) -> Result<(RelayHalves, Option<crate::control::QuotaGuard>), rh_transport::BoxedIo> {
    let is_tcp = {
        let dynio: &dyn rh_transport::Io = &*io;
        dynio.as_any().is::<CountedUserIo<tokio::net::TcpStream>>()
    };
    if is_tcp {
        let any = io.into_any_box();
        let boxed = any
            .downcast::<CountedUserIo<tokio::net::TcpStream>>()
            .expect("probed above: concrete type is CountedUserIo<TcpStream>");
        let CountedUserIo {
            inner: tcp,
            st,
            reversed,
        } = *boxed;
        if reversed {
            return Err(Box::new(CountedUserIo {
                inner: tcp,
                st,
                reversed,
            }) as rh_transport::BoxedIo);
        }
        let (r, w) = tcp.into_split();
        return Ok((
            (
                Box::new(CountedReadHalf {
                    inner: r,
                    st: st.clone(),
                }),
                Box::new(CountedWriteHalf { inner: w, st }),
            ),
            None,
        ));
    }

    let (inner, st, quota_guard) = peel_counted_user_boxed(io)?;
    match rh_transport::split_boxed_io(inner) {
        Ok((r, w)) => Ok((
            (
                Box::new(CountedReadHalf {
                    inner: r,
                    st: st.clone(),
                }),
                Box::new(CountedWriteHalf { inner: w, st }),
            ),
            quota_guard,
        )),
        Err(inner) => Err(rewrap_counted_user(inner, st, quota_guard)),
    }
}

/// 拆半路径观测探针(仅测试读取;非测试构建由空函数消除,零运行时开销)。
#[cfg(test)]
pub(crate) mod split_probe {
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(crate) struct Counts {
        pub(crate) user_lockless: usize,
        pub(crate) user_fallback: usize,
        pub(crate) channel_lockless: usize,
        pub(crate) channel_fallback: usize,
    }

    thread_local! {
        static COUNTS: Cell<Counts> = const {
            Cell::new(Counts {
                user_lockless: 0,
                user_fallback: 0,
                channel_lockless: 0,
                channel_fallback: 0,
            })
        };
    }

    pub(crate) fn snapshot() -> Counts {
        COUNTS.with(|c| c.get())
    }

    pub(super) fn bump(f: impl FnOnce(&mut Counts)) {
        COUNTS.with(|c| {
            let mut v = c.get();
            f(&mut v);
            c.set(v);
        });
    }
}

#[cfg(test)]
fn note_server_user_lockless() {
    split_probe::bump(|c| c.user_lockless += 1);
}
#[cfg(not(test))]
fn note_server_user_lockless() {}

#[cfg(test)]
fn note_server_user_fallback() {
    split_probe::bump(|c| c.user_fallback += 1);
}
#[cfg(not(test))]
fn note_server_user_fallback() {}

#[cfg(test)]
fn note_server_channel_lockless() {
    split_probe::bump(|c| c.channel_lockless += 1);
}
#[cfg(not(test))]
fn note_server_channel_lockless() {}

#[cfg(test)]
fn note_server_channel_fallback() {
    split_probe::bump(|c| c.channel_fallback += 1);
}
#[cfg(not(test))]
fn note_server_channel_fallback() {}

/// 拆半 user 侧 IO:优先剥 `CountedUserIo` 走无锁拆半,次选 `split_boxed_io`,
/// 均不支持时回落 `tokio::io::split`,并按结果更新拆半探针。
fn split_user_halves(user: BoxedIo) -> (RelayHalves, Option<crate::control::QuotaGuard>) {
    match split_counted_user(user) {
        Ok((halves, g)) => {
            note_server_user_lockless();
            (halves, g)
        }
        Err(io) => match rh_transport::split_boxed_io(io) {
            Ok((r, w)) => {
                note_server_user_lockless();
                ((Box::new(r), Box::new(w)), None)
            }
            Err(io) => {
                note_server_user_fallback();
                let (r, w) = tokio::io::split(io);
                ((Box::new(r), Box::new(w)), None)
            }
        },
    }
}

/// 拆半 channel 侧 IO:优先 `split_boxed_io` 无锁拆半,不支持时回落
/// `tokio::io::split`,并按结果更新拆半探针。
fn split_channel_halves(channel: BoxedIo) -> RelayHalves {
    match rh_transport::split_boxed_io(channel) {
        Ok((r, w)) => {
            note_server_channel_lockless();
            (Box::new(r), Box::new(w))
        }
        Err(io) => {
            note_server_channel_fallback();
            let (r, w) = tokio::io::split(io);
            (Box::new(r), Box::new(w))
        }
    }
}

/// TCP 监听服务循环(独享端口或组成员共享)。
pub async fn tcp_serve_loop(state: Arc<AppState>, rt: Arc<ProxyRuntime>, listener: TcpListener) {
    // 独享端口:随本规则的 rule_cancel 退出(既有语义)。
    tcp_serve_loop_inner(state, rt.clone(), listener, rt.rule_cancel.clone()).await
}

/// 共享监听(组)版本:退出条件由**组级** `serve_cancel` 决定。
///
/// ★A6:修前共享 serve loop 选的是**属主成员**的 `rule_cancel`
/// (runtime.rs 里把 `rt2` 传进来,本函数 select 它的 rule_cancel)。
/// 属主被禁用/改端口 → teardown 无条件 cancel → 监听 fd 释放,但
/// `listener_bound` 仍是 true → 之后所有成员 spawn 时看到 true 就跳过重绑
/// → 组端口**永久拒绝连接**。
///
/// 组监听的生命周期应属于组,不属于任何一个成员。
pub async fn tcp_serve_loop_group(
    state: Arc<AppState>,
    rt: Arc<ProxyRuntime>,
    listener: TcpListener,
    group_cancel: tokio_util::sync::CancellationToken,
) {
    tcp_serve_loop_inner(state, rt, listener, group_cancel).await;
}

/// 两个入口共用的实现:`cancel` 是唯一的退出条件。
/// 单次唤醒后非阻塞批量抽干最多 `ACCEPT_BURST_CAP` 条已就绪连接再回到 `select!`,
/// 避免 4096 并发建连洪峰下 `accept` 任务每接 1 条就排在数千个子任务后面造成建连 p99 尖刺。
async fn tcp_serve_loop_inner(
    state: Arc<AppState>,
    rt: Arc<ProxyRuntime>,
    listener: TcpListener,
    cancel: tokio_util::sync::CancellationToken,
) {
    const ACCEPT_BURST_CAP: usize = 32;
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            acc = listener.accept() => {
                match acc {
                    Ok((sock, peer)) => {
                        tokio::spawn(serve_tcp_user(state.clone(), rt.clone(), sock, peer));
                        for _ in 1..ACCEPT_BURST_CAP {
                            if cancel.is_cancelled() {
                                return;
                            }
                            let next = std::future::poll_fn(|cx| match listener.poll_accept(cx) {
                                std::task::Poll::Ready(r) => std::task::Poll::Ready(Some(r)),
                                std::task::Poll::Pending => std::task::Poll::Ready(None),
                            })
                            .await;
                            match next {
                                Some(Ok((s2, p2))) => {
                                    tokio::spawn(serve_tcp_user(state.clone(), rt.clone(), s2, p2));
                                }
                                Some(Err(e)) => {
                                    warn!(error = %e, "tcp accept error");
                                    tokio::time::sleep(Duration::from_millis(200)).await;
                                    break;
                                }
                                None => break,
                            }
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "tcp accept error");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
            }
        }
    }
}

/// 连接计数守卫:转发结束(含指派失败的早退路径)即递减,
/// 避免 conns_current 在死通道场景下单调漂移;全局 + 分规则 + 分客户端三计。
pub struct ConnGuard {
    metrics: Arc<crate::state::Metrics>,
    proxy: Option<Arc<crate::state::ProxyRuntime>>,
    usage: Option<Arc<crate::state::ClientUsage>>,
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.metrics
            .conns_current
            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(rt) = &self.proxy {
            rt.conns_current
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
        if let Some(u) = &self.usage {
            u.conns.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// 用户连接准入 + 计数:F2 配额(max_conns 并发上限 / flow_limit 流量上限)
/// 超限返回 None(调用方直接断开);通过则全局/规则/客户端三处 +1。
pub fn try_open_user_conn(
    state: &AppState,
    proxy: Option<&Arc<crate::state::ProxyRuntime>>,
) -> Option<ConnGuard> {
    // R7:usage 经 ProxyRuntime 缓存;max_conns/flow_limit 走原子缓存
    //(修前为两个标量整份 clone ClientQuota,rate_limit String 随之分配)。
    let usage = proxy.map(|rt| rt.usage(state));
    if let Some(u) = &usage {
        let max = u.max_conns();
        // ★max_conns 用 CAS 闭环,不能 load 判完再 fetch_add。
        //
        // 修前是典型的 check-then-act:`load() >= max` 与随后的 `fetch_add`
        // 之间没有原子性,并发准入可同时看到未达上限、一起加,实际并发突破
        // max_conns(溢出量 = 并发度)。配额是硬闸,必须精确。
        // 用 `fetch_update`:在原子读-改-写里完成"判上限 + 自增"。
        if max > 0 {
            let admitted = u
                .conns
                .fetch_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |cur| if cur >= max { None } else { Some(cur + 1) },
                )
                .is_ok();
            if !admitted {
                return None;
            }
        } else {
            // 不限并发:直接加(与 max_conns=0 语义一致)
            u.conns.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // 流量上限仍是"读快照"语义:bytes 是单调累计,超限即在下一块被切断,
        // 这里只做早退优化,不承担精确性(精确拦截在 add_bytes 置 flow_cut)。
        let limit = u.flow_limit();
        if limit > 0 && u.bytes.load(std::sync::atomic::Ordering::Relaxed) >= limit as u64 {
            // 回滚上面已经加的 conns
            u.conns.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
    }
    state
        .metrics
        .conns_current
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    if let Some(rt) = proxy {
        rt.conns_current
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let _ = &usage;
    Some(ConnGuard {
        metrics: state.metrics.clone(),
        proxy: proxy.cloned(),
        usage,
    })
}

async fn serve_tcp_user(
    state: Arc<AppState>,
    rt: Arc<ProxyRuntime>,
    sock: TcpStream,
    peer: SocketAddr,
) {
    rh_transport::configure_user_tcp(&sock);
    if !rt.healthy.load(Ordering::Relaxed) {
        // G5 1/N 归因:健康摘除此前零留痕,计数+单条 debug
        state.metrics.count_session_failure("health_fast_fail");
        debug!(proxy = rt.id, peer = %peer, "session failed: health fast-fail");
        return; // 健康摘除:快速失败
    }
    // 组选路:has_group 无锁快路径(与 vhost 三处调用点同构)。绝大多数
    // 规则 group 为空,修前每 accept 一条连接都要 `spec.read().await`
    // + 一次 format!,高并发下是无谓的锁争用。
    let target_rt = if rt.has_group.load(Ordering::Relaxed) {
        match group_pick(&state, &rt).await {
            Some(t) => t,
            None => rt,
        }
    } else {
        rt
    };
    // F2 配额判定必须在取通道之前:修前先 `get_channel`(从池里 pop 一条
    // 完成握手的热通道 + 签发一条 CREATE 补位),配额拒绝时那条通道随
    // 作用域 drop 作废 —— 每次被拒连接 = 1 条预热通道 + 1 次额外 CREATE
    // 往返 + 1 个 pending_request。配额判定不依赖通道,语义等价。
    let Some(_conn_guard) = try_open_user_conn(&state, Some(&target_rt)) else {
        // G5 1/N 归因:配额拒绝(max_conns/flow_limit)此前零留痕
        state.metrics.count_session_failure("quota_rejected");
        debug!(proxy = target_rt.id, peer = %peer, "session failed: client quota");
        return; // F2 配额超限:直接断开
    };
    let Some(channel) = get_channel(&state, &target_rt).await else {
        // G5 1/N 归因:池等待超时/签发失败此前零留痕(4096 突发下
        // 最 plausible 的单连接静默丢弃点)
        state.metrics.count_session_failure("channel_unavailable");
        debug!(proxy = target_rt.id, peer = %peer, "session failed: no data channel");
        return; // 池空超时:快速失败
    };
    // 缓存已解析的 IntGauge 句柄:消除每连接建/关 2 次全局 IntGaugeVec RwLock + label 哈希。
    let conn_gauge = target_rt.tcp_conn_gauge(&state.metrics);
    conn_gauge.inc();
    assign_forward(
        &state,
        &target_rt,
        channel,
        Box::new(CountedUserIo::user(sock, &state, Some(target_rt.clone()))),
        &peer.to_string(),
    )
    .await;
    conn_gauge.dec();
}

/// 组内健康成员选取(公开:vhost 等复用)。
pub async fn group_pick_public(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
) -> Option<Arc<ProxyRuntime>> {
    group_pick(state, rt).await
}

/// 组内**粘性**选路(公开):同一 `affinity` 恒定落同一成员。
///
/// 供带缓存语义的路径使用 —— 缓存挂在成员各自的 `rt.http_cache` 上,
/// 轮询选路会让跨请求命中率掉到 `1/N`。
pub async fn group_pick_sticky_public(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    affinity: &str,
) -> Option<Arc<ProxyRuntime>> {
    group_pick_sticky(state, rt, affinity).await
}

/// 组内健康成员选取(组键由 spec 决定),**轮询**。
///
/// 这是 TCP 数据面的默认选路:同一组的连接依次落到不同成员,组内负载均摊。
/// 带缓存语义的路径(vhost HTTP)不要用它 —— 见 [`group_pick_sticky`]。
async fn group_pick(state: &Arc<AppState>, rt: &Arc<ProxyRuntime>) -> Option<Arc<ProxyRuntime>> {
    // R2:读缓存的派生组键(与 spec 同步维护;修前每次 spec.read().await
    // + format! 派生 —— 分组规则每次 accept 都在付)
    let key = rt
        .group_key_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()?;
    let g = state.proxies.groups.get(&key)?;
    let members = g.members.read().await.clone();
    if members.len() <= 1 {
        return Some(rt.clone());
    }
    let start = g.rr.fetch_add(1, Ordering::Relaxed) as usize;
    pick_healthy(state, &members, start)
}

/// 组内健康成员选取,**按 `affinity` 哈希**,同一 affinity 恒定落到同一成员。
///
/// # 为什么需要它(vhost 缓存的粘性)
///
/// 缓存挂在**成员各自**的 `rt.http_cache` 上(proxy 级)。轮询选路下,
/// 同一个 `cache_key` 的第 1 个请求落成员 A(写入 A 的缓存)、第 2 个落
/// 成员 B(查 B 的缓存,必然 MISS)→ 稳态命中率约 `1/N`。
///
/// 「读写用同一个 rt」只保证**单请求内**一致(修 B2 时解决的跨域串号),
/// 不保证**跨请求**一致。按 `cache_key` 哈希选成员后,同一资源的读写恒定
/// 落同一成员,命中率回到单成员水平;不同资源仍按哈希分散到各成员,
/// 负载仍然均摊。
///
/// 只用于**有缓存配置**的 vhost HTTP 路径;TCP 数据面继续用轮询(那里没有
/// 需要粘性的状态,轮询的均摊更均匀)。
async fn group_pick_sticky(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    affinity: &str,
) -> Option<Arc<ProxyRuntime>> {
    // R2:同 group_pick —— 读缓存组键
    let key = rt
        .group_key_cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()?;
    let g = state.proxies.groups.get(&key)?;
    let members = g.members.read().await.clone();
    if members.len() <= 1 {
        return Some(rt.clone());
    }
    // FNV-1a:与 std 的 DefaultHasher 不同,它的输出跨进程/跨版本稳定。
    // 这里不需要密码学强度,只需要「同一串恒定得到同一个数」。
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in affinity.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    pick_healthy(state, &members, (h as usize) % members.len())
}

/// 从 `start` 起环形找一个健康且在线的成员。
fn pick_healthy(state: &Arc<AppState>, members: &[u64], start: usize) -> Option<Arc<ProxyRuntime>> {
    for idx in (start..).take(members.len()) {
        let id = members[idx % members.len()];
        if let Some(m) = state.proxies.get(id) {
            if m.healthy.load(Ordering::Relaxed) && state.sessions.get(&m.client_id).is_some() {
                return Some(m);
            }
        }
    }
    None
}

// ---------------- UDP 通道(服务端负责制) ----------------

/// 建立/重建 UDP 通道(每规则至多 1 个在途请求)。
pub async fn udp_ensure_channel(
    state: &Arc<AppState>,
    sess: &Arc<Session>,
    rt: &Arc<ProxyRuntime>,
) {
    // 在途判断:pending_requests 中已有该规则的 UdpChannel 即等待
    if sess.has_pending_udp_channel(rt.id) {
        return;
    }
    let _ = state
        .issue_create_channel(
            sess,
            ChannelEntity::Proxy { proxy_id: rt.id },
            RequestPurpose::UdpChannel { proxy_id: rt.id },
        )
        .await;
}

/// UDP 通道抵达:交给该规则的 pump 任务。
pub async fn udp_on_channel(
    state: &Arc<AppState>,
    _sess: &Arc<Session>,
    proxy_id: u64,
    stream: BoxedIo,
) {
    let Some(rt) = state.proxies.get(proxy_id) else {
        return;
    };
    // 克隆 sender 后立即放锁:send 可能因 pump 忙而阻塞,
    // 不得让锁跨 await(close_proxy_channels 会被卡死)
    let tx = rt.udp_new_channel_tx.lock().await.clone();
    match tx {
        Some(tx) => {
            if tx.send(stream).await.is_err() {
                // 接收端已退出(泵没了):这条通道无法转发,必须留痕。
                tracing::warn!(
                    proxy = proxy_id,
                    "udp channel arrived but pump receiver is gone; dropping channel"
                );
            }
        }
        None => {
            // A2:泵未注册 sender。正常路径不该发生(泵在 spawn 时就写入),
            // 一旦发生就是"UDP 规则静默不工作"——必须可见。
            tracing::warn!(
                proxy = proxy_id,
                "udp channel arrived but no pump registered (tx=None); dropping channel"
            );
        }
    }
}

/// M5:UDP 会话表满拒绝的日志限频(up/down 双泵共享,挂 ProxyRuntime)。
///
/// 修前每包在 sessions 锁内格式化 `warn!` + 走 tracing 全局 writer 锁
/// —— 表满后伪造源洪泛会把两泵串行化在日志上,日志量也无上界。
/// 计数每包保留(指标 `udp_sessions_rejected` 不动),日志至多每 15s
/// 一条、附本窗口累计拒绝数。
#[derive(Default)]
pub struct UdpRejectLog {
    /// 当前统计窗口起点(epoch ms;0 = 从未上报,首条立即放行)。
    window_ms: std::sync::atomic::AtomicI64,
    count: std::sync::atomic::AtomicU64,
}

impl UdpRejectLog {
    /// 记一次拒绝;返回 >0 表示本调用负责发日志(值为自上次日志以来的
    /// 累计,含本包),0 = 只计数。窗口起点由 CAS 抢占,并发下每窗口
    /// 至多一条;与并发计数之间的竞态最多丢几包,对量级无影响。
    fn note(&self, now: i64) -> u64 {
        const WINDOW_MS: i64 = 15_000;
        let n = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        let w = self.window_ms.load(Ordering::Relaxed);
        if now.saturating_sub(w) >= WINDOW_MS
            && self
                .window_ms
                .compare_exchange(w, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            self.count.store(0, Ordering::Relaxed);
            return n;
        }
        0
    }
}

/// UDP 服务主循环:等待通道 → 双向搬运;死亡 → 退避重建。
/// UDP 会话准入:已存在 = 刷新时间戳放行;新会话在 max_udp_sessions_per_proxy
/// (热配置,0 = 不限)已满时拒绝。返回 false = 本次报文按新会话超限处理。
fn udp_session_admit(
    state: &Arc<AppState>,
    rt: &crate::state::ProxyRuntime,
    sessions: &mut std::collections::HashMap<SocketAddr, Instant>,
    addr: SocketAddr,
) -> bool {
    if sessions.contains_key(&addr) {
        return true;
    }
    // D-12:读原子快照(热改保存点同步 store),免每新源首包一次
    // 全局 limits RwLock 读(0 = 不限语义不变)。
    let limit = state
        .udp_sessions_limit
        .load(std::sync::atomic::Ordering::Relaxed);
    if limit != 0 && sessions.len() >= limit {
        // B7:超限必须可见 —— 静默丢弃会让"UDP 不通"无从排查。
        // M5:指标每包保留;日志限频至多 15s 一条(修前每包一条,锁内
        // 格式化 + writer 锁把 up/down 两泵串行化,洪泛下日志无上界)。
        state.metrics.udp_sessions_rejected.inc();
        let rejected = rt.udp_reject_log.note(epoch_ms());
        if rejected > 0 {
            tracing::warn!(
                limit,
                current = sessions.len(),
                %addr,
                rejected_since_last_log = rejected,
                "udp session table full, dropping new source (log rate-limited)"
            );
        }
        return false;
    }
    true
}

fn decode_udp_channel_frame(
    buf: &mut bytes::BytesMut,
) -> std::io::Result<Option<(rh_protocol::FrameType, bytes::Bytes)>> {
    rh_protocol::frame::decode_frame(buf).map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("udp channel frame: {e}"),
        )
    })
}

/// B-1:通道读源/写侧(mux 偷半 → chunk 组帧/零拷贝 chunk 写;非 mux
/// 先试无锁 into_split,再回落同步锁拆分)。与 rh-client::udpchan 的
/// ChanReader/ChanWriter 同型(该侧私有,不跨 crate 抽公共)。
enum UdpChanReader {
    Stream(Box<dyn tokio::io::AsyncRead + Send + Unpin>),
    Chunks {
        r: rh_transport::mux::RhMuxStreamRead,
        buf: bytes::BytesMut,
    },
}

impl UdpChanReader {
    async fn read_frame(
        &mut self,
        fbuf: &mut bytes::BytesMut,
    ) -> std::io::Result<(rh_protocol::FrameType, bytes::Bytes)> {
        match self {
            Self::Stream(r) => rh_protocol::frame::read_frame(r, fbuf)
                .await
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("{e}"))),
            Self::Chunks { r, buf } => loop {
                if let Some(f) = decode_udp_channel_frame(buf)? {
                    return Ok(f);
                }
                match r.read_chunk().await? {
                    Some(c) => buf.extend_from_slice(&c),
                    None => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "udp channel eof",
                        ))
                    }
                }
            },
        }
    }

    /// 非阻塞排空下一帧(无就绪完整帧返回 `Ok(None)`,不挂起)。
    /// `Chunks` 优先解 `buf` 内余帧并尝试 `try_read_chunk`;`Stream` 先解
    /// `fbuf` 内已读字节,不足时以非阻塞 `poll_read` 尝试一次拉取。
    async fn try_read_frame(
        &mut self,
        fbuf: &mut bytes::BytesMut,
    ) -> std::io::Result<Option<(rh_protocol::FrameType, bytes::Bytes)>> {
        match self {
            Self::Stream(r) => loop {
                use tokio::io::AsyncRead as _;
                if let Some(f) = decode_udp_channel_frame(fbuf)? {
                    return Ok(Some(f));
                }
                if fbuf.len() > rh_protocol::frame::HEADER_LEN + rh_protocol::frame::MAX_FRAME_LEN {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "udp channel frame exceeds limit",
                    ));
                }
                let mut tmp = [0u8; 8192];
                let n = std::future::poll_fn(|cx| {
                    let mut rb = tokio::io::ReadBuf::new(&mut tmp);
                    match std::pin::Pin::new(&mut *r).poll_read(cx, &mut rb) {
                        std::task::Poll::Ready(Ok(())) => {
                            std::task::Poll::Ready(Ok(Some(rb.filled().len())))
                        }
                        std::task::Poll::Ready(Err(e)) => std::task::Poll::Ready(Err(e)),
                        std::task::Poll::Pending => std::task::Poll::Ready(Ok(None)),
                    }
                })
                .await?;
                match n {
                    Some(0) | None => return Ok(None),
                    Some(k) => fbuf.extend_from_slice(&tmp[..k]),
                }
            },
            Self::Chunks { r, buf } => loop {
                if let Some(f) = decode_udp_channel_frame(buf)? {
                    return Ok(Some(f));
                }
                match r.try_read_chunk().await? {
                    Some(c) => buf.extend_from_slice(&c),
                    None => return Ok(None),
                }
            },
        }
    }
}

enum UdpChanWriter {
    Stream(Box<dyn tokio::io::AsyncWrite + Send + Unpin>),
    Chunks(rh_transport::mux::RhMuxStreamWrite),
}

impl UdpChanWriter {
    /// 写一帧;false = 通道死。chunk 路径经 copy_from_slice 进 Bytes
    /// (复用缓冲换一次拷贝,与修前 poll_write 的内部拷贝同量级)。
    async fn write_frame(&mut self, f: &[u8]) -> bool {
        match self {
            Self::Stream(w) => w.write_all(f).await.is_ok(),
            Self::Chunks(w) => w
                .write_chunk(bytes::Bytes::copy_from_slice(f))
                .await
                .is_ok(),
        }
    }

    /// 整块写出已成帧的 `Bytes`(可含多帧拼接批次);`Chunks` 零拷贝移交 `write_chunk`。
    async fn write_bytes(&mut self, buf: bytes::Bytes) -> bool {
        match self {
            Self::Stream(w) => w.write_all(&buf).await.is_ok(),
            Self::Chunks(w) => w.write_chunk(buf).await.is_ok(),
        }
    }
}

fn epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// P0-1:服务端 UDP 通道剥 `QuotaIo` 壳并优先无锁拆半(mux 零拷贝 Chunks → split_boxed_io → tokio::io::split)。
/// 返回的 `QuotaGuard` 由调用方保活至双向泵结束。
fn split_udp_channel(
    stream: BoxedIo,
) -> (
    UdpChanReader,
    UdpChanWriter,
    Option<crate::control::QuotaGuard>,
) {
    let (mut stream, quota_guard) = crate::control::QuotaIo::peel(stream);
    let (reader, writer) = match rh_transport::mux::steal_mux_halves(&mut stream) {
        Some((mr, mw)) => (
            UdpChanReader::Chunks {
                r: mr,
                buf: bytes::BytesMut::with_capacity(2048),
            },
            UdpChanWriter::Chunks(mw),
        ),
        None => match rh_transport::split_boxed_io(stream) {
            Ok((r, w)) => (UdpChanReader::Stream(r), UdpChanWriter::Stream(w)),
            Err(io) => {
                let (r, w) = tokio::io::split(io);
                (
                    UdpChanReader::Stream(Box::new(r)),
                    UdpChanWriter::Stream(Box::new(w)),
                )
            }
        },
    };
    (reader, writer, quota_guard)
}

pub async fn udp_serve_loop(state: Arc<AppState>, rt: Arc<ProxyRuntime>, sock: Arc<UdpSocket>) {
    let (new_tx, mut new_rx) = mpsc::channel::<BoxedIo>(4);
    *rt.udp_new_channel_tx.lock().await = Some(new_tx);
    // B-1:会话表双任务共享(上/下行都要准入);短临界区,锁内无 await。
    let sessions: Arc<std::sync::Mutex<std::collections::HashMap<SocketAddr, Instant>>> =
        Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    // B1/R7:客户端用量条目提到循环外一次获取(规则生命周期内 client_id 不变)。
    let usage = rt.usage(&state);
    loop {
        // 等待第一条/重建通道
        let stream = tokio::select! {
            s = new_rx.recv() => match s {
                Some(s) => s,
                None => {
                    // A2:发送端全部 drop 不代表规则该退出(规则仍 enabled,
                    // 只是在等客户端重连后的新通道)。继续等 rule_cancel ——
                    // 真正的退出条件只有规则取消 / 进程关闭。
                    tracing::debug!(
                        proxy = rt.id,
                        "udp pump: channel senders gone, waiting for rule teardown"
                    );
                    tokio::select! {
                        _ = rt.rule_cancel.cancelled() => return,
                        _ = state.shutdown.cancelled() => return,
                    }
                }
            },
            _ = rt.rule_cancel.cancelled() => return,
            _ = state.shutdown.cancelled() => return,
        };
        // B-1:拆双任务。修前单 select 循环里,上行 `ch_w.write_all` 在
        // 分支体内联 await —— 隧道拥塞(零窗口)时整个循环停摆:下行读、
        // socket 收包(内核丢包)、PING 保活、90s 探活全部失联。拆分后:
        // - 上行任务(用户→隧道)独占写半,阻塞只影响自身;
        // - 下行任务(隧道→用户)独占读半,持会话 GC、保活与探活节奏;
        // - 会话表(Mutex)与存活时钟(原子 epoch ms)共享;
        // - 通道死亡(任一方向 IO 错误)经 dead 令牌互相收敛。
        // P0-1:先剥 route_data_stream 包装的 QuotaIo 壳再拆半,
        // _quota_guard 保活至 tokio::join!(up, down) 结束,限额占用期与原 QuotaIo::Drop 等价。
        let (reader, writer, _quota_guard) = split_udp_channel(stream);
        let dead = tokio_util::sync::CancellationToken::new();
        // 控制帧通道:下行收 PING 回 PONG / 保活发 PING,写半独占于
        // 上行任务,经此转发(PING/PONG 与上行数据帧在同一写半按序发出)。
        let (ctrl_tx, ctrl_rx) = mpsc::channel::<bytes::Bytes>(4);
        let last_alive = Arc::new(std::sync::atomic::AtomicI64::new(epoch_ms()));
        // 监听 socket 失效的独立信号(见 join 之后的判定)。
        let sock_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let up = {
            let state = state.clone();
            let rt = rt.clone();
            let sock = sock.clone();
            let sessions = sessions.clone();
            let last_alive = last_alive.clone();
            let usage = usage.clone();
            let dead = dead.clone();
            let sock_failed = sock_failed.clone();
            let rule_cancel = rt.rule_cancel.clone();
            let shutdown = state.shutdown.clone();
            tokio::spawn(async move {
                udp_pump_up(
                    &state,
                    &rt,
                    &sock,
                    writer,
                    ctrl_rx,
                    &sessions,
                    &last_alive,
                    &usage,
                    &dead,
                    &sock_failed,
                    &rule_cancel,
                    &shutdown,
                )
                .await
            })
        };
        let down = {
            let state = state.clone();
            let rt = rt.clone();
            let sock = sock.clone();
            let sessions = sessions.clone();
            let last_alive = last_alive.clone();
            let usage = usage.clone();
            let dead = dead.clone();
            let rule_cancel = rt.rule_cancel.clone();
            let shutdown = state.shutdown.clone();
            tokio::spawn(async move {
                udp_pump_down(
                    &state,
                    &rt,
                    &sock,
                    reader,
                    ctrl_tx,
                    &sessions,
                    &last_alive,
                    &usage,
                    &dead,
                    &rule_cancel,
                    &shutdown,
                )
                .await
            })
        };
        let _ = tokio::join!(up, down);
        drop(_quota_guard);
        // ★先查 sock_failed,再查 dead —— 顺序是语义,不是风格。
        //
        // 监听 socket 失效(recv_from 持续报错,如 fd 被外部关闭、网卡
        // 消失)与"通道死亡"是**两件不同的事**,但修前它们共用一个判据:
        // 上行任务按注释意图"不 cancel dead 直接 return",可下行任务仍
        // 持有 ctrl_tx,最迟下一个 PING 时机(≤30s)走到 `ctrl_tx.send`
        // 失败分支 → 那里执行 `dead.cancel()` → 外层误判为通道死亡 →
        // sleep 1s + udp_ensure_channel 重建。新通道的上行任务在**同一个
        // 坏 socket** 上立刻再失败,于是形成"每 ~30s 重建一次"的死循环:
        // 控制面被无谓流量刷、会话表反复清空,而规则永远不会自愈。
        //
        // 独立信号让两种情况彻底分开:上行任务在 socket 失效时自行置位,
        // 外层优先采信它,走"规则退出"分支(return),不再请求新通道。
        match udp_pump_verdict(&sock_failed, &dead) {
            UdpPumpVerdict::SocketFailed => {
                warn!(
                    proxy = rt.id,
                    "udp pump: listen socket failed, rule loop exiting (no channel rebuild)"
                );
                return;
            }
            UdpPumpVerdict::RuleExit => return,
            UdpPumpVerdict::Rebuild => {
                // 通道死亡:固定退避后重建(修前同义)。
                debug!(proxy = rt.id, "udp channel dead");
                if let Some(sess) = state.sessions.get(&rt.client_id) {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    udp_ensure_channel(&state, &sess, &rt).await;
                }
                sessions.lock().unwrap().clear();
            }
        }
    }
}

/// 上行收包源。
///
/// 抽成 trait 只为让"socket 失效"这条**错误路径**可测:真实
/// `UdpSocket::recv_from` 在 fd 被关闭时不会返回错误,而是永久 Pending
/// (epoll 不会因 close 唤醒),所以无法用它构造"持续报错"的现场 ——
/// 而真实世界的失效形态(ENETDOWN / ENXIO / 驱动层 EIO)恰恰是**返回错误**。
/// 测试实现直接返回 `Err`,生产实现原样转发,不改变任何行为。
trait UdpRecv {
    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)>;

    async fn recv_batch(
        &self,
        batch: &mut rh_transport::udp_batch::UdpRecvBatch,
    ) -> std::io::Result<usize> {
        let (n, peer) = self.recv_from(batch.first_buf_mut()).await?;
        batch.set_single(n, peer);
        Ok(1)
    }
}

impl UdpRecv for Arc<UdpSocket> {
    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        UdpSocket::recv_from(self, buf).await
    }

    async fn recv_batch(
        &self,
        batch: &mut rh_transport::udp_batch::UdpRecvBatch,
    ) -> std::io::Result<usize> {
        rh_transport::udp_batch::recv_from_batch(self, batch).await
    }
}

/// 上行:用户 socket → 隧道写半(独占)。任一 await 都可被 dead/rule 打断。
#[allow(clippy::too_many_arguments)]
async fn udp_pump_up<S: UdpRecv>(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    sock: &S,
    mut ch_w: UdpChanWriter,
    mut ctrl_rx: mpsc::Receiver<bytes::Bytes>,
    sessions: &Arc<std::sync::Mutex<std::collections::HashMap<SocketAddr, Instant>>>,
    last_alive: &Arc<std::sync::atomic::AtomicI64>,
    usage: &Arc<crate::state::ClientUsage>,
    dead: &tokio_util::sync::CancellationToken,
    sock_failed: &Arc<std::sync::atomic::AtomicBool>,
    rule_cancel: &tokio_util::sync::CancellationToken,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    use bytes::BufMut as _;
    use std::fmt::Write as _;
    let mut up_frame = bytes::BytesMut::new();
    let mut addr_buf = String::with_capacity(24);
    let pkt_cap = state
        .limits
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .udp_packet_size
        .max(1500);
    let mut batch = rh_transport::udp_batch::UdpRecvBatch::new(pkt_cap);
    let mut admitted = [false; rh_transport::udp_batch::UDP_BATCH_MAX];
    loop {
        let count = tokio::select! {
            r = sock.recv_batch(&mut batch) => match r {
                Ok(n) => n,
                Err(_) => {
                    // 监听 socket 失效:规则级退出。
                    //
                    // ★必须**置位 sock_failed** 再返回,不能只 return。
                    //
                    // 本任务"不 cancel dead"的意图是对的(那不是通道死亡),
                    // 但下行任务仍持有 ctrl_tx:它会最迟在下一个 PING 时机
                    // (≤30s)对已死的写半 send 失败,那里执行 dead.cancel(),
                    // 外层就会误判成通道死亡并重建 —— 而重建出来的新通道在
                    // 同一个坏 socket 上必然立刻再失败,形成永久重建死循环。
                    // 独立信号让外层能把"socket 坏"与"通道坏"分开处理。
                    sock_failed.store(true, Ordering::Relaxed);
                    tracing::warn!(proxy = rt.id, "udp pump: listen socket failed");
                    return;
                }
            },
            // PING/PONG 控制帧:与数据帧共用写半,经单队列保序
            c = ctrl_rx.recv() => {
                match c {
                    Some(f) => {
                        let ok = tokio::select! {
                            r = ch_w.write_frame(&f) => r,
                            _ = dead.cancelled() => false,
                        };
                        if !ok {
                            dead.cancel();
                            return;
                        }
                        last_alive.store(epoch_ms(), std::sync::atomic::Ordering::Relaxed);
                        continue;
                    }
                    None => return, // 下行已退出(它自己处理了自己的死因)
                }
            }
            _ = dead.cancelled() => return,
            _ = rule_cancel.cancelled() => return,
            _ = shutdown.cancelled() => return,
        };
        if count == 0 {
            continue;
        }
        // ★配额击穿后上行也必须停(修前同义:下行早已切,上行此前照常计费转发)。
        if usage.flow_cut.load(std::sync::atomic::Ordering::Relaxed) {
            last_alive.store(epoch_ms(), std::sync::atomic::Ordering::Relaxed);
            continue;
        }
        let mut admitted_count = 0usize;
        let mut total_bytes = 0usize;
        {
            // 准入判定与时间戳刷新合并进整批一次加锁:up/down 两任务在高 pps
            // 下互抢这把锁,拆成多次取锁纯付争抢成本。insert 提前到写之前,
            // 写失败残留的 entry 由通道死亡路径的 clear() 与 retain GC 兜底。
            let now = Instant::now();
            let mut s = sessions.lock().unwrap();
            for (i, (pkt, peer)) in batch.iter().enumerate() {
                let ok = udp_session_admit(state, rt.as_ref(), &mut s, peer);
                admitted[i] = ok;
                if ok {
                    s.insert(peer, now);
                    admitted_count += 1;
                    total_bytes += pkt.len();
                }
            }
        }
        if admitted_count == 0 {
            continue;
        }
        state.metrics.count_user_in(total_bytes);
        rt.bytes_in
            .fetch_add(total_bytes as u64, std::sync::atomic::Ordering::Relaxed);
        usage.add_bytes(total_bytes as u64);
        // B1/P2-7:整批成帧进同一个复用缓冲(各包仍为独立标准 UDP_PACKET 帧,
        // 与 rh-client 线格式完全兼容),再 split().freeze() 零拷贝整批写出。
        up_frame.clear();
        up_frame.reserve(admitted_count * (rh_protocol::frame::HEADER_LEN + 1 + 24) + total_bytes);
        for (i, (pkt, peer)) in batch.iter().enumerate() {
            if !admitted[i] {
                continue;
            }
            addr_buf.clear();
            let _ = write!(addr_buf, "{peer}");
            let payload_len = 1 + addr_buf.len() + pkt.len();
            rh_protocol::encode_frame_header(
                &mut up_frame,
                rh_protocol::FrameType::UDP_PACKET,
                payload_len,
            );
            up_frame.put_u8(addr_buf.len() as u8);
            up_frame.put_slice(addr_buf.as_bytes());
            up_frame.put_slice(pkt);
        }
        let chunk = up_frame.split().freeze();
        // B-1:写阻塞必须可被打断 —— 死链 90s 后下行任务 cancel dead,
        // 本任务不能仍钉在 write 上(修前正是这个内联 await 拖停全局)。
        let ok = tokio::select! {
            r = ch_w.write_bytes(chunk) => r,
            _ = dead.cancelled() => false,
        };
        if !ok {
            dead.cancel();
            return;
        }
        last_alive.store(epoch_ms(), std::sync::atomic::Ordering::Relaxed);
    }
}

/// 控制帧入队(PONG 回执 / PING 保活),**永不无限阻塞**。
///
/// # 为什么不能直接 `ctrl_tx.send(..).await`
///
/// ctrl 通道容量 4,唯一的消费者是上行任务。上行任务在隧道写半上可能被
/// 零窗口**长期卡住**(它对 `write_frame` 只挂了 `dead.cancelled()`,而
/// `dead` 只能由本任务 cancel)。一旦队列被填满,本任务就 park 在
/// `send().await` 上:
///
///   - 不再读隧道帧(`ch_r.read_frame` 轮不到);
///   - `gc.tick()` 轮不到 → **90s 探活判定失效**;
///   - 而 90s 探活正是唯一能在服务端侧判定死链的机制,且只有本任务能
///     cancel `dead` —— 服务端自身的闭环在这里断掉。
///
/// 这正是 B-1 要根治的"分支体内联 await 拖停整个 select 循环",只是换了
/// 位置重现(从 up 的写半换到了 down 的 ctrl 队列)。
///
/// # 语义:丢弃是可接受的
///
/// - PONG 丢:客户端会重新 PING;
/// - PING 丢:下一个 gc 周期(15s)会重发。
///
/// 两者都不影响 90s 探活判定(`last_alive` 由上行任务的真实流量与成功
/// 控制帧刷新,不靠这两个帧保命)。
///
/// # 返回值
///
/// - `true`:已入队,或队列暂时满(丢弃,继续循环);
/// - `false`:**通道已关闭**(上行任务已退出、接收端没了)—— 此时通道确实
///   死了,cancel `dead` 让外层走重建路径。
fn ctrl_send_behavior(err: &mpsc::error::TrySendError<bytes::Bytes>) -> bool {
    match err {
        // 队列满:丢弃,继续。消费者活着,只是暂时跟不上。
        mpsc::error::TrySendError::Full(_) => true,
        // 接收端已 drop:上行任务已退出,写半没了,通道确已死。
        mpsc::error::TrySendError::Closed(_) => false,
    }
}

/// 非阻塞发送一帧控制帧;`false` = 通道已关闭(调用方应 cancel dead 并退出)。
async fn ctrl_send(
    ctrl_tx: &mpsc::Sender<bytes::Bytes>,
    f: bytes::Bytes,
    dead: &tokio_util::sync::CancellationToken,
) -> bool {
    // 先试非阻塞路径(绝大多数情况走这里,零 await)。
    match ctrl_tx.try_send(f) {
        Ok(()) => true,
        Err(e) => {
            if !ctrl_send_behavior(&e) {
                dead.cancel();
                return false;
            }
            // 队列满:下面走有界等待,拿到 PING/PONG 的"尽力送达"机会,
            // 但绝不无限期 park。
            let mpsc::error::TrySendError::Full(f) = e else {
                unreachable!("Closed 已在上面返回");
            };
            // 有界等待:远小于 15s gc 周期,保证探活节奏不被拖坏。
            match tokio::time::timeout(CTRL_SEND_BUDGET, ctrl_tx.send(f)).await {
                Ok(Ok(())) => true,
                Ok(Err(_)) => {
                    dead.cancel();
                    false
                }
                // 超时:队列仍满 → 丢弃该帧,继续循环(不 cancel dead)。
                Err(_) => true,
            }
        }
    }
}

/// 双任务 join 之后外层的走向。
///
/// 抽成纯函数是为了让"哪种失败该重建、哪种该退出"这条**语义**可被
/// 单测锁住,而不必每次都搭真 UDP 通道。
#[derive(Debug, PartialEq, Eq)]
enum UdpPumpVerdict {
    /// 两个任务都因 rule_cancel / shutdown 退出:规则结束。
    RuleExit,
    /// 监听 socket 失效:规则级退出,**不重建通道**。
    SocketFailed,
    /// 通道死亡:退避后重建。
    Rebuild,
}

/// 判定顺序是语义:`sock_failed` 必须先于 `dead` 检查。
///
/// 两者可能同时成立 —— 上行任务因 socket 失效退出后,下行任务最迟在下一个
/// PING 时机对已死的写半 send 失败,那里会 cancel `dead`。若先看 `dead`,
/// 就会把"socket 坏"误判成"通道坏"并重建,而重建出的新通道在同一个坏
/// socket 上必然立刻再失败 —— 这正是"每 ~30s 重建一次"的死循环。
fn udp_pump_verdict(
    sock_failed: &std::sync::atomic::AtomicBool,
    dead: &tokio_util::sync::CancellationToken,
) -> UdpPumpVerdict {
    if sock_failed.load(Ordering::Relaxed) {
        return UdpPumpVerdict::SocketFailed;
    }
    if dead.is_cancelled() {
        return UdpPumpVerdict::Rebuild;
    }
    UdpPumpVerdict::RuleExit
}

/// UDP 泵的周期参数(生产恒用 [`PumpTiming::PROD`])。
///
/// 抽成结构体只为**可测**:探活闭环的正确性要在"90s 内必须收敛"上验证,
/// 而真实阈值让测试至少跑 90s。参数化后测试用毫秒级窗口复现同一条
/// 时序逻辑,生产取值一字未改(见 [`PumpTiming::PROD`])。
#[derive(Clone, Copy, Debug)]
struct PumpTiming {
    /// gc / 保活 / 探活检查的节拍。
    gc_every: Duration,
    /// 距上次发 PING 超过该值就再发一次。
    ping_every: Duration,
    /// 存活时钟超过该值即判定死链(cancel dead)。
    probe_timeout: Duration,
    /// 会话表条目闲置淘汰阈值。
    session_idle: Duration,
}

impl PumpTiming {
    /// 生产取值:15s 节拍 / 30s 保活 / 90s 探活 / 60s 会话淘汰。
    ///
    /// 三个阈值的关系是语义的一部分:探活(90s)必须显著大于保活(30s),
    /// 否则一次 PING 丢失就误杀;节拍(15s)必须整除前两者,否则判定
    /// 粒度漂移。
    const PROD: Self = Self {
        gc_every: Duration::from_secs(15),
        ping_every: Duration::from_secs(30),
        probe_timeout: Duration::from_secs(90),
        session_idle: Duration::from_secs(60),
    };
}

/// 控制帧入队的有界等待上限(见 [`ctrl_send`])。
///
/// 取 100ms:远小于 15s gc 周期(探活节奏不受影响),又足以吃掉"上行
/// 任务恰好在写一帧、队列瞬时满"的抖动 —— 那正是 PING/PONG 值得等一等
/// 的唯一场景。
const CTRL_SEND_BUDGET: Duration = Duration::from_millis(100);

/// 计算"上次发 PING 的时刻"初值:把 `now` 回拨一个 `ping_every`。
///
/// # 为什么需要回拨
///
/// `tokio::time::interval` 的**第一次** tick 立刻返回,此刻距刚初始化的
/// `last_ping_sent` 为 0,首个 gc 走不到保活分支。回拨一个周期后,首个 gc
/// 就会发 PING —— 拥塞场景的回归测试正是靠这一点进入"PING 卡住"的现场。
///
/// # 为什么用 `checked_sub` 而不是直接减
///
/// `Instant - Duration` 在下溢时 **panic**(内部 `expect`,与
/// `checked_sub` 返回 `None` 是同一条件)。`Instant` 的锚点是开机时刻,
/// 所以机器 uptime 小于 `ping_every`(生产 30s)时任务启动就会触发 ——
/// 概率趋近于零(嵌入式 / 快启动 / 容器内时钟异常),但确实是真实可触发的
/// panic,而这条路径完全没有理由让进程崩掉。
///
/// 下溢时以 `now` 为锚:首个 gc tick **不**发 PING,与回拨之前的原始行为
/// 一致,只是保活起点晚一个周期,无害。
///
/// 注:下溢分支无法用真实 `Instant` 构造(`Instant` 无公开构造接口,
/// 也无法在安全 Rust 里伪造"刚开机"的时钟),故只对常规路径做断言,
/// 下溢分支由本注释说明,不引入非移植的时钟 hack。
fn ping_sent_anchor(now: Instant, ping_every: Duration) -> Instant {
    now.checked_sub(ping_every).unwrap_or(now)
}

/// 下行:隧道读半(独占)→ 用户 socket;持会话 GC、PING 保活与 90s 探活。
#[allow(clippy::too_many_arguments)]
async fn udp_pump_down(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    sock: &Arc<UdpSocket>,
    ch_r: UdpChanReader,
    ctrl_tx: mpsc::Sender<bytes::Bytes>,
    sessions: &Arc<std::sync::Mutex<std::collections::HashMap<SocketAddr, Instant>>>,
    last_alive: &Arc<std::sync::atomic::AtomicI64>,
    usage: &Arc<crate::state::ClientUsage>,
    dead: &tokio_util::sync::CancellationToken,
    rule_cancel: &tokio_util::sync::CancellationToken,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    udp_pump_down_with(
        state,
        rt,
        sock,
        ch_r,
        ctrl_tx,
        sessions,
        last_alive,
        usage,
        dead,
        rule_cancel,
        shutdown,
        PumpTiming::PROD,
    )
    .await
}

fn push_udp_down_packet(
    batch_items: &mut Vec<(bytes::Bytes, SocketAddr)>,
    valid_seen: &mut bool,
    payload: bytes::Bytes,
) {
    if let Some((src, _data)) = rh_protocol::message::udp_packet::decode(&payload) {
        let offset = 1 + src.len();
        if let Ok(addr) = src.parse::<SocketAddr>() {
            batch_items.push((payload.slice(offset..), addr));
        }
        *valid_seen = true;
    }
}

async fn handle_down_non_udp_frame(
    ty: rh_protocol::FrameType,
    framed_pong: &std::sync::OnceLock<bytes::Bytes>,
    ctrl_tx: &mpsc::Sender<bytes::Bytes>,
    dead: &tokio_util::sync::CancellationToken,
    last_alive: &std::sync::atomic::AtomicI64,
) -> bool {
    if ty == rh_protocol::FrameType::PING {
        let pong = framed_pong.get_or_init(|| {
            rh_protocol::frame::encode_frame_bytes(
                rh_protocol::FrameType::PONG,
                &serde_json::to_vec(&rh_protocol::message::Pong {
                    ts_ms: 0,
                    probe: true,
                })
                .unwrap(),
            )
        });
        if !ctrl_send(ctrl_tx, pong.clone(), dead).await {
            return false;
        }
    }
    last_alive.store(epoch_ms(), Ordering::Relaxed);
    true
}

/// [`udp_pump_down`] 的本体,周期参数可注入(生产恒 `PumpTiming::PROD`)。
#[allow(clippy::too_many_arguments)]
async fn udp_pump_down_with(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    sock: &Arc<UdpSocket>,
    mut ch_r: UdpChanReader,
    ctrl_tx: mpsc::Sender<bytes::Bytes>,
    sessions: &Arc<std::sync::Mutex<std::collections::HashMap<SocketAddr, Instant>>>,
    last_alive: &Arc<std::sync::atomic::AtomicI64>,
    usage: &Arc<crate::state::ClientUsage>,
    dead: &tokio_util::sync::CancellationToken,
    rule_cancel: &tokio_util::sync::CancellationToken,
    shutdown: &tokio_util::sync::CancellationToken,
    timing: PumpTiming,
) {
    use std::sync::atomic::Ordering;
    // 默认 Chunks 路径从不向 fbuf 读入字节;仅回退 Stream 路径才需要 64KiB 读缓冲。
    let mut fbuf = if matches!(ch_r, UdpChanReader::Stream(_)) {
        bytes::BytesMut::with_capacity(64 * 1024)
    } else {
        bytes::BytesMut::new()
    };
    let mut batch_items: Vec<(bytes::Bytes, SocketAddr)> =
        Vec::with_capacity(rh_transport::udp_batch::UDP_BATCH_MAX);
    let dummy_addr = SocketAddr::from(([0, 0, 0, 0], 0));
    let mut gc = tokio::time::interval(timing.gc_every);
    let mut last_ping_sent = ping_sent_anchor(Instant::now(), timing.ping_every);
    let alive = || last_alive.load(Ordering::Relaxed);
    // PING/PONG 载荷恒定,成帧一次缓存
    let framed_ping = std::sync::OnceLock::new();
    let framed_pong = std::sync::OnceLock::new();
    loop {
        tokio::select! {
            r = ch_r.read_frame(&mut fbuf) => {
                match r {
                    Ok((rh_protocol::FrameType::UDP_PACKET, p)) => {
                        batch_items.clear();
                        let mut frames_drained = 1usize;
                        let mut valid_seen = false;
                        push_udp_down_packet(&mut batch_items, &mut valid_seen, p);
                        let mut trailing_frame: Option<rh_protocol::FrameType> = None;
                        let mut trailing_err = false;
                        while frames_drained < rh_transport::udp_batch::UDP_BATCH_MAX {
                            match ch_r.try_read_frame(&mut fbuf).await {
                                Ok(Some((rh_protocol::FrameType::UDP_PACKET, p2))) => {
                                    frames_drained += 1;
                                    push_udp_down_packet(&mut batch_items, &mut valid_seen, p2);
                                }
                                Ok(Some((ty, _))) => {
                                    trailing_frame = Some(ty);
                                    break;
                                }
                                Ok(None) => break,
                                Err(_) => {
                                    trailing_err = true;
                                    break;
                                }
                            }
                        }
                        if !batch_items.is_empty() && !usage.flow_cut.load(Ordering::Relaxed) {
                            let mut out_arr: [(&[u8], SocketAddr); rh_transport::udp_batch::UDP_BATCH_MAX] =
                                [(&[], dummy_addr); rh_transport::udp_batch::UDP_BATCH_MAX];
                            let mut out_len = 0usize;
                            let mut total_bytes = 0usize;
                            {
                                // 与上行泵同款:整批准入 + 时间戳刷新一次加锁完成。
                                // send_to_batch 的错误沿用原丢包语义忽略,insert 提前后等价。
                                let now = Instant::now();
                                let mut s = sessions.lock().unwrap();
                                for (data, addr) in &batch_items {
                                    if udp_session_admit(state, rt.as_ref(), &mut s, *addr) {
                                        s.insert(*addr, now);
                                        total_bytes += data.len();
                                        out_arr[out_len] = (data.as_ref(), *addr);
                                        out_len += 1;
                                    }
                                }
                            }
                            if out_len > 0 {
                                let _ = rh_transport::udp_batch::send_to_batch(sock, &out_arr[..out_len]).await;
                                state.metrics.count_user_out(total_bytes);
                                rt.bytes_out.fetch_add(total_bytes as u64, Ordering::Relaxed);
                                usage.add_bytes(total_bytes as u64);
                            }
                        }
                        if valid_seen {
                            last_alive.store(epoch_ms(), Ordering::Relaxed);
                        }
                        if let Some(ty) = trailing_frame {
                            if !handle_down_non_udp_frame(ty, &framed_pong, &ctrl_tx, dead, last_alive).await {
                                break;
                            }
                        }
                        if trailing_err {
                            dead.cancel();
                            break;
                        }
                    }
                    Ok((ty, _)) => {
                        if !handle_down_non_udp_frame(ty, &framed_pong, &ctrl_tx, dead, last_alive).await {
                            break;
                        }
                    }
                    Err(_) => {
                        // EOF/错误:通道死亡
                        dead.cancel();
                        break;
                    }
                }
            }
            _ = gc.tick() => {
                // 会话表淘汰必须在通道存活期间执行(源地址轮换的对端会无界积累)
                let now = Instant::now();
                {
                    let mut s = sessions.lock().unwrap();
                    s.retain(|_, t| now.duration_since(*t) < timing.session_idle);
                    if s.capacity() > 1024 && s.len() * 4 < s.capacity() {
                        s.shrink_to_fit();
                    }
                }
                // ★保活与探活挂在固定 interval 上(流量无关);修前曾有
                // sleep 分支被高频事件饿死的缺陷,此结构保持 interval 版本。
                if now.duration_since(last_ping_sent) >= timing.ping_every {
                    let ping = framed_ping.get_or_init(|| {
                        rh_protocol::frame::encode_frame_bytes(
                            rh_protocol::FrameType::PING,
                            &serde_json::to_vec(&rh_protocol::message::Ping { ts_ms: 0, probe: true }).unwrap(),
                        )
                    });
                    if !ctrl_send(&ctrl_tx, ping.clone(), dead).await {
                        break;
                    }
                    last_ping_sent = now;
                }
                if epoch_ms() - alive() > timing.probe_timeout.as_millis() as i64 {
                    dead.cancel(); // 探活超时:通道死亡
                    break;
                }
            }
            _ = dead.cancelled() => break,
            _ = rule_cancel.cancelled() => break,
            _ = shutdown.cancelled() => break,
        }
    }
}

fn conv_proxy_proto(v: rh_protocol::ProxyProtoVersion) -> rh_protocol::message::ProxyProto {
    match v {
        rh_protocol::ProxyProtoVersion::None => rh_protocol::message::ProxyProto::None,
        rh_protocol::ProxyProtoVersion::V1 => rh_protocol::message::ProxyProto::V1,
        rh_protocol::ProxyProtoVersion::V2 => rh_protocol::message::ProxyProto::V2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    /// round-34:池取用必须是 FIFO——先建好的通道先被取走。
    ///
    /// 修前用 `Vec::pop()`(LIFO):每次取走最后建好的那条,先建好的
    /// 长期沉底直到过期。这既是公平性问题,也让"预热完成但尚未验证"
    /// 的新通道总是被优先启用。
    #[tokio::test]
    async fn tcp_pool_hands_out_channels_fifo() {
        use crate::state::TcpPool;
        use std::sync::atomic::Ordering;
        let pool = TcpPool::new(4);
        pool.epoch.store(7, Ordering::Relaxed);
        // 按建立顺序压入 1、2、3(用内容区分身份)
        for tag in 1u8..=3 {
            let (a, b) = tokio::io::duplex(64);
            drop(b);
            pool.push_ready_for_test(7, tag as u64, Box::new(a) as BoxedIo);
        }
        // 依次取三次:必须按 1、2、3 的顺序(标签即 request_id)
        for expect in 1u64..=3 {
            let (epoch, rid, _io) = pool
                .pop_ready_raw_for_test()
                .expect("pool must not be empty");
            assert_eq!(epoch, 7, "epoch 必须匹配");
            assert_eq!(rid, expect, "FIFO:第 {expect} 次取用应拿到第 {expect} 条");
        }
        assert_eq!(pool.ready_len(), 0, "三次取用后池应清空");
    }

    /// 回归:等待队列按 FIFO 交付,且遇到已超时放弃的死 waiter 时必须顺延交付给
    /// 下一个存活 waiter,绝不得提前塞回 ready 让存活 waiter 干等。
    #[tokio::test]
    async fn tcp_pool_waiters_fifo_and_skips_dropped_waiter() {
        use crate::state::TcpPool;
        let pool = TcpPool::new(4);
        let (_w1, rx1) = pool.pop_ready_or_wait(1).err().unwrap();
        let (_w2, rx2) = pool.pop_ready_or_wait(1).err().unwrap();
        let (_w3, rx3) = pool.pop_ready_or_wait(1).err().unwrap();
        // 模拟最早的 w1 超时放弃
        drop(rx1);

        // 抵达 1 条通道:跳过死 waiter w1,直接 FIFO 交付给存活的 w2(而非 w3,也不回 ready)
        let (a, _b) = tokio::io::duplex(64);
        assert!(pool.deliver_or_push(1, 10, 0, Box::new(a)));
        assert_eq!(
            pool.ready_len(),
            0,
            "通道应直接交付存活 waiter,不得滞留 ready"
        );
        assert!(rx2.await.is_ok(), "FIFO:应顺延交付给 w2");

        // 再抵达 1 条通道:交付给 w3
        let (c, _d) = tokio::io::duplex(64);
        assert!(pool.deliver_or_push(1, 11, 0, Box::new(c)));
        assert!(rx3.await.is_ok(), "应交付给 w3");
    }

    /// 回归:reserve_refill 原子预占防 TOCTOU 超额签发;deliver_or_push 锁内拒收旧 epoch 通道。
    #[tokio::test]
    async fn tcp_pool_reserve_refill_atomic_and_rejects_stale_epoch() {
        use crate::state::TcpPool;
        use std::sync::atomic::Ordering;
        let pool = TcpPool::new(4);
        assert_eq!(pool.reserve_refill(1), 4, "空池应一次性预占 4 个名额");
        assert_eq!(pool.reserve_refill(1), 0, "名额已满,并发二次预占必须返回 0");
        assert_eq!(pool.inflight.load(Ordering::Acquire), 4);

        // 切换到新会话 epoch=2:inflight 清零,再登记新 waiter
        let (_w, mut rx) = pool.pop_ready_or_wait(2).err().unwrap();
        assert_eq!(pool.inflight.load(Ordering::Acquire), 1);

        // 旧会话 epoch=1 晚到的通道必须被锁内拒绝:既不递减新 epoch inflight 也不交付新 waiter
        let (stale_a, _stale_b) = tokio::io::duplex(64);
        assert!(!pool.deliver_or_push(1, 99, 0, Box::new(stale_a)));
        assert_eq!(
            pool.inflight.load(Ordering::Acquire),
            1,
            "旧通道不得误减新 inflight"
        );
        assert_eq!(pool.ready_len(), 0, "旧通道不得污染 ready");
        assert!(rx.try_recv().is_err(), "旧通道不得交付给新会话 waiter");
    }

    /// 回归:多载体通道乱序扎堆抵达入池([c1, c1, c2, c2])时,连续取出必须按载体交错均衡。
    #[tokio::test]
    async fn tcp_pool_pop_interleaves_carriers_even_when_arriving_clustered() {
        use crate::state::TcpPool;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let pool = TcpPool::new(4);
        assert_eq!(pool.reserve_refill(1), 4);
        // 模拟 c1 的 2 条先抵达、c2 的 2 条后抵达
        for (req_id, carrier_id, tag) in [(1, 1, 11u8), (2, 1, 12u8), (3, 2, 21u8), (4, 2, 22u8)] {
            let (a, mut b) = tokio::io::duplex(64);
            b.write_all(&[tag]).await.unwrap();
            assert!(pool.deliver_or_push(1, req_id, carrier_id, Box::new(a)));
        }

        let mut tags = Vec::new();
        for _ in 0..4 {
            let mut s = pool.pop_ready_or_wait(1).ok().unwrap();
            let mut buf = [0u8; 1];
            s.read_exact(&mut buf).await.unwrap();
            tags.push(buf[0]);
        }
        assert_eq!(
            tags,
            vec![11, 21, 12, 22],
            "乱序扎堆入池的 [c1,c1,c2,c2] 必须按载体交错弹出为 [c1,c2,c1,c2]"
        );
    }

    /// R1.2:`TcpPool` 弹出与入池双过滤死载体流及单流对端已 FIN 关闭的流(覆盖 `QuotaIo` 包装),
    /// 不交付给存活 waiter、不入 ready,并正确回收 `QuotaIo` 与 `inflight` 计数。
    #[tokio::test]
    async fn r1_2_tcp_pool_filters_dead_carrier_and_closed_stream_on_pop_and_deliver() {
        use crate::control::QuotaIo;
        use crate::session::Session;
        use crate::state::TcpPool;
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (qtx, _qrx) = tokio::sync::mpsc::channel(8);
        let sess = Session::new(
            "c1".into(),
            "sid1".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            qtx,
        );

        // 1) 载体 A:开 1 条流后将载体 A 关停置死
        let (ca, sa) = tokio::io::duplex(64 * 1024);
        let cli_a = rh_transport::wrap_stream_as_client(Box::new(ca), true, 16);
        let srv_a = rh_transport::wrap_stream_as_server(Box::new(sa), true, 16);
        let mut cli_sa = cli_a.open_stream().await.unwrap();
        cli_sa.write_all(b"A").await.unwrap();
        let srv_sa = srv_a.accept().await.unwrap();

        // 2) 载体 B(保持存活):开 2 条流,其中流 B1 客户端发 FIN 关闭,流 B2 保持健康打开
        let (cb, sb) = tokio::io::duplex(64 * 1024);
        let cli_b = rh_transport::wrap_stream_as_client(Box::new(cb), true, 16);
        let srv_b = rh_transport::wrap_stream_as_server(Box::new(sb), true, 16);
        let mut cli_sb1 = cli_b.open_stream().await.unwrap();
        cli_sb1.write_all(b"1").await.unwrap();
        let srv_sb1 = srv_b.accept().await.unwrap();
        let mut cli_sb2 = cli_b.open_stream().await.unwrap();
        cli_sb2.write_all(b"2").await.unwrap();
        let srv_sb2 = srv_b.accept().await.unwrap();

        // 预先对载体 10 弹出一次,使 recent_carriers 包含 10,验证稍后过滤死载体 10 时会将其清理。
        let (ca0, sa0) = tokio::io::duplex(64 * 1024);
        let cli_a0 = rh_transport::wrap_stream_as_client(Box::new(ca0), true, 16);
        let srv_a0 = rh_transport::wrap_stream_as_server(Box::new(sa0), true, 16);
        let mut cli_sa0 = cli_a0.open_stream().await.unwrap();
        cli_sa0.write_all(b"0").await.unwrap();
        let srv_sa0 = srv_a0.accept().await.unwrap();
        // 同时验证 PrependedIo 包装穿透
        let prepended_dead_probe = rh_transport::PrependedIo::wrap(srv_sa0, b"p".to_vec());
        assert!(!rh_transport::is_mux_stream_dead_or_closed(
            &prepended_dead_probe
        ));
        let pool = TcpPool::new(4);
        assert_eq!(pool.reserve_refill(1), 4);
        assert_eq!(
            pool.deliver_or_push_counted(1, 100, 10, prepended_dead_probe),
            (true, 0)
        );
        let (first_pop, first_dead) = pool.pop_ready_or_wait_counted(1);
        assert_eq!(first_dead, 0);
        let popped_prepended = first_pop.ok().unwrap();
        srv_a0.shutdown_all();
        assert!(
            rh_transport::is_mux_stream_dead_or_closed(&popped_prepended),
            "is_mux_stream_dead_or_closed 必须穿透 PrependedIo 识别已死载体"
        );
        drop(popped_prepended);

        assert_eq!(pool.reserve_refill(1), 1);
        sess.data_conn_count.fetch_add(3, Ordering::Relaxed);
        assert_eq!(
            pool.deliver_or_push_counted(1, 1, 10, QuotaIo::new(srv_sa, sess.clone())),
            (true, 0)
        );
        assert_eq!(
            pool.deliver_or_push_counted(1, 2, 20, QuotaIo::new(srv_sb1, sess.clone())),
            (true, 0)
        );
        assert_eq!(
            pool.deliver_or_push_counted(1, 3, 20, QuotaIo::new(srv_sb2, sess.clone())),
            (true, 0)
        );

        // 现在杀死载体 A,并仅关闭流 B1(载体 B 仍存活)
        srv_a.shutdown_all();
        cli_sb1.shutdown().await.unwrap();
        // 借助同载体 B 的探针流做顺序栅栏(最多 2s,避免固定 sleep 抖动):
        // yamux RecvWorker 顺序处理线缆帧,在 B1 的 FIN 之后发出的新流 SYN 被服务端 accept,
        // 即证明 B1 的 FIN 已被 RecvWorker 消费并把流状态置为 RecvClosed。
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut fence = cli_b.open_stream().await.unwrap();
            fence.write_all(b"F").await.unwrap();
            let _srv_fence = srv_b.accept().await.unwrap();
        })
        .await
        .expect("B1 FIN 应在 2s 内经 yamux RecvWorker 落地");

        let (pop_res, dead_filtered) = pool.pop_ready_or_wait_counted(1);
        assert_eq!(
            dead_filtered, 2,
            "应过滤掉死载体 A 与单流 FIN 的 B1 共 2 条"
        );
        let mut healthy = pop_res.ok().expect("必须跳过死流并返回健康流 B2");
        let mut tag = [0u8; 1];
        healthy.read_exact(&mut tag).await.unwrap();
        assert_eq!(&tag, b"2", "必须命中健康流 B2");
        assert_eq!(pool.ready_len(), 0);
        // 死载体 10 应已从 recent_carriers 清理(仅留刚弹出的健康载体 20):
        // 若先入 20 再入 10,由于 10 已不在 recent_carriers(rank=0)而 20 在其中(rank>=1),
        // 下次弹出必须优先弹出 10("X")而非 FIFO 队首的 20("Y")。
        {
            let (mut c10, s10) = tokio::io::duplex(1024);
            let (mut c20, s20) = tokio::io::duplex(1024);
            c10.write_all(b"X").await.unwrap();
            c20.write_all(b"Y").await.unwrap();
            assert_eq!(pool.reserve_refill(1), 3);
            assert!(pool.deliver_or_push(1, 201, 20, Box::new(s20)));
            assert!(pool.deliver_or_push(1, 202, 10, Box::new(s10)));
            let (p_next, _) = pool.pop_ready_or_wait_counted(1);
            let mut first = p_next.ok().unwrap();
            let mut b = [0u8; 1];
            first.read_exact(&mut b).await.unwrap();
            assert_eq!(
                &b, b"X",
                "死载体 10 从 recent_carriers 清理后应以 rank=0 优先于载体 20 弹出"
            );
            let (p_rest, _) = pool.pop_ready_or_wait_counted(1);
            let _ = p_rest.ok().unwrap();
        }
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "被过滤的 2 条 QuotaIo 必须在锁外 drop 并归还配额"
        );
        drop(healthy);
        assert_eq!(sess.data_conn_count.load(Ordering::Relaxed), 0);

        // 3) deliver_or_push 入池拦截已死流:不交付给存活 waiter,不入 ready,inflight 正常减 1
        let (cc, sc) = tokio::io::duplex(64 * 1024);
        let cli_c = rh_transport::wrap_stream_as_client(Box::new(cc), true, 16);
        let srv_c = rh_transport::wrap_stream_as_server(Box::new(sc), true, 16);
        let mut cli_sc = cli_c.open_stream().await.unwrap();
        cli_sc.write_all(b"C").await.unwrap();
        let srv_sc = srv_c.accept().await.unwrap();
        srv_c.shutdown_all();

        let (_wid, mut rx) = pool.pop_ready_or_wait(1).err().unwrap();
        let inflight_before = pool.inflight.load(Ordering::Acquire);
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let (acc, dead_on_deliver) =
            pool.deliver_or_push_counted(1, 9, 30, QuotaIo::new(srv_sc, sess.clone()));
        assert!(acc);
        assert_eq!(dead_on_deliver, 1, "deliver_or_push 必须锁内拦截死流");
        assert_eq!(pool.ready_len(), 0);
        assert_eq!(pool.inflight.load(Ordering::Acquire), inflight_before - 1);
        assert_eq!(sess.data_conn_count.load(Ordering::Relaxed), 0);
        assert!(
            rx.try_recv().is_err(),
            "死流绝不得交付给正在等待的存活 waiter"
        );
    }

    /// R1.2:`acquire_assigned_channel` 首次写 `START_FORWARD` 失败时重试 1 次成功并计数;
    /// 客户端离线时重试等待受 ≤2s 上限截断(即便 `pool_wait_timeout_ms = 10_000`)。
    #[tokio::test]
    async fn r1_2_acquire_assigned_channel_retries_once_and_bounds_offline_timeout() {
        use crate::session::Session;
        use crate::state::TcpPool;

        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(crate::config::ServerConfig::default(), db));
        let (qtx, _qrx) = tokio::sync::mpsc::channel(8);
        let sess = Session::new(
            "c-retry".into(),
            "sid-retry".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            qtx,
        );
        state.sessions.register(sess.clone());

        let spec: rh_protocol::ProxySpec = serde_json::from_value(serde_json::json!({
            "id": 901,
            "name": "retry-tcp",
            "kind": "tcp",
            "client_id": "c-retry",
            "target_host": "127.0.0.1",
            "target_port": 80,
            "bind_port": 0
        }))
        .unwrap();
        let rt = Arc::new(ProxyRuntime::new(spec.id, "c-retry".into(), spec));
        let pool = Arc::new(TcpPool::new(2));
        let _ = rt.pool.set(pool.clone());

        // 1) 首次通道已关闭,池中有 1 条健康通道 → 重试 1 次成功并记 start_forward_retry{result="ok"}
        let (dead_ch, dead_peer) = tokio::io::duplex(64);
        drop(dead_peer);
        let (good_ch, mut good_peer) = tokio::io::duplex(1024);
        assert_eq!(pool.reserve_refill(1), 2);
        assert!(pool.deliver_or_push(1, 1, 1, Box::new(good_ch)));

        let payload = b"{\"proxy_id\":901}";
        let assigned = acquire_assigned_channel(&state, &rt, Some(Box::new(dead_ch)), payload)
            .await
            .expect("重试 1 次应命中健康通道并写帧成功");
        let mut rbuf = bytes::BytesMut::with_capacity(256);
        let (ty, got) = rh_protocol::read_frame(&mut good_peer, &mut rbuf)
            .await
            .unwrap();
        assert_eq!(ty, FrameType::START_FORWARD);
        assert_eq!(got.as_ref(), payload);
        assert_eq!(
            state
                .metrics
                .start_forward_retry_total
                .with_label_values(&["ok"])
                .get(),
            1
        );
        drop(assigned);

        // 2a) 池空且控制队列无人响应(模拟离线):`pool_wait_timeout_ms = 10_000`,
        //     重试等待必须受 ≤2s 上限截断(而非等满 10s)
        state.pool_wait_timeout_ms.store(10_000, Ordering::Relaxed);
        let (dead_ch2, dead_peer2) = tokio::io::duplex(64);
        drop(dead_peer2);
        let t0 = Instant::now();
        let res = acquire_assigned_channel(&state, &rt, Some(Box::new(dead_ch2)), payload).await;
        let elapsed = t0.elapsed();
        assert!(res.is_none());
        assert!(
            elapsed >= Duration::from_millis(1800) && elapsed < Duration::from_millis(2600),
            "离线重试等待必须精确落在 2s 截断窗口内(而非立即返回或等满 10s),实际 {elapsed:?}"
        );
        assert_eq!(
            state
                .metrics
                .start_forward_retry_total
                .with_label_values(&["failed"])
                .get(),
            1
        );

        // 2b) 当 `pool_wait_timeout_ms = 150` 小于 2s 时,按较小值 150ms 截断
        state.pool_wait_timeout_ms.store(150, Ordering::Relaxed);
        let (dead_ch3, dead_peer3) = tokio::io::duplex(64);
        drop(dead_peer3);
        let t1 = Instant::now();
        let res2 = acquire_assigned_channel(&state, &rt, Some(Box::new(dead_ch3)), payload).await;
        let elapsed2 = t1.elapsed();
        assert!(res2.is_none());
        assert!(
            elapsed2 >= Duration::from_millis(100) && elapsed2 < Duration::from_millis(600),
            "pool_wait_timeout_ms=150 时重试等待必须按较小值截断,实际 {elapsed2:?}"
        );
        assert_eq!(
            state
                .metrics
                .start_forward_retry_total
                .with_label_values(&["failed"])
                .get(),
            2
        );

        // 3) 取消安全回归(`PoolWaiterGuard`):在等待 `rx` 期间中止 `get_channel_with_timeout`,
        //    守卫必须摘除已取消的 waiter,后续 `deliver_or_push` 直接入 ready 而非落入死 waiter。
        state.pool_wait_timeout_ms.store(5_000, Ordering::Relaxed);
        {
            let cancel_fut = get_channel_with_timeout(&state, &rt, 5_000);
            let _ = tokio::time::timeout(Duration::from_millis(30), cancel_fut).await;
        }
        let (fresh_ch, _fresh_peer) = tokio::io::duplex(256);
        assert!(pool.deliver_or_push(1, 777, 1, Box::new(fresh_ch)));
        assert_eq!(
            pool.ready_len(),
            1,
            "取消后的 waiter 必须已被 PoolWaiterGuard 摘除,新通道应进入 ready 队列"
        );
    }

    /// R3.4(服务端真路径闭环):真实 `rh-server` 的 `AppState` + `TcpPool`(预热空闲流池) +
    /// `QuotaIo` + `acquire_assigned_channel` + `Metrics::tcp_pool_dead_filtered` 对接多载体
    /// 客户端池(50ms tick / 200ms TTL,真实 `drain_idle_cancel` FIN 冲刷),在持续并发流量下完成
    /// >= 2 次 Make-Before-Break 载体轮换,验证:
    /// 1) 全部并发请求 0 失败;
    /// 2) 真实 `TcpPool` 死流过滤指标 `tcp_pool_dead_filtered > 0`;
    /// 3) 静置后客户端与服务端存活载体均回归 2 且 `QuotaIo` 归零(0 泄漏)。
    #[tokio::test]
    async fn r3_4_real_server_tcp_pool_survives_make_before_break_rotations() {
        use crate::control::QuotaIo;
        use crate::session::Session;
        use crate::state::TcpPool;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(crate::config::ServerConfig::default(), db));
        let (qtx, mut qrx) = tokio::sync::mpsc::channel::<rh_protocol::ServerMessage>(128);
        let sess = Session::new(
            "c-r3-4-srv".into(),
            "sid-r3-4-srv".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            qtx,
        );
        state.sessions.register(sess.clone());

        let spec: rh_protocol::ProxySpec = serde_json::from_value(serde_json::json!({
            "id": 950,
            "name": "r3-4-srv-tcp",
            "kind": "tcp",
            "client_id": "c-r3-4-srv",
            "target_host": "127.0.0.1",
            "target_port": 80,
            "bind_port": 0
        }))
        .unwrap();
        let rt = Arc::new(ProxyRuntime::new(spec.id, "c-r3-4-srv".into(), spec));
        let tcp_pool = Arc::new(TcpPool::new(4));
        let _ = rt.pool.set(tcp_pool.clone());

        // 建立真实 loopback 双载体池(服务端 YamuxMultiplexerPool::new_server + 客户端 YamuxMultiplexerPool::new_client)
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tcfg = rh_transport::ClientTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            server_addr: addr,
            multiplex: true,
            tls: rh_transport::TlsClientOptions::default(),
            proxy_url: None,
            alpn: Vec::new(),
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: None,
            peer_cert_sink_all: None,
        };

        let srv_acc_init = tokio::spawn(async move {
            let (s0, _) = listener.accept().await.unwrap();
            let (s1, _) = listener.accept().await.unwrap();
            let m0 = rh_transport::YamuxMultiplexer::new_server_for_test(Box::new(s0), 128);
            let m1 = rh_transport::YamuxMultiplexer::new_server_for_test(Box::new(s1), 128);
            (
                listener,
                Arc::new(rh_transport::YamuxMultiplexerPool::new_server(vec![m0, m1])),
            )
        });
        let cm0 = rh_transport::dial_client_mux(&tcfg, 1).await.unwrap();
        let cm1 = rh_transport::dial_client_mux(&tcfg, 1).await.unwrap();
        let (listener, srv_pool) = srv_acc_init.await.unwrap();

        let cli_pool = Arc::new(rh_transport::YamuxMultiplexerPool::new_client(
            vec![cm0, cm1],
            None,
        ));
        cli_pool.isolate_control_carrier(1);

        let rotations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let rotations_c = rotations.clone();
        let shutdown = tokio_util::sync::CancellationToken::new();

        // 服务端后台接受轮换新载体并经 attach_carrier_with_cap 聚合进 srv_pool
        let srv_pool_acc = srv_pool.clone();
        let sd_acc = shutdown.clone();
        let acc_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sd_acc.cancelled() => break,
                    res = listener.accept() => {
                        let Ok((sock, _)) = res else { break };
                        let smux = rh_transport::YamuxMultiplexer::new_server_for_test(Box::new(sock), 128);
                        let _ = srv_pool_acc.attach_carrier_with_cap(smux, 8).await;
                        rotations_c.fetch_add(1, Ordering::AcqRel);
                    }
                }
            }
        });

        let dial_tcfg = tcfg.clone();
        let dialer: rh_transport::PoolRedial = Arc::new(move || {
            let tc = dial_tcfg.clone();
            Box::pin(async move { rh_transport::dial_client_mux(&tc, 1).await })
        });
        let mut rcfg = rh_transport::RuntimePoolConfig::new(2, 8);
        rcfg.is_wan = true;
        rcfg.rotate_enabled = true;
        rcfg.elastic = false;
        rcfg.rotate_min_lifetime = Duration::from_millis(180);
        rcfg.rotate_max_lifetime = Duration::from_millis(180);
        rcfg.rotate_min_streams = 0;
        rcfg.rotate_max_streams = 0;
        rcfg.timing.watch_tick = Duration::from_millis(50);
        rcfg.timing.drain_settle_grace = Duration::from_millis(60);
        rcfg.timing.idle_fin_flush_grace = Duration::from_millis(50);
        rcfg.timing.rotate_cooldown = Duration::from_millis(40);
        cli_pool.activate_runtime_pool(1, Some(dialer), rcfg).await;

        // 模拟真实客户端响应服务端 CreateDataChannel 帧:经 cli_pool.open_stream_for_pooled 开预热流,
        // 写 DATA_CHANNEL_HELLO,然后像真实 open_data_channel 一样 select! 等待 START_FORWARD 或 drain_tok.cancelled()!
        let cli_pool_c = cli_pool.clone();
        let sd_cli = shutdown.clone();
        let cli_worker = tokio::spawn(async move {
            while let Some(msg) = tokio::select! {
                _ = sd_cli.cancelled() => None,
                v = qrx.recv() => v,
            } {
                let rh_protocol::ServerMessage::CreateDataChannel(req) = msg else {
                    continue;
                };
                let pool_k = cli_pool_c.clone();
                tokio::spawn(async move {
                    let Ok(mut st) = pool_k.open_stream_for_pooled(950).await else {
                        return;
                    };
                    let hello = rh_protocol::message::DataChannelHello {
                        session_id: "sid-r3-4-srv".into(),
                        request_id: req.request_id,
                    };
                    if rh_protocol::write_frame(
                        &mut st,
                        FrameType::DATA_CHANNEL_HELLO,
                        &serde_json::to_vec(&hello).unwrap(),
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                    let drain_tok = rh_transport::mux_stream_drain_token(&st);
                    let mut rbuf = bytes::BytesMut::with_capacity(256);
                    let got = match drain_tok {
                        Some(tok) => tokio::select! {
                            biased;
                            r = rh_protocol::read_frame(&mut st, &mut rbuf) => r,
                            _ = tok.cancelled() => {
                                let _ = st.shutdown().await;
                                return;
                            }
                        },
                        None => rh_protocol::read_frame(&mut st, &mut rbuf).await,
                    };
                    let Ok((FrameType::START_FORWARD, _)) = got else {
                        return;
                    };
                    rh_transport::activate_mux_stream(&st);
                    let mut echo = [0u8; 8];
                    if st.read_exact(&mut echo).await.is_ok() {
                        let _ = st.write_all(&echo).await;
                        let _ = st.shutdown().await;
                    }
                });
            }
        });

        // 模拟真实服务端接受数据通道并经 `tcp_pool.deliver_or_push_counted` + `QuotaIo` 交付给 `get_channel`
        let srv_pool_d = srv_pool.clone();
        let state_d = state.clone();
        let sess_d = sess.clone();
        let tcp_pool_d = tcp_pool.clone();
        let sd_srv = shutdown.clone();
        let srv_data_worker = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sd_srv.cancelled() => break,
                    res = srv_pool_d.accept_stream() => {
                        let Ok(mut st) = res else { break };
                        let st_ref = state_d.clone();
                        let se_ref = sess_d.clone();
                        let tp_ref = tcp_pool_d.clone();
                        tokio::spawn(async move {
                            let mut rbuf = bytes::BytesMut::with_capacity(256);
                            let Ok((FrameType::DATA_CHANNEL_HELLO, raw)) =
                                rh_protocol::read_frame(&mut st, &mut rbuf).await
                            else {
                                return;
                            };
                            let Ok(hello) = serde_json::from_slice::<rh_protocol::message::DataChannelHello>(&raw) else {
                                return;
                            };
                            let cid = rh_transport::mux_stream_carrier_id(&st);
                            let _ = se_ref.take_pending_request(hello.request_id).await;
                            se_ref.data_conn_count.fetch_add(1, Ordering::Relaxed);
                            let wrapped = QuotaIo::new(st, se_ref);
                            let (_, dead) = tp_ref.deliver_or_push_counted(1, hello.request_id, cid, wrapped);
                            if dead > 0 {
                                st_ref.metrics.count_tcp_pool_dead_filtered(dead);
                            }
                        });
                    }
                }
            }
        });

        // 持续通过真实 `acquire_assigned_channel` 发起并发请求直至完成 >= 2 次 Make-Before-Break 轮换
        let payload = br#"{"proxy_id":950,"target_host":"127.0.0.1","target_port":80}"#;
        let deadline = Instant::now() + Duration::from_secs(8);
        let mut total_ok = 0usize;
        while Instant::now() < deadline {
            let mut batch = Vec::new();
            for _ in 0..4 {
                let st = state.clone();
                let r = rt.clone();
                batch.push(tokio::spawn(async move {
                    let mut ch = acquire_assigned_channel(&st, &r, None, payload)
                        .await
                        .ok_or("acquire_assigned_channel returned None")?;
                    ch.write_all(b"pingpong")
                        .await
                        .map_err(|_| "write pingpong failed")?;
                    let mut resp = [0u8; 8];
                    ch.read_exact(&mut resp)
                        .await
                        .map_err(|_| "read pingpong failed")?;
                    if &resp != b"pingpong" {
                        return Err("echo mismatch");
                    }
                    let _ = ch.shutdown().await;
                    Ok::<(), &'static str>(())
                }));
            }
            for h in batch {
                h.await
                    .unwrap()
                    .expect("真实服务端 TcpPool 在轮换期间必须 0 失败");
                total_ok += 1;
            }
            if rotations.load(Ordering::Acquire) >= 2 {
                if state.metrics.tcp_pool_dead_filtered.get() > 0 {
                    break;
                }
                // 静置足够时间(超过 TTL 180ms + settle 60ms + flush 50ms),让当前 ready 池中的
                // 4 条预热空闲流必然跨越一次完整 Make-Before-Break 轮换并触发 drain_idle_cancel FIN,
                // 随后下一批 `acquire_assigned_channel` 弹出时真实命中 `TcpPool` 死流过滤!
                tokio::time::sleep(Duration::from_millis(350)).await;
            } else {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
        }

        assert!(
            rotations.load(Ordering::Acquire) >= 2,
            "应完成至少 2 次真实 Make-Before-Break 轮换,实际 {}",
            rotations.load(Ordering::Acquire)
        );
        assert!(total_ok >= 8);
        assert!(
            state.metrics.tcp_pool_dead_filtered.get() > 0,
            "真实服务端 TcpPool 必须在轮换期间触发死流/FIN 流过滤计数"
        );

        // 静置后客户端与服务端存活载体必须均收敛回 2(0 泄漏)
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if cli_pool.live_carriers().await == 2 && srv_pool.live_carriers().await == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("旧载体排空后客户端与服务端存活载体必须均收敛回 2");

        shutdown.cancel();
        cli_pool.shutdown();
        srv_pool.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), acc_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), cli_worker).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), srv_data_worker).await;
        // 清理 ready 池中剩余预热流并断言 QuotaIo 配额归零
        let _ = tcp_pool.pop_ready_or_wait_counted(2);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "全部数据通道关闭/清理后 QuotaIo 配额必须归零"
        );
    }

    /// 会话失败计数用的独立 Metrics(与生产实例同构造)。
    fn test_metrics() -> Arc<crate::state::Metrics> {
        Arc::new(crate::state::Metrics::new())
    }

    /// copy_relay_pair 会话失败归因上下文(计数断言用独立 Metrics)。
    fn test_fail_ctx() -> RelayFailCtx {
        RelayFailCtx {
            metrics: test_metrics(),
            proxy: 0,
            user_src: String::new(),
        }
    }

    /// Drop 探针 IO(审计 src/main.rs 同款手法):子泵终止(所有权释放)时翻转。
    struct DropIo {
        inner: tokio::io::DuplexStream,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for DropIo {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl tokio::io::AsyncRead for DropIo {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for DropIo {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }
        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    async fn wait_flag(f: &Arc<std::sync::atomic::AtomicBool>, what: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while !f.load(std::sync::atomic::Ordering::SeqCst) {
            if tokio::time::Instant::now() >= deadline {
                panic!("{what}: 探针在 2s 内未翻转(copy 子泵未随父取消终止)");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    // A1(c):assign_forward copy 路径(t1/t2 spawn 后 join)——父任务取消
    // 必须终止双向子泵;修前句柄 move 进 join future,父取消即 detach。
    #[tokio::test]
    async fn server_copy_parent_cancel_kills_children() {
        let (mut a_peer, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);

        let d_user = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let d_chan = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let user: BoxedIo = Box::new(DropIo {
            inner: a_local,
            dropped: d_user.clone(),
        });
        let channel: BoxedIo = Box::new(DropIo {
            inner: c_local,
            dropped: d_chan.clone(),
        });

        let cancel = tokio_util::sync::CancellationToken::new();
        let parent = tokio::spawn(copy_relay_pair(
            user,
            channel,
            None,
            None,
            cancel,
            test_fail_ctx(),
        ));

        // 建立流:user 侧写入 → 通道对端收到(copy 双向在跑)
        a_peer.write_u8(1).await.unwrap();
        assert_eq!(c_peer.read_u8().await.unwrap(), 1);

        // 父任务取消(会话拆除形态)
        parent.abort();
        assert!(parent.await.unwrap_err().is_cancelled());
        wait_flag(&d_user, "server copy user io").await;
        wait_flag(&d_chan, "server copy channel io").await;

        // 窗口期断言:取消后写入的字节不得再被转发。
        // 探针已翻转 ⇒ 中继侧 duplex 已释放 ⇒ 写入应 BrokenPipe
        // (比"写入成功但不被转发"更强的保证);防御性兼容写入成功路径。
        match a_peer.write_u8(9).await {
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            Err(e) => panic!("探测写异常: {e}"),
            Ok(()) => {
                match tokio::time::timeout(Duration::from_millis(300), c_peer.read_u8()).await {
                    Err(_) => {}
                    Ok(Ok(b)) => panic!("取消后字节 {b} 仍被转发(copy 子泵 detach)"),
                    Ok(Err(e)) => panic!("读侧异常: {e}"),
                }
            }
        }
    }

    // R3(红线 2 锁):copy 路径读缓冲上限必须保持 64KiB。
    #[test]
    fn copy_buf_cap_is_64kib() {
        assert_eq!(
            rh_transport::copy::COPY_CHUNK_CAP,
            64 * 1024,
            "copy 路径读缓冲上限红线(64KiB)"
        );
    }

    /// poll_shutdown 永久 Pending 的用户侧 IO(主代理 cancel-close 复现同款:
    /// /tmp/rh-main-independent-review/src/main.rs PendingShutdownIo;与 mux_relay
    /// 的 cancel_close 缺陷同类):模拟对端不读 + 发送缓冲满等 shutdown
    /// 永不就绪的真实形态。
    struct PendingShutdownIo {
        inner: tokio::io::DuplexStream,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for PendingShutdownIo {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl tokio::io::AsyncRead for PendingShutdownIo {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for PendingShutdownIo {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }
        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    // 规则取消(禁用/删除级联 CancellationToken)后 copy_relay_pair 必须收敛
    // 退出并释放两侧 IO,即使收尾的 shutdown 永久 Pending。父 abort 守卫
    // (A1c)不覆盖本路径:父任务仍在 join 等待,卡死的是子泵收尾。
    // 修前证据:benchmark/runs/goal-repair/relay/(本轮 before-fix 日志)。
    #[tokio::test]
    async fn copy_rule_cancel_converges_when_shutdown_pends() {
        let (mut a_peer, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);

        let d_user = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let user: BoxedIo = Box::new(PendingShutdownIo {
            inner: a_local,
            dropped: d_user.clone(),
        });
        let channel: BoxedIo = Box::new(c_local);

        let cancel = tokio_util::sync::CancellationToken::new();
        let mut parent = tokio::spawn(copy_relay_pair(
            user,
            channel,
            None,
            None,
            cancel.clone(),
            test_fail_ctx(),
        ));

        // 建立流:user 侧写入 → 通道对端收到(copy 双向在跑)
        use tokio::io::AsyncWriteExt as _;
        a_peer.write_u8(1).await.unwrap();
        use tokio::io::AsyncReadExt as _;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), c_peer.read_u8())
                .await
                .unwrap()
                .unwrap(),
            1
        );

        // 触发规则取消(禁用/删除级联)
        cancel.cancel();
        // 3s 内必须收敛退出(修前:u_w.shutdown() 永久 Pending,join 永不完成)
        tokio::time::timeout(Duration::from_secs(3), &mut parent)
            .await
            .expect("规则取消后 copy_relay_pair 必须收敛退出(即使 poll_shutdown 永久 Pending)")
            .unwrap();
        assert!(
            d_user.load(std::sync::atomic::Ordering::SeqCst),
            "规则取消必须释放用户侧 IO"
        );
    }

    // 故障注入:取消在 EOF 收尾期间才抵达(cancel-after-eof;与
    // rh-transport mux_relay_cancel_after_eof_converges 同款缺陷)。
    // 通道侧 EOF → t2 泵正常结束进入 u_w.shutdown() 收尾(用户侧
    // PendingShutdownIo 永久 Pending)→ 规则取消必须仍被听见并在
    // CANCEL_CLOSE_GRACE 内收敛;未取消的正常 EOF 不加硬超时(红线)。
    #[tokio::test]
    async fn copy_rule_cancel_after_eof_converges() {
        let (mut a_peer, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);

        let d_user = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let user: BoxedIo = Box::new(PendingShutdownIo {
            inner: a_local,
            dropped: d_user.clone(),
        });
        let channel: BoxedIo = Box::new(c_local);

        let cancel = tokio_util::sync::CancellationToken::new();
        let mut parent = tokio::spawn(copy_relay_pair(
            user,
            channel,
            None,
            None,
            cancel.clone(),
            test_fail_ctx(),
        ));

        // 双向在跑:user 写 → 通道对端收到
        use tokio::io::AsyncWriteExt as _;
        a_peer.write_u8(1).await.unwrap();
        use tokio::io::AsyncReadExt as _;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), c_peer.read_u8())
                .await
                .unwrap()
                .unwrap(),
            1
        );

        // 通道侧 EOF → t2 收尾 u_w.shutdown() 永久 Pending;等收尾挂起后取消
        drop(c_peer);
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(3), &mut parent)
            .await
            .expect("EOF 收尾期间抵达的规则取消必须仍被听见并收敛")
            .unwrap();
        assert!(
            d_user.load(std::sync::atomic::Ordering::SeqCst),
            "EOF 收尾取消必须释放用户侧 IO"
        );
    }

    /// 注入写错误 + 永久 Pending 收尾的 IO:poll_write 直接 Err,
    /// poll_shutdown 永久 Pending(错误路径有界收敛的故障形态)。
    struct WriteErrShutdownPendIo {
        inner: tokio::io::DuplexStream,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for WriteErrShutdownPendIo {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl tokio::io::AsyncRead for WriteErrShutdownPendIo {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for WriteErrShutdownPendIo {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "injected write error",
            )))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    // final-gaps(红→绿):copy 通道错误路径有界收敛——非 panic IO 错误
    // + 收尾 shutdown 永久 Pending + **无取消信号**时,copy_relay_pair
    // 必须收敛退出并释放两侧 IO;对向泵(停在读等待)不得在已死通路上
    // 永存。修前:t2 写用户侧 Err → shutdown_with_late_cancel 无界等待
    //(取消永不来)→ relay 卡死、IO 不释放(与 mux_relay 修过的同款
    // 缺陷,mux 侧回归 goal_repair_mux.rs mux_relay_error_path_converges_
    // when_shutdown_pends;copy 路径漏了等价修复)。
    #[tokio::test]
    async fn copy_error_path_converges_when_shutdown_pends() {
        let (_a_peer_hold, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);

        let d_user = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let user: BoxedIo = Box::new(WriteErrShutdownPendIo {
            inner: a_local,
            dropped: d_user.clone(),
        });
        let channel: BoxedIo = Box::new(c_local);

        let cancel = tokio_util::sync::CancellationToken::new();
        let mut parent = tokio::spawn(copy_relay_pair(
            user,
            channel,
            None,
            None,
            cancel.clone(),
            test_fail_ctx(),
        ));

        // 通道侧数据抵达 → t2(c_r→u_w)写用户侧得 Err → 错误路径;
        // 全程不触发 cancel(错误路径自身必须有界收敛)
        use tokio::io::AsyncWriteExt as _;
        c_peer.write_all(b"boom").await.unwrap();

        tokio::time::timeout(Duration::from_secs(3), &mut parent)
            .await
            .expect("copy 错误路径必须收敛(即使 poll_shutdown 永久 Pending 且无取消)")
            .unwrap();
        assert!(
            d_user.load(std::sync::atomic::Ordering::SeqCst),
            "copy 错误路径必须释放用户侧 IO"
        );
    }

    // G5 1/N 归因(c84 candidate-r0 diagnostics README:36-40):copy 路径
    // 异常终止必须计入 rabbithole_session_failures_total——IO 错误按方向
    // 计 1 次;规则取消与 clean EOF 不得误计(管理操作/正常结束会淹没
    // 单连接 1/N 信号)。panic 路径见 copy_relay_panic_contained 同款注入。
    #[tokio::test]
    async fn session_failure_counter_counts_io_error_once() {
        let (_a_peer_hold, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);
        let user: BoxedIo = Box::new(WriteErrShutdownPendIo {
            inner: a_local,
            dropped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let metrics = test_metrics();
        let mut parent = tokio::spawn(copy_relay_pair(
            user,
            Box::new(c_local),
            None,
            None,
            tokio_util::sync::CancellationToken::new(),
            RelayFailCtx {
                metrics: metrics.clone(),
                proxy: 7,
                user_src: "1.2.3.4:5".to_string(),
            },
        ));
        use tokio::io::AsyncWriteExt as _;
        c_peer.write_all(b"boom").await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), &mut parent)
            .await
            .expect("copy 错误路径必须收敛")
            .unwrap();
        // dn(c_r→u_w 写用户侧 Err)恰计 1;对向(被 abort)不重复计
        assert_eq!(
            metrics
                .session_failures_total
                .with_label_values(&["relay_down_error"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .session_failures_total
                .with_label_values(&["relay_up_error"])
                .get(),
            0
        );
        assert_eq!(
            metrics
                .session_failures_total
                .with_label_values(&["relay_pump_panic"])
                .get(),
            0
        );
    }

    #[tokio::test]
    async fn session_failure_counter_ignores_rule_cancel_and_clean_eof() {
        // clean EOF:两侧对端全部 drop → 双向自然 EOF,零计数
        {
            let (a_peer, a_local) = tokio::io::duplex(4096);
            let (c_peer, c_local) = tokio::io::duplex(4096);
            let metrics = test_metrics();
            let relay = copy_relay_pair(
                Box::new(a_local),
                Box::new(c_local),
                None,
                None,
                tokio_util::sync::CancellationToken::new(),
                RelayFailCtx {
                    metrics: metrics.clone(),
                    proxy: 0,
                    user_src: String::new(),
                },
            );
            drop(a_peer);
            drop(c_peer);
            tokio::time::timeout(Duration::from_secs(3), relay)
                .await
                .expect("clean EOF 双向必须收敛");
            assert_eq!(
                metrics
                    .session_failures_total
                    .with_label_values(&["relay_up_error"])
                    .get(),
                0
            );
            assert_eq!(
                metrics
                    .session_failures_total
                    .with_label_values(&["relay_down_error"])
                    .get(),
                0
            );
        }
        // 规则取消(在途断开):零计数
        {
            let (_a_peer, a_local) = tokio::io::duplex(4096);
            let (_c_peer, c_local) = tokio::io::duplex(4096);
            let metrics = test_metrics();
            let cancel = tokio_util::sync::CancellationToken::new();
            let mut parent = tokio::spawn(copy_relay_pair(
                Box::new(a_local),
                Box::new(c_local),
                None,
                None,
                cancel.clone(),
                RelayFailCtx {
                    metrics: metrics.clone(),
                    proxy: 0,
                    user_src: String::new(),
                },
            ));
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel.cancel();
            tokio::time::timeout(Duration::from_secs(3), &mut parent)
                .await
                .expect("规则取消必须收敛")
                .unwrap();
            assert_eq!(
                metrics
                    .session_failures_total
                    .with_label_values(&["relay_up_error"])
                    .get(),
                0
            );
            assert_eq!(
                metrics
                    .session_failures_total
                    .with_label_values(&["relay_down_error"])
                    .get(),
                0
            );
            assert_eq!(
                metrics
                    .session_failures_total
                    .with_label_values(&["relay_pump_panic"])
                    .get(),
                0
            );
        }
    }

    // 指标注册与 reason 标签(G5 1/N 归因的常驻 /metrics 信号)。
    #[test]
    fn session_failures_metric_registered_with_reason_label() {
        use prometheus::Encoder as _;
        let m = crate::state::Metrics::new();
        m.count_session_failure("channel_unavailable");
        m.count_session_failure("channel_unavailable");
        let mut buf = Vec::new();
        prometheus::TextEncoder::new()
            .encode(&m.registry.gather(), &mut buf)
            .unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains("rabbithole_session_failures_total{reason=\"channel_unavailable\"} 2"),
            "指标必须以 rabbithole_session_failures_total{{reason}} 暴露,实际:\n{text}"
        );
    }

    // C5:CountedUserIo 必须透传向量写 + 一次计量(按聚合写出字节)。
    #[test]
    fn counted_user_io_forwards_vectored() {
        use std::io::IoSlice;
        use std::pin::Pin;
        use std::sync::{Arc, Mutex};
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, AsyncWrite as _, ReadBuf};

        #[derive(Default, Debug)]
        struct Calls {
            scalar: usize,
            vectored: usize,
            last_total: usize,
        }
        struct VectoredSink(Arc<Mutex<Calls>>);
        impl AsyncRead for VectoredSink {
            fn poll_read(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                _: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }
        impl tokio::io::AsyncWrite for VectoredSink {
            fn poll_write(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                let mut log = self.0.lock().unwrap();
                log.scalar += 1;
                log.last_total = buf.len();
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_write_vectored(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                bufs: &[IoSlice<'_>],
            ) -> Poll<std::io::Result<usize>> {
                let n: usize = bufs.iter().map(|b| b.len()).sum();
                let mut log = self.0.lock().unwrap();
                log.vectored += 1;
                log.last_total = n;
                Poll::Ready(Ok(n))
            }
            fn is_write_vectored(&self) -> bool {
                true
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        let calls = Arc::new(Mutex::new(Calls::default()));
        let metrics = Arc::new(crate::state::Metrics::new());
        let mut io = CountedUserIo::new(VectoredSink(calls.clone()), metrics.clone());
        assert!(io.is_write_vectored(), "能力位必须透传");

        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        let header = [0u8; 12];
        let body = vec![7u8; 4096];
        let offered = header.len() + body.len();
        let n = match Pin::new(&mut io)
            .poll_write_vectored(&mut cx, &[IoSlice::new(&header), IoSlice::new(&body)])
        {
            Poll::Ready(Ok(n)) => n,
            other => panic!("unexpected poll result: {other:?}"),
        };
        assert_eq!(n, offered, "一次向量写应带走全部数据");
        let log = calls.lock().unwrap();
        assert_eq!(log.vectored, 1, "应恰好一次向量写");
        assert_eq!(log.scalar, 0, "不得退化为标量写");
        drop(log);
        assert_eq!(
            metrics
                .console_bytes_out
                .load(std::sync::atomic::Ordering::Relaxed),
            offered as u64,
            "一次计量:按聚合写出字节"
        );
    }

    // B1(真实包装链):QuotaIo<PrependedIo<RhMuxStream>> 必须仍能进入
    // chunk 路径——剥壳后 halves 可偷出、前缀字节最先送达、且
    // guard 存活期 data_conn_count 不提前递减。
    // 修前判定(源码,REVIEW.md:16):is_mux_stream 对该链恒 false → chunk 不可达。
    #[tokio::test]
    async fn chunk_path_engages_through_quota_and_prepended() {
        use tokio::io::AsyncReadExt;

        // 构造 Session(仅用 data_conn_count)
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );

        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = rh_transport::wrap_stream_as_server(Box::new(b), true, 64);
        let client = rh_transport::wrap_stream_as_client(Box::new(a), true, 64);

        let c = client.open_stream().await.unwrap();
        // SYN 惰性发送:首写建立流;残留前缀 = 同批抵达的先行数据。
        // 写入放独立任务:载荷(>单流接收窗)在服务端 accept 前可能
        // 因流控阻塞,不得与 accept 顺序死锁。
        let wire_len = 64 + 300 * 1024;
        let mut wire = vec![0xA1u8; 64];
        wire.extend_from_slice(&vec![0xB2u8; 300 * 1024]); // 总载荷 > 64KiB 分片
        let writer = tokio::spawn(async move {
            use tokio::io::AsyncWriteExt as _;
            let mut c = c;
            c.write_all(&wire).await.unwrap();
            let _ = c.shutdown().await;
        });

        let s = server.accept().await.unwrap();
        // 模拟 route_data_stream 的包装链:PrependedIo(残留)→ QuotaIo(限额)
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let wrapped: BoxedIo = crate::control::QuotaIo::new(
            rh_transport::PrependedIo::wrap(s, vec![0xC3u8; 32]),
            sess.clone(),
        );
        // assign_forward 同款剥壳序列
        let (inner, guard) = crate::control::QuotaIo::peel(wrapped);
        assert!(guard.is_some(), "QuotaIo 包装必须剥出限额守卫(B1)");
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "guard 存活期 data_conn_count 不得提前递减(B1)"
        );
        let (prefix, inner) = rh_transport::PrependedIo::peel(inner);
        assert_eq!(
            prefix,
            vec![0xC3u8; 32],
            "PrependedIo 壳必须剥出残留前缀(B1)"
        );
        let mut inner = inner;
        assert!(
            rh_transport::mux::is_mux_stream(&inner),
            "剥壳后必须识别为 mux 流(B1 修前恒 false)"
        );
        let (mut b_r, b_w) = rh_transport::mux::steal_mux_halves(&mut inner).expect("steal halves");
        drop(inner); // 壳
        b_r.set_front_prefix(bytes::Bytes::from(prefix));

        // 用户侧 + chunk 中继:前缀字节必须最先送达,载荷完整
        let (mut local, relay_io) = tokio::io::duplex(1024 * 1024);
        let relay = tokio::spawn(rh_transport::mux::mux_relay(
            Box::new(relay_io),
            b_r,
            b_w,
            None,
            None,
        ));
        let mut got = Vec::new();
        let n = tokio::time::timeout(Duration::from_secs(5), local.read_to_end(&mut got))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, wire_len + 32, "前缀 + 全部载荷必须送达");
        assert_eq!(&got[..32], &vec![0xC3u8; 32][..], "前缀字节最先(B1)");
        assert_eq!(&got[32..32 + 64], &vec![0xA1u8; 64][..]);
        assert!(got[32..].ends_with(&[0xB2u8; 8]));
        drop(local);
        let _ = tokio::time::timeout(Duration::from_secs(2), relay).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), writer).await;
        drop(guard);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "guard 释放即递减(与 QuotaIo::Drop 等价)"
        );
    }

    /// P0-1 / P0-5:服务端 UDP 通道经 route_data_stream 包装 QuotaIo 后,
    /// split_udp_channel 必须先剥 QuotaIo 壳并命中 RhMuxStream 零拷贝 Chunks 路径,
    /// 且 QuotaGuard 存活期间不提前递减 data_conn_count,drop 后恰好递减 1。
    #[tokio::test]
    async fn p0_1_udp_channel_peels_quota_and_splits_mux_lockfree() {
        use std::sync::atomic::Ordering;
        use tokio::io::AsyncWriteExt;

        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let sess = crate::session::Session::new(
            "c-udp-p0".into(),
            "s-udp-p0".into(),
            10,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);

        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = rh_transport::wrap_stream_as_server(
            Box::new(b),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let client = rh_transport::wrap_stream_as_client(
            Box::new(a),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let srv = tokio::spawn(async move {
            let mut s = server.accept().await.unwrap();
            let mut buf = [0u8; 4];
            s.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"UP!!");
            s.write_all(b"DN!!").await.unwrap();
        });

        let raw = client.open_stream().await.unwrap();
        let wrapped = crate::control::QuotaIo::new(raw, sess.clone());
        let (reader, writer, guard) = split_udp_channel(wrapped);

        assert!(guard.is_some(), "QuotaIo 壳必须剥出 QuotaGuard");
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "QuotaGuard 存活期间不得提前递减 data_conn_count"
        );
        let (mut mr, mut mw) = match (reader, writer) {
            (UdpChanReader::Chunks { r, .. }, UdpChanWriter::Chunks(w)) => (r, w),
            _ => panic!(
                "QuotaIo(RhMuxStream) 必须命中 UdpChanReader::Chunks / UdpChanWriter::Chunks"
            ),
        };

        mw.write_chunk(bytes::Bytes::from_static(b"UP!!"))
            .await
            .unwrap();
        let mut got = Vec::new();
        while got.len() < 4 {
            let c = mr.read_chunk().await.unwrap().expect("eof");
            got.extend_from_slice(&c);
        }
        assert_eq!(&got, b"DN!!");
        srv.await.unwrap();

        drop(guard);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "QuotaGuard 释放后 data_conn_count 必须恰好减回 0"
        );
    }

    /// P0-3 / P0-5:split_counted_user 覆盖 CountedUserIo<BoxedIo> 的三类形态:
    /// 1) S3a(tcpmux):内层裸 RhMuxStream → 无锁拆半 + 计量正常;
    /// 2) S3b/S3c(stcp/sudp):内层二层壳 QuotaIo<RhMuxStream> → 剥二层壳无锁拆半 + guard 保活;
    /// 3) 不可拆半回落:内层 QuotaIo<DuplexStream> → 返回 Err 且经 QuotaGuard::rewrap 还原,
    ///    data_conn_count 绝不提前递减。
    #[tokio::test]
    async fn p0_3_split_counted_user_handles_boxed_and_nested_quota() {
        use std::sync::atomic::Ordering;
        use tokio::io::AsyncWriteExt;

        let st = sec_state().await;
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let sess = crate::session::Session::new(
            "c-p03".into(),
            "s-p03".into(),
            10,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );

        // 1) S3a: CountedUserIo<BoxedIo(RhMuxStream)>
        let (a1, b1) = tokio::io::duplex(64 * 1024);
        let server1 = rh_transport::wrap_stream_as_server(
            Box::new(b1),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let client1 = rh_transport::wrap_stream_as_client(
            Box::new(a1),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let srv1 = tokio::spawn(async move {
            let mut s = server1.accept().await.unwrap();
            s.write_all(b"S3A_IN").await.unwrap();
            let mut out = [0u8; 7];
            s.read_exact(&mut out).await.unwrap();
            assert_eq!(&out, b"S3A_OUT");
        });
        let raw1: BoxedIo = client1.open_stream().await.unwrap();
        let counted1: BoxedIo = Box::new(CountedUserIo::user(raw1, &st, None));
        let ((mut r1, mut w1), g1) = split_counted_user(counted1)
            .ok()
            .expect("S3a CountedUserIo<BoxedIo(RhMuxStream)> 必须命中无锁拆半");
        assert!(g1.is_none());
        w1.write_all(b"S3A_OUT").await.unwrap();
        let mut buf1 = [0u8; 6];
        r1.read_exact(&mut buf1).await.unwrap();
        assert_eq!(&buf1, b"S3A_IN");
        srv1.await.unwrap();

        // 2) S3b/S3c: CountedUserIo<BoxedIo(QuotaIo<RhMuxStream>)>
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let (a2, b2) = tokio::io::duplex(64 * 1024);
        let server2 = rh_transport::wrap_stream_as_server(
            Box::new(b2),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let client2 = rh_transport::wrap_stream_as_client(
            Box::new(a2),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let srv2 = tokio::spawn(async move {
            let mut s = server2.accept().await.unwrap();
            s.write_all(b"S3BC_IN").await.unwrap();
            let mut out = [0u8; 8];
            s.read_exact(&mut out).await.unwrap();
            assert_eq!(&out, b"S3BC_OUT");
        });
        let raw2 = crate::control::QuotaIo::new(client2.open_stream().await.unwrap(), sess.clone());
        let counted2: BoxedIo = Box::new(CountedUserIo::user(raw2, &st, None));
        let ((mut r2, mut w2), g2) = split_counted_user(counted2)
            .ok()
            .expect("S3b/S3c CountedUserIo<QuotaIo<RhMuxStream>> 必须剥二层壳并无锁拆半");
        assert!(g2.is_some(), "二层 QuotaIo 必须剥出 QuotaGuard");
        assert_eq!(sess.data_conn_count.load(Ordering::Relaxed), 1);
        w2.write_all(b"S3BC_OUT").await.unwrap();
        let mut buf2 = [0u8; 7];
        r2.read_exact(&mut buf2).await.unwrap();
        assert_eq!(&buf2, b"S3BC_IN");
        srv2.await.unwrap();
        drop(g2);
        assert_eq!(sess.data_conn_count.load(Ordering::Relaxed), 0);

        // 3) 不可拆半回落: CountedUserIo<BoxedIo(QuotaIo<DuplexStream>)>
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let (_peer, local) = tokio::io::duplex(1024);
        let raw3 = crate::control::QuotaIo::new(Box::new(local), sess.clone());
        let counted3: BoxedIo = Box::new(CountedUserIo::user(raw3, &st, None));
        let restored = match split_counted_user(counted3) {
            Err(io) => io,
            Ok(_) => panic!("DuplexStream 内层不得命中无锁拆半"),
        };
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "拆半失败回落时必须经 QuotaGuard::rewrap 还原,不得提前递减 data_conn_count"
        );
        drop(restored);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "回落流 drop 后 data_conn_count 才应归零"
        );
    }

    // B7:relay_mode=copy 必须禁用 chunk 快路径(路径判定层面)。
    // 与 chunk_path_engages... 共用剥壳链;此处验证判定式本身。
    #[test]
    fn relay_mode_copy_disables_chunk_gate() {
        // assign_forward 的判定条件(与实现保持同式):
        // use_compression == false && relay_mode != "copy"
        let gate =
            |use_compression: bool, relay_mode: &str| !use_compression && relay_mode != "copy";
        assert!(gate(false, "splice"), "默认(splice)开 chunk");
        assert!(!gate(false, "copy"), "B7:copy 必须关 chunk");
        assert!(!gate(true, "splice"), "压缩恒回落 copy");
        assert!(!gate(true, "copy"));
    }

    /// 注入 panic 的写 IO:poll_write 直接 panic(模拟适配层/自定义 IO bug)。
    struct PanicWriteIo {
        inner: tokio::io::DuplexStream,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for PanicWriteIo {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl tokio::io::AsyncRead for PanicWriteIo {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for PanicWriteIo {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            panic!("injected poll_write panic")
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    // 故障注入:单向子泵 panic(user→channel 方向写用户侧)。守卫吸收
    // JoinError,但对向泵(停在 channel 读)不得永存——copy_relay_pair
    // 必须收敛并释放两侧 IO(join_relay_pumps panic 收敛)。
    #[tokio::test]
    async fn copy_relay_panic_contained() {
        let (_a_peer, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);

        let d_user = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let d_chan = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let user: BoxedIo = Box::new(PanicWriteIo {
            inner: a_local,
            dropped: d_user.clone(),
        });
        let channel: BoxedIo = Box::new(DropIo {
            inner: c_local,
            dropped: d_chan.clone(),
        });

        let cancel = tokio_util::sync::CancellationToken::new();
        let mut parent = tokio::spawn(copy_relay_pair(
            user,
            channel,
            None,
            None,
            cancel,
            test_fail_ctx(),
        ));

        // channel→user 方向数据抵达 → t2 写用户侧 panic
        use tokio::io::AsyncWriteExt as _;
        c_peer.write_u8(1).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), &mut parent)
            .await
            .expect("单向子泵 panic 后 copy_relay_pair 必须收敛(对向不得永存)")
            .unwrap();
        assert!(d_user.load(std::sync::atomic::Ordering::SeqCst));
        assert!(d_chan.load(std::sync::atomic::Ordering::SeqCst));
    }

    // B1/prefix 兜底:正常 server 包装链(QuotaIo<PrependedIo<裸 duplex>>,
    // 非 mux)+ 非空 prefix → mux_steal_or_rewrap 必须把 prefix 原样回包,
    // 回包通道读序 = prefix 最先 + 线路字节随后;QuotaGuard 全期不提前递减。
    // 修前:assign_forward 回落直接 `channel = ch`,prefix 丢弃。
    #[tokio::test]
    async fn nonmux_fallback_preserves_prefix_and_guard() {
        use tokio::io::AsyncWriteExt;

        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );

        // 模拟 route_data_stream 的限额占用(计数 +1 随 QuotaIo Drop 递减)
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let (mut wire, wire_local) = tokio::io::duplex(64 * 1024);
        let prefix = vec![0xC3u8; 32];
        let wrapped: BoxedIo = crate::control::QuotaIo::new(
            rh_transport::PrependedIo::wrap(Box::new(wire_local), prefix.clone()),
            sess.clone(),
        );

        // assign_forward 同款剥壳序列
        let (inner, guard) = crate::control::QuotaIo::peel(wrapped);
        assert!(guard.is_some(), "QuotaIo 壳必须剥出守卫");
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "守卫存活期不得提前递减"
        );
        let (p, ch) = rh_transport::PrependedIo::peel(inner);
        assert_eq!(p, prefix, "PrependedIo 壳必须剥出残留前缀");

        // 非 mux:必须回包(Err),不得偷取、不得丢 prefix
        let mut fallback = match mux_steal_or_rewrap(p, ch) {
            Err(f) => f,
            Ok(_) => panic!("非 mux 流必须回落(Err),不得偷取"),
        };
        assert!(
            !rh_transport::mux::is_mux_stream(&fallback),
            "非 mux 回落产物不得再被判为 mux"
        );
        assert!(
            fallback
                .as_any()
                .downcast_ref::<rh_transport::PrependedIo>()
                .is_some(),
            "非空 prefix 回落必须回包 PrependedIo(splice 资格判定随之回落 copy)"
        );

        // 回包通道读序:prefix 最先,线路字节随后
        wire.write_all(b"hello").await.unwrap();
        let mut got = [0u8; 37];
        tokio::time::timeout(Duration::from_secs(2), fallback.read_exact(&mut got))
            .await
            .expect("prefix + 线路字节必须完整可读(修前 prefix 丢失)")
            .unwrap();
        assert_eq!(&got[..32], &prefix[..], "prefix 字节最先交付");
        assert_eq!(&got[32..], b"hello", "线路字节紧随其后");
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "转发(读)期间守卫不得递减"
        );
        drop(fallback);
        drop(guard);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "守卫释放即递减(与 QuotaIo::Drop 等价)"
        );
    }

    // 嵌套 prefix 顺序:剥最外层(B)后回包,读序必须保持
    // B(外层残留)→ A(内层残留)→ 流数据——与原包装链逐字节等价。
    #[tokio::test]
    async fn nested_prefix_rewrap_preserves_order() {
        use tokio::io::AsyncWriteExt;

        let (mut wire, wire_local) = tokio::io::duplex(64 * 1024);
        let inner: BoxedIo = rh_transport::PrependedIo::wrap(Box::new(wire_local), vec![0xA1u8; 8]);
        let outer: BoxedIo = rh_transport::PrependedIo::wrap(inner, vec![0xB2u8; 16]);

        let (b_prefix, ch) = rh_transport::PrependedIo::peel(outer);
        assert_eq!(b_prefix, vec![0xB2u8; 16], "只剥最外层");
        let mut fallback = match mux_steal_or_rewrap(b_prefix, ch) {
            Err(f) => f,
            Ok(_) => panic!("非 mux 流必须回落(Err),不得偷取"),
        };

        wire.write_all(b"stream").await.unwrap();
        let mut got = [0u8; 30];
        tokio::time::timeout(Duration::from_secs(2), fallback.read_exact(&mut got))
            .await
            .expect("嵌套 prefix + 载荷必须完整可读")
            .unwrap();
        assert_eq!(&got[..16], &vec![0xB2u8; 16][..], "外层残留最先");
        assert_eq!(&got[16..24], &vec![0xA1u8; 8][..], "内层残留次之");
        assert_eq!(&got[24..], b"stream", "流数据最后(顺序逐字节等价)");
    }

    /// 读半永远 Pending 的 IO:模拟「只 clean EOF 一向,对向永不结束」。
    ///
    /// 写半正常转发(否则构造不出「一向 clean EOF」);只有读永久挂起,
    /// 即对端既不回数据也不回 FIN——round-40 实测里 socket 钉在
    /// `FIN-WAIT-2`/`CLOSING` 的那种连接在内核侧的表现。
    struct ReadPendIo {
        inner: tokio::io::DuplexStream,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for ReadPendIo {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl tokio::io::AsyncRead for ReadPendIo {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            // 对端永不回 FIN:既不 Ready(0) 也不 Ready(n),永久 Pending
            std::task::Poll::Pending
        }
    }

    impl tokio::io::AsyncWrite for ReadPendIo {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }
        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    /// round-51(红):clean EOF 路径的半关闭必须有界收敛。
    ///
    /// 修前 `copy_relay_pair` 用裸 `tokio::join!` 等对向——一条方向 clean
    /// EOF、对向永不结束(对端不回 FIN)时父任务永久挂起,两侧 IO 与
    /// 子泵都不释放(round-40 在 mux_relay/splice_relay 上实测:10 轮
    /// `-P8` 累积 22 条 FIN-WAIT-2/CLOSING、20s 后仍不消失、吞吐
    /// 2.4G→0.5G;服务端 copy 这条路径当时漏改)。
    ///
    /// 方向布局:用户侧普通 duplex(对端 shutdown → t1 读得 clean EOF),
    /// 通道侧 [`ReadPendIo`](读半永远 Pending)→ t2 停在 channel 读,永不
    /// 结束。这正是「服务端把数据写给用户、用户已 FIN,而隧道数据通道
    /// 那头再也不回 FIN」的形态。
    ///
    /// 断言三点:
    /// 1. 父任务在默认 30s grace 之后、45s 之前返回(既不永久挂起,
    ///    也没有提前打断正常半关闭);
    /// 2. 两侧 IO 探针都翻转(流/socket 真被释放,而非只是 future 结束);
    /// 3. clean EOF + 半关闭超时**不计**会话失败(那是正常代理行为)。
    ///
    /// `start_paused` 用虚拟时钟把 30s 压成瞬时:tokio test-util 在所有
    /// worker 都 idle 时自动推进到最近的定时器,所以这里既不必真等
    /// 半分钟,也不必设 `RH_HALFCLOSE_GRACE_SECS`(进程级 OnceLock,改它
    /// 会污染同进程内的其它用例)。
    #[tokio::test(start_paused = true)]
    async fn copy_clean_eof_bounded_when_peer_never_finishes() {
        let (mut a_peer, a_local) = tokio::io::duplex(4096);
        let (_c_peer_hold, c_local) = tokio::io::duplex(4096);

        let d_user = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let d_chan = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // 用户侧:普通流(可正常读到 EOF)
        let user: BoxedIo = Box::new(DropIo {
            inner: a_local,
            dropped: d_user.clone(),
        });
        // 通道侧:读半永久 Pending(对端既不回数据也不回 FIN)
        let channel: BoxedIo = Box::new(ReadPendIo {
            inner: c_local,
            dropped: d_chan.clone(),
        });

        let metrics = test_metrics();
        let mut parent = tokio::spawn(copy_relay_pair(
            user,
            channel,
            None,
            None,
            tokio_util::sync::CancellationToken::new(),
            RelayFailCtx {
                metrics: metrics.clone(),
                proxy: 0,
                user_src: String::new(),
            },
        ));

        use tokio::io::AsyncWriteExt as _;
        // 用户写端关闭 → t1 读到 EOF(**clean EOF**,不置 up_errored);
        // t2 停在 channel 读,通道对端永不回 FIN → 旧代码永挂于此
        a_peer.write_all(b"tail").await.unwrap();
        a_peer.shutdown().await.unwrap();

        tokio::time::timeout(Duration::from_secs(45), &mut parent)
            .await
            .expect(
                "clean EOF + 对向永不结束:copy_relay_pair 必须在 halfclose_grace 内\
                 返回,不得永久挂起(round-40 泄漏红线,服务端 copy 路径漏改)",
            )
            .unwrap();

        assert!(
            d_user.load(std::sync::atomic::Ordering::SeqCst),
            "半关闭兜底后必须释放用户侧 IO(否则 socket 钉死)"
        );
        assert!(
            d_chan.load(std::sync::atomic::Ordering::SeqCst),
            "半关闭兜底后必须释放通道侧 IO"
        );
        // clean EOF 不是会话失败:即便等了 grace 也不得计失败
        for reason in ["relay_up_error", "relay_down_error", "relay_pump_panic"] {
            assert_eq!(
                metrics
                    .session_failures_total
                    .with_label_values(&[reason])
                    .get(),
                0,
                "clean EOF + 半关闭兜底不得计入 {reason}(正常代理行为,非会话失败)"
            );
        }
    }

    /// round-51 对照(半关闭红线):正常半关闭**不得**被 grace 提前打断。
    ///
    /// 上一条测试锁定「有界」,这一条锁定「边界足够宽」:一条方向 clean
    /// EOF 后,对向仍需把剩余数据完整送达(这里是 300ms 后才写完的一段
    /// 数据)——远小于默认 30s grace。修前修后都必须完整收到,否则就是
    /// 用短超时截断半关闭,比泄漏更糟。
    #[tokio::test(start_paused = true)]
    async fn copy_clean_eof_still_delivers_late_peer_data() {
        let (mut a_peer, a_local) = tokio::io::duplex(4096);
        let (mut c_peer, c_local) = tokio::io::duplex(4096);

        let mut parent = tokio::spawn(copy_relay_pair(
            Box::new(a_local),
            Box::new(c_local),
            None,
            None,
            tokio_util::sync::CancellationToken::new(),
            test_fail_ctx(),
        ));

        use tokio::io::AsyncReadExt as _;
        use tokio::io::AsyncWriteExt as _;
        // 用户侧 clean EOF(用户不再发,但仍在读——典型 HTTP 请求结束后
        // 等响应的形态)
        a_peer.shutdown().await.unwrap();
        // 对向延迟写好响应:必须穿过 grace 窗口完整送达
        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            c_peer.write_all(b"late-response-body").await.unwrap();
            c_peer.shutdown().await.unwrap();
        });

        let mut got = Vec::new();
        tokio::time::timeout(Duration::from_secs(20), a_peer.read_to_end(&mut got))
            .await
            .expect("clean EOF 后的对向数据必须在 grace 内完整送达(不得被短超时截断)")
            .unwrap();
        assert_eq!(
            got, b"late-response-body",
            "半关闭兜底不得截断正常半关闭的数据"
        );
        writer.await.unwrap();
        tokio::time::timeout(Duration::from_secs(45), &mut parent)
            .await
            .expect("数据送达后 relay 必须收敛")
            .unwrap();
    }

    // ================= S1/S2/S3/S6:次级数据面快路径(relay_user_channel)=================

    /// 次级快路径测试共用:独立 state(默认 relay_mode 非拷贝)+ 默认 spec
    ///(非压缩、无带宽配置 → relay_buckets 双桶皆空,chunk gate 开)。
    async fn sec_state() -> Arc<AppState> {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        Arc::new(AppState::new(crate::config::ServerConfig::default(), db))
    }

    fn sec_tcp_spec() -> ProxySpec {
        serde_json::from_value(serde_json::json!({
            "name": "sec-fastpath",
            "kind": "tcp",
            "client_id": "cid",
            "bind_ip": "127.0.0.1",
            "bind_port": 0,
            "target_host": "127.0.0.1",
            "target_port": 9,
        }))
        .unwrap()
    }

    fn sec_rt(id: u64, spec: ProxySpec) -> Arc<ProxyRuntime> {
        Arc::new(ProxyRuntime::new(id, "cid".to_string(), spec))
    }

    /// 通道侧 QuotaIo 包装所需的会话(route_data_stream 同款)。
    fn sec_make_session() -> Arc<Session> {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        )
    }

    fn relay_path_count(state: &Arc<AppState>, path: &str) -> u64 {
        state
            .metrics
            .relay_path_total
            .with_label_values(&[path])
            .get()
    }

    /// yamux 流对:server accept 侧(生产中由 route_data_stream 包 QuotaIo
    /// 后交付)+ client open 侧(测试持有的通道对端)。
    async fn sec_mux_stream_pair() -> (BoxedIo, BoxedIo) {
        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = rh_transport::wrap_stream_as_server(Box::new(b), true, 64);
        let client = rh_transport::wrap_stream_as_client(Box::new(a), true, 64);
        let c = client.open_stream().await.unwrap();
        let s = server.accept().await.unwrap();
        // open_stream/accept 已返回 BoxedIo;不得再 Box::new(会得到
        // Box<Box<dyn Io>>,把 RhMuxStream 藏进第二层壳,is_mux_stream
        // 判定必 miss → 整条链静默回落 copy)。
        (s, c)
    }

    /// 伪随机载荷(与 visitor_run.rs 同款 xorshift)。
    fn sec_pseudo_random(n: usize, seed: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(n);
        let mut x = seed | 1;
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push((x >> 24) as u8);
        }
        out
    }

    /// ①-S1/S2 路径探针:经生产同路径(泛型入口 relay_user_channel),
    /// server 侧 accept 流包 QuotaIo(复刻 route_data_stream:1145 包装)。
    /// 断言:chunk +1、双向穿透、relay 进行中 data_conn_count 不提前递减(B1)。
    #[tokio::test]
    async fn secondary_relay_user_channel_chunk_engages_through_quota_shell() {
        let state = sec_state().await;
        let rt = sec_rt(3001, sec_tcp_spec());
        let chunk0 = relay_path_count(&state, "chunk");

        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess.clone());

        let (mut u_peer, u_local) = tokio::io::duplex(256 * 1024);
        let user = CountedUserIo::user(u_local, &state, Some(rt.clone()));
        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        // up:u_peer 写 → relay(user 读计 in)→ mux 通道 → c 侧收到
        let up = sec_pseudo_random(64 * 1024 + 333, 0x1111_2222_3333_4444);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        let up2 = up.clone();
        let w = tokio::spawn(async move {
            u_peer.write_all(&up2).await.unwrap();
            u_peer
        });
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "up 方向数据必须穿透");
        let mut u_peer = w.await.unwrap();

        // down:c 写 → relay(mux 读)→ user 写计 out → u_peer 收到
        let down = sec_pseudo_random(64 * 1024 + 555, 0x5555_6666_7777_8888);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        u_peer.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "down 方向数据必须穿透");

        // B1:relay 进行中(尚未 EOF)QuotaGuard 必须保活,data_conn_count
        // 不得提前递减(剥壳后限额占用期 = 转发期)
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "relay 进行中 data_conn_count 不得提前递减(B1/guard 保活)"
        );

        // 双向半关闭收敛
        c_w.shutdown().await.unwrap();
        u_peer.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("双向 EOF 后 relay 必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0 + 1,
            "命中 mux 通道必须计 relay_path=chunk"
        );
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "relay 返回后 guard 释放,计数归零(与 QuotaIo::Drop 等价)"
        );
    }

    /// ①-形态 A:user 用真 TcpStream(HTTPS/CONNECT 形态,
    /// split_counted_tcp_user 命中 owned 无锁拆半)。
    #[tokio::test]
    async fn secondary_relay_user_channel_tcp_user_owned_halves() {
        let state = sec_state().await;
        let rt = sec_rt(3002, sec_tcp_spec());
        let chunk0 = relay_path_count(&state, "chunk");

        // 真 TCP 对(bind 127.0.0.1:0 + connect)
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let user_tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut u_peer = listener.accept().await.unwrap().0;

        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess);

        let user = CountedUserIo::user(user_tcp, &state, Some(rt.clone()));
        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        let up = sec_pseudo_random(128 * 1024, 0xaaaa_bbbb_cccc_dddd);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        let up2 = up.clone();
        let w = tokio::spawn(async move {
            u_peer.write_all(&up2).await.unwrap();
            u_peer
        });
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "up 方向数据必须穿透");
        let mut u_peer = w.await.unwrap();

        let down = sec_pseudo_random(128 * 1024, 0xeeee_ffff_0000_1111);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        u_peer.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "down 方向数据必须穿透");

        c_w.shutdown().await.unwrap();
        u_peer.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("双向 EOF 后 relay 必须收敛")
            .unwrap();
        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0 + 1,
            "T=TcpStream 泛型实例必须命中 chunk(owned 拆半)"
        );
    }

    /// ①-反向:B7 copy 模式必须关闭 chunk 快路径、回落 copy(红线 1)。
    #[tokio::test]
    async fn secondary_relay_user_channel_copy_mode_falls_back() {
        let cfg = crate::config::ServerConfig {
            relay_mode: "copy".to_string(),
            ..crate::config::ServerConfig::default()
        };
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(cfg, db));
        let rt = sec_rt(3003, sec_tcp_spec());
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess);

        let (mut u_peer, u_local) = tokio::io::duplex(256 * 1024);
        let user = CountedUserIo::user(u_local, &state, Some(rt.clone()));
        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        let up = sec_pseudo_random(4096, 1);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        u_peer.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "copy 模式数据必须照常穿透");

        let down = sec_pseudo_random(4096, 2);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        u_peer.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "copy 模式 down 方向必须照常穿透");

        c_w.shutdown().await.unwrap();
        u_peer.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("copy 模式 relay 必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0,
            "copy 模式不得走 chunk(红线 1)"
        );
        assert_eq!(
            relay_path_count(&state, "copy"),
            copy0 + 1,
            "copy 模式必须回落 copy(对齐主路径计数)"
        );
    }

    /// ①-反向:压缩规则(transport.use_compression=true)一律回落(红线 4)。
    #[tokio::test]
    async fn secondary_relay_user_channel_compressed_spec_falls_back() {
        let state = sec_state().await;
        let mut spec = sec_tcp_spec();
        spec.transport.use_compression = true;
        let rt = sec_rt(3004, spec);
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess);

        let (mut u_peer, u_local) = tokio::io::duplex(256 * 1024);
        let user = CountedUserIo::user(u_local, &state, Some(rt.clone()));
        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        let up = sec_pseudo_random(4096, 3);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        u_peer.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "压缩规则数据必须照常穿透(回落 copy)");

        let down = sec_pseudo_random(4096, 4);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        u_peer.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "压缩规则 down 方向必须照常穿透");

        c_w.shutdown().await.unwrap();
        u_peer.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("压缩规则 relay 必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0,
            "压缩规则不得走 chunk(红线 4)"
        );
        assert_eq!(
            relay_path_count(&state, "copy"),
            copy0 + 1,
            "压缩规则必须回落 copy"
        );
    }

    /// ③-kill-switch:enabled=false 经 relay_user_channel_impl 注入 ——
    /// 行为与现状完全等价(不计 relay_path,数据照常穿透)。
    #[tokio::test]
    async fn secondary_relay_user_channel_kill_switch_disables() {
        let state = sec_state().await;
        let rt = sec_rt(3005, sec_tcp_spec());
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess);

        let (mut u_peer, u_local) = tokio::io::duplex(256 * 1024);
        let user = CountedUserIo::user(u_local, &state, Some(rt.clone()));
        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move {
            relay_user_channel_impl(&st, &rt2, Box::new(user) as BoxedIo, channel, false).await
        });

        let up = sec_pseudo_random(4096, 5);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        u_peer.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "kill-switch=0 数据必须照常穿透(现状等价)");

        let down = sec_pseudo_random(4096, 6);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        u_peer.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "kill-switch=0 down 方向必须照常穿透");

        c_w.shutdown().await.unwrap();
        u_peer.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("kill-switch=0 relay 必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0,
            "kill-switch=0 不计 chunk(现状一致)"
        );
        assert_eq!(
            relay_path_count(&state, "copy"),
            copy0,
            "kill-switch=0 不计 copy(现状本就不计)"
        );
    }

    /// ③-kill-switch 真值表(纯函数形态;OnceLock 进程内只解析一次)。
    #[test]
    fn secondary_fastpath_env_truth_table() {
        assert!(secondary_fastpath_from_env(None), "未设置=默认启用");
        assert!(!secondary_fastpath_from_env(Some("0")), "仅 \"0\" 禁用");
        assert!(
            !secondary_fastpath_from_env(Some(" 0 ")),
            "trim 后 \"0\" 禁用"
        );
        assert!(secondary_fastpath_from_env(Some("1")), "\"1\" 启用");
        assert!(secondary_fastpath_from_env(Some("")), "空串=非 \"0\" 启用");
        assert!(
            secondary_fastpath_from_env(Some("false")),
            "非 \"0\" 值不生效(默认启用)"
        );
    }

    /// ②-计量等价:同一 up/down 载荷,新链(relay_user_channel,kill on)
    /// 与旧链(copy_bidirectional_bounded,现状)EOF 收敛后七处读数相等:
    /// 全局 counter、console 原子、规则 bytes_in/out、ClientUsage.bytes。
    #[tokio::test]
    async fn secondary_chunk_vs_copy_metering_equivalence() {
        const UP: usize = 96 * 1024 + 11;
        const DOWN: usize = 96 * 1024 + 77;

        // 七元组读数(全局 counter / 控制台原子 / 规则 bytes / 客户端用量)
        fn snapshot_full(
            state: &Arc<AppState>,
            rt: &Arc<ProxyRuntime>,
        ) -> (u64, u64, u64, u64, u64, u64, u64) {
            let usage = rt.usage(state);
            (
                state.metrics.bytes_in_total.get(),
                state.metrics.bytes_out_total.get(),
                state.metrics.console_bytes_in.load(Ordering::Relaxed),
                state.metrics.console_bytes_out.load(Ordering::Relaxed),
                rt.bytes_in.load(Ordering::Relaxed),
                rt.bytes_out.load(Ordering::Relaxed),
                usage.bytes.load(Ordering::Relaxed),
            )
        }

        // 跑一条链:同一载荷双向穿透 + EOF 收敛,返回(state, rt, 基线快照)。
        async fn run_chain(
            new_path: bool,
        ) -> (
            (Arc<AppState>, Arc<ProxyRuntime>),
            (u64, u64, u64, u64, u64, u64, u64),
        ) {
            let state = sec_state().await;
            let rt = sec_rt(3100, sec_tcp_spec());
            let sess = sec_make_session();
            let (s, c) = sec_mux_stream_pair().await;
            sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
            let channel = crate::control::QuotaIo::new(s, sess);

            let (mut u_peer, u_local) = tokio::io::duplex(1024 * 1024);
            let user = CountedUserIo::user(u_local, &state, Some(rt.clone()));
            let base = snapshot_full(&state, &rt);
            let st = state.clone();
            let rt2 = rt.clone();
            let relay = tokio::spawn(async move {
                if new_path {
                    relay_user_channel(&st, &rt2, user, channel).await;
                } else {
                    // 现状链:vhost 次级点修前形态(user 位计量流、channel 位通道)
                    let _ = copy_bidirectional_bounded(Box::new(user) as BoxedIo, channel).await;
                }
            });

            let (mut c_r, mut c_w) = tokio::io::split(c);
            let up = sec_pseudo_random(UP, 0x0123_4567_89ab_cdef);
            let down = sec_pseudo_random(DOWN, 0xfedc_ba98_7654_3210);
            let up2 = up.clone();
            let w = tokio::spawn(async move {
                u_peer.write_all(&up2).await.unwrap();
                u_peer
            });
            let mut got = vec![0u8; up.len()];
            c_r.read_exact(&mut got).await.unwrap();
            assert_eq!(got, up);
            let mut u_peer = w.await.unwrap();
            c_w.write_all(&down).await.unwrap();
            let mut got = vec![0u8; down.len()];
            u_peer.read_exact(&mut got).await.unwrap();
            assert_eq!(got, down);

            c_w.shutdown().await.unwrap();
            u_peer.shutdown().await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), relay)
                .await
                .expect("链必须收敛")
                .unwrap();
            ((state, rt), base)
        }

        let ((st_new, rt_new), b_new) = run_chain(true).await;
        let ((st_old, rt_old), b_old) = run_chain(false).await;

        let n = snapshot_full(&st_new, &rt_new);
        let o = snapshot_full(&st_old, &rt_old);
        // 链内增量(chunk − 基线)逐项相等
        let d_new = (
            n.0 - b_new.0,
            n.1 - b_new.1,
            n.2 - b_new.2,
            n.3 - b_new.3,
            n.4 - b_new.4,
            n.5 - b_new.5,
            n.6 - b_new.6,
        );
        let d_old = (
            o.0 - b_old.0,
            o.1 - b_old.1,
            o.2 - b_old.2,
            o.3 - b_old.3,
            o.4 - b_old.4,
            o.5 - b_old.5,
            o.6 - b_old.6,
        );
        assert_eq!(
            d_new, d_old,
            "chunk 链与 copy 链计量必须逐字节等价:chunk={d_new:?} copy={d_old:?}"
        );
        // 绝对值抽查:up 全量计 in(读侧 fill 口径)、down 全量计 out(送达口径)
        assert_eq!(d_new.0, UP as u64, "up 载荷必须全量计 in");
        assert_eq!(d_new.1, DOWN as u64, "down 载荷必须全量计 out");
        assert_eq!(d_new.4, UP as u64, "规则 bytes_in = up 载荷");
        assert_eq!(d_new.5, DOWN as u64, "规则 bytes_out = down 载荷");
        assert_eq!(d_new.6, (UP + DOWN) as u64, "客户端用量 = up + down");
    }

    /// ②-写失败:user 侧写失败注入 IO,chunk 链必须收敛返回、不 panic,
    /// 已计字节与对向实收一致(in=实收于通道侧;out=0,写全失败)。
    #[tokio::test]
    async fn secondary_chunk_metering_write_failure_converges() {
        struct WriteErrIo {
            inner: tokio::io::DuplexStream,
        }
        impl tokio::io::AsyncRead for WriteErrIo {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
            }
        }
        impl tokio::io::AsyncWrite for WriteErrIo {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                std::task::Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    "injected write failure",
                )))
            }
            fn poll_flush(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.inner).poll_flush(cx)
            }
            fn poll_shutdown(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
            }
        }

        let state = sec_state().await;
        let rt = sec_rt(3101, sec_tcp_spec());
        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess);

        // user 侧:WriteErrIo 包 duplex(读正常、写恒失败)
        let (mut u_peer, u_local) = tokio::io::duplex(256 * 1024);
        let user = CountedUserIo::user(WriteErrIo { inner: u_local }, &state, Some(rt.clone()));
        let base_in = state.metrics.bytes_in_total.get();
        let base_out = state.metrics.bytes_out_total.get();
        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        // up 先行:u_peer 写 → relay 读(计 in)→ 通道 → c 实收
        //(c 侧收齐 = relay 已读齐,in 计数已定格为 up 载荷)
        let up = sec_pseudo_random(64 * 1024, 0xdead_beef_cafe_babe);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        let up2 = up.clone();
        let w = tokio::spawn(async move {
            u_peer.write_all(&up2).await.unwrap();
            u_peer
        });
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up);
        let mut u_peer = w.await.unwrap();

        // down 触发写失败:c 写 → relay 读通道 → 写 user 恒 Err → down 泵
        // 以错误结束 → 对向(up)泵不得永存(mux_relay 收敛语义)
        let down = sec_pseudo_random(4096, 0x1234_5678_9abc_def0);
        let _ = c_w.write_all(&down).await;
        let _ = c_w.shutdown().await;
        let _ = u_peer.shutdown().await;
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("写失败后 chunk 链必须收敛(不永存、不 panic)")
            .unwrap();

        let in_delta = state.metrics.bytes_in_total.get() - base_in;
        let out_delta = state.metrics.bytes_out_total.get() - base_out;
        assert_eq!(
            in_delta,
            up.len() as u64,
            "in 计数必须与通道侧实收一致(不重复计量)"
        );
        assert_eq!(out_delta, 0, "user 侧写全失败,不得计 out");
    }

    /// ③/红线 3-收敛:转发进行中规则取消(rt.rule_cancel.cancel()),
    /// relay_user_channel 必须在有界时间内返回(CANCEL_CLOSE_GRACE 1s +
    /// join_relay_pumps 30s 兜底内;测试 timeout 取 35s 上界),IO 不永存。
    /// 收敛语义不新发明,骨架由 rh-transport goal_repair_mux.rs 既有六测锁定。
    #[tokio::test]
    async fn secondary_relay_user_channel_rule_cancel_converges() {
        let state = sec_state().await;
        let rt = sec_rt(3102, sec_tcp_spec());
        let sess = sec_make_session();
        let (s, c) = sec_mux_stream_pair().await;
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(s, sess);

        let (mut u_peer, u_local) = tokio::io::duplex(256 * 1024);
        let user = CountedUserIo::user(u_local, &state, Some(rt.clone()));
        let st = state.clone();
        let rt2 = rt.clone();
        let mut relay =
            tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        // 建立流:up 穿透成功 = 转发进行中
        let up = sec_pseudo_random(4096, 0xbeef_0001);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        let up2 = up.clone();
        let w = tokio::spawn(async move {
            u_peer.write_all(&up2).await.unwrap();
            u_peer
        });
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up);
        drop(w.await.unwrap());

        // 规则禁用/删除形态:取消后 relay 必须收敛(两向泵均在等数据/EOF,
        // 取消级联拆除;不等待对端 FIN)
        rt.rule_cancel.cancel();
        let _ = c_w.shutdown().await;
        tokio::time::timeout(Duration::from_secs(35), &mut relay)
            .await
            .expect("规则取消后 relay 必须在 CANCEL_CLOSE_GRACE + join 兜底内收敛")
            .unwrap();
    }

    /// P0-5 / S3a 端到端:user 为 `CountedUserIo<BoxedIo(RhMuxStream)>`、
    /// channel 为 `QuotaIo<RhMuxStream>`,经 `relay_user_channel` 走默认
    /// `current_thread` 运行时,双向穿透 + clean EOF,断言 `user_lockless` +1、
    /// `user_fallback` +0、`mux_relay_split_stats().1` +0、完成后 `data_conn_count == 0`。
    #[tokio::test]
    async fn p0_5_s3a_relay_user_channel_lockless_e2e() {
        let state = sec_state().await;
        let rt = sec_rt(3201, sec_tcp_spec());
        let chunk0 = relay_path_count(&state, "chunk");

        let (u_s, u_c) = sec_mux_stream_pair().await;
        let (ch_s, ch_c) = sec_mux_stream_pair().await;
        let sess = sec_make_session();
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let channel = crate::control::QuotaIo::new(ch_s, sess.clone());
        let user = CountedUserIo::user(u_s, &state, Some(rt.clone()));

        let before = split_probe::snapshot();
        let mux_before = rh_transport::mux::mux_relay_split_stats();

        let st = state.clone();
        let rt2 = rt.clone();
        let relay = tokio::spawn(async move { relay_user_channel(&st, &rt2, user, channel).await });

        let (mut u_r, mut u_w) = tokio::io::split(u_c);
        let (mut ch_r, mut ch_w) = tokio::io::split(ch_c);

        let up = sec_pseudo_random(64 * 1024 + 333, 0x1111_2222_3333_4444);
        let up2 = up.clone();
        let w_up = tokio::spawn(async move {
            u_w.write_all(&up2).await.unwrap();
            u_w
        });
        let mut got_up = vec![0u8; up.len()];
        ch_r.read_exact(&mut got_up).await.unwrap();
        assert_eq!(got_up, up, "up 方向数据必须穿透");
        let mut u_w = w_up.await.unwrap();

        let down = sec_pseudo_random(64 * 1024 + 555, 0x5555_6666_7777_8888);
        let down2 = down.clone();
        let w_dn = tokio::spawn(async move {
            ch_w.write_all(&down2).await.unwrap();
            ch_w
        });
        let mut got_down = vec![0u8; down.len()];
        u_r.read_exact(&mut got_down).await.unwrap();
        assert_eq!(got_down, down, "down 方向数据必须穿透");
        let mut ch_w = w_dn.await.unwrap();

        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "转发进行中 data_conn_count 不得提前递减"
        );

        ch_w.shutdown().await.unwrap();
        u_w.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("双向 EOF 后 relay_user_channel 必须收敛")
            .unwrap();

        let mut eof = [0u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), ch_r.read(&mut eof))
                .await
                .expect("ch_r EOF 超时")
                .unwrap(),
            0,
            "channel 对端必须收到 clean EOF"
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), u_r.read(&mut eof))
                .await
                .expect("u_r EOF 超时")
                .unwrap(),
            0,
            "user 对端必须收到 clean EOF"
        );

        let after = split_probe::snapshot();
        let mux_after = rh_transport::mux::mux_relay_split_stats();
        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0 + 1,
            "S3a 必须命中 chunk 快路径"
        );
        assert_eq!(
            after.user_lockless,
            before.user_lockless + 1,
            "CountedUserIo<BoxedIo(RhMuxStream)> 必须走无锁拆半"
        );
        assert_eq!(
            after.user_fallback, before.user_fallback,
            "user 侧不得发生 split fallback"
        );
        assert_eq!(
            mux_after.1, mux_before.1,
            "mux_relay 不得发生 split fallback"
        );
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "relay 完成后 data_conn_count 必须归 0"
        );
    }

    /// P2-5:peel_mux_user 对 reversed=true(upstream 反向计量)与非 mux
    /// QuotaIo<DuplexStream> 均必须拒绝(Err)并经 QuotaGuard::rewrap 无损还原,
    /// 不得提前递减 data_conn_count。
    #[tokio::test]
    async fn p2_5_peel_mux_user_rejects_reversed_and_restores_quota() {
        let st = sec_state().await;
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let sess = Session::new(
            "c-p25-peel".into(),
            "s-p25-peel".into(),
            10,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );

        // 1) reversed=true (CountedUserIo::upstream) 包 QuotaIo<RhMuxStream>
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let (s1, mut c1) = sec_mux_stream_pair().await;
        let raw1 = crate::control::QuotaIo::new(s1, sess.clone());
        let rev_io: BoxedIo = Box::new(CountedUserIo::upstream(raw1, &st, None));
        let mut restored1 = match peel_mux_user(rev_io) {
            Err(io) => io,
            Ok(_) => panic!("reversed=true 不得命中 peel_mux_user"),
        };
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "reversed=true 拒绝时不得提前递减 data_conn_count"
        );
        c1.write_all(b"REV_IN").await.unwrap();
        let mut buf1 = [0u8; 6];
        restored1.read_exact(&mut buf1).await.unwrap();
        assert_eq!(&buf1, b"REV_IN", "reversed=true 还原流读半不得丢失数据");
        restored1.write_all(b"REV_OUT").await.unwrap();
        let mut out1 = [0u8; 7];
        c1.read_exact(&mut out1).await.unwrap();
        assert_eq!(&out1, b"REV_OUT", "reversed=true 还原流写半必须正常工作");
        drop(restored1);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "reversed=true 还原流 drop 后 data_conn_count 才应归 0"
        );

        // 2) 非 mux QuotaIo<DuplexStream> (reversed=false)
        sess.data_conn_count.fetch_add(1, Ordering::Relaxed);
        let (mut peer2, local2) = tokio::io::duplex(4096);
        let raw2 = crate::control::QuotaIo::new(Box::new(local2), sess.clone());
        let non_mux_io: BoxedIo = Box::new(CountedUserIo::user(raw2, &st, None));
        let mut restored2 = match peel_mux_user(non_mux_io) {
            Err(io) => io,
            Ok(_) => panic!("DuplexStream 内层不得命中 peel_mux_user"),
        };
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "非 mux 拒绝时必须经 QuotaGuard::rewrap 还原,不得提前递减 data_conn_count"
        );
        peer2.write_all(b"DUP_IN").await.unwrap();
        let mut buf2 = [0u8; 6];
        restored2.read_exact(&mut buf2).await.unwrap();
        assert_eq!(&buf2, b"DUP_IN", "非 mux 还原流读半必须无损");
        restored2.write_all(b"DUP_OUT").await.unwrap();
        let mut out2 = [0u8; 7];
        peer2.read_exact(&mut out2).await.unwrap();
        assert_eq!(&out2, b"DUP_OUT", "非 mux 还原流写半必须无损");
        drop(restored2);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "非 mux 还原流 drop 后 data_conn_count 才应归 0"
        );
    }

    /// P2-3:压缩通道外层 JoinDuplex 在 copy_relay_pair 内必须命中无锁拆半
    /// (split_probe::snapshot().channel_lockless +1,channel_fallback +0)且
    /// 经 copy_batched 双向正常往返与半关闭收敛。
    #[tokio::test]
    async fn p2_3_compressed_channel_join_duplex_hits_lockless_split_in_copy_relay() {
        let state = sec_state().await;
        let rt = sec_rt(3202, sec_tcp_spec());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let user_tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
        let u_peer = listener.accept().await.unwrap().0;
        let user: BoxedIo = Box::new(CountedUserIo::user(user_tcp, &state, Some(rt.clone())));

        let (ch_s, ch_c) = sec_mux_stream_pair().await;
        let comp_fb_before = rh_transport::compress::split_fallback_count();
        let ch_comp = compress_stream(ch_s).await;
        assert_eq!(
            rh_transport::compress::split_fallback_count(),
            comp_fb_before,
            "compress_stream(RhMuxStream) 内层也不得回落 tokio::io::split"
        );
        let peer_comp = compress_stream(ch_c).await;

        let before = split_probe::snapshot();
        let cancel = tokio_util::sync::CancellationToken::new();
        let relay = tokio::spawn(copy_relay_pair(
            user,
            ch_comp,
            None,
            None,
            cancel,
            test_fail_ctx(),
        ));

        let (mut u_r, mut u_w) = u_peer.into_split();
        let (mut c_r, mut c_w) = tokio::io::split(peer_comp);

        let up = sec_pseudo_random(64 * 1024 + 123, 0xaaaa_1111_2222_3333);
        let up2 = up.clone();
        let w_up = tokio::spawn(async move {
            u_w.write_all(&up2).await.unwrap();
            u_w
        });
        let mut got_up = vec![0u8; up.len()];
        c_r.read_exact(&mut got_up).await.unwrap();
        assert_eq!(got_up, up, "压缩 channel copy_relay_pair up 方向必须穿透");
        let mut u_w = w_up.await.unwrap();

        let down = sec_pseudo_random(64 * 1024 + 456, 0xbbbb_4444_5555_6666);
        let down2 = down.clone();
        let w_dn = tokio::spawn(async move {
            c_w.write_all(&down2).await.unwrap();
            c_w
        });
        let mut got_down = vec![0u8; down.len()];
        u_r.read_exact(&mut got_down).await.unwrap();
        assert_eq!(
            got_down, down,
            "压缩 channel copy_relay_pair down 方向必须穿透"
        );
        let mut c_w = w_dn.await.unwrap();

        c_w.shutdown().await.unwrap();
        u_w.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), relay)
            .await
            .expect("压缩 channel copy_relay_pair 必须收敛")
            .unwrap();

        let mut eof = [0u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), c_r.read(&mut eof))
                .await
                .expect("c_r EOF 超时")
                .unwrap(),
            0
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), u_r.read(&mut eof))
                .await
                .expect("u_r EOF 超时")
                .unwrap(),
            0
        );

        let after = split_probe::snapshot();
        assert_eq!(
            after.channel_lockless,
            before.channel_lockless + 1,
            "compress_stream 外层 JoinDuplex 必须命中 channel 无锁拆半"
        );
        assert_eq!(
            after.channel_fallback, before.channel_fallback,
            "channel 侧不得发生 split fallback"
        );
        assert_eq!(
            after.user_lockless,
            before.user_lockless + 1,
            "user 侧 CountedUserIo<TcpStream> 也必须走无锁拆半"
        );
        assert_eq!(
            after.user_fallback, before.user_fallback,
            "user 侧不得发生 split fallback"
        );
    }
}

#[cfg(test)]
mod udp_pump_failure_tests {
    //! v0.5.3 B-1 拆双任务后的两个遗留缺陷回归。
    //!
    //! **问题 1**:监听 socket 失效被误判成"通道死亡" → 每 ~30s 重建死循环。
    //! **问题 2**:下行任务的 ctrl 发送内联 `await` → 拥塞时 90s 探活失效。
    use super::*;
    use crate::config::ServerConfig;
    use crate::state::{ClientUsage, ProxyRuntime};
    use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};

    fn udp_spec() -> rh_protocol::ProxySpec {
        serde_json::from_value(serde_json::json!({
            "name": "udp-fail",
            "kind": "udp",
            "client_id": "cid",
            "bind_ip": "127.0.0.1",
            "bind_port": 0,
            "target_host": "127.0.0.1",
            "target_port": 9,
        }))
        .unwrap()
    }

    async fn state() -> Arc<AppState> {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        Arc::new(AppState::new(ServerConfig::default(), db))
    }

    fn make_rt() -> Arc<ProxyRuntime> {
        Arc::new(ProxyRuntime::new(2001, "cid".to_string(), udp_spec()))
    }

    fn sessions() -> Arc<std::sync::Mutex<std::collections::HashMap<SocketAddr, Instant>>> {
        Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    /// M5:会话表满的拒绝日志必须限频 —— 首条立即可见(超限可排查),
    /// 窗口(15s)内其余只计数,窗口翻页恰好一条并携带累计。
    /// 时间经参数注入,不受真实时钟影响。
    #[test]
    fn m5_udp_reject_log_rate_limits_to_one_per_window() {
        let rl = super::UdpRejectLog::default();
        assert_eq!(rl.note(100_000), 1, "首个拒绝必须立刻上报");
        // 同窗口内 1 万次拒绝:全部只计数
        let logged = (1..=10_000u32)
            .filter(|i| rl.note(100_000 + *i as i64) > 0)
            .count();
        assert_eq!(logged, 0, "窗口内不得再上报");
        // 窗口翻页:恰好一条,携带窗口累计(10_000 计数 + 本包)
        assert_eq!(rl.note(115_000), 10_001);
        assert_eq!(rl.note(115_001), 0, "新窗口内又只计数");
    }

    // ---------------- 问题 2:ctrl 发送不得无限阻塞 ----------------

    /// 队列满时 `ctrl_send` 必须有界返回 `true`(丢弃该帧),而不是永久 park。
    ///
    /// 这是问题 2 的最小判定:容量 4 的通道塞满、接收端**不消费**,修前
    /// `ctrl_tx.send().await` 会永久挂起;修后必须在 `CTRL_SEND_BUDGET`
    /// 附近返回,让调用方继续跑 gc/探活。
    #[tokio::test]
    async fn ctrl_send_returns_when_queue_full_instead_of_blocking_forever() {
        let (tx, _rx) = mpsc::channel::<bytes::Bytes>(4);
        // 填满
        for _ in 0..4 {
            tx.try_send(bytes::Bytes::from_static(b"x")).unwrap();
        }
        let dead = tokio_util::sync::CancellationToken::new();

        let t0 = Instant::now();
        let ok = tokio::time::timeout(
            Duration::from_secs(5),
            ctrl_send(&tx, bytes::Bytes::from_static(b"ping"), &dead),
        )
        .await
        .expect("队列满时 ctrl_send 不得永久阻塞(修前会 park 在 send().await 上)");
        let elapsed = t0.elapsed();

        assert!(ok, "队列满只应丢弃该帧(返回 true),不得判定通道死亡");
        assert!(
            !dead.is_cancelled(),
            "队列满不等于通道死亡,不得 cancel dead"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "必须按 CTRL_SEND_BUDGET 有界返回,实际 {elapsed:?}"
        );
    }

    /// 接收端已 drop(`Closed`)才代表通道真的死了:必须 cancel dead 并返回 false。
    #[tokio::test]
    async fn ctrl_send_cancels_dead_only_when_channel_closed() {
        let (tx, rx) = mpsc::channel::<bytes::Bytes>(4);
        drop(rx);
        let dead = tokio_util::sync::CancellationToken::new();
        let ok = ctrl_send(&tx, bytes::Bytes::from_static(b"ping"), &dead).await;
        assert!(!ok, "接收端已关闭时必须返回 false");
        assert!(dead.is_cancelled(), "通道关闭才允许 cancel dead");
    }

    /// 空队列正常入队(快路径不应引入额外延迟)。
    #[tokio::test]
    async fn ctrl_send_fast_path_enqueues_without_delay() {
        let (tx, mut rx) = mpsc::channel::<bytes::Bytes>(4);
        let dead = tokio_util::sync::CancellationToken::new();
        let t0 = Instant::now();
        assert!(ctrl_send(&tx, bytes::Bytes::from_static(b"pong"), &dead).await);
        assert!(
            t0.elapsed() < Duration::from_millis(50),
            "空队列必须走零 await 的 try_send 快路径"
        );
        assert_eq!(rx.recv().await.unwrap(), bytes::Bytes::from_static(b"pong"));
    }

    /// 保活起点锚:常规路径必须回拨恰好一个 `ping_every`。
    ///
    /// 这个回拨是"首个 gc 就发 PING"的前提(interval 首次 tick 立刻返回,
    /// 不回拨则距上次为 0,永远进不了保活分支)。
    ///
    /// 下溢分支(uptime < ping_every)无法用真实 `Instant` 构造 ——
    /// `Instant` 没有公开构造接口,也不能在安全 Rust 里伪造"刚开机"的时钟。
    /// 该分支的语义(下溢时以 now 为锚、不 panic)见 [`ping_sent_anchor`]
    /// 的文档,此处不引入非移植的时钟 hack 去覆盖它。
    #[test]
    fn ping_sent_anchor_rewinds_by_ping_every() {
        let now = Instant::now();
        let every = Duration::from_secs(30);
        let anchor = ping_sent_anchor(now, every);
        assert_eq!(
            now.duration_since(anchor),
            every,
            "常规路径必须恰好回拨一个 ping_every(否则首个 gc 的保活判定会漂移)"
        );
        // 回拨后首个 gc(远小于 ping_every)必定满足"该发 PING"的条件
        assert!(
            now.duration_since(anchor) >= every,
            "回拨量必须足以让首个 gc tick 走进保活分支"
        );
    }

    /// 零间隔是退化输入:回拨 0 等于不回拨,不得 panic。
    #[test]
    fn ping_sent_anchor_handles_zero_interval() {
        let now = Instant::now();
        assert_eq!(ping_sent_anchor(now, Duration::ZERO), now);
    }

    // ---------------- 问题 2:ctrl 拥塞时 90s 探活仍生效 ----------------

    /// 假读源:立刻返回 `PENDING` 永不就绪(模拟"隧道无帧可读"的死链),
    /// 让 select 只剩 gc 分支可推进。
    struct IdleReader;

    impl tokio::io::AsyncRead for IdleReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    /// **问题 2 的闭环验收**:ctrl 队列被填满且**永不消费**时,
    /// 下行任务仍必须按 `probe_timeout` 判定死链并 cancel `dead`。
    ///
    /// 修前:队列满 → `ctrl_tx.send().await` 永久 park → `gc.tick()` 轮不到
    /// → 探活永不触发 → `dead` 永不被 cancel,服务端自身闭环断掉
    /// (只能等客户端 90s 或 yamux 报错)。
    ///
    /// 用 `PumpTiming` 把 90s 压到毫秒级:被测的是**时序结构**,不是常量。
    #[tokio::test]
    async fn down_probe_fires_even_when_ctrl_queue_is_full() {
        let st = state().await;
        let rt = make_rt();
        let sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let sess_map = sessions();
        // 存活时钟停在很久以前 → 第一个 gc 周期就该判死链
        let last_alive = Arc::new(AtomicI64::new(epoch_ms() - 60_000));
        let usage: Arc<ClientUsage> = Arc::new(ClientUsage::default());
        let dead = tokio_util::sync::CancellationToken::new();

        // ctrl 通道:容量 4 且接收端**不消费**(最坏拥塞)
        let (ctrl_tx, ctrl_rx) = mpsc::channel::<bytes::Bytes>(4);
        for _ in 0..4 {
            ctrl_tx
                .try_send(bytes::Bytes::from_static(b"filler"))
                .unwrap();
        }
        // 接收端保持存活但不读 —— 让 send 一直"满"而不是 Closed
        let _hold = ctrl_rx;

        let timing = PumpTiming {
            gc_every: Duration::from_millis(20),
            ping_every: Duration::from_millis(10),
            probe_timeout: Duration::from_millis(50),
            session_idle: Duration::from_secs(60),
        };

        let h = tokio::spawn({
            let st = st.clone();
            let rt = rt.clone();
            let sock = sock.clone();
            let sess_map = sess_map.clone();
            let last_alive = last_alive.clone();
            let usage = usage.clone();
            let dead = dead.clone();
            async move {
                udp_pump_down_with(
                    &st,
                    &rt,
                    &sock,
                    UdpChanReader::Stream(Box::new(IdleReader)),
                    ctrl_tx,
                    &sess_map,
                    &last_alive,
                    &usage,
                    &dead,
                    &tokio_util::sync::CancellationToken::new(),
                    &tokio_util::sync::CancellationToken::new(),
                    timing,
                )
                .await
            }
        });

        tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect(
                "ctrl 队列满时下行任务必须仍能跑 gc 并按时收敛;                 永久阻塞说明探活闭环断了(修前的行为)",
            )
            .unwrap();
        assert!(
            dead.is_cancelled(),
            "探活超时必须 cancel dead,否则外层永远不知道该重建通道"
        );
    }

    // ---------------- 问题 1:socket 失效 ≠ 通道死亡 ----------------

    /// `sock_failed` 置位后,外层判定必须走"规则退出",**不得**请求新通道。
    ///
    /// 这里直接锁住判定语义(`udp_pump_verdict`),因为完整
    /// `udp_serve_loop` 需要真 UDP 通道 + 会话,构造成本高且判定逻辑本身
    /// 是纯函数。完整链路由 `socket_failure_exits_loop_without_rebuild`
    /// 覆盖。
    #[test]
    fn socket_failure_verdict_is_rule_exit_not_channel_dead() {
        let dead = tokio_util::sync::CancellationToken::new();
        let sock_failed = std::sync::atomic::AtomicBool::new(false);

        // 常态:未失效、通道也未死 → 规则退出(join 已返回,无事可做)
        assert_eq!(
            udp_pump_verdict(&sock_failed, &dead),
            UdpPumpVerdict::RuleExit
        );

        // 通道死亡(无 socket 故障)→ 重建
        dead.cancel();
        assert_eq!(
            udp_pump_verdict(&sock_failed, &dead),
            UdpPumpVerdict::Rebuild
        );

        // ★核心:两者同时成立时,socket 故障必须**优先**被判出。
        // 若这里返回 Rebuild,外层就会去重建通道,而新通道在同一个坏
        // socket 上立刻再失败 —— 每 ~30s 重建一次的死循环。
        sock_failed.store(true, AtomicOrdering::Relaxed);
        assert_eq!(
            udp_pump_verdict(&sock_failed, &dead),
            UdpPumpVerdict::SocketFailed,
            "socket 失效必须优先于通道死亡被判出(否则外层会去重建)"
        );
    }

    /// 收包源始终报错(模拟监听 socket 失效)。
    struct FailingRecv;

    impl UdpRecv for FailingRecv {
        async fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            Err(std::io::Error::from(std::io::ErrorKind::Other))
        }
    }

    /// **问题 1 的闭环验收**:`recv_from` 持续报错时,上行任务必须
    /// **置位 `sock_failed`** 并退出,且**不得** cancel `dead`。
    ///
    /// 这两个断言合起来就是"规则退出 vs 通道死亡"的区分:
    /// - 置位 `sock_failed` → 外层走规则退出(不重建);
    /// - 不 cancel `dead` → 外层不会被误导成"通道死亡"。
    ///
    /// 修前只 `return`(不置位),下行任务随后对已死写半 send 失败 →
    /// cancel `dead` → 外层重建 → 新通道在同一个坏 socket 上再失败 →
    /// 每 ~30s 重建一次的死循环。
    #[tokio::test]
    async fn up_sets_sock_failed_and_does_not_cancel_dead_on_recv_error() {
        let st = state().await;
        let rt = make_rt();
        let sess_map = sessions();
        let last_alive = Arc::new(AtomicI64::new(epoch_ms()));
        let usage: Arc<ClientUsage> = Arc::new(ClientUsage::default());
        let dead = tokio_util::sync::CancellationToken::new();
        let sock_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (_ctrl_tx, ctrl_rx) = mpsc::channel::<bytes::Bytes>(4);
        // 写半:duplex 的一端;测试不关心内容
        let (w, _w_peer) = tokio::io::duplex(4096);

        let h = tokio::spawn({
            let st = st.clone();
            let rt = rt.clone();
            let sess_map = sess_map.clone();
            let last_alive = last_alive.clone();
            let usage = usage.clone();
            let dead = dead.clone();
            let sock_failed = sock_failed.clone();
            async move {
                udp_pump_up(
                    &st,
                    &rt,
                    &FailingRecv,
                    UdpChanWriter::Stream(Box::new(w)),
                    ctrl_rx,
                    &sess_map,
                    &last_alive,
                    &usage,
                    &dead,
                    &sock_failed,
                    &tokio_util::sync::CancellationToken::new(),
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await
            }
        });

        tokio::time::timeout(Duration::from_secs(5), h)
            .await
            .expect("recv_from 持续报错时上行任务必须立刻退出,不得卡住")
            .unwrap();

        assert!(
            sock_failed.load(AtomicOrdering::Relaxed),
            "socket 失效必须置位 sock_failed —— 否则外层无从区分\"socket 坏\"\
             与\"通道坏\",会去重建通道(死循环)"
        );
        assert!(
            !dead.is_cancelled(),
            "socket 失效**不是**通道死亡,不得 cancel dead"
        );
    }

    /// P2-7:上行多包在同一次 `recv_batch` 中被合并进单个 `BytesMut` 缓冲,
    /// 经一次 `write_bytes` / `write_chunk` 送达对端,且每包仍保持标准独立
    /// `UDP_PACKET` 线格式。
    #[tokio::test]
    async fn udp_pump_up_batches_multiple_packets_into_one_chunk() {
        let st = state().await;
        let rt = make_rt();
        let sess_map = sessions();
        let last_alive = Arc::new(AtomicI64::new(epoch_ms()));
        let usage: Arc<ClientUsage> = Arc::new(ClientUsage::default());
        let dead = tokio_util::sync::CancellationToken::new();
        let sock_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let rule_cancel = tokio_util::sync::CancellationToken::new();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (_ctrl_tx, ctrl_rx) = mpsc::channel::<bytes::Bytes>(4);

        let pump_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let pump_addr = pump_sock.local_addr().unwrap();
        let sender1 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sender2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let s1_addr = sender1.local_addr().unwrap();
        let s2_addr = sender2.local_addr().unwrap();

        let expected = vec![
            (s1_addr, b"up-batch-1".to_vec()),
            (s2_addr, b"up-batch-22".to_vec()),
            (s1_addr, b"up-batch-333".to_vec()),
            (s2_addr, b"up-batch-4444".to_vec()),
        ];
        // 在启动泵前先全部注入 loopback 接收队列,确保首次 recv_batch 整批收齐。
        for (idx, (_, payload)) in expected.iter().enumerate() {
            let s = if idx % 2 == 0 { &sender1 } else { &sender2 };
            s.send_to(payload, pump_addr).await.unwrap();
        }
        tokio::task::yield_now().await;

        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = rh_transport::wrap_stream_as_server(
            Box::new(b),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let client = rh_transport::wrap_stream_as_client(
            Box::new(a),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let accept_fut = server.accept();
        let open_fut = client.open_stream();
        let (srv_res, cli_res) = tokio::join!(accept_fut, open_fut);
        let mut srv_stream = srv_res.unwrap();
        let mut cli_stream = cli_res.unwrap();
        let (mut peer_r, _peer_w) = rh_transport::mux::steal_mux_halves(&mut srv_stream).unwrap();
        let (_cli_r, cli_w) = rh_transport::mux::steal_mux_halves(&mut cli_stream).unwrap();

        let h = tokio::spawn({
            let st = st.clone();
            let rt = rt.clone();
            let pump_sock = pump_sock.clone();
            let sess_map = sess_map.clone();
            let last_alive = last_alive.clone();
            let usage = usage.clone();
            let dead = dead.clone();
            let sock_failed = sock_failed.clone();
            let rule_cancel = rule_cancel.clone();
            let shutdown = shutdown.clone();
            async move {
                udp_pump_up(
                    &st,
                    &rt,
                    &pump_sock,
                    UdpChanWriter::Chunks(cli_w),
                    ctrl_rx,
                    &sess_map,
                    &last_alive,
                    &usage,
                    &dead,
                    &sock_failed,
                    &rule_cancel,
                    &shutdown,
                )
                .await
            }
        });

        let chunk = tokio::time::timeout(Duration::from_secs(3), peer_r.read_chunk())
            .await
            .expect("peer read_chunk timeout")
            .unwrap()
            .expect("expected batched chunk");

        let mut decode_buf = bytes::BytesMut::from(chunk.as_ref());
        let mut decoded = Vec::new();
        while let Some((ty, payload)) = rh_protocol::frame::decode_frame(&mut decode_buf).unwrap() {
            assert_eq!(ty, rh_protocol::FrameType::UDP_PACKET);
            let (src, data) = rh_protocol::message::udp_packet::decode(&payload).unwrap();
            let addr: SocketAddr = src.parse().unwrap();
            decoded.push((addr, data.to_vec()));
        }
        assert!(decode_buf.is_empty(), "单批 chunk 末尾不得残留半帧");
        assert_eq!(
            decoded, expected,
            "4 个 UDP 包必须合并进同一次 write_chunk 且解码与原包完全一致"
        );

        let expected_bytes: u64 = expected.iter().map(|(_, p)| p.len() as u64).sum();
        assert_eq!(rt.bytes_in.load(AtomicOrdering::Relaxed), expected_bytes);
        assert_eq!(usage.bytes.load(AtomicOrdering::Relaxed), expected_bytes);
        assert_eq!(sess_map.lock().unwrap().len(), 2);

        rule_cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .unwrap()
            .unwrap();
    }

    /// P2-7:下行从同一 chunk 与后续就绪 chunk 排空多帧 `UDP_PACKET` 并通过
    /// `send_to_batch` 发送,同时严格保序处理中间插入的 `PING` → `PONG`。
    #[tokio::test]
    async fn udp_pump_down_batches_frames_and_preserves_ping_pong_order() {
        let st = state().await;
        let rt = make_rt();
        let sess_map = sessions();
        let last_alive = Arc::new(AtomicI64::new(epoch_ms()));
        let usage: Arc<ClientUsage> = Arc::new(ClientUsage::default());
        let dead = tokio_util::sync::CancellationToken::new();
        let rule_cancel = tokio_util::sync::CancellationToken::new();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<bytes::Bytes>(8);

        let pump_sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let u1 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let u2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let u1_addr = u1.local_addr().unwrap();
        let u2_addr = u2.local_addr().unwrap();

        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = rh_transport::wrap_stream_as_server(
            Box::new(b),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let client = rh_transport::wrap_stream_as_client(
            Box::new(a),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let (srv_res, cli_res) = tokio::join!(server.accept(), client.open_stream());
        let mut srv_stream = srv_res.unwrap();
        let mut cli_stream = cli_res.unwrap();
        let (pump_r, _pump_w) = rh_transport::mux::steal_mux_halves(&mut srv_stream).unwrap();
        let (_peer_r, mut peer_w) = rh_transport::mux::steal_mux_halves(&mut cli_stream).unwrap();

        let encode_udp = |buf: &mut bytes::BytesMut, addr: SocketAddr, data: &[u8]| {
            let payload = rh_protocol::message::udp_packet::encode(&addr.to_string(), data);
            rh_protocol::frame::encode_frame(buf, rh_protocol::FrameType::UDP_PACKET, &payload);
        };

        // chunk1: [UDP1, UDP2, PING, UDP3, UDP4]
        let mut chunk1 = bytes::BytesMut::new();
        encode_udp(&mut chunk1, u1_addr, b"down-1");
        encode_udp(&mut chunk1, u2_addr, b"down-2");
        let ping_payload = serde_json::to_vec(&rh_protocol::message::Ping {
            ts_ms: 0,
            probe: true,
        })
        .unwrap();
        rh_protocol::frame::encode_frame(&mut chunk1, rh_protocol::FrameType::PING, &ping_payload);
        encode_udp(&mut chunk1, u1_addr, b"down-3");
        encode_udp(&mut chunk1, u2_addr, b"down-4");

        // 另写两个独立 chunk(测 try_read_chunk 跨 chunk 批排空)
        let mut chunk2 = bytes::BytesMut::new();
        encode_udp(&mut chunk2, u1_addr, b"down-5");
        let mut chunk3 = bytes::BytesMut::new();
        encode_udp(&mut chunk3, u2_addr, b"down-6");

        peer_w.write_chunk(chunk1.freeze()).await.unwrap();
        peer_w.write_chunk(chunk2.freeze()).await.unwrap();
        peer_w.write_chunk(chunk3.freeze()).await.unwrap();

        let h = tokio::spawn({
            let st = st.clone();
            let rt = rt.clone();
            let pump_sock = pump_sock.clone();
            let sess_map = sess_map.clone();
            let last_alive = last_alive.clone();
            let usage = usage.clone();
            let dead = dead.clone();
            let rule_cancel = rule_cancel.clone();
            let shutdown = shutdown.clone();
            async move {
                udp_pump_down_with(
                    &st,
                    &rt,
                    &pump_sock,
                    UdpChanReader::Chunks {
                        r: pump_r,
                        buf: bytes::BytesMut::with_capacity(2048),
                    },
                    ctrl_tx,
                    &sess_map,
                    &last_alive,
                    &usage,
                    &dead,
                    &rule_cancel,
                    &shutdown,
                    PumpTiming::PROD,
                )
                .await
            }
        });

        let pong_frame = tokio::time::timeout(Duration::from_secs(3), ctrl_rx.recv())
            .await
            .expect("PONG timeout")
            .expect("ctrl channel closed without PONG");
        let mut pong_buf = bytes::BytesMut::from(pong_frame.as_ref());
        let (pong_ty, _) = rh_protocol::frame::decode_frame(&mut pong_buf)
            .unwrap()
            .expect("valid PONG frame");
        assert_eq!(pong_ty, rh_protocol::FrameType::PONG);

        async fn recv_n(sock: &UdpSocket, count: usize) -> Vec<Vec<u8>> {
            let mut out = Vec::with_capacity(count);
            let mut buf = [0u8; 64];
            for _ in 0..count {
                let (n, _) = tokio::time::timeout(Duration::from_secs(3), sock.recv_from(&mut buf))
                    .await
                    .expect("udp recv timeout")
                    .unwrap();
                out.push(buf[..n].to_vec());
            }
            out
        }

        let (got_u1, got_u2) = tokio::join!(recv_n(&u1, 3), recv_n(&u2, 3));
        assert_eq!(
            got_u1,
            vec![b"down-1".to_vec(), b"down-3".to_vec(), b"down-5".to_vec()]
        );
        assert_eq!(
            got_u2,
            vec![b"down-2".to_vec(), b"down-4".to_vec(), b"down-6".to_vec()]
        );

        let expected_bytes = 6 * 6u64;
        assert_eq!(rt.bytes_out.load(AtomicOrdering::Relaxed), expected_bytes);
        assert_eq!(usage.bytes.load(AtomicOrdering::Relaxed), expected_bytes);
        assert_eq!(sess_map.lock().unwrap().len(), 2);

        rule_cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .unwrap()
            .unwrap();
    }
}

#[cfg(test)]
mod udp_pump_survives_reconnect_tests {
    //! A2 回归:服务端 UDP 泵在客户端重连后**不得**永久失效。
    //!
    //! 修前 `close_proxy_channels` 把 `udp_new_channel_tx` 置 None →
    //! `udp_serve_loop` 的 `new_rx.recv()` 立刻返回 None → 泵 return。
    //! 泵只在 spawn_runtime / bind_error_retry 启动,客户端重连不重建运行时,
    //! 于是重连后 UDP 规则永久不工作,且 `udp_on_channel` 见 None 时静默丢流。
    //!
    //! 修后:泵的生死只由 `rule_cancel` / `state.shutdown` 决定,sender 保留。
    use super::*;
    use crate::config::ServerConfig;
    use crate::state::ProxyRuntime;

    /// ProxySpec 无 Default;沿用 api.rs 测试里的 serde 构造法。
    fn udp_spec() -> rh_protocol::ProxySpec {
        serde_json::from_value(serde_json::json!({
            "name": "udp-a2",
            "kind": "udp",
            "client_id": "cid",
            "bind_ip": "127.0.0.1",
            "bind_port": 0,
            "target_host": "127.0.0.1",
            "target_port": 9,
        }))
        .unwrap()
    }

    fn make_rt() -> Arc<ProxyRuntime> {
        Arc::new(ProxyRuntime::new(1001, "cid".to_string(), udp_spec()))
    }

    /// 粘性选路:同一 `cache_key` 恒定落到同一成员,不同键分散到各成员。
    ///
    /// 这是 B3「分组缓存命中率只到 1/N」的回归锁。轮询选路下,同一资源的
    /// 第 1 个请求写成员 A、第 2 个查成员 B —— 跨请求必然 MISS。这里直接
    /// 断言选路结果对同一 affinity 稳定、对不同 affinity 覆盖到多个成员。
    #[tokio::test]
    async fn sticky_pick_is_stable_per_affinity_and_spreads_keys() {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(ServerConfig::default(), db));
        // 三个同组、同 kind/bind 的成员(vhost http 也走这条组键)
        let mut rts = Vec::new();
        for id in 1..=3u64 {
            let mut spec = udp_spec();
            spec.id = id;
            spec.kind = rh_protocol::ProxyKind::Http;
            spec.bind_port = 9000;
            spec.group = Some("g1".into());
            let rt = Arc::new(ProxyRuntime::new(id, format!("cid{id}"), spec));
            state.proxies.runtimes.insert(id, rt.clone());
            rts.push(rt);
        }
        let spec0 = rts[0].spec.read().await.clone();
        let key = crate::state::ProxyManager::group_key(&spec0).unwrap();
        let g = state.proxies.group_entry(&key);
        {
            let mut m = g.members.write().await;
            m.extend(1..=3u64);
        }
        // 会话在线(选路要求 session 存在)
        for id in 1..=3u64 {
            let (tx, _rx) = tokio::sync::mpsc::channel(4);
            state.sessions.register(crate::session::Session::new(
                format!("cid{id}"),
                format!("sid-{id}"),
                id,
                tokio_util::sync::CancellationToken::new(),
                tx,
            ));
        }

        // 同一 affinity 重复取,必须恒为同一个成员
        let a1 = group_pick_sticky(&state, &rts[0], "a.com\0/index.html")
            .await
            .expect("组内应能选出成员");
        for _ in 0..20 {
            let a = group_pick_sticky(&state, &rts[0], "a.com\0/index.html")
                .await
                .unwrap();
            assert_eq!(
                a.id, a1.id,
                "同一 cache_key 必须恒定落同一成员,否则缓存跨请求必 MISS"
            );
        }

        // 不同 affinity 应覆盖到多个成员(否则粘性退化成单点)
        let mut seen = std::collections::HashSet::new();
        for i in 0..60 {
            let k = format!("a.com\0/asset{i}.js");
            let m = group_pick_sticky(&state, &rts[0], &k).await.unwrap();
            seen.insert(m.id);
        }
        assert!(
            seen.len() > 1,
            "不同 cache_key 必须分散到多个成员(实际只有 {seen:?}),否则负载不均"
        );

        // 轮询选路仍然存在且不粘性(TCP 数据面继续用它)
        let mut rr_seen = std::collections::HashSet::new();
        for _ in 0..6 {
            let m = group_pick(&state, &rts[0]).await.unwrap();
            rr_seen.insert(m.id);
        }
        assert!(
            rr_seen.len() > 1,
            "轮询选路必须继续把连接均摊到多个成员(实际 {rr_seen:?})"
        );
    }

    /// 契约 1:close 之后 sender 仍在(旧实现会变成 None)。
    #[tokio::test]
    async fn close_proxy_channels_keeps_udp_sender() {
        let rt = make_rt();
        // 模拟泵启动时注册 sender
        let (tx, _rx) = mpsc::channel::<BoxedIo>(4);
        *rt.udp_new_channel_tx.lock().await = Some(tx);
        assert!(rt.udp_new_channel_tx.lock().await.is_some());

        close_proxy_channels(&rt).await;

        assert!(
            rt.udp_new_channel_tx.lock().await.is_some(),
            "A2:close_proxy_channels 不得把 sender 置 None —— 否则泵退出后\
             客户端重连也不会重建(泵只在 spawn_runtime 时启),UDP 永久失效"
        );
    }

    /// 契约 2:发送端全 drop 后泵仍存活,只由 rule_cancel 退出。
    #[tokio::test]
    async fn pump_outlives_sender_drop_and_exits_on_rule_cancel() {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(ServerConfig::default(), db));
        let rt = make_rt();
        let sock = Arc::new(
            UdpSocket::bind("127.0.0.1:0")
                .await
                .expect("bind local udp"),
        );
        let h = tokio::spawn(udp_serve_loop(state.clone(), rt.clone(), sock));

        // 等泵注册好 sender,然后丢掉它(模拟 close 之后没有新通道抵达)
        for _ in 0..50 {
            if rt.udp_new_channel_tx.lock().await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        *rt.udp_new_channel_tx.lock().await = None;

        // 旧实现:recv() 立即 None → return → 这里会 finished
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !h.is_finished(),
            "A2:发送端 drop 后泵必须继续存活(等待重连后的新通道),\
             不得因 recv()=None 就退出"
        );

        // 真正的退出条件:规则取消
        rt.rule_cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("rule_cancel 后泵必须退出(否则是泄漏)")
            .unwrap();
    }
}

#[cfg(test)]
mod group_listener_ownership_tests {
    //! A6 回归:组共享监听的生死属于**组**,不属于属主成员。
    //!
    //! 修前 `tcp_serve_loop` select 的是传入 `rt` 的 `rule_cancel`,而
    //! runtime.rs 传的正是**属主成员**。属主被禁用/改端口 → teardown
    //! 无条件 cancel → 监听 fd 释放,但 `listener_bound` 仍为 true →
    //! 其余成员 spawn 时看到 true 跳过重绑 → 组端口**永久拒绝连接**。
    //!
    //! 修后:共享 loop 走 `tcp_serve_loop_group`,只由组级 `serve_cancel`
    //! 退出;属主自己的 rule_cancel 取消不影响它。
    use super::*;
    use crate::config::ServerConfig;
    use crate::state::ProxyRuntime;

    fn group_spec(port: u16, group: &str) -> rh_protocol::ProxySpec {
        serde_json::from_value(serde_json::json!({
            "name": "g1",
            "kind": "tcp",
            "client_id": "cid",
            "bind_ip": "127.0.0.1",
            "bind_port": port,
            "target_host": "127.0.0.1",
            "target_port": 9,
            "group": group,
        }))
        .unwrap()
    }

    /// 接线断言:runtime 给**组**绑定监听时,必须走 `tcp_serve_loop_group`
    /// (组级 cancel),不能走随属主 `rule_cancel` 退出的独享版本。
    ///
    /// 这条是源码级检查 —— 前一版测试直接调 `tcp_serve_loop_group`,把接线
    /// 回退成 `tcp_serve_loop` 后仍然通过,完全抓不住回归。接线才是缺陷所在。
    #[test]
    fn runtime_wires_group_listener_to_group_cancel() {
        let src = include_str!("runtime.rs");
        let marker = "let group_cancel = token.clone();";
        let start = src
            .find(marker)
            .expect("共享监听分支必须用组级 cancel(见 A6)");
        let rest = &src[start..];
        let end = rest
            .find("return Ok(());")
            .expect("分支应以 return Ok 结束");
        let branch = &rest[..end];
        assert!(
            branch.contains("tcp_serve_loop_group"),
            "A6:共享监听必须走 tcp_serve_loop_group(组级 cancel);当前:\n{branch}"
        );
        assert!(
            !branch.contains("crate::data::tcp_serve_loop("),
            "A6:不得回退到随属主 rule_cancel 退出的独享版本;当前:\n{branch}"
        );
    }

    /// 核心断言:属主 rule_cancel 取消后,共享 serve loop **仍能 accept**;
    /// 只有组级 serve_cancel 才让它退出。
    #[tokio::test]
    async fn shared_listener_survives_owner_cancel() {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(ServerConfig::default(), db));
        let spec = group_spec(0, "gA6");
        let rt = Arc::new(ProxyRuntime::new(1, "cid".into(), spec));

        // 绑定一个真实监听(端口 0 由系统分配)
        let std_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_l.set_nonblocking(true).unwrap();
        let addr = std_l.local_addr().unwrap();
        let l = TcpListener::from_std(std_l).unwrap();

        let group_cancel = tokio_util::sync::CancellationToken::new();
        let h = tokio::spawn(tcp_serve_loop_group(
            state.clone(),
            rt.clone(),
            l,
            group_cancel.clone(),
        ));

        // 属主取消(teardown 会做的事)
        rt.rule_cancel.cancel();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !h.is_finished(),
            "A6:属主 rule_cancel 取消后共享 serve loop 不得退出(组监听属于组)"
        );

        // 仍能建立 TCP 连接(监听 fd 还在)
        let conn =
            tokio::time::timeout(Duration::from_secs(2), tokio::net::TcpStream::connect(addr))
                .await
                .expect("A6:属主取消后组端口必须仍可连接")
                .expect("connect");
        drop(conn);

        // 只有组级取消才退出
        group_cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("组级 serve_cancel 后必须退出")
            .unwrap();
    }

    /// 对照:独享端口的 serve loop 仍随自己的 rule_cancel 退出(语义未变)。
    #[tokio::test]
    async fn exclusive_listener_exits_on_own_rule_cancel() {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(ServerConfig::default(), db));
        let spec = group_spec(0, ""); // 无组 = 独享
        let rt = Arc::new(ProxyRuntime::new(2, "cid".into(), spec));

        let std_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std_l.set_nonblocking(true).unwrap();
        let l = TcpListener::from_std(std_l).unwrap();

        let h = tokio::spawn(tcp_serve_loop(state.clone(), rt.clone(), l));
        rt.rule_cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("独享端口必须随 rule_cancel 退出")
            .unwrap();
    }
}

// ---------------- B6:有界双向中继(裸 copy_bidirectional 的收敛替代) ----------------

/// 双向中继,带半关闭有界兜底。
///
/// 替换裸 `tokio::io::copy_bidirectional`:`copy_bidirectional` 在一侧
/// clean EOF 后会无限期等待对向 EOF —— 对端永不回 FIN 时 socket 永久停在
/// FIN-WAIT-2/CLOSING,fd 与连接计数一起泄漏。这里保持"等对向结束"的语义,
/// 只把等待上限交给 `halfclose_grace`(默认 30s,`RH_HALFCLOSE_GRACE_SECS`
/// 可覆盖,0 = 旧行为)。
///
/// 与 [`copy_relay_pair`] 的差异:本函数不做字节计量/限速/失败归因,
/// 用于 vhost / visitor 裸中继路径(这些路径的计量在 CountedUserIo 上)。
///
/// 注意:不用 `tokio::spawn` —— 入参是 `&mut`(非 'static),拆半句柄不能
/// move 进独立任务。这里用 `select!` 在同一 future 内并发双向 copy:先完成
/// 的一向关闭对向写半,然后在 `halfclose_grace` 内等第二向自然结束;超时
/// 则直接返回(拆半句柄随函数返回 drop → fd 释放)。
pub async fn copy_bidirectional_bounded(
    user: rh_transport::BoxedIo,
    channel: rh_transport::BoxedIo,
) -> std::io::Result<(u64, u64)> {
    // M1 / P2-3:user 侧先剥 CountedUserIo 走无锁拆半,channel 侧 split_boxed_io;
    // 搬运走 copy_batched(64KiB ReadBuf 直读 + writev 聚合 + 持续预取)。
    let ((mut a_r, mut a_w), _user_quota_guard) = split_user_halves(user);
    let (channel, _ch_quota_guard) = crate::control::QuotaIo::peel(channel);
    let (mut b_r, mut b_w) = split_channel_halves(channel);
    let up = async {
        let n = rh_transport::copy::copy_batched(&mut a_r, &mut b_w, None)
            .await
            .ok();
        let _ = b_w.shutdown().await;
        n
    };
    let down = async {
        let n = rh_transport::copy::copy_batched(&mut b_r, &mut a_w, None)
            .await
            .ok();
        let _ = a_w.shutdown().await;
        n
    };
    futures::pin_mut!(up, down);
    // 先完成的一向决定后续等待上限
    let (first_up, n) = tokio::select! {
        n = &mut up => (true, n),
        n = &mut down => (false, n),
    };
    let grace = rh_transport::halfclose_grace();
    let second = if grace == std::time::Duration::MAX {
        if first_up {
            (&mut down).await
        } else {
            (&mut up).await
        }
    } else {
        match tokio::time::timeout(grace, async {
            if first_up {
                (&mut down).await
            } else {
                (&mut up).await
            }
        })
        .await
        {
            Ok(v) => v,
            Err(_) => {
                static WARNED: std::sync::Once = std::sync::Once::new();
                WARNED.call_once(|| {
                    tracing::warn!(
                        grace_secs = grace.as_secs(),
                        "half-close timeout: peer never completed close handshake; \
                         aborting vhost/visitor relay to release the stream"
                    );
                });
                None
            }
        }
    };
    let (u, d) = if first_up {
        (n.unwrap_or(0), second.unwrap_or(0))
    } else {
        (second.unwrap_or(0), n.unwrap_or(0))
    };
    Ok((u, d))
}
