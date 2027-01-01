//! 上游直连多路复用连接池 (`PeerPool` / `RouteHandle`)。
//!
//! 职责：
//! - 维护某 `TunnelRouteSpec` 下每个下游候选的常驻多路复用载体与保活任务；
//! - 支持 `fifo` / `round` / `rand` / `best_rtt` 四种选路策略；
//! - 支持 `max_fails` + `fail_timeout_s` 熔断及单次用户连接内排除失败候选的 `retries` 故障转移；
//! - 严格模式（Strict Chain）：拿不到健康上游流直接报错，绝不静默直连目标；
//! - 热更新无损复用未变更 peer；仅密钥变更或被移除 peer 的旧载体等活跃流自然排空后再调用
//!   `mux.shutdown_all()`，确保零中断与零 fd 泄漏。

use crate::tunnel::auth::{
    client_handshake_with_mode, run_client_keepalive_with_probe, to_transport_protocol,
    MuxShutdownGuard, PeerAuthLookup,
};
use anyhow::{anyhow, bail, Result};
use rh_core::bandwidth::BandwidthQuantity;
use rh_core::ratelimit::TokenBucket;
use rh_protocol::{
    frame, FrameType, PeerLinkMode, PeerOpenStream, PeerTarget, ProbeHopResult, RouteStrategy,
    TunnelRouteSpec,
};
use rh_transport::{BoxedIo, ClientTransportConfig, Multiplexer, TlsClientOptions};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot, Mutex, Notify, RwLock};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// 被替换/退役载体的最大自然排空宽限期，超时后强关防 fd 永久滞留。
const CARRIER_DRAIN_GRACE: Duration = Duration::from_secs(60);
/// `best_rtt` 迟滞防抖绝对最小门限（5ms）；实际门限为 `max(5ms, prev_rtt / 10)`。
const BEST_RTT_HYSTERESIS_MIN_US: u64 = 5_000;
/// 正向 `best_rtt` 后台探测巡检间隔（仅无存活载体的候选实际拨号，有存活载体时纯内存原子检查）。
const BEST_RTT_PROBE_INTERVAL: Duration = Duration::from_secs(5);
/// 正向 `best_rtt` 探测拨号失败退避初值与上限（5s -> 10s -> 20s -> 40s -> 60s）。
const BEST_RTT_BACKOFF_BASE_S: u64 = 5;
const BEST_RTT_BACKOFF_MAX_S: u64 = 60;

/// 为每个 `PeerSlot` 实例分配全局唯一单调 ID，使后台探测退避绑定到具体槽位实例而非仅 `node_id`。
static NEXT_SLOT_UID: AtomicU64 = AtomicU64::new(1);

fn has_any_live_carrier(lanes: &[Arc<CarrierLane>]) -> bool {
    lanes.iter().any(|l| {
        l.active
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(|c| !c.is_dead())
    })
}

/// 幂等记账某载体进入死亡/退役态；在纯叶级 `rtt_lock` 内串行执行去重标记与存活计数扣减，
/// 计数归零时同步清零 `ewma_rtt_us`。唯一允许锁序为 `lane.active -> rtt_lock`，`rtt_lock` 内部绝不获取任何其他锁。
fn mark_carrier_dead_and_account(
    dead: &AtomicBool,
    rtt_accounted_dead: &AtomicBool,
    rtt_lock: &std::sync::Mutex<usize>,
    ewma_rtt_us: &AtomicU64,
) {
    dead.store(true, Ordering::Release);
    let mut live_count = rtt_lock.lock().unwrap();
    if !rtt_accounted_dead.swap(true, Ordering::AcqRel) {
        *live_count = live_count.saturating_sub(1);
        if *live_count == 0 {
            ewma_rtt_us.store(0, Ordering::Release);
        }
    }
}

/// 刚完成握手、尚未注入 `CarrierLane` 与启动保活任务的待安装载体。
struct PendingCarrier {
    carrier: Arc<ActiveCarrier>,
    ctrl: BoxedIo,
    heartbeat_s: u32,
    probe_rx: mpsc::Receiver<oneshot::Sender<Result<u64, String>>>,
    keepalive_cancel: CancellationToken,
    dead: Arc<AtomicBool>,
    rtt_accounted_dead: Arc<AtomicBool>,
    mux: Arc<Multiplexer>,
}

/// 每条业务流在所属载体上的活跃租约（Drop 时递减计数并唤醒排空等待者）。
pub struct StreamLease {
    active_streams: Arc<AtomicUsize>,
    drain_notify: Arc<Notify>,
}

impl Drop for StreamLease {
    fn drop(&mut self) {
        if self.active_streams.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drain_notify.notify_waiters();
        }
    }
}

struct ActiveCarrier {
    mux: Arc<Multiplexer>,
    keepalive_cancel: CancellationToken,
    dead: Arc<AtomicBool>,
    rtt_accounted_dead: Arc<AtomicBool>,
    rtt_lock: Arc<std::sync::Mutex<usize>>,
    ewma_rtt_us: Arc<AtomicU64>,
    active_streams: Arc<AtomicUsize>,
    drain_notify: Arc<Notify>,
    probe_tx: mpsc::Sender<oneshot::Sender<Result<u64, String>>>,
    used_current_secret: bool,
    secret_gen: u64,
}

impl ActiveCarrier {
    fn is_dead(&self) -> bool {
        self.dead.load(Ordering::Acquire)
    }

    fn take_lease(&self) -> StreamLease {
        self.active_streams.fetch_add(1, Ordering::AcqRel);
        StreamLease {
            active_streams: self.active_streams.clone(),
            drain_notify: self.drain_notify.clone(),
        }
    }

    fn account_dead(&self) {
        mark_carrier_dead_and_account(
            &self.dead,
            &self.rtt_accounted_dead,
            &self.rtt_lock,
            &self.ewma_rtt_us,
        );
    }

    /// 优雅排空退役：停止分配新流并立即退出 RTT 存活计数，等活跃流归零（或宽限期满/进程关闭）后强关载体。
    /// 须在释放 `lane.active.write()` 写锁后调用。
    fn retire_gracefully(self: Arc<Self>, shutdown: CancellationToken) {
        self.account_dead();
        tokio::spawn(async move {
            let drain_fut = async {
                loop {
                    let notified = self.drain_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.active_streams.load(Ordering::Acquire) == 0 {
                        break;
                    }
                    notified.await;
                }
            };
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = tokio::time::timeout(CARRIER_DRAIN_GRACE, drain_fut) => {}
            }
            self.keepalive_cancel.cancel();
            self.mux.shutdown_all();
        });
    }

    /// 立即强制关停（用于故障载体淘汰或进程关闭；须在释放 `lane.active.write()` 写锁后调用）。
    fn shutdown_immediately(&self) {
        self.account_dead();
        self.keepalive_cancel.cancel();
        self.mux.shutdown_all();
    }

    /// 仅用于未纳入 `live_count` 计数的载体提前中止（如 `slot_cancel` / 旧密钥拒收分支）。
    fn abort_unregistered(&self) {
        self.dead.store(true, Ordering::Release);
        self.rtt_accounted_dead.store(true, Ordering::Release);
        self.keepalive_cancel.cancel();
        self.mux.shutdown_all();
    }
}

struct BreakerState {
    fails: u32,
    open_until: Option<Instant>,
}

/// 单条物理载体通道（每条载体独立拨号锁、独立 500ms 冷却与无阻塞热路径读锁）。
struct CarrierLane {
    carrier_index: u16,
    active: std::sync::RwLock<Option<Arc<ActiveCarrier>>>,
    dial_lock: Mutex<()>,
    last_dial_fail: std::sync::Mutex<Option<Instant>>,
    warming: AtomicBool,
}

impl CarrierLane {
    fn new(carrier_index: u16) -> Self {
        Self {
            carrier_index,
            active: std::sync::RwLock::new(None),
            dial_lock: Mutex::new(()),
            last_dial_fail: std::sync::Mutex::new(None),
            warming: AtomicBool::new(false),
        }
    }

    fn is_in_cooldown(&self, now: Instant) -> bool {
        self.last_dial_fail
            .lock()
            .unwrap()
            .map(|prev| now.duration_since(prev) < Duration::from_millis(500))
            .unwrap_or(false)
    }
}

struct WarmingReset<'a>(&'a AtomicBool);
impl Drop for WarmingReset<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct PeerSlot {
    slot_uid: u64,
    tunnel_id: u64,
    client_id: String,
    target: PeerTarget,
    /// 动态密钥槽 `(auth_secret, auth_secret_old)`：供反向模式原地热更新密钥而不踢断存量载体。
    secrets: Arc<std::sync::RwLock<(String, String)>>,
    /// 当前密钥代次：每次 `auth_secret` 变化递增，用于防旧密钥在途反向连接覆盖同代新密钥健康载体。
    secret_gen: AtomicU64,
    lanes: Arc<[Arc<CarrierLane>]>,
    rr_carrier: AtomicUsize,
    breaker: std::sync::Mutex<BreakerState>,
    /// 全通道无健康载体时的槽位级 500ms 单航班失败冷却（防止节点宕机时在 500ms 窗内跨 k 条通道重复拨号）。
    slot_last_dial_fail: std::sync::Mutex<Option<Instant>>,
    /// 叶级 RTT 存活载体计数锁（内部值为当前存活载体数 `live_count`，永不跨 `.await`；
    /// 唯一锁序为 `lane.active -> rtt_lock`，`rtt_lock` 内部绝不获取其他锁）。
    rtt_lock: Arc<std::sync::Mutex<usize>>,
    ewma_rtt_us: Arc<AtomicU64>,
    last_pong_ms: Arc<AtomicU64>,
    /// 路由级关闭令牌：供存量活跃载体在 `retire()` 后继续按 60s `CARRIER_DRAIN_GRACE` 优雅排空。
    route_shutdown: CancellationToken,
    /// 槽位级退役令牌：`retire()`/`shutdown_now()` 立即取消以中止全部在途拨号，避免阻塞或泄漏。
    slot_cancel: CancellationToken,
}

impl PeerSlot {
    fn new(
        tunnel_id: u64,
        client_id: String,
        target: PeerTarget,
        route_shutdown: CancellationToken,
    ) -> Self {
        let k = target.pool_carriers.clamp(1, 4) as usize;
        let lanes: Arc<[Arc<CarrierLane>]> = (0..k)
            .map(|i| Arc::new(CarrierLane::new(i as u16)))
            .collect::<Vec<_>>()
            .into();
        let slot_cancel = route_shutdown.child_token();
        let secrets = Arc::new(std::sync::RwLock::new((
            target.auth_secret.clone(),
            target.auth_secret_old.clone(),
        )));
        Self {
            slot_uid: NEXT_SLOT_UID.fetch_add(1, Ordering::Relaxed),
            tunnel_id,
            client_id,
            target,
            secrets,
            secret_gen: AtomicU64::new(0),
            lanes,
            rr_carrier: AtomicUsize::new(0),
            breaker: std::sync::Mutex::new(BreakerState {
                fails: 0,
                open_until: None,
            }),
            slot_last_dial_fail: std::sync::Mutex::new(None),
            rtt_lock: Arc::new(std::sync::Mutex::new(0)),
            ewma_rtt_us: Arc::new(AtomicU64::new(0)),
            last_pong_ms: Arc::new(AtomicU64::new(0)),
            route_shutdown,
            slot_cancel,
        }
    }

    fn has_live_carrier(&self) -> bool {
        has_any_live_carrier(&self.lanes)
    }

    /// 在持有 `lane.active.write()` 期间于纯叶级 `rtt_lock` 内原子完成：
    /// 1) 如有被替换旧载体 `old`，先行标记 `dead` 并幂等扣减 `live_count`；
    /// 2) 若扣减后 `live_count == 0`（精确 `0 -> 1` 恢复或单 lane 替换），清零残余旧 `ewma_rtt_us`；
    /// 3) 递增 `live_count += 1`，确保新载体对外可见之前已完成登记，彻底杜绝 `live_count` 泄漏与竞态抹零。
    fn account_replace_and_register_live(&self, old: Option<&ActiveCarrier>) {
        let mut live_count = self.rtt_lock.lock().unwrap();
        if let Some(o) = old {
            o.dead.store(true, Ordering::Release);
            if !o.rtt_accounted_dead.swap(true, Ordering::AcqRel) {
                *live_count = live_count.saturating_sub(1);
            }
        }
        if *live_count == 0 {
            self.ewma_rtt_us.store(0, Ordering::Release);
        }
        *live_count += 1;
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_carrier_keepalive(
        &self,
        ctrl: BoxedIo,
        heartbeat_s: u32,
        probe_rx: mpsc::Receiver<oneshot::Sender<Result<u64, String>>>,
        keepalive_cancel: CancellationToken,
        dead: Arc<AtomicBool>,
        rtt_accounted_dead: Arc<AtomicBool>,
        mux: Arc<Multiplexer>,
    ) {
        let rtt = self.ewma_rtt_us.clone();
        let last_pong_ms = self.last_pong_ms.clone();
        let rtt_lock = self.rtt_lock.clone();
        tokio::spawn(async move {
            run_client_keepalive_with_probe(
                ctrl,
                heartbeat_s,
                rtt.clone(),
                last_pong_ms,
                Some(probe_rx),
                Some(dead.clone()),
                Some(rtt_lock.clone()),
                keepalive_cancel,
            )
            .await;
            mark_carrier_dead_and_account(&dead, &rtt_accounted_dead, &rtt_lock, &rtt);
            mux.shutdown_all();
        });
    }

    fn current_secrets(&self) -> (String, String) {
        self.secrets.read().unwrap().clone()
    }

    fn update_secrets(&self, auth_secret: String, auth_secret_old: String) {
        let mut g = self.secrets.write().unwrap();
        if g.0 != auth_secret {
            self.secret_gen.fetch_add(1, Ordering::AcqRel);
        }
        *g = (auth_secret, auth_secret_old);
    }

    /// 反向模式：接收由下游反向拨入并完成 `PEER_AUTH` + `PEER_CERT` 的载体，注入对应槽位。
    /// - 对 `carrier_index % self.lanes.len()` 取模防越界 panic；
    /// - 若旧密钥的延迟在途连接抵达且槽位已存在同代新密钥健康载体，则拒绝覆盖避免密钥回退；
    /// - 若该槽位已有旧载体则平滑 `retire_gracefully` 排空（零中断）；
    /// - 启动 `run_client_keepalive_with_probe`（令牌派生自 `route_shutdown`，支持 60s 排空与即时 1-RTT 探测）。
    fn accept_reverse_carrier(
        &self,
        carrier_index: u16,
        mux: Arc<Multiplexer>,
        ctrl: BoxedIo,
        heartbeat_s: u32,
        used_current_secret: bool,
    ) -> bool {
        if self.slot_cancel.is_cancelled() || self.target.connect_mode != PeerLinkMode::Reverse {
            mux.shutdown_all();
            return false;
        }
        let lane_idx = (carrier_index as usize) % self.lanes.len();
        let lane = &self.lanes[lane_idx];
        let dead = Arc::new(AtomicBool::new(false));
        let rtt_accounted_dead = Arc::new(AtomicBool::new(false));
        let keepalive_cancel = self.route_shutdown.child_token();
        let (probe_tx, probe_rx) = mpsc::channel(8);
        let cur_gen = self.secret_gen.load(Ordering::Acquire);
        let carrier = Arc::new(ActiveCarrier {
            mux: mux.clone(),
            keepalive_cancel: keepalive_cancel.clone(),
            dead: dead.clone(),
            rtt_accounted_dead: rtt_accounted_dead.clone(),
            rtt_lock: self.rtt_lock.clone(),
            ewma_rtt_us: self.ewma_rtt_us.clone(),
            active_streams: Arc::new(AtomicUsize::new(0)),
            drain_notify: Arc::new(Notify::new()),
            probe_tx,
            used_current_secret,
            secret_gen: cur_gen,
        });
        let old_carrier = {
            let mut w = lane.active.write().unwrap();
            if self.slot_cancel.is_cancelled() {
                drop(w);
                carrier.abort_unregistered();
                return false;
            }
            if !used_current_secret
                && w.as_ref().is_some_and(|cur| {
                    !cur.is_dead() && cur.used_current_secret && cur.secret_gen == cur_gen
                })
            {
                drop(w);
                carrier.abort_unregistered();
                return false;
            }
            let old = w.replace(carrier);
            self.account_replace_and_register_live(old.as_deref());
            old
        };
        if let Some(old) = old_carrier {
            old.retire_gracefully(self.route_shutdown.clone());
        }
        self.record_success();

        self.spawn_carrier_keepalive(
            ctrl,
            heartbeat_s,
            probe_rx,
            keepalive_cancel,
            dead,
            rtt_accounted_dead,
            mux,
        );
        true
    }

    fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    fn is_circuit_open(&self, now: Instant) -> bool {
        let g = self.breaker.lock().unwrap();
        g.open_until.map(|u| u > now).unwrap_or(false)
    }

    fn record_success(&self) {
        let mut g = self.breaker.lock().unwrap();
        g.fails = 0;
        g.open_until = None;
    }

    fn record_failure(&self, max_fails: u32, fail_timeout_s: u64) {
        let mut g = self.breaker.lock().unwrap();
        g.fails = g.fails.saturating_add(1);
        if g.fails >= max_fails.max(1) {
            g.open_until = Some(Instant::now() + Duration::from_secs(fail_timeout_s.max(1)));
            g.fails = 0;
        }
    }

    fn rtt_us(&self) -> u64 {
        self.ewma_rtt_us.load(Ordering::Acquire)
    }

    /// 供正向 `best_rtt` 后台探测任务调用：仅确保 lane 0 具备 1 条活跃物理载体用于心跳采样，
    /// 不触发多载体 warmup，不读写 `slot_last_dial_fail` / 熔断器。
    async fn ensure_probe_carrier(&self) -> Result<bool> {
        if self.slot_cancel.is_cancelled() || self.target.connect_mode != PeerLinkMode::Forward {
            return Ok(false);
        }
        if self.has_live_carrier() {
            return Ok(false);
        }
        let _ = self.dial_lane(&self.lanes[0], false, true).await?;
        Ok(true)
    }

    /// 热路径选路（零跨 `.await` 锁）+ 懒加载/后台无阻塞多载体扩容。
    /// 返回 `(lane_idx, carrier, was_fresh_dial)`。
    async fn get_or_connect_carrier(
        self: &Arc<Self>,
        respect_breaker: bool,
    ) -> Result<(usize, Arc<ActiveCarrier>, bool)> {
        if self.slot_cancel.is_cancelled() {
            bail!("tunnel route shutdown");
        }
        let k = self.lanes.len();
        let mut healthy: Vec<(usize, Arc<ActiveCarrier>, usize)> = Vec::with_capacity(k);
        for (idx, lane) in self.lanes.iter().enumerate() {
            let snap = lane.active.read().unwrap().clone();
            if let Some(c) = snap {
                if !c.is_dead() {
                    let load = c.active_streams.load(Ordering::Relaxed);
                    healthy.push((idx, c, load));
                }
            }
        }
        if !healthy.is_empty() {
            let rr = self.rr_carrier.fetch_add(1, Ordering::Relaxed) % k;
            let (best_idx, best_carrier, _) = healthy
                .iter()
                .min_by_key(|(idx, _, load)| (*load, (*idx + k - rr) % k))
                .cloned()
                .unwrap();
            if self.target.connect_mode == PeerLinkMode::Forward && healthy.len() < k {
                self.maybe_spawn_warmup();
            }
            return Ok((best_idx, best_carrier, false));
        }

        // 反向模式绝不主动拨号：无健康反向载体时立即报错，由上层触发切向下一个健康备出口
        if self.target.connect_mode == PeerLinkMode::Reverse {
            bail!(
                "reverse peer {} ({}) not connected",
                self.target.node_id,
                self.target.peer_client_id
            );
        }

        // 冷启动或全通道失效：先检查槽位级 500ms 单航班冷却，避免死节点在 500ms 窗内跨 k 条通道重复重拨
        let now = Instant::now();
        if let Some(prev) = *self.slot_last_dial_fail.lock().unwrap() {
            if now.duration_since(prev) < Duration::from_millis(500) {
                bail!(
                    "peer {} dial recently failed (slot singleflight cooldown)",
                    self.target.node_id
                );
            }
        }
        let rr = self.rr_carrier.fetch_add(1, Ordering::Relaxed) % k;
        let chosen = (0..k)
            .map(|off| (rr + off) % k)
            .find(|&idx| !self.lanes[idx].is_in_cooldown(now))
            .unwrap_or(rr);
        let (carrier, fresh) = match self
            .dial_lane(&self.lanes[chosen], respect_breaker, false)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                *self.slot_last_dial_fail.lock().unwrap() = Some(Instant::now());
                return Err(e);
            }
        };
        if k > 1 {
            self.maybe_spawn_warmup();
        }
        Ok((chosen, carrier, fresh))
    }

    /// 为剩余空闲且未冷却的载体通道触发一次非阻塞后台预热拨号（失败不触发 `record_failure`）。
    fn maybe_spawn_warmup(self: &Arc<Self>) {
        if self.lanes.len() <= 1 || self.slot_cancel.is_cancelled() {
            return;
        }
        let now = Instant::now();
        for lane in self.lanes.iter() {
            let needs_dial = {
                let g = lane.active.read().unwrap();
                g.as_ref().map(|c| c.is_dead()).unwrap_or(true)
            };
            if !needs_dial || lane.is_in_cooldown(now) {
                continue;
            }
            if lane
                .warming
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            let slot = self.clone();
            let lane_c = lane.clone();
            tokio::spawn(async move {
                let _reset = WarmingReset(&lane_c.warming);
                if let Err(e) = slot.dial_lane(&lane_c, false, false).await {
                    debug!(
                        tunnel_id = slot.tunnel_id,
                        node_id = slot.target.node_id,
                        carrier_index = lane_c.carrier_index,
                        error = %e,
                        "background multi-carrier warmup skipped"
                    );
                }
            });
        }
    }

    async fn dial_lane(
        &self,
        lane: &Arc<CarrierLane>,
        respect_breaker: bool,
        is_probe: bool,
    ) -> Result<(Arc<ActiveCarrier>, bool)> {
        let _dial_guard = lane.dial_lock.lock().await;
        if self.slot_cancel.is_cancelled() {
            bail!("tunnel route shutdown");
        }
        let evicted = {
            let mut w = lane.active.write().unwrap();
            if let Some(c) = w.as_ref() {
                if !c.is_dead() {
                    return Ok((c.clone(), false));
                }
                let old = w.take();
                if let Some(o) = old.as_ref() {
                    o.account_dead();
                }
                old
            } else {
                None
            }
        };
        if let Some(old) = evicted {
            old.shutdown_immediately();
        }
        let now = Instant::now();
        if respect_breaker && self.is_circuit_open(now) {
            bail!("peer {} circuit open", self.target.node_id);
        }
        if !is_probe && lane.is_in_cooldown(now) {
            bail!(
                "peer {} lane {} dial recently failed (singleflight cooldown)",
                self.target.node_id,
                lane.carrier_index
            );
        }
        match self.dial_new_carrier(lane.carrier_index).await {
            Ok(pending) => {
                if !is_probe {
                    *lane.last_dial_fail.lock().unwrap() = None;
                    *self.slot_last_dial_fail.lock().unwrap() = None;
                }
                let replaced = {
                    let mut w = lane.active.write().unwrap();
                    if self.slot_cancel.is_cancelled() {
                        drop(w);
                        pending.carrier.abort_unregistered();
                        bail!("peer slot retired during dial");
                    }
                    let old = w.replace(pending.carrier.clone());
                    self.account_replace_and_register_live(old.as_deref());
                    old
                };
                if let Some(old) = replaced {
                    old.shutdown_immediately();
                }
                self.spawn_carrier_keepalive(
                    pending.ctrl,
                    pending.heartbeat_s,
                    pending.probe_rx,
                    pending.keepalive_cancel,
                    pending.dead,
                    pending.rtt_accounted_dead,
                    pending.mux,
                );
                Ok((pending.carrier, true))
            }
            Err(e) => {
                if !is_probe {
                    *lane.last_dial_fail.lock().unwrap() = Some(Instant::now());
                }
                Err(e)
            }
        }
    }

    fn invalidate_lane_carrier(&self, lane_idx: usize, failed: &Arc<ActiveCarrier>) {
        let removed = if let Some(lane) = self.lanes.get(lane_idx) {
            let mut w = lane.active.write().unwrap();
            if w.as_ref().is_some_and(|curr| Arc::ptr_eq(curr, failed)) {
                let old = w.take();
                if let Some(o) = old.as_ref() {
                    o.account_dead();
                }
                old
            } else {
                None
            }
        } else {
            None
        };
        // 释锁后再执行 mux.shutdown_all()，避免在写锁内做 I/O/唤醒操作
        if let Some(curr) = removed {
            curr.shutdown_immediately();
        }
    }

    /// 优雅退役：立即取消 `slot_cancel` 中止在途拨号（不等待 `dial_lock`，绝不阻塞 FIFO 配置 worker），
    /// 同时将全部存量活跃载体交由 `route_shutdown` 执行 60s `CARRIER_DRAIN_GRACE` 优雅排空。
    async fn retire(&self) {
        self.slot_cancel.cancel();
        for lane in self.lanes.iter() {
            let old = lane.active.write().unwrap().take();
            if let Some(c) = old {
                c.retire_gracefully(self.route_shutdown.clone());
            }
        }
    }

    async fn shutdown_now(&self) {
        self.slot_cancel.cancel();
        for lane in self.lanes.iter() {
            let old = lane.active.write().unwrap().take();
            if let Some(c) = old {
                c.shutdown_immediately();
            }
        }
    }

    async fn dial_new_carrier(&self, carrier_index: u16) -> Result<PendingCarrier> {
        tokio::select! {
            biased;
            _ = self.slot_cancel.cancelled() => bail!("tunnel route shutdown during dial"),
            res = self.dial_new_carrier_inner(carrier_index) => res,
        }
    }

    async fn dial_new_carrier_inner(&self, carrier_index: u16) -> Result<PendingCarrier> {
        let addr = resolve_peer_addr(&self.target.addr).await?;
        let proto = to_transport_protocol(self.target.transport);
        let encrypted = self.target.transport.is_encrypted();
        let cert_sink = if encrypted {
            Some(Arc::new(OnceLock::new()))
        } else {
            None
        };
        let cfg = ClientTransportConfig {
            protocol: proto,
            server_addr: addr,
            multiplex: true,
            tls: TlsClientOptions {
                secret_verified: encrypted,
                server_name: Some(extract_sni_host(&self.target.addr)),
                ..Default::default()
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: cert_sink.clone(),
            ..Default::default()
        };

        let mux = rh_transport::connect(&cfg).await?;
        let mut mux_guard = MuxShutdownGuard::new(mux.clone());
        let (cur_secret, _) = self.current_secrets();
        let (ctrl, hb) = client_handshake_with_mode(
            &mux,
            self.tunnel_id,
            &self.client_id,
            carrier_index,
            PeerLinkMode::Forward,
            self.target.node_id,
            self.target.transport,
            &cur_secret,
            cert_sink.as_ref(),
        )
        .await?;

        let dead = Arc::new(AtomicBool::new(false));
        let rtt_accounted_dead = Arc::new(AtomicBool::new(false));
        // 注意：保活令牌必须派生自 route_shutdown（而非 slot_cancel），
        // 这样 retire() 取消 slot_cancel 中止在途拨号时，存量活跃载体仍能完整走完 60s 优雅排空。
        let keepalive_cancel = self.route_shutdown.child_token();
        let (probe_tx, probe_rx) = mpsc::channel(8);
        let carrier = Arc::new(ActiveCarrier {
            mux: mux.clone(),
            keepalive_cancel: keepalive_cancel.clone(),
            dead: dead.clone(),
            rtt_accounted_dead: rtt_accounted_dead.clone(),
            rtt_lock: self.rtt_lock.clone(),
            ewma_rtt_us: self.ewma_rtt_us.clone(),
            active_streams: Arc::new(AtomicUsize::new(0)),
            drain_notify: Arc::new(Notify::new()),
            probe_tx,
            used_current_secret: true,
            secret_gen: self.secret_gen.load(Ordering::Acquire),
        });
        mux_guard.disarm();

        Ok(PendingCarrier {
            carrier,
            ctrl,
            heartbeat_s: hb,
            probe_rx,
            keepalive_cancel,
            dead,
            rtt_accounted_dead,
            mux,
        })
    }
}

pub(crate) async fn resolve_peer_addr(raw: &str) -> Result<SocketAddr> {
    if let Ok(a) = raw.parse::<SocketAddr>() {
        return Ok(a);
    }
    tokio::net::lookup_host(raw)
        .await?
        .next()
        .ok_or_else(|| anyhow!("failed to resolve peer addr {raw}"))
}

fn is_valid_sni_dns_name(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    let mut last_label = "";
    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 {
            return false;
        }
        if label.starts_with('-') || label.ends_with('-') {
            return false;
        }
        if !label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return false;
        }
        last_label = label;
    }
    !last_label.bytes().all(|b| b.is_ascii_digit())
}

pub(crate) fn extract_sni_host(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        let inner = rest
            .split_once("]:")
            .map(|(h, _)| h)
            .or_else(|| rest.strip_suffix(']'))
            .unwrap_or("");
        // 方括号形式仅用于 IPv6 字面量，TLS SNI 统一回退 "localhost"（非 IPv6 亦拒绝透传）
        let _ = inner.parse::<std::net::Ipv6Addr>();
        return "localhost".to_string();
    }
    let host = if trimmed.parse::<std::net::IpAddr>().is_ok() {
        trimmed
    } else {
        trimmed.rsplit_once(':').map(|(h, _)| h).unwrap_or(trimmed)
    };
    if host.parse::<std::net::IpAddr>().is_ok() || !is_valid_sni_dns_name(host) {
        "localhost".to_string()
    } else {
        host.to_string()
    }
}

struct RouteInner {
    spec: TunnelRouteSpec,
    slots: Vec<Arc<PeerSlot>>,
    tunnel_bucket: Option<Arc<TokenBucket>>,
}

/// 同步反向认证快速索引条目（供 `RelayIngressHub` 无 `.await` 亚微秒读取最新双密钥与 `peer_client_id`）。
struct ReverseAuthEntry {
    secrets: Arc<std::sync::RwLock<(String, String)>>,
    peer_client_id: String,
    slot: Arc<PeerSlot>,
}

/// 单条出向路由运行时句柄（由多条 `TunnelForwardSpec` 或 `Middle` 中继共享）。
pub struct RouteHandle {
    client_id: String,
    shutdown: CancellationToken,
    inner: Arc<RwLock<RouteInner>>,
    reverse_index: std::sync::RwLock<HashMap<u64, ReverseAuthEntry>>,
    rr_cursor: AtomicUsize,
    /// `RouteStrategy::BestRtt` 迟滞防抖：记录上一次按 `BestRtt` 选中的下游 `node_id`（0 表示无）。
    last_best_rtt_node: AtomicU64,
    /// 正向 `best_rtt` 后台预建链探测任务的取消令牌（叶级同步锁，探测任务永不获取它）。
    probe_cancel: std::sync::Mutex<Option<CancellationToken>>,
    /// 热更新新增槽位时唤醒现有探测任务立即探测，同时保留既有死节点的指数退避状态。
    probe_wake: Arc<Notify>,
}

impl Drop for RouteHandle {
    fn drop(&mut self) {
        if let Ok(mut g) = self.probe_cancel.lock() {
            if let Some(tok) = g.take() {
                tok.cancel();
            }
        }
    }
}

impl RouteHandle {
    fn should_run_best_rtt_probe(spec: &TunnelRouteSpec, slots: &[Arc<PeerSlot>]) -> bool {
        spec.enabled
            && spec.strategy == RouteStrategy::BestRtt
            && slots.len() >= 2
            && slots
                .iter()
                .any(|s| s.target.connect_mode == PeerLinkMode::Forward)
    }

    fn build_reverse_index(slots: &[Arc<PeerSlot>]) -> HashMap<u64, ReverseAuthEntry> {
        let mut map = HashMap::new();
        for s in slots {
            if s.target.connect_mode == PeerLinkMode::Reverse {
                map.insert(
                    s.target.node_id,
                    ReverseAuthEntry {
                        secrets: s.secrets.clone(),
                        peer_client_id: s.target.peer_client_id.clone(),
                        slot: s.clone(),
                    },
                );
            }
        }
        map
    }

    /// 必须在 `new()` 构造期或持有 `self.inner.write().await` 期间调用：
    /// - `should_run == false`：立即取消并清空后台探测任务；
    /// - `should_run == true` 且已有未取消任务：复用该任务并 `probe_wake.notify_one()`（保留死节点退避）；
    /// - `should_run == true` 且无活跃任务：若存在 tokio runtime 则启动后台并发探测循环。
    fn reconcile_best_rtt_probe_locked(&self, should_run: bool) {
        let mut g = self.probe_cancel.lock().unwrap();
        if !should_run {
            if let Some(tok) = g.take() {
                tok.cancel();
            }
            return;
        }
        if g.as_ref().is_some_and(|tok| !tok.is_cancelled()) {
            drop(g);
            self.probe_wake.notify_one();
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let probe_token = self.shutdown.child_token();
        *g = Some(probe_token.clone());
        drop(g);

        let weak_inner: Weak<RwLock<RouteInner>> = Arc::downgrade(&self.inner);
        let probe_wake = self.probe_wake.clone();
        tokio::spawn(async move {
            Self::run_best_rtt_probe_loop(weak_inner, probe_token, probe_wake).await;
        });
    }

    async fn run_best_rtt_probe_loop(
        weak_inner: Weak<RwLock<RouteInner>>,
        probe_token: CancellationToken,
        probe_wake: Arc<Notify>,
    ) {
        use futures::stream::{FuturesUnordered, StreamExt};

        // 按每槽位唯一实例 ID（slot_uid）索引退避，避免配置替换同 node_id 槽位时继承旧故障退避；
        // 使用 FuturesUnordered 驱动并发探测，使黑洞节点在途超时期间仍能即时响应 probe_wake 探测新增健康槽位。
        let mut backoffs: HashMap<u64, (u32, Instant)> = HashMap::new();
        let mut in_flight_uids: HashSet<u64> = HashSet::new();
        let mut in_flight = FuturesUnordered::new();

        loop {
            if probe_token.is_cancelled() {
                break;
            }
            let Some(inner) = weak_inner.upgrade() else {
                break;
            };
            let (keep_running, forward_slots, active_uids) = {
                let g = inner.read().await;
                let ok = Self::should_run_best_rtt_probe(&g.spec, &g.slots);
                let fwds: Vec<Arc<PeerSlot>> = g
                    .slots
                    .iter()
                    .filter(|s| s.target.connect_mode == PeerLinkMode::Forward)
                    .cloned()
                    .collect();
                let uids: HashSet<u64> = fwds.iter().map(|s| s.slot_uid).collect();
                (ok, fwds, uids)
            };
            if !keep_running {
                break;
            }
            backoffs.retain(|uid, _| active_uids.contains(uid));

            let now = Instant::now();
            for slot in forward_slots {
                let uid = slot.slot_uid;
                if in_flight_uids.contains(&uid) {
                    continue;
                }
                if slot.has_live_carrier() {
                    backoffs.remove(&uid);
                    continue;
                }
                if backoffs
                    .get(&uid)
                    .is_some_and(|(_, retry_at)| now < *retry_at)
                {
                    continue;
                }
                in_flight_uids.insert(uid);
                in_flight.push(async move {
                    let res = slot.ensure_probe_carrier().await;
                    (slot, res)
                });
            }

            tokio::select! {
                biased;
                _ = probe_token.cancelled() => break,
                Some((slot, res)) = in_flight.next(), if !in_flight.is_empty() => {
                    let uid = slot.slot_uid;
                    in_flight_uids.remove(&uid);
                    let done_at = Instant::now();
                    match res {
                        Ok(_) => {
                            backoffs.remove(&uid);
                        }
                        Err(_) if slot.slot_cancel.is_cancelled() => {
                            // 槽位主动退役/被热更替换产生的取消绝不计入拨号失败退避
                            backoffs.remove(&uid);
                        }
                        Err(e) => {
                            let fails = backoffs
                                .get(&uid)
                                .map(|(f, _)| f.saturating_add(1))
                                .unwrap_or(1);
                            let delay_s = (BEST_RTT_BACKOFF_BASE_S << (fails - 1).min(4))
                                .min(BEST_RTT_BACKOFF_MAX_S);
                            backoffs.insert(uid, (fails, done_at + Duration::from_secs(delay_s)));
                            debug!(
                                node_id = slot.target.node_id,
                                slot_uid = uid,
                                fails,
                                next_retry_s = delay_s,
                                error = %e,
                                "best_rtt background forward probe dial failed; backing off"
                            );
                        }
                    }
                }
                _ = probe_wake.notified() => {}
                _ = tokio::time::sleep(BEST_RTT_PROBE_INTERVAL) => {}
            }
        }
    }

    pub fn new(client_id: String, spec: TunnelRouteSpec, shutdown: CancellationToken) -> Self {
        let tunnel_bucket = parse_bucket(spec.bandwidth_limit.as_deref(), spec.tunnel_id);
        let slots: Vec<Arc<PeerSlot>> = spec
            .peers
            .iter()
            .cloned()
            .map(|p| {
                Arc::new(PeerSlot::new(
                    spec.tunnel_id,
                    client_id.clone(),
                    p,
                    shutdown.clone(),
                ))
            })
            .collect();
        let should_probe = Self::should_run_best_rtt_probe(&spec, &slots);
        let reverse_index = std::sync::RwLock::new(Self::build_reverse_index(&slots));
        let handle = Self {
            client_id,
            shutdown,
            inner: Arc::new(RwLock::new(RouteInner {
                spec,
                slots,
                tunnel_bucket,
            })),
            reverse_index,
            rr_cursor: AtomicUsize::new(0),
            last_best_rtt_node: AtomicU64::new(0),
            probe_cancel: std::sync::Mutex::new(None),
            probe_wake: Arc::new(Notify::new()),
        };
        handle.reconcile_best_rtt_probe_locked(should_probe);
        handle
    }

    pub async fn tunnel_id(&self) -> u64 {
        self.inner.read().await.spec.tunnel_id
    }

    pub async fn tunnel_bucket(&self) -> Option<Arc<TokenBucket>> {
        self.inner.read().await.tunnel_bucket.clone()
    }

    pub async fn use_compression(&self) -> bool {
        self.inner.read().await.spec.use_compression
    }

    /// 供 `RelayIngressHub` 反向握手同步查表（零 `.await` 亚微秒读取最新双密钥与预期 `client_id`）。
    pub fn lookup_reverse_peer_auth_sync(&self, peer_node_id: u64) -> Option<PeerAuthLookup> {
        let g = self.reverse_index.read().unwrap();
        let entry = g.get(&peer_node_id)?;
        let (auth_secret, auth_secret_old) = entry.secrets.read().unwrap().clone();
        Some(PeerAuthLookup {
            auth_secret,
            auth_secret_old,
            expected_client_id: Some(entry.peer_client_id.clone()),
        })
    }

    /// 供 `RelayIngressHub` 将已完成反向认证的载体同步注入对应 `PeerSlot`。
    pub fn accept_reverse_carrier_sync(
        &self,
        peer_node_id: u64,
        carrier_index: u16,
        mux: Arc<Multiplexer>,
        ctrl: BoxedIo,
        heartbeat_s: u32,
        used_current_secret: bool,
    ) -> bool {
        let slot = {
            let g = self.reverse_index.read().unwrap();
            g.get(&peer_node_id).map(|e| e.slot.clone())
        };
        let Some(slot) = slot else {
            mux.shutdown_all();
            return false;
        };
        slot.accept_reverse_carrier(carrier_index, mux, ctrl, heartbeat_s, used_current_secret)
    }

    /// 返回当前路由下全部 `Reverse` 候选的下游 `node_id` 列表。
    pub fn reverse_peer_node_ids_sync(&self) -> Vec<u64> {
        self.reverse_index.read().unwrap().keys().copied().collect()
    }

    /// 热更新路由：
    /// - `Forward` 槽位：按 `(node_id, Forward, addr, transport, auth_secret, pool_carriers)` 复用；
    /// - `Reverse` 槽位：按 `(node_id, Reverse, transport, pool_carriers, peer_client_id)` 原地复用（忽略 `addr`
    ///   并原地热更新双密钥槽 `(auth_secret, auth_secret_old)`，绝不在轮换密钥期间踢断存量反向载体）。
    pub async fn update(&self, new_spec: TunnelRouteSpec) {
        let new_bucket = parse_bucket(new_spec.bandwidth_limit.as_deref(), new_spec.tunnel_id);
        let retired: Vec<Arc<PeerSlot>> = {
            let mut g = self.inner.write().await;
            #[derive(Hash, PartialEq, Eq)]
            enum SlotReuseKey {
                Forward(u64, String, u8, String, u16),
                Reverse(u64, u8, u16, String),
            }
            let make_key = |p: &PeerTarget| match p.connect_mode {
                PeerLinkMode::Forward => SlotReuseKey::Forward(
                    p.node_id,
                    p.addr.clone(),
                    p.transport as u8,
                    p.auth_secret.clone(),
                    p.pool_carriers.clamp(1, 4),
                ),
                PeerLinkMode::Reverse => SlotReuseKey::Reverse(
                    p.node_id,
                    p.transport as u8,
                    p.pool_carriers.clamp(1, 4),
                    p.peer_client_id.clone(),
                ),
            };
            let mut old_map: HashMap<SlotReuseKey, Arc<PeerSlot>> = HashMap::new();
            for s in g.slots.drain(..) {
                old_map.insert(make_key(&s.target), s);
            }
            let mut next_slots = Vec::with_capacity(new_spec.peers.len());
            for p in &new_spec.peers {
                if let Some(reused) = old_map.remove(&make_key(p)) {
                    if p.connect_mode == PeerLinkMode::Reverse {
                        reused.update_secrets(p.auth_secret.clone(), p.auth_secret_old.clone());
                    }
                    next_slots.push(reused);
                } else {
                    next_slots.push(Arc::new(PeerSlot::new(
                        new_spec.tunnel_id,
                        self.client_id.clone(),
                        p.clone(),
                        self.shutdown.clone(),
                    )));
                }
            }
            g.spec = new_spec;
            *self.reverse_index.write().unwrap() = Self::build_reverse_index(&next_slots);
            g.slots = next_slots;
            g.tunnel_bucket = new_bucket;
            let prev_best = self.last_best_rtt_node.load(Ordering::Acquire);
            if g.spec.strategy != RouteStrategy::BestRtt
                || (prev_best != 0 && !g.slots.iter().any(|s| s.target.node_id == prev_best))
            {
                self.last_best_rtt_node.store(0, Ordering::Release);
            }
            let should_probe = Self::should_run_best_rtt_probe(&g.spec, &g.slots);
            self.reconcile_best_rtt_probe_locked(should_probe);
            old_map.into_values().collect()
        };
        for slot in retired {
            slot.retire().await;
        }
    }

    /// 优雅排空所有载体（路由移除时调用）。
    pub async fn retire_all(&self) {
        self.reverse_index.write().unwrap().clear();
        let slots: Vec<Arc<PeerSlot>> = {
            let mut g = self.inner.write().await;
            self.reconcile_best_rtt_probe_locked(false);
            self.last_best_rtt_node.store(0, Ordering::Release);
            std::mem::take(&mut g.slots)
        };
        for s in slots {
            s.retire().await;
        }
    }

    /// 立即强制关停所有载体（致命拒绝 / 进程关闭时调用）。
    pub async fn shutdown_all_now(&self) {
        self.reverse_index.write().unwrap().clear();
        let slots: Vec<Arc<PeerSlot>> = {
            let mut g = self.inner.write().await;
            self.reconcile_best_rtt_probe_locked(false);
            self.last_best_rtt_node.store(0, Ordering::Release);
            std::mem::take(&mut g.slots)
        };
        for s in slots {
            s.shutdown_now().await;
        }
    }

    /// 严格走链开流并写入 `PEER_OPEN_STREAM`：失败时在同一请求内按策略排除故障候选重试。
    pub async fn open_stream_with_retry(
        &self,
        open: &PeerOpenStream,
    ) -> Result<(BoxedIo, StreamLease)> {
        let (enabled, strategy, max_fails, fail_timeout_s, retries, slots) = {
            let g = self.inner.read().await;
            (
                g.spec.enabled,
                g.spec.strategy,
                g.spec.max_fails,
                g.spec.fail_timeout_s,
                g.spec.retries,
                g.slots.clone(),
            )
        };
        if !enabled {
            bail!("tunnel route {} is disabled", open.tunnel_id);
        }
        if slots.is_empty() {
            bail!("tunnel route {} has no downstream peers", open.tunnel_id);
        }
        let open_payload = serde_json::to_vec(open)?;
        let max_attempts = (retries as usize + 1).min(slots.len());
        let mut excluded: HashSet<u64> = HashSet::new();
        let mut last_err = anyhow!("no healthy peer available");

        for _ in 0..max_attempts {
            let Some(slot) =
                self.select_candidate(&slots, strategy, &excluded, &open.preferred_exit_node_ids)
            else {
                break;
            };
            excluded.insert(slot.target.node_id);

            match self.try_open_on_slot(&slot, &open_payload).await {
                Ok(res) => {
                    slot.record_success();
                    return Ok(res);
                }
                Err(e) => {
                    debug!(
                        tunnel_id = open.tunnel_id,
                        node_id = slot.target.node_id,
                        addr = %slot.target.addr,
                        error = %e,
                        "peer open stream failed; trying next candidate"
                    );
                    slot.record_failure(max_fails, fail_timeout_s);
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    async fn try_open_on_slot(
        &self,
        slot: &Arc<PeerSlot>,
        open_payload: &[u8],
    ) -> Result<(BoxedIo, StreamLease)> {
        // 最多允许淘汰 k 条陈旧缓存载体 + 1 次全新拨号自愈；若全新拨号本身失败则立即终止不重拨。
        let max_attempts = slot.lane_count() + 1;
        let mut dialed_fresh = false;
        for attempt in 0..max_attempts {
            let respect = attempt == 0 && !slot.is_circuit_open(Instant::now());
            let (lane_idx, carrier, fresh) = slot.get_or_connect_carrier(respect).await?;
            if fresh {
                dialed_fresh = true;
            }
            let lease = carrier.take_lease();
            match carrier.mux.open_stream().await {
                Ok(mut stream) => {
                    if let Err(e) =
                        frame::write_frame(&mut stream, FrameType::PEER_OPEN_STREAM, open_payload)
                            .await
                    {
                        slot.invalidate_lane_carrier(lane_idx, &carrier);
                        drop(lease);
                        if fresh || dialed_fresh || attempt + 1 == max_attempts {
                            return Err(e.into());
                        }
                        continue;
                    }
                    if let Err(e) = stream.flush().await {
                        slot.invalidate_lane_carrier(lane_idx, &carrier);
                        drop(lease);
                        if fresh || dialed_fresh || attempt + 1 == max_attempts {
                            return Err(e.into());
                        }
                        continue;
                    }
                    return Ok((stream, lease));
                }
                Err(e) => {
                    slot.invalidate_lane_carrier(lane_idx, &carrier);
                    drop(lease);
                    if fresh || dialed_fresh || attempt + 1 == max_attempts {
                        return Err(e.into());
                    }
                    continue;
                }
            }
        }
        bail!("peer carrier retry exhausted")
    }

    fn select_candidate(
        &self,
        slots: &[Arc<PeerSlot>],
        strategy: RouteStrategy,
        excluded: &HashSet<u64>,
        preferred_node_ids: &[u64],
    ) -> Option<Arc<PeerSlot>> {
        let now = Instant::now();
        let mut healthy: Vec<&Arc<PeerSlot>> = slots
            .iter()
            .filter(|s| !excluded.contains(&s.target.node_id) && !s.is_circuit_open(now))
            .collect();
        // 若剩余候选全部处于熔断，仍允许在未被本次排除的候选中选首个尝试自愈，避免永久假死
        if healthy.is_empty() {
            healthy = slots
                .iter()
                .filter(|s| !excluded.contains(&s.target.node_id))
                .collect();
        }
        if healthy.is_empty() {
            return None;
        }
        // 规则级优先出口：在当前健康候选集合中严格按列表顺序命中首个出口；
        // 未命中（当前为入口->中转跳，或全部优先出口已排除/熔断）时无缝回落隧道原策略，且绝不污染 last_best_rtt_node。
        if !preferred_node_ids.is_empty() {
            if let Some(chosen) = preferred_node_ids
                .iter()
                .find_map(|&nid| healthy.iter().find(|s| s.target.node_id == nid))
            {
                return Some((*chosen).clone());
            }
        }
        match strategy {
            RouteStrategy::Fifo => Some(healthy[0].clone()),
            RouteStrategy::Round => {
                let idx = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % healthy.len();
                Some(healthy[idx].clone())
            }
            RouteStrategy::Rand => {
                let idx = (rand::random::<u64>() as usize) % healthy.len();
                Some(healthy[idx].clone())
            }
            RouteStrategy::BestRtt => {
                // tier=0: 具备存活载体且已测得有效 RTT（按最小 RTT 排）
                // tier=1: 无存活载体或未采样（退化为 fifo 序）
                let best = healthy
                    .iter()
                    .enumerate()
                    .min_by_key(|(idx, s)| {
                        let live = s.has_live_carrier();
                        let r = s.rtt_us();
                        if live && r > 0 {
                            (0u8, r, *idx)
                        } else {
                            (1u8, u64::MAX, *idx)
                        }
                    })
                    .map(|(_, s)| (*s).clone())?;

                let prev_id = self.last_best_rtt_node.load(Ordering::Acquire);
                let selected = if prev_id != 0 && best.target.node_id != prev_id {
                    if let Some(prev_slot) = healthy.iter().find(|s| s.target.node_id == prev_id) {
                        let prev_rtt = prev_slot.rtt_us();
                        if prev_slot.has_live_carrier() && prev_rtt > 0 {
                            let best_rtt = best.rtt_us();
                            let threshold = BEST_RTT_HYSTERESIS_MIN_US.max(prev_rtt / 10);
                            if best.has_live_carrier()
                                && best_rtt > 0
                                && best_rtt.saturating_add(threshold) <= prev_rtt
                            {
                                best
                            } else {
                                (*prev_slot).clone()
                            }
                        } else {
                            best
                        }
                    } else {
                        best
                    }
                } else {
                    best
                };
                if selected.has_live_carrier() && selected.rtt_us() > 0 {
                    self.last_best_rtt_node
                        .store(selected.target.node_id, Ordering::Release);
                } else if prev_id != 0 {
                    self.last_best_rtt_node.store(0, Ordering::Release);
                }
                Some(selected)
            }
        }
    }

    /// 针对该路由下全部下游候选并发执行一次真实连通性与 RTT 探测（供 `TUNNEL_DIAGNOSE` 使用）。
    /// - `Forward` 候选：新建临时握手 + 1 次 `PEER_PING`/`PEER_PONG` 测真实单跳 1-RTT；
    /// - `Reverse` 候选：通过健康反向载体的 `probe_tx` 触发即时 `PEER_PING`/`PEER_PONG` 测真实 1-RTT，
    ///   `addr` 统一格式 `"reverse:<peer_client_id>"`；无健康载体回报 `ok: false`。
    pub async fn probe_peers(&self, timeout: Duration) -> Vec<ProbeHopResult> {
        let slots = self.inner.read().await.slots.clone();
        let futs = slots.into_iter().map(|slot| async move {
            if slot.target.connect_mode == PeerLinkMode::Reverse {
                let label = format!("reverse:{}", slot.target.peer_client_id);
                let live_carrier = slot.lanes.iter().find_map(|l| {
                    let g = l.active.read().unwrap();
                    g.as_ref().filter(|c| !c.is_dead()).cloned()
                });
                let Some(carrier) = live_carrier else {
                    return ProbeHopResult {
                        node_id: slot.target.node_id,
                        addr: label,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some("reverse peer not connected".into()),
                    };
                };
                let (tx, rx) = oneshot::channel();
                if carrier.probe_tx.try_send(tx).is_err() {
                    return ProbeHopResult {
                        node_id: slot.target.node_id,
                        addr: label,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some("reverse probe queue busy or closed".into()),
                    };
                }
                return match tokio::time::timeout(timeout, rx).await {
                    Ok(Ok(Ok(rtt_ms))) => ProbeHopResult {
                        node_id: slot.target.node_id,
                        addr: label,
                        ok: true,
                        rtt_ms: Some(rtt_ms),
                        handshake_ms: None,
                        error: None,
                    },
                    Ok(Ok(Err(e))) => ProbeHopResult {
                        node_id: slot.target.node_id,
                        addr: label,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some(e),
                    },
                    Ok(Err(_)) => ProbeHopResult {
                        node_id: slot.target.node_id,
                        addr: label,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some("reverse carrier closed during probe".into()),
                    },
                    Err(_) => ProbeHopResult {
                        node_id: slot.target.node_id,
                        addr: label,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some("reverse probe timeout".into()),
                    },
                };
            }

            let started = Instant::now();
            // 始终执行一次真实网络探测（新建临时握手测 RTT，不因缓存旧载体而误报健康）
            let probe_fut = async {
                let addr = resolve_peer_addr(&slot.target.addr).await?;
                let proto = to_transport_protocol(slot.target.transport);
                let encrypted = slot.target.transport.is_encrypted();
                let cert_sink = if encrypted {
                    Some(Arc::new(OnceLock::new()))
                } else {
                    None
                };
                let cfg = ClientTransportConfig {
                    protocol: proto,
                    server_addr: addr,
                    multiplex: true,
                    tls: TlsClientOptions {
                        secret_verified: encrypted,
                        server_name: Some(extract_sni_host(&slot.target.addr)),
                        ..Default::default()
                    },
                    alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
                    connect_timeout: timeout,
                    peer_cert_sink: cert_sink.clone(),
                    ..Default::default()
                };
                let mux = rh_transport::connect(&cfg).await?;
                let _guard = MuxShutdownGuard::new(mux.clone());
                let (cur_secret, _) = slot.current_secrets();
                let (mut ctrl, _) = client_handshake_with_mode(
                    &mux,
                    slot.tunnel_id,
                    &slot.client_id,
                    0,
                    PeerLinkMode::Forward,
                    slot.target.node_id,
                    slot.target.transport,
                    &cur_secret,
                    cert_sink.as_ref(),
                )
                .await?;
                let handshake_ms = started.elapsed().as_millis() as u64;
                // 在刚完成认证的 0 号控制流上执行 1 次 PEER_PING -> PEER_PONG，
                // 测得真实单跳 1-RTT（避免把 ~4 RTT 的冷启动全握手耗时误显示为单跳延迟）。
                let ping_started = Instant::now();
                let ping_payload = serde_json::to_vec(&rh_protocol::PeerPing { ts_ms: 0 })?;
                frame::write_frame(&mut ctrl, FrameType::PEER_PING, &ping_payload).await?;
                ctrl.flush().await?;
                let mut pbuf = bytes::BytesMut::with_capacity(128);
                let (ty, _) = frame::read_frame(&mut ctrl, &mut pbuf).await?;
                if ty != FrameType::PEER_PONG {
                    bail!("expected PEER_PONG during probe, got {ty:?}");
                }
                let ping_rtt_ms = ping_started.elapsed().as_millis() as u64;
                Ok::<(u64, u64), anyhow::Error>((ping_rtt_ms, handshake_ms))
            };
            match tokio::time::timeout(timeout, probe_fut).await {
                Ok(Ok((rtt_ms, handshake_ms))) => ProbeHopResult {
                    node_id: slot.target.node_id,
                    addr: slot.target.addr.clone(),
                    ok: true,
                    rtt_ms: Some(rtt_ms),
                    handshake_ms: Some(handshake_ms),
                    error: None,
                },
                Ok(Err(e)) => ProbeHopResult {
                    node_id: slot.target.node_id,
                    addr: slot.target.addr.clone(),
                    ok: false,
                    rtt_ms: None,
                    handshake_ms: None,
                    error: Some(e.to_string()),
                },
                Err(_) => ProbeHopResult {
                    node_id: slot.target.node_id,
                    addr: slot.target.addr.clone(),
                    ok: false,
                    rtt_ms: None,
                    handshake_ms: None,
                    error: Some("probe timeout".into()),
                },
            }
        });
        futures::future::join_all(futs).await
    }
}

fn parse_bucket(limit: Option<&str>, tunnel_id: u64) -> Option<Arc<TokenBucket>> {
    let raw = limit?.trim();
    if raw.is_empty() {
        return None;
    }
    match BandwidthQuantity::parse(raw) {
        Some(q) if q.bytes_per_sec() > 0 => {
            Some(Arc::new(TokenBucket::new(q.bytes_per_sec() as f64)))
        }
        _ => {
            warn!(
                tunnel_id,
                limit = raw,
                "invalid tunnel bandwidth_limit; ignoring"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_protocol::{StreamProto, TunnelTransport, DEFAULT_HOP_TTL};

    #[tokio::test]
    async fn failover_skips_dead_primary_to_backup() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let sec = "e".repeat(64);
        let (cert_pem, key_pem) = rh_transport::tls::generate_self_signed().unwrap();
        let leaf_der = rh_transport::tls::leaf_der_pem(&cert_pem).unwrap();
        let srv_cfg = rh_transport::ServerTransportConfig {
            protocol: rh_transport::Protocol::Tls,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: rh_transport::TlsServerOptions {
                cert_pem: Some(cert_pem),
                key_pem: Some(key_pem),
                persist_prefix: None,
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut backup_listener =
            rh_transport::listen(&srv_cfg, Arc::new(std::sync::atomic::AtomicUsize::new(64)))
                .await
                .unwrap();
        let backup_addr = backup_listener.local_addr;

        // 找一个确定未监听的端口作为不可达主节点
        let dead_sock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_sock.local_addr().unwrap();
        drop(dead_sock);

        let s_sec = sec.clone();
        tokio::spawn(async move {
            let inc = backup_listener.accept().await.unwrap();
            let mut ctrl = inc.mux.accept().await.unwrap();
            crate::tunnel::auth::server_handshake(
                &mut ctrl,
                5,
                TunnelTransport::Tls,
                &s_sec,
                "",
                Some(&leaf_der),
            )
            .await
            .unwrap();
            tokio::spawn(crate::tunnel::auth::run_server_keepalive(
                ctrl,
                CancellationToken::new(),
            ));
            let mut st = inc.mux.accept().await.unwrap();
            let mut buf = bytes::BytesMut::with_capacity(256);
            let (ty, payload) = frame::read_frame(&mut st, &mut buf).await.unwrap();
            assert_eq!(ty, FrameType::PEER_OPEN_STREAM);
            let open: PeerOpenStream = serde_json::from_slice(&payload).unwrap();
            assert_eq!(open.target_addr, "1.1.1.1:443");
            st.write_all(b"pong").await.unwrap();
            let _ = st.shutdown().await;
        });

        let route = RouteHandle::new(
            "entry-failover".into(),
            TunnelRouteSpec {
                id: 5,
                tunnel_id: 5,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 1,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![
                    PeerTarget {
                        node_id: 101,
                        addr: dead_addr.to_string(),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                    PeerTarget {
                        node_id: 102,
                        addr: backup_addr.to_string(),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec,
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                ],
                reverse_listen: None,
            },
            CancellationToken::new(),
        );

        let open = PeerOpenStream {
            tunnel_id: 5,
            forward_id: 1,
            proto: StreamProto::Tcp,
            target_addr: "1.1.1.1:443".into(),
            src_addr: "127.0.0.1:9999".into(),
            flags: 0,
            proxy_proto_out: rh_protocol::message::ProxyProto::None,
            hop_ttl: DEFAULT_HOP_TTL,
            preferred_exit_node_ids: Vec::new(),
        };
        let (mut st, _lease) = route
            .open_stream_with_retry(&open)
            .await
            .expect("should failover to backup node in same request");
        let mut resp = [0u8; 4];
        tokio::io::AsyncReadExt::read_exact(&mut st, &mut resp)
            .await
            .unwrap();
        assert_eq!(&resp, b"pong");
        route.shutdown_all_now().await;
    }

    #[test]
    fn extract_sni_host_sanitizes_ips_and_invalid_names() {
        assert_eq!(
            extract_sni_host("relay.example.com:28888"),
            "relay.example.com"
        );
        assert_eq!(extract_sni_host("203.0.113.10:28888"), "localhost");
        assert_eq!(extract_sni_host("[2001:db8::1]:28888"), "localhost");
        assert_eq!(extract_sni_host("2001:db8::1"), "localhost");
        assert_eq!(extract_sni_host("bad_host:443"), "localhost");
        assert_eq!(extract_sni_host("[bad]:443"), "localhost");
        assert_eq!(extract_sni_host("999.999.999.999:443"), "localhost");
        assert_eq!(extract_sni_host(""), "localhost");
    }

    /// 辅助：启动一个可记录 carrier 数量与每 carrier 业务流计数的简易直连 TCP peer 服务端。
    async fn spawn_mock_peer_server(
        tunnel_id: u64,
        sec: String,
    ) -> (
        SocketAddr,
        Arc<AtomicUsize>,
        Arc<std::sync::Mutex<Vec<Arc<rh_transport::Multiplexer>>>>,
        Arc<std::sync::Mutex<HashMap<u16, usize>>>,
        CancellationToken,
    ) {
        let srv_cfg = rh_transport::ServerTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: rh_transport::TlsServerOptions::default(),
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut ln = rh_transport::listen(&srv_cfg, Arc::new(AtomicUsize::new(128)))
            .await
            .unwrap();
        let addr = ln.local_addr;
        let accepted_carriers = Arc::new(AtomicUsize::new(0));
        let muxes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let per_carrier_streams = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let cancel = CancellationToken::new();

        let ac = accepted_carriers.clone();
        let mx = muxes.clone();
        let pcs = per_carrier_streams.clone();
        let cc = cancel.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cc.cancelled() => break,
                    res = ln.accept() => {
                        let Ok(inc) = res else { break };
                        let sec_c = sec.clone();
                        let ac_c = ac.clone();
                        let mx_c = mx.clone();
                        let pcs_c = pcs.clone();
                        let cc_c = cc.child_token();
                        tokio::spawn(async move {
                            let Ok(mut ctrl) = inc.mux.accept().await else { return };
                            let Ok(hello) = crate::tunnel::auth::server_handshake(
                                &mut ctrl,
                                tunnel_id,
                                TunnelTransport::Tcp,
                                &sec_c,
                                "",
                                None,
                            ).await else { return };
                            let cidx = hello.carrier_index;
                            ac_c.fetch_add(1, Ordering::AcqRel);
                            mx_c.lock().unwrap().push(inc.mux.clone());
                            tokio::spawn(crate::tunnel::auth::run_server_keepalive(ctrl, cc_c.clone()));
                            loop {
                                tokio::select! {
                                    _ = cc_c.cancelled() => break,
                                    s = inc.mux.accept() => {
                                        let Ok(mut st) = s else { break };
                                        *pcs_c.lock().unwrap().entry(cidx).or_insert(0) += 1;
                                        tokio::spawn(async move {
                                            let mut buf = bytes::BytesMut::with_capacity(256);
                                            if frame::read_frame(&mut st, &mut buf).await.is_ok() {
                                                let _ = st.write_all(&(cidx as u8).to_be_bytes()).await;
                                                let _ = st.flush().await;
                                                let _ = st.shutdown().await;
                                            }
                                        });
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });
        (addr, accepted_carriers, muxes, per_carrier_streams, cancel)
    }

    #[tokio::test]
    async fn multi_carrier_distributes_evicts_all_stale_and_survives_single_failure() {
        let sec = "d".repeat(64);
        let (addr, accepted, muxes, per_carrier, srv_cancel) =
            spawn_mock_peer_server(88, sec.clone()).await;

        let route = RouteHandle::new(
            "entry-multi".into(),
            TunnelRouteSpec {
                id: 88,
                tunnel_id: 88,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 1,
                    addr: addr.to_string(),
                    transport: TunnelTransport::Tcp,
                    auth_secret: sec,
                    pool_carriers: 2,
                    connect_mode: PeerLinkMode::Forward,
                    auth_secret_old: String::new(),
                    peer_client_id: String::new(),
                }],
                reverse_listen: None,
            },
            CancellationToken::new(),
        );

        let open = PeerOpenStream {
            tunnel_id: 88,
            forward_id: 1,
            proto: StreamProto::Tcp,
            target_addr: "127.0.0.1:80".into(),
            src_addr: "127.0.0.1:1234".into(),
            flags: 0,
            proxy_proto_out: rh_protocol::message::ProxyProto::None,
            hop_ttl: DEFAULT_HOP_TTL,
            preferred_exit_node_ids: Vec::new(),
        };

        // 1. 首流触发冷启动 + 后台扩容，等双载体均就绪
        let (mut s0, l0) = route.open_stream_with_retry(&open).await.unwrap();
        let mut b = [0u8; 1];
        tokio::io::AsyncReadExt::read_exact(&mut s0, &mut b)
            .await
            .unwrap();
        drop(s0);
        drop(l0);

        for _ in 0..40 {
            if accepted.load(Ordering::Acquire) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            accepted.load(Ordering::Acquire) >= 2,
            "pool_carriers=2 应后台建立 2 条物理载体"
        );

        // 2. 连续开 6 条流，验证负载分布到两条不同 carrier_index
        let mut seen = HashSet::new();
        for _ in 0..6 {
            let (mut s, l) = route.open_stream_with_retry(&open).await.unwrap();
            let mut tag = [0u8; 1];
            tokio::io::AsyncReadExt::read_exact(&mut s, &mut tag)
                .await
                .unwrap();
            seen.insert(tag[0]);
            drop(s);
            drop(l);
        }
        assert_eq!(
            seen.len(),
            2,
            "业务流应分散到 0 和 1 两条物理载体: {per_carrier:?}"
        );

        // 3. 单载体失效：令 0 号载体底层 mux 失效但尚未置 dead，验证开流自动淘汰并无缝切至另一条健康载体，绝不触发槽位熔断
        {
            let slot = route.inner.read().await.slots[0].clone();
            let c0 = slot.lanes[0].active.read().unwrap().clone();
            if let Some(c0) = c0 {
                c0.mux.shutdown_all();
            }
        }
        let (mut s_ok, l_ok) = route.open_stream_with_retry(&open).await.unwrap();
        let mut tag = [0u8; 1];
        tokio::io::AsyncReadExt::read_exact(&mut s_ok, &mut tag)
            .await
            .unwrap();
        drop(s_ok);
        drop(l_ok);
        assert!(
            !route.inner.read().await.slots[0].is_circuit_open(Instant::now()),
            "单载体失效但仍有健康载体时不得触发整槽熔断"
        );

        // 等待后台补回 2 条健康载体
        for _ in 0..40 {
            let slot = route.inner.read().await.slots[0].clone();
            let healthy_cnt = slot
                .lanes
                .iter()
                .filter(|l| {
                    l.active
                        .read()
                        .unwrap()
                        .as_ref()
                        .map(|c| !c.is_dead())
                        .unwrap_or(false)
                })
                .count();
            if healthy_cnt == 2 && accepted.load(Ordering::Acquire) >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // 4. 全陈旧载体双淘汰 + 首次新拨自愈：同时令两条缓存载体的 mux 失效（dead 尚未翻转），
        //    验证 try_open_on_slot 按 k+1 预算完成双淘汰后立即新拨自愈，不误熔断。
        let before_total = accepted.load(Ordering::Acquire);
        {
            let slot = route.inner.read().await.slots[0].clone();
            for lane in slot.lanes.iter() {
                if let Some(c) = lane.active.read().unwrap().clone() {
                    c.mux.shutdown_all();
                }
            }
        }
        let (mut s_heal, l_heal) = route
            .open_stream_with_retry(&open)
            .await
            .expect("全陈旧双载体应完成双淘汰+全新重拨自愈，不误熔断");
        tokio::io::AsyncReadExt::read_exact(&mut s_heal, &mut tag)
            .await
            .unwrap();
        drop(s_heal);
        drop(l_heal);
        assert!(
            accepted.load(Ordering::Acquire) > before_total,
            "淘汰全陈旧载体后必须触发全新物理拨号"
        );
        assert!(
            !route.inner.read().await.slots[0].is_circuit_open(Instant::now()),
            "双淘汰+新拨自愈成功后槽位熔断器应保持关闭"
        );
        let _ = &muxes;

        route.shutdown_all_now().await;
        srv_cancel.cancel();
    }

    #[tokio::test]
    async fn retire_cancels_inflight_dial_without_blocking_or_leaking() {
        // 起一个只 accept 不回包（卡在 PEER_AUTH 握手）的哑 TCP 监听，模拟慢/黑洞对端
        let blackhole = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bh_addr = blackhole.local_addr().unwrap();
        let accepted_notify = Arc::new(Notify::new());
        let accepted_notify_c = accepted_notify.clone();
        let _hold = tokio::spawn(async move {
            let mut conns = Vec::new();
            while let Ok((s, _)) = blackhole.accept().await {
                accepted_notify_c.notify_waiters();
                conns.push(s);
            }
        });

        let shutdown = CancellationToken::new();
        let slot = Arc::new(PeerSlot::new(
            99,
            "entry-retire".into(),
            PeerTarget {
                node_id: 9,
                addr: bh_addr.to_string(),
                transport: TunnelTransport::Tcp,
                auth_secret: "f".repeat(64),
                pool_carriers: 2,
                connect_mode: PeerLinkMode::Forward,
                auth_secret_old: String::new(),
                peer_client_id: String::new(),
            },
            shutdown.clone(),
        ));

        let slot_dial = slot.clone();
        let dial_task = tokio::spawn(async move { slot_dial.get_or_connect_carrier(false).await });

        // 等待拨号已连上黑洞并停在握手阶段
        tokio::time::timeout(Duration::from_secs(2), accepted_notify.notified())
            .await
            .unwrap();

        // retire() 必须立即返回（不等待 5s 超时或 dial_lock）并中止在途拨号
        let t0 = Instant::now();
        slot.retire().await;
        assert!(
            t0.elapsed() < Duration::from_millis(300),
            "retire() 不得阻塞等待在途拨号"
        );
        let dial_res = tokio::time::timeout(Duration::from_secs(2), dial_task)
            .await
            .unwrap()
            .unwrap();
        assert!(dial_res.is_err(), "退役后在途拨号必须返回取消错误");
        for lane in slot.lanes.iter() {
            assert!(
                lane.active.read().unwrap().is_none(),
                "退役槽位不得残留已入槽载体"
            );
        }
        shutdown.cancel();
    }

    async fn loopback_mux_pair() -> (Arc<Multiplexer>, BoxedIo, Arc<Multiplexer>, BoxedIo) {
        let srv_cfg = rh_transport::ServerTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: rh_transport::TlsServerOptions::default(),
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut ln = rh_transport::listen(&srv_cfg, Arc::new(AtomicUsize::new(16)))
            .await
            .unwrap();
        let addr = ln.local_addr;
        let cli_cfg = ClientTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            server_addr: addr,
            multiplex: true,
            tls: TlsClientOptions::default(),
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
            connect_timeout: Duration::from_secs(2),
            ..Default::default()
        };
        let (srv_inc, cli_mux) =
            tokio::try_join!(ln.accept(), rh_transport::connect(&cli_cfg)).unwrap();
        let (srv_ctrl, cli_ctrl) =
            tokio::try_join!(srv_inc.mux.accept(), cli_mux.open_stream()).unwrap();
        (srv_inc.mux, srv_ctrl, cli_mux, cli_ctrl)
    }

    #[tokio::test]
    async fn reverse_carrier_index_mod_bounds_and_rejects_stale_secret_overwrite() {
        let shutdown = CancellationToken::new();
        let sec_old = "1".repeat(64);
        let sec_new = "2".repeat(64);
        let route = RouteHandle::new(
            "entry-rev".into(),
            TunnelRouteSpec {
                id: 77,
                tunnel_id: 77,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 501,
                    addr: String::new(),
                    transport: TunnelTransport::Tcp,
                    auth_secret: sec_new.clone(),
                    pool_carriers: 2,
                    connect_mode: PeerLinkMode::Reverse,
                    auth_secret_old: sec_old.clone(),
                    peer_client_id: "exit-rev".into(),
                }],
                reverse_listen: None,
            },
            shutdown.clone(),
        );

        // 1. carrier_index = u16::MAX 应对 lanes.len()=2 取模落到 lane 1，不越界 panic
        let (mux_new, ctrl_new, peer_new, _peer_ctrl_new) = loopback_mux_pair().await;
        assert!(route.accept_reverse_carrier_sync(501, u16::MAX, mux_new, ctrl_new, 30, true));

        // 2. 同一槽位若到达使用旧密钥的在途连接，不得覆盖已就绪的当前密钥健康载体
        let (mux_stale, ctrl_stale, peer_stale, _peer_ctrl_stale) = loopback_mux_pair().await;
        assert!(!route.accept_reverse_carrier_sync(
            501,
            u16::MAX,
            mux_stale,
            ctrl_stale,
            30,
            false
        ));

        // 3. 确认 lane 1 仍持有当前密钥载体
        {
            let slot = route.inner.read().await.slots[0].clone();
            let active = slot.lanes[1].active.read().unwrap().clone().unwrap();
            assert!(active.used_current_secret);
            assert!(!active.is_dead());
        }

        // 4. 轮换密钥后（secret_gen 递增），新旧连接均按新代次裁决；新密钥连接可平滑替换
        route
            .update(TunnelRouteSpec {
                id: 77,
                tunnel_id: 77,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 501,
                    addr: String::new(),
                    transport: TunnelTransport::Tcp,
                    auth_secret: "3".repeat(64),
                    pool_carriers: 2,
                    connect_mode: PeerLinkMode::Reverse,
                    auth_secret_old: sec_new,
                    peer_client_id: "exit-rev".into(),
                }],
                reverse_listen: None,
            })
            .await;
        let (mux_rot, ctrl_rot, peer_rot, _peer_ctrl_rot) = loopback_mux_pair().await;
        assert!(route.accept_reverse_carrier_sync(501, 1, mux_rot, ctrl_rot, 30, true));

        route.shutdown_all_now().await;
        peer_new.shutdown_all();
        peer_stale.shutdown_all();
        peer_rot.shutdown_all();
        shutdown.cancel();
    }

    /// 辅助：启动一个可配置 PEER_PING 响应延迟并在业务流回写指定字节标签的 mock TCP peer。
    async fn spawn_tagged_delayed_peer(
        tunnel_id: u64,
        sec: String,
        tag: u8,
        ping_delay: Duration,
    ) -> (
        SocketAddr,
        Arc<AtomicUsize>,
        Arc<std::sync::Mutex<Vec<Arc<rh_transport::Multiplexer>>>>,
        CancellationToken,
    ) {
        let srv_cfg = rh_transport::ServerTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: rh_transport::TlsServerOptions::default(),
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut ln = rh_transport::listen(&srv_cfg, Arc::new(AtomicUsize::new(128)))
            .await
            .unwrap();
        let addr = ln.local_addr;
        let accepted = Arc::new(AtomicUsize::new(0));
        let muxes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cancel = CancellationToken::new();

        let ac = accepted.clone();
        let mx = muxes.clone();
        let cc = cancel.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cc.cancelled() => break,
                    res = ln.accept() => {
                        let Ok(inc) = res else { break };
                        let sec_c = sec.clone();
                        let ac_c = ac.clone();
                        let mx_c = mx.clone();
                        let cc_c = cc.child_token();
                        tokio::spawn(async move {
                            let Ok(mut ctrl) = inc.mux.accept().await else { return };
                            if crate::tunnel::auth::server_handshake(
                                &mut ctrl,
                                tunnel_id,
                                TunnelTransport::Tcp,
                                &sec_c,
                                "",
                                None,
                            )
                            .await
                            .is_err()
                            {
                                return;
                            }
                            ac_c.fetch_add(1, Ordering::AcqRel);
                            mx_c.lock().unwrap().push(inc.mux.clone());
                            // 带可控延迟的 PEER_PING 应答循环
                            let ka_cancel = cc_c.clone();
                            tokio::spawn(async move {
                                let mut buf = bytes::BytesMut::with_capacity(256);
                                loop {
                                    tokio::select! {
                                        _ = ka_cancel.cancelled() => break,
                                        res = frame::read_frame(&mut ctrl, &mut buf) => {
                                            let Ok((FrameType::PEER_PING, payload)) = res else { break };
                                            if !ping_delay.is_zero() {
                                                tokio::time::sleep(ping_delay).await;
                                            }
                                            if frame::write_frame(&mut ctrl, FrameType::PEER_PONG, &payload).await.is_err()
                                                || ctrl.flush().await.is_err()
                                            {
                                                break;
                                            }
                                        }
                                    }
                                }
                            });
                            loop {
                                tokio::select! {
                                    _ = cc_c.cancelled() => break,
                                    s = inc.mux.accept() => {
                                        let Ok(mut st) = s else { break };
                                        tokio::spawn(async move {
                                            let mut buf = bytes::BytesMut::with_capacity(256);
                                            if frame::read_frame(&mut st, &mut buf).await.is_ok() {
                                                let _ = st.write_all(&[tag]).await;
                                                let _ = st.flush().await;
                                                let _ = st.shutdown().await;
                                            }
                                        });
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });
        (addr, accepted, muxes, cancel)
    }

    #[tokio::test]
    async fn preferred_exit_routing_failover_and_best_rtt_isolation() {
        let sec = "a".repeat(64);
        let (addr1, _, mux1, c1) =
            spawn_tagged_delayed_peer(301, sec.clone(), 1, Duration::ZERO).await;
        let (addr2, _, mux2, c2) =
            spawn_tagged_delayed_peer(301, sec.clone(), 2, Duration::ZERO).await;
        let (addr3, _, mux3, c3) =
            spawn_tagged_delayed_peer(301, sec.clone(), 3, Duration::ZERO).await;

        let route = RouteHandle::new(
            "entry-pref".into(),
            TunnelRouteSpec {
                id: 301,
                tunnel_id: 301,
                enabled: true,
                strategy: RouteStrategy::BestRtt,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 2,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![
                    PeerTarget {
                        node_id: 101,
                        addr: addr1.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                    PeerTarget {
                        node_id: 102,
                        addr: addr2.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                    PeerTarget {
                        node_id: 103,
                        addr: addr3.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec,
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                ],
                reverse_listen: None,
            },
            CancellationToken::new(),
        );

        // 等待后台探测连上三个节点并预设 101 为最低 RTT 且记录为 last_best_rtt_node
        for _ in 0..80 {
            let slots = route.inner.read().await.slots.clone();
            if slots.iter().all(|s| s.has_live_carrier() && s.rtt_us() > 0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        route.last_best_rtt_node.store(101, Ordering::Release);

        // 1. 指定优先出口 [103, 102]：必须命中 103，且不得覆盖 last_best_rtt_node
        let open_pref = PeerOpenStream {
            tunnel_id: 301,
            forward_id: 1,
            proto: StreamProto::Tcp,
            target_addr: "1.1.1.1:443".into(),
            src_addr: "127.0.0.1:1111".into(),
            flags: 0,
            proxy_proto_out: rh_protocol::message::ProxyProto::None,
            hop_ttl: DEFAULT_HOP_TTL,
            preferred_exit_node_ids: vec![103, 102],
        };
        let (mut s, l) = route.open_stream_with_retry(&open_pref).await.unwrap();
        let mut tag = [0u8; 1];
        tokio::io::AsyncReadExt::read_exact(&mut s, &mut tag)
            .await
            .unwrap();
        assert_eq!(tag[0], 3);
        assert_eq!(
            route.last_best_rtt_node.load(Ordering::Acquire),
            101,
            "规则级优先出口不得污染 last_best_rtt_node"
        );
        drop(s);
        drop(l);

        // 2. 停掉 103（关闭监听与载体）：自动故障转移到第二优先出口 102
        c3.cancel();
        for m in mux3.lock().unwrap().drain(..) {
            m.shutdown_all();
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        let (mut s2, l2) = route.open_stream_with_retry(&open_pref).await.unwrap();
        tokio::io::AsyncReadExt::read_exact(&mut s2, &mut tag)
            .await
            .unwrap();
        assert_eq!(tag[0], 2, "首选 103 故障后应切往次选 102");
        drop(s2);
        drop(l2);

        // 3. 再停掉 102：全部优先出口不可用时自动兜底回落至剩余健康出口 101
        c2.cancel();
        for m in mux2.lock().unwrap().drain(..) {
            m.shutdown_all();
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        let (mut s3, l3) = route.open_stream_with_retry(&open_pref).await.unwrap();
        tokio::io::AsyncReadExt::read_exact(&mut s3, &mut tag)
            .await
            .unwrap();
        assert_eq!(tag[0], 1, "全部优先出口故障后应自动回落健康出口 101");
        drop(s3);
        drop(l3);

        let _ = (&mux1, &c1);
        route.shutdown_all_now().await;
        c1.cancel();
    }

    #[tokio::test]
    async fn best_rtt_forward_background_probe_picks_faster_peer_even_with_blackhole_and_single_lane(
    ) {
        let sec = "b".repeat(64);
        // 节点 0：哑黑洞监听（只 accept 不回包，若串行探测会卡死 5~10s）
        let bh = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bh_addr = bh.local_addr().unwrap();
        let bh_cancel = CancellationToken::new();
        let bh_c = bh_cancel.clone();
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                tokio::select! {
                    _ = bh_c.cancelled() => break,
                    res = bh.accept() => {
                        if let Ok((s, _)) = res { held.push(s); } else { break; }
                    }
                }
            }
        });

        // 节点 1（排在前面）：慢节点（60ms PING 延迟，pool_carriers=2）
        let (slow_addr, slow_acc, _, slow_c) =
            spawn_tagged_delayed_peer(302, sec.clone(), 1, Duration::from_millis(60)).await;
        // 节点 2（排在后面）：快节点（0ms PING 延迟，pool_carriers=2）
        let (fast_addr, fast_acc, _, fast_c) =
            spawn_tagged_delayed_peer(302, sec.clone(), 2, Duration::ZERO).await;

        let spec = TunnelRouteSpec {
            id: 302,
            tunnel_id: 302,
            enabled: true,
            strategy: RouteStrategy::BestRtt,
            fail_timeout_s: 60,
            max_fails: 1,
            retries: 2,
            use_compression: false,
            bandwidth_limit: None,
            peers: vec![
                PeerTarget {
                    node_id: 200,
                    addr: bh_addr.to_string(),
                    transport: TunnelTransport::Tcp,
                    auth_secret: sec.clone(),
                    pool_carriers: 2,
                    connect_mode: PeerLinkMode::Forward,
                    auth_secret_old: String::new(),
                    peer_client_id: String::new(),
                },
                PeerTarget {
                    node_id: 201,
                    addr: slow_addr.to_string(),
                    transport: TunnelTransport::Tcp,
                    auth_secret: sec.clone(),
                    pool_carriers: 2,
                    connect_mode: PeerLinkMode::Forward,
                    auth_secret_old: String::new(),
                    peer_client_id: String::new(),
                },
                PeerTarget {
                    node_id: 202,
                    addr: fast_addr.to_string(),
                    transport: TunnelTransport::Tcp,
                    auth_secret: sec,
                    pool_carriers: 2,
                    connect_mode: PeerLinkMode::Forward,
                    auth_secret_old: String::new(),
                    peer_client_id: String::new(),
                },
            ],
            reverse_listen: None,
        };
        let route = RouteHandle::new(
            "entry-best-rtt".into(),
            spec.clone(),
            CancellationToken::new(),
        );

        // 并发探测下，黑洞节点绝不得阻塞健康慢/快节点快速完成 lane 0 建链与首拍 RTT 采样
        let t0 = Instant::now();
        let mut both_sampled = false;
        while t0.elapsed() < Duration::from_secs(3) {
            let slots = route.inner.read().await.slots.clone();
            if slots[1].has_live_carrier()
                && slots[1].rtt_us() > 0
                && slots[2].has_live_carrier()
                && slots[2].rtt_us() > 0
            {
                both_sampled = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            both_sampled,
            "正向 best_rtt 后台并发探测必须在黑洞存在时仍于 3s 内完成全部健康候选采样"
        );
        // 探测仅拨 lane 0，不得触发备节点多载体 warmup（每个节点仅建 1 条载体）
        assert_eq!(slow_acc.load(Ordering::Acquire), 1);
        assert_eq!(fast_acc.load(Ordering::Acquire), 1);

        // 首次业务开流必须直接命中排在后面的快节点 202，而非死锁在前面的 200/201
        let open = PeerOpenStream {
            tunnel_id: 302,
            forward_id: 1,
            proto: StreamProto::Tcp,
            target_addr: "1.1.1.1:443".into(),
            src_addr: "127.0.0.1:2222".into(),
            flags: 0,
            proxy_proto_out: rh_protocol::message::ProxyProto::None,
            hop_ttl: DEFAULT_HOP_TTL,
            preferred_exit_node_ids: Vec::new(),
        };
        let (mut s, l) = route.open_stream_with_retry(&open).await.unwrap();
        let mut tag = [0u8; 1];
        tokio::io::AsyncReadExt::read_exact(&mut s, &mut tag)
            .await
            .unwrap();
        assert_eq!(tag[0], 2, "应自动选中低延迟备节点 202 而非死锁 fifo");
        drop(s);
        drop(l);

        // 切离 BestRtt 为 Fifo：立即取消后台探测（不卡在黑洞拨号上）并重置 last_best_rtt_node
        let mut fifo_spec = spec.clone();
        fifo_spec.strategy = RouteStrategy::Fifo;
        let t_sw = Instant::now();
        route.update(fifo_spec).await;
        assert!(
            t_sw.elapsed() < Duration::from_millis(300),
            "切离 BestRtt 不得阻塞"
        );
        assert_eq!(route.last_best_rtt_node.load(Ordering::Acquire), 0);
        assert!(route.probe_cancel.lock().unwrap().is_none());

        // 额外回归（A-1）：黑洞节点仍在 5s 拨号超时途中，通过 update() 新增第 4 个健康节点必须经 probe_wake 在 <1s 内立即探测，不被黑洞阻塞
        let (extra_addr, extra_acc, _, extra_c) =
            spawn_tagged_delayed_peer(302, "b".repeat(64), 4, Duration::ZERO).await;
        let mut hot_spec = spec.clone();
        hot_spec.peers.truncate(2); // [blackhole(200), slow(201)]
        route.update(hot_spec.clone()).await;
        tokio::time::sleep(Duration::from_millis(80)).await; // 让黑洞 200 进入在途握手阻塞中
        hot_spec.peers.push(PeerTarget {
            node_id: 204,
            addr: extra_addr.to_string(),
            transport: TunnelTransport::Tcp,
            auth_secret: "b".repeat(64),
            pool_carriers: 1,
            connect_mode: PeerLinkMode::Forward,
            auth_secret_old: String::new(),
            peer_client_id: String::new(),
        });
        let t_add = Instant::now();
        route.update(hot_spec).await;
        let mut extra_ready = false;
        while t_add.elapsed() < Duration::from_secs(2) {
            let slots = route.inner.read().await.slots.clone();
            if slots
                .iter()
                .find(|s| s.target.node_id == 204)
                .is_some_and(|s| s.has_live_carrier() && s.rtt_us() > 0)
            {
                extra_ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            extra_ready && extra_acc.load(Ordering::Acquire) == 1,
            "黑洞在途超时期间热增健康节点 204 必须即时完成 lane 0 探测（不等待黑洞 5s 超时）"
        );

        route.shutdown_all_now().await;
        bh_cancel.cancel();
        slow_c.cancel();
        fast_c.cancel();
        extra_c.cancel();
    }

    #[tokio::test]
    async fn best_rtt_hysteresis_and_dead_carrier_stale_rtt_cleanup() {
        let shutdown = CancellationToken::new();
        let sec = "c".repeat(64);
        let route = RouteHandle::new(
            "entry-hyst".into(),
            TunnelRouteSpec {
                id: 303,
                tunnel_id: 303,
                enabled: true,
                strategy: RouteStrategy::BestRtt,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 1,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![
                    PeerTarget {
                        node_id: 301,
                        addr: String::new(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 2,
                        connect_mode: PeerLinkMode::Reverse,
                        auth_secret_old: String::new(),
                        peer_client_id: "ex-a".into(),
                    },
                    PeerTarget {
                        node_id: 302,
                        addr: String::new(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec,
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Reverse,
                        auth_secret_old: String::new(),
                        peer_client_id: "ex-b".into(),
                    },
                ],
                reverse_listen: None,
            },
            shutdown.clone(),
        );

        // 注入反向存活载体（slot 0 两 lane，slot 1 一 lane）
        let (m_a0, c_a0, pa0, _pca0) = loopback_mux_pair().await;
        let (m_a1, c_a1, pa1, _pca1) = loopback_mux_pair().await;
        let (m_b0, c_b0, pb0, _pcb0) = loopback_mux_pair().await;
        assert!(route.accept_reverse_carrier_sync(301, 0, m_a0, c_a0, 300, true));
        assert!(route.accept_reverse_carrier_sync(301, 1, m_a1, c_a1, 300, true));
        assert!(route.accept_reverse_carrier_sync(302, 0, m_b0, c_b0, 300, true));

        let slots = route.inner.read().await.slots.clone();
        let excluded = HashSet::new();

        // 1. 迟滞防抖（绝对 5ms 门限）：A=44ms（当前选中），B=43ms（快 1ms < 5ms）→ 保持 A 不抖动
        slots[0].ewma_rtt_us.store(44_000, Ordering::Release);
        slots[1].ewma_rtt_us.store(43_000, Ordering::Release);
        route.last_best_rtt_node.store(301, Ordering::Release);
        let picked = route
            .select_candidate(&slots, RouteStrategy::BestRtt, &excluded, &[])
            .unwrap();
        assert_eq!(picked.target.node_id, 301, "1ms 抖动不得切换出口");

        // 差距达到 6ms（38ms + 5ms <= 44ms）→ 切换到 B
        slots[1].ewma_rtt_us.store(38_000, Ordering::Release);
        let picked2 = route
            .select_candidate(&slots, RouteStrategy::BestRtt, &excluded, &[])
            .unwrap();
        assert_eq!(picked2.target.node_id, 302, "超过 5ms 迟滞门限应切至 B");

        // 2. 迟滞防抖（相对 10% 门限）：B=200ms（当前选中），A=185ms（快 15ms < 20ms）→ 保持 B
        slots[1].ewma_rtt_us.store(200_000, Ordering::Release);
        slots[0].ewma_rtt_us.store(185_000, Ordering::Release);
        let picked3 = route
            .select_candidate(&slots, RouteStrategy::BestRtt, &excluded, &[])
            .unwrap();
        assert_eq!(picked3.target.node_id, 302, "高延迟下不足 10% 优势不得切换");

        // A=180ms（180ms + 20ms <= 200ms）→ 切换到 A
        slots[0].ewma_rtt_us.store(180_000, Ordering::Release);
        let picked4 = route
            .select_candidate(&slots, RouteStrategy::BestRtt, &excluded, &[])
            .unwrap();
        assert_eq!(picked4.target.node_id, 301, "满足 10% 门限应切至 A");

        // 3. 多 lane 仅淘汰 1 条载体时不得清零 ewma_rtt_us（且绝不自死锁）
        let a_lane0 = slots[0].lanes[0].active.read().unwrap().clone().unwrap();
        slots[0].invalidate_lane_carrier(0, &a_lane0);
        assert!(slots[0].has_live_carrier());
        assert_eq!(slots[0].rtt_us(), 180_000);

        // 4. 淘汰剩余最后 1 条载体后必须清零陈旧 RTT，并立即切走至 B
        let a_lane1 = slots[0].lanes[1].active.read().unwrap().clone().unwrap();
        slots[0].invalidate_lane_carrier(1, &a_lane1);
        assert!(!slots[0].has_live_carrier());
        assert_eq!(slots[0].rtt_us(), 0, "全载体失效必须清零陈旧 RTT");
        let picked5 = route
            .select_candidate(&slots, RouteStrategy::BestRtt, &excluded, &[])
            .unwrap();
        assert_eq!(picked5.target.node_id, 302, "A 全失活后应立即切向存活的 B");

        // 5. 0->1 恢复清零验证：人为写入残余陈旧值后注入新载体，必须先归零避免 75% 历史权重污染；
        //    并发/二次入槽（1->2）绝不得抹除已采集的新鲜 RTT
        slots[0].ewma_rtt_us.store(999_000, Ordering::Release);
        let (m_a2, c_a2, pa2, _pca2) = loopback_mux_pair().await;
        assert!(route.accept_reverse_carrier_sync(301, 0, m_a2, c_a2, 300, true));
        assert_eq!(
            slots[0].rtt_us(),
            0,
            "0->1 恢复新载体入槽后、首次 PONG 前必须清零残余陈旧 RTT"
        );
        slots[0].ewma_rtt_us.store(12_000, Ordering::Release);
        let (m_a3, c_a3, pa3, _pca3) = loopback_mux_pair().await;
        assert!(route.accept_reverse_carrier_sync(301, 1, m_a3, c_a3, 300, true));
        assert_eq!(
            slots[0].rtt_us(),
            12_000,
            "1->2 安装第二条载体时绝不得抹除首条载体的新鲜 RTT"
        );

        // 6. retire_gracefully 排空期的已淘汰载体（dead=true）收到 PEER_PONG 不得回写 ewma_rtt_us
        let draining_lane0 = slots[0].lanes[0].active.read().unwrap().clone().unwrap();
        let _drain_lease = draining_lane0.take_lease();
        let (m_a4, c_a4, pa4, mut pca4) = loopback_mux_pair().await;
        // 启动一个仅在排空老载体 ctrl 上应答 PEER_PONG 的对端，验证排空老载体不覆盖当前槽位 RTT
        let drain_rtt = Arc::new(AtomicU64::new(55_000));
        let drain_lp = Arc::new(AtomicU64::new(0));
        let drain_dead = Arc::new(AtomicBool::new(true));
        let drain_cancel = CancellationToken::new();
        let (probe_tx, probe_rx) = mpsc::channel(4);
        let (d_srv, d_cli) = tokio::io::duplex(1024);
        let ka_task = tokio::spawn(crate::tunnel::auth::run_client_keepalive_with_probe(
            Box::new(d_cli),
            300,
            drain_rtt.clone(),
            drain_lp.clone(),
            Some(probe_rx),
            Some(drain_dead),
            Some(slots[0].rtt_lock.clone()),
            drain_cancel.clone(),
        ));
        let srv_task = tokio::spawn(crate::tunnel::auth::run_server_keepalive(
            Box::new(d_srv),
            drain_cancel.clone(),
        ));
        let (ptx, prx) = oneshot::channel();
        probe_tx.send(ptx).await.unwrap();
        let _ = prx.await.unwrap().unwrap();
        assert_eq!(
            drain_rtt.load(Ordering::Acquire),
            55_000,
            "dead=true 排空载体的 PONG 不得回写共享 ewma_rtt_us"
        );
        assert_eq!(drain_lp.load(Ordering::Acquire), 0);
        drain_cancel.cancel();
        let _ = ka_task.await;
        let _ = srv_task.await;
        // 确认替换 lane 0 后 pa4 正常工作，并校验 live_count 严格匹配真实存活载体数
        assert!(route.accept_reverse_carrier_sync(301, 0, m_a4, c_a4, 300, true));
        assert_eq!(
            *slots[0].rtt_lock.lock().unwrap(),
            2,
            "lane0 替换后两条 lane 均存活，live_count 必须精确等于 2"
        );
        let a_lane0_new = slots[0].lanes[0].active.read().unwrap().clone().unwrap();
        let a_lane1_new = slots[0].lanes[1].active.read().unwrap().clone().unwrap();
        slots[0].invalidate_lane_carrier(0, &a_lane0_new);
        assert_eq!(*slots[0].rtt_lock.lock().unwrap(), 1);
        slots[0].invalidate_lane_carrier(1, &a_lane1_new);
        assert_eq!(
            *slots[0].rtt_lock.lock().unwrap(),
            0,
            "全载体淘汰后 live_count 必须精确归零，无 +1 泄漏"
        );
        assert_eq!(slots[0].rtt_us(), 0);
        let _ = &mut pca4;
        drop(_drain_lease);

        route.shutdown_all_now().await;
        pa0.shutdown_all();
        pa1.shutdown_all();
        pa2.shutdown_all();
        pa3.shutdown_all();
        pa4.shutdown_all();
        pb0.shutdown_all();
        shutdown.cancel();
    }

    #[tokio::test]
    async fn best_rtt_probe_replacing_dead_peer_same_node_id_does_not_inherit_backoff() {
        let sec = "9".repeat(64);
        let dead_sock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_sock.local_addr().unwrap();
        drop(dead_sock);

        let (healthy_a_addr, _, _, c_a) =
            spawn_tagged_delayed_peer(304, sec.clone(), 1, Duration::from_millis(30)).await;
        let (healthy_b_addr, _, _, c_b) =
            spawn_tagged_delayed_peer(304, sec.clone(), 2, Duration::ZERO).await;

        // 初始 node_id=402 指向必败死端口，触发至少 5s 退避
        let route = RouteHandle::new(
            "entry-replace-backoff".into(),
            TunnelRouteSpec {
                id: 304,
                tunnel_id: 304,
                enabled: true,
                strategy: RouteStrategy::BestRtt,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 1,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![
                    PeerTarget {
                        node_id: 401,
                        addr: healthy_a_addr.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                    PeerTarget {
                        node_id: 402,
                        addr: dead_addr.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                ],
                reverse_listen: None,
            },
            CancellationToken::new(),
        );

        // 等待首轮探测完成（401 拿到载体，402 拨死端口失败进入 5s 退避）
        for _ in 0..60 {
            let slots = route.inner.read().await.slots.clone();
            if slots[0].has_live_carrier() && slots[0].rtt_us() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;

        // 热更修复 node_id=402 的地址为 healthy_b_addr：新槽位拥有全新 slot_uid，应立即探测而不必等 5s 退避
        route
            .update(TunnelRouteSpec {
                id: 304,
                tunnel_id: 304,
                enabled: true,
                strategy: RouteStrategy::BestRtt,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 1,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![
                    PeerTarget {
                        node_id: 401,
                        addr: healthy_a_addr.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                    PeerTarget {
                        node_id: 402,
                        addr: healthy_b_addr.to_string(),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec,
                        pool_carriers: 1,
                        connect_mode: PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                ],
                reverse_listen: None,
            })
            .await;

        let t0 = Instant::now();
        let mut probed_new = false;
        while t0.elapsed() < Duration::from_secs(2) {
            let slots = route.inner.read().await.slots.clone();
            if slots[1].has_live_carrier() && slots[1].rtt_us() > 0 {
                probed_new = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            probed_new,
            "热更替换同 node_id 故障槽位地址后应立即探测，不得继承旧槽 5s 退避"
        );

        route.shutdown_all_now().await;
        c_a.cancel();
        c_b.cancel();
    }
}
