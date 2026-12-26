//! 进程级直连隧道运行时 (`TunnelRuntime`)。
//!
//! 生命周期与控制面会话彻底解耦：
//! - 由 `rh-client/src/main.rs` 进程级构造并传入 `session::connect_and_run_with_tunnel`；
//! - 控制面瞬态断线时仅 `detach_control_tx()`，**绝不拆毁**存量直连监听器、`PeerPool` 与活跃连接；
//!   断线期间累计的流量保留在原子计数器中，待重连后补报，零丢数；
//! - 收到服务端致命拒绝（`CLIENT_DISABLED` / `AUTH_FAILED`）或进程关闭信号时，先作废当前
//!   `session_epoch` 并通过同一 FIFO 队列执行 `teardown_all()`，确保排在队列中的旧会话配置
//!   绝不会在禁用后复活监听器；
//! - 所有 `ServiceSync` / `ServiceUpdate` / `ServiceRemove` 均通过单一 `mpsc::unbounded_channel`
//!   与单后台 worker 的**严格 FIFO 执行链**同步入队、按到达序执行，并在真实端口 bind 完成后才回发
//!   携带 `(revision, entity, service_id, ok/error)` 的 `ApplyResult`。

pub mod auth;
pub mod forward;
pub mod listener;
pub mod pool;
pub mod ssrf;
pub mod stats;

use crate::tunnel::forward::{start_forward, ForwardHandle};
use crate::tunnel::listener::{start_relay_listener, RelayListenerHandle, RouteLookup};
use crate::tunnel::pool::RouteHandle;
use bytes::Bytes;
use rh_protocol::message::{ApplyError, ApplyResult, ClientMessage};
use rh_protocol::{
    frame, ForwardTrafficDelta, FrameType, RelayListenerSpec, TunnelForwardSpec, TunnelNodeRole,
    TunnelRouteSpec, ENTITY_RELAY_LISTENER, ENTITY_TUNNEL_FORWARD, ENTITY_TUNNEL_ROUTE,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// 后台 FIFO worker 回发 `ApplyResult` / 流量 / 诊断帧的单次发送超时（不在 run_loop select 内，无自锁风险）。
const CONTROL_SEND_TIMEOUT: Duration = Duration::from_secs(2);

enum TunnelOp {
    ApplySync {
        epoch: u64,
        revision: u64,
        listeners: Vec<RelayListenerSpec>,
        routes: Vec<TunnelRouteSpec>,
        forwards: Vec<TunnelForwardSpec>,
        done: Option<oneshot::Sender<()>>,
    },
    UpsertListener {
        epoch: u64,
        revision: u64,
        spec: RelayListenerSpec,
        done: Option<oneshot::Sender<()>>,
    },
    UpsertRoute {
        epoch: u64,
        revision: u64,
        spec: TunnelRouteSpec,
        done: Option<oneshot::Sender<()>>,
    },
    UpsertForward {
        epoch: u64,
        revision: u64,
        spec: TunnelForwardSpec,
        done: Option<oneshot::Sender<()>>,
    },
    RemoveEntity {
        epoch: u64,
        revision: u64,
        entity_type: String,
        id: u64,
        done: Option<oneshot::Sender<()>>,
    },
    TeardownAll {
        reason: String,
        done: oneshot::Sender<()>,
    },
}

/// 进程级直连隧道总控运行时。
pub struct TunnelRuntime {
    client_id: String,
    /// 当前控制面发送通道（断线时置 None，重连后原子替换，不中断数据面）。
    control_tx: RwLock<Option<mpsc::Sender<Bytes>>>,
    /// 当前活跃控制面会话代次（`attach_control_tx` 递增；`teardown_all` 递增作废旧代次）。
    /// 偶数 = 无活跃控制会话或已作废；奇数 = 活跃会话。
    session_epoch: AtomicU64,
    /// 进程总关闭令牌（仅进程退出时取消）。
    process_shutdown: CancellationToken,
    /// 运行期子令牌（收到致命拒绝时整体取消，后续新会话同步时重建新代）。
    runtime_cancel: Mutex<CancellationToken>,
    /// 严格 FIFO 配置执行队列发送端（同步入队，绝不靠 tokio::spawn 乱序抢锁）。
    op_tx: mpsc::UnboundedSender<TunnelOp>,
    /// 同步可读路由表（供入口转发与中间跳零锁查询 `RouteLookup`，键为 `route_id`）。
    routes: Arc<StdRwLock<HashMap<u64, Arc<RouteHandle>>>>,
    /// 中继监听器运行表（listener_id → handle）。
    listeners: Mutex<HashMap<u64, RelayListenerHandle>>,
    /// 入口转发器运行表（forward_id → handle）。
    forwards: Mutex<HashMap<u64, ForwardHandle>>,
    /// 记录各转发规则上次上报的活跃连接数（活跃数归零那拍也要补报一次）。
    last_reported_active: Mutex<HashMap<u64, u32>>,
    /// 已退役/停用转发规则在控制面离线或发送失败时暂存的未报增量（forward_id → (delta_in, delta_out)），
    /// 重连后由 `flush_traffic_report` 一并补报，杜绝尾量丢失。
    retired_traffic: std::sync::Mutex<HashMap<u64, (u64, u64)>>,
    /// 串行化周期上报、规则退役冲刷与退出末帧冲刷，防止并发 take_delta 交错导致末帧丢失或回灌覆盖。
    flush_lock: Mutex<()>,
}

impl TunnelRuntime {
    pub fn new(client_id: String, process_shutdown: CancellationToken) -> Arc<Self> {
        let (op_tx, op_rx) = mpsc::unbounded_channel();
        let rt = Arc::new(Self {
            client_id,
            control_tx: RwLock::new(None),
            session_epoch: AtomicU64::new(0),
            runtime_cancel: Mutex::new(process_shutdown.child_token()),
            process_shutdown: process_shutdown.clone(),
            op_tx,
            routes: Arc::new(StdRwLock::new(HashMap::new())),
            listeners: Mutex::new(HashMap::new()),
            forwards: Mutex::new(HashMap::new()),
            last_reported_active: Mutex::new(HashMap::new()),
            retired_traffic: std::sync::Mutex::new(HashMap::new()),
            flush_lock: Mutex::new(()),
        });
        Self::spawn_op_worker(rt.clone(), op_rx);
        stats::spawn_traffic_reporter(rt.clone(), process_shutdown);
        rt
    }

    fn spawn_op_worker(rt: Arc<Self>, mut rx: mpsc::UnboundedReceiver<TunnelOp>) {
        tokio::spawn(async move {
            while let Some(op) = rx.recv().await {
                match op {
                    TunnelOp::ApplySync {
                        epoch,
                        revision,
                        listeners,
                        routes,
                        forwards,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            rt.exec_apply_sync(revision, listeners, routes, forwards)
                                .await;
                        } else {
                            debug!(epoch, revision, "dropped stale tunnel apply_sync op");
                        }
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                    TunnelOp::UpsertListener {
                        epoch,
                        revision,
                        spec,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            let cancel = rt.current_cancel().await;
                            rt.apply_listener_locked(revision, spec, &cancel).await;
                        }
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                    TunnelOp::UpsertRoute {
                        epoch,
                        revision,
                        spec,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            let cancel = rt.current_cancel().await;
                            rt.apply_route_locked(revision, spec, &cancel).await;
                        }
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                    TunnelOp::UpsertForward {
                        epoch,
                        revision,
                        spec,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            let cancel = rt.current_cancel().await;
                            rt.apply_forward_locked(revision, spec, &cancel).await;
                        }
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                    TunnelOp::RemoveEntity {
                        epoch,
                        revision,
                        entity_type,
                        id,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            rt.exec_remove_entity(revision, &entity_type, id).await;
                        }
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                    TunnelOp::TeardownAll { reason, done } => {
                        rt.exec_teardown_all(&reason).await;
                        let _ = done.send(());
                    }
                }
            }
        });
    }

    fn is_epoch_valid(&self, epoch: u64) -> bool {
        // epoch == 0 仅用于无会话单测直调；生产路径 epoch 恒为当前有效代次
        if epoch == 0 {
            return !self.process_shutdown.is_cancelled();
        }
        self.session_epoch.load(Ordering::Acquire) == epoch
    }

    /// 绑定当前活跃控制面会话的发送队列，返回本次会话专属 `session_epoch`。
    pub async fn attach_control_tx(&self, tx: mpsc::Sender<Bytes>) -> u64 {
        *self.control_tx.write().await = Some(tx);
        let prev = self.session_epoch.fetch_add(1, Ordering::AcqRel);
        prev + 1
    }

    /// 控制面瞬态断线时解绑发送队列（**不**关闭任何直连监听或连接池）。
    pub async fn detach_control_tx(&self) {
        *self.control_tx.write().await = None;
    }

    /// 按 `tunnel_id` 查找对应的出向 `RouteHandle`（不假设 `route_id == tunnel_id`）。
    pub async fn lookup_route_by_tunnel(&self, tunnel_id: u64) -> Option<Arc<RouteHandle>> {
        let candidates: Vec<Arc<RouteHandle>> =
            self.routes.read().unwrap().values().cloned().collect();
        for r in candidates {
            if r.tunnel_id().await == tunnel_id {
                return Some(r);
            }
        }
        None
    }

    /// 按 `tunnel_id` 查找本机处于 `Exit` 角色的 `RelayListener` 配置（供分段诊断出口探测目标）。
    pub async fn lookup_exit_listener_by_tunnel(&self, tunnel_id: u64) -> Option<(u64, bool)> {
        let lns = self.listeners.lock().await;
        for (&id, h) in lns.iter() {
            let cfg = h.shared_cfg.read().await;
            if cfg.tunnel_id == tunnel_id && cfg.role == TunnelNodeRole::Exit && cfg.enabled {
                return Some((id, cfg.allow_private_targets));
            }
        }
        None
    }

    fn make_route_lookup(&self) -> RouteLookup {
        let routes = self.routes.clone();
        Arc::new(move |rid| routes.read().unwrap().get(&rid).cloned())
    }

    /// 向当前活跃控制面发送一帧编码好的消息：
    /// - 严格校验 `payload.len() <= frame::MAX_FRAME_LEN`，绝不写出腐化帧；
    /// - 在后台任务中使用有界超时 `send`，不因队列瞬时满而静默丢弃 `ApplyResult` 或流量帧。
    pub async fn send_control_msg(&self, ty: FrameType, msg: &ClientMessage) -> bool {
        let tx = self.control_tx.read().await.clone();
        let Some(tx) = tx else {
            return false;
        };
        let Ok(payload) = serde_json::to_vec(msg) else {
            return false;
        };
        if payload.len() > frame::MAX_FRAME_LEN {
            warn!(
                frame_type = ?ty,
                len = payload.len(),
                "tunnel control frame exceeds MAX_FRAME_LEN; dropping"
            );
            return false;
        }
        let encoded = frame::encode_frame_bytes(ty, &payload);
        matches!(
            tokio::time::timeout(CONTROL_SEND_TIMEOUT, tx.send(encoded)).await,
            Ok(Ok(()))
        )
    }

    async fn send_apply_ok(&self, revision: u64, entity: &'static str, id: u64) {
        let msg = ClientMessage::ApplyResult(ApplyResult {
            revision,
            ok: true,
            service_id: Some(id),
            entity: Some(entity.to_string()),
            error: None,
        });
        let _ = self.send_control_msg(FrameType::APPLY_RESULT, &msg).await;
    }

    async fn send_apply_err(&self, revision: u64, entity: &'static str, id: u64, reason: String) {
        let msg = ClientMessage::ApplyResult(ApplyResult {
            revision,
            ok: false,
            service_id: Some(id),
            entity: Some(entity.to_string()),
            error: Some(ApplyError {
                service_id: Some(id),
                entity: Some(entity.to_string()),
                reason,
            }),
        });
        let _ = self.send_control_msg(FrameType::APPLY_RESULT, &msg).await;
    }

    /// 采集全部转发规则的增量流量并分片（每批 ≤ 1024 条）上报服务端。
    /// 若控制面离线则直接跳过（保留计数不断线丢数）；若发送失败则将未发出的增量无损回灌。
    pub async fn flush_traffic_report(&self) {
        let _flush_guard = self.flush_lock.lock().await;
        if self.control_tx.read().await.is_none() {
            return;
        }
        struct TakenDelta {
            fid: u64,
            delta_in: u64,
            delta_out: u64,
            active_conns: u32,
            prev_active: Option<u32>,
            counters: Option<Arc<forward::ForwardCounters>>,
        }
        let mut retired_drained: HashMap<u64, (u64, u64)> = {
            let mut rg = self.retired_traffic.lock().unwrap();
            std::mem::take(&mut *rg)
        };
        let mut taken: Vec<TakenDelta> = Vec::new();
        {
            let fwds = self.forwards.lock().await;
            let mut last_active = self.last_reported_active.lock().await;
            for (&fid, h) in fwds.iter() {
                let (mut di, mut do_, ac) = h.counters.take_delta();
                if let Some((ri, ro)) = retired_drained.remove(&fid) {
                    di = di.saturating_add(ri);
                    do_ = do_.saturating_add(ro);
                }
                let prev_ac = last_active.get(&fid).copied();
                if di > 0 || do_ > 0 || prev_ac.unwrap_or(0) != ac {
                    last_active.insert(fid, ac);
                    taken.push(TakenDelta {
                        fid,
                        delta_in: di,
                        delta_out: do_,
                        active_conns: ac,
                        prev_active: prev_ac,
                        counters: Some(h.counters.clone()),
                    });
                }
            }
            last_active.retain(|fid, _| fwds.contains_key(fid));
        }
        for (fid, (ri, ro)) in retired_drained {
            if ri > 0 || ro > 0 {
                taken.push(TakenDelta {
                    fid,
                    delta_in: ri,
                    delta_out: ro,
                    active_conns: 0,
                    prev_active: None,
                    counters: None,
                });
            }
        }
        if taken.is_empty() {
            return;
        }
        let deltas: Vec<ForwardTrafficDelta> = taken
            .iter()
            .map(|t| ForwardTrafficDelta {
                forward_id: t.fid,
                delta_in: t.delta_in,
                delta_out: t.delta_out,
                active_conns: t.active_conns,
            })
            .collect();
        let reports = stats::build_traffic_reports(deltas);
        let mut offset = 0usize;
        for report in reports {
            let chunk_len = report.items.len();
            let ok = self
                .send_control_msg(
                    FrameType::TUNNEL_TRAFFIC_REPORT,
                    &ClientMessage::TunnelTrafficReport(report),
                )
                .await;
            if !ok {
                // 发送失败：将本批及剩余未发批次无损回灌计数器（或已退役暂存区），并恢复 last_reported_active
                let mut last_active = self.last_reported_active.lock().await;
                let mut rg = self.retired_traffic.lock().unwrap();
                for t in &taken[offset..] {
                    if let Some(c) = &t.counters {
                        if t.delta_in > 0 {
                            c.add_in(t.delta_in);
                        }
                        if t.delta_out > 0 {
                            c.add_out(t.delta_out);
                        }
                        match t.prev_active {
                            Some(p) => {
                                last_active.insert(t.fid, p);
                            }
                            None => {
                                last_active.remove(&t.fid);
                            }
                        }
                    } else if t.delta_in > 0 || t.delta_out > 0 {
                        let e = rg.entry(t.fid).or_insert((0, 0));
                        e.0 = e.0.saturating_add(t.delta_in);
                        e.1 = e.1.saturating_add(t.delta_out);
                    }
                }
                break;
            }
            offset += chunk_len;
        }
    }

    async fn current_cancel(&self) -> CancellationToken {
        let mut g = self.runtime_cancel.lock().await;
        if g.is_cancelled() && !self.process_shutdown.is_cancelled() {
            *g = self.process_shutdown.child_token();
        }
        g.clone()
    }

    // ============ 同步 FIFO 入队接口（供 session::dispatch_frame_with_tunnel 同步调用） ============

    pub fn enqueue_sync(
        &self,
        epoch: u64,
        revision: u64,
        listeners: Vec<RelayListenerSpec>,
        routes: Vec<TunnelRouteSpec>,
        forwards: Vec<TunnelForwardSpec>,
    ) {
        let _ = self.op_tx.send(TunnelOp::ApplySync {
            epoch,
            revision,
            listeners,
            routes,
            forwards,
            done: None,
        });
    }

    pub fn enqueue_upsert_listener(&self, epoch: u64, revision: u64, spec: RelayListenerSpec) {
        let _ = self.op_tx.send(TunnelOp::UpsertListener {
            epoch,
            revision,
            spec,
            done: None,
        });
    }

    pub fn enqueue_upsert_route(&self, epoch: u64, revision: u64, spec: TunnelRouteSpec) {
        let _ = self.op_tx.send(TunnelOp::UpsertRoute {
            epoch,
            revision,
            spec,
            done: None,
        });
    }

    pub fn enqueue_upsert_forward(&self, epoch: u64, revision: u64, spec: TunnelForwardSpec) {
        let _ = self.op_tx.send(TunnelOp::UpsertForward {
            epoch,
            revision,
            spec,
            done: None,
        });
    }

    pub fn enqueue_remove(&self, epoch: u64, revision: u64, entity_type: String, id: u64) {
        let _ = self.op_tx.send(TunnelOp::RemoveEntity {
            epoch,
            revision,
            entity_type,
            id,
            done: None,
        });
    }

    /// 致命拒绝（`CLIENT_DISABLED` / `AUTH_FAILED`）或进程退出时调用：
    /// 立刻递增作废当前 `session_epoch`，并在同一 FIFO 队列中同步等待清理完成，
    /// 彻底杜绝旧会话已入队但未执行的操作在禁用后复活监听器。
    pub async fn teardown_all(&self, reason: &str) {
        self.session_epoch.fetch_add(1, Ordering::AcqRel);
        let (tx, rx) = oneshot::channel();
        if self
            .op_tx
            .send(TunnelOp::TeardownAll {
                reason: reason.to_string(),
                done: tx,
            })
            .is_ok()
        {
            let _ = rx.await;
        }
    }

    // ============ 测试同步等待辅助接口 ============

    #[cfg(test)]
    pub async fn apply_sync(
        &self,
        revision: u64,
        listeners: Vec<RelayListenerSpec>,
        routes: Vec<TunnelRouteSpec>,
        forwards: Vec<TunnelForwardSpec>,
    ) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::ApplySync {
            epoch: 0,
            revision,
            listeners,
            routes,
            forwards,
            done: Some(tx),
        });
        let _ = rx.await;
    }

    #[cfg(test)]
    pub async fn upsert_listener(&self, revision: u64, spec: RelayListenerSpec) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::UpsertListener {
            epoch: 0,
            revision,
            spec,
            done: Some(tx),
        });
        let _ = rx.await;
    }

    // ============ FIFO Worker 内部串行执行体 ============

    async fn exec_teardown_all(&self, reason: &str) {
        self.flush_traffic_report().await;
        info!(reason, "tearing down all direct tunnel resources");
        {
            let g = self.runtime_cancel.lock().await;
            g.cancel();
        }
        let fwds: Vec<ForwardHandle> = self.forwards.lock().await.drain().map(|(_, v)| v).collect();
        for f in fwds {
            f.stop_and_wait().await;
        }
        self.last_reported_active.lock().await.clear();
        let routes: Vec<Arc<RouteHandle>> = {
            let mut rg = self.routes.write().unwrap();
            rg.drain().map(|(_, v)| v).collect()
        };
        for r in routes {
            r.shutdown_all_now().await;
        }
        let lns: Vec<RelayListenerHandle> = self
            .listeners
            .lock()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        for l in lns {
            l.stop_and_wait().await;
        }
    }

    async fn exec_apply_sync(
        &self,
        revision: u64,
        desired_listeners: Vec<RelayListenerSpec>,
        desired_routes: Vec<TunnelRouteSpec>,
        desired_forwards: Vec<TunnelForwardSpec>,
    ) {
        let cancel = self.current_cancel().await;

        // 1. 先移除不再存在的转发器（停入口）
        let desired_fwd_ids: std::collections::HashSet<u64> =
            desired_forwards.iter().map(|f| f.id).collect();
        let removed_fwds: Vec<ForwardHandle> = {
            let mut g = self.forwards.lock().await;
            let to_remove: Vec<u64> = g
                .keys()
                .copied()
                .filter(|id| !desired_fwd_ids.contains(id))
                .collect();
            to_remove
                .into_iter()
                .filter_map(|id| g.remove(&id))
                .collect()
        };
        if !removed_fwds.is_empty() {
            self.flush_traffic_report_for(&removed_fwds).await;
            {
                let mut la = self.last_reported_active.lock().await;
                for f in &removed_fwds {
                    la.remove(&f.spec.id);
                }
            }
            for f in removed_fwds {
                f.stop_and_wait().await;
            }
        }

        // 2. 同步 RelayListener（下游优先）
        let desired_ln_ids: std::collections::HashSet<u64> =
            desired_listeners.iter().map(|l| l.id).collect();
        let removed_lns: Vec<RelayListenerHandle> = {
            let mut g = self.listeners.lock().await;
            let to_remove: Vec<u64> = g
                .keys()
                .copied()
                .filter(|id| !desired_ln_ids.contains(id))
                .collect();
            to_remove
                .into_iter()
                .filter_map(|id| g.remove(&id))
                .collect()
        };
        for l in removed_lns {
            l.stop_and_wait().await;
        }
        for spec in desired_listeners {
            self.apply_listener_locked(revision, spec, &cancel).await;
        }

        // 3. 同步 TunnelRoute（热更新保留活跃载体）
        let desired_rt_ids: std::collections::HashSet<u64> =
            desired_routes.iter().map(|r| r.id).collect();
        let removed_routes: Vec<Arc<RouteHandle>> = {
            let mut rg = self.routes.write().unwrap();
            let to_remove: Vec<u64> = rg
                .keys()
                .copied()
                .filter(|id| !desired_rt_ids.contains(id))
                .collect();
            to_remove
                .into_iter()
                .filter_map(|id| rg.remove(&id))
                .collect()
        };
        for r in removed_routes {
            r.retire_all().await;
        }
        for spec in desired_routes {
            self.apply_route_locked(revision, spec, &cancel).await;
        }

        // 4. 同步 TunnelForward（未变更监听不重启）
        for spec in desired_forwards {
            self.apply_forward_locked(revision, spec, &cancel).await;
        }
    }

    async fn exec_remove_entity(&self, revision: u64, entity_type: &str, id: u64) {
        match entity_type {
            ENTITY_RELAY_LISTENER => {
                let old = self.listeners.lock().await.remove(&id);
                if let Some(h) = old {
                    h.stop_and_wait().await;
                }
                self.send_apply_ok(revision, ENTITY_RELAY_LISTENER, id)
                    .await;
            }
            ENTITY_TUNNEL_ROUTE => {
                let old = self.routes.write().unwrap().remove(&id);
                if let Some(r) = old {
                    r.retire_all().await;
                }
                self.send_apply_ok(revision, ENTITY_TUNNEL_ROUTE, id).await;
            }
            ENTITY_TUNNEL_FORWARD => {
                let old = self.forwards.lock().await.remove(&id);
                self.last_reported_active.lock().await.remove(&id);
                if let Some(f) = old {
                    self.flush_traffic_report_for(std::slice::from_ref(&f))
                        .await;
                    f.stop_and_wait().await;
                }
                self.send_apply_ok(revision, ENTITY_TUNNEL_FORWARD, id)
                    .await;
            }
            other => {
                debug!(
                    entity_type = other,
                    id, "ignored unknown tunnel entity remove"
                );
            }
        }
    }

    async fn flush_traffic_report_for(&self, removed: &[ForwardHandle]) {
        let _flush_guard = self.flush_lock.lock().await;
        let mut items = Vec::new();
        for f in removed {
            let (di, do_, _) = f.counters.take_delta();
            if di > 0 || do_ > 0 {
                items.push(ForwardTrafficDelta {
                    forward_id: f.spec.id,
                    delta_in: di,
                    delta_out: do_,
                    active_conns: 0,
                });
            }
        }
        if items.is_empty() {
            return;
        }
        if self.control_tx.read().await.is_none() {
            let mut rg = self.retired_traffic.lock().unwrap();
            for item in items {
                let e = rg.entry(item.forward_id).or_insert((0, 0));
                e.0 = e.0.saturating_add(item.delta_in);
                e.1 = e.1.saturating_add(item.delta_out);
            }
            return;
        }
        let reports = stats::build_traffic_reports(items.clone());
        let mut offset = 0usize;
        for report in reports {
            let chunk_len = report.items.len();
            if !self
                .send_control_msg(
                    FrameType::TUNNEL_TRAFFIC_REPORT,
                    &ClientMessage::TunnelTrafficReport(report),
                )
                .await
            {
                let mut rg = self.retired_traffic.lock().unwrap();
                for item in &items[offset..] {
                    let e = rg.entry(item.forward_id).or_insert((0, 0));
                    e.0 = e.0.saturating_add(item.delta_in);
                    e.1 = e.1.saturating_add(item.delta_out);
                }
                break;
            }
            offset += chunk_len;
        }
    }

    async fn apply_listener_locked(
        &self,
        revision: u64,
        spec: RelayListenerSpec,
        cancel: &CancellationToken,
    ) {
        let id = spec.id;
        if !spec.enabled {
            let old = self.listeners.lock().await.remove(&id);
            if let Some(h) = old {
                h.stop_and_wait().await;
            }
            self.send_apply_ok(revision, ENTITY_RELAY_LISTENER, id)
                .await;
            return;
        }
        let new_bind_key = (spec.listen_addr.clone(), spec.listen_port, spec.transport);
        // 若监听地址/端口/传输不变，原子热更新密钥与策略，零中断不重绑
        {
            let g = self.listeners.lock().await;
            if let Some(existing) = g.get(&id) {
                if existing.spec_bind_key == new_bind_key {
                    existing.hot_update(spec).await;
                    drop(g);
                    self.send_apply_ok(revision, ENTITY_RELAY_LISTENER, id)
                        .await;
                    return;
                }
            }
        }
        // 绑定属性变化：先停旧监听并等待端口释放，再 bind 新端口（显式先 drop 锁再 .await）
        let old = self.listeners.lock().await.remove(&id);
        if let Some(old) = old {
            old.stop_and_wait().await;
        }
        match start_relay_listener(spec, self.make_route_lookup(), cancel.clone()).await {
            Ok(h) => {
                self.listeners.lock().await.insert(id, h);
                self.send_apply_ok(revision, ENTITY_RELAY_LISTENER, id)
                    .await;
            }
            Err(e) => {
                warn!(listener_id = id, error = %e, "relay listener bind failed");
                self.send_apply_err(
                    revision,
                    ENTITY_RELAY_LISTENER,
                    id,
                    format!("bind_error: {e}"),
                )
                .await;
            }
        }
    }

    async fn apply_route_locked(
        &self,
        revision: u64,
        spec: TunnelRouteSpec,
        cancel: &CancellationToken,
    ) {
        let id = spec.id;
        if !spec.enabled {
            let old = self.routes.write().unwrap().remove(&id);
            if let Some(r) = old {
                r.retire_all().await;
            }
            self.send_apply_ok(revision, ENTITY_TUNNEL_ROUTE, id).await;
            return;
        }
        let existing = self.routes.read().unwrap().get(&id).cloned();
        if let Some(route) = existing {
            route.update(spec).await;
        } else {
            let route = Arc::new(RouteHandle::new(
                self.client_id.clone(),
                spec,
                cancel.clone(),
            ));
            self.routes.write().unwrap().insert(id, route);
        }
        self.send_apply_ok(revision, ENTITY_TUNNEL_ROUTE, id).await;
    }

    async fn apply_forward_locked(
        &self,
        revision: u64,
        spec: TunnelForwardSpec,
        cancel: &CancellationToken,
    ) {
        let id = spec.id;
        if !spec.enabled {
            let old = self.forwards.lock().await.remove(&id);
            self.last_reported_active.lock().await.remove(&id);
            if let Some(f) = old {
                self.flush_traffic_report_for(std::slice::from_ref(&f))
                    .await;
                f.stop_and_wait().await;
            }
            self.send_apply_ok(revision, ENTITY_TUNNEL_FORWARD, id)
                .await;
            return;
        }
        // spec 完全相同则跳过重启，实现重连 ServiceSync 零中断收敛；
        // 若规则自身字段变化（含限速/目标/端口），先经退出闩锁等待旧监听器释放端口后重建。
        {
            let g = self.forwards.lock().await;
            if let Some(existing) = g.get(&id) {
                if existing.spec == spec {
                    drop(g);
                    self.send_apply_ok(revision, ENTITY_TUNNEL_FORWARD, id)
                        .await;
                    return;
                }
            }
        }
        // 显式先 drop self.forwards 锁再进入 flush_traffic_report_for（避免与 flush_lock 形成 ABBA 死锁）
        let old = self.forwards.lock().await.remove(&id);
        if let Some(old) = old {
            self.flush_traffic_report_for(std::slice::from_ref(&old))
                .await;
            old.stop_and_wait().await;
        }
        match start_forward(spec, self.make_route_lookup(), cancel.clone()).await {
            Ok(h) => {
                self.forwards.lock().await.insert(id, h);
                self.send_apply_ok(revision, ENTITY_TUNNEL_FORWARD, id)
                    .await;
            }
            Err(e) => {
                warn!(forward_id = id, error = %e, "tunnel forward bind failed");
                self.send_apply_err(
                    revision,
                    ENTITY_TUNNEL_FORWARD,
                    id,
                    format!("bind_error: {e}"),
                )
                .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_protocol::message::ProxyProto;
    use rh_protocol::{ForwardProto, PeerTarget, RouteStrategy, TunnelNodeRole, TunnelTransport};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn runtime_survives_control_disconnect_preserves_traffic_and_tears_down_on_fatal() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let echo_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_ln.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = echo_ln.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    while let Ok(n) = s.read(&mut buf).await {
                        if n == 0 || s.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let shutdown = CancellationToken::new();
        let rt_exit = TunnelRuntime::new("exit-c".into(), shutdown.clone());
        let rt_entry = TunnelRuntime::new("entry-c".into(), shutdown.clone());

        let (tx_exit, mut rx_exit) = mpsc::channel(32);
        let (tx_entry, mut rx_entry) = mpsc::channel(32);
        let _e1 = rt_exit.attach_control_tx(tx_exit).await;
        let epoch_entry = rt_entry.attach_control_tx(tx_entry).await;

        let relay_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let fwd_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let sec = "7".repeat(64);

        rt_exit
            .upsert_listener(
                1,
                RelayListenerSpec {
                    id: 1,
                    tunnel_id: 1,
                    role: TunnelNodeRole::Exit,
                    enabled: true,
                    listen_addr: "127.0.0.1".into(),
                    listen_port: relay_port,
                    transport: TunnelTransport::Tls,
                    auth_secret: sec.clone(),
                    auth_secret_old: String::new(),
                    allow_private_targets: true,
                    next_route_id: None,
                },
            )
            .await;
        let ack_raw = rx_exit.recv().await.unwrap();
        let mut b = bytes::BytesMut::from(ack_raw.as_ref());
        let (ty, payload) = frame::decode_frame(&mut b).unwrap().unwrap();
        assert_eq!(ty, FrameType::APPLY_RESULT);
        let msg: ClientMessage = serde_json::from_slice(&payload).unwrap();
        match msg {
            ClientMessage::ApplyResult(r) => {
                assert!(r.ok);
                assert_eq!(r.entity.as_deref(), Some(ENTITY_RELAY_LISTENER));
                assert_eq!(r.service_id, Some(1));
            }
            other => panic!("unexpected {other:?}"),
        }

        rt_entry
            .apply_sync(
                1,
                vec![],
                vec![TunnelRouteSpec {
                    id: 1,
                    tunnel_id: 1,
                    enabled: true,
                    strategy: RouteStrategy::Fifo,
                    fail_timeout_s: 60,
                    max_fails: 1,
                    retries: 0,
                    use_compression: false,
                    bandwidth_limit: None,
                    peers: vec![PeerTarget {
                        node_id: 1,
                        addr: format!("127.0.0.1:{relay_port}"),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec,
                        pool_carriers: 1,
                    }],
                }],
                vec![TunnelForwardSpec {
                    id: 1,
                    tunnel_id: 1,
                    route_id: 1,
                    name: "f1".into(),
                    enabled: true,
                    protocol: ForwardProto::Tcp,
                    bind_addr: "127.0.0.1".into(),
                    bind_port: fwd_port,
                    remote_addrs: vec![echo_addr.to_string()],
                    target_strategy: RouteStrategy::Fifo,
                    proxy_proto_in: ProxyProto::None,
                    proxy_proto_out: ProxyProto::None,
                    bandwidth_limit: None,
                    max_conns: 0,
                }],
            )
            .await;
        let _ = rx_entry.recv().await;
        let _ = rx_entry.recv().await;

        // 模拟控制面断线：detach 后直连依然畅通，且期间 flush 不销毁流量计数！
        rt_exit.detach_control_tx().await;
        rt_entry.detach_control_tx().await;
        let mut conn = TcpStream::connect(format!("127.0.0.1:{fwd_port}"))
            .await
            .unwrap();
        conn.write_all(b"still-alive").await.unwrap();
        let mut buf = [0u8; 11];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"still-alive");
        drop(conn);

        // 断线期间调用 flush 必须保留计数
        rt_entry.flush_traffic_report().await;
        // 重连重新挂载 control_tx 后，断线期间累计的 11B 入/出站流量必须完整补报！
        let (tx_re, mut rx_re) = mpsc::channel(32);
        let _ = rt_entry.attach_control_tx(tx_re).await;
        rt_entry.flush_traffic_report().await;
        let tr_raw = rx_re.recv().await.unwrap();
        let mut tb = bytes::BytesMut::from(tr_raw.as_ref());
        let (tty, tpayload) = frame::decode_frame(&mut tb).unwrap().unwrap();
        assert_eq!(tty, FrameType::TUNNEL_TRAFFIC_REPORT);
        match serde_json::from_slice::<ClientMessage>(&tpayload).unwrap() {
            ClientMessage::TunnelTrafficReport(rep) => {
                assert_eq!(rep.items.len(), 1);
                assert_eq!(rep.items[0].delta_in, 11);
                assert_eq!(rep.items[0].delta_out, 11);
            }
            other => panic!("expected TunnelTrafficReport, got {other:?}"),
        }

        // 模拟致命拒绝后旧 session_epoch 的残留入队操作绝不得复活监听器
        rt_entry.teardown_all("CLIENT_DISABLED").await;
        rt_entry.enqueue_upsert_forward(
            epoch_entry,
            2,
            TunnelForwardSpec {
                id: 99,
                tunnel_id: 1,
                route_id: 1,
                name: "stale".into(),
                enabled: true,
                protocol: ForwardProto::Tcp,
                bind_addr: "127.0.0.1".into(),
                bind_port: fwd_port,
                remote_addrs: vec![echo_addr.to_string()],
                target_strategy: RouteStrategy::Fifo,
                proxy_proto_in: ProxyProto::None,
                proxy_proto_out: ProxyProto::None,
                bandwidth_limit: None,
                max_conns: 0,
            },
        );
        // 同步通过一次 teardown_all 作为队列屏障，确认旧 epoch 操作已被丢弃
        rt_entry.teardown_all("barrier").await;
        assert!(TcpStream::connect(format!("127.0.0.1:{fwd_port}"))
            .await
            .is_err());

        rt_exit.teardown_all("CLIENT_DISABLED").await;
        shutdown.cancel();
    }
}
