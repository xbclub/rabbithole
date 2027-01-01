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
pub mod reverse;
pub mod ssrf;
pub mod stats;

use crate::tunnel::forward::{start_forward, ForwardHandle};
use crate::tunnel::listener::{RelayIngressHub, RouteLookup};
use crate::tunnel::pool::RouteHandle;
use crate::tunnel::reverse::ReverseDialHandle;
use bytes::Bytes;
use rh_protocol::message::{ApplyError, ApplyResult, ClientMessage};
use rh_protocol::{
    frame, ForwardTrafficDelta, FrameType, NodeRelaySpec, RelayListenerSpec, ReverseDialSpec,
    TunnelForwardSpec, TunnelNodeRole, TunnelRouteSpec, ENTITY_NODE_RELAY, ENTITY_RELAY_LISTENER,
    ENTITY_REVERSE_DIAL, ENTITY_TUNNEL_FORWARD, ENTITY_TUNNEL_ROUTE,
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
        node_relay: Option<NodeRelaySpec>,
        listeners: Vec<RelayListenerSpec>,
        routes: Vec<TunnelRouteSpec>,
        reverse_dialers: Vec<ReverseDialSpec>,
        forwards: Vec<TunnelForwardSpec>,
        done: Option<oneshot::Sender<()>>,
    },
    UpsertNodeRelay {
        epoch: u64,
        revision: u64,
        spec: NodeRelaySpec,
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
    UpsertReverseDial {
        epoch: u64,
        revision: u64,
        spec: ReverseDialSpec,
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
    /// 进程级统一中继入站分发器（节点共享中继口 + 独享正/反向监听口）。
    hub: Arc<RelayIngressHub>,
    /// 反向拨号器运行表（node_id → handle）。
    reverse_dialers: Mutex<HashMap<u64, Arc<ReverseDialHandle>>>,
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
            hub: Arc::new(RelayIngressHub::new()),
            reverse_dialers: Mutex::new(HashMap::new()),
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
                        node_relay,
                        listeners,
                        routes,
                        reverse_dialers,
                        forwards,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            rt.exec_apply_sync(
                                revision,
                                node_relay,
                                listeners,
                                routes,
                                reverse_dialers,
                                forwards,
                            )
                            .await;
                        } else {
                            debug!(epoch, revision, "dropped stale tunnel apply_sync op");
                        }
                        if let Some(tx) = done {
                            let _ = tx.send(());
                        }
                    }
                    TunnelOp::UpsertNodeRelay {
                        epoch,
                        revision,
                        spec,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            let cancel = rt.current_cancel().await;
                            rt.apply_node_relay_locked(revision, spec, &cancel).await;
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
                    TunnelOp::UpsertReverseDial {
                        epoch,
                        revision,
                        spec,
                        done,
                    } => {
                        if rt.is_epoch_valid(epoch) {
                            let cancel = rt.current_cancel().await;
                            rt.apply_reverse_dial_locked(revision, spec, &cancel).await;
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

    /// 按 `tunnel_id` 查找本机处于 `Exit` 角色的监听器或反向拨号器配置（供分段诊断出口探测目标）。
    pub async fn lookup_exit_by_tunnel(&self, tunnel_id: u64) -> Option<(u64, bool)> {
        if let Some(hit) = self.hub.lookup_exit_by_tunnel(tunnel_id).await {
            return Some(hit);
        }
        let rev_cand = {
            let g = self.reverse_dialers.lock().await;
            g.values()
                .find(|h| h.tunnel_id == tunnel_id && h.role == TunnelNodeRole::Exit)
                .cloned()
        };
        if let Some(h) = rev_cand {
            return Some((h.spec_id, h.allow_private_targets().await));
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

    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_sync(
        &self,
        epoch: u64,
        revision: u64,
        node_relay: Option<NodeRelaySpec>,
        listeners: Vec<RelayListenerSpec>,
        routes: Vec<TunnelRouteSpec>,
        reverse_dialers: Vec<ReverseDialSpec>,
        forwards: Vec<TunnelForwardSpec>,
    ) {
        let _ = self.op_tx.send(TunnelOp::ApplySync {
            epoch,
            revision,
            node_relay,
            listeners,
            routes,
            reverse_dialers,
            forwards,
            done: None,
        });
    }

    pub fn enqueue_upsert_node_relay(&self, epoch: u64, revision: u64, spec: NodeRelaySpec) {
        let _ = self.op_tx.send(TunnelOp::UpsertNodeRelay {
            epoch,
            revision,
            spec,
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

    pub fn enqueue_upsert_reverse_dial(&self, epoch: u64, revision: u64, spec: ReverseDialSpec) {
        let _ = self.op_tx.send(TunnelOp::UpsertReverseDial {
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
        self.apply_sync_full(revision, None, listeners, routes, Vec::new(), forwards)
            .await;
    }

    #[cfg(test)]
    pub async fn apply_sync_full(
        &self,
        revision: u64,
        node_relay: Option<NodeRelaySpec>,
        listeners: Vec<RelayListenerSpec>,
        routes: Vec<TunnelRouteSpec>,
        reverse_dialers: Vec<ReverseDialSpec>,
        forwards: Vec<TunnelForwardSpec>,
    ) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::ApplySync {
            epoch: 0,
            revision,
            node_relay,
            listeners,
            routes,
            reverse_dialers,
            forwards,
            done: Some(tx),
        });
        let _ = rx.await;
    }

    #[cfg(test)]
    pub async fn upsert_node_relay(&self, revision: u64, spec: NodeRelaySpec) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::UpsertNodeRelay {
            epoch: 0,
            revision,
            spec,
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

    #[cfg(test)]
    pub async fn upsert_route(&self, revision: u64, spec: TunnelRouteSpec) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::UpsertRoute {
            epoch: 0,
            revision,
            spec,
            done: Some(tx),
        });
        let _ = rx.await;
    }

    #[cfg(test)]
    pub async fn upsert_reverse_dial(&self, revision: u64, spec: ReverseDialSpec) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::UpsertReverseDial {
            epoch: 0,
            revision,
            spec,
            done: Some(tx),
        });
        let _ = rx.await;
    }

    #[cfg(test)]
    pub async fn upsert_forward(&self, revision: u64, spec: TunnelForwardSpec) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::UpsertForward {
            epoch: 0,
            revision,
            spec,
            done: Some(tx),
        });
        let _ = rx.await;
    }

    #[cfg(test)]
    pub async fn remove_entity_sync(&self, revision: u64, entity_type: &str, id: u64) {
        let (tx, rx) = oneshot::channel();
        let _ = self.op_tx.send(TunnelOp::RemoveEntity {
            epoch: 0,
            revision,
            entity_type: entity_type.to_string(),
            id,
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
        let rev_dials: Vec<Arc<ReverseDialHandle>> = self
            .reverse_dialers
            .lock()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        for d in rev_dials {
            d.stop_immediately().await;
        }
        let routes: Vec<Arc<RouteHandle>> = {
            let mut rg = self.routes.write().unwrap();
            rg.drain().map(|(_, v)| v).collect()
        };
        for r in routes {
            r.shutdown_all_now().await;
        }
        self.hub.shutdown_all().await;
    }

    /// 严格「先全量释放、再全量绑定」同步收敛（消除离线复配/端口互换触发 `EADDRINUSE`）：
    /// 1. 移除废弃及端口/协议变更的 forwards；
    /// 2. 移除废弃 reverse_dialers；
    /// 3. 移除废弃 listeners；
    /// 4. 移除废弃 routes（同时释放其反向监听口）；
    /// 5. 预解绑停用或 `bind_key` 变更的旧 `node_relay` / 独享 `listener` / `route.reverse_listen` 端口；
    /// 6. 按 `node_relay -> listeners -> routes -> reverse_dialers -> forwards` 顺序应用新配置。
    async fn exec_apply_sync(
        &self,
        revision: u64,
        desired_node_relay: Option<NodeRelaySpec>,
        desired_listeners: Vec<RelayListenerSpec>,
        desired_routes: Vec<TunnelRouteSpec>,
        desired_reverse_dialers: Vec<ReverseDialSpec>,
        desired_forwards: Vec<TunnelForwardSpec>,
    ) {
        let cancel = self.current_cancel().await;

        // 1. 先移除废弃、停用或监听端口/协议变更的 forwards（确保释放旧端口）
        let mut desired_fwd_map: HashMap<u64, &TunnelForwardSpec> = HashMap::new();
        for f in &desired_forwards {
            desired_fwd_map.insert(f.id, f);
        }
        let removed_fwds: Vec<ForwardHandle> = {
            let mut g = self.forwards.lock().await;
            let to_remove: Vec<u64> = g
                .iter()
                .filter_map(|(&id, h)| {
                    let keep = desired_fwd_map.get(&id).is_some_and(|spec| {
                        spec.enabled
                            && h.spec.bind_addr == spec.bind_addr
                            && h.spec.bind_port == spec.bind_port
                            && h.spec.protocol == spec.protocol
                    });
                    (!keep).then_some(id)
                })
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

        // 2. 移除废弃 reverse_dialers
        let desired_rev_ids: std::collections::HashSet<u64> =
            desired_reverse_dialers.iter().map(|d| d.id).collect();
        let removed_revs: Vec<Arc<ReverseDialHandle>> = {
            let mut g = self.reverse_dialers.lock().await;
            let to_remove: Vec<u64> = g
                .keys()
                .copied()
                .filter(|id| !desired_rev_ids.contains(id))
                .collect();
            to_remove
                .into_iter()
                .filter_map(|id| g.remove(&id))
                .collect()
        };
        for d in removed_revs {
            d.stop_immediately().await;
        }

        // 3. 移除废弃 listeners
        let desired_ln_ids: std::collections::HashSet<u64> =
            desired_listeners.iter().map(|l| l.id).collect();
        for existing_id in self.hub.forward_listener_ids().await {
            if !desired_ln_ids.contains(&existing_id) {
                self.hub.remove_forward_listener(existing_id).await;
            }
        }

        // 4. 移除废弃 routes（先摘反向监听口释放 OS 端口，再优雅排空）
        let desired_rt_ids: std::collections::HashSet<u64> =
            desired_routes.iter().map(|r| r.id).collect();
        let removed_routes: Vec<(u64, Arc<RouteHandle>)> = {
            let mut rg = self.routes.write().unwrap();
            let to_remove: Vec<u64> = rg
                .keys()
                .copied()
                .filter(|id| !desired_rt_ids.contains(id))
                .collect();
            to_remove
                .into_iter()
                .filter_map(|id| rg.remove(&id).map(|r| (id, r)))
                .collect()
        };
        for (rid, r) in removed_routes {
            self.hub.remove_route_reverse(rid).await;
            r.retire_all().await;
        }

        // 5. 预解绑停用或 bind_key 变更的旧 node_relay / 独享 listener / route.reverse_listen 端口
        self.hub
            .pre_release_for_sync(
                desired_node_relay.as_ref(),
                &desired_listeners,
                &desired_routes,
            )
            .await;

        // 6. 应用或停用 node_relay（缺失则关闭本地残留共享口）
        if let Some(nr) = desired_node_relay {
            self.apply_node_relay_locked(revision, nr, &cancel).await;
        } else {
            self.hub.stop_node_relay().await;
        }

        // 7. 应用 RelayListener（共享绑定或独享端口）
        for spec in desired_listeners {
            self.apply_listener_locked(revision, spec, &cancel).await;
        }

        // 8. 应用 TunnelRoute（热更新保留活跃载体，并对账 reverse_listen）
        for spec in desired_routes {
            self.apply_route_locked(revision, spec, &cancel).await;
        }

        // 9. 应用 ReverseDial（Make-Before-Break 常驻反向拨号）
        for spec in desired_reverse_dialers {
            self.apply_reverse_dial_locked(revision, spec, &cancel)
                .await;
        }

        // 10. 应用 TunnelForward（未变更监听不重启）
        for spec in desired_forwards {
            self.apply_forward_locked(revision, spec, &cancel).await;
        }
    }

    async fn exec_remove_entity(&self, revision: u64, entity_type: &str, id: u64) {
        match entity_type {
            ENTITY_NODE_RELAY => {
                self.hub.stop_node_relay().await;
                self.send_apply_ok(revision, ENTITY_NODE_RELAY, id).await;
            }
            ENTITY_RELAY_LISTENER => {
                self.hub.remove_forward_listener(id).await;
                self.send_apply_ok(revision, ENTITY_RELAY_LISTENER, id)
                    .await;
            }
            ENTITY_TUNNEL_ROUTE => {
                self.hub.remove_route_reverse(id).await;
                let old = self.routes.write().unwrap().remove(&id);
                if let Some(r) = old {
                    r.retire_all().await;
                }
                self.send_apply_ok(revision, ENTITY_TUNNEL_ROUTE, id).await;
            }
            ENTITY_REVERSE_DIAL => {
                let old = self.reverse_dialers.lock().await.remove(&id);
                if let Some(d) = old {
                    d.stop_immediately().await;
                }
                self.send_apply_ok(revision, ENTITY_REVERSE_DIAL, id).await;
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

    async fn apply_node_relay_locked(
        &self,
        revision: u64,
        spec: NodeRelaySpec,
        cancel: &CancellationToken,
    ) {
        let id = spec.id;
        match self
            .hub
            .apply_node_relay(Some(spec), self.make_route_lookup(), cancel.clone())
            .await
        {
            Ok(()) => {
                self.send_apply_ok(revision, ENTITY_NODE_RELAY, id).await;
            }
            Err(e) => {
                warn!(node_relay_id = id, error = %e, "node shared relay bind failed");
                self.send_apply_err(revision, ENTITY_NODE_RELAY, id, format!("bind_error: {e}"))
                    .await;
            }
        }
    }

    async fn apply_listener_locked(
        &self,
        revision: u64,
        spec: RelayListenerSpec,
        cancel: &CancellationToken,
    ) {
        let id = spec.id;
        let is_shared = spec.use_shared_relay;
        match self
            .hub
            .upsert_forward_listener(spec, self.make_route_lookup(), cancel.clone())
            .await
        {
            Ok(()) => {
                self.send_apply_ok(revision, ENTITY_RELAY_LISTENER, id)
                    .await;
            }
            Err(e) => {
                warn!(listener_id = id, shared = is_shared, error = %e, "relay listener apply failed");
                let reason = if is_shared {
                    format!("{e}")
                } else {
                    format!("bind_error: {e}")
                };
                self.send_apply_err(revision, ENTITY_RELAY_LISTENER, id, reason)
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
            self.hub.remove_route_reverse(id).await;
            let old = self.routes.write().unwrap().remove(&id);
            if let Some(r) = old {
                r.retire_all().await;
            }
            self.send_apply_ok(revision, ENTITY_TUNNEL_ROUTE, id).await;
            return;
        }
        let tunnel_id = spec.tunnel_id;
        let reverse_listen = spec.reverse_listen.clone();
        let existing = self.routes.read().unwrap().get(&id).cloned();
        let route = if let Some(route) = existing {
            route.update(spec).await;
            route
        } else {
            let route = Arc::new(RouteHandle::new(
                self.client_id.clone(),
                spec,
                cancel.clone(),
            ));
            self.routes.write().unwrap().insert(id, route.clone());
            route
        };

        // 独立对账 reverse_listen（幂等更新不误重绑；独享口 bind 失败上报 bind_error）
        let is_shared = reverse_listen
            .as_ref()
            .map(|r| r.use_shared_relay)
            .unwrap_or(false);
        match self
            .hub
            .sync_route_reverse(
                id,
                tunnel_id,
                reverse_listen.as_ref(),
                route,
                self.make_route_lookup(),
                cancel.clone(),
            )
            .await
        {
            Ok(()) => {
                self.send_apply_ok(revision, ENTITY_TUNNEL_ROUTE, id).await;
            }
            Err(e) => {
                warn!(route_id = id, shared = is_shared, error = %e, "route reverse listener bind failed");
                let reason = if is_shared {
                    format!("{e}")
                } else {
                    format!("bind_error: {e}")
                };
                self.send_apply_err(revision, ENTITY_TUNNEL_ROUTE, id, reason)
                    .await;
            }
        }
    }

    async fn apply_reverse_dial_locked(
        &self,
        revision: u64,
        spec: ReverseDialSpec,
        cancel: &CancellationToken,
    ) {
        let id = spec.id;
        if !spec.enabled || spec.upstreams.is_empty() {
            let old = self.reverse_dialers.lock().await.remove(&id);
            if let Some(d) = old {
                d.stop_immediately().await;
            }
            self.send_apply_ok(revision, ENTITY_REVERSE_DIAL, id).await;
            return;
        }
        let existing = self.reverse_dialers.lock().await.get(&id).cloned();
        if let Some(handle) = existing {
            if handle.tunnel_id == spec.tunnel_id {
                handle.update(spec).await;
            } else {
                handle.stop_immediately().await;
                let fresh = ReverseDialHandle::start(
                    self.client_id.clone(),
                    spec,
                    self.make_route_lookup(),
                    cancel.clone(),
                )
                .await;
                self.reverse_dialers.lock().await.insert(id, fresh);
            }
        } else {
            let fresh = ReverseDialHandle::start(
                self.client_id.clone(),
                spec,
                self.make_route_lookup(),
                cancel.clone(),
            )
            .await;
            self.reverse_dialers.lock().await.insert(id, fresh);
        }
        self.send_apply_ok(revision, ENTITY_REVERSE_DIAL, id).await;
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
        // 若仅 preferred_exit_node_ids 变化，原地原子热更新优先出口而不中断存量 TCP/UDP 连接；
        // 若规则其余字段变化（含限速/目标/端口），先经退出闩锁等待旧监听器释放端口后重建。
        {
            let mut g = self.forwards.lock().await;
            if let Some(existing) = g.get_mut(&id) {
                if existing.spec == spec {
                    drop(g);
                    self.send_apply_ok(revision, ENTITY_TUNNEL_FORWARD, id)
                        .await;
                    return;
                }
                if is_only_preferred_exits_changed(&existing.spec, &spec) {
                    existing.update_preferred_exits(spec.preferred_exit_node_ids);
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

fn is_only_preferred_exits_changed(old: &TunnelForwardSpec, new: &TunnelForwardSpec) -> bool {
    if old == new {
        return false;
    }
    let mut normalized = new.clone();
    normalized.preferred_exit_node_ids = old.preferred_exit_node_ids.clone();
    *old == normalized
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
                    use_shared_relay: false,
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
                        connect_mode: rh_protocol::PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    }],
                    reverse_listen: None,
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
                    preferred_exit_node_ids: Vec::new(),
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
                preferred_exit_node_ids: Vec::new(),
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

    #[tokio::test]
    async fn shared_relay_multiplexes_forward_and_reverse_make_before_break_and_probe() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let echo_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_ln.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = echo_ln.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 256];
                    while let Ok(n) = s.read(&mut buf).await {
                        if n == 0 || s.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let shutdown = CancellationToken::new();
        // 三个客户端：rt_hub（开启单共享口，同时当 T1 正向出口 + T2 反向入口）、rt_fwd_entry（T1 入口）、rt_rev_exit（T2 无监听 NAT 出口）
        let rt_hub = TunnelRuntime::new("hub-c".into(), shutdown.clone());
        let rt_fwd_entry = TunnelRuntime::new("fwd-entry-c".into(), shutdown.clone());
        let rt_rev_exit = TunnelRuntime::new("rev-exit-c".into(), shutdown.clone());

        let shared_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let fwd_t1_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let fwd_t2_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        let sec_t1 = "1".repeat(64);
        let sec_t2_v1 = "2".repeat(64);
        let sec_t2_v2 = "3".repeat(64);

        // 1. rt_hub 启用单共享中继口（TLS :shared_port）
        rt_hub
            .upsert_node_relay(
                1,
                NodeRelaySpec {
                    id: rh_protocol::NODE_RELAY_ENTITY_ID,
                    enabled: true,
                    listen_addr: "127.0.0.1".into(),
                    listen_port: shared_port,
                    transport: TunnelTransport::Tls,
                },
            )
            .await;

        // 2. T1 正向隧道复用 rt_hub 共享口
        rt_hub
            .upsert_listener(
                1,
                RelayListenerSpec {
                    id: 101,
                    tunnel_id: 10,
                    role: TunnelNodeRole::Exit,
                    enabled: true,
                    listen_addr: "127.0.0.1".into(),
                    listen_port: 0,
                    transport: TunnelTransport::Tls,
                    auth_secret: sec_t1.clone(),
                    auth_secret_old: String::new(),
                    allow_private_targets: true,
                    next_route_id: None,
                    use_shared_relay: true,
                },
            )
            .await;
        rt_fwd_entry
            .apply_sync(
                1,
                vec![],
                vec![TunnelRouteSpec {
                    id: 160,
                    tunnel_id: 10,
                    enabled: true,
                    strategy: RouteStrategy::Fifo,
                    fail_timeout_s: 60,
                    max_fails: 1,
                    retries: 0,
                    use_compression: false,
                    bandwidth_limit: None,
                    peers: vec![PeerTarget {
                        node_id: 101,
                        addr: format!("127.0.0.1:{shared_port}"),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec_t1.clone(),
                        pool_carriers: 1,
                        connect_mode: rh_protocol::PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    }],
                    reverse_listen: None,
                }],
                vec![TunnelForwardSpec {
                    id: 1001,
                    tunnel_id: 10,
                    route_id: 160,
                    name: "t1-fwd".into(),
                    enabled: true,
                    protocol: ForwardProto::Tcp,
                    bind_addr: "127.0.0.1".into(),
                    bind_port: fwd_t1_port,
                    remote_addrs: vec![echo_addr.to_string()],
                    target_strategy: RouteStrategy::Fifo,
                    proxy_proto_in: ProxyProto::None,
                    proxy_proto_out: ProxyProto::None,
                    bandwidth_limit: None,
                    max_conns: 0,
                    preferred_exit_node_ids: Vec::new(),
                }],
            )
            .await;

        // 3. T2 反向隧道也复用同一个 rt_hub 共享口（rt_hub 为入口监听方，rt_rev_exit 为无监听 NAT 出口）
        let t2_route_v1 = TunnelRouteSpec {
            id: 320,
            tunnel_id: 20,
            enabled: true,
            strategy: RouteStrategy::Fifo,
            fail_timeout_s: 60,
            max_fails: 1,
            retries: 0,
            use_compression: false,
            bandwidth_limit: None,
            peers: vec![PeerTarget {
                node_id: 202,
                addr: String::new(),
                transport: TunnelTransport::Tls,
                auth_secret: sec_t2_v1.clone(),
                pool_carriers: 2,
                connect_mode: rh_protocol::PeerLinkMode::Reverse,
                auth_secret_old: String::new(),
                peer_client_id: "rev-exit-c".into(),
            }],
            reverse_listen: Some(rh_protocol::ReverseListenConfig {
                use_shared_relay: true,
                listen_addr: String::new(),
                listen_port: 0,
                transport: TunnelTransport::Tls,
            }),
        };
        rt_hub.upsert_route(1, t2_route_v1.clone()).await;
        rt_hub
            .upsert_forward(
                1,
                TunnelForwardSpec {
                    id: 2001,
                    tunnel_id: 20,
                    route_id: 320,
                    name: "t2-rev-fwd".into(),
                    enabled: true,
                    protocol: ForwardProto::Tcp,
                    bind_addr: "127.0.0.1".into(),
                    bind_port: fwd_t2_port,
                    remote_addrs: vec![echo_addr.to_string()],
                    target_strategy: RouteStrategy::Fifo,
                    proxy_proto_in: ProxyProto::None,
                    proxy_proto_out: ProxyProto::None,
                    bandwidth_limit: None,
                    max_conns: 0,
                    preferred_exit_node_ids: Vec::new(),
                },
            )
            .await;

        // 未连入反向出口前，probe_peers 应明确报 ok=false
        let route_t2 = rt_hub.lookup_route_by_tunnel(20).await.unwrap();
        let pre_probe = route_t2.probe_peers(Duration::from_secs(2)).await;
        assert_eq!(pre_probe.len(), 1);
        assert!(!pre_probe[0].ok);
        assert_eq!(pre_probe[0].addr, "reverse:rev-exit-c");

        // 启动 NAT 出口反向拨号器
        rt_rev_exit
            .upsert_reverse_dial(
                1,
                ReverseDialSpec {
                    id: 202,
                    tunnel_id: 20,
                    role: TunnelNodeRole::Exit,
                    enabled: true,
                    allow_private_targets: true,
                    next_route_id: None,
                    upstreams: vec![PeerTarget {
                        node_id: 201,
                        addr: format!("127.0.0.1:{shared_port}"),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec_t2_v1.clone(),
                        pool_carriers: 2,
                        connect_mode: rh_protocol::PeerLinkMode::Reverse,
                        auth_secret_old: String::new(),
                        peer_client_id: "hub-c".into(),
                    }],
                },
            )
            .await;

        // 等待反向载体注册完成并验证 probe_peers 实测 1-RTT
        let mut probed_ok = false;
        for _ in 0..40 {
            let res = route_t2.probe_peers(Duration::from_secs(2)).await;
            if res.len() == 1 && res[0].ok && res[0].rtt_ms.is_some() {
                assert_eq!(res[0].addr, "reverse:rev-exit-c");
                probed_ok = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            probed_ok,
            "reverse peer should register and pass 1-RTT probe"
        );
        // lookup_exit_by_tunnel 须能查到反向出口供分段诊断使用
        assert_eq!(
            rt_rev_exit.lookup_exit_by_tunnel(20).await,
            Some((202, true))
        );

        // 4. 在同一共享口上同时跑通 T1（正向）与 T2（反向）长连接
        let mut s_t1 = TcpStream::connect(format!("127.0.0.1:{fwd_t1_port}"))
            .await
            .unwrap();
        s_t1.write_all(b"t1-hello").await.unwrap();
        let mut b1 = [0u8; 8];
        s_t1.read_exact(&mut b1).await.unwrap();
        assert_eq!(&b1, b"t1-hello");

        let mut s_t2_long = TcpStream::connect(format!("127.0.0.1:{fwd_t2_port}"))
            .await
            .unwrap();
        s_t2_long.write_all(b"t2-long1").await.unwrap();
        let mut b2 = [0u8; 8];
        s_t2_long.read_exact(&mut b2).await.unwrap();
        assert_eq!(&b2, b"t2-long1");

        // 5. Make-Before-Break 双密钥轮换：Phase 1 上游原地更新双密钥 → Phase 2 下游切新密钥 → 存量长连接零中断
        let mut t2_route_v2_grace = t2_route_v1.clone();
        t2_route_v2_grace.peers[0].auth_secret = sec_t2_v2.clone();
        t2_route_v2_grace.peers[0].auth_secret_old = sec_t2_v1.clone();
        rt_hub.upsert_route(2, t2_route_v2_grace).await;

        rt_rev_exit
            .upsert_reverse_dial(
                2,
                ReverseDialSpec {
                    id: 202,
                    tunnel_id: 20,
                    role: TunnelNodeRole::Exit,
                    enabled: true,
                    allow_private_targets: true,
                    next_route_id: None,
                    upstreams: vec![PeerTarget {
                        node_id: 201,
                        addr: format!("127.0.0.1:{shared_port}"),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec_t2_v2.clone(),
                        pool_carriers: 2,
                        connect_mode: rh_protocol::PeerLinkMode::Reverse,
                        auth_secret_old: String::new(),
                        peer_client_id: "hub-c".into(),
                    }],
                },
            )
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        // 轮换后：存量长连接仍零中断继续收发，且新建连接使用新密钥载体成功收发
        s_t2_long.write_all(b"t2-long2").await.unwrap();
        s_t2_long.read_exact(&mut b2).await.unwrap();
        assert_eq!(&b2, b"t2-long2");

        // 清空旧密钥后新连接依然通
        let mut t2_route_v2_clean = t2_route_v1;
        t2_route_v2_clean.peers[0].auth_secret = sec_t2_v2;
        t2_route_v2_clean.peers[0].auth_secret_old = String::new();
        rt_hub.upsert_route(3, t2_route_v2_clean).await;
        let mut s_t2_new = TcpStream::connect(format!("127.0.0.1:{fwd_t2_port}"))
            .await
            .unwrap();
        s_t2_new.write_all(b"t2-after").await.unwrap();
        s_t2_new.read_exact(&mut b2).await.unwrap();
        assert_eq!(&b2, b"t2-after");

        // 6. 删除 T1 正向监听器（单绑定取消）：T1 存量长连接应立刻被切断，而同共享口的 T2 存量长连接零影响！
        rt_hub
            .remove_entity_sync(4, ENTITY_RELAY_LISTENER, 101)
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = s_t1.write_all(b"dead").await;
        let mut tmp = [0u8; 4];
        let t1_closed = tokio::time::timeout(Duration::from_secs(2), s_t1.read_exact(&mut tmp))
            .await
            .map(|r| r.is_err())
            .unwrap_or(false);
        assert!(t1_closed, "删除共享口单条正向隧道必须立刻终止其存量载体");

        // T2 存量长连接仍然健康收发
        s_t2_long.write_all(b"t2-alive").await.unwrap();
        s_t2_long.read_exact(&mut b2).await.unwrap();
        assert_eq!(&b2, b"t2-alive");

        rt_fwd_entry.teardown_all("done").await;
        rt_rev_exit.teardown_all("done").await;
        rt_hub.teardown_all("done").await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn apply_sync_releases_old_route_and_forward_ports_before_rebinding_node_relay() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let shutdown = CancellationToken::new();
        let rt = TunnelRuntime::new("swap-c".into(), shutdown.clone());
        let (tx, mut rx) = mpsc::channel(32);
        let _ = rt.attach_control_tx(tx).await;

        let p_a = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let p_b = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        // 初始：独享反向 route 占 p_a，node_relay 占 p_b
        rt.apply_sync_full(
            1,
            Some(NodeRelaySpec {
                id: rh_protocol::NODE_RELAY_ENTITY_ID,
                enabled: true,
                listen_addr: "127.0.0.1".into(),
                listen_port: p_b,
                transport: TunnelTransport::Tls,
            }),
            vec![],
            vec![TunnelRouteSpec {
                id: 16,
                tunnel_id: 1,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 2,
                    addr: String::new(),
                    transport: TunnelTransport::Tls,
                    auth_secret: "a".repeat(64),
                    pool_carriers: 1,
                    connect_mode: rh_protocol::PeerLinkMode::Reverse,
                    auth_secret_old: String::new(),
                    peer_client_id: "exit-1".into(),
                }],
                reverse_listen: Some(rh_protocol::ReverseListenConfig {
                    use_shared_relay: false,
                    listen_addr: "127.0.0.1".into(),
                    listen_port: p_a,
                    transport: TunnelTransport::Tls,
                }),
            }],
            vec![],
            vec![],
        )
        .await;
        while rx.try_recv().is_ok() {}

        // 离线交换端口：node_relay 接管 p_a，独享反向 route 改占 p_b -> 必须全部 ApplyResult ok=true（零 EADDRINUSE）
        rt.apply_sync_full(
            2,
            Some(NodeRelaySpec {
                id: rh_protocol::NODE_RELAY_ENTITY_ID,
                enabled: true,
                listen_addr: "127.0.0.1".into(),
                listen_port: p_a,
                transport: TunnelTransport::Tls,
            }),
            vec![],
            vec![TunnelRouteSpec {
                id: 16,
                tunnel_id: 1,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 2,
                    addr: String::new(),
                    transport: TunnelTransport::Tls,
                    auth_secret: "a".repeat(64),
                    pool_carriers: 1,
                    connect_mode: rh_protocol::PeerLinkMode::Reverse,
                    auth_secret_old: String::new(),
                    peer_client_id: "exit-1".into(),
                }],
                reverse_listen: Some(rh_protocol::ReverseListenConfig {
                    use_shared_relay: false,
                    listen_addr: "127.0.0.1".into(),
                    listen_port: p_b,
                    transport: TunnelTransport::Tls,
                }),
            }],
            vec![],
            vec![],
        )
        .await;

        let mut ok_count = 0usize;
        while let Ok(raw) = rx.try_recv() {
            let mut b = bytes::BytesMut::from(raw.as_ref());
            if let Ok(Some((FrameType::APPLY_RESULT, payload))) = frame::decode_frame(&mut b) {
                if let Ok(ClientMessage::ApplyResult(r)) = serde_json::from_slice(&payload) {
                    assert!(r.ok, "port swap in apply_sync must succeed: {r:?}");
                    ok_count += 1;
                }
            }
        }
        assert!(
            ok_count >= 2,
            "expected apply_result for node_relay and route"
        );

        rt.teardown_all("done").await;
        shutdown.cancel();
    }

    #[tokio::test]
    async fn forward_hot_update_preferred_exits_keeps_existing_conn_alive_and_switches_new_conns() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let shutdown = CancellationToken::new();
        let sec = "7".repeat(64);

        // 启动两个模拟出口：每个出口收到 TCP 业务流后持续将读到的字节前拼 "1:" 或 "2:" 回写，支持长连接验证
        async fn spawn_prefix_echo_exit(
            tunnel_id: u64,
            sec: String,
            prefix: u8,
            cancel: CancellationToken,
        ) -> u16 {
            let srv_cfg = rh_transport::ServerTransportConfig {
                protocol: rh_transport::Protocol::Tcp,
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                multiplex: true,
                tls: rh_transport::TlsServerOptions::default(),
                alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
            };
            let mut ln =
                rh_transport::listen(&srv_cfg, Arc::new(std::sync::atomic::AtomicUsize::new(32)))
                    .await
                    .unwrap();
            let port = ln.local_addr.port();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        res = ln.accept() => {
                            let Ok(inc) = res else { break };
                            let s = sec.clone();
                            let c = cancel.child_token();
                            tokio::spawn(async move {
                                let Ok(mut ctrl) = inc.mux.accept().await else { return };
                                if crate::tunnel::auth::server_handshake(
                                    &mut ctrl, tunnel_id, TunnelTransport::Tcp, &s, "", None
                                ).await.is_err() { return; }
                                tokio::spawn(crate::tunnel::auth::run_server_keepalive(ctrl, c.clone()));
                                loop {
                                    tokio::select! {
                                        _ = c.cancelled() => break,
                                        st = inc.mux.accept() => {
                                            let Ok(mut st) = st else { break };
                                            tokio::spawn(async move {
                                                let mut buf = bytes::BytesMut::with_capacity(256);
                                                let Ok((FrameType::PEER_OPEN_STREAM, _)) = frame::read_frame(&mut st, &mut buf).await else { return };
                                                if !buf.is_empty() {
                                                    let mut out = Vec::with_capacity(buf.len() + 1);
                                                    out.push(prefix);
                                                    out.extend_from_slice(&buf);
                                                    buf.clear();
                                                    if st.write_all(&out).await.is_err() || st.flush().await.is_err() {
                                                        return;
                                                    }
                                                }
                                                let mut rbuf = [0u8; 64];
                                                while let Ok(n) = st.read(&mut rbuf).await {
                                                    if n == 0 { break; }
                                                    let mut out = Vec::with_capacity(n + 1);
                                                    out.push(prefix);
                                                    out.extend_from_slice(&rbuf[..n]);
                                                    if st.write_all(&out).await.is_err() || st.flush().await.is_err() {
                                                        break;
                                                    }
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
            port
        }

        let ex1_port = spawn_prefix_echo_exit(66, sec.clone(), b'1', shutdown.clone()).await;
        let ex2_port = spawn_prefix_echo_exit(66, sec.clone(), b'2', shutdown.clone()).await;
        let fwd_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        let (tx, mut rx) = mpsc::channel(32);
        let rt = TunnelRuntime::new("entry-hot".into(), shutdown.clone());
        let _ = rt.attach_control_tx(tx).await;
        let base_fwd = TunnelForwardSpec {
            id: 6601,
            tunnel_id: 66,
            route_id: 660,
            name: "hot-pref".into(),
            enabled: true,
            protocol: ForwardProto::Tcp,
            bind_addr: "127.0.0.1".into(),
            bind_port: fwd_port,
            remote_addrs: vec!["1.1.1.1:443".into()],
            target_strategy: RouteStrategy::Fifo,
            proxy_proto_in: ProxyProto::None,
            proxy_proto_out: ProxyProto::None,
            bandwidth_limit: None,
            max_conns: 0,
            preferred_exit_node_ids: vec![601],
        };
        rt.apply_sync_full(
            1,
            None,
            vec![],
            vec![TunnelRouteSpec {
                id: 660,
                tunnel_id: 66,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 1,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![
                    PeerTarget {
                        node_id: 601,
                        addr: format!("127.0.0.1:{ex1_port}"),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec.clone(),
                        pool_carriers: 1,
                        connect_mode: rh_protocol::PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                    PeerTarget {
                        node_id: 602,
                        addr: format!("127.0.0.1:{ex2_port}"),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec,
                        pool_carriers: 1,
                        connect_mode: rh_protocol::PeerLinkMode::Forward,
                        auth_secret_old: String::new(),
                        peer_client_id: String::new(),
                    },
                ],
                reverse_listen: None,
            }],
            vec![],
            vec![base_fwd.clone()],
        )
        .await;
        while rx.try_recv().is_ok() {}

        // 1. 建立存量长连接 conn1，应命中首选出口 601（前缀 '1'）
        let mut conn1 = TcpStream::connect(format!("127.0.0.1:{fwd_port}"))
            .await
            .unwrap();
        conn1.write_all(b"aa").await.unwrap();
        let mut buf = [0u8; 3];
        conn1.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"1aa");

        // 2. 热更新仅修改 preferred_exit_node_ids 为 [602]
        let mut upd_fwd = base_fwd;
        upd_fwd.preferred_exit_node_ids = vec![602];
        rt.upsert_forward(2, upd_fwd).await;
        let apply_raw = rx.recv().await.unwrap();
        let mut ab = bytes::BytesMut::from(apply_raw.as_ref());
        let (aty, apayload) = frame::decode_frame(&mut ab).unwrap().unwrap();
        assert_eq!(aty, FrameType::APPLY_RESULT);
        match serde_json::from_slice::<ClientMessage>(&apayload).unwrap() {
            ClientMessage::ApplyResult(r) => assert!(r.ok, "热更新 preferred_exits 应成功: {r:?}"),
            other => panic!("unexpected msg: {other:?}"),
        }

        // 3. 验证存量长连接 conn1 毫发无损，仍继续走出口 601
        conn1.write_all(b"bb").await.unwrap();
        conn1.read_exact(&mut buf).await.unwrap();
        assert_eq!(
            &buf, b"1bb",
            "仅修改 preferred_exit_node_ids 不得中断存量连接"
        );

        // 4. 验证新建连接 conn2 立即切换至新优先出口 602（前缀 '2'）
        let mut conn2 = TcpStream::connect(format!("127.0.0.1:{fwd_port}"))
            .await
            .unwrap();
        conn2.write_all(b"cc").await.unwrap();
        conn2.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"2cc", "热更新后的新建连接应立即走新优先出口 602");

        drop(conn1);
        drop(conn2);
        rt.teardown_all("done").await;
        shutdown.cancel();
    }
}
