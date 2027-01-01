//! Direct Tunnel（客户端直连中转隧道）服务端控制面编排内核。
//!
//! 职责：
//! - 全局唯一锁序：`tunnel_locks(升序) -> port_alloc_lock -> client serial_locks(字典升序) -> db_tx`；
//! - 拓扑与安全校验：DAG 无环、跳数 ≤ 8、客户端存在性、`resolve_dial_addr`、私网出站双保险交集、带宽校验；
//! - 跨表双向端口分配与冲突校验：`direct_tunnel_forwards` + `direct_tunnel_nodes` + `visitors`；
//! - 两阶段下游优先推送（仅向具备 `"direct_tunnel"` capability 的会话下发）；
//! - `on_apply_result` 多节点最差状态聚合（`bind_error > error > pending > running`）；
//! - 零中断双密钥轮换 + 60s 条件清理（`WHERE id=?1 AND auth_version=?2`）；
//! - 流量增量属主校验、内存聚合 + 15s 饱和落库、`reset_epoch` 防脏写、Prometheus 指标暴露；
//! - `TUNNEL_DIAGNOSE` 限频与分段探测协调。

use crate::config::CONTROL_SEND_TIMEOUT;
use crate::db::{
    ClientRow, DirectTunnelForwardRow, DirectTunnelNodeRow, DirectTunnelRow, NewDirectTunnel,
    NewDirectTunnelForward, NewDirectTunnelNode, OccupiedPort,
};
use crate::session::Session;
use crate::state::AppState;
use rh_core::net::{bind_conflicts, parse_bind_ip, PortRangeSet};
use rh_core::BandwidthQuantity;
use rh_protocol::message::{
    ApplyResult, ProxyProto, ServerMessage, ServiceRemove, ServiceUpdate, SyncEntity,
};
use rh_protocol::{
    ForwardProto, NodeRelaySpec, PeerLinkMode, PeerTarget, ProbeHopResult, RelayListenerSpec,
    ReverseDialSpec, ReverseListenConfig, RouteStrategy, TunnelDiagnose, TunnelForwardSpec,
    TunnelNodeRole, TunnelProbeReport, TunnelRouteSpec, TunnelTrafficReport, TunnelTransport,
    CAPABILITY_REVERSE_SHARED_RELAY, DEFAULT_HOP_TTL, ENTITY_NODE_RELAY, ENTITY_RELAY_LISTENER,
    ENTITY_REVERSE_DIAL, ENTITY_TUNNEL_FORWARD, ENTITY_TUNNEL_ROUTE, NODE_RELAY_ENTITY_ID,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, Mutex, OwnedMutexGuard, RwLock};
use tracing::{debug, info, warn};

/// 单帧流量上报条目硬上限（与客户端分片对齐）。
pub const MAX_TRAFFIC_ITEMS_PER_REPORT: usize = 1024;
/// 流量聚合批量落库周期（15s）。
const TRAFFIC_FLUSH_INTERVAL: Duration = Duration::from_secs(15);
/// 两阶段下发等待下游 `ApplyResult` 上限（不阻塞整体推进，离线/超时走异步收敛）。
const PHASE1_WAIT_TIMEOUT: Duration = Duration::from_secs(3);
/// 密钥轮换旧密钥宽限期（60s）。
const SECRET_ROTATE_GRACE: Duration = Duration::from_secs(60);
/// 分段诊断收集各节点回报上限。
const DIAGNOSE_WAIT_TIMEOUT: Duration = Duration::from_secs(6);

/// 按 `(tunnel_id, hop_index)` 构造全局唯一且稳定的 `route_id`。
/// `hop_index` 严格在 `0..8` 内，移位编码单射且可读。
#[inline]
pub fn route_id_for(tunnel_id: i64, hop_index: i64) -> u64 {
    ((tunnel_id.max(0) as u64) << 4) | ((hop_index.max(0) as u64) & 0x0f)
}

#[derive(Debug, Clone)]
struct NodeApplyStatus {
    status: String,
    message: String,
    revision: u64,
}

#[derive(Debug, Clone)]
struct TrafficPending {
    delta_in: u64,
    delta_out: u64,
    epoch: u64,
}

type RolloutWaiterMap = HashMap<(String, u64, String), Vec<oneshot::Sender<Result<(), String>>>>;

/// 服务端直连隧道运行态容器（挂在 `AppState.direct_tunnels`）。
pub struct DirectTunnelState {
    /// 按 `tunnel_id` 分片的隧道级互斥锁（须按升序获取）。
    tunnel_locks: dashmap::DashMap<i64, Arc<Mutex<()>>>,
    /// 全局跨表端口分配与冲突校验锁（严格位于 `tunnel_locks` 之后、`client serial_locks` 之前）。
    port_alloc_lock: Arc<Mutex<()>>,
    /// 多节点应用状态缓存：`(entity_type, entity_id, client_id) -> status`。
    node_statuses: RwLock<HashMap<(String, u64, String), NodeApplyStatus>>,
    /// 两阶段下发等待者：`(entity_type, entity_id, client_id) -> waiters`。
    rollout_waiters: Mutex<RolloutWaiterMap>,
    /// 待落库的流量增量缓冲（`forward_id -> pending`）。
    traffic_buffer: Mutex<HashMap<i64, TrafficPending>>,
    /// 流量归零代次（`forward_id -> epoch`，防 `reset-traffic` 后在途增量回灌）。
    reset_epochs: Mutex<HashMap<i64, u64>>,
    /// 串行化 `flush_traffic_to_db` 与 `reset_forward_traffic` 的 DB 读写，彻底消除 epoch TOCTOU 回灌窗口。
    traffic_db_lock: Mutex<()>,
    /// 实时活跃连接数镜像（键为 `(forward_id, entry_client_id)`，值为 `(tunnel_id, active_conns)`，多入口汇总求和）。
    active_conns_live: dashmap::DashMap<(i64, String), (i64, u32)>,
    /// 分段诊断等待者：`(request_id, client_id) -> sender`。
    probe_waiters: Mutex<HashMap<(u64, String), oneshot::Sender<TunnelProbeReport>>>,
    /// 分段诊断请求号发号器。
    next_diagnose_id: std::sync::atomic::AtomicU64,
    /// 诊断接口按隧道限频（每隧道 10 次/分钟）。
    diagnose_limiter: governor::DefaultKeyedRateLimiter<i64>,
}

impl DirectTunnelState {
    pub fn new() -> Self {
        Self {
            tunnel_locks: dashmap::DashMap::new(),
            port_alloc_lock: Arc::new(Mutex::new(())),
            node_statuses: RwLock::new(HashMap::new()),
            rollout_waiters: Mutex::new(HashMap::new()),
            traffic_buffer: Mutex::new(HashMap::new()),
            reset_epochs: Mutex::new(HashMap::new()),
            traffic_db_lock: Mutex::new(()),
            active_conns_live: dashmap::DashMap::new(),
            probe_waiters: Mutex::new(HashMap::new()),
            next_diagnose_id: std::sync::atomic::AtomicU64::new(1),
            diagnose_limiter: governor::RateLimiter::keyed(governor::Quota::per_minute(
                std::num::NonZeroU32::new(10).unwrap(),
            )),
        }
    }

    /// 按 `tunnel_id` 严格升序加锁（去重防自锁）。
    pub async fn lock_tunnels(&self, ids: &[i64]) -> Vec<OwnedMutexGuard<()>> {
        let sorted: BTreeSet<i64> = ids.iter().copied().collect();
        let mut guards = Vec::with_capacity(sorted.len());
        for id in sorted {
            let lock = self
                .tunnel_locks
                .entry(id)
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone();
            guards.push(lock.lock_owned().await);
        }
        guards
    }

    /// 获取全局端口分配锁（必须位于 `lock_tunnels` 之后、`lock_clients` 之前）。
    pub async fn lock_port_alloc(&self) -> OwnedMutexGuard<()> {
        self.port_alloc_lock.clone().lock_owned().await
    }

    /// 实时活跃连接数（按规则聚合全部入口节点之和）。
    pub fn live_active_conns(&self, forward_id: i64) -> u32 {
        self.active_conns_live
            .iter()
            .filter(|e| e.key().0 == forward_id)
            .map(|e| e.value().1)
            .fold(0u32, u32::saturating_add)
    }

    /// 单个入口节点上的实时活跃连接数。
    pub fn live_active_conns_for_entry(&self, forward_id: i64, client_id: &str) -> u32 {
        self.active_conns_live
            .get(&(forward_id, client_id.to_string()))
            .map(|e| e.value().1)
            .unwrap_or(0)
    }

    /// 两阶段清零指定转发规则的全部入口活跃连接，并同步刷新 Prometheus gauge 为 0（杜绝 DashMap 分片自锁）。
    pub fn clear_active_conns_for_forward(
        &self,
        metrics: &crate::state::Metrics,
        tunnel_id: i64,
        forward_id: i64,
    ) {
        self.active_conns_live
            .retain(|(fid, _), _| *fid != forward_id);
        metrics.set_direct_forward_active_conns(tunnel_id, forward_id, 0);
    }

    /// 两阶段按条件清理某条转发规则下部分入口节点的活跃连接，退出 `retain` 释放分片锁后再重算并刷新 Prometheus gauge。
    pub fn clear_active_conns_for_forward_clients<F>(
        &self,
        metrics: &crate::state::Metrics,
        tunnel_id: i64,
        forward_id: i64,
        remove_client: F,
    ) where
        F: Fn(&str) -> bool,
    {
        let mut removed = false;
        self.active_conns_live.retain(|(fid, cid), _| {
            if *fid == forward_id && remove_client(cid.as_str()) {
                removed = true;
                false
            } else {
                true
            }
        });
        if removed {
            let total = self.live_active_conns(forward_id);
            metrics.set_direct_forward_active_conns(tunnel_id, forward_id, total);
        }
    }

    /// 两阶段清理指定客户端在所有转发规则上的活跃连接，退出 `retain` 释放分片锁后再按 `(tunnel_id, forward_id)` 刷新 Prometheus gauge。
    pub fn clear_active_conns_for_client(&self, metrics: &crate::state::Metrics, client_id: &str) {
        let mut affected: HashSet<(i64, i64)> = HashSet::new();
        self.active_conns_live.retain(|(fid, cid), (tid, _)| {
            if cid == client_id {
                affected.insert((*tid, *fid));
                false
            } else {
                true
            }
        });
        for (tid, fid) in affected {
            let total = self.live_active_conns(fid);
            metrics.set_direct_forward_active_conns(tid, fid, total);
        }
    }

    /// 叠加内存中尚未落库的流量增量，使管理面实时看到最新流量。
    pub async fn pending_traffic_of(&self, forward_id: i64) -> (u64, u64) {
        let g = self.traffic_buffer.lock().await;
        g.get(&forward_id)
            .map(|p| (p.delta_in, p.delta_out))
            .unwrap_or((0, 0))
    }
}

impl Default for DirectTunnelState {
    fn default() -> Self {
        Self::new()
    }
}

/// 客户端会话下线清理：仅操作无锁 DashMap 与 Prometheus gauge（绝不获取 `tunnel_locks` 或访问 DB，严守锁序），
/// 不改写 `node_statuses`（保持客户端数据面断控不断流语义）。
pub fn on_client_disconnected(state: &AppState, client_id: &str) {
    state
        .direct_tunnels
        .clear_active_conns_for_client(&state.metrics, client_id);
}

/// 按 `client_id` 严格字典序升序获取客户端串行锁（去重防自锁）。
pub async fn lock_clients(state: &AppState, ids: &[String]) -> Vec<OwnedMutexGuard<()>> {
    let sorted: BTreeSet<&str> = ids.iter().map(|s| s.as_str()).collect();
    let mut guards = Vec::with_capacity(sorted.len());
    for cid in sorted {
        let lock = state.serial_lock(cid);
        guards.push(lock.lock_owned().await);
    }
    guards
}

// ---------------- API 请求与视图 DTO（严禁回显 auth_secret / auth_secret_old） ----------------

#[derive(Debug, Clone, Deserialize)]
pub struct TunnelNodeInput {
    pub client_id: String,
    pub role: String,
    #[serde(default)]
    pub hop_index: i64,
    #[serde(default)]
    pub listen_port: u16,
    #[serde(default)]
    pub connect_ip: String,
    #[serde(default)]
    pub protocol: String,
    #[serde(default = "default_strategy")]
    pub strategy: String,
    #[serde(default = "default_priority")]
    pub priority: i64,
    #[serde(default)]
    pub connect_mode: String,
}

fn default_strategy() -> String {
    "fifo".to_string()
}

fn default_priority() -> i64 {
    100
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpsertTunnelReq {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_protocol")]
    pub protocol: String,
    #[serde(default = "default_ip_pref")]
    pub ip_preference: String,
    #[serde(default)]
    pub use_compression: bool,
    #[serde(default)]
    pub allow_private_targets: bool,
    #[serde(default)]
    pub bandwidth_limit: String,
    #[serde(default)]
    pub remark: String,
    pub nodes: Vec<TunnelNodeInput>,
}

fn default_true() -> bool {
    true
}

fn default_protocol() -> String {
    "tls".to_string()
}

fn default_ip_pref() -> String {
    "auto".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpsertForwardReq {
    pub tunnel_id: i64,
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_forward_proto")]
    pub protocol: String,
    #[serde(default)]
    pub listen_ip: String,
    #[serde(default)]
    pub listen_port: u16,
    pub remote_addrs: Vec<String>,
    #[serde(default = "default_strategy")]
    pub target_strategy: String,
    #[serde(default = "default_proxy_proto")]
    pub proxy_proto_in: String,
    #[serde(default = "default_proxy_proto")]
    pub proxy_proto_out: String,
    #[serde(default)]
    pub bandwidth_limit: String,
    #[serde(default)]
    pub max_conns: u32,
    #[serde(default)]
    pub remark: String,
    #[serde(default)]
    pub preferred_exit_client_ids: Vec<String>,
}

fn default_forward_proto() -> String {
    "tcp+udp".to_string()
}

fn default_proxy_proto() -> String {
    "none".to_string()
}

#[derive(Debug, Clone, Serialize)]
pub struct DirectTunnelNodeView {
    pub id: i64,
    pub tunnel_id: i64,
    pub client_id: String,
    pub client_name: String,
    pub client_online: bool,
    pub supports_direct_tunnel: bool,
    pub supports_reverse_shared_relay: bool,
    pub role: String,
    pub hop_index: i64,
    pub listen_port: u16,
    pub port_auto: bool,
    pub connect_ip: String,
    pub protocol: String,
    pub strategy: String,
    pub auth_version: i64,
    pub priority: i64,
    pub connect_mode: String,
    pub resolved_connect_mode: String,
    pub use_shared_relay: bool,
    pub reverse_use_shared_relay: bool,
    pub shared_relay_port: u16,
    pub effective_relay_port: u16,
    pub effective_dial_addr: String,
    pub runtime_status: String,
    pub runtime_message: String,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ForwardEntryStatusView {
    pub client_id: String,
    pub client_name: String,
    pub client_online: bool,
    pub bind_addr: String,
    pub status: String,
    pub message: String,
    pub active_conns: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct DirectTunnelView {
    pub id: i64,
    pub name: String,
    pub enabled: bool,
    pub protocol: String,
    pub ip_preference: String,
    pub use_compression: bool,
    pub allow_private_targets: bool,
    pub bandwidth_limit: String,
    pub runtime_status: String,
    pub runtime_message: String,
    pub remark: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub nodes: Vec<DirectTunnelNodeView>,
    pub forward_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct DirectTunnelForwardView {
    pub id: i64,
    pub tunnel_id: i64,
    pub tunnel_name: String,
    pub name: String,
    pub enabled: bool,
    pub protocol: String,
    pub listen_ip: String,
    pub listen_port: u16,
    pub port_auto: bool,
    pub remote_addrs: Vec<String>,
    pub target_strategy: String,
    pub proxy_proto_in: String,
    pub proxy_proto_out: String,
    pub bandwidth_limit: String,
    pub max_conns: u32,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub active_conns: u32,
    pub runtime_status: String,
    pub runtime_message: String,
    pub entry_statuses: Vec<ForwardEntryStatusView>,
    pub remark: String,
    pub preferred_exit_client_ids: Vec<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiagnoseNodeReport {
    pub node_id: i64,
    pub client_id: String,
    pub client_name: String,
    pub role: String,
    pub hop_index: i64,
    pub status: String,
    pub message: String,
    pub results: Vec<ProbeHopResult>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TunnelDiagnoseResponse {
    pub tunnel_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forward_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forward_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen_port: Option<u16>,
    pub request_id: u64,
    pub target_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_addrs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preferred_exit_node_ids: Vec<u64>,
    pub nodes: Vec<DiagnoseNodeReport>,
}

// ---------------- 视图组装 ----------------

pub async fn list_tunnel_views(state: &Arc<AppState>) -> Result<Vec<DirectTunnelView>, String> {
    let tunnels = state
        .db
        .list_direct_tunnels()
        .await
        .map_err(|e| format!("{e}"))?;
    let all_nodes = state
        .db
        .list_all_direct_tunnel_nodes()
        .await
        .map_err(|e| format!("{e}"))?;
    let all_forwards = state
        .db
        .list_direct_forwards(None)
        .await
        .map_err(|e| format!("{e}"))?;
    let clients = state.db.list_clients().await.map_err(|e| format!("{e}"))?;
    let client_map: HashMap<&str, &ClientRow> =
        clients.iter().map(|c| (c.id.as_str(), c)).collect();
    let tunnel_meta: HashMap<i64, (bool, &str)> = tunnels
        .iter()
        .map(|t| (t.id, (t.enabled, t.ip_preference.as_str())))
        .collect();
    let mut reverse_hops_by_tid: HashMap<i64, HashSet<i64>> = HashMap::new();
    for n in &all_nodes {
        if n.resolved_connect_mode == "reverse" && n.hop_index > 0 {
            reverse_hops_by_tid
                .entry(n.tunnel_id)
                .or_default()
                .insert(n.hop_index - 1);
        }
    }
    let node_status_snap = state.direct_tunnels.node_statuses.read().await;

    let mut nodes_by_tid: HashMap<i64, Vec<DirectTunnelNodeView>> = HashMap::new();
    for n in all_nodes {
        let (t_enabled, ip_pref) = tunnel_meta
            .get(&n.tunnel_id)
            .copied()
            .unwrap_or((false, "auto"));
        let has_rev_down = reverse_hops_by_tid
            .get(&n.tunnel_id)
            .is_some_and(|s| s.contains(&n.hop_index));
        nodes_by_tid
            .entry(n.tunnel_id)
            .or_default()
            .push(build_node_view(
                state,
                t_enabled,
                ip_pref,
                has_rev_down,
                &n,
                &client_map,
                &node_status_snap,
            ));
    }
    drop(node_status_snap);
    let mut fwd_counts: HashMap<i64, usize> = HashMap::new();
    for f in &all_forwards {
        *fwd_counts.entry(f.tunnel_id).or_insert(0) += 1;
    }

    Ok(tunnels
        .into_iter()
        .map(|t| {
            let nodes = nodes_by_tid.remove(&t.id).unwrap_or_default();
            let forward_count = fwd_counts.get(&t.id).copied().unwrap_or(0);
            DirectTunnelView {
                id: t.id,
                name: t.name,
                enabled: t.enabled,
                protocol: t.protocol,
                ip_preference: t.ip_preference,
                use_compression: t.use_compression,
                allow_private_targets: t.allow_private_targets,
                bandwidth_limit: t.bandwidth_limit,
                runtime_status: t.runtime_status,
                runtime_message: t.runtime_message,
                remark: t.remark,
                created_at: t.created_at,
                updated_at: t.updated_at,
                nodes,
                forward_count,
            }
        })
        .collect())
}

pub async fn get_tunnel_view(
    state: &Arc<AppState>,
    id: i64,
) -> Result<Option<DirectTunnelView>, String> {
    let Some(t) = state
        .db
        .get_direct_tunnel(id)
        .await
        .map_err(|e| format!("{e}"))?
    else {
        return Ok(None);
    };
    let nodes = state
        .db
        .list_direct_tunnel_nodes(id)
        .await
        .map_err(|e| format!("{e}"))?;
    let forwards = state
        .db
        .list_direct_forwards(Some(id))
        .await
        .map_err(|e| format!("{e}"))?;
    let clients = state.db.list_clients().await.map_err(|e| format!("{e}"))?;
    let client_map: HashMap<&str, &ClientRow> =
        clients.iter().map(|c| (c.id.as_str(), c)).collect();
    let reverse_hops: HashSet<i64> = nodes
        .iter()
        .filter(|n| n.resolved_connect_mode == "reverse" && n.hop_index > 0)
        .map(|n| n.hop_index - 1)
        .collect();
    let node_status_snap = state.direct_tunnels.node_statuses.read().await;
    let node_views = nodes
        .iter()
        .map(|n| {
            build_node_view(
                state,
                t.enabled,
                &t.ip_preference,
                reverse_hops.contains(&n.hop_index),
                n,
                &client_map,
                &node_status_snap,
            )
        })
        .collect();
    drop(node_status_snap);
    Ok(Some(DirectTunnelView {
        id: t.id,
        name: t.name,
        enabled: t.enabled,
        protocol: t.protocol,
        ip_preference: t.ip_preference,
        use_compression: t.use_compression,
        allow_private_targets: t.allow_private_targets,
        bandwidth_limit: t.bandwidth_limit,
        runtime_status: t.runtime_status,
        runtime_message: t.runtime_message,
        remark: t.remark,
        created_at: t.created_at,
        updated_at: t.updated_at,
        nodes: node_views,
        forward_count: forwards.len(),
    }))
}

/// 批量查询所有客户端共享中继口实时状态（单次读锁，供 `list_clients` 高效组装）。
pub async fn snapshot_client_relay_statuses(
    state: &AppState,
    clients: &[ClientRow],
) -> HashMap<String, (String, String)> {
    let g = state.direct_tunnels.node_statuses.read().await;
    let mut out = HashMap::with_capacity(clients.len());
    for c in clients {
        let val = if !c.relay_enabled || !c.enabled {
            ("stopped".to_string(), String::new())
        } else if state
            .sessions
            .get(&c.id)
            .is_some_and(|s| !s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY))
        {
            (
                "unsupported".to_string(),
                "客户端版本不支持共享中继口/反向建链，请升级 rh-client".to_string(),
            )
        } else {
            match g.get(&(
                ENTITY_NODE_RELAY.to_string(),
                NODE_RELAY_ENTITY_ID,
                c.id.clone(),
            )) {
                Some(v) => (v.status.clone(), v.message.clone()),
                None => ("pending".to_string(), String::new()),
            }
        };
        out.insert(c.id.clone(), val);
    }
    out
}

fn compute_node_runtime_status(
    state: &AppState,
    tunnel_enabled: bool,
    has_reverse_downstream: bool,
    n: &DirectTunnelNodeRow,
    cli: Option<&ClientRow>,
    node_statuses: &HashMap<(String, u64, String), NodeApplyStatus>,
) -> (String, String) {
    if !tunnel_enabled {
        return ("stopped".to_string(), String::new());
    }
    if cli.is_some_and(|c| !c.enabled) {
        return ("error".to_string(), "节点已禁用".to_string());
    }
    let needs_v2 = n.resolved_connect_mode == "reverse"
        || n.use_shared_relay
        || n.reverse_use_shared_relay
        || has_reverse_downstream;
    if needs_v2
        && state
            .sessions
            .get(&n.client_id)
            .is_some_and(|s| !s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY))
    {
        return (
            "error".to_string(),
            "客户端版本不支持反向建链/共享中继口，请升级 rh-client".to_string(),
        );
    }
    let mut keys = Vec::new();
    if n.role == "middle" || n.role == "exit" {
        if n.resolved_connect_mode == "reverse" {
            keys.push((
                ENTITY_REVERSE_DIAL.to_string(),
                n.id as u64,
                n.client_id.clone(),
            ));
        } else {
            keys.push((
                ENTITY_RELAY_LISTENER.to_string(),
                n.id as u64,
                n.client_id.clone(),
            ));
        }
    }
    if n.role == "entry" || n.role == "middle" {
        keys.push((
            ENTITY_TUNNEL_ROUTE.to_string(),
            route_id_for(n.tunnel_id, n.hop_index),
            n.client_id.clone(),
        ));
    }
    if n.use_shared_relay || n.reverse_use_shared_relay {
        keys.push((
            ENTITY_NODE_RELAY.to_string(),
            NODE_RELAY_ENTITY_ID,
            n.client_id.clone(),
        ));
    }
    if keys.is_empty() {
        return ("pending".to_string(), String::new());
    }
    let mut worst_st = "running";
    let mut worst_msg = "";
    for key in keys {
        let (st, msg) = match node_statuses.get(&key) {
            Some(v) => (v.status.as_str(), v.message.as_str()),
            None => ("pending", ""),
        };
        if status_severity(st) > status_severity(worst_st) {
            worst_st = st;
            worst_msg = msg;
        }
    }
    (worst_st.to_string(), worst_msg.to_string())
}

fn build_node_view(
    state: &AppState,
    tunnel_enabled: bool,
    ip_preference: &str,
    has_reverse_downstream: bool,
    n: &DirectTunnelNodeRow,
    client_map: &HashMap<&str, &ClientRow>,
    node_statuses: &HashMap<(String, u64, String), NodeApplyStatus>,
) -> DirectTunnelNodeView {
    let sess = state.sessions.get(&n.client_id);
    let cli = client_map.get(n.client_id.as_str()).copied();
    let (runtime_status, runtime_message) = compute_node_runtime_status(
        state,
        tunnel_enabled,
        has_reverse_downstream,
        n,
        cli,
        node_statuses,
    );
    let is_fwd_listener =
        (n.role == "middle" || n.role == "exit") && n.resolved_connect_mode == "forward";
    let (effective_relay_port, effective_dial_addr) = if is_fwd_listener {
        let p = if n.use_shared_relay {
            cli.map(|c| c.relay_port).unwrap_or(0)
        } else {
            n.listen_port
        };
        let addr = cli
            .and_then(|c| {
                resolve_dial_addr_ex(
                    c,
                    &n.connect_ip,
                    n.listen_port,
                    n.use_shared_relay,
                    ip_preference,
                    state,
                )
            })
            .unwrap_or_default();
        (p, addr)
    } else if has_reverse_downstream {
        let p = if n.reverse_use_shared_relay {
            cli.map(|c| c.relay_port).unwrap_or(0)
        } else {
            n.listen_port
        };
        let addr = cli
            .and_then(|c| {
                resolve_dial_addr_ex(
                    c,
                    &n.connect_ip,
                    n.listen_port,
                    n.reverse_use_shared_relay,
                    ip_preference,
                    state,
                )
            })
            .unwrap_or_default();
        (p, addr)
    } else {
        (0, String::new())
    };
    DirectTunnelNodeView {
        id: n.id,
        tunnel_id: n.tunnel_id,
        client_id: n.client_id.clone(),
        client_name: cli
            .map(|c| c.name.clone())
            .unwrap_or_else(|| n.client_id.clone()),
        client_online: sess.is_some(),
        supports_direct_tunnel: sess
            .as_ref()
            .is_some_and(|s| s.has_capability("direct_tunnel")),
        supports_reverse_shared_relay: sess
            .as_ref()
            .is_some_and(|s| s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY)),
        role: n.role.clone(),
        hop_index: n.hop_index,
        listen_port: n.listen_port,
        port_auto: n.port_auto,
        connect_ip: n.connect_ip.clone(),
        protocol: n.protocol.clone(),
        strategy: n.strategy.clone(),
        auth_version: n.auth_version,
        priority: n.priority,
        connect_mode: n.connect_mode.clone(),
        resolved_connect_mode: n.resolved_connect_mode.clone(),
        use_shared_relay: n.use_shared_relay,
        reverse_use_shared_relay: n.reverse_use_shared_relay,
        shared_relay_port: if n.use_shared_relay || n.reverse_use_shared_relay {
            cli.map(|c| c.relay_port).unwrap_or(0)
        } else {
            0
        },
        effective_relay_port,
        effective_dial_addr,
        runtime_status,
        runtime_message,
        created_at: n.created_at,
        updated_at: n.updated_at,
    }
}

fn build_forward_entry_statuses(
    state: &AppState,
    tunnel_enabled: bool,
    f: &DirectTunnelForwardRow,
    entry_nodes: &[&DirectTunnelNodeRow],
    client_map: &HashMap<&str, &ClientRow>,
    node_statuses: &HashMap<(String, u64, String), NodeApplyStatus>,
) -> Vec<ForwardEntryStatusView> {
    let mut out = Vec::with_capacity(entry_nodes.len());
    for n in entry_nodes {
        let cli = client_map.get(n.client_id.as_str()).copied();
        let client_name = cli
            .map(|c| c.name.clone())
            .unwrap_or_else(|| n.client_id.clone());
        let bind_addr = match cli {
            Some(c) => effective_listen_ip_str(&f.listen_ip, c),
            None => {
                if f.listen_ip.trim().is_empty() {
                    "0.0.0.0".to_string()
                } else {
                    f.listen_ip.trim().to_string()
                }
            }
        };
        let (status, message, active_conns) = if !tunnel_enabled || !f.enabled {
            ("stopped".to_string(), String::new(), 0)
        } else if cli.is_some_and(|c| !c.enabled) {
            ("error".to_string(), "入口节点已禁用".to_string(), 0)
        } else {
            let key = (
                ENTITY_TUNNEL_FORWARD.to_string(),
                f.id as u64,
                n.client_id.clone(),
            );
            let (st, msg) = match node_statuses.get(&key) {
                Some(v) => (v.status.clone(), v.message.clone()),
                None => ("pending".to_string(), String::new()),
            };
            let ac = state
                .direct_tunnels
                .live_active_conns_for_entry(f.id, &n.client_id);
            (st, msg, ac)
        };
        out.push(ForwardEntryStatusView {
            client_id: n.client_id.clone(),
            client_name,
            client_online: state.sessions.get(&n.client_id).is_some(),
            bind_addr,
            status,
            message,
            active_conns,
        });
    }
    out
}

pub async fn list_forward_views(
    state: &Arc<AppState>,
    tunnel_id: Option<i64>,
) -> Result<Vec<DirectTunnelForwardView>, String> {
    let forwards = state
        .db
        .list_direct_forwards(tunnel_id)
        .await
        .map_err(|e| format!("{e}"))?;
    let tunnels = state
        .db
        .list_direct_tunnels()
        .await
        .map_err(|e| format!("{e}"))?;
    let all_nodes = state
        .db
        .list_all_direct_tunnel_nodes()
        .await
        .map_err(|e| format!("{e}"))?;
    let clients = state.db.list_clients().await.map_err(|e| format!("{e}"))?;
    let tmap: HashMap<i64, (String, bool)> = tunnels
        .into_iter()
        .map(|t| (t.id, (t.name, t.enabled)))
        .collect();
    let client_map: HashMap<&str, &ClientRow> =
        clients.iter().map(|c| (c.id.as_str(), c)).collect();
    let mut entries_by_tid: HashMap<i64, Vec<&DirectTunnelNodeRow>> = HashMap::new();
    for n in &all_nodes {
        if n.role == "entry" {
            entries_by_tid.entry(n.tunnel_id).or_default().push(n);
        }
    }
    let node_status_snap = state.direct_tunnels.node_statuses.read().await;
    let mut prepared_entries: Vec<Vec<ForwardEntryStatusView>> = Vec::with_capacity(forwards.len());
    for f in &forwards {
        let tenabled = tmap.get(&f.tunnel_id).map(|(_, e)| *e).unwrap_or(false);
        let entry_nodes = entries_by_tid
            .get(&f.tunnel_id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        prepared_entries.push(build_forward_entry_statuses(
            state,
            tenabled,
            f,
            entry_nodes,
            &client_map,
            &node_status_snap,
        ));
    }
    drop(node_status_snap);

    let mut out = Vec::with_capacity(forwards.len());
    for (f, entry_statuses) in forwards.into_iter().zip(prepared_entries) {
        let (pin, pout) = state.direct_tunnels.pending_traffic_of(f.id).await;
        let (tname, tenabled) = tmap
            .get(&f.tunnel_id)
            .map(|(n, e)| (n.clone(), *e))
            .unwrap_or_else(|| (String::new(), false));
        let active_conns = if tenabled && f.enabled {
            state.direct_tunnels.live_active_conns(f.id)
        } else {
            0
        };
        out.push(DirectTunnelForwardView {
            id: f.id,
            tunnel_id: f.tunnel_id,
            tunnel_name: tname,
            name: f.name,
            enabled: f.enabled,
            protocol: f.protocol,
            listen_ip: f.listen_ip,
            listen_port: f.listen_port,
            port_auto: f.port_auto,
            remote_addrs: f.remote_addrs,
            target_strategy: f.target_strategy,
            proxy_proto_in: f.proxy_proto_in,
            proxy_proto_out: f.proxy_proto_out,
            bandwidth_limit: f.bandwidth_limit,
            max_conns: f.max_conns,
            bytes_in: (f.bytes_in.max(0) as u64).saturating_add(pin),
            bytes_out: (f.bytes_out.max(0) as u64).saturating_add(pout),
            active_conns,
            runtime_status: f.runtime_status,
            runtime_message: f.runtime_message,
            entry_statuses,
            remark: f.remark,
            preferred_exit_client_ids: f.preferred_exit_client_ids,
            created_at: f.created_at,
            updated_at: f.updated_at,
        });
    }
    Ok(out)
}

pub async fn get_forward_view(
    state: &Arc<AppState>,
    id: i64,
) -> Result<Option<DirectTunnelForwardView>, String> {
    let Some(f) = state
        .db
        .get_direct_forward(id)
        .await
        .map_err(|e| format!("{e}"))?
    else {
        return Ok(None);
    };
    let tunnel = state.db.get_direct_tunnel(f.tunnel_id).await.ok().flatten();
    let tname = tunnel.as_ref().map(|t| t.name.clone()).unwrap_or_default();
    let tenabled = tunnel.as_ref().map(|t| t.enabled).unwrap_or(false);
    let tnodes = state
        .db
        .list_direct_tunnel_nodes(f.tunnel_id)
        .await
        .map_err(|e| format!("{e}"))?;
    let clients = state.db.list_clients().await.map_err(|e| format!("{e}"))?;
    let client_map: HashMap<&str, &ClientRow> =
        clients.iter().map(|c| (c.id.as_str(), c)).collect();
    let entry_nodes: Vec<&DirectTunnelNodeRow> =
        tnodes.iter().filter(|n| n.role == "entry").collect();
    let node_status_snap = state.direct_tunnels.node_statuses.read().await;
    let entry_statuses = build_forward_entry_statuses(
        state,
        tenabled,
        &f,
        &entry_nodes,
        &client_map,
        &node_status_snap,
    );
    drop(node_status_snap);
    let (pin, pout) = state.direct_tunnels.pending_traffic_of(f.id).await;
    let active_conns = if tenabled && f.enabled {
        state.direct_tunnels.live_active_conns(f.id)
    } else {
        0
    };
    Ok(Some(DirectTunnelForwardView {
        id: f.id,
        tunnel_id: f.tunnel_id,
        tunnel_name: tname,
        name: f.name,
        enabled: f.enabled,
        protocol: f.protocol,
        listen_ip: f.listen_ip,
        listen_port: f.listen_port,
        port_auto: f.port_auto,
        remote_addrs: f.remote_addrs,
        target_strategy: f.target_strategy,
        proxy_proto_in: f.proxy_proto_in,
        proxy_proto_out: f.proxy_proto_out,
        bandwidth_limit: f.bandwidth_limit,
        max_conns: f.max_conns,
        bytes_in: (f.bytes_in.max(0) as u64).saturating_add(pin),
        bytes_out: (f.bytes_out.max(0) as u64).saturating_add(pout),
        active_conns,
        runtime_status: f.runtime_status,
        runtime_message: f.runtime_message,
        entry_statuses,
        remark: f.remark,
        preferred_exit_client_ids: f.preferred_exit_client_ids,
        created_at: f.created_at,
        updated_at: f.updated_at,
    }))
}

// ---------------- 协议解析与校验原语 ----------------

fn parse_transport(s: &str) -> Option<TunnelTransport> {
    TunnelTransport::parse(s)
}

fn parse_strategy(s: &str) -> Option<RouteStrategy> {
    match s.trim().to_ascii_lowercase().as_str() {
        "" | "fifo" => Some(RouteStrategy::Fifo),
        "round" => Some(RouteStrategy::Round),
        "rand" => Some(RouteStrategy::Rand),
        "best_rtt" => Some(RouteStrategy::BestRtt),
        _ => None,
    }
}

fn parse_forward_proto(s: &str) -> Option<ForwardProto> {
    ForwardProto::parse(s)
}

fn random_alloc_seed() -> u64 {
    let b = uuid::Uuid::new_v4().into_bytes();
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

fn parse_proxy_proto(s: &str) -> Option<ProxyProto> {
    match s.trim().to_ascii_lowercase().as_str() {
        "" | "none" => Some(ProxyProto::None),
        "v1" => Some(ProxyProto::V1),
        "v2" => Some(ProxyProto::V2),
        _ => None,
    }
}

fn transport_l4(proto: &str) -> &'static str {
    if matches!(proto, "quic" | "kcp") {
        "udp"
    } else {
        "tcp"
    }
}

fn effective_node_proto<'a>(tunnel_proto: &'a str, node_proto: &'a str) -> &'a str {
    if node_proto.is_empty() {
        tunnel_proto
    } else {
        node_proto
    }
}

fn effective_listen_ip(override_ip: &str, client: &ClientRow) -> Result<IpAddr, String> {
    let raw = if !override_ip.trim().is_empty() {
        override_ip.trim()
    } else if !client.listen_ip.trim().is_empty() {
        client.listen_ip.trim()
    } else {
        "0.0.0.0"
    };
    parse_bind_ip(raw).ok_or_else(|| format!("监听地址非法: {raw}"))
}

fn effective_listen_ip_str(override_ip: &str, client: &ClientRow) -> String {
    if !override_ip.trim().is_empty() {
        override_ip.trim().to_string()
    } else if !client.listen_ip.trim().is_empty() {
        client.listen_ip.trim().to_string()
    } else {
        "0.0.0.0".to_string()
    }
}

fn effective_relay_listen_ip_str(client: &ClientRow) -> String {
    if !client.relay_listen_ip.trim().is_empty() {
        client.relay_listen_ip.trim().to_string()
    } else if !client.listen_ip.trim().is_empty() {
        client.listen_ip.trim().to_string()
    } else {
        "0.0.0.0".to_string()
    }
}

/// 构造客户端节点级共享中继口下发实体（仅在客户端与共享口均启用且端口 > 0 时返回 `Some`）。
pub fn build_node_relay_spec(client: &ClientRow) -> Option<NodeRelaySpec> {
    if !client.enabled || !client.relay_enabled || client.relay_port == 0 {
        return None;
    }
    Some(NodeRelaySpec {
        id: NODE_RELAY_ENTITY_ID,
        enabled: true,
        listen_addr: effective_relay_listen_ip_str(client),
        listen_port: client.relay_port,
        transport: parse_transport(&client.relay_protocol).unwrap_or(TunnelTransport::Tls),
    })
}

/// 稳定版公网单播 IP 判定（供 `auto` 建链方向推导筛选 `reported_ips`）：
/// 先经 `to_canonical()` 归一化 IPv4-mapped IPv6（防 `::ffff:192.168.1.1` 绕过），再排除私网/保留网段。
pub fn is_public_unicast_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            if o[0] == 0
                || o[0] == 10
                || (o[0] == 100 && (o[1] & 0xc0) == 64)
                || o[0] == 127
                || (o[0] == 169 && o[1] == 254)
                || (o[0] == 172 && (o[1] & 0xf0) == 16)
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                || (o[0] == 192 && o[1] == 168)
                || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
                || o[0] >= 224
            {
                return false;
            }
            true
        }
        IpAddr::V6(v6) => {
            if v6.is_unspecified() || v6.is_loopback() || v6.is_multicast() {
                return false;
            }
            let s = v6.segments();
            // fc00::/7 (ULA), fe80::/10 (link-local), 100::/64 (discard), 2001:db8::/32 (documentation)
            if (s[0] & 0xfe00) == 0xfc00
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] == 0x0100 && s[1] == 0 && s[2] == 0 && s[3] == 0)
                || (s[0] == 0x2001 && s[1] == 0x0db8)
            {
                return false;
            }
            true
        }
    }
}

/// 在持有 `port_alloc_lock`（及更新场景下的 `serial_lock`）内校验或自动分配客户端共享中继口端口。
#[allow(clippy::too_many_arguments)]
pub async fn allocate_client_relay_port(
    state: &AppState,
    client_id: Option<&str>,
    listen_ip: &str,
    relay_listen_ip: &str,
    port_range: &str,
    port_alloc_mode: &str,
    relay_protocol: &str,
    requested_port: u16,
    existing_relay_port: u16,
    existing_relay_port_auto: bool,
) -> Result<(u16, bool), String> {
    let proto = relay_protocol.trim().to_ascii_lowercase();
    if parse_transport(&proto).is_none() {
        return Err(format!("不支持的共享中继协议: {relay_protocol}"));
    }
    let eff_ip_str = if !relay_listen_ip.trim().is_empty() {
        relay_listen_ip.trim()
    } else if !listen_ip.trim().is_empty() {
        listen_ip.trim()
    } else {
        "0.0.0.0"
    };
    let bind_ip =
        parse_bind_ip(eff_ip_str).ok_or_else(|| format!("共享中继监听地址非法: {eff_ip_str}"))?;
    let range_set =
        PortRangeSet::parse(port_range).ok_or_else(|| format!("port_range 非法: {port_range}"))?;
    let l4 = transport_l4(&proto);
    let occupied = match client_id {
        Some(cid) => state
            .db
            .list_client_occupied_ports_ex(cid, None, None, None, None, true)
            .await
            .map_err(|e| format!("查询节点占用端口失败: {e}"))?,
        None => Vec::new(),
    };
    if requested_port > 0 {
        if !range_set.allows_manual(requested_port) {
            return Err(format!(
                "共享中继端口 {} 不在允许端口范围({})内",
                requested_port, port_range
            ));
        }
        if let Some(msg) = has_port_conflict(&occupied, &[l4], bind_ip, requested_port) {
            return Err(format!("共享中继{msg}"));
        }
        let keep_auto = existing_relay_port == requested_port && existing_relay_port_auto;
        return Ok((requested_port, keep_auto));
    }
    if existing_relay_port > 0
        && range_set.allows_manual(existing_relay_port)
        && has_port_conflict(&occupied, &[l4], bind_ip, existing_relay_port).is_none()
    {
        return Ok((existing_relay_port, true));
    }
    let effective = range_set.effective_for_auto();
    let is_free = |p: u16| has_port_conflict(&occupied, &[l4], bind_ip, p).is_none();
    let alloc = if port_alloc_mode == "random" {
        effective.allocate_random(random_alloc_seed(), is_free)
    } else {
        effective.allocate_sequential(is_free)
    };
    let Some(port) = alloc else {
        return Err("节点可用端口耗尽，无法自动分配共享中继端口".into());
    };
    Ok((port, true))
}

fn format_host_port(host: &str, port: u16) -> String {
    let h = host.trim().trim_start_matches('[').trim_end_matches(']');
    if h.contains(':') {
        format!("[{h}]:{port}")
    } else {
        format!("{h}:{port}")
    }
}

fn is_valid_rfc1123_hostname(host: &str) -> bool {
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
    // 拒绝末段全数字（如 999.999.999.999 这类伪 IPv4）
    !last_label.bytes().all(|b| b.is_ascii_digit())
}

fn parse_strict_port(port_str: &str, ctx: &str) -> Result<u16, String> {
    if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{ctx}端口非法: {port_str}"));
    }
    let port: u16 = port_str
        .parse()
        .map_err(|_| format!("{ctx}端口越界(须 1-65535): {port_str}"))?;
    if port == 0 {
        return Err(format!("{ctx}端口不能为 0"));
    }
    Ok(port)
}

/// 解析节点 `connect_ip`（支持纯 `IP` / `域名`、`[IPv6]`、`IPv4:port`、`[IPv6]:port`、`domain:port`）。
/// 返回归一化后的 `(host, Option<ext_port>)`（IPv6 host 不带方括号）。
pub fn parse_connect_endpoint(raw: &str) -> Result<(String, Option<u16>), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("connect_ip 不能为空".into());
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!("节点 connect_ip 含非法空白或控制字符: {trimmed}"));
    }
    // 1. 优先识别纯 IP（保证裸 IPv6 如 2001:db8::8080 绝不被 rsplit_once(':') 误切分）
    if trimmed.parse::<IpAddr>().is_ok() {
        return Ok((trimmed.to_string(), None));
    }
    // 2. 方括号形式：[IPv6] 或 [IPv6]:port
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some(inner) = rest.strip_suffix(']') {
            if inner.parse::<std::net::Ipv6Addr>().is_ok() {
                return Ok((inner.to_string(), None));
            }
            return Err(format!("方括号内必须是合法 IPv6 地址: {trimmed}"));
        }
        let Some((inner, port_str)) = rest.split_once("]:") else {
            return Err(format!(
                "IPv6 外部接入格式非法（应为 [IPv6]:port）: {trimmed}"
            ));
        };
        if inner.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(format!("方括号内必须是合法 IPv6 地址: {trimmed}"));
        }
        let port = parse_strict_port(port_str, "节点 connect_ip ")?;
        return Ok((inner.to_string(), Some(port)));
    }
    // 3. 单冒号 host:port（禁止 host 含 ':'，捕获裸 IPv6 或多重冒号误填）
    if let Some((host, port_str)) = trimmed.rsplit_once(':') {
        if host.contains(':') {
            return Err(format!("IPv6 地址带端口须使用 [IPv6]:port 格式: {trimmed}"));
        }
        if host.is_empty() {
            return Err(format!("节点 connect_ip 缺少主机地址: {trimmed}"));
        }
        let port = parse_strict_port(port_str, "节点 connect_ip ")?;
        if host.parse::<std::net::Ipv4Addr>().is_err() && !is_valid_rfc1123_hostname(host) {
            return Err(format!("节点 connect_ip 主机名非法: {host}"));
        }
        return Ok((host.to_string(), Some(port)));
    }
    // 4. 无冒号纯域名（纯 IPv4 已在第 1 步命中）
    if is_valid_rfc1123_hostname(trimmed) {
        return Ok((trimmed.to_string(), None));
    }
    Err(format!("节点 connect_ip 格式非法: {trimmed}"))
}

fn canonicalize_connect_ip(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let (host, ext_port) = parse_connect_endpoint(trimmed)?;
    Ok(match ext_port {
        Some(port) => format_host_port(&host, port),
        None => host,
    })
}

fn default_pool_carriers(transport: TunnelTransport) -> u16 {
    match transport {
        TunnelTransport::Quic | TunnelTransport::Kcp => 1,
        TunnelTransport::Tls
        | TunnelTransport::Tcp
        | TunnelTransport::Ws
        | TunnelTransport::Wss => 2,
    }
}

fn validate_remote_addr(addr: &str) -> Result<(), String> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err("目标地址不能为空".into());
    }
    let (host, port_str) = if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((h, p)) = rest.split_once("]:") else {
            return Err(format!("目标地址格式非法: {trimmed}"));
        };
        if h.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(format!("目标 IPv6 地址非法: {trimmed}"));
        }
        (h, p)
    } else {
        let Some((h, p)) = trimmed.rsplit_once(':') else {
            return Err(format!("目标地址缺少端口: {trimmed}"));
        };
        if h.contains(':') {
            return Err(format!("IPv6 目标地址须使用 [IPv6]:port 格式: {trimmed}"));
        }
        (h, p)
    };
    if host.trim().is_empty() || host.chars().any(char::is_whitespace) {
        return Err(format!("目标主机非法: {trimmed}"));
    }
    let _ = parse_strict_port(port_str, "目标")?;
    Ok(())
}

/// 生成 64 字符随机十六进制中继密钥（仅用于直连隧道节点认证，永不落日志）。
pub fn generate_node_secret() -> String {
    let s1 = crate::control::hmac_hex(
        uuid::Uuid::new_v4().as_bytes(),
        &uuid::Uuid::new_v4().to_string(),
    );
    s1[..64.min(s1.len())].to_string()
}

fn resolve_dial_host_impl(
    to_client: &ClientRow,
    connect_ip: &str,
    use_shared_relay: bool,
    ip_preference: &str,
    state: &AppState,
    allow_private_reported: bool,
) -> Option<String> {
    let explicit = connect_ip.trim();
    if !explicit.is_empty() {
        return parse_connect_endpoint(explicit).ok().map(|(h, _)| h);
    }
    if use_shared_relay
        && to_client.relay_enabled
        && !to_client.relay_external_addr.trim().is_empty()
    {
        return parse_connect_endpoint(&to_client.relay_external_addr)
            .ok()
            .map(|(h, _)| h);
    }
    let v4 = (!to_client.public_ipv4.trim().is_empty()).then(|| to_client.public_ipv4.trim());
    let v6 = (!to_client.public_ipv6.trim().is_empty()).then(|| to_client.public_ipv6.trim());
    let intra = (!to_client.intranet_ip.trim().is_empty()).then(|| to_client.intranet_ip.trim());
    let sess = state.sessions.get(&to_client.id);
    let rep_v4 = sess.as_ref().and_then(|s| {
        s.reported_ips
            .iter()
            .find(|ip| {
                ip.parse::<std::net::Ipv4Addr>().ok().is_some_and(|addr| {
                    allow_private_reported || is_public_unicast_ip(IpAddr::V4(addr))
                })
            })
            .map(String::as_str)
    });
    let rep_v6 = sess.as_ref().and_then(|s| {
        s.reported_ips
            .iter()
            .find(|ip| {
                ip.parse::<std::net::Ipv6Addr>().ok().is_some_and(|addr| {
                    allow_private_reported || is_public_unicast_ip(IpAddr::V6(addr))
                })
            })
            .map(String::as_str)
    });
    let pick_v4 = v4
        .or(intra.filter(|s| s.parse::<std::net::Ipv4Addr>().is_ok()))
        .or(rep_v4);
    let pick_v6 = v6
        .or(intra.filter(|s| s.parse::<std::net::Ipv6Addr>().is_ok()))
        .or(rep_v6);
    match ip_preference {
        "v4" => pick_v4.or(intra).map(str::to_string),
        "v6" => pick_v6.or(intra).map(str::to_string),
        _ => pick_v4.or(pick_v6).or(intra).map(str::to_string),
    }
}

/// 解析从上游节点拨号到下游节点的目标主机（支持显式 `connect_ip`、客户端声明公网/内网 IP 与在线 `reported_ips`）。
pub fn resolve_dial_host(
    to_client: &ClientRow,
    connect_ip: &str,
    ip_preference: &str,
    state: &AppState,
) -> Option<String> {
    resolve_dial_host_impl(to_client, connect_ip, false, ip_preference, state, true)
}

/// `auto` 建链方向专用可达性判定（仅认显式配置或满足 `is_public_unicast_ip` 的 `reported_ips`）。
fn has_auto_reachable_addr(
    to_client: &ClientRow,
    connect_ip: &str,
    use_shared_relay: bool,
    ip_preference: &str,
    state: &AppState,
) -> bool {
    resolve_dial_host_impl(
        to_client,
        connect_ip,
        use_shared_relay,
        ip_preference,
        state,
        false,
    )
    .is_some()
}

/// 解析实际拨号地址 `host:port`（严格按 `use_shared_relay` 门控 `relay_external_addr` 与端口优先级）：
/// - `use_shared_relay == true`：`node.connect_ip`（若无外端口则落到 `relay_external_addr` 外端口或 `relay_port`）
///   → `client.relay_external_addr`（若无外端口则落到 `relay_port`） → 客户端 IP + `relay_port`；
/// - `use_shared_relay == false`：绝不回退 `client.relay_external_addr`，严格 `node.connect_ip` → 客户端 IP + `listen_port`。
pub fn resolve_dial_addr_ex(
    to_client: &ClientRow,
    connect_ip: &str,
    listen_port: u16,
    use_shared_relay: bool,
    ip_preference: &str,
    state: &AppState,
) -> Option<String> {
    let explicit = connect_ip.trim();
    if use_shared_relay {
        let relay_ext = (!to_client.relay_external_addr.trim().is_empty())
            .then(|| parse_connect_endpoint(&to_client.relay_external_addr).ok())
            .flatten();
        let fallback_port = relay_ext
            .as_ref()
            .and_then(|(_, p)| *p)
            .unwrap_or(to_client.relay_port);
        if !explicit.is_empty() {
            let (host, ext_port) = parse_connect_endpoint(explicit).ok()?;
            let port = ext_port.unwrap_or(fallback_port);
            if port == 0 {
                return None;
            }
            return Some(format_host_port(&host, port));
        }
        if let Some((host, ext_port)) = relay_ext {
            let port = ext_port.unwrap_or(to_client.relay_port);
            if port == 0 {
                return None;
            }
            return Some(format_host_port(&host, port));
        }
        if to_client.relay_port == 0 {
            return None;
        }
        let host = resolve_dial_host_impl(to_client, "", false, ip_preference, state, true)?;
        return Some(format_host_port(&host, to_client.relay_port));
    }

    if !explicit.is_empty() {
        let (host, ext_port) = parse_connect_endpoint(explicit).ok()?;
        let port = ext_port.unwrap_or(listen_port);
        if port == 0 {
            return None;
        }
        return Some(format_host_port(&host, port));
    }
    if listen_port == 0 {
        return None;
    }
    let host = resolve_dial_host_impl(to_client, "", false, ip_preference, state, true)?;
    Some(format_host_port(&host, listen_port))
}

/// 检查单客户端上某 `(l4_protos, listen_ip, port)` 是否与已有占用列表冲突。
fn has_port_conflict(
    occupied: &[OccupiedPort],
    l4_protos: &[&str],
    listen_ip: IpAddr,
    port: u16,
) -> Option<String> {
    for occ in occupied {
        let occ_ip = parse_bind_ip(&occ.bind_ip).unwrap_or(IpAddr::from([0, 0, 0, 0]));
        for &p in l4_protos {
            if bind_conflicts(p, listen_ip, port, &occ.proto, occ_ip, occ.port) {
                return Some(format!(
                    "端口 {port}/{p} 与已有 {} 占用({}:{}) 冲突",
                    occ.source, occ.bind_ip, occ.port
                ));
            }
        }
    }
    None
}

/// 供 `api.rs::create_visitor`/`update_visitor` 调用的跨表端口冲突校验（调用方须遵循全局锁序）。
pub async fn check_visitor_port_conflicts(
    state: &AppState,
    client_id: &str,
    bind_ip: &str,
    bind_port: u16,
    visitor_kind: &str,
    exclude_visitor_id: Option<i64>,
) -> Result<(), String> {
    let ip = parse_bind_ip(bind_ip).ok_or_else(|| format!("bind_ip 非法: {bind_ip}"))?;
    let l4 = if visitor_kind == "sudp" { "udp" } else { "tcp" };
    let occupied = state
        .db
        .list_client_occupied_ports(client_id, None, None, exclude_visitor_id)
        .await
        .map_err(|e| format!("查询节点占用端口失败: {e}"))?;
    if let Some(msg) = has_port_conflict(&occupied, &[l4], ip, bind_port) {
        return Err(msg);
    }
    Ok(())
}

/// 校验并归一化隧道输入，在锁序内完成中继端口分配（手动校验或自动分配）与既有转发规则复核。
struct PreparedTunnel {
    tunnel: NewDirectTunnel,
    nodes: Vec<NewDirectTunnelNode>,
    affected_clients: Vec<String>,
}

async fn validate_and_prepare_tunnel(
    state: &AppState,
    existing_tunnel_id: Option<i64>,
    req: &UpsertTunnelReq,
    existing_nodes: &[DirectTunnelNodeRow],
    existing_forwards: &[DirectTunnelForwardRow],
) -> Result<PreparedTunnel, (i32, String)> {
    let name = req.name.trim();
    if name.is_empty() || name.len() > 64 {
        return Err((4101, "隧道名称长度须为 1-64 字符".into()));
    }
    let proto = req.protocol.trim().to_ascii_lowercase();
    if parse_transport(&proto).is_none() {
        return Err((4102, format!("不支持的传输协议: {}", req.protocol)));
    }
    let ip_pref = req.ip_preference.trim().to_ascii_lowercase();
    if !matches!(ip_pref.as_str(), "auto" | "v4" | "v6") {
        return Err((4102, format!("非法 ip_preference: {}", req.ip_preference)));
    }
    let bw = req.bandwidth_limit.trim();
    if !bw.is_empty() && BandwidthQuantity::parse(bw).is_none() {
        return Err((4102, format!("隧道带宽限速格式非法: {bw}(示例 10MB)")));
    }
    if req.nodes.is_empty() {
        return Err((4103, "隧道至少需要包含 1 个入口节点和 1 个出口节点".into()));
    }

    // 加载全量客户端映射
    let all_clients = state
        .db
        .list_clients()
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let client_map: HashMap<String, ClientRow> =
        all_clients.into_iter().map(|c| (c.id.clone(), c)).collect();

    // 校验节点角色、hop 合法性、无重复客户端（DAG 无环防自拨）
    let mut entry_clients = Vec::new();
    let mut middle_hops: BTreeMap<i64, Vec<&TunnelNodeInput>> = BTreeMap::new();
    let mut exit_nodes = Vec::new();
    let mut seen_clients: HashSet<&str> = HashSet::new();

    for n in &req.nodes {
        if !client_map.contains_key(&n.client_id) {
            return Err((4104, format!("客户端不存在: {}", n.client_id)));
        }
        if !seen_clients.insert(n.client_id.as_str()) {
            return Err((
                4105,
                format!("同一客户端不得在隧道中重复出现（防环路）: {}", n.client_id),
            ));
        }
        let nproto = n.protocol.trim().to_ascii_lowercase();
        if !nproto.is_empty() && parse_transport(&nproto).is_none() {
            return Err((4102, format!("节点协议覆盖非法: {}", n.protocol)));
        }
        if parse_strategy(&n.strategy).is_none() {
            return Err((4102, format!("节点选路策略非法: {}", n.strategy)));
        }
        let cmode = n.connect_mode.trim().to_ascii_lowercase();
        if !cmode.is_empty() && !matches!(cmode.as_str(), "forward" | "reverse" | "auto") {
            return Err((
                4102,
                format!(
                    "节点 connect_mode 非法（须为 forward/reverse/auto）: {}",
                    n.connect_mode
                ),
            ));
        }
        if !n.connect_ip.trim().is_empty() {
            parse_connect_endpoint(&n.connect_ip).map_err(|e| (4102, e))?;
        }
        match n.role.as_str() {
            "entry" => {
                if n.hop_index != 0 {
                    return Err((4105, "entry 节点的 hop_index 必须为 0".into()));
                }
                if !cmode.is_empty() && cmode != "forward" {
                    return Err((
                        4102,
                        "entry 节点不支持配置 connect_mode（请在下游 middle/exit 节点上配置）"
                            .into(),
                    ));
                }
                entry_clients.push(n);
            }
            "middle" => {
                if n.hop_index < 1 || n.hop_index >= DEFAULT_HOP_TTL as i64 {
                    return Err((
                        4105,
                        format!("middle 节点 hop_index 须在 1..{}", DEFAULT_HOP_TTL),
                    ));
                }
                middle_hops.entry(n.hop_index).or_default().push(n);
            }
            "exit" => {
                exit_nodes.push(n);
            }
            other => {
                return Err((4105, format!("非法节点角色: {other}")));
            }
        }
    }
    if entry_clients.is_empty() {
        return Err((4103, "隧道至少需要 1 个 entry 入口节点".into()));
    }
    if exit_nodes.is_empty() {
        return Err((4103, "隧道至少需要 1 个 exit 出口节点".into()));
    }

    // 校验 middle hop_index 从 1 严格连续递增，且出口统一落在 max_mid + 1（总跳数 <= 8）
    let mut expected_hop = 1i64;
    for &hop in middle_hops.keys() {
        if hop != expected_hop {
            return Err((
                4105,
                format!("middle 节点 hop_index 必须从 1 连续递增，缺少 hop {expected_hop}"),
            ));
        }
        expected_hop += 1;
    }
    let exit_hop_index = expected_hop;
    if exit_hop_index > DEFAULT_HOP_TTL as i64 {
        return Err((
            4105,
            format!("隧道总跳数 {exit_hop_index} 超过上限 {}", DEFAULT_HOP_TTL),
        ));
    }
    for ex in &exit_nodes {
        if ex.hop_index != 0 && ex.hop_index != exit_hop_index {
            return Err((
                4105,
                format!("exit 节点 hop_index 须为 {exit_hop_index}（或留 0 自动对齐）"),
            ));
        }
    }

    // 按跳层聚合全部节点输入（0=entry, 1..exit_hop_index-1=middle, exit_hop_index=exit）
    let mut hop_inputs: BTreeMap<i64, Vec<&TunnelNodeInput>> = BTreeMap::new();
    hop_inputs.insert(0, entry_clients.clone());
    for (&hop, list) in &middle_hops {
        hop_inputs.insert(hop, list.clone());
    }
    hop_inputs.insert(exit_hop_index, exit_nodes.clone());

    let mut canonical_cips: HashMap<&str, String> = HashMap::with_capacity(req.nodes.len());
    for n in &req.nodes {
        let cip = canonicalize_connect_ip(&n.connect_ip).map_err(|e| (4102, e))?;
        canonical_cips.insert(n.client_id.as_str(), cip);
    }

    // Step 1：为每条 middle/exit 边确定性推导 resolved_connect_mode（forward/reverse）
    let mut resolved_modes: HashMap<&str, (String, String)> = HashMap::new();
    for (&hop, list) in &hop_inputs {
        if hop == 0 {
            for n in list {
                resolved_modes.insert(n.client_id.as_str(), ("forward".into(), "forward".into()));
            }
            continue;
        }
        let prev_list = hop_inputs.get(&(hop - 1)).map(Vec::as_slice).unwrap_or(&[]);
        for n in list {
            let cli = &client_map[&n.client_id];
            let nproto = n.protocol.trim().to_ascii_lowercase();
            let eff_proto = effective_node_proto(&proto, &nproto);
            let raw_mode = n.connect_mode.trim().to_ascii_lowercase();
            let cmode = if raw_mode.is_empty() {
                "forward".to_string()
            } else {
                raw_mode
            };
            let resolved = match cmode.as_str() {
                "forward" => "forward".to_string(),
                "reverse" => "reverse".to_string(),
                "auto" => {
                    let can_fwd_shared =
                        cli.relay_enabled && cli.relay_port > 0 && cli.relay_protocol == eff_proto;
                    let fwd_ok = has_auto_reachable_addr(
                        cli,
                        &canonical_cips[n.client_id.as_str()],
                        can_fwd_shared,
                        &ip_pref,
                        state,
                    );
                    if fwd_ok {
                        "forward".to_string()
                    } else {
                        let all_up_ok = !prev_list.is_empty()
                            && prev_list.iter().all(|u| {
                                let ucli = &client_map[&u.client_id];
                                let u_shared = ucli.relay_enabled
                                    && ucli.relay_port > 0
                                    && ucli.relay_protocol == eff_proto;
                                has_auto_reachable_addr(
                                    ucli,
                                    &canonical_cips[u.client_id.as_str()],
                                    u_shared,
                                    &ip_pref,
                                    state,
                                )
                            });
                        if all_up_ok {
                            "reverse".to_string()
                        } else {
                            return Err((
                                4106,
                                format!(
                                    "节点 {} 与其上一跳节点均无可达公网/内网/映射地址，auto 无法推导建链方向（请为下游或全部上一跳配置 IP / connect_ip / 共享中继口）",
                                    cli.name
                                ),
                            ));
                        }
                    }
                }
                _ => "forward".to_string(),
            };
            resolved_modes.insert(n.client_id.as_str(), (cmode, resolved));
        }
    }

    // Step 2：同跳层反向节点有效协议一致性检查，收集需要承担反向监听的上游跳层 -> 有效协议
    let mut hop_reverse_proto: HashMap<i64, String> = HashMap::new();
    for (&hop, list) in &hop_inputs {
        if hop == 0 {
            continue;
        }
        let mut rev_proto: Option<String> = None;
        for n in list {
            if resolved_modes[n.client_id.as_str()].1 == "reverse" {
                let nproto = n.protocol.trim().to_ascii_lowercase();
                let eff = effective_node_proto(&proto, &nproto).to_string();
                if let Some(prev_p) = &rev_proto {
                    if *prev_p != eff {
                        return Err((
                            4102,
                            format!(
                                "第 {hop} 跳存在多个反向节点且传输协议不一致（{prev_p} vs {eff}），同一跳层的反向节点协议必须一致"
                            ),
                        ));
                    }
                } else {
                    rev_proto = Some(eff);
                }
            }
        }
        if let Some(rp) = rev_proto {
            hop_reverse_proto.insert(hop - 1, rp);
        }
    }

    // Step 3：判定每节点的共享口复用位、双监听独享协议一致性与在线客户端能力门控
    let mut node_flags: HashMap<&str, (bool, bool, bool, bool)> = HashMap::new();
    for (&hop, list) in &hop_inputs {
        let rev_proto_opt = hop_reverse_proto.get(&hop);
        for n in list {
            let cli = &client_map[&n.client_id];
            let nproto = n.protocol.trim().to_ascii_lowercase();
            let eff_proto = effective_node_proto(&proto, &nproto);
            let (_, ref rmode) = resolved_modes[n.client_id.as_str()];
            let is_fwd_listener = hop >= 1 && rmode == "forward";
            let use_shared_relay = is_fwd_listener
                && cli.relay_enabled
                && cli.relay_port > 0
                && cli.relay_protocol == eff_proto;
            let is_rev_listener = rev_proto_opt.is_some();
            let reverse_use_shared_relay = rev_proto_opt.is_some_and(|rp| {
                cli.relay_enabled && cli.relay_port > 0 && cli.relay_protocol == *rp
            });

            if is_fwd_listener && !use_shared_relay && is_rev_listener && !reverse_use_shared_relay
            {
                let rp = rev_proto_opt.unwrap();
                if eff_proto != rp.as_str() {
                    return Err((
                        4102,
                        format!(
                            "中转节点 {} 同时作为正向与反向独享监听方时上下游协议必须一致（当前 {} vs {}），请统一协议或开启节点共享中继口",
                            cli.name, eff_proto, rp
                        ),
                    ));
                }
            }

            let needs_v2 = rmode == "reverse"
                || use_shared_relay
                || reverse_use_shared_relay
                || is_rev_listener;
            if needs_v2
                && state
                    .sessions
                    .get(&cli.id)
                    .is_some_and(|s| !s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY))
            {
                return Err((
                    4110,
                    format!(
                        "在线节点 {} 版本不支持反向建链或共享中继口（缺少 {} 能力），请先升级 rh-client",
                        cli.name, CAPABILITY_REVERSE_SHARED_RELAY
                    ),
                ));
            }
            node_flags.insert(
                n.client_id.as_str(),
                (
                    is_fwd_listener,
                    use_shared_relay,
                    is_rev_listener,
                    reverse_use_shared_relay,
                ),
            );
        }
    }

    // Step 4：按实际监听角色校验可达性、分配/校验独享端口并准备节点行
    let existing_by_key: HashMap<(&str, &str, i64), &DirectTunnelNodeRow> = existing_nodes
        .iter()
        .map(|n| ((n.client_id.as_str(), n.role.as_str(), n.hop_index), n))
        .collect();
    let old_entries: HashSet<&str> = existing_nodes
        .iter()
        .filter(|n| n.role == "entry")
        .map(|n| n.client_id.as_str())
        .collect();

    let mut prepared_nodes: Vec<NewDirectTunnelNode> = Vec::with_capacity(req.nodes.len());
    // 记录每个 entry 节点新分配的独享反向端口（供 Step 5 复核新增入口与既有转发规则无自冲突）
    let mut entry_dedicated_rev_ports: HashMap<String, (String, u16, String)> = HashMap::new();

    for (&hop, list) in &hop_inputs {
        let rev_proto_opt = hop_reverse_proto.get(&hop);
        for n in list {
            let cli = &client_map[&n.client_id];
            let nproto = n.protocol.trim().to_ascii_lowercase();
            let eff_proto = effective_node_proto(&proto, &nproto);
            let (ref cmode, ref rmode) = resolved_modes[n.client_id.as_str()];
            let (is_fwd_listener, use_shared_relay, is_rev_listener, reverse_use_shared_relay) =
                node_flags[n.client_id.as_str()];
            let raw_cip = &canonical_cips[n.client_id.as_str()];

            // 1. 可达性校验（仅实际充当监听方的节点需要可达地址；NAT 反向 middle/exit 无需任何 IP）
            if is_fwd_listener {
                let reachable = if use_shared_relay {
                    resolve_dial_addr_ex(cli, raw_cip, 0, true, &ip_pref, state).is_some()
                } else {
                    resolve_dial_host(cli, raw_cip, &ip_pref, state).is_some()
                };
                if !reachable {
                    return Err((
                        4106,
                        format!(
                            "节点 {} 未配置公网/内网 IP 或 connect_ip，且当前无已上报 IP，上游无法直连",
                            cli.name
                        ),
                    ));
                }
            }
            if is_rev_listener {
                let reachable = if reverse_use_shared_relay {
                    resolve_dial_addr_ex(cli, raw_cip, 0, true, &ip_pref, state).is_some()
                } else {
                    resolve_dial_host(cli, raw_cip, &ip_pref, state).is_some()
                };
                if !reachable {
                    return Err((
                        4106,
                        format!(
                            "上游反向监听节点 {} 未配置公网/内网 IP、connect_ip 或共享中继外部地址，下游无法反向回连",
                            cli.name
                        ),
                    ));
                }
            }

            // 2. 独享端口分配/校验（共享口节点与非监听节点 listen_port = 0）
            let needs_dedicated_fwd = is_fwd_listener && !use_shared_relay;
            let needs_dedicated_rev = is_rev_listener && !reverse_use_shared_relay;
            let needs_dedicated_port = needs_dedicated_fwd || needs_dedicated_rev;

            let (final_port, port_auto) = if needs_dedicated_port {
                let dedicated_proto = if needs_dedicated_fwd {
                    eff_proto
                } else {
                    rev_proto_opt.map(String::as_str).unwrap_or(eff_proto)
                };
                let l4 = transport_l4(dedicated_proto);
                let listen_ip = effective_listen_ip("", cli).map_err(|e| (4102, e))?;
                let range_set = PortRangeSet::parse(&cli.port_range).ok_or_else(|| {
                    (
                        4102,
                        format!("节点 {} port_range 非法: {}", cli.name, cli.port_range),
                    )
                })?;
                // 关键：exclude_tunnel_forwards_of = None，确保 entry 独享反向口绝不与本隧道既有 TunnelForward 自冲突；
                // 若该节点为本次编辑新增的 entry（尚未写入 direct_tunnel_nodes），再显式并入 existing_forwards 防止自动分配撞车后被 Step 5 误拒
                let mut occupied = state
                    .db
                    .list_client_occupied_ports_ex(
                        &cli.id,
                        existing_tunnel_id,
                        None,
                        None,
                        None,
                        false,
                    )
                    .await
                    .map_err(|e| (500, format!("{e}")))?;
                if n.role == "entry"
                    && needs_dedicated_rev
                    && !old_entries.contains(n.client_id.as_str())
                    && !existing_forwards.is_empty()
                {
                    for f in existing_forwards {
                        let lip_str = effective_listen_ip_str(&f.listen_ip, cli);
                        let l4s: &[&str] = match f.protocol.as_str() {
                            "tcp" => &["tcp"],
                            "udp" => &["udp"],
                            _ => &["tcp", "udp"],
                        };
                        for &p in l4s {
                            occupied.push(OccupiedPort {
                                proto: p.to_string(),
                                bind_ip: lip_str.clone(),
                                port: f.listen_port,
                                source: format!("direct_forward:{}", f.name),
                            });
                        }
                    }
                }

                let pair = if n.listen_port > 0 {
                    if !range_set.allows_manual(n.listen_port) {
                        return Err((
                            4107,
                            format!(
                                "节点 {} 端口 {} 不在允许端口范围({})内",
                                cli.name, n.listen_port, cli.port_range
                            ),
                        ));
                    }
                    if let Some(msg) = has_port_conflict(&occupied, &[l4], listen_ip, n.listen_port)
                    {
                        return Err((4108, format!("节点 {} {msg}", cli.name)));
                    }
                    let keep_auto = existing_by_key
                        .get(&(n.client_id.as_str(), n.role.as_str(), hop))
                        .map(|old| old.listen_port == n.listen_port && old.port_auto)
                        .unwrap_or(false);
                    (n.listen_port, keep_auto)
                } else {
                    let reuse = existing_by_key
                        .get(&(n.client_id.as_str(), n.role.as_str(), hop))
                        .filter(|old| {
                            old.listen_port > 0
                                && range_set.allows_manual(old.listen_port)
                                && has_port_conflict(&occupied, &[l4], listen_ip, old.listen_port)
                                    .is_none()
                        })
                        .map(|old| old.listen_port);
                    if let Some(p) = reuse {
                        (p, true)
                    } else {
                        let effective = range_set.effective_for_auto();
                        let is_free =
                            |p: u16| has_port_conflict(&occupied, &[l4], listen_ip, p).is_none();
                        let alloc = if cli.port_alloc_mode == "random" {
                            effective.allocate_random(random_alloc_seed(), is_free)
                        } else {
                            effective.allocate_sequential(is_free)
                        };
                        let Some(port) = alloc else {
                            return Err((4109, format!("节点 {} 可用端口耗尽", cli.name)));
                        };
                        (port, true)
                    }
                };
                if n.role == "entry" && needs_dedicated_rev {
                    entry_dedicated_rev_ports.insert(
                        cli.id.clone(),
                        (l4.to_string(), pair.0, effective_listen_ip_str("", cli)),
                    );
                }
                pair
            } else {
                (0, false)
            };

            // 3. 认证密钥（所有 middle/exit 节点无论正反向均持独立密钥；entry 置空）
            let (secret, secret_old, auth_ver) = if hop == 0 {
                (String::new(), String::new(), 1)
            } else {
                match existing_by_key.get(&(n.client_id.as_str(), n.role.as_str(), hop)) {
                    Some(old) if !old.auth_secret.is_empty() => (
                        old.auth_secret.clone(),
                        old.auth_secret_old.clone(),
                        old.auth_version.max(1),
                    ),
                    _ => (generate_node_secret(), String::new(), 1),
                }
            };

            let final_connect_ip = if !is_fwd_listener && !is_rev_listener {
                String::new()
            } else {
                raw_cip.clone()
            };

            prepared_nodes.push(NewDirectTunnelNode {
                client_id: n.client_id.clone(),
                role: n.role.clone(),
                hop_index: hop,
                listen_port: final_port,
                port_auto,
                connect_ip: final_connect_ip,
                protocol: nproto,
                strategy: n.strategy.trim().to_ascii_lowercase(),
                auth_secret: secret,
                auth_secret_old: secret_old,
                auth_version: auth_ver,
                priority: n.priority,
                connect_mode: cmode.clone(),
                resolved_connect_mode: rmode.clone(),
                use_shared_relay,
                reverse_use_shared_relay,
            });
        }
    }

    // Step 5：若隧道编辑新增了 entry 节点，复核全部既有转发规则的端口范围、跨表冲突（含该新入口刚分配的独享反向口）及同隧道既有规则互冲突
    if !existing_forwards.is_empty() {
        for entry in &entry_clients {
            if old_entries.contains(entry.client_id.as_str()) {
                continue;
            }
            let cli = &client_map[&entry.client_id];
            let range_set = PortRangeSet::parse(&cli.port_range).ok_or_else(|| {
                (
                    4102,
                    format!(
                        "新入口节点 {} port_range 非法: {}",
                        cli.name, cli.port_range
                    ),
                )
            })?;
            let mut occupied = state
                .db
                .list_client_occupied_ports_ex(&cli.id, existing_tunnel_id, None, None, None, false)
                .await
                .map_err(|e| (500, format!("{e}")))?;
            if let Some((rev_l4, rev_port, rev_ip)) = entry_dedicated_rev_ports.get(&cli.id) {
                occupied.push(OccupiedPort {
                    proto: rev_l4.clone(),
                    bind_ip: rev_ip.clone(),
                    port: *rev_port,
                    source: "direct_tunnel_reverse_listen".to_string(),
                });
            }
            let mut range_errors: Vec<String> = Vec::new();
            let mut conflict_errors: Vec<String> = Vec::new();
            for f in existing_forwards {
                if !range_set.allows_manual(f.listen_port) {
                    range_errors.push(format!("{}(:{})", f.name, f.listen_port));
                }
                let lip = effective_listen_ip(&f.listen_ip, cli).map_err(|e| (4102, e))?;
                let lip_str = effective_listen_ip_str(&f.listen_ip, cli);
                let l4s: &[&str] = match f.protocol.as_str() {
                    "tcp" => &["tcp"],
                    "udp" => &["udp"],
                    _ => &["tcp", "udp"],
                };
                if let Some(msg) = has_port_conflict(&occupied, l4s, lip, f.listen_port) {
                    conflict_errors.push(format!("{}(:{}): {msg}", f.name, f.listen_port));
                }
                for &p in l4s {
                    occupied.push(OccupiedPort {
                        proto: p.to_string(),
                        bind_ip: lip_str.clone(),
                        port: f.listen_port,
                        source: format!("direct_forward:{}", f.name),
                    });
                }
            }
            if !conflict_errors.is_empty() {
                let preview = conflict_errors
                    .iter()
                    .take(5)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join("；");
                let suffix = if conflict_errors.len() > 5 {
                    format!("（共 {} 条冲突）", conflict_errors.len())
                } else {
                    String::new()
                };
                return Err((
                    4108,
                    format!(
                        "新入口节点 {} 与既有转发规则端口冲突: {preview}{suffix}",
                        cli.name
                    ),
                ));
            }
            if !range_errors.is_empty() {
                let preview = range_errors
                    .iter()
                    .take(5)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join("、");
                let suffix = if range_errors.len() > 5 {
                    format!(" 等共 {} 条", range_errors.len())
                } else {
                    String::new()
                };
                return Err((
                    4107,
                    format!(
                        "新入口节点 {} 端口范围({})不允许既有转发规则: {preview}{suffix}",
                        cli.name, cli.port_range
                    ),
                ));
            }
        }
    }

    let new_client_set: HashSet<String> =
        prepared_nodes.iter().map(|n| n.client_id.clone()).collect();
    let old_client_set: HashSet<String> =
        existing_nodes.iter().map(|n| n.client_id.clone()).collect();
    let removed_clients: Vec<String> = old_client_set
        .difference(&new_client_set)
        .cloned()
        .collect();
    let mut affected_set: BTreeSet<String> = new_client_set.into_iter().collect();
    for rc in &removed_clients {
        affected_set.insert(rc.clone());
    }

    Ok(PreparedTunnel {
        tunnel: NewDirectTunnel {
            name: name.to_string(),
            enabled: req.enabled,
            protocol: proto,
            ip_preference: ip_pref,
            use_compression: req.use_compression,
            allow_private_targets: req.allow_private_targets,
            bandwidth_limit: bw.to_string(),
            remark: req.remark.trim().to_string(),
        },
        nodes: prepared_nodes,
        affected_clients: affected_set.into_iter().collect(),
    })
}

// ---------------- 实体编译（DB -> RelayListenerSpec / TunnelRouteSpec / ReverseDialSpec / TunnelForwardSpec） ----------------

struct CompiledClientSpecs {
    listeners: Vec<RelayListenerSpec>,
    routes: Vec<TunnelRouteSpec>,
    reverse_dialers: Vec<ReverseDialSpec>,
    forwards: Vec<TunnelForwardSpec>,
}

fn compile_tunnel_specs(
    state: &AppState,
    tunnel: &DirectTunnelRow,
    nodes: &[DirectTunnelNodeRow],
    forwards: &[DirectTunnelForwardRow],
    client_map: &HashMap<String, ClientRow>,
) -> HashMap<String, CompiledClientSpecs> {
    let mut by_client: HashMap<String, CompiledClientSpecs> = HashMap::new();
    let mut hops: BTreeMap<i64, Vec<&DirectTunnelNodeRow>> = BTreeMap::new();
    for n in nodes {
        hops.entry(n.hop_index).or_default().push(n);
    }
    let max_hop = hops.keys().next_back().copied().unwrap_or(0);

    let new_specs = || CompiledClientSpecs {
        listeners: Vec::new(),
        routes: Vec::new(),
        reverse_dialers: Vec::new(),
        forwards: Vec::new(),
    };

    // 1. 中继监听器（forward 模式的 middle + exit）与反向拨号器（reverse 模式的 middle + exit）
    for n in nodes {
        if n.role != "middle" && n.role != "exit" {
            continue;
        }
        let Some(cli) = client_map.get(&n.client_id) else {
            continue;
        };
        let eff_proto = effective_node_proto(&tunnel.protocol, &n.protocol);
        let transport = parse_transport(eff_proto).unwrap_or(TunnelTransport::Tls);
        let role = if n.role == "middle" {
            TunnelNodeRole::Middle
        } else {
            TunnelNodeRole::Exit
        };
        let next_route_id =
            (role == TunnelNodeRole::Middle).then(|| route_id_for(tunnel.id, n.hop_index));
        let allow_private_targets = tunnel.allow_private_targets && cli.allow_private_egress;

        if n.resolved_connect_mode == "reverse" {
            let mut upstreams = Vec::new();
            if let Some(prev_nodes) = hops.get(&(n.hop_index - 1)) {
                let mut sorted_prev: Vec<&DirectTunnelNodeRow> = prev_nodes.clone();
                sorted_prev.sort_by_key(|u| (u.priority, u.id));
                for up in sorted_prev {
                    let Some(up_cli) = client_map.get(&up.client_id) else {
                        continue;
                    };
                    if !up_cli.enabled {
                        continue;
                    }
                    if up.reverse_use_shared_relay
                        && (!up_cli.relay_enabled || up_cli.relay_port == 0)
                    {
                        continue;
                    }
                    let Some(dial_addr) = resolve_dial_addr_ex(
                        up_cli,
                        &up.connect_ip,
                        up.listen_port,
                        up.reverse_use_shared_relay,
                        &tunnel.ip_preference,
                        state,
                    ) else {
                        continue;
                    };
                    upstreams.push(PeerTarget {
                        node_id: up.id as u64,
                        addr: dial_addr,
                        transport,
                        auth_secret: n.auth_secret.clone(),
                        pool_carriers: default_pool_carriers(transport),
                        connect_mode: PeerLinkMode::Reverse,
                        auth_secret_old: String::new(),
                        peer_client_id: up.client_id.clone(),
                    });
                }
            }
            let spec = ReverseDialSpec {
                id: n.id as u64,
                tunnel_id: tunnel.id as u64,
                role,
                enabled: tunnel.enabled && cli.enabled && !upstreams.is_empty(),
                allow_private_targets,
                next_route_id,
                upstreams,
            };
            by_client
                .entry(n.client_id.clone())
                .or_insert_with(new_specs)
                .reverse_dialers
                .push(spec);
        } else {
            let (listen_addr, listen_port, shared_ok) = if n.use_shared_relay {
                (
                    effective_relay_listen_ip_str(cli),
                    cli.relay_port,
                    cli.relay_enabled && cli.relay_port > 0,
                )
            } else {
                (
                    effective_listen_ip_str("", cli),
                    n.listen_port,
                    n.listen_port > 0,
                )
            };
            let spec = RelayListenerSpec {
                id: n.id as u64,
                tunnel_id: tunnel.id as u64,
                role,
                enabled: tunnel.enabled && cli.enabled && shared_ok,
                listen_addr,
                listen_port,
                transport,
                auth_secret: n.auth_secret.clone(),
                auth_secret_old: n.auth_secret_old.clone(),
                // 私网出站双保险交集（R3.1）：必须隧道级 AND 出口节点级同时允许
                allow_private_targets,
                next_route_id,
                use_shared_relay: n.use_shared_relay,
            };
            by_client
                .entry(n.client_id.clone())
                .or_insert_with(new_specs)
                .listeners
                .push(spec);
        }
    }

    // 2. 出向路由（每个存在下一跳 h+1 的 hop h：entry + middle）
    for (&hop, hop_nodes) in &hops {
        if hop >= max_hop {
            continue;
        }
        let Some(next_nodes) = hops.get(&(hop + 1)) else {
            continue;
        };
        let mut sorted_next: Vec<&DirectTunnelNodeRow> = next_nodes.clone();
        sorted_next.sort_by_key(|n| (n.priority, n.id));
        let mut peers = Vec::new();
        let mut rev_transport: Option<TunnelTransport> = None;
        for next in sorted_next {
            let Some(next_cli) = client_map.get(&next.client_id) else {
                continue;
            };
            if !next_cli.enabled {
                continue;
            }
            let eff_proto = effective_node_proto(&tunnel.protocol, &next.protocol);
            let transport = parse_transport(eff_proto).unwrap_or(TunnelTransport::Tls);
            if next.resolved_connect_mode == "reverse" {
                if rev_transport.is_none() {
                    rev_transport = Some(transport);
                }
                peers.push(PeerTarget {
                    node_id: next.id as u64,
                    addr: String::new(),
                    transport,
                    auth_secret: next.auth_secret.clone(),
                    pool_carriers: default_pool_carriers(transport),
                    connect_mode: PeerLinkMode::Reverse,
                    auth_secret_old: next.auth_secret_old.clone(),
                    peer_client_id: next.client_id.clone(),
                });
            } else {
                if next.use_shared_relay && (!next_cli.relay_enabled || next_cli.relay_port == 0) {
                    continue;
                }
                let Some(dial_addr) = resolve_dial_addr_ex(
                    next_cli,
                    &next.connect_ip,
                    next.listen_port,
                    next.use_shared_relay,
                    &tunnel.ip_preference,
                    state,
                ) else {
                    continue;
                };
                peers.push(PeerTarget {
                    node_id: next.id as u64,
                    addr: dial_addr,
                    transport,
                    auth_secret: next.auth_secret.clone(),
                    pool_carriers: default_pool_carriers(transport),
                    connect_mode: PeerLinkMode::Forward,
                    auth_secret_old: String::new(),
                    peer_client_id: String::new(),
                });
            }
        }
        let retries = peers.len().saturating_sub(1).min(3) as u32;
        let bw = (!tunnel.bandwidth_limit.is_empty()).then(|| tunnel.bandwidth_limit.clone());
        for cur in hop_nodes {
            let Some(cli) = client_map.get(&cur.client_id) else {
                continue;
            };
            let (reverse_listen, rev_ready) = if let Some(rt) = rev_transport {
                if cur.reverse_use_shared_relay {
                    let ok = cli.relay_enabled && cli.relay_port > 0;
                    (
                        Some(ReverseListenConfig {
                            use_shared_relay: true,
                            listen_addr: effective_relay_listen_ip_str(cli),
                            listen_port: cli.relay_port,
                            transport: rt,
                        }),
                        ok,
                    )
                } else {
                    let ok = cur.listen_port > 0;
                    (
                        Some(ReverseListenConfig {
                            use_shared_relay: false,
                            listen_addr: effective_listen_ip_str("", cli),
                            listen_port: cur.listen_port,
                            transport: rt,
                        }),
                        ok,
                    )
                }
            } else {
                (None, true)
            };
            let route = TunnelRouteSpec {
                id: route_id_for(tunnel.id, hop),
                tunnel_id: tunnel.id as u64,
                enabled: tunnel.enabled && cli.enabled && !peers.is_empty() && rev_ready,
                strategy: parse_strategy(&cur.strategy).unwrap_or(RouteStrategy::Fifo),
                fail_timeout_s: 60,
                max_fails: 1,
                retries,
                use_compression: tunnel.use_compression,
                bandwidth_limit: bw.clone(),
                peers: peers.clone(),
                reverse_listen,
            };
            by_client
                .entry(cur.client_id.clone())
                .or_insert_with(new_specs)
                .routes
                .push(route);
        }
    }

    // 3. 入口转发规则（下发到全部 entry 节点）
    let entry_nodes: Vec<&DirectTunnelNodeRow> =
        nodes.iter().filter(|n| n.role == "entry").collect();
    for en in entry_nodes {
        let Some(cli) = client_map.get(&en.client_id) else {
            continue;
        };
        let entry = by_client
            .entry(en.client_id.clone())
            .or_insert_with(new_specs);
        for f in forwards {
            let spec = TunnelForwardSpec {
                id: f.id as u64,
                tunnel_id: tunnel.id as u64,
                route_id: route_id_for(tunnel.id, 0),
                name: f.name.clone(),
                enabled: tunnel.enabled && f.enabled && cli.enabled,
                protocol: parse_forward_proto(&f.protocol).unwrap_or(ForwardProto::TcpUdp),
                bind_addr: effective_listen_ip_str(&f.listen_ip, cli),
                bind_port: f.listen_port,
                remote_addrs: f.remote_addrs.clone(),
                target_strategy: parse_strategy(&f.target_strategy).unwrap_or(RouteStrategy::Fifo),
                proxy_proto_in: parse_proxy_proto(&f.proxy_proto_in).unwrap_or(ProxyProto::None),
                proxy_proto_out: parse_proxy_proto(&f.proxy_proto_out).unwrap_or(ProxyProto::None),
                bandwidth_limit: (!f.bandwidth_limit.is_empty()).then(|| f.bandwidth_limit.clone()),
                max_conns: f.max_conns,
                preferred_exit_node_ids: resolve_preferred_exit_node_ids(
                    &f.preferred_exit_client_ids,
                    nodes,
                ),
            };
            entry.forwards.push(spec);
        }
    }

    by_client
}

fn entity_requires_reverse_shared_relay(entity: &SyncEntity) -> bool {
    match entity {
        SyncEntity::NodeRelay(_) | SyncEntity::ReverseDial(_) => true,
        SyncEntity::RelayListener(l) => l.use_shared_relay,
        SyncEntity::TunnelRoute(r) => {
            r.reverse_listen.is_some()
                || r.peers
                    .iter()
                    .any(|p| p.connect_mode == PeerLinkMode::Reverse)
        }
        _ => false,
    }
}

fn entity_type_requires_reverse_shared_relay(entity_type: &str) -> bool {
    matches!(entity_type, ENTITY_NODE_RELAY | ENTITY_REVERSE_DIAL)
}

fn node_downstream_entity_type(n: &DirectTunnelNodeRow) -> &'static str {
    if n.resolved_connect_mode == "reverse" {
        ENTITY_REVERSE_DIAL
    } else {
        ENTITY_RELAY_LISTENER
    }
}

/// 构造某客户端在全量 `ServiceSync` 阶段应收到的直连隧道实体集合。
/// - 先于 `my_nodes.is_empty()` 构造节点级 `NodeRelaySpec`（0 隧道客户端开启共享口也可生效）；
/// - 对缺失 `CAPABILITY_REVERSE_SHARED_RELAY` 的老会话实施实体级硬隔离，避免下发未知变体或 `use_shared_relay` 实体。
pub async fn build_client_sync_entities(state: &AppState, client_id: &str) -> Vec<SyncEntity> {
    let supports_v2 = state
        .sessions
        .get(client_id)
        .is_some_and(|s| s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY));
    let mut out = Vec::new();
    if supports_v2 {
        if let Ok(Some(cli)) = state.db.get_client(client_id).await {
            if let Some(nr) = build_node_relay_spec(&cli) {
                out.push(SyncEntity::NodeRelay(Box::new(nr)));
            }
        }
    }

    let Ok(my_nodes) = state
        .db
        .list_direct_tunnel_nodes_for_client(client_id)
        .await
    else {
        return out;
    };
    if my_nodes.is_empty() {
        return out;
    }
    let tids: BTreeSet<i64> = my_nodes.iter().map(|n| n.tunnel_id).collect();
    let Ok(clients) = state.db.list_clients().await else {
        return out;
    };
    let client_map: HashMap<String, ClientRow> =
        clients.into_iter().map(|c| (c.id.clone(), c)).collect();
    for tid in tids {
        let Ok(Some(tunnel)) = state.db.get_direct_tunnel(tid).await else {
            continue;
        };
        if !tunnel.enabled {
            continue;
        }
        let Ok(nodes) = state.db.list_direct_tunnel_nodes(tid).await else {
            continue;
        };
        let Ok(forwards) = state.db.list_direct_forwards(Some(tid)).await else {
            continue;
        };
        let mut compiled = compile_tunnel_specs(state, &tunnel, &nodes, &forwards, &client_map);
        if let Some(specs) = compiled.remove(client_id) {
            let mut blocked_routes: HashSet<u64> = HashSet::new();
            for l in specs.listeners {
                if !l.enabled {
                    continue;
                }
                if !supports_v2 && l.use_shared_relay {
                    continue;
                }
                out.push(SyncEntity::RelayListener(Box::new(l)));
            }
            for r in specs.routes {
                if !r.enabled {
                    continue;
                }
                let needs_v2 = r.reverse_listen.is_some()
                    || r.peers
                        .iter()
                        .any(|p| p.connect_mode == PeerLinkMode::Reverse);
                if !supports_v2 && needs_v2 {
                    blocked_routes.insert(r.id);
                    continue;
                }
                out.push(SyncEntity::TunnelRoute(Box::new(r)));
            }
            if supports_v2 {
                for rd in specs.reverse_dialers {
                    if rd.enabled {
                        out.push(SyncEntity::ReverseDial(Box::new(rd)));
                    }
                }
            }
            for f in specs.forwards {
                if !f.enabled || blocked_routes.contains(&f.route_id) {
                    continue;
                }
                out.push(SyncEntity::TunnelForward(Box::new(f)));
            }
        }
    }
    out
}

// ---------------- 两阶段监听方优先下发（严格门控 direct_tunnel + reverse_shared_relay capability） ----------------

fn capable_session(state: &AppState, client_id: &str) -> Option<Arc<Session>> {
    state
        .sessions
        .get(client_id)
        .filter(|s| s.has_capability("direct_tunnel"))
}

async fn send_update_capable(
    state: &AppState,
    client_id: &str,
    revision: u64,
    entity: SyncEntity,
) -> bool {
    let Some(sess) = capable_session(state, client_id) else {
        return false;
    };
    if entity_requires_reverse_shared_relay(&entity)
        && !sess.has_capability(CAPABILITY_REVERSE_SHARED_RELAY)
    {
        return false;
    }
    sess.send_bounded(
        ServerMessage::ServiceUpdate(Box::new(ServiceUpdate { revision, entity })),
        CONTROL_SEND_TIMEOUT,
    )
    .await
}

async fn send_remove_capable(
    state: &AppState,
    client_id: &str,
    revision: u64,
    entity_type: &str,
    entity_id: u64,
) -> bool {
    let Some(sess) = capable_session(state, client_id) else {
        return false;
    };
    if entity_type_requires_reverse_shared_relay(entity_type)
        && !sess.has_capability(CAPABILITY_REVERSE_SHARED_RELAY)
    {
        return false;
    }
    sess.send_bounded(
        ServerMessage::ServiceRemove(ServiceRemove {
            revision,
            entity_type: entity_type.to_string(),
            entity_id,
        }),
        CONTROL_SEND_TIMEOUT,
    )
    .await
}

async fn register_rollout_waiter(
    state: &AppState,
    entity_type: &str,
    entity_id: u64,
    client_id: &str,
) -> oneshot::Receiver<Result<(), String>> {
    let (tx, rx) = oneshot::channel();
    let mut g = state.direct_tunnels.rollout_waiters.lock().await;
    g.entry((entity_type.to_string(), entity_id, client_id.to_string()))
        .or_default()
        .push(tx);
    rx
}

/// 推算某客户端在本次操作后的 revision（从 DB bump 返回值查表）。
fn rev_for(revs: &[(String, i64)], client_id: &str) -> u64 {
    revs.iter()
        .find(|(cid, _)| cid == client_id)
        .map(|(_, r)| (*r).max(0) as u64)
        .unwrap_or(0)
}

async fn wait_phase_waiters(
    state: &AppState,
    waiters: Vec<oneshot::Receiver<Result<(), String>>>,
    registered_keys: Vec<(String, u64, String)>,
) {
    if waiters.is_empty() {
        return;
    }
    let _ = tokio::time::timeout(PHASE1_WAIT_TIMEOUT, futures::future::join_all(waiters)).await;
    let mut g = state.direct_tunnels.rollout_waiters.lock().await;
    for key in registered_keys {
        if let Some(list) = g.get_mut(&key) {
            list.retain(|tx| !tx.is_closed());
            if list.is_empty() {
                g.remove(&key);
            }
        }
    }
}

/// 多阶段监听方优先推送整条隧道配置（含方向翻转预清理、正向监听 -> 反向监听分段等待、纯正向路由 -> 反向拨号 -> 入口转发严格序）。
async fn push_tunnel_rollout(
    state: &Arc<AppState>,
    tunnel: &DirectTunnelRow,
    nodes: &[DirectTunnelNodeRow],
    forwards: &[DirectTunnelForwardRow],
    old_nodes: &[DirectTunnelNodeRow],
    revs: &[(String, i64)],
) {
    let Ok(clients) = state.db.list_clients().await else {
        return;
    };
    let client_map: HashMap<String, ClientRow> =
        clients.into_iter().map(|c| (c.id.clone(), c)).collect();
    let compiled = compile_tunnel_specs(state, tunnel, nodes, forwards, &client_map);

    // 停用状态：合并 nodes 与 old_nodes 去重后按上游 -> 下游逆序发送 ServiceRemove（精确区分 Forward/Reverse 实体类型）
    if !tunnel.enabled {
        let mut seen_entry: HashSet<String> = HashSet::new();
        let mut seen_mid_route: HashSet<(String, i64)> = HashSet::new();
        let mut seen_down: HashSet<(String, i64, &'static str)> = HashSet::new();
        for n in nodes.iter().chain(old_nodes.iter()) {
            let rev = rev_for(revs, &n.client_id);
            match n.role.as_str() {
                "entry" if seen_entry.insert(n.client_id.clone()) => {
                    for f in forwards {
                        send_remove_capable(
                            state,
                            &n.client_id,
                            rev,
                            ENTITY_TUNNEL_FORWARD,
                            f.id as u64,
                        )
                        .await;
                    }
                    send_remove_capable(
                        state,
                        &n.client_id,
                        rev,
                        ENTITY_TUNNEL_ROUTE,
                        route_id_for(tunnel.id, 0),
                    )
                    .await;
                }
                "middle" => {
                    if seen_mid_route.insert((n.client_id.clone(), n.hop_index)) {
                        send_remove_capable(
                            state,
                            &n.client_id,
                            rev,
                            ENTITY_TUNNEL_ROUTE,
                            route_id_for(tunnel.id, n.hop_index),
                        )
                        .await;
                    }
                    let et = node_downstream_entity_type(n);
                    if seen_down.insert((n.client_id.clone(), n.id, et)) {
                        send_remove_capable(state, &n.client_id, rev, et, n.id as u64).await;
                    }
                }
                "exit" => {
                    let et = node_downstream_entity_type(n);
                    if seen_down.insert((n.client_id.clone(), n.id, et)) {
                        send_remove_capable(state, &n.client_id, rev, et, n.id as u64).await;
                    }
                }
                _ => {}
            }
        }
        return;
    }

    // Phase 0（预清理）：移除被替换/摘除的旧节点实体，以及同节点发生 Forward<->Reverse 方向翻转的旧实体
    let new_by_id: HashMap<i64, &DirectTunnelNodeRow> = nodes.iter().map(|n| (n.id, n)).collect();
    let new_entries: HashSet<&str> = nodes
        .iter()
        .filter(|n| n.role == "entry")
        .map(|n| n.client_id.as_str())
        .collect();
    for old in old_nodes {
        let rev = rev_for(revs, &old.client_id);
        if old.role == "entry" && !new_entries.contains(old.client_id.as_str()) {
            for f in forwards {
                send_remove_capable(
                    state,
                    &old.client_id,
                    rev,
                    ENTITY_TUNNEL_FORWARD,
                    f.id as u64,
                )
                .await;
            }
            send_remove_capable(
                state,
                &old.client_id,
                rev,
                ENTITY_TUNNEL_ROUTE,
                route_id_for(tunnel.id, 0),
            )
            .await;
        }
        if old.role == "middle" || old.role == "exit" {
            match new_by_id.get(&old.id) {
                None => {
                    if old.role == "middle" {
                        send_remove_capable(
                            state,
                            &old.client_id,
                            rev,
                            ENTITY_TUNNEL_ROUTE,
                            route_id_for(tunnel.id, old.hop_index),
                        )
                        .await;
                    }
                    send_remove_capable(
                        state,
                        &old.client_id,
                        rev,
                        node_downstream_entity_type(old),
                        old.id as u64,
                    )
                    .await;
                }
                Some(cur) if cur.resolved_connect_mode != old.resolved_connect_mode => {
                    send_remove_capable(
                        state,
                        &old.client_id,
                        rev,
                        node_downstream_entity_type(old),
                        old.id as u64,
                    )
                    .await;
                }
                _ => {}
            }
        }
    }

    // Phase 1a：先推并有界等待全部正向 RelayListener（从最大 hop 往 hop 1）
    let mut relay_nodes: Vec<&DirectTunnelNodeRow> = nodes
        .iter()
        .filter(|n| {
            (n.role == "middle" || n.role == "exit") && n.resolved_connect_mode == "forward"
        })
        .collect();
    relay_nodes.sort_by_key(|a| std::cmp::Reverse(a.hop_index));

    let mut phase1a_waiters = Vec::new();
    let mut phase1a_keys: Vec<(String, u64, String)> = Vec::new();
    for n in &relay_nodes {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        for l in &specs.listeners {
            if l.id != n.id as u64 {
                continue;
            }
            if !l.enabled {
                send_remove_capable(state, &n.client_id, rev, ENTITY_RELAY_LISTENER, l.id).await;
                continue;
            }
            let Some(sess) = capable_session(state, &n.client_id) else {
                continue;
            };
            if l.use_shared_relay && !sess.has_capability(CAPABILITY_REVERSE_SHARED_RELAY) {
                continue;
            }
            let key = (ENTITY_RELAY_LISTENER.to_string(), l.id, n.client_id.clone());
            let rx =
                register_rollout_waiter(state, ENTITY_RELAY_LISTENER, l.id, &n.client_id).await;
            if send_update_capable(
                state,
                &n.client_id,
                rev,
                SyncEntity::RelayListener(Box::new(l.clone())),
            )
            .await
            {
                phase1a_keys.push(key);
                phase1a_waiters.push(rx);
            } else {
                drop(rx);
                let mut g = state.direct_tunnels.rollout_waiters.lock().await;
                if let Some(list) = g.get_mut(&key) {
                    list.retain(|tx| !tx.is_closed());
                    if list.is_empty() {
                        g.remove(&key);
                    }
                }
            }
        }
    }
    wait_phase_waiters(state, phase1a_waiters, phase1a_keys).await;

    // Phase 1b：再推并有界等待所有含 reverse_listen 的上游 TunnelRoute（确保被动反向监听方先于下游 ReverseDial 就绪）
    let mut route_nodes: Vec<&DirectTunnelNodeRow> = nodes
        .iter()
        .filter(|n| n.role == "middle" || n.role == "entry")
        .collect();
    route_nodes.sort_by_key(|a| std::cmp::Reverse(a.hop_index));

    let mut phase1b_waiters = Vec::new();
    let mut phase1b_keys: Vec<(String, u64, String)> = Vec::new();
    let mut blocked_routes_by_client: HashMap<String, HashSet<u64>> = HashMap::new();

    for n in &route_nodes {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        for r in &specs.routes {
            if r.reverse_listen.is_none() {
                continue;
            }
            if !r.enabled {
                send_remove_capable(state, &n.client_id, rev, ENTITY_TUNNEL_ROUTE, r.id).await;
                continue;
            }
            let Some(sess) = capable_session(state, &n.client_id) else {
                continue;
            };
            if !sess.has_capability(CAPABILITY_REVERSE_SHARED_RELAY) {
                blocked_routes_by_client
                    .entry(n.client_id.clone())
                    .or_default()
                    .insert(r.id);
                continue;
            }
            let key = (ENTITY_TUNNEL_ROUTE.to_string(), r.id, n.client_id.clone());
            let rx = register_rollout_waiter(state, ENTITY_TUNNEL_ROUTE, r.id, &n.client_id).await;
            if send_update_capable(
                state,
                &n.client_id,
                rev,
                SyncEntity::TunnelRoute(Box::new(r.clone())),
            )
            .await
            {
                phase1b_keys.push(key);
                phase1b_waiters.push(rx);
            } else {
                drop(rx);
                let mut g = state.direct_tunnels.rollout_waiters.lock().await;
                if let Some(list) = g.get_mut(&key) {
                    list.retain(|tx| !tx.is_closed());
                    if list.is_empty() {
                        g.remove(&key);
                    }
                }
            }
        }
    }
    wait_phase_waiters(state, phase1b_waiters, phase1b_keys).await;

    // Phase 2.1：推送纯正向 TunnelRoute（先于 ReverseDial，消除无入站跳板机 middle 的 next route not ready 窗口）
    for n in &route_nodes {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        for r in &specs.routes {
            if r.reverse_listen.is_some() {
                continue;
            }
            if r.enabled {
                let needs_v2 = r
                    .peers
                    .iter()
                    .any(|p| p.connect_mode == PeerLinkMode::Reverse);
                if needs_v2
                    && capable_session(state, &n.client_id)
                        .is_some_and(|s| !s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY))
                {
                    blocked_routes_by_client
                        .entry(n.client_id.clone())
                        .or_default()
                        .insert(r.id);
                    continue;
                }
                send_update_capable(
                    state,
                    &n.client_id,
                    rev,
                    SyncEntity::TunnelRoute(Box::new(r.clone())),
                )
                .await;
            } else {
                send_remove_capable(state, &n.client_id, rev, ENTITY_TUNNEL_ROUTE, r.id).await;
            }
        }
    }

    // Phase 2.2：推送反向拨号器 ReverseDial（从最大 hop 往 hop 1）
    let mut rev_dial_nodes: Vec<&DirectTunnelNodeRow> = nodes
        .iter()
        .filter(|n| {
            (n.role == "middle" || n.role == "exit") && n.resolved_connect_mode == "reverse"
        })
        .collect();
    rev_dial_nodes.sort_by_key(|a| std::cmp::Reverse(a.hop_index));
    for n in &rev_dial_nodes {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        for rd in &specs.reverse_dialers {
            if rd.id == n.id as u64 {
                if rd.enabled {
                    send_update_capable(
                        state,
                        &n.client_id,
                        rev,
                        SyncEntity::ReverseDial(Box::new(rd.clone())),
                    )
                    .await;
                } else {
                    send_remove_capable(state, &n.client_id, rev, ENTITY_REVERSE_DIAL, rd.id).await;
                }
            }
        }
    }

    // Phase 2.3：最后推送入口 TunnelForward
    for n in nodes.iter().filter(|n| n.role == "entry") {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        let blocked = blocked_routes_by_client.get(&n.client_id);
        for f in &specs.forwards {
            if blocked.is_some_and(|b| b.contains(&f.route_id)) {
                continue;
            }
            if f.enabled {
                send_update_capable(
                    state,
                    &n.client_id,
                    rev,
                    SyncEntity::TunnelForward(Box::new(f.clone())),
                )
                .await;
            } else {
                send_remove_capable(state, &n.client_id, rev, ENTITY_TUNNEL_FORWARD, f.id).await;
            }
        }
    }
}

// ---------------- 隧道 CRUD & 轮换 & 诊断 ----------------

pub async fn create_tunnel(
    state: &Arc<AppState>,
    req: UpsertTunnelReq,
) -> Result<DirectTunnelView, (i32, String)> {
    // 遵循全局锁序：新建尚无 tunnel_id -> port_alloc_lock -> client serial_locks -> db_tx
    let _port_g = state.direct_tunnels.lock_port_alloc().await;
    let client_ids: Vec<String> = req.nodes.iter().map(|n| n.client_id.clone()).collect();
    let _cli_g = lock_clients(state, &client_ids).await;

    let prep = validate_and_prepare_tunnel(state, None, &req, &[], &[]).await?;
    let (tid, revs) = state
        .db
        .create_direct_tunnel_with_nodes(&prep.tunnel, &prep.nodes, &prep.affected_clients)
        .await
        .map_err(|e| (500, format!("创建隧道失败: {e}")))?;

    for cid in &prep.affected_clients {
        state.bump_cfg_gen(cid);
    }
    drop(_cli_g);
    drop(_port_g);

    if let (Ok(Some(t)), Ok(nodes)) = (
        state.db.get_direct_tunnel(tid).await,
        state.db.list_direct_tunnel_nodes(tid).await,
    ) {
        push_tunnel_rollout(state, &t, &nodes, &[], &[], &revs).await;
    }
    state
        .events
        .emit(
            "info",
            "direct_tunnel",
            &format!("直连隧道已创建:{}", prep.tunnel.name),
        )
        .await;
    get_tunnel_view(state, tid)
        .await
        .map_err(|e| (500, e))?
        .ok_or_else(|| (500, "创建后读取隧道失败".into()))
}

pub async fn update_tunnel(
    state: &Arc<AppState>,
    id: i64,
    req: UpsertTunnelReq,
) -> Result<DirectTunnelView, (i32, String)> {
    let _tun_g = state.direct_tunnels.lock_tunnels(&[id]).await;
    let _port_g = state.direct_tunnels.lock_port_alloc().await;

    let existing_nodes = state
        .db
        .list_direct_tunnel_nodes(id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let mut lock_cids: Vec<String> = req.nodes.iter().map(|n| n.client_id.clone()).collect();
    for n in &existing_nodes {
        lock_cids.push(n.client_id.clone());
    }
    let _cli_g = lock_clients(state, &lock_cids).await;

    let Some(old_tunnel) = state
        .db
        .get_direct_tunnel(id)
        .await
        .map_err(|e| (500, format!("{e}")))?
    else {
        return Err((4104, "隧道不存在".into()));
    };
    let was_enabled = old_tunnel.enabled;
    let existing_forwards = state
        .db
        .list_direct_forwards(Some(id))
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let prep =
        validate_and_prepare_tunnel(state, Some(id), &req, &existing_nodes, &existing_forwards)
            .await?;

    let (updated, revs) = state
        .db
        .update_direct_tunnel_with_nodes(id, &prep.tunnel, &prep.nodes, &prep.affected_clients)
        .await
        .map_err(|e| (500, format!("更新隧道失败: {e}")))?;
    if !updated {
        return Err((4104, "隧道不存在".into()));
    }
    for cid in &prep.affected_clients {
        state.bump_cfg_gen(cid);
    }
    let old_entry_set: HashSet<&str> = existing_nodes
        .iter()
        .filter(|n| n.role == "entry")
        .map(|n| n.client_id.as_str())
        .collect();
    let new_entry_set: HashSet<&str> = prep
        .nodes
        .iter()
        .filter(|n| n.role == "entry")
        .map(|n| n.client_id.as_str())
        .collect();
    let entries_changed = old_entry_set != new_entry_set;
    // 仅清理本隧道的旧状态缓存（按 new_entry_set 精确清理，同时覆盖入口摘除与 entry->middle/exit 角色迁移）
    {
        let old_node_ids: HashSet<u64> = existing_nodes.iter().map(|n| n.id as u64).collect();
        let fwd_ids: HashSet<u64> = existing_forwards.iter().map(|f| f.id as u64).collect();
        let tunnel_disabled = !prep.tunnel.enabled;
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, cid), _| match et.as_str() {
            ENTITY_RELAY_LISTENER | ENTITY_REVERSE_DIAL => !old_node_ids.contains(eid),
            ENTITY_TUNNEL_ROUTE => (*eid >> 4) != id as u64,
            ENTITY_TUNNEL_FORWARD => {
                !(fwd_ids.contains(eid)
                    && (tunnel_disabled || !new_entry_set.contains(cid.as_str())))
            }
            _ => true,
        });
    }
    if !prep.tunnel.enabled {
        for f in &existing_forwards {
            state
                .direct_tunnels
                .clear_active_conns_for_forward(&state.metrics, id, f.id);
            let _ = state
                .db
                .update_direct_forward_runtime(f.id, "stopped", "")
                .await;
        }
    } else if entries_changed {
        for f in &existing_forwards {
            state.direct_tunnels.clear_active_conns_for_forward_clients(
                &state.metrics,
                id,
                f.id,
                |cid| !new_entry_set.contains(cid),
            );
        }
    }
    drop(_cli_g);
    drop(_port_g);

    if let (Ok(Some(t)), Ok(nodes), Ok(forwards)) = (
        state.db.get_direct_tunnel(id).await,
        state.db.list_direct_tunnel_nodes(id).await,
        state.db.list_direct_forwards(Some(id)).await,
    ) {
        // 推送前先同步重聚转发与隧道状态（确保新增入口或 false->true 启用时 DB 与 entry_statuses 严格对齐）
        if t.enabled && (entries_changed || !was_enabled) {
            for f in &forwards {
                aggregate_forward_status(state, f.id, &nodes).await;
            }
            aggregate_tunnel_status(state, id).await;
        }
        push_tunnel_rollout(state, &t, &nodes, &forwards, &existing_nodes, &revs).await;
    }
    state
        .events
        .emit(
            "info",
            "direct_tunnel",
            &format!("直连隧道已更新:{}", prep.tunnel.name),
        )
        .await;
    get_tunnel_view(state, id)
        .await
        .map_err(|e| (500, e))?
        .ok_or_else(|| (4104, "隧道不存在".into()))
}

pub async fn set_tunnel_enabled(
    state: &Arc<AppState>,
    id: i64,
    enabled: bool,
) -> Result<(), (i32, String)> {
    let _tun_g = state.direct_tunnels.lock_tunnels(&[id]).await;
    let nodes = state
        .db
        .list_direct_tunnel_nodes(id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let cids: Vec<String> = nodes.iter().map(|n| n.client_id.clone()).collect();
    let _cli_g = lock_clients(state, &cids).await;

    let (ok, revs) = state
        .db
        .set_direct_tunnel_enabled(id, enabled, &cids)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    if !ok {
        return Err((4104, "隧道不存在".into()));
    }
    for cid in &cids {
        state.bump_cfg_gen(cid);
    }
    let forwards = state
        .db
        .list_direct_forwards(Some(id))
        .await
        .unwrap_or_default();
    // 清理本隧道及关联转发规则的陈旧节点状态缓存，防止离线节点残留 running 污染重启用聚合
    {
        let node_ids: HashSet<u64> = nodes.iter().map(|n| n.id as u64).collect();
        let fwd_ids: HashSet<u64> = forwards.iter().map(|f| f.id as u64).collect();
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, _), _| match et.as_str() {
            ENTITY_RELAY_LISTENER | ENTITY_REVERSE_DIAL => !node_ids.contains(eid),
            ENTITY_TUNNEL_ROUTE => (*eid >> 4) != id as u64,
            ENTITY_TUNNEL_FORWARD => !fwd_ids.contains(eid),
            _ => true,
        });
    }
    if !enabled {
        // 停用隧道时同步把名下转发规则运行时状态置为 stopped（不改 enabled 位）并清理活跃连接计数与 Prometheus gauge
        for f in &forwards {
            state
                .direct_tunnels
                .clear_active_conns_for_forward(&state.metrics, id, f.id);
            let _ = state
                .db
                .update_direct_forward_runtime(f.id, "stopped", "")
                .await;
        }
    }
    drop(_cli_g);

    if let Ok(Some(t)) = state.db.get_direct_tunnel(id).await {
        if enabled {
            for f in &forwards {
                aggregate_forward_status(state, f.id, &nodes).await;
            }
            aggregate_tunnel_status(state, id).await;
        }
        push_tunnel_rollout(state, &t, &nodes, &forwards, &[], &revs).await;
    }
    state
        .events
        .emit(
            "info",
            "direct_tunnel",
            &format!(
                "直连隧道 {} 已{}",
                id,
                if enabled { "启用" } else { "停用" }
            ),
        )
        .await;
    Ok(())
}

pub async fn delete_tunnel(state: &Arc<AppState>, id: i64) -> Result<(), (i32, String)> {
    let _tun_g = state.direct_tunnels.lock_tunnels(&[id]).await;
    let nodes = state
        .db
        .list_direct_tunnel_nodes(id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let forwards = state
        .db
        .list_direct_forwards(Some(id))
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let cids: Vec<String> = nodes.iter().map(|n| n.client_id.clone()).collect();
    let _cli_g = lock_clients(state, &cids).await;

    let (deleted, revs) = state
        .db
        .delete_direct_tunnel(id, &cids)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    if !deleted {
        return Err((4104, "隧道不存在".into()));
    }
    for cid in &cids {
        state.bump_cfg_gen(cid);
    }
    // 清理关联转发的活跃指标与状态缓存
    for f in &forwards {
        state
            .direct_tunnels
            .active_conns_live
            .retain(|(fid, _), _| *fid != f.id);
        state.metrics.remove_direct_forward_metrics(id, f.id);
        state
            .direct_tunnels
            .traffic_buffer
            .lock()
            .await
            .remove(&f.id);
        state.direct_tunnels.reset_epochs.lock().await.remove(&f.id);
    }
    {
        let node_id_set: HashSet<u64> = nodes.iter().map(|n| n.id as u64).collect();
        let fwd_id_set: HashSet<u64> = forwards.iter().map(|f| f.id as u64).collect();
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, _), _| match et.as_str() {
            ENTITY_RELAY_LISTENER | ENTITY_REVERSE_DIAL => !node_id_set.contains(eid),
            ENTITY_TUNNEL_FORWARD => !fwd_id_set.contains(eid),
            ENTITY_TUNNEL_ROUTE => (*eid >> 4) != id as u64,
            _ => true,
        });
    }
    drop(_cli_g);

    // 逆序（上游 -> 下游）向在线具备 capability 的客户端发送 ServiceRemove（精确区分 Forward/Reverse 实体类型）
    for n in nodes.iter().filter(|n| n.role == "entry") {
        let rev = rev_for(&revs, &n.client_id);
        for f in &forwards {
            send_remove_capable(state, &n.client_id, rev, ENTITY_TUNNEL_FORWARD, f.id as u64).await;
        }
        send_remove_capable(
            state,
            &n.client_id,
            rev,
            ENTITY_TUNNEL_ROUTE,
            route_id_for(id, 0),
        )
        .await;
    }
    for n in nodes.iter().filter(|n| n.role == "middle") {
        let rev = rev_for(&revs, &n.client_id);
        send_remove_capable(
            state,
            &n.client_id,
            rev,
            ENTITY_TUNNEL_ROUTE,
            route_id_for(id, n.hop_index),
        )
        .await;
        send_remove_capable(
            state,
            &n.client_id,
            rev,
            node_downstream_entity_type(n),
            n.id as u64,
        )
        .await;
    }
    for n in nodes.iter().filter(|n| n.role == "exit") {
        let rev = rev_for(&revs, &n.client_id);
        send_remove_capable(
            state,
            &n.client_id,
            rev,
            node_downstream_entity_type(n),
            n.id as u64,
        )
        .await;
    }
    state
        .events
        .emit("warn", "direct_tunnel", &format!("直连隧道已删除:{id}"))
        .await;
    Ok(())
}

/// 零中断双密钥轮换（R3.3）：
/// 1. 为所有 middle/exit 节点生成新密钥，写入 DB（旧密钥移入 `auth_secret_old`，`auth_version += 1`）；
/// 2. 两阶段推送：先推下游 `RelayListener`（双密钥接受），再推上游 `TunnelRoute`（切新密钥）；
/// 3. 排期 60s 后条件清理（`WHERE id=?1 AND auth_version=?2`），清理成功再热更新下游监听器移除 `auth_secret_old`。
pub async fn rotate_tunnel_secrets(
    state: &Arc<AppState>,
    id: i64,
) -> Result<Vec<(i64, i64)>, (i32, String)> {
    let _tun_g = state.direct_tunnels.lock_tunnels(&[id]).await;
    let Some(_tunnel) = state
        .db
        .get_direct_tunnel(id)
        .await
        .map_err(|e| (500, format!("{e}")))?
    else {
        return Err((4104, "隧道不存在".into()));
    };
    let nodes = state
        .db
        .list_direct_tunnel_nodes(id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let cids: Vec<String> = nodes.iter().map(|n| n.client_id.clone()).collect();
    let _cli_g = lock_clients(state, &cids).await;

    let pairs: Vec<(i64, String)> = nodes
        .iter()
        .filter(|n| n.role == "middle" || n.role == "exit")
        .map(|n| (n.id, generate_node_secret()))
        .collect();
    let (versions, revs) = state
        .db
        .rotate_direct_tunnel_secrets(id, &pairs, &cids)
        .await
        .map_err(|e| (500, format!("轮换密钥失败: {e}")))?;
    for cid in &cids {
        state.bump_cfg_gen(cid);
    }
    drop(_cli_g);

    if let (Ok(Some(t)), Ok(new_nodes), Ok(forwards)) = (
        state.db.get_direct_tunnel(id).await,
        state.db.list_direct_tunnel_nodes(id).await,
        state.db.list_direct_forwards(Some(id)).await,
    ) {
        push_tunnel_rollout(state, &t, &new_nodes, &forwards, &[], &revs).await;
    }

    // 排期 60s 后条件清理 auth_secret_old（携带 target_auth_version 防连续轮换误清）
    let st_bg = state.clone();
    let versions_bg = versions.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = st_bg.shutdown.cancelled() => return,
            _ = tokio::time::sleep(SECRET_ROTATE_GRACE) => {}
        }
        cleanup_rotated_tunnel_old_secrets(&st_bg, id, &versions_bg).await;
    });

    state
        .events
        .emit(
            "warn",
            "direct_tunnel",
            &format!("直连隧道 {} 密钥已轮换", id),
        )
        .await;
    Ok(versions)
}

/// 60s 宽限期满后按 `target_auth_version` 条件清理 `auth_secret_old`，
/// 并在确实发生清理时同步刷新全部正向 `RelayListener` 与反向监听方（`entry`/`middle`）`TunnelRoute`。
async fn cleanup_rotated_tunnel_old_secrets(
    state: &Arc<AppState>,
    id: i64,
    versions: &[(i64, i64)],
) -> bool {
    let _tun_g = state.direct_tunnels.lock_tunnels(&[id]).await;
    let mut any_cleared = false;
    for (node_id, target_ver) in versions {
        match state
            .db
            .clear_node_old_secret_if_version(*node_id, *target_ver)
            .await
        {
            Ok(true) => any_cleared = true,
            Ok(false) => {
                debug!(
                    node_id,
                    target_ver, "skip stale old-secret cleanup (version advanced)"
                );
            }
            Err(e) => {
                warn!(node_id, error = %e, "clear_node_old_secret_if_version failed");
            }
        }
    }
    if any_cleared {
        if let (Ok(Some(t)), Ok(new_nodes), Ok(clients)) = (
            state.db.get_direct_tunnel(id).await,
            state.db.list_direct_tunnel_nodes(id).await,
            state.db.list_clients().await,
        ) {
            let cmap: HashMap<String, ClientRow> =
                clients.into_iter().map(|c| (c.id.clone(), c)).collect();
            let compiled = compile_tunnel_specs(state, &t, &new_nodes, &[], &cmap);
            // 同时刷新正向监听方 RelayListener 与反向监听方（entry/middle）TunnelRoute，彻底移除 auth_secret_old
            let mut entities_by_cid: BTreeMap<String, Vec<SyncEntity>> = BTreeMap::new();
            for n in &new_nodes {
                let Some(specs) = compiled.get(&n.client_id) else {
                    continue;
                };
                if (n.role == "middle" || n.role == "exit") && n.resolved_connect_mode == "forward"
                {
                    for l in &specs.listeners {
                        if l.id == n.id as u64 && l.enabled {
                            entities_by_cid
                                .entry(n.client_id.clone())
                                .or_default()
                                .push(SyncEntity::RelayListener(Box::new(l.clone())));
                        }
                    }
                }
                if n.role == "entry" || n.role == "middle" {
                    let rid = route_id_for(id, n.hop_index);
                    for r in &specs.routes {
                        if r.id == rid
                            && r.enabled
                            && (r.reverse_listen.is_some()
                                || r.peers
                                    .iter()
                                    .any(|p| p.connect_mode == PeerLinkMode::Reverse))
                        {
                            entities_by_cid
                                .entry(n.client_id.clone())
                                .or_default()
                                .push(SyncEntity::TunnelRoute(Box::new(r.clone())));
                        }
                    }
                }
            }
            let target_cids: Vec<String> = entities_by_cid.keys().cloned().collect();
            let mut to_push: Vec<(String, u64, SyncEntity)> = Vec::new();
            if !target_cids.is_empty() {
                let _cli_g = lock_clients(state, &target_cids).await;
                for (cid, ents) in entities_by_cid {
                    let rev = state.db.bump_revision(&cid).await.unwrap_or(0);
                    state.bump_cfg_gen(&cid);
                    for ent in ents {
                        to_push.push((cid.clone(), rev, ent));
                    }
                }
            }
            for (cid, rev, ent) in to_push {
                send_update_capable(state, &cid, rev, ent).await;
            }
        }
    }
    any_cleared
}

/// 按转发规则执行全链路分段诊断：自动带入规则绑定的全部 `remote_addrs`，无需手工填写目标地址。
pub async fn diagnose_forward(
    state: &Arc<AppState>,
    forward_id: i64,
) -> Result<TunnelDiagnoseResponse, (i32, String)> {
    let Some(fwd) = state
        .db
        .get_direct_forward(forward_id)
        .await
        .map_err(|e| (500, format!("{e}")))?
    else {
        return Err((4204, "转发规则不存在".into()));
    };
    diagnose_tunnel_inner(state, fwd.tunnel_id, fwd.remote_addrs.clone(), Some(&fwd)).await
}

/// 分段诊断（R3.3 / R3.4）：限频 + 向具备 capability 的参与节点下发 `TUNNEL_DIAGNOSE` 并收集回报。
pub async fn diagnose_tunnel(
    state: &Arc<AppState>,
    tunnel_id: i64,
    target_addr: Option<String>,
) -> Result<TunnelDiagnoseResponse, (i32, String)> {
    let targets: Vec<String> = target_addr
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .into_iter()
        .collect();
    diagnose_tunnel_inner(state, tunnel_id, targets, None).await
}

async fn diagnose_tunnel_inner(
    state: &Arc<AppState>,
    tunnel_id: i64,
    raw_targets: Vec<String>,
    forward: Option<&DirectTunnelForwardRow>,
) -> Result<TunnelDiagnoseResponse, (i32, String)> {
    let mut clean_targets = Vec::with_capacity(raw_targets.len());
    for raw in raw_targets {
        let t = raw.trim().to_string();
        if t.is_empty() {
            continue;
        }
        validate_remote_addr(&t).map_err(|e| (4102, e))?;
        if !clean_targets.contains(&t) {
            clean_targets.push(t);
        }
    }
    let primary_target = clean_targets.first().cloned();
    // 先校验隧道存在再进入限频器，防止以不存在的随机 tunnel_id 撑大限频 map
    if state
        .db
        .get_direct_tunnel(tunnel_id)
        .await
        .map_err(|e| (500, format!("{e}")))?
        .is_none()
    {
        return Err((4104, "隧道不存在".into()));
    }
    if state
        .direct_tunnels
        .diagnose_limiter
        .check_key(&tunnel_id)
        .is_err()
    {
        return Err((429, "诊断操作过于频繁，请稍后再试".into()));
    }
    let nodes = state
        .db
        .list_direct_tunnel_nodes(tunnel_id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let clients = state
        .db
        .list_clients()
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let cname: HashMap<String, String> = clients.into_iter().map(|c| (c.id, c.name)).collect();

    let request_id = state
        .direct_tunnels
        .next_diagnose_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut waiters: Vec<(DirectTunnelNodeRow, oneshot::Receiver<TunnelProbeReport>)> = Vec::new();
    let mut pre_reports: HashMap<String, DiagnoseNodeReport> = HashMap::new();

    let reverse_hops: HashSet<i64> = nodes
        .iter()
        .filter(|n| n.resolved_connect_mode == "reverse" && n.hop_index > 0)
        .map(|n| n.hop_index - 1)
        .collect();
    for n in &nodes {
        let name = cname
            .get(&n.client_id)
            .cloned()
            .unwrap_or_else(|| n.client_id.clone());
        let Some(sess) = state.sessions.get(&n.client_id) else {
            pre_reports.insert(
                n.client_id.clone(),
                DiagnoseNodeReport {
                    node_id: n.id,
                    client_id: n.client_id.clone(),
                    client_name: name,
                    role: n.role.clone(),
                    hop_index: n.hop_index,
                    status: "offline".into(),
                    message: "节点离线".into(),
                    results: Vec::new(),
                },
            );
            continue;
        };
        if !sess.has_capability("direct_tunnel") {
            pre_reports.insert(
                n.client_id.clone(),
                DiagnoseNodeReport {
                    node_id: n.id,
                    client_id: n.client_id.clone(),
                    client_name: name,
                    role: n.role.clone(),
                    hop_index: n.hop_index,
                    status: "unsupported".into(),
                    message: "客户端版本不支持直连隧道能力".into(),
                    results: Vec::new(),
                },
            );
            continue;
        }
        let needs_v2 = n.resolved_connect_mode == "reverse"
            || n.use_shared_relay
            || n.reverse_use_shared_relay
            || reverse_hops.contains(&n.hop_index);
        if needs_v2 && !sess.has_capability(CAPABILITY_REVERSE_SHARED_RELAY) {
            pre_reports.insert(
                n.client_id.clone(),
                DiagnoseNodeReport {
                    node_id: n.id,
                    client_id: n.client_id.clone(),
                    client_name: name,
                    role: n.role.clone(),
                    hop_index: n.hop_index,
                    status: "unsupported".into(),
                    message: "客户端版本不支持反向建链/共享中继口能力".into(),
                    results: Vec::new(),
                },
            );
            continue;
        }
        let (tx, rx) = oneshot::channel();
        state
            .direct_tunnels
            .probe_waiters
            .lock()
            .await
            .insert((request_id, n.client_id.clone()), tx);
        let diag = TunnelDiagnose {
            request_id,
            tunnel_id: tunnel_id as u64,
            target_addr: if n.role == "exit" {
                primary_target.clone().unwrap_or_default()
            } else {
                String::new()
            },
            target_addrs: if n.role == "exit" {
                clean_targets.clone()
            } else {
                Vec::new()
            },
            timeout_ms: 5000,
        };
        if sess
            .send_bounded(ServerMessage::TunnelDiagnose(diag), CONTROL_SEND_TIMEOUT)
            .await
        {
            waiters.push((n.clone(), rx));
        } else {
            state
                .direct_tunnels
                .probe_waiters
                .lock()
                .await
                .remove(&(request_id, n.client_id.clone()));
            pre_reports.insert(
                n.client_id.clone(),
                DiagnoseNodeReport {
                    node_id: n.id,
                    client_id: n.client_id.clone(),
                    client_name: name,
                    role: n.role.clone(),
                    hop_index: n.hop_index,
                    status: "error".into(),
                    message: "诊断指令下发超时".into(),
                    results: Vec::new(),
                },
            );
        }
    }

    let collected = futures::future::join_all(waiters.into_iter().map(|(n, rx)| {
        let req_id = request_id;
        let st = state.clone();
        let name = cname
            .get(&n.client_id)
            .cloned()
            .unwrap_or_else(|| n.client_id.clone());
        async move {
            match tokio::time::timeout(DIAGNOSE_WAIT_TIMEOUT, rx).await {
                Ok(Ok(report)) => {
                    let all_ok = report.results.iter().all(|r| r.ok);
                    DiagnoseNodeReport {
                        node_id: n.id,
                        client_id: n.client_id,
                        client_name: name,
                        role: n.role,
                        hop_index: n.hop_index,
                        status: if all_ok { "ok".into() } else { "failed".into() },
                        message: if all_ok {
                            "探测正常".into()
                        } else {
                            "部分探测失败".into()
                        },
                        results: report.results,
                    }
                }
                _ => {
                    st.direct_tunnels
                        .probe_waiters
                        .lock()
                        .await
                        .remove(&(req_id, n.client_id.clone()));
                    DiagnoseNodeReport {
                        node_id: n.id,
                        client_id: n.client_id,
                        client_name: name,
                        role: n.role,
                        hop_index: n.hop_index,
                        status: "timeout".into(),
                        message: "等待节点探测回报超时".into(),
                        results: Vec::new(),
                    }
                }
            }
        }
    }))
    .await;

    let mut report_map: HashMap<String, DiagnoseNodeReport> = pre_reports;
    for r in collected {
        report_map.insert(r.client_id.clone(), r);
    }
    let mut ordered = Vec::with_capacity(nodes.len());
    for n in &nodes {
        if let Some(rep) = report_map.remove(&n.client_id) {
            ordered.push(rep);
        }
    }
    let preferred_exit_node_ids = forward
        .map(|f| resolve_preferred_exit_node_ids(&f.preferred_exit_client_ids, &nodes))
        .unwrap_or_default();
    Ok(TunnelDiagnoseResponse {
        tunnel_id,
        forward_id: forward.map(|f| f.id),
        forward_name: forward.map(|f| f.name.clone()),
        listen_port: forward.map(|f| f.listen_port),
        request_id,
        target_addr: primary_target,
        target_addrs: clean_targets,
        preferred_exit_node_ids,
        nodes: ordered,
    })
}

pub async fn on_probe_report(state: &AppState, sess: &Session, report: TunnelProbeReport) {
    let waiter = state
        .direct_tunnels
        .probe_waiters
        .lock()
        .await
        .remove(&(report.request_id, sess.client_id.clone()));
    if let Some(tx) = waiter {
        let _ = tx.send(report);
    }
}

// ---------------- 转发规则 CRUD & 端口重分配 & 流量归零 ----------------

fn validate_forward_fields(req: &UpsertForwardReq) -> Result<(), (i32, String)> {
    let name = req.name.trim();
    if name.is_empty() || name.len() > 64 {
        return Err((4201, "转发规则名称长度须为 1-64 字符".into()));
    }
    if parse_forward_proto(&req.protocol).is_none() {
        return Err((4202, format!("非法转发协议: {}", req.protocol)));
    }
    if !req.listen_ip.trim().is_empty() && parse_bind_ip(req.listen_ip.trim()).is_none() {
        return Err((4202, format!("监听地址非法: {}", req.listen_ip)));
    }
    if req.remote_addrs.is_empty() {
        return Err((4203, "目标地址列表 remote_addrs 不能为空".into()));
    }
    for a in &req.remote_addrs {
        validate_remote_addr(a).map_err(|e| (4203, e))?;
    }
    if !matches!(
        req.target_strategy.trim().to_ascii_lowercase().as_str(),
        "" | "fifo" | "round" | "rand"
    ) {
        return Err((4202, format!("非法目标选路策略: {}", req.target_strategy)));
    }
    if parse_proxy_proto(&req.proxy_proto_in).is_none()
        || parse_proxy_proto(&req.proxy_proto_out).is_none()
    {
        return Err((4202, "非法 proxy_proto 配置（须为 none/v1/v2）".into()));
    }
    let bw = req.bandwidth_limit.trim();
    if !bw.is_empty() && BandwidthQuantity::parse(bw).is_none() {
        return Err((4202, format!("规则带宽限速格式非法: {bw}")));
    }
    Ok(())
}

/// 在已持有 `tunnel_locks -> port_alloc_lock -> client serial_locks` 的上下文内为转发规则校验或分配入口端口。
#[allow(clippy::too_many_arguments)]
async fn allocate_or_check_forward_port(
    state: &AppState,
    entry_clients: &[ClientRow],
    listen_ip_override: &str,
    proto: &str,
    requested_port: u16,
    exclude_forward_id: Option<i64>,
    avoid_port: Option<u16>,
    mode_override: Option<&str>,
) -> Result<(u16, bool), (i32, String)> {
    if entry_clients.is_empty() {
        return Err((4204, "所属隧道缺少入口节点".into()));
    }
    let l4s: &[&str] = match proto {
        "tcp" => &["tcp"],
        "udp" => &["udp"],
        _ => &["tcp", "udp"],
    };
    let mut ranges = Vec::with_capacity(entry_clients.len());
    let mut occupied_per_client: Vec<(IpAddr, Vec<OccupiedPort>)> =
        Vec::with_capacity(entry_clients.len());
    for cli in entry_clients {
        let rs = PortRangeSet::parse(&cli.port_range).ok_or_else(|| {
            (
                4202,
                format!("入口节点 {} port_range 非法: {}", cli.name, cli.port_range),
            )
        })?;
        let lip = effective_listen_ip(listen_ip_override, cli).map_err(|e| (4202, e))?;
        let occ = state
            .db
            .list_client_occupied_ports(&cli.id, None, exclude_forward_id, None)
            .await
            .map_err(|e| (500, format!("{e}")))?;
        ranges.push(rs);
        occupied_per_client.push((lip, occ));
    }

    if requested_port > 0 {
        for (cli, rs) in entry_clients.iter().zip(ranges.iter()) {
            if !rs.allows_manual(requested_port) {
                return Err((
                    4207,
                    format!(
                        "入口节点 {} 端口范围({})不允许端口 {}",
                        cli.name, cli.port_range, requested_port
                    ),
                ));
            }
        }
        for (cli, (lip, occ)) in entry_clients.iter().zip(occupied_per_client.iter()) {
            if let Some(msg) = has_port_conflict(occ, l4s, *lip, requested_port) {
                return Err((4208, format!("入口节点 {} {msg}", cli.name)));
            }
        }
        return Ok((requested_port, false));
    }

    // 自动分配：求全部入口节点的有效端口范围交集
    let common = PortRangeSet::intersect_for_auto(&ranges);
    if common.is_empty() {
        let details = entry_clients
            .iter()
            .map(|c| {
                let r = if c.port_range.trim().is_empty() {
                    "默认(10000-60000)"
                } else {
                    c.port_range.trim()
                };
                format!("{}({})", c.name, r)
            })
            .collect::<Vec<_>>()
            .join("、");
        return Err((
            4209,
            format!("入口节点端口范围无交集，无法自动分配端口: {details}"),
        ));
    }
    let mode = mode_override
        .filter(|m| matches!(*m, "sequential" | "random"))
        .unwrap_or_else(|| entry_clients[0].port_alloc_mode.as_str());

    let is_free = |p: u16, skip_old: bool| -> bool {
        if skip_old && avoid_port == Some(p) {
            return false;
        }
        occupied_per_client
            .iter()
            .all(|(lip, occ)| has_port_conflict(occ, l4s, *lip, p).is_none())
    };

    let alloc = |skip_old: bool| -> Option<u16> {
        if mode == "random" {
            common.allocate_random(random_alloc_seed(), |p| is_free(p, skip_old))
        } else {
            common.allocate_sequential(|p| is_free(p, skip_old))
        }
    };
    let port = alloc(true)
        .or_else(|| alloc(false))
        .ok_or_else(|| (4209, "入口节点可用端口耗尽".into()))?;
    Ok((port, true))
}

fn normalize_preferred_exits(raw: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(raw.len());
    let mut seen: HashSet<&str> = HashSet::new();
    for item in raw {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        if seen.insert(trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

fn validate_preferred_exits(
    exits: &[String],
    tunnel_nodes: &[DirectTunnelNodeRow],
) -> Result<(), (i32, String)> {
    if exits.is_empty() {
        return Ok(());
    }
    let valid_exits: HashSet<&str> = tunnel_nodes
        .iter()
        .filter(|n| n.role == "exit")
        .map(|n| n.client_id.as_str())
        .collect();
    for cid in exits {
        if !valid_exits.contains(cid.as_str()) {
            return Err((4202, format!("优先出口节点 {cid} 不属于目标隧道的出口节点")));
        }
    }
    Ok(())
}

fn resolve_preferred_exit_node_ids(
    preferred_cids: &[String],
    tunnel_nodes: &[DirectTunnelNodeRow],
) -> Vec<u64> {
    if preferred_cids.is_empty() {
        return Vec::new();
    }
    let exit_id_by_cid: HashMap<&str, u64> = tunnel_nodes
        .iter()
        .filter(|n| n.role == "exit" && n.id > 0)
        .map(|n| (n.client_id.as_str(), n.id as u64))
        .collect();
    let mut out = Vec::with_capacity(preferred_cids.len());
    let mut seen: HashSet<u64> = HashSet::new();
    for cid in preferred_cids {
        if let Some(&nid) = exit_id_by_cid.get(cid.as_str()) {
            if seen.insert(nid) {
                out.push(nid);
            }
        }
    }
    out
}

async fn load_entry_clients(
    state: &AppState,
    tunnel_id: i64,
) -> Result<(DirectTunnelRow, Vec<DirectTunnelNodeRow>, Vec<ClientRow>), (i32, String)> {
    let Some(tunnel) = state
        .db
        .get_direct_tunnel(tunnel_id)
        .await
        .map_err(|e| (500, format!("{e}")))?
    else {
        return Err((4104, "所属隧道不存在".into()));
    };
    let nodes = state
        .db
        .list_direct_tunnel_nodes(tunnel_id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    let mut entries = Vec::new();
    for n in nodes.iter().filter(|n| n.role == "entry") {
        if let Some(c) = state
            .db
            .get_client(&n.client_id)
            .await
            .map_err(|e| (500, format!("{e}")))?
        {
            entries.push(c);
        }
    }
    Ok((tunnel, nodes, entries))
}

async fn push_single_forward(
    state: &Arc<AppState>,
    tunnel: &DirectTunnelRow,
    tunnel_nodes: &[DirectTunnelNodeRow],
    forward: &DirectTunnelForwardRow,
    entry_clients: &[ClientRow],
    revs: &[(String, i64)],
) {
    let hop1_has_reverse = tunnel_nodes
        .iter()
        .any(|n| n.hop_index == 1 && n.resolved_connect_mode == "reverse");
    let preferred_exit_node_ids =
        resolve_preferred_exit_node_ids(&forward.preferred_exit_client_ids, tunnel_nodes);
    for cli in entry_clients {
        let rev = rev_for(revs, &cli.id);
        let enabled = tunnel.enabled && forward.enabled && cli.enabled;
        if enabled {
            if hop1_has_reverse
                && capable_session(state, &cli.id)
                    .is_some_and(|s| !s.has_capability(CAPABILITY_REVERSE_SHARED_RELAY))
            {
                continue;
            }
            let spec = TunnelForwardSpec {
                id: forward.id as u64,
                tunnel_id: tunnel.id as u64,
                route_id: route_id_for(tunnel.id, 0),
                name: forward.name.clone(),
                enabled: true,
                protocol: parse_forward_proto(&forward.protocol).unwrap_or(ForwardProto::TcpUdp),
                bind_addr: effective_listen_ip_str(&forward.listen_ip, cli),
                bind_port: forward.listen_port,
                remote_addrs: forward.remote_addrs.clone(),
                target_strategy: parse_strategy(&forward.target_strategy)
                    .unwrap_or(RouteStrategy::Fifo),
                proxy_proto_in: parse_proxy_proto(&forward.proxy_proto_in)
                    .unwrap_or(ProxyProto::None),
                proxy_proto_out: parse_proxy_proto(&forward.proxy_proto_out)
                    .unwrap_or(ProxyProto::None),
                bandwidth_limit: (!forward.bandwidth_limit.is_empty())
                    .then(|| forward.bandwidth_limit.clone()),
                max_conns: forward.max_conns,
                preferred_exit_node_ids: preferred_exit_node_ids.clone(),
            };
            send_update_capable(
                state,
                &cli.id,
                rev,
                SyncEntity::TunnelForward(Box::new(spec)),
            )
            .await;
        } else {
            send_remove_capable(
                state,
                &cli.id,
                rev,
                ENTITY_TUNNEL_FORWARD,
                forward.id as u64,
            )
            .await;
        }
    }
}

pub async fn create_forward(
    state: &Arc<AppState>,
    req: UpsertForwardReq,
) -> Result<DirectTunnelForwardView, (i32, String)> {
    validate_forward_fields(&req)?;
    let preferred_exits = normalize_preferred_exits(&req.preferred_exit_client_ids);
    let _tun_g = state.direct_tunnels.lock_tunnels(&[req.tunnel_id]).await;
    let _port_g = state.direct_tunnels.lock_port_alloc().await;

    let (tunnel, tnodes, entries) = load_entry_clients(state, req.tunnel_id).await?;
    validate_preferred_exits(&preferred_exits, &tnodes)?;
    let entry_cids: Vec<String> = entries.iter().map(|c| c.id.clone()).collect();
    let _cli_g = lock_clients(state, &entry_cids).await;

    let proto = req.protocol.trim().to_ascii_lowercase();
    let (port, port_auto) = allocate_or_check_forward_port(
        state,
        &entries,
        &req.listen_ip,
        &proto,
        req.listen_port,
        None,
        None,
        None,
    )
    .await?;

    let new_fwd = NewDirectTunnelForward {
        tunnel_id: req.tunnel_id,
        name: req.name.trim().to_string(),
        enabled: req.enabled,
        protocol: proto,
        listen_ip: req.listen_ip.trim().to_string(),
        listen_port: port,
        port_auto,
        remote_addrs: req
            .remote_addrs
            .iter()
            .map(|s| s.trim().to_string())
            .collect(),
        target_strategy: req.target_strategy.trim().to_ascii_lowercase(),
        proxy_proto_in: req.proxy_proto_in.trim().to_ascii_lowercase(),
        proxy_proto_out: req.proxy_proto_out.trim().to_ascii_lowercase(),
        bandwidth_limit: req.bandwidth_limit.trim().to_string(),
        max_conns: req.max_conns,
        remark: req.remark.trim().to_string(),
        preferred_exit_client_ids: preferred_exits,
    };
    let (fid, revs) = state
        .db
        .create_direct_forward(&new_fwd, &entry_cids)
        .await
        .map_err(|e| (500, format!("创建转发规则失败: {e}")))?;
    for cid in &entry_cids {
        state.bump_cfg_gen(cid);
    }
    drop(_cli_g);
    drop(_port_g);

    if let Ok(Some(row)) = state.db.get_direct_forward(fid).await {
        if tunnel.enabled && row.enabled && entries.iter().any(|c| !c.enabled) {
            aggregate_forward_status(state, row.id, &tnodes).await;
        }
        push_single_forward(state, &tunnel, &tnodes, &row, &entries, &revs).await;
    }
    state
        .events
        .emit(
            "info",
            "direct_forward",
            &format!("直连转发规则已创建:{} (:{})", new_fwd.name, port),
        )
        .await;
    get_forward_view(state, fid)
        .await
        .map_err(|e| (500, e))?
        .ok_or_else(|| (500, "创建后读取规则失败".into()))
}

/// 锁后重读转发规则所属 `tunnel_id`（有界最多重试 3 次），消除并发迁移隧道时的锁错目标与孤儿转发竞态。
async fn lock_forward_tunnels(
    state: &AppState,
    id: i64,
    extra_tid: Option<i64>,
) -> Result<(DirectTunnelForwardRow, Vec<OwnedMutexGuard<()>>), (i32, String)> {
    for _ in 0..3 {
        let Some(first) = state
            .db
            .get_direct_forward(id)
            .await
            .map_err(|e| (500, format!("{e}")))?
        else {
            return Err((4204, "转发规则不存在".into()));
        };
        let mut lock_ids = vec![first.tunnel_id];
        if let Some(et) = extra_tid {
            lock_ids.push(et);
        }
        let guards = state.direct_tunnels.lock_tunnels(&lock_ids).await;
        let Some(cur) = state
            .db
            .get_direct_forward(id)
            .await
            .map_err(|e| (500, format!("{e}")))?
        else {
            return Err((4204, "转发规则不存在".into()));
        };
        if cur.tunnel_id == first.tunnel_id {
            return Ok((cur, guards));
        }
        // 并发迁移了 tunnel_id：释放当前锁后按最新 tunnel_id 重试
    }
    Err((409, "转发规则正在被并发修改，请重试".into()))
}

pub async fn update_forward(
    state: &Arc<AppState>,
    id: i64,
    req: UpsertForwardReq,
) -> Result<DirectTunnelForwardView, (i32, String)> {
    validate_forward_fields(&req)?;
    let preferred_exits = normalize_preferred_exits(&req.preferred_exit_client_ids);
    let (old_row, _tun_g) = lock_forward_tunnels(state, id, Some(req.tunnel_id)).await?;
    let _port_g = state.direct_tunnels.lock_port_alloc().await;

    let (_, _, old_entries) = load_entry_clients(state, old_row.tunnel_id)
        .await
        .unwrap_or_else(|_| {
            (
                DirectTunnelRow {
                    id: old_row.tunnel_id,
                    name: String::new(),
                    enabled: false,
                    protocol: "tls".into(),
                    ip_preference: "auto".into(),
                    use_compression: false,
                    allow_private_targets: false,
                    bandwidth_limit: String::new(),
                    runtime_status: "stopped".into(),
                    runtime_message: String::new(),
                    remark: String::new(),
                    created_at: 0,
                    updated_at: 0,
                },
                Vec::new(),
                Vec::new(),
            )
        });
    let (tunnel, new_tnodes, new_entries) = load_entry_clients(state, req.tunnel_id).await?;
    validate_preferred_exits(&preferred_exits, &new_tnodes)?;
    let mut all_cids: Vec<String> = new_entries.iter().map(|c| c.id.clone()).collect();
    for c in &old_entries {
        all_cids.push(c.id.clone());
    }
    let _cli_g = lock_clients(state, &all_cids).await;

    let proto = req.protocol.trim().to_ascii_lowercase();
    let (port, alloc_auto) = allocate_or_check_forward_port(
        state,
        &new_entries,
        &req.listen_ip,
        &proto,
        req.listen_port,
        Some(id),
        None,
        None,
    )
    .await?;
    let port_auto = if req.listen_port > 0
        && req.listen_port == old_row.listen_port
        && req.tunnel_id == old_row.tunnel_id
    {
        old_row.port_auto
    } else {
        alloc_auto
    };

    let upd = NewDirectTunnelForward {
        tunnel_id: req.tunnel_id,
        name: req.name.trim().to_string(),
        enabled: req.enabled,
        protocol: proto,
        listen_ip: req.listen_ip.trim().to_string(),
        listen_port: port,
        port_auto,
        remote_addrs: req
            .remote_addrs
            .iter()
            .map(|s| s.trim().to_string())
            .collect(),
        target_strategy: req.target_strategy.trim().to_ascii_lowercase(),
        proxy_proto_in: req.proxy_proto_in.trim().to_ascii_lowercase(),
        proxy_proto_out: req.proxy_proto_out.trim().to_ascii_lowercase(),
        bandwidth_limit: req.bandwidth_limit.trim().to_string(),
        max_conns: req.max_conns,
        remark: req.remark.trim().to_string(),
        preferred_exit_client_ids: preferred_exits,
    };
    let (ok, revs) = state
        .db
        .update_direct_forward(id, &upd, &all_cids)
        .await
        .map_err(|e| (500, format!("更新转发规则失败: {e}")))?;
    if !ok {
        return Err((4204, "转发规则不存在".into()));
    }
    for cid in &all_cids {
        state.bump_cfg_gen(cid);
    }
    {
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, _), _| !(et == ENTITY_TUNNEL_FORWARD && *eid == id as u64));
    }
    if old_row.tunnel_id != req.tunnel_id {
        // 跨隧道迁移：清空全部入口（含同时属于新旧隧道的共享入口）的活跃连接镜像，并移除旧 (old_tid, id) 指标序列；
        // 若目标规则或目标隧道为停用状态，无需再为目标创建零值序列
        state
            .direct_tunnels
            .active_conns_live
            .retain(|(fid, _), _| *fid != id);
        state
            .metrics
            .remove_direct_forward_metrics(old_row.tunnel_id, id);
    } else if !upd.enabled || !tunnel.enabled {
        state
            .direct_tunnels
            .clear_active_conns_for_forward(&state.metrics, req.tunnel_id, id);
    }
    drop(_cli_g);
    drop(_port_g);

    // 若更换了所属隧道，从旧隧道多余入口移除该规则
    let new_entry_ids: HashSet<&str> = new_entries.iter().map(|c| c.id.as_str()).collect();
    for old_c in &old_entries {
        if !new_entry_ids.contains(old_c.id.as_str()) {
            let rev = rev_for(&revs, &old_c.id);
            send_remove_capable(state, &old_c.id, rev, ENTITY_TUNNEL_FORWARD, id as u64).await;
        }
    }
    if let Ok(Some(row)) = state.db.get_direct_forward(id).await {
        if tunnel.enabled && row.enabled && new_entries.iter().any(|c| !c.enabled) {
            aggregate_forward_status(state, row.id, &new_tnodes).await;
        }
        push_single_forward(state, &tunnel, &new_tnodes, &row, &new_entries, &revs).await;
    }
    get_forward_view(state, id)
        .await
        .map_err(|e| (500, e))?
        .ok_or_else(|| (4204, "转发规则不存在".into()))
}

pub async fn set_forward_enabled(
    state: &Arc<AppState>,
    id: i64,
    enabled: bool,
) -> Result<(), (i32, String)> {
    let (fwd, _tun_g) = lock_forward_tunnels(state, id, None).await?;
    let (tunnel, tnodes, entries) = load_entry_clients(state, fwd.tunnel_id).await?;
    let cids: Vec<String> = entries.iter().map(|c| c.id.clone()).collect();
    let _cli_g = lock_clients(state, &cids).await;

    let (ok, revs) = state
        .db
        .set_direct_forward_enabled(id, enabled, &cids)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    if !ok {
        return Err((4204, "转发规则不存在".into()));
    }
    for cid in &cids {
        state.bump_cfg_gen(cid);
    }
    {
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, _), _| !(et == ENTITY_TUNNEL_FORWARD && *eid == id as u64));
    }
    if !enabled {
        state
            .direct_tunnels
            .clear_active_conns_for_forward(&state.metrics, fwd.tunnel_id, id);
    }
    drop(_cli_g);

    if let Ok(Some(row)) = state.db.get_direct_forward(id).await {
        if tunnel.enabled && row.enabled && entries.iter().any(|c| !c.enabled) {
            aggregate_forward_status(state, row.id, &tnodes).await;
        }
        push_single_forward(state, &tunnel, &tnodes, &row, &entries, &revs).await;
    }
    Ok(())
}

pub async fn reallocate_forward_port(
    state: &Arc<AppState>,
    id: i64,
    mode_override: Option<&str>,
) -> Result<DirectTunnelForwardView, (i32, String)> {
    let (fwd, _tun_g) = lock_forward_tunnels(state, id, None).await?;
    let _port_g = state.direct_tunnels.lock_port_alloc().await;

    let (tunnel, tnodes, entries) = load_entry_clients(state, fwd.tunnel_id).await?;
    let cids: Vec<String> = entries.iter().map(|c| c.id.clone()).collect();
    let _cli_g = lock_clients(state, &cids).await;

    let (new_port, port_auto) = allocate_or_check_forward_port(
        state,
        &entries,
        &fwd.listen_ip,
        &fwd.protocol,
        0,
        Some(id),
        Some(fwd.listen_port),
        mode_override,
    )
    .await?;

    let (ok, revs) = state
        .db
        .update_direct_forward_port(id, new_port, port_auto, &cids)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    if !ok {
        return Err((4204, "转发规则不存在".into()));
    }
    for cid in &cids {
        state.bump_cfg_gen(cid);
    }
    {
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, _), _| !(et == ENTITY_TUNNEL_FORWARD && *eid == id as u64));
    }
    // 换口重建监听：清零旧端口残留活跃连接镜像与 Prometheus gauge
    state
        .direct_tunnels
        .clear_active_conns_for_forward(&state.metrics, fwd.tunnel_id, id);
    drop(_cli_g);
    drop(_port_g);

    if let Ok(Some(row)) = state.db.get_direct_forward(id).await {
        if tunnel.enabled && row.enabled && entries.iter().any(|c| !c.enabled) {
            aggregate_forward_status(state, row.id, &tnodes).await;
        }
        push_single_forward(state, &tunnel, &tnodes, &row, &entries, &revs).await;
    }
    get_forward_view(state, id)
        .await
        .map_err(|e| (500, e))?
        .ok_or_else(|| (4204, "转发规则不存在".into()))
}

pub async fn delete_forward(state: &Arc<AppState>, id: i64) -> Result<(), (i32, String)> {
    let (fwd, _tun_g) = lock_forward_tunnels(state, id, None).await?;
    let (_, _, entries) = load_entry_clients(state, fwd.tunnel_id)
        .await
        .unwrap_or_else(|_| {
            (
                DirectTunnelRow {
                    id: fwd.tunnel_id,
                    name: String::new(),
                    enabled: false,
                    protocol: "tls".into(),
                    ip_preference: "auto".into(),
                    use_compression: false,
                    allow_private_targets: false,
                    bandwidth_limit: String::new(),
                    runtime_status: "stopped".into(),
                    runtime_message: String::new(),
                    remark: String::new(),
                    created_at: 0,
                    updated_at: 0,
                },
                Vec::new(),
                Vec::new(),
            )
        });
    let cids: Vec<String> = entries.iter().map(|c| c.id.clone()).collect();
    let _cli_g = lock_clients(state, &cids).await;

    let (deleted, revs) = state
        .db
        .delete_direct_forward(id, &cids)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    if !deleted {
        return Err((4204, "转发规则不存在".into()));
    }
    for cid in &cids {
        state.bump_cfg_gen(cid);
    }
    state
        .direct_tunnels
        .active_conns_live
        .retain(|(fid, _), _| *fid != id);
    state
        .metrics
        .remove_direct_forward_metrics(fwd.tunnel_id, id);
    state.direct_tunnels.traffic_buffer.lock().await.remove(&id);
    state.direct_tunnels.reset_epochs.lock().await.remove(&id);
    {
        let mut st = state.direct_tunnels.node_statuses.write().await;
        st.retain(|(et, eid, _), _| !(et == ENTITY_TUNNEL_FORWARD && *eid == id as u64));
    }
    drop(_cli_g);

    for cli in &entries {
        let rev = rev_for(&revs, &cli.id);
        send_remove_capable(state, &cli.id, rev, ENTITY_TUNNEL_FORWARD, id as u64).await;
    }
    state
        .events
        .emit(
            "warn",
            "direct_forward",
            &format!("直连转发规则已删除:{id}"),
        )
        .await;
    Ok(())
}

/// 流量归零（R3.3）：与 `flush_traffic_to_db` 共享 `traffic_db_lock` 严格互斥；
/// 先确认规则存在再递增 `reset_epoch` + 清空缓冲 + DB 归零，杜绝在途回灌与不存在 ID 泄漏。
pub async fn reset_forward_traffic(state: &Arc<AppState>, id: i64) -> Result<(), (i32, String)> {
    let _db_g = state.direct_tunnels.traffic_db_lock.lock().await;
    if state
        .db
        .get_direct_forward(id)
        .await
        .map_err(|e| (500, format!("{e}")))?
        .is_none()
    {
        return Err((4204, "转发规则不存在".into()));
    }
    {
        let mut epochs = state.direct_tunnels.reset_epochs.lock().await;
        let e = epochs.entry(id).or_insert(0);
        *e = e.wrapping_add(1);
    }
    state.direct_tunnels.traffic_buffer.lock().await.remove(&id);
    let ok = state
        .db
        .reset_direct_forward_traffic(id)
        .await
        .map_err(|e| (500, format!("{e}")))?;
    if !ok {
        return Err((4204, "转发规则不存在".into()));
    }
    Ok(())
}

// ---------------- 客户端网络/启停变更联动（R3.1，严格遵守全局锁序） ----------------

/// 客户端网络与共享中继口变更候选参数（供 `validate_client_network_compatibility_ex` 使用）。
pub struct ClientNetworkCandidate<'a> {
    pub listen_ip: &'a str,
    pub port_range: &'a str,
    pub public_ipv4: &'a str,
    pub public_ipv6: &'a str,
    pub intranet_ip: &'a str,
    pub relay_enabled: bool,
    pub relay_listen_ip: &'a str,
    pub relay_port: u16,
    pub relay_protocol: &'a str,
    pub relay_external_addr: &'a str,
}

/// Fail-closed 保护：若客户端存在正在复用其共享中继口的隧道节点，
/// 禁止关闭 `relay_enabled` 或修改 `relay_protocol`，并返回受影响隧道名称列表。
pub async fn check_shared_relay_dependents_compat(
    state: &AppState,
    current_client: &ClientRow,
    next_relay_enabled: bool,
    next_relay_protocol: &str,
) -> Result<(), String> {
    let relay_proto = next_relay_protocol.trim().to_ascii_lowercase();
    if next_relay_enabled && relay_proto == current_client.relay_protocol {
        return Ok(());
    }
    let my_nodes = state
        .db
        .list_direct_tunnel_nodes_for_client(&current_client.id)
        .await
        .map_err(|e| format!("{e}"))?;
    let shared_tids: BTreeSet<i64> = my_nodes
        .iter()
        .filter(|n| n.use_shared_relay || n.reverse_use_shared_relay)
        .map(|n| n.tunnel_id)
        .collect();
    if shared_tids.is_empty() {
        return Ok(());
    }
    let mut names = Vec::with_capacity(shared_tids.len());
    for tid in &shared_tids {
        let label = state
            .db
            .get_direct_tunnel(*tid)
            .await
            .ok()
            .flatten()
            .map(|t| format!("{}(#{})", t.name, t.id))
            .unwrap_or_else(|| format!("#{tid}"));
        names.push(label);
    }
    let reason = if !next_relay_enabled {
        "关闭共享中继口"
    } else {
        "修改共享中继协议"
    };
    Err(format!(
        "无法{reason}：以下隧道正在复用该节点共享中继口，请先修改或停删相关隧道: {}",
        names.join("、")
    ))
}

/// 修改客户端网络或节点级共享中继口配置前的全量 fail-closed 兼容性校验：
/// 1. 校验共享中继口自身参数、端口范围与跨表端口冲突；
/// 2. 若客户端存在任何依赖其共享中继口的隧道节点（`use_shared_relay=1` 或 `reverse_use_shared_relay=1`），
///    直接拒绝关闭 `relay_enabled` 或变更 `relay_protocol`（列出受影响隧道名）；
/// 3. 仅对实际充当监听方的节点角色复核可达性与独享端口（跳过 NAT 反向 `middle`/`exit` 与 `use_shared_relay=1` 的 `listen_port=0` 节点；
///    补齐作为反向监听方的 `entry`/`middle` 可达性与独享端口复核），并复核名下全部直连转发规则。
///
/// 调用方须已按全局锁序持有 `port_alloc_lock -> client serial_lock`。
pub async fn validate_client_network_compatibility_ex(
    state: &AppState,
    current_client: &ClientRow,
    cand: &ClientNetworkCandidate<'_>,
) -> Result<(), String> {
    let client_id = current_client.id.as_str();
    let range_set = PortRangeSet::parse(cand.port_range)
        .ok_or_else(|| format!("port_range 非法: {}", cand.port_range))?;
    let eff_ip_str = if cand.listen_ip.trim().is_empty() {
        "0.0.0.0"
    } else {
        cand.listen_ip.trim()
    };
    let eff_ip =
        parse_bind_ip(eff_ip_str).ok_or_else(|| format!("listen_ip 非法: {eff_ip_str}"))?;

    let relay_proto = cand.relay_protocol.trim().to_ascii_lowercase();
    if parse_transport(&relay_proto).is_none() {
        return Err(format!("不支持的共享中继协议: {}", cand.relay_protocol));
    }
    if !cand.relay_external_addr.trim().is_empty() {
        parse_connect_endpoint(cand.relay_external_addr)?;
    }
    let eff_relay_ip_str = if !cand.relay_listen_ip.trim().is_empty() {
        cand.relay_listen_ip.trim()
    } else {
        eff_ip_str
    };
    let eff_relay_ip = parse_bind_ip(eff_relay_ip_str)
        .ok_or_else(|| format!("relay_listen_ip 非法: {eff_relay_ip_str}"))?;

    // 1. 共享中继口自身范围与跨表冲突检查
    let candidate_relay_occ = if cand.relay_enabled {
        if cand.relay_port == 0 {
            return Err("启用共享中继口时端口不能为 0".into());
        }
        if !range_set.allows_manual(cand.relay_port) {
            return Err(format!(
                "新 port_range({}) 不包含共享中继端口 {}",
                cand.port_range, cand.relay_port
            ));
        }
        let relay_l4 = transport_l4(&relay_proto);
        let occupied = state
            .db
            .list_client_occupied_ports_ex(client_id, None, None, None, None, true)
            .await
            .map_err(|e| format!("{e}"))?;
        if let Some(msg) = has_port_conflict(&occupied, &[relay_l4], eff_relay_ip, cand.relay_port)
        {
            return Err(format!("共享中继端口冲突: {msg}"));
        }
        Some(OccupiedPort {
            proto: relay_l4.to_string(),
            bind_ip: eff_relay_ip_str.to_string(),
            port: cand.relay_port,
            source: "client_shared_relay".to_string(),
        })
    } else {
        None
    };

    let my_nodes = state
        .db
        .list_direct_tunnel_nodes_for_client(client_id)
        .await
        .map_err(|e| format!("{e}"))?;
    if my_nodes.is_empty() {
        return Ok(());
    }

    // 2. Fail-closed 保护：存在共享中继依赖隧道时，禁止关闭 relay_enabled 或修改 relay_protocol
    check_shared_relay_dependents_compat(state, current_client, cand.relay_enabled, &relay_proto)
        .await?;

    let mut candidate_client = current_client.clone();
    candidate_client.listen_ip = cand.listen_ip.trim().to_string();
    candidate_client.port_range = cand.port_range.trim().to_string();
    candidate_client.public_ipv4 = cand.public_ipv4.trim().to_string();
    candidate_client.public_ipv6 = cand.public_ipv6.trim().to_string();
    candidate_client.intranet_ip = cand.intranet_ip.trim().to_string();
    candidate_client.relay_enabled = cand.relay_enabled;
    candidate_client.relay_listen_ip = cand.relay_listen_ip.trim().to_string();
    candidate_client.relay_port = cand.relay_port;
    candidate_client.relay_protocol = relay_proto;
    candidate_client.relay_external_addr = cand.relay_external_addr.trim().to_string();

    // 3. 按实际监听角色复核可达性与独享端口
    for n in &my_nodes {
        let tunnel_row = state.db.get_direct_tunnel(n.tunnel_id).await.ok().flatten();
        let ip_pref = tunnel_row
            .as_ref()
            .map(|t| t.ip_preference.as_str())
            .unwrap_or("auto");
        let tunnel_proto = tunnel_row
            .as_ref()
            .map(|t| t.protocol.as_str())
            .unwrap_or("tls");
        let tnodes = state
            .db
            .list_direct_tunnel_nodes(n.tunnel_id)
            .await
            .map_err(|e| format!("{e}"))?;

        let is_fwd_listener =
            (n.role == "middle" || n.role == "exit") && n.resolved_connect_mode == "forward";
        let rev_down_proto = if n.role == "entry" || n.role == "middle" {
            tnodes
                .iter()
                .find(|d| d.hop_index == n.hop_index + 1 && d.resolved_connect_mode == "reverse")
                .map(|d| effective_node_proto(tunnel_proto, &d.protocol).to_string())
        } else {
            None
        };
        let is_rev_listener = rev_down_proto.is_some();

        if is_fwd_listener {
            if resolve_dial_addr_ex(
                &candidate_client,
                &n.connect_ip,
                n.listen_port,
                n.use_shared_relay,
                ip_pref,
                state,
            )
            .is_none()
            {
                return Err(format!(
                    "修改网络配置后中继节点 {} 在隧道 #{} 无法解析直连地址（请保留公网/内网 IP 或配置 connect_ip / 共享中继外部地址）",
                    current_client.name, n.tunnel_id
                ));
            }
            if !n.use_shared_relay && n.listen_port > 0 {
                if !range_set.allows_manual(n.listen_port) {
                    return Err(format!(
                        "新 port_range({}) 不包含既有中继节点端口 {}",
                        cand.port_range, n.listen_port
                    ));
                }
                let l4 = transport_l4(effective_node_proto(tunnel_proto, &n.protocol));
                let mut occupied = state
                    .db
                    .list_client_occupied_ports_ex(
                        client_id,
                        Some(n.tunnel_id),
                        None,
                        None,
                        None,
                        true,
                    )
                    .await
                    .map_err(|e| format!("{e}"))?;
                if let Some(ref ro) = candidate_relay_occ {
                    occupied.push(ro.clone());
                }
                if let Some(msg) = has_port_conflict(&occupied, &[l4], eff_ip, n.listen_port) {
                    return Err(format!("新监听地址导致中继端口冲突: {msg}"));
                }
            }
        }

        if is_rev_listener {
            if resolve_dial_addr_ex(
                &candidate_client,
                &n.connect_ip,
                n.listen_port,
                n.reverse_use_shared_relay,
                ip_pref,
                state,
            )
            .is_none()
            {
                return Err(format!(
                    "修改网络配置后反向监听节点 {} 在隧道 #{} 无法解析下游回连地址（请保留公网/内网 IP 或配置 connect_ip / 共享中继外部地址）",
                    current_client.name, n.tunnel_id
                ));
            }
            if !n.reverse_use_shared_relay && n.listen_port > 0 {
                if !range_set.allows_manual(n.listen_port) {
                    return Err(format!(
                        "新 port_range({}) 不包含既有反向监听端口 {}",
                        cand.port_range, n.listen_port
                    ));
                }
                let rev_l4 = transport_l4(rev_down_proto.as_deref().unwrap_or(tunnel_proto));
                let mut occupied = state
                    .db
                    .list_client_occupied_ports_ex(
                        client_id,
                        Some(n.tunnel_id),
                        None,
                        None,
                        None,
                        true,
                    )
                    .await
                    .map_err(|e| format!("{e}"))?;
                if let Some(ref ro) = candidate_relay_occ {
                    occupied.push(ro.clone());
                }
                if let Some(msg) = has_port_conflict(&occupied, &[rev_l4], eff_ip, n.listen_port) {
                    return Err(format!("新监听地址导致反向监听端口冲突: {msg}"));
                }
            }
        }
    }

    // 4. 复核该客户端作为 entry 承载的全部直连转发规则
    let entry_tids: BTreeSet<i64> = my_nodes
        .iter()
        .filter(|n| n.role == "entry")
        .map(|n| n.tunnel_id)
        .collect();
    for tid in entry_tids {
        let forwards = state
            .db
            .list_direct_forwards(Some(tid))
            .await
            .map_err(|e| format!("{e}"))?;
        for f in forwards {
            if !range_set.allows_manual(f.listen_port) {
                return Err(format!(
                    "新 port_range({}) 不包含既有转发规则 {} 的端口 {}",
                    cand.port_range, f.name, f.listen_port
                ));
            }
            let fwd_ip = if f.listen_ip.trim().is_empty() {
                eff_ip
            } else {
                parse_bind_ip(f.listen_ip.trim()).unwrap_or(eff_ip)
            };
            let l4s: &[&str] = match f.protocol.as_str() {
                "tcp" => &["tcp"],
                "udp" => &["udp"],
                _ => &["tcp", "udp"],
            };
            let mut occupied = state
                .db
                .list_client_occupied_ports_ex(client_id, None, None, Some(f.id), None, true)
                .await
                .map_err(|e| format!("{e}"))?;
            if let Some(ref ro) = candidate_relay_occ {
                occupied.push(ro.clone());
            }
            if let Some(msg) = has_port_conflict(&occupied, l4s, fwd_ip, f.listen_port) {
                return Err(format!(
                    "新网络/共享口配置导致转发规则 {} 端口冲突: {msg}",
                    f.name
                ));
            }
        }
    }
    Ok(())
}

/// 兼容旧调用签名的网络兼容性校验入口（保留客户端当前共享中继口配置不变）。
#[cfg(test)]
pub async fn validate_client_network_compatibility(
    state: &AppState,
    current_client: &ClientRow,
    new_listen_ip: &str,
    new_port_range: &str,
    new_public_ipv4: &str,
    new_public_ipv6: &str,
    new_intranet_ip: &str,
) -> Result<(), String> {
    validate_client_network_compatibility_ex(
        state,
        current_client,
        &ClientNetworkCandidate {
            listen_ip: new_listen_ip,
            port_range: new_port_range,
            public_ipv4: new_public_ipv4,
            public_ipv6: new_public_ipv6,
            intranet_ip: new_intranet_ip,
            relay_enabled: current_client.relay_enabled,
            relay_listen_ip: &current_client.relay_listen_ip,
            relay_port: current_client.relay_port,
            relay_protocol: &current_client.relay_protocol,
            relay_external_addr: &current_client.relay_external_addr,
        },
    )
    .await
}

/// 客户端启用/禁用或网络/共享中继口/私网出站参数变更后的统一热联动入口（须在释放客户端 `serial_lock` 后调用）。
/// - 先于 `if nodes.is_empty()` 在同一把 `serial_lock(client_id)` 临界区内重读 DB 最新快照、清旧共享口状态缓存、
///   推进 revision 并完成 `NodeRelay` 入队，随后立即释放 `serial_lock` 再进入 `lock_tunnels`（既消除并发版本倒挂与共享口复活竞态，又严守全局锁序）；
/// - 再按 `tunnel_locks(升序) -> client serial_locks(字典升序)` 加锁联动全部受影响隧道。
pub async fn on_client_changed(state: &Arc<AppState>, client_id: &str, _disabled_now: bool) {
    // 1. 节点级共享中继口独立热同步（覆盖 0 隧道客户端；全部在 serial_lock 内串行化，
    //    严格以锁内最新 DB 快照为准判定停用态，杜绝陈旧 disabled_now=true 误拆已重新启用的共享口）
    let effective_disabled = {
        let lock = state.serial_lock(client_id);
        let _g = lock.lock().await;
        let current_client = state.db.get_client(client_id).await.ok().flatten();
        let is_disabled = current_client.as_ref().is_none_or(|c| !c.enabled);
        let nr_spec = if is_disabled {
            None
        } else {
            current_client.as_ref().and_then(build_node_relay_spec)
        };
        let node_relay_rev = state.db.bump_revision(client_id).await.unwrap_or(0);
        state.bump_cfg_gen(client_id);
        {
            let mut st = state.direct_tunnels.node_statuses.write().await;
            st.remove(&(
                ENTITY_NODE_RELAY.to_string(),
                NODE_RELAY_ENTITY_ID,
                client_id.to_string(),
            ));
        }
        if let Some(nr) = nr_spec {
            send_update_capable(
                state,
                client_id,
                node_relay_rev,
                SyncEntity::NodeRelay(Box::new(nr)),
            )
            .await;
        } else {
            send_remove_capable(
                state,
                client_id,
                node_relay_rev,
                ENTITY_NODE_RELAY,
                NODE_RELAY_ENTITY_ID,
            )
            .await;
        }
        is_disabled
    };

    let Ok(nodes) = state
        .db
        .list_direct_tunnel_nodes_for_client(client_id)
        .await
    else {
        return;
    };
    if nodes.is_empty() {
        return;
    }
    let tids: Vec<i64> = nodes
        .iter()
        .map(|n| n.tunnel_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let _tun_g = state.direct_tunnels.lock_tunnels(&tids).await;
    if effective_disabled {
        state
            .direct_tunnels
            .clear_active_conns_for_client(&state.metrics, client_id);
    }
    for tid in tids {
        let Ok(Some(t)) = state.db.get_direct_tunnel(tid).await else {
            continue;
        };
        if !t.enabled {
            continue;
        }
        let Ok(tnodes) = state.db.list_direct_tunnel_nodes(tid).await else {
            continue;
        };
        let Ok(forwards) = state.db.list_direct_forwards(Some(tid)).await else {
            continue;
        };
        let all_cids: Vec<String> = tnodes.iter().map(|n| n.client_id.clone()).collect();
        let mut revs = Vec::with_capacity(all_cids.len());
        {
            let _cli_g = lock_clients(state, &all_cids).await;
            for cid in all_cids.iter().collect::<BTreeSet<_>>() {
                if let Ok(r) = state.db.bump_revision(cid).await {
                    revs.push((cid.clone(), r as i64));
                    state.bump_cfg_gen(cid);
                }
            }
        }
        // 清理本隧道旧节点状态缓存（补齐 ENTITY_REVERSE_DIAL，绝不误删节点级 ENTITY_NODE_RELAY）
        {
            let node_ids: HashSet<u64> = tnodes.iter().map(|n| n.id as u64).collect();
            let fwd_ids: HashSet<u64> = forwards.iter().map(|f| f.id as u64).collect();
            let mut st = state.direct_tunnels.node_statuses.write().await;
            st.retain(|(et, eid, cid), _| match et.as_str() {
                ENTITY_RELAY_LISTENER | ENTITY_REVERSE_DIAL => !node_ids.contains(eid),
                ENTITY_TUNNEL_ROUTE => (*eid >> 4) != tid as u64,
                ENTITY_TUNNEL_FORWARD => !(fwd_ids.contains(eid) && cid == client_id),
                _ => true,
            });
        }
        // 先于 rollout 立即收敛 DB 运行态，减少与并发 on_apply_result 竞态并确保禁用客户端立即同步为 error
        aggregate_tunnel_status(state, tid).await;
        for f in &forwards {
            aggregate_forward_status(state, f.id, &tnodes).await;
        }
        if effective_disabled {
            let my_rev = rev_for(&revs, client_id);
            for n in tnodes.iter().filter(|n| n.client_id == client_id) {
                if n.role == "entry" {
                    for f in &forwards {
                        send_remove_capable(
                            state,
                            client_id,
                            my_rev,
                            ENTITY_TUNNEL_FORWARD,
                            f.id as u64,
                        )
                        .await;
                    }
                    send_remove_capable(
                        state,
                        client_id,
                        my_rev,
                        ENTITY_TUNNEL_ROUTE,
                        route_id_for(tid, 0),
                    )
                    .await;
                } else {
                    if n.role == "middle" {
                        send_remove_capable(
                            state,
                            client_id,
                            my_rev,
                            ENTITY_TUNNEL_ROUTE,
                            route_id_for(tid, n.hop_index),
                        )
                        .await;
                    }
                    send_remove_capable(
                        state,
                        client_id,
                        my_rev,
                        node_downstream_entity_type(n),
                        n.id as u64,
                    )
                    .await;
                }
            }
        }
        // 推送最新收敛配置（含 allow_private_egress 撤权、IP/listen_ip/共享中继口变更、禁用摘除或启用恢复）
        push_tunnel_rollout(state, &t, &tnodes, &forwards, &[], &revs).await;
    }
}

// ---------------- APPLY_RESULT 分流与多节点最差优先级聚合（R3.3） ----------------

fn status_severity(s: &str) -> u8 {
    match s {
        "bind_error" => 4,
        "error" => 3,
        "pending" => 2,
        "running" => 1,
        _ => 0,
    }
}

fn classify_apply_failure(reason: &str) -> &'static str {
    let lower = reason.to_ascii_lowercase();
    if lower.contains("bind")
        || lower.contains("address already in use")
        || lower.contains("permission denied")
        || lower.contains("addrnotavail")
    {
        "bind_error"
    } else {
        "error"
    }
}

/// 仅供 `runtime.rs::on_apply_result` 按 `entity` 优先分流调用，
/// 绝不触碰 `state.proxies`、绝不因 `bind_error` 触发全量 `ServiceSync` 重发风暴。
pub async fn on_apply_result(state: &Arc<AppState>, sess: &Arc<Session>, r: &ApplyResult) {
    let entity = r
        .entity
        .as_deref()
        .or_else(|| r.error.as_ref().and_then(|e| e.entity.as_deref()))
        .unwrap_or("");
    let Some(entity_id) = r
        .service_id
        .or_else(|| r.error.as_ref().and_then(|e| e.service_id))
    else {
        sess.confirm_applied(r.revision, r.ok).await;
        return;
    };
    let (status, message) = if r.ok {
        ("running".to_string(), String::new())
    } else {
        let reason = r
            .error
            .as_ref()
            .map(|e| e.reason.clone())
            .unwrap_or_else(|| "apply failed".into());
        (classify_apply_failure(&reason).to_string(), reason)
    };

    // 唤醒两阶段下发等待者
    {
        let waiters = state.direct_tunnels.rollout_waiters.lock().await.remove(&(
            entity.to_string(),
            entity_id,
            sess.client_id.clone(),
        ));
        if let Some(list) = waiters {
            for tx in list {
                let _ = tx.send(if r.ok { Ok(()) } else { Err(message.clone()) });
            }
        }
    }

    match entity {
        ENTITY_NODE_RELAY => {
            if entity_id != NODE_RELAY_ENTITY_ID {
                warn!(
                    client = %sess.client_id,
                    entity_id,
                    "apply result for invalid node_relay entity_id; ignored"
                );
                return;
            }
            // 无论 r.ok 或 !r.ok 均复核共享中继口当前是否处于活跃启用态，防止停用前的迟到回执回写脏状态
            let active = state
                .db
                .get_client(&sess.client_id)
                .await
                .ok()
                .flatten()
                .is_some_and(|c| c.enabled && c.relay_enabled);
            if !active {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            }
            record_node_status(
                state,
                entity,
                NODE_RELAY_ENTITY_ID,
                &sess.client_id,
                r.revision,
                &status,
                &message,
            )
            .await;
            if let Ok(nodes) = state
                .db
                .list_direct_tunnel_nodes_for_client(&sess.client_id)
                .await
            {
                let shared_tids: BTreeSet<i64> = nodes
                    .iter()
                    .filter(|n| n.use_shared_relay || n.reverse_use_shared_relay)
                    .map(|n| n.tunnel_id)
                    .collect();
                for tid in shared_tids {
                    aggregate_tunnel_status(state, tid).await;
                }
            }
        }
        ENTITY_RELAY_LISTENER | ENTITY_REVERSE_DIAL => {
            let Ok(all_nodes) = state.db.list_all_direct_tunnel_nodes().await else {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            };
            let Some(node) = all_nodes.iter().find(|n| n.id as u64 == entity_id) else {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            };
            if node.client_id != sess.client_id {
                warn!(
                    client = %sess.client_id,
                    owner = %node.client_id,
                    entity,
                    node_id = entity_id,
                    "apply result for foreign direct tunnel node; ignored"
                );
                return;
            }
            if node_downstream_entity_type(node) != entity {
                warn!(
                    client = %sess.client_id,
                    entity,
                    expected = node_downstream_entity_type(node),
                    node_id = entity_id,
                    "apply result entity type mismatches node resolved_connect_mode; ignored"
                );
                return;
            }
            if r.ok {
                if let Ok(Some(t)) = state.db.get_direct_tunnel(node.tunnel_id).await {
                    if !t.enabled {
                        sess.confirm_applied(r.revision, r.ok).await;
                        return;
                    }
                }
            }
            record_node_status(
                state,
                entity,
                entity_id,
                &sess.client_id,
                r.revision,
                &status,
                &message,
            )
            .await;
            aggregate_tunnel_status(state, node.tunnel_id).await;
        }
        ENTITY_TUNNEL_ROUTE => {
            let tunnel_id = (entity_id >> 4) as i64;
            let hop_idx = (entity_id & 0x0f) as i64;
            let Ok(nodes) = state.db.list_direct_tunnel_nodes(tunnel_id).await else {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            };
            if nodes.is_empty() {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            }
            let valid_owner = nodes.iter().any(|n| {
                n.client_id == sess.client_id
                    && (n.role == "entry" || n.role == "middle")
                    && n.hop_index == hop_idx
            });
            if !valid_owner {
                warn!(
                    client = %sess.client_id,
                    route_id = entity_id,
                    hop_idx,
                    "apply result for foreign or role-mismatched tunnel_route; ignored"
                );
                return;
            }
            if r.ok {
                if let Ok(Some(t)) = state.db.get_direct_tunnel(tunnel_id).await {
                    if !t.enabled {
                        sess.confirm_applied(r.revision, r.ok).await;
                        return;
                    }
                }
            }
            record_node_status(
                state,
                entity,
                entity_id,
                &sess.client_id,
                r.revision,
                &status,
                &message,
            )
            .await;
            aggregate_tunnel_status(state, tunnel_id).await;
        }
        ENTITY_TUNNEL_FORWARD => {
            let Ok(Some(fwd)) = state.db.get_direct_forward(entity_id as i64).await else {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            };
            let Ok(nodes) = state.db.list_direct_tunnel_nodes(fwd.tunnel_id).await else {
                sess.confirm_applied(r.revision, r.ok).await;
                return;
            };
            let is_entry = nodes
                .iter()
                .any(|n| n.role == "entry" && n.client_id == sess.client_id);
            if !is_entry {
                warn!(
                    client = %sess.client_id,
                    forward_id = entity_id,
                    "apply result for foreign tunnel_forward; ignored"
                );
                return;
            }
            if r.ok {
                let tun_enabled = state
                    .db
                    .get_direct_tunnel(fwd.tunnel_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|t| t.enabled)
                    .unwrap_or(false);
                if !fwd.enabled || !tun_enabled {
                    sess.confirm_applied(r.revision, r.ok).await;
                    return;
                }
            }
            record_node_status(
                state,
                entity,
                entity_id,
                &sess.client_id,
                r.revision,
                &status,
                &message,
            )
            .await;
            aggregate_forward_status(state, fwd.id, &nodes).await;
        }
        _ => {}
    }
    sess.confirm_applied(r.revision, r.ok).await;
}

async fn record_node_status(
    state: &AppState,
    entity: &str,
    entity_id: u64,
    client_id: &str,
    revision: u64,
    status: &str,
    message: &str,
) {
    let mut g = state.direct_tunnels.node_statuses.write().await;
    let key = (entity.to_string(), entity_id, client_id.to_string());
    if let Some(prev) = g.get(&key) {
        if revision < prev.revision && revision != 0 {
            return;
        }
    }
    g.insert(
        key,
        NodeApplyStatus {
            status: status.to_string(),
            message: message.to_string(),
            revision,
        },
    );
}

fn format_node_attributed_msg(client_name: &str, raw_msg: &str) -> String {
    let trimmed = raw_msg.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let prefix = format!("[{client_name}] ");
    if trimmed.starts_with(&prefix) {
        trimmed.to_string()
    } else {
        format!("{prefix}{trimmed}")
    }
}

async fn aggregate_tunnel_status(state: &AppState, tunnel_id: i64) {
    let Ok(Some(tunnel)) = state.db.get_direct_tunnel(tunnel_id).await else {
        return;
    };
    if !tunnel.enabled {
        return;
    }
    let Ok(nodes) = state.db.list_direct_tunnel_nodes(tunnel_id).await else {
        return;
    };
    let clients = state.db.list_clients().await.unwrap_or_default();
    let client_map: HashMap<&str, &ClientRow> =
        clients.iter().map(|c| (c.id.as_str(), c)).collect();
    let reverse_hops: HashSet<i64> = nodes
        .iter()
        .filter(|n| n.resolved_connect_mode == "reverse" && n.hop_index > 0)
        .map(|n| n.hop_index - 1)
        .collect();
    let (worst_status, worst_msg) = {
        let g = state.direct_tunnels.node_statuses.read().await;
        let mut worst_status = "running".to_string();
        let mut worst_msg = String::new();
        // 按节点（client_id）粒度合并（middle 同时有 listener/reverse_dial + route 时只计 1 个节点），并统计处于最高异常严重级的去重节点数
        let mut worst_bad_clients: HashSet<&str> = HashSet::new();
        for n in &nodes {
            let cli = client_map.get(n.client_id.as_str()).copied();
            let cname = cli.map(|c| c.name.as_str()).unwrap_or(n.client_id.as_str());
            let (node_st, node_raw_msg) = compute_node_runtime_status(
                state,
                true,
                reverse_hops.contains(&n.hop_index),
                n,
                cli,
                &g,
            );
            let node_sev = status_severity(&node_st);
            let cur_sev = status_severity(&worst_status);
            if node_sev > cur_sev {
                worst_status = node_st;
                worst_msg = format_node_attributed_msg(cname, &node_raw_msg);
                worst_bad_clients.clear();
                if node_sev >= 3 {
                    worst_bad_clients.insert(n.client_id.as_str());
                }
            } else if node_sev == cur_sev && node_sev >= 3 {
                worst_bad_clients.insert(n.client_id.as_str());
            }
        }
        if worst_bad_clients.len() > 1 && !worst_msg.is_empty() {
            worst_msg.push_str(&format!("（共 {} 个节点异常）", worst_bad_clients.len()));
        }
        (worst_status, worst_msg)
    };
    let _ = state
        .db
        .update_direct_tunnel_runtime(tunnel_id, &worst_status, &worst_msg)
        .await;
}

async fn aggregate_forward_status(
    state: &AppState,
    forward_id: i64,
    tunnel_nodes: &[DirectTunnelNodeRow],
) {
    let Ok(Some(fwd)) = state.db.get_direct_forward(forward_id).await else {
        return;
    };
    let Ok(Some(tunnel)) = state.db.get_direct_tunnel(fwd.tunnel_id).await else {
        return;
    };
    if !fwd.enabled || !tunnel.enabled {
        if fwd.runtime_status != "stopped" || !fwd.runtime_message.is_empty() {
            let _ = state
                .db
                .update_direct_forward_runtime(forward_id, "stopped", "")
                .await;
        }
        return;
    }
    let clients = state.db.list_clients().await.unwrap_or_default();
    let client_map: HashMap<&str, &ClientRow> =
        clients.iter().map(|c| (c.id.as_str(), c)).collect();
    let (worst_status, worst_msg) = {
        let g = state.direct_tunnels.node_statuses.read().await;
        let mut worst_status = "running".to_string();
        let mut worst_msg = String::new();
        let mut worst_bad_entries: HashSet<&str> = HashSet::new();
        for n in tunnel_nodes.iter().filter(|n| n.role == "entry") {
            let cli = client_map.get(n.client_id.as_str()).copied();
            let cname = cli.map(|c| c.name.as_str()).unwrap_or(n.client_id.as_str());
            let (entry_st, entry_raw_msg) = if cli.is_some_and(|c| !c.enabled) {
                ("error", "入口节点已禁用")
            } else {
                let key = (
                    ENTITY_TUNNEL_FORWARD.to_string(),
                    forward_id as u64,
                    n.client_id.clone(),
                );
                match g.get(&key) {
                    Some(v) => (v.status.as_str(), v.message.as_str()),
                    None => ("pending", ""),
                }
            };
            let sev = status_severity(entry_st);
            let cur_sev = status_severity(&worst_status);
            if sev > cur_sev {
                worst_status = entry_st.to_string();
                worst_msg = format_node_attributed_msg(cname, entry_raw_msg);
                worst_bad_entries.clear();
                if sev >= 3 {
                    worst_bad_entries.insert(n.client_id.as_str());
                }
            } else if sev == cur_sev && sev >= 3 {
                worst_bad_entries.insert(n.client_id.as_str());
            }
        }
        if worst_bad_entries.len() > 1 && !worst_msg.is_empty() {
            worst_msg.push_str(&format!("（共 {} 个入口异常）", worst_bad_entries.len()));
        }
        (worst_status, worst_msg)
    };
    let _ = state
        .db
        .update_direct_forward_runtime(forward_id, &worst_status, &worst_msg)
        .await;
}

// ---------------- 流量上报接收、属主校验、15s 饱和落库与 Prometheus（R3.3） ----------------

pub async fn on_traffic_report(state: &AppState, sess: &Session, report: TunnelTrafficReport) {
    if report.items.is_empty() {
        return;
    }
    if report.items.len() > MAX_TRAFFIC_ITEMS_PER_REPORT {
        warn!(
            client = %sess.client_id,
            count = report.items.len(),
            "oversized TUNNEL_TRAFFIC_REPORT rejected"
        );
        return;
    }
    // 预筛候选隧道（不持 serial_lock，后续按 tunnel_id 升序拿 tunnel_locks 严守全局锁序，防并发变更后在途上报回灌僵尸指标）
    let Ok(my_nodes) = state
        .db
        .list_direct_tunnel_nodes_for_client(&sess.client_id)
        .await
    else {
        return;
    };
    let cand_tids: Vec<i64> = my_nodes
        .iter()
        .filter(|n| n.role == "entry")
        .map(|n| n.tunnel_id)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if cand_tids.is_empty() {
        return;
    }

    let _tun_g = state.direct_tunnels.lock_tunnels(&cand_tids).await;
    // 锁内复核客户端启用态（防止客户端已禁用但控制面未断时在途上报回写 active_conns_live）
    let client_enabled = state
        .db
        .get_client(&sess.client_id)
        .await
        .ok()
        .flatten()
        .map(|c| c.enabled)
        .unwrap_or(false);
    if !client_enabled {
        return;
    }

    // 锁内复核各候选隧道启用态、入口属主与转发规则启用态
    let mut owned_fwds: HashMap<i64, i64> = HashMap::new();
    for &tid in &cand_tids {
        let Ok(Some(t)) = state.db.get_direct_tunnel(tid).await else {
            continue;
        };
        if !t.enabled {
            continue;
        }
        let Ok(tnodes) = state.db.list_direct_tunnel_nodes(tid).await else {
            continue;
        };
        if !tnodes
            .iter()
            .any(|n| n.role == "entry" && n.client_id == sess.client_id)
        {
            continue;
        }
        if let Ok(list) = state.db.list_direct_forwards(Some(tid)).await {
            for f in list {
                if f.enabled {
                    owned_fwds.insert(f.id, f.tunnel_id);
                }
            }
        }
    }

    let mut verified: Vec<(i64, i64, u64, u64, u32)> = Vec::with_capacity(report.items.len());
    for item in report.items {
        let fid = item.forward_id as i64;
        let Some(&tid) = owned_fwds.get(&fid) else {
            warn!(
                client = %sess.client_id,
                forward_id = fid,
                "traffic report for non-owned or disabled direct forward; ignored"
            );
            continue;
        };
        verified.push((fid, tid, item.delta_in, item.delta_out, item.active_conns));
    }
    if verified.is_empty() {
        return;
    }

    let epochs = state.direct_tunnels.reset_epochs.lock().await;
    let mut buf = state.direct_tunnels.traffic_buffer.lock().await;
    // 写入活跃连接镜像前复核当前会话是否仍活跃（防止与 on_session_down 清理并发交错写活已下线会话的 gauge）；
    // bytes_in/bytes_out 属已发生的流量增量，照常累计。
    let is_live_session = state
        .sessions
        .get(&sess.client_id)
        .is_some_and(|cur| cur.session_id == sess.session_id);
    for (fid, tid, di, do_, ac) in verified {
        let cur_epoch = epochs.get(&fid).copied().unwrap_or(0);
        let entry = buf.entry(fid).or_insert(TrafficPending {
            delta_in: 0,
            delta_out: 0,
            epoch: cur_epoch,
        });
        if entry.epoch != cur_epoch {
            entry.delta_in = 0;
            entry.delta_out = 0;
            entry.epoch = cur_epoch;
        }
        entry.delta_in = entry.delta_in.saturating_add(di);
        entry.delta_out = entry.delta_out.saturating_add(do_);

        state.metrics.count_direct_forward_bytes(tid, fid, di, do_);
        if is_live_session {
            state
                .direct_tunnels
                .active_conns_live
                .insert((fid, sess.client_id.clone()), (tid, ac));
            let total_active = state.direct_tunnels.live_active_conns(fid);
            state
                .metrics
                .set_direct_forward_active_conns(tid, fid, total_active);
        }
    }
}

/// 将内存缓冲中的流量增量批量饱和落库（15s 定时与进程优雅退出均调用）。
/// 与 `reset_forward_traffic` 共享 `traffic_db_lock` 串行执行，杜绝 epoch TOCTOU 回灌。
pub async fn flush_traffic_to_db(state: &AppState) {
    let _db_g = state.direct_tunnels.traffic_db_lock.lock().await;
    let drained: Vec<(i64, TrafficPending)> = {
        let mut buf = state.direct_tunnels.traffic_buffer.lock().await;
        buf.drain().collect()
    };
    if drained.is_empty() {
        return;
    }
    for (fid, pend) in drained {
        if pend.delta_in == 0 && pend.delta_out == 0 {
            continue;
        }
        let cur_epoch = state
            .direct_tunnels
            .reset_epochs
            .lock()
            .await
            .get(&fid)
            .copied()
            .unwrap_or(0);
        if cur_epoch != pend.epoch {
            continue;
        }
        if let Err(e) = state
            .db
            .add_direct_forward_traffic_saturated(fid, pend.delta_in, pend.delta_out)
            .await
        {
            warn!(forward_id = fid, error = %e, "flush direct forward traffic failed");
        }
    }
}

/// 启动后台 15s 流量批量落库协程（随 `state.shutdown` 退出）。
pub fn spawn_traffic_flusher(state: Arc<AppState>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(TRAFFIC_FLUSH_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tokio::select! {
                _ = state.shutdown.cancelled() => {
                    flush_traffic_to_db(&state).await;
                    break;
                }
                _ = tick.tick() => {
                    flush_traffic_to_db(&state).await;
                }
            }
        }
        info!("direct tunnel traffic flusher stopped");
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ServerConfig;
    use crate::db::{ClientNetworkUpdate, Db};

    async fn test_state() -> Arc<AppState> {
        let db = Db::open(":memory:").await.unwrap();
        Arc::new(AppState::new(ServerConfig::default(), db))
    }

    async fn seed_client(
        state: &Arc<AppState>,
        id: &str,
        name: &str,
        ipv4: &str,
        port_range: &str,
        mode: &str,
        allow_priv: bool,
    ) {
        state.db.create_client(id, name, "sec", "").await.unwrap();
        state
            .db
            .update_client_network(
                id,
                &ClientNetworkUpdate {
                    public_ipv4: Some(ipv4.into()),
                    port_range: Some(port_range.into()),
                    port_alloc_mode: Some(mode.into()),
                    allow_private_egress: Some(allow_priv),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn port_allocation_manual_auto_and_cross_table_conflicts() {
        let state = test_state().await;
        seed_client(
            &state,
            "c-entry",
            "entry",
            "198.51.100.1",
            "20000-20002",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "c-exit",
            "exit",
            "198.51.100.2",
            "30000-30001",
            "sequential",
            true,
        )
        .await;

        // 创建隧道，出口自动分配端口 30000
        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "t1".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: true,
                bandwidth_limit: "10MB".into(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-entry".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-exit".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let exit_node = t.nodes.iter().find(|n| n.role == "exit").unwrap();
        assert_eq!(exit_node.listen_port, 30000);
        assert!(exit_node.port_auto);

        // 在 c-entry 创建自动分配端口的转发规则 -> 20000
        let f1 = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f1".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 0,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 100,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(f1.listen_port, 20000);
        assert!(f1.port_auto);

        // 手工创建冲突端口 20000/tcp 必须拒绝
        let dup = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f2".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20000,
                remote_addrs: vec!["93.184.216.34:80".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await;
        assert!(dup.is_err());

        // 同端口不同 L4 (20000/udp) 允许共存
        let f_udp = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-udp".into(),
                enabled: true,
                protocol: "udp".into(),
                listen_ip: String::new(),
                listen_port: 20000,
                remote_addrs: vec!["93.184.216.34:53".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(f_udp.listen_port, 20000);

        // visitor 在 c-entry 尝试占用 20000/stcp 必须被跨表拦截
        assert!(
            check_visitor_port_conflicts(&state, "c-entry", "0.0.0.0", 20000, "stcp", None)
                .await
                .is_err()
        );

        // reallocate-port 切到下一个可用端口 20001
        let f1_re = reallocate_forward_port(&state, f1.id, Some("sequential"))
            .await
            .unwrap();
        assert_eq!(f1_re.listen_port, 20001);
    }

    #[tokio::test]
    async fn capability_gating_apply_aggregation_and_traffic_reset() {
        let state = test_state().await;
        seed_client(
            &state,
            "c-entry",
            "entry",
            "198.51.100.1",
            "",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "c-exit",
            "exit",
            "198.51.100.2",
            "",
            "sequential",
            false,
        )
        .await;

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "t-cap".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: true, // 出口节点 allow_private_egress=false，交集应为 false
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-entry".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-exit".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 31000,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // 老客户端（无 direct_tunnel capability）调用 build_sync_entities 绝不含直连实体
        let (tx_old, _rx_old) = tokio::sync::mpsc::channel(16);
        let sess_old = Session::new(
            "c-exit".into(),
            "s-old".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_old,
        );
        state.sessions.register(sess_old);
        assert!(state.build_sync_entities("c-exit").await.is_empty());

        // 新客户端（带 direct_tunnel capability）收到 RelayListener，且 allow_private_targets == false（双保险交集）
        let (tx_new, _rx_new) = tokio::sync::mpsc::channel(16);
        let sess_new = Session::new_with_meta(
            "c-exit".into(),
            "s-new".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_new,
            vec!["direct_tunnel".into()],
            vec![],
        );
        state.sessions.register(sess_new.clone());
        let ents = state.build_sync_entities("c-exit").await;
        assert_eq!(ents.len(), 1);
        match &ents[0] {
            SyncEntity::RelayListener(l) => assert!(!l.allow_private_targets),
            other => panic!("expected RelayListener, got {other:?}"),
        }

        // ApplyResult 失败按 bind_error 最差聚合且不触发 proxies
        let exit_id = t.nodes.iter().find(|n| n.role == "exit").unwrap().id as u64;
        on_apply_result(
            &state,
            &sess_new,
            &ApplyResult {
                revision: 1,
                ok: false,
                service_id: Some(exit_id),
                entity: Some(ENTITY_RELAY_LISTENER.into()),
                error: Some(rh_protocol::message::ApplyError {
                    service_id: Some(exit_id),
                    entity: Some(ENTITY_RELAY_LISTENER.into()),
                    reason: "bind failed: address already in use".into(),
                }),
            },
        )
        .await;
        let t_row = state.db.get_direct_tunnel(t.id).await.unwrap().unwrap();
        assert_eq!(t_row.runtime_status, "bind_error");

        // 流量上报属主校验 + 落库 + reset-traffic 清缓冲
        let f = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-stat".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 22000,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        let (tx_e, _rx_e) = tokio::sync::mpsc::channel(16);
        let sess_entry = Session::new_with_meta(
            "c-entry".into(),
            "s-e".into(),
            3,
            tokio_util::sync::CancellationToken::new(),
            tx_e,
            vec!["direct_tunnel".into()],
            vec![],
        );
        // 出口伪造上报入口转发流量应被忽略
        on_traffic_report(
            &state,
            &sess_new,
            TunnelTrafficReport {
                seq: 1,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 999,
                    delta_out: 999,
                    active_conns: 3,
                }],
            },
        )
        .await;
        assert_eq!(state.direct_tunnels.pending_traffic_of(f.id).await, (0, 0));

        // 入口合法上报 -> flush 落库 -> reset 清零
        on_traffic_report(
            &state,
            &sess_entry,
            TunnelTrafficReport {
                seq: 2,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 1200,
                    delta_out: 3400,
                    active_conns: 2,
                }],
            },
        )
        .await;
        flush_traffic_to_db(&state).await;
        let f_after = state.db.get_direct_forward(f.id).await.unwrap().unwrap();
        assert_eq!(f_after.bytes_in, 1200);
        assert_eq!(f_after.bytes_out, 3400);

        // 再上报一次进缓冲后立即 reset，随后 flush 不得回灌旧值
        on_traffic_report(
            &state,
            &sess_entry,
            TunnelTrafficReport {
                seq: 3,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 500,
                    delta_out: 600,
                    active_conns: 1,
                }],
            },
        )
        .await;
        reset_forward_traffic(&state, f.id).await.unwrap();
        flush_traffic_to_db(&state).await;
        let f_reset = state.db.get_direct_forward(f.id).await.unwrap().unwrap();
        assert_eq!(f_reset.bytes_in, 0);
        assert_eq!(f_reset.bytes_out, 0);

        // 不存在的 forward_id 调用 reset_forward_traffic 返回 4204 且不得向 reset_epochs 泄漏条目
        assert!(reset_forward_traffic(&state, 999_999).await.is_err());
        assert!(!state
            .direct_tunnels
            .reset_epochs
            .lock()
            .await
            .contains_key(&999_999));
    }

    #[tokio::test]
    async fn client_network_revocation_disable_recovery_and_compatibility_guard() {
        let state = test_state().await;
        seed_client(
            &state,
            "c-en",
            "entry",
            "198.51.100.11",
            "20000-20010",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "c-ex",
            "exit",
            "198.51.100.12",
            "30000-30010",
            "sequential",
            true,
        )
        .await;

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "t-hot".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: true,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 30005,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // 缩窄 port_range 排除既有中继端口 30005 必须被拒绝
        let c_ex_row = state.db.get_client("c-ex").await.unwrap().unwrap();
        assert!(validate_client_network_compatibility(
            &state,
            &c_ex_row,
            "0.0.0.0",
            "30000-30002",
            &c_ex_row.public_ipv4,
            &c_ex_row.public_ipv6,
            &c_ex_row.intranet_ip,
        )
        .await
        .is_err());
        assert!(validate_client_network_compatibility(
            &state,
            &c_ex_row,
            "0.0.0.0",
            "30000-30010",
            &c_ex_row.public_ipv4,
            &c_ex_row.public_ipv6,
            &c_ex_row.intranet_ip,
        )
        .await
        .is_ok());

        // 注册支持 direct_tunnel 的在线出口与入口会话
        let (tx_ex, mut rx_ex) = tokio::sync::mpsc::channel(32);
        let sess_ex = Session::new_with_meta(
            "c-ex".into(),
            "s-ex".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_ex,
            vec!["direct_tunnel".into()],
            vec![],
        );
        state.sessions.register(sess_ex.clone());

        let (tx_en, mut rx_en) = tokio::sync::mpsc::channel(32);
        let sess_en = Session::new_with_meta(
            "c-en".into(),
            "s-en".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_en,
            vec!["direct_tunnel".into()],
            vec![],
        );
        state.sessions.register(sess_en.clone());

        // 1. 撤回出口 allow_private_egress=false 并触发 on_client_changed -> 出口立刻收到 allow_private_targets=false
        state
            .db
            .update_client_network(
                "c-ex",
                &ClientNetworkUpdate {
                    allow_private_egress: Some(false),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // 后台迅速回执模拟客户端 ACK，免去 3s PHASE1_WAIT_TIMEOUT
        let st_ack = state.clone();
        let sess_ex_ack = sess_ex.clone();
        let exit_node_id = t.nodes.iter().find(|n| n.role == "exit").unwrap().id as u64;
        let ack_task = tokio::spawn(async move {
            if let Some(ServerMessage::ServiceUpdate(u)) = rx_ex.recv().await {
                match u.entity {
                    SyncEntity::RelayListener(l) => {
                        assert!(
                            !l.allow_private_targets,
                            "撤权后下发到出口的 allow_private_targets 必须立刻为 false"
                        );
                        on_apply_result(
                            &st_ack,
                            &sess_ex_ack,
                            &ApplyResult {
                                revision: u.revision,
                                ok: true,
                                service_id: Some(exit_node_id),
                                entity: Some(ENTITY_RELAY_LISTENER.into()),
                                error: None,
                            },
                        )
                        .await;
                    }
                    other => panic!("unexpected entity: {other:?}"),
                }
            } else {
                panic!("expected RelayListener update on exit");
            }
        });
        on_client_changed(&state, "c-ex", false).await;
        ack_task.await.unwrap();
        while rx_en.try_recv().is_ok() {}

        // 2. 禁用出口节点 -> 隧道状态进入 error；即使入口回报 ApplyResult(ok=true) 也不得覆写回 running
        state.db.set_client_enabled("c-ex", false).await.unwrap();
        on_client_changed(&state, "c-ex", true).await;
        let t_dis = state.db.get_direct_tunnel(t.id).await.unwrap().unwrap();
        assert_eq!(t_dis.runtime_status, "error");
        on_apply_result(
            &state,
            &sess_en,
            &ApplyResult {
                revision: 10,
                ok: true,
                service_id: Some(route_id_for(t.id, 0)),
                entity: Some(ENTITY_TUNNEL_ROUTE.into()),
                error: None,
            },
        )
        .await;
        let t_still_err = state.db.get_direct_tunnel(t.id).await.unwrap().unwrap();
        assert_eq!(
            t_still_err.runtime_status, "error",
            "存在已禁用节点时上游 ACK 不得将隧道覆写回 running"
        );
    }

    #[tokio::test]
    async fn disable_tunnel_stops_forward_and_preserves_port_auto_and_validates_ip() {
        let state = test_state().await;
        seed_client(
            &state,
            "c-en",
            "entry",
            "",
            "23000-23010",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "c-ex",
            "exit",
            "203.0.113.9",
            "22000-22010",
            "sequential",
            false,
        )
        .await;
        let (tx_en, _rx_en) = tokio::sync::mpsc::channel(16);
        let sess_en = Session::new_with_meta(
            "c-en".into(),
            "s-en".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_en,
            vec!["direct_tunnel".into()],
            vec![],
        );
        state.sessions.register(sess_en.clone());

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-b1".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let ex_port = t
            .nodes
            .iter()
            .find(|n| n.role == "exit")
            .unwrap()
            .listen_port;
        assert!(t.nodes.iter().find(|n| n.role == "exit").unwrap().port_auto);

        let f = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-b1".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 0,
                remote_addrs: vec!["93.184.216.34:80".into()],
                target_strategy: "round".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert!(f.port_auto);

        // B-4: 编辑备注且原样提交已分配端口，port_auto 保持 true
        let f_ed = update_forward(
            &state,
            f.id,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-b1".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: f.listen_port,
                remote_addrs: vec!["93.184.216.34:80".into()],
                target_strategy: "round".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: "edited".into(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert!(f_ed.port_auto, "未变更端口时应保留 port_auto=true");

        let t_ed = update_tunnel(
            &state,
            t.id,
            UpsertTunnelReq {
                name: "dt-b1".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: "edited".into(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: ex_port,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        assert!(
            t_ed.nodes
                .iter()
                .find(|n| n.role == "exit")
                .unwrap()
                .port_auto,
            "隧道编辑未变更中继端口时应保留 port_auto=true"
        );

        // B-3: 清空出口节点最后一个公网 IP 应被兼容性校验拦截
        let ex_cli = state.db.get_client("c-ex").await.unwrap().unwrap();
        let err_ip = validate_client_network_compatibility(
            &state,
            &ex_cli,
            &ex_cli.listen_ip,
            &ex_cli.port_range,
            "",
            "",
            "",
        )
        .await;
        assert!(err_ip.is_err(), "清空最后一个可用拨号 IP 应报错拒绝");

        // B-1: 停用隧道后关联转发置为 stopped，且随后收到 ServiceRemove 的 ApplyResult(ok=true) 不得覆写回 running
        set_tunnel_enabled(&state, t.id, false).await.unwrap();
        let f_after_disable = state.db.get_direct_forward(f.id).await.unwrap().unwrap();
        assert_eq!(f_after_disable.runtime_status, "stopped");
        on_apply_result(
            &state,
            &sess_en,
            &ApplyResult {
                revision: 99,
                ok: true,
                service_id: Some(f.id as u64),
                entity: Some(ENTITY_TUNNEL_FORWARD.into()),
                error: None,
            },
        )
        .await;
        let f_after_ack = state.db.get_direct_forward(f.id).await.unwrap().unwrap();
        assert_eq!(
            f_after_ack.runtime_status, "stopped",
            "隧道停用期间收到的 ServiceRemove ApplyResult(ok=true) 不得把转发规则写回 running"
        );
    }

    #[test]
    fn parse_connect_endpoint_and_validate_remote_addr_edges() {
        // 合法格式：纯 IPv4、纯 IPv6、纯域名、[IPv6]、IPv4:port、[IPv6]:port、domain:port
        assert_eq!(
            parse_connect_endpoint("203.0.113.10").unwrap(),
            ("203.0.113.10".into(), None)
        );
        assert_eq!(
            parse_connect_endpoint("2001:db8::8080").unwrap(),
            ("2001:db8::8080".into(), None)
        );
        assert_eq!(
            parse_connect_endpoint("[2001:db8::1]").unwrap(),
            ("2001:db8::1".into(), None)
        );
        assert_eq!(
            parse_connect_endpoint("203.0.113.10:28888").unwrap(),
            ("203.0.113.10".into(), Some(28888))
        );
        assert_eq!(
            parse_connect_endpoint("[2001:db8::1]:28888").unwrap(),
            ("2001:db8::1".into(), Some(28888))
        );
        assert_eq!(
            parse_connect_endpoint("relay-01.example.com:28888").unwrap(),
            ("relay-01.example.com".into(), Some(28888))
        );
        assert_eq!(
            parse_connect_endpoint("relay-01.example.com").unwrap(),
            ("relay-01.example.com".into(), None)
        );

        // 非法格式必须全部拒绝
        for bad in [
            "",
            ":28888",
            "203.0.113.10:",
            "203.0.113.10:0",
            "203.0.113.10:+80",
            "203.0.113.10:65536",
            "a:b:80",
            "[example.com]:443",
            "[1.2.3.4]:80",
            "bad host:80",
            "999.999.999.999",
            "-bad.example.com:80",
            "bad_host.example.com:80",
        ] {
            assert!(
                parse_connect_endpoint(bad).is_err(),
                "expected Err for connect_ip={bad:?}"
            );
        }

        // 邻近存量修复：validate_remote_addr 拒绝裸 IPv6 与带正号端口
        assert!(validate_remote_addr("2001:db8::1").is_err());
        assert!(validate_remote_addr("127.0.0.1:+80").is_err());
        assert!(validate_remote_addr("[2001:db8::1]:443").is_ok());
        assert!(validate_remote_addr("example.com:443").is_ok());
    }

    #[tokio::test]
    async fn compile_specs_uses_external_mapped_port_and_multi_carrier_defaults() {
        let state = test_state().await;
        seed_client(
            &state,
            "c-en",
            "entry",
            "198.51.100.1",
            "10000-20000",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "c-ex",
            "exit",
            "",
            "10000-20000",
            "sequential",
            false,
        )
        .await; // 无公网 IP，仅靠 connect_ip 异端口接入

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-mapped".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: "should-be-cleared".into(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 15000,
                        connect_ip: "203.0.113.10:28888".into(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // entry 的 connect_ip 应被规范清空
        assert_eq!(
            t.nodes
                .iter()
                .find(|n| n.role == "entry")
                .unwrap()
                .connect_ip,
            ""
        );

        let tun_row = state.db.get_direct_tunnel(t.id).await.unwrap().unwrap();
        let node_rows = state.db.list_direct_tunnel_nodes(t.id).await.unwrap();
        let clients: HashMap<String, ClientRow> = state
            .db
            .list_clients()
            .await
            .unwrap()
            .into_iter()
            .map(|c| (c.id.clone(), c))
            .collect();
        let compiled = compile_tunnel_specs(&state, &tun_row, &node_rows, &[], &clients);

        // 出口本机仍监听 15000
        let ex_ln = &compiled["c-ex"].listeners[0];
        assert_eq!(ex_ln.listen_port, 15000);
        // 入口上游拨号外部映射地址 203.0.113.10:28888，且 TLS 默认 pool_carriers = 2
        let peer = &compiled["c-en"].routes[0].peers[0];
        assert_eq!(peer.addr, "203.0.113.10:28888");
        assert_eq!(peer.pool_carriers, 2);

        // QUIC 传输保持 pool_carriers = 1
        assert_eq!(default_pool_carriers(TunnelTransport::Quic), 1);
        assert_eq!(default_pool_carriers(TunnelTransport::Kcp), 1);
        assert_eq!(default_pool_carriers(TunnelTransport::Tcp), 2);
    }

    #[tokio::test]
    async fn diagnose_forward_automatically_probes_all_rule_targets_and_rejects_missing() {
        let state = test_state().await;
        // 不存在的规则 ID 应返回 4204
        let missing = diagnose_forward(&state, 99999).await.unwrap_err();
        assert_eq!(missing.0, 4204);

        seed_client(
            &state,
            "c-en",
            "entry-a",
            "198.51.100.1",
            "20000-20010",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "c-ex",
            "exit-b",
            "198.51.100.2",
            "30000-30010",
            "sequential",
            true,
        )
        .await;

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-diag-fwd".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 30001,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        let fwd = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "fwd-multi-target".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20001,
                remote_addrs: vec!["93.184.216.34:443".into(), "93.184.216.35:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();

        // 注册在线入口与出口会话并拦截下发的 TunnelDiagnose 指令
        let (tx_en, mut rx_en) = tokio::sync::mpsc::channel(16);
        let (tx_ex, mut rx_ex) = tokio::sync::mpsc::channel(16);
        let sess_en = Session::new_with_meta(
            "c-en".into(),
            "s-en".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_en,
            vec!["direct_tunnel".into()],
            vec![],
        );
        let sess_ex = Session::new_with_meta(
            "c-ex".into(),
            "s-ex".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_ex,
            vec!["direct_tunnel".into()],
            vec![],
        );
        state.sessions.register(sess_en.clone());
        state.sessions.register(sess_ex.clone());

        let st_bg = state.clone();
        let reply_task = tokio::spawn(async move {
            let mut got_exit_targets = Vec::new();
            for (sess, rx) in [(sess_en, &mut rx_en), (sess_ex, &mut rx_ex)] {
                while let Some(msg) = rx.recv().await {
                    if let ServerMessage::TunnelDiagnose(d) = msg {
                        let results = if sess.client_id == "c-en" {
                            vec![ProbeHopResult {
                                node_id: 2,
                                addr: "198.51.100.2:30001".into(),
                                ok: true,
                                rtt_ms: Some(8),
                                handshake_ms: Some(32),
                                error: None,
                            }]
                        } else {
                            got_exit_targets = d.target_addrs.clone();
                            d.target_addrs
                                .iter()
                                .map(|a| ProbeHopResult {
                                    node_id: 2,
                                    addr: a.clone(),
                                    ok: true,
                                    rtt_ms: Some(14),
                                    handshake_ms: None,
                                    error: None,
                                })
                                .collect()
                        };
                        on_probe_report(
                            &st_bg,
                            &sess,
                            TunnelProbeReport {
                                request_id: d.request_id,
                                tunnel_id: d.tunnel_id,
                                results,
                            },
                        )
                        .await;
                        break;
                    }
                }
            }
            got_exit_targets
        });

        let res = diagnose_forward(&state, fwd.id).await.unwrap();
        let exit_targets = reply_task.await.unwrap();
        assert_eq!(res.forward_id, Some(fwd.id));
        assert_eq!(res.forward_name.as_deref(), Some("fwd-multi-target"));
        assert_eq!(res.listen_port, Some(20001));
        assert_eq!(
            exit_targets,
            vec![
                "93.184.216.34:443".to_string(),
                "93.184.216.35:443".to_string()
            ]
        );
        assert_eq!(res.nodes.len(), 2);
        let db_nodes = state.db.list_direct_tunnel_nodes(t.id).await.unwrap();
        for nd in &res.nodes {
            let expected = db_nodes
                .iter()
                .find(|n| n.client_id == nd.client_id)
                .unwrap();
            assert_eq!(nd.node_id, expected.id);
        }
        assert_eq!(res.nodes[0].results[0].rtt_ms, Some(8));
        assert_eq!(res.nodes[0].results[0].handshake_ms, Some(32));
        assert_eq!(res.nodes[1].results.len(), 2);
    }

    #[tokio::test]
    async fn multi_entry_status_views_attribution_and_cleanup_paths() {
        let state = test_state().await;
        seed_client(
            &state,
            "en-a",
            "entry-a",
            "198.51.100.1",
            "20000-20020",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "en-b",
            "entry-b",
            "198.51.100.2",
            "20010-20030",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "ex-1",
            "exit-1",
            "198.51.100.9",
            "30000-30010",
            "sequential",
            true,
        )
        .await;

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-multi-entry".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-a".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "en-b".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "round".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-1".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 30001,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // 自动分配端口须落在两入口交集 20010-20020 的最小端口 20010
        let f = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "fwd-multi".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 0,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(f.listen_port, 20010);
        assert_eq!(f.entry_statuses.len(), 2);
        assert!(f.entry_statuses.iter().all(|e| e.status == "pending"));

        // 模拟 en-a 回报 running，en-b 回报 bind_error
        let (tx_a, _rx_a) = tokio::sync::mpsc::channel(8);
        let (tx_b, _rx_b) = tokio::sync::mpsc::channel(8);
        let sess_a = Session::new_with_meta(
            "en-a".into(),
            "sa".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_a,
            vec!["direct_tunnel".into()],
            vec![],
        );
        let sess_b = Session::new_with_meta(
            "en-b".into(),
            "sb".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_b,
            vec!["direct_tunnel".into()],
            vec![],
        );
        state.sessions.register(sess_a.clone());
        state.sessions.register(sess_b.clone());

        on_apply_result(
            &state,
            &sess_a,
            &ApplyResult {
                revision: 2,
                ok: true,
                service_id: Some(f.id as u64),
                entity: Some(ENTITY_TUNNEL_FORWARD.into()),
                error: None,
            },
        )
        .await;
        on_apply_result(
            &state,
            &sess_b,
            &ApplyResult {
                revision: 2,
                ok: false,
                service_id: Some(f.id as u64),
                entity: Some(ENTITY_TUNNEL_FORWARD.into()),
                error: Some(rh_protocol::message::ApplyError {
                    service_id: Some(f.id as u64),
                    entity: Some(ENTITY_TUNNEL_FORWARD.into()),
                    reason: "bind failed: address already in use".into(),
                }),
            },
        )
        .await;

        // 上报两入口活跃连接与流量，校验求和与每入口明细
        on_traffic_report(
            &state,
            &sess_a,
            TunnelTrafficReport {
                seq: 1,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 1000,
                    delta_out: 2000,
                    active_conns: 3,
                }],
            },
        )
        .await;
        on_traffic_report(
            &state,
            &sess_b,
            TunnelTrafficReport {
                seq: 1,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 500,
                    delta_out: 700,
                    active_conns: 4,
                }],
            },
        )
        .await;

        let fv = get_forward_view(&state, f.id).await.unwrap().unwrap();
        assert_eq!(fv.runtime_status, "bind_error");
        assert!(fv.runtime_message.starts_with("[entry-b] "));
        assert_eq!(fv.active_conns, 7);
        assert_eq!(fv.bytes_in, 1500);
        assert_eq!(fv.bytes_out, 2700);
        let ea = fv
            .entry_statuses
            .iter()
            .find(|e| e.client_id == "en-a")
            .unwrap();
        let eb = fv
            .entry_statuses
            .iter()
            .find(|e| e.client_id == "en-b")
            .unwrap();
        assert_eq!(ea.status, "running");
        assert_eq!(ea.active_conns, 3);
        assert_eq!(eb.status, "bind_error");
        assert_eq!(eb.active_conns, 4);

        // 入口 b 断线清理活跃连接，仅保留入口 a 的 3，且不篡改 node_statuses
        state.sessions.remove_if_current("en-b", &sess_b);
        on_client_disconnected(&state, "en-b");
        let fv_after_dc = get_forward_view(&state, f.id).await.unwrap().unwrap();
        assert_eq!(fv_after_dc.active_conns, 3);
        assert_eq!(
            fv_after_dc
                .entry_statuses
                .iter()
                .find(|e| e.client_id == "en-b")
                .unwrap()
                .status,
            "bind_error"
        );
        // 已下线会话 en-b 的在途上报：字节增量照常累计，但不得写活 active_conns_live（回归 A-1）
        on_traffic_report(
            &state,
            &sess_b,
            TunnelTrafficReport {
                seq: 2,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 10,
                    delta_out: 10,
                    active_conns: 9,
                }],
            },
        )
        .await;
        assert_eq!(state.direct_tunnels.live_active_conns(f.id), 3);

        // 重新上线 en-b 并上报活跃连接 5，然后热编辑隧道摘除 en-b -> 应立即清零 en-b 活跃连接并将规则状态收敛回 running
        state.sessions.register(sess_b.clone());
        on_traffic_report(
            &state,
            &sess_b,
            TunnelTrafficReport {
                seq: 3,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 10,
                    delta_out: 10,
                    active_conns: 5,
                }],
            },
        )
        .await;
        assert_eq!(state.direct_tunnels.live_active_conns(f.id), 8);

        update_tunnel(
            &state,
            t.id,
            UpsertTunnelReq {
                name: "dt-multi-entry".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-a".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-1".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 30001,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        let fv_after_rm = get_forward_view(&state, f.id).await.unwrap().unwrap();
        assert_eq!(fv_after_rm.runtime_status, "running");
        assert_eq!(fv_after_rm.active_conns, 3);
        assert_eq!(fv_after_rm.entry_statuses.len(), 1);

        // 已摘除的 en-b 若有在途流量上报，必须被锁内复核忽略，不得回灌 active_conns
        on_traffic_report(
            &state,
            &sess_b,
            TunnelTrafficReport {
                seq: 3,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 9999,
                    delta_out: 9999,
                    active_conns: 99,
                }],
            },
        )
        .await;
        assert_eq!(state.direct_tunnels.live_active_conns(f.id), 3);

        // 禁用 en-a 后调用 on_client_changed -> 转发主状态与 entry_statuses 必须同步变为 error 且 active_conns=0
        state.db.set_client_enabled("en-a", false).await.unwrap();
        on_client_changed(&state, "en-a", true).await;
        let fv_disabled = get_forward_view(&state, f.id).await.unwrap().unwrap();
        assert_eq!(fv_disabled.runtime_status, "error");
        assert!(fv_disabled.runtime_message.contains("[entry-a]"));
        assert_eq!(fv_disabled.active_conns, 0);
        assert_eq!(fv_disabled.entry_statuses[0].status, "error");
        assert_eq!(fv_disabled.entry_statuses[0].active_conns, 0);

        // 客户端禁用期间在途上报必须被拦截，不得回灌 active_conns
        on_traffic_report(
            &state,
            &sess_a,
            TunnelTrafficReport {
                seq: 4,
                items: vec![rh_protocol::ForwardTrafficDelta {
                    forward_id: f.id as u64,
                    delta_in: 123,
                    delta_out: 456,
                    active_conns: 12,
                }],
            },
        )
        .await;
        assert_eq!(state.direct_tunnels.live_active_conns(f.id), 0);

        // 含已禁用入口的启用隧道下新建转发规则 -> runtime_status 必须即时收敛为 error 与 entry_statuses 一致（回归 B-1）
        let f_with_disabled_entry = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "fwd-disabled-entry".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20011,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(f_with_disabled_entry.runtime_status, "error");
        assert!(f_with_disabled_entry.runtime_message.contains("[entry-a]"));
        assert_eq!(f_with_disabled_entry.entry_statuses[0].status, "error");
    }

    #[tokio::test]
    async fn adding_new_entry_detects_intra_tunnel_forward_conflicts_and_disjoint_ranges() {
        let state = test_state().await;
        seed_client(
            &state,
            "en-1",
            "entry-1",
            "198.51.100.1",
            "20000-20010",
            "sequential",
            false,
        )
        .await;
        state
            .db
            .update_client_network(
                "en-1",
                &ClientNetworkUpdate {
                    listen_ip: Some("127.0.0.1".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        seed_client(
            &state,
            "en-wild",
            "entry-wild",
            "198.51.100.2",
            "20000-20010",
            "sequential",
            false,
        )
        .await; // 默认 listen_ip = 0.0.0.0
        seed_client(
            &state,
            "en-disjoint",
            "entry-disjoint",
            "198.51.100.3",
            "30000-30010",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "ex-1",
            "exit-1",
            "198.51.100.9",
            "40000-40010",
            "sequential",
            true,
        )
        .await;

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-conflict-check".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-1".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-1".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 40001,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // 在 en-1(listen_ip=127.0.0.1) 上两条规则共用端口 20005 但不同 IP 合法
        create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-default".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20005,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-specific".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: "127.0.0.2".into(),
                listen_port: 20005,
                remote_addrs: vec!["93.184.216.35:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();

        // 新增默认 0.0.0.0 的 en-wild 时，f-default(0.0.0.0:20005) 与 f-specific(127.0.0.2:20005) 必然互冲突 -> 必须返回 4108
        let err = update_tunnel(
            &state,
            t.id,
            UpsertTunnelReq {
                name: "dt-conflict-check".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-1".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "en-wild".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-1".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 40001,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, 4108, "expected 4108 conflict, got: {err:?}");

        // 停用隧道下创建自动端口转发规则，DB 初始状态须为 stopped（与 entry_statuses 一致）
        let t2 = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-disjoint".into(),
                enabled: false,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-1".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "en-disjoint".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-1".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 40002,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // 无交集自动分配端口报错须包含各入口名称与端口范围
        let no_inter = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t2.id,
                name: "f-no-inter".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 0,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(no_inter.0, 4209);
        assert!(no_inter.1.contains("entry-1(20000-20010)"));
        assert!(no_inter.1.contains("entry-disjoint(30000-30010)"));

        // 停用隧道下创建单入口转发规则 -> runtime_status 与 entry_statuses 均为 stopped
        set_tunnel_enabled(&state, t.id, false).await.unwrap();
        let f_stopped = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "f-under-stopped".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20006,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(f_stopped.runtime_status, "stopped");
        assert_eq!(f_stopped.entry_statuses[0].status, "stopped");
    }

    #[tokio::test]
    async fn auto_direction_ignores_private_and_ipv4_mapped_reported_ips() {
        assert!(is_public_unicast_ip("203.0.113.10".parse().unwrap()));
        assert!(is_public_unicast_ip(
            "2606:4700:4700::1111".parse().unwrap()
        ));
        assert!(!is_public_unicast_ip("192.168.1.10".parse().unwrap()));
        assert!(!is_public_unicast_ip("10.0.0.1".parse().unwrap()));
        assert!(!is_public_unicast_ip("100.64.0.1".parse().unwrap()));
        assert!(!is_public_unicast_ip("172.16.0.1".parse().unwrap()));
        assert!(!is_public_unicast_ip(
            "::ffff:192.168.1.10".parse().unwrap()
        ));
        assert!(!is_public_unicast_ip("::ffff:10.0.0.1".parse().unwrap()));
        assert!(!is_public_unicast_ip("fe80::1".parse().unwrap()));
        assert!(!is_public_unicast_ip("fc00::1".parse().unwrap()));
        assert!(!is_public_unicast_ip("2001:db8::1".parse().unwrap()));

        let state = test_state().await;
        // 入口：公网 IP + 开启节点共享中继口 (:17200/tls)
        state
            .db
            .create_client("en-pub", "entry-pub", "s1", "")
            .await
            .unwrap();
        state
            .db
            .update_client_network(
                "en-pub",
                &ClientNetworkUpdate {
                    public_ipv4: Some("203.0.113.1".into()),
                    relay_enabled: Some(true),
                    relay_port: Some(17200),
                    relay_protocol: Some("tls".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // 出口：无任何显式 IP，仅在线上报私网 IPv4 与 IPv4-mapped IPv6
        state
            .db
            .create_client("ex-nat", "exit-nat", "s2", "")
            .await
            .unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        state.sessions.register(Session::new_with_meta(
            "ex-nat".into(),
            "sess-nat".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec!["192.168.1.10".into(), "::ffff:10.0.0.5".into()],
        ));

        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-auto-rev".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: true,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-pub".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-nat".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "auto".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        let en = t.nodes.iter().find(|n| n.role == "entry").unwrap();
        let ex = t.nodes.iter().find(|n| n.role == "exit").unwrap();
        assert_eq!(ex.connect_mode, "auto");
        assert_eq!(ex.resolved_connect_mode, "reverse");
        assert_eq!(ex.listen_port, 0);
        assert!(en.reverse_use_shared_relay);
        assert_eq!(en.listen_port, 0);
        assert_eq!(en.effective_relay_port, 17200);
        assert_eq!(en.effective_dial_addr, "203.0.113.1:17200");
    }

    #[tokio::test]
    async fn dual_nat_shared_relay_multi_entry_jump_host_and_protocol_constraints() {
        let state = test_state().await;
        // 双 NAT (entry-nat, exit-nat) + 单共享口公网中转 (mid-pub) + 另一公网入口/出口
        state
            .db
            .create_client("entry-nat", "entry-nat", "s1", "")
            .await
            .unwrap();
        state
            .db
            .create_client("exit-nat", "exit-nat", "s2", "")
            .await
            .unwrap();
        state
            .db
            .create_client("mid-pub", "mid-pub", "s3", "")
            .await
            .unwrap();
        state
            .db
            .update_client_network(
                "mid-pub",
                &ClientNetworkUpdate {
                    public_ipv4: Some("198.51.100.10".into()),
                    relay_enabled: Some(true),
                    relay_port: Some(17200),
                    relay_protocol: Some("tls".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        seed_client(
            &state,
            "entry-pub1",
            "entry-pub1",
            "198.51.100.11",
            "20000-20020",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "entry-pub2",
            "entry-pub2",
            "198.51.100.12",
            "20000-20020",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "exit-pub",
            "exit-pub",
            "198.51.100.13",
            "30000-30020",
            "sequential",
            true,
        )
        .await;
        state
            .db
            .create_client("mid-jump", "mid-jump", "s4", "")
            .await
            .unwrap();

        // 1. 双 NAT 借单共享口公网中转：NAT Entry -> mid-pub(shared :17200) <- NAT Exit
        let t_dual = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-dual-nat".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: true,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "entry-nat".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "mid-pub".into(),
                        role: "middle".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "auto".into(),
                    },
                    TunnelNodeInput {
                        client_id: "exit-nat".into(),
                        role: "exit".into(),
                        hop_index: 2,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "auto".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let mid = t_dual.nodes.iter().find(|n| n.role == "middle").unwrap();
        let ex = t_dual.nodes.iter().find(|n| n.role == "exit").unwrap();
        assert_eq!(mid.resolved_connect_mode, "forward");
        assert!(mid.use_shared_relay);
        assert!(mid.reverse_use_shared_relay);
        assert_eq!(mid.listen_port, 0);
        assert_eq!(ex.resolved_connect_mode, "reverse");
        assert_eq!(ex.listen_port, 0);

        let clients = state.db.list_clients().await.unwrap();
        let cmap: HashMap<String, ClientRow> =
            clients.into_iter().map(|c| (c.id.clone(), c)).collect();
        let t_row = state
            .db
            .get_direct_tunnel(t_dual.id)
            .await
            .unwrap()
            .unwrap();
        let t_nodes = state.db.list_direct_tunnel_nodes(t_dual.id).await.unwrap();
        let compiled = compile_tunnel_specs(&state, &t_row, &t_nodes, &[], &cmap);
        let mid_specs = &compiled["mid-pub"];
        assert_eq!(mid_specs.listeners.len(), 1);
        assert!(mid_specs.listeners[0].use_shared_relay);
        assert_eq!(mid_specs.listeners[0].listen_port, 17200);
        assert_eq!(mid_specs.routes.len(), 1);
        let rl = mid_specs.routes[0].reverse_listen.as_ref().unwrap();
        assert!(rl.use_shared_relay);
        assert_eq!(rl.listen_port, 17200);
        assert_eq!(mid_specs.routes[0].peers[0].addr, "");
        assert_eq!(
            mid_specs.routes[0].peers[0].connect_mode,
            PeerLinkMode::Reverse
        );
        assert_eq!(mid_specs.routes[0].peers[0].peer_client_id, "exit-nat");
        let ex_specs = &compiled["exit-nat"];
        assert_eq!(ex_specs.reverse_dialers.len(), 1);
        assert_eq!(ex_specs.reverse_dialers[0].upstreams.len(), 1);
        assert_eq!(
            ex_specs.reverse_dialers[0].upstreams[0].addr,
            "198.51.100.10:17200"
        );

        // 2. 多入口 + NAT 出口（ReverseDialSpec.upstreams 含两个入口）
        let t_multi = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-multi-entry-rev".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: true,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "entry-pub1".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 10,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "entry-pub2".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 20,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "exit-nat".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let tm_row = state
            .db
            .get_direct_tunnel(t_multi.id)
            .await
            .unwrap()
            .unwrap();
        let tm_nodes = state.db.list_direct_tunnel_nodes(t_multi.id).await.unwrap();
        let cm = compile_tunnel_specs(&state, &tm_row, &tm_nodes, &[], &cmap);
        assert_eq!(cm["exit-nat"].reverse_dialers[0].upstreams.len(), 2);

        // 3. 无入站跳板机：entry-pub1 <- mid-jump(无IP) -> exit-pub
        let t_jump = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-jump".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "entry-pub1".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "mid-jump".into(),
                        role: "middle".into(),
                        hop_index: 1,
                        listen_port: 0,
                        // B-1 回归：非监听的纯反向跳板机即使携带残留 connect_ip 也必须被归一化清空
                        connect_ip: "203.0.113.77:18888".into(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                    TunnelNodeInput {
                        client_id: "exit-pub".into(),
                        role: "exit".into(),
                        hop_index: 2,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "forward".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let jm = t_jump.nodes.iter().find(|n| n.role == "middle").unwrap();
        assert_eq!(jm.resolved_connect_mode, "reverse");
        assert_eq!(jm.listen_port, 0);
        assert!(
            jm.connect_ip.is_empty(),
            "非监听纯反向 middle 的残留 connect_ip 必须归一化清空"
        );
        // A-1 回归：依赖共享中继口的节点，直接前置校验修改协议/关闭共享口必报错并列出受影响隧道
        let mid_shared_row = state.db.get_client("mid-pub").await.unwrap().unwrap();
        let proto_err = check_shared_relay_dependents_compat(&state, &mid_shared_row, true, "quic")
            .await
            .unwrap_err();
        assert!(
            proto_err.contains("dt-dual-nat"),
            "修改共享中继协议的前置校验应列出受影响隧道名: {proto_err}"
        );

        // 4. 同跳层多反向节点协议不一致必须 4102 拒绝
        let mismatch = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-bad-proto".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "entry-pub1".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "exit-nat".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: "tls".into(),
                        strategy: "fifo".into(),
                        priority: 10,
                        connect_mode: "reverse".into(),
                    },
                    TunnelNodeInput {
                        client_id: "mid-jump".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: "quic".into(),
                        strategy: "fifo".into(),
                        priority: 20,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(mismatch.0, 4102);
    }

    #[tokio::test]
    async fn dedicated_dial_addr_isolated_from_relay_external_addr_and_entry_reverse_no_self_conflict(
    ) {
        let state = test_state().await;
        state
            .db
            .create_client("c-en", "entry", "s1", "")
            .await
            .unwrap();
        state
            .db
            .update_client_network(
                "c-en",
                &ClientNetworkUpdate {
                    public_ipv4: Some("198.51.100.21".into()),
                    port_range: Some("20000-20005".into()),
                    port_alloc_mode: Some("sequential".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        state
            .db
            .create_client("c-ex", "exit", "s2", "")
            .await
            .unwrap();
        state
            .db
            .update_client_network(
                "c-ex",
                &ClientNetworkUpdate {
                    public_ipv4: Some("198.51.100.22".into()),
                    port_range: Some("30000-30005".into()),
                    port_alloc_mode: Some("sequential".into()),
                    relay_enabled: Some(true),
                    relay_port: Some(17200),
                    relay_protocol: Some("tls".into()),
                    relay_external_addr: Some("203.0.113.99:29999".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // 独享口 (quic != tls 共享口) 绝不可被 relay_external_addr 污染
        let ex_row = state.db.get_client("c-ex").await.unwrap().unwrap();
        assert_eq!(
            resolve_dial_addr_ex(&ex_row, "", 30000, false, "auto", &state).as_deref(),
            Some("198.51.100.22:30000")
        );
        assert_eq!(
            resolve_dial_addr_ex(&ex_row, "", 0, true, "auto", &state).as_deref(),
            Some("203.0.113.99:29999")
        );

        // 先建正向隧道并建转发规则占 20000/tcp，再编辑隧道切换为 reverse，entry 独享反向口不得自冲突 20000
        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-self-conflict".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "forward".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let fwd = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t.id,
                name: "fwd-20000".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20000,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(fwd.listen_port, 20000);

        // 手工把 entry 反向口设为 20000 必须报 4108 冲突
        let conflict = update_tunnel(
            &state,
            t.id,
            UpsertTunnelReq {
                name: "dt-self-conflict".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 20000,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(conflict.0, 4108);

        // 自动分配 entry 反向口应跳过 20000，落到 20001
        let updated = update_tunnel(
            &state,
            t.id,
            UpsertTunnelReq {
                name: "dt-self-conflict".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-en".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-ex".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let en = updated.nodes.iter().find(|n| n.role == "entry").unwrap();
        assert_eq!(en.listen_port, 20001);
    }

    #[tokio::test]
    async fn zero_tunnel_node_relay_fail_closed_legacy_isolation_and_apply_cascade() {
        let state = test_state().await;
        // 0 隧道客户端开启共享中继口
        state
            .db
            .create_client("c-solo", "solo-relay", "s1", "")
            .await
            .unwrap();
        state
            .db
            .update_client_network(
                "c-solo",
                &ClientNetworkUpdate {
                    public_ipv4: Some("203.0.113.5".into()),
                    relay_enabled: Some(true),
                    relay_port: Some(17200),
                    relay_protocol: Some("tls".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (tx_solo, mut rx_solo) = tokio::sync::mpsc::channel(16);
        let sess_solo = Session::new_with_meta(
            "c-solo".into(),
            "s-solo".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_solo,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec![],
        );
        state.sessions.register(sess_solo.clone());

        // 0 隧道客户端 build_sync_entities 必含 NodeRelay
        let ents = state.build_sync_entities("c-solo").await;
        assert!(matches!(ents.as_slice(), [SyncEntity::NodeRelay(nr)] if nr.listen_port == 17200));

        // 0 隧道客户端 on_client_changed 必推 revision > 0 的 NodeRelay；
        // 且即使传入陈旧 disabled_now=true，锁内以最新 DB enabled=true 为准，绝不误拆共享口（A-2/B-1 回归）
        on_client_changed(&state, "c-solo", true).await;
        let msg = rx_solo
            .try_recv()
            .expect("expected ServiceUpdate(NodeRelay)");
        match msg {
            ServerMessage::ServiceUpdate(su) => {
                assert!(su.revision > 0, "0 隧道客户端绝不可下发 revision=0");
                assert!(matches!(su.entity, SyncEntity::NodeRelay(_)));
            }
            other => panic!("unexpected msg: {other:?}"),
        }

        // 建立依赖 c-solo 共享中继口的反向隧道
        state
            .db
            .create_client("c-nat", "nat-exit", "s2", "")
            .await
            .unwrap();
        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-shared-dep".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "c-solo".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "c-nat".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // Fail-closed：禁止关闭 c-solo 的 relay_enabled 或修改 relay_protocol
        let solo_row = state.db.get_client("c-solo").await.unwrap().unwrap();
        let err_off = validate_client_network_compatibility_ex(
            &state,
            &solo_row,
            &ClientNetworkCandidate {
                listen_ip: &solo_row.listen_ip,
                port_range: &solo_row.port_range,
                public_ipv4: &solo_row.public_ipv4,
                public_ipv6: &solo_row.public_ipv6,
                intranet_ip: &solo_row.intranet_ip,
                relay_enabled: false,
                relay_listen_ip: &solo_row.relay_listen_ip,
                relay_port: 0,
                relay_protocol: &solo_row.relay_protocol,
                relay_external_addr: &solo_row.relay_external_addr,
            },
        )
        .await
        .unwrap_err();
        assert!(err_off.contains("dt-shared-dep"), "err={err_off}");

        let err_proto = validate_client_network_compatibility_ex(
            &state,
            &solo_row,
            &ClientNetworkCandidate {
                listen_ip: &solo_row.listen_ip,
                port_range: &solo_row.port_range,
                public_ipv4: &solo_row.public_ipv4,
                public_ipv6: &solo_row.public_ipv6,
                intranet_ip: &solo_row.intranet_ip,
                relay_enabled: true,
                relay_listen_ip: &solo_row.relay_listen_ip,
                relay_port: 17200,
                relay_protocol: "quic",
                relay_external_addr: &solo_row.relay_external_addr,
            },
        )
        .await
        .unwrap_err();
        assert!(err_proto.contains("dt-shared-dep"), "err={err_proto}");

        // NAT 反向出口（listen_port=0）收窄 port_range 不得误拒
        let nat_row = state.db.get_client("c-nat").await.unwrap().unwrap();
        validate_client_network_compatibility_ex(
            &state,
            &nat_row,
            &ClientNetworkCandidate {
                listen_ip: "",
                port_range: "40000-40010",
                public_ipv4: "",
                public_ipv6: "",
                intranet_ip: "",
                relay_enabled: false,
                relay_listen_ip: "",
                relay_port: 0,
                relay_protocol: "tls",
                relay_external_addr: "",
            },
        )
        .await
        .expect("NAT reverse exit with listen_port=0 must allow narrowing port_range");

        // NODE_RELAY bind_error 回执级联重聚合依赖隧道为 bind_error
        on_apply_result(
            &state,
            &sess_solo,
            &ApplyResult {
                revision: 5,
                ok: false,
                service_id: Some(NODE_RELAY_ENTITY_ID),
                entity: Some(ENTITY_NODE_RELAY.into()),
                error: Some(rh_protocol::message::ApplyError {
                    service_id: Some(NODE_RELAY_ENTITY_ID),
                    entity: Some(ENTITY_NODE_RELAY.into()),
                    reason: "bind failed: address already in use".into(),
                }),
            },
        )
        .await;
        let t_after = state.db.get_direct_tunnel(t.id).await.unwrap().unwrap();
        assert_eq!(t_after.runtime_status, "bind_error");

        // 老客户端（仅有 direct_tunnel，无 reverse_shared_relay）上线时严禁收到任何反向/共享口实体
        let (tx_old, _rx_old) = tokio::sync::mpsc::channel(16);
        state.sessions.register(Session::new_with_meta(
            "c-solo".into(),
            "s-old-v10".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_old,
            vec!["direct_tunnel".into()],
            vec![],
        ));
        assert!(
            state.build_sync_entities("c-solo").await.is_empty(),
            "老客户端不得收到 NodeRelay 或含 reverse_listen 的 TunnelRoute"
        );
        let statuses = snapshot_client_relay_statuses(&state, &[solo_row]).await;
        assert_eq!(statuses["c-solo"].0, "unsupported");
    }

    #[tokio::test]
    async fn rotate_tunnel_secrets_60s_cleanup_refreshes_reverse_route_and_guards_new_entry_port_and_late_error(
    ) {
        let state = test_state().await;
        // 混合多跳：entry(无共享口) -> mid(共享 tls:17200 + 独享 quic) <- exit(NAT reverse)
        seed_client(
            &state,
            "en-rot",
            "entry-rot",
            "198.51.100.31",
            "20000-20010",
            "sequential",
            false,
        )
        .await;
        seed_client(
            &state,
            "en-new",
            "entry-new",
            "198.51.100.32",
            "20000-20010",
            "sequential",
            false,
        )
        .await;
        state
            .db
            .create_client("mid-rot", "mid-rot", "s-mid", "")
            .await
            .unwrap();
        state
            .db
            .update_client_network(
                "mid-rot",
                &ClientNetworkUpdate {
                    public_ipv4: Some("198.51.100.33".into()),
                    port_range: Some("30000-30010".into()),
                    relay_enabled: Some(true),
                    relay_port: Some(17200),
                    relay_protocol: Some("tls".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        state
            .db
            .create_client("ex-rot", "exit-rot", "s-ex", "")
            .await
            .unwrap();

        let (tx_mid, mut rx_mid) = tokio::sync::mpsc::channel(32);
        let sess_mid = Session::new_with_meta(
            "mid-rot".into(),
            "s-mid-1".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_mid,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec![],
        );
        state.sessions.register(sess_mid.clone());

        let (tx_ex, mut rx_ex) = tokio::sync::mpsc::channel(32);
        let sess_ex = Session::new_with_meta(
            "ex-rot".into(),
            "s-ex-1".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_ex,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec![],
        );
        state.sessions.register(sess_ex);

        // 创建非对称双监听 middle：上游 quic(独享 30000) + 下游 tls(共享 17200 reverse)
        let t = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-rot-rev".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-rot".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "mid-rot".into(),
                        role: "middle".into(),
                        hop_index: 1,
                        listen_port: 30000,
                        connect_ip: String::new(),
                        protocol: "quic".into(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "forward".into(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-rot".into(),
                        role: "exit".into(),
                        hop_index: 2,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: "tls".into(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();

        // 核对非对称双监听 middle 的 shared_relay_port 与 effective_relay_port 精确区分（A-3 / B-6）
        let mid_view = t.nodes.iter().find(|n| n.role == "middle").unwrap();
        assert!(!mid_view.use_shared_relay);
        assert!(mid_view.reverse_use_shared_relay);
        assert_eq!(mid_view.effective_relay_port, 30000);
        assert_eq!(mid_view.shared_relay_port, 17200);

        while rx_mid.try_recv().is_ok() {}
        while rx_ex.try_recv().is_ok() {}

        // 1. 触发轮换（为了避免测试等 3s Phase1 超时，先用 spawn 异步应答或直接让 rotate 推送）
        // 给 mid 注册一次轮换，同时校验 60s 清理函数精确刷新 RelayListener + 反向 TunnelRoute
        let versions1 = rotate_tunnel_secrets(&state, t.id).await.unwrap();
        assert_eq!(versions1.len(), 2);
        // 清理轮换阶段推送的帧
        let mut saw_mid_route_with_old = false;
        while let Ok(msg) = rx_mid.try_recv() {
            if let ServerMessage::ServiceUpdate(su) = msg {
                if let SyncEntity::TunnelRoute(r) = su.entity {
                    if r.peers.iter().any(|p| !p.auth_secret_old.is_empty()) {
                        saw_mid_route_with_old = true;
                    }
                }
            }
        }
        assert!(
            saw_mid_route_with_old,
            "rotate_tunnel_secrets 必须向反向监听方推送含 auth_secret_old 的 TunnelRoute"
        );
        let mut saw_ex_rev_dial = false;
        while let Ok(msg) = rx_ex.try_recv() {
            if let ServerMessage::ServiceUpdate(su) = msg {
                if matches!(su.entity, SyncEntity::ReverseDial(_)) {
                    saw_ex_rev_dial = true;
                }
            }
        }
        assert!(
            saw_ex_rev_dial,
            "rotate_tunnel_secrets 必须推送新 ReverseDial"
        );

        // 2. 触发 60s 条件清理：验证 DB 旧密钥清零，且 mid 收到 auth_secret_old == "" 的 RelayListener + TunnelRoute（revision > 0）
        let cleared = cleanup_rotated_tunnel_old_secrets(&state, t.id, &versions1).await;
        assert!(cleared);
        let nodes_after = state.db.list_direct_tunnel_nodes(t.id).await.unwrap();
        assert!(nodes_after.iter().all(|n| n.auth_secret_old.is_empty()));
        let mut cleared_listener = false;
        let mut cleared_route = false;
        while let Ok(msg) = rx_mid.try_recv() {
            if let ServerMessage::ServiceUpdate(su) = msg {
                assert!(su.revision > 0);
                match su.entity {
                    SyncEntity::RelayListener(l) => {
                        assert!(l.auth_secret_old.is_empty());
                        cleared_listener = true;
                    }
                    SyncEntity::TunnelRoute(r) => {
                        assert!(r.peers.iter().all(|p| p.auth_secret_old.is_empty()));
                        cleared_route = true;
                    }
                    _ => {}
                }
            }
        }
        assert!(cleared_listener, "60s 清理必须刷新正向 RelayListener");
        assert!(cleared_route, "60s 清理必须刷新反向监听方 TunnelRoute");

        // 3. 再次轮换后用陈旧 versions1 调用清理必须跳过（不误清新一轮 auth_secret_old）
        let _versions2 = rotate_tunnel_secrets(&state, t.id).await.unwrap();
        while rx_mid.try_recv().is_ok() {}
        let stale_cleared = cleanup_rotated_tunnel_old_secrets(&state, t.id, &versions1).await;
        assert!(!stale_cleared);
        assert!(rx_mid.try_recv().is_err());

        // 4. B-5 回归：带既有转发规则的正向隧道，编辑同时新增无共享口 entry + 切 reverse，自动分配必须跳过已有转发端口 20000
        let t_b5 = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-b5".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-rot".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "mid-rot".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "forward".into(),
                    },
                ],
            },
        )
        .await
        .unwrap();
        let f_b5 = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: t_b5.id,
                name: "f-b5".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20000,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert_eq!(f_b5.listen_port, 20000);

        let t_b5_upd = update_tunnel(
            &state,
            t_b5.id,
            UpsertTunnelReq {
                name: "dt-b5".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    TunnelNodeInput {
                        client_id: "en-rot".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "en-new".into(),
                        role: "entry".into(),
                        hop_index: 0,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: String::new(),
                    },
                    TunnelNodeInput {
                        client_id: "ex-rot".into(),
                        role: "exit".into(),
                        hop_index: 1,
                        listen_port: 0,
                        connect_ip: String::new(),
                        protocol: String::new(),
                        strategy: "fifo".into(),
                        priority: 100,
                        connect_mode: "reverse".into(),
                    },
                ],
            },
        )
        .await
        .expect("新增入口同时切 reverse 时自动分配应跳过既有转发端口 20000");
        let en_new_node = t_b5_upd
            .nodes
            .iter()
            .find(|n| n.client_id == "en-new")
            .unwrap();
        assert_eq!(en_new_node.listen_port, 20001);

        // 5. A-6 / B-4 回归：共享口停用后迟到的 ok=false 回执不得回写 node_statuses
        state
            .db
            .create_client("c-off", "off-relay", "s-off", "")
            .await
            .unwrap();
        let (tx_off, _rx_off) = tokio::sync::mpsc::channel(8);
        let sess_off = Session::new_with_meta(
            "c-off".into(),
            "s-off-1".into(),
            9,
            tokio_util::sync::CancellationToken::new(),
            tx_off,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec![],
        );
        on_apply_result(
            &state,
            &sess_off,
            &ApplyResult {
                revision: 3,
                ok: false,
                service_id: Some(NODE_RELAY_ENTITY_ID),
                entity: Some(ENTITY_NODE_RELAY.into()),
                error: Some(rh_protocol::message::ApplyError {
                    service_id: Some(NODE_RELAY_ENTITY_ID),
                    entity: Some(ENTITY_NODE_RELAY.into()),
                    reason: "bind failed: address already in use".into(),
                }),
            },
        )
        .await;
        assert!(
            !state
                .direct_tunnels
                .node_statuses
                .read()
                .await
                .contains_key(&(
                    ENTITY_NODE_RELAY.to_string(),
                    NODE_RELAY_ENTITY_ID,
                    "c-off".to_string()
                )),
            "共享口未启用时迟到的失败回执不得写入 node_statuses"
        );
    }

    #[tokio::test]
    async fn preferred_exits_validation_compile_remap_prune_and_diagnose() {
        let state = test_state().await;
        for (cid, name, ip) in [
            ("c-en", "entry", "198.51.100.1"),
            ("c-mid", "middle", "198.51.100.2"),
            ("c-ex1", "exit-1", "198.51.100.11"),
            ("c-ex2", "exit-2", "198.51.100.12"),
            ("c-other", "other-exit", "198.51.100.99"),
        ] {
            state
                .db
                .create_client(cid, name, &format!("sec-{cid}"), "")
                .await
                .unwrap();
            state
                .db
                .update_client_network(
                    cid,
                    &crate::db::ClientNetworkUpdate {
                        public_ipv4: Some(ip.into()),
                        port_range: Some("20000-21000".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }

        // 在线注册 entry 会话用于捕获 push_single_forward 与 push_tunnel_rollout 下发内容
        let (tx_en, mut rx_en) = tokio::sync::mpsc::channel(32);
        let sess_en = Session::new_with_meta(
            "c-en".into(),
            "s-en-1".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx_en,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec![],
        );
        state.sessions.register(sess_en.clone());

        let mk_node_in = |cid: &str, role: &str, hop: i64| TunnelNodeInput {
            client_id: cid.into(),
            role: role.into(),
            hop_index: hop,
            listen_port: 0,
            connect_ip: String::new(),
            protocol: String::new(),
            strategy: "fifo".into(),
            priority: 100,
            connect_mode: "forward".into(),
        };

        let tun = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-pref-exits".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    mk_node_in("c-en", "entry", 0),
                    mk_node_in("c-ex1", "exit", 1),
                    mk_node_in("c-ex2", "exit", 1),
                ],
            },
        )
        .await
        .unwrap();
        while rx_en.try_recv().is_ok() {}

        let ex1_id_v1 = tun
            .nodes
            .iter()
            .find(|n| n.client_id == "c-ex1")
            .unwrap()
            .id as u64;
        let ex2_id_v1 = tun
            .nodes
            .iter()
            .find(|n| n.client_id == "c-ex2")
            .unwrap()
            .id as u64;

        // 1. 非法出口（entry / 不属于隧道的 client）必须返回 4202 拒收
        let err_entry = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: tun.id,
                name: "bad-entry-as-exit".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20100,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec!["c-en".into()],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err_entry.0, 4202);

        let err_other = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: tun.id,
                name: "bad-other-exit".into(),
                enabled: true,
                protocol: "tcp".into(),
                listen_ip: String::new(),
                listen_port: 20100,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec!["c-other".into()],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err_other.0, 4202);

        // 2. 合法创建：去空白保序去重，视图与单规则推送均正确携带
        let fwd = create_forward(
            &state,
            UpsertForwardReq {
                tunnel_id: tun.id,
                name: "us-residential".into(),
                enabled: true,
                protocol: "tcp+udp".into(),
                listen_ip: String::new(),
                listen_port: 20101,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec![
                    " c-ex2 ".into(),
                    "".into(),
                    "c-ex1".into(),
                    "c-ex2".into(),
                ],
            },
        )
        .await
        .unwrap();
        assert_eq!(fwd.preferred_exit_client_ids, vec!["c-ex2", "c-ex1"]);

        // 校验 list_forward_views / get_forward_view 透传
        let listed = list_forward_views(&state, Some(tun.id)).await.unwrap();
        assert_eq!(listed[0].preferred_exit_client_ids, vec!["c-ex2", "c-ex1"]);
        let fetched = get_forward_view(&state, fwd.id).await.unwrap().unwrap();
        assert_eq!(fetched.preferred_exit_client_ids, vec!["c-ex2", "c-ex1"]);

        // 校验 push_single_forward 推送给 c-en 的 TunnelForwardSpec 含准确 node_id 顺序
        let mut pushed_exits: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_exits = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_exits, Some(vec![ex2_id_v1, ex1_id_v1]));

        // 校验 build_client_sync_entities 全量同步同样编译准确
        let sync_items = build_client_sync_entities(&state, "c-en").await;
        let synced_fwd = sync_items
            .iter()
            .find_map(|e| match e {
                SyncEntity::TunnelForward(s) if s.id == fwd.id as u64 => Some(s),
                _ => None,
            })
            .expect("sync entities should contain forward");
        assert_eq!(
            synced_fwd.preferred_exit_node_ids,
            vec![ex2_id_v1, ex1_id_v1]
        );

        // 3. 诊断接口：转发规则诊断带 node_id 与 preferred_exit_node_ids，隧道级诊断不含 preferred_exit_node_ids
        // （移除 c-en 在线会话使全部节点立即回报 offline，无需等待超时）
        state.sessions.remove_if_current("c-en", &sess_en);
        let diag_fwd = diagnose_forward(&state, fwd.id).await.unwrap();
        assert_eq!(diag_fwd.preferred_exit_node_ids, vec![ex2_id_v1, ex1_id_v1]);
        assert_eq!(diag_fwd.nodes.len(), 3);
        for nd in &diag_fwd.nodes {
            let expected_id = tun
                .nodes
                .iter()
                .find(|n| n.client_id == nd.client_id)
                .unwrap()
                .id;
            assert_eq!(nd.node_id, expected_id);
        }
        let diag_tun = diagnose_tunnel(&state, tun.id, None).await.unwrap();
        assert!(diag_tun.preferred_exit_node_ids.is_empty());
        let diag_tun_json = serde_json::to_string(&diag_tun).unwrap();
        assert!(!diag_tun_json.contains("preferred_exit_node_ids"));

        // 4. 插入 middle 跳使出口 hop_index 变化导致 node_id 重建：client_id 持久保留并正确重映射到新 node_id
        let (tx_en2, mut rx_en2) = tokio::sync::mpsc::channel(32);
        state.sessions.register(Session::new_with_meta(
            "c-en".into(),
            "s-en-2".into(),
            2,
            tokio_util::sync::CancellationToken::new(),
            tx_en2,
            vec![
                "direct_tunnel".into(),
                CAPABILITY_REVERSE_SHARED_RELAY.into(),
            ],
            vec![],
        ));
        let tun_mid = update_tunnel(
            &state,
            tun.id,
            UpsertTunnelReq {
                name: "dt-pref-exits".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    mk_node_in("c-en", "entry", 0),
                    mk_node_in("c-mid", "middle", 1),
                    mk_node_in("c-ex1", "exit", 2),
                    mk_node_in("c-ex2", "exit", 2),
                ],
            },
        )
        .await
        .unwrap();
        let ex1_id_v2 = tun_mid
            .nodes
            .iter()
            .find(|n| n.client_id == "c-ex1")
            .unwrap()
            .id as u64;
        let ex2_id_v2 = tun_mid
            .nodes
            .iter()
            .find(|n| n.client_id == "c-ex2")
            .unwrap()
            .id as u64;
        assert_ne!(ex2_id_v2, ex2_id_v1);
        let mut pushed_v2: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en2.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_v2 = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_v2, Some(vec![ex2_id_v2, ex1_id_v2]));

        // 4b. middle 节点误填为优先出口必须返回 4202 拒收
        let err_mid = update_forward(
            &state,
            fwd.id,
            UpsertForwardReq {
                tunnel_id: tun.id,
                name: "us-residential".into(),
                enabled: true,
                protocol: "tcp+udp".into(),
                listen_ip: String::new(),
                listen_port: 20101,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec!["c-mid".into()],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err_mid.0, 4202);

        // 5. 移除出口 c-ex2：事务内自动清理规则优先列表，并向入口重推仅剩 ex1_id_v2 的规则
        let _tun_pruned = update_tunnel(
            &state,
            tun.id,
            UpsertTunnelReq {
                name: "dt-pref-exits".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    mk_node_in("c-en", "entry", 0),
                    mk_node_in("c-mid", "middle", 1),
                    mk_node_in("c-ex1", "exit", 2),
                ],
            },
        )
        .await
        .unwrap();
        let fwd_after_prune = get_forward_view(&state, fwd.id).await.unwrap().unwrap();
        assert_eq!(fwd_after_prune.preferred_exit_client_ids, vec!["c-ex1"]);
        let mut pushed_v3: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en2.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_v3 = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_v3, Some(vec![ex1_id_v2]));

        // 5b. 删除 middle 跳（hop 2 -> 1）使 c-ex1 重建新 node_id：优先列表保留并重映射推送新 node_id
        let tun_shrunk = update_tunnel(
            &state,
            tun.id,
            UpsertTunnelReq {
                name: "dt-pref-exits".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    mk_node_in("c-en", "entry", 0),
                    mk_node_in("c-ex1", "exit", 1),
                ],
            },
        )
        .await
        .unwrap();
        let ex1_id_v3 = tun_shrunk
            .nodes
            .iter()
            .find(|n| n.client_id == "c-ex1")
            .unwrap()
            .id as u64;
        assert_ne!(ex1_id_v3, ex1_id_v2);
        let mut pushed_v4: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en2.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_v4 = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_v4, Some(vec![ex1_id_v3]));

        // 6. update_forward 清空优先出口并验证推送空列表，随后重新设置并验证推送新值
        let cleared = update_forward(
            &state,
            fwd.id,
            UpsertForwardReq {
                tunnel_id: tun.id,
                name: "us-residential".into(),
                enabled: true,
                protocol: "tcp+udp".into(),
                listen_ip: String::new(),
                listen_port: 20101,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert!(cleared.preferred_exit_client_ids.is_empty());
        let mut pushed_clear: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en2.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_clear = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_clear, Some(Vec::new()));

        let reset = update_forward(
            &state,
            fwd.id,
            UpsertForwardReq {
                tunnel_id: tun.id,
                name: "us-residential".into(),
                enabled: true,
                protocol: "tcp+udp".into(),
                listen_ip: String::new(),
                listen_port: 20101,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec!["c-ex1".into()],
            },
        )
        .await
        .unwrap();
        assert_eq!(reset.preferred_exit_client_ids, vec!["c-ex1"]);
        let mut pushed_reset: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en2.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_reset = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_reset, Some(vec![ex1_id_v3]));

        // 7. 跨隧道迁移：携带旧隧道出口 c-ex1 拒收 4202；切换为目标隧道出口 c-other 成功并推送新 node_id
        let tun2 = create_tunnel(
            &state,
            UpsertTunnelReq {
                name: "dt-pref-exits-2".into(),
                enabled: true,
                protocol: "tls".into(),
                ip_preference: "auto".into(),
                use_compression: false,
                allow_private_targets: false,
                bandwidth_limit: String::new(),
                remark: String::new(),
                nodes: vec![
                    mk_node_in("c-en", "entry", 0),
                    mk_node_in("c-other", "exit", 1),
                ],
            },
        )
        .await
        .unwrap();
        while rx_en2.try_recv().is_ok() {}
        let other_exit_id = tun2
            .nodes
            .iter()
            .find(|n| n.client_id == "c-other")
            .unwrap()
            .id as u64;
        let err_cross = update_forward(
            &state,
            fwd.id,
            UpsertForwardReq {
                tunnel_id: tun2.id,
                name: "us-residential".into(),
                enabled: true,
                protocol: "tcp+udp".into(),
                listen_ip: String::new(),
                listen_port: 20101,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec!["c-ex1".into()],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err_cross.0, 4202);

        let migrated = update_forward(
            &state,
            fwd.id,
            UpsertForwardReq {
                tunnel_id: tun2.id,
                name: "us-residential".into(),
                enabled: true,
                protocol: "tcp+udp".into(),
                listen_ip: String::new(),
                listen_port: 20101,
                remote_addrs: vec!["93.184.216.34:443".into()],
                target_strategy: "fifo".into(),
                proxy_proto_in: "none".into(),
                proxy_proto_out: "none".into(),
                bandwidth_limit: String::new(),
                max_conns: 0,
                remark: String::new(),
                preferred_exit_client_ids: vec!["c-other".into()],
            },
        )
        .await
        .unwrap();
        assert_eq!(migrated.tunnel_id, tun2.id);
        assert_eq!(migrated.preferred_exit_client_ids, vec!["c-other"]);
        let mut pushed_migrated: Option<Vec<u64>> = None;
        while let Ok(msg) = rx_en2.try_recv() {
            if let ServerMessage::ServiceUpdate(upd) = msg {
                if let SyncEntity::TunnelForward(spec) = upd.entity {
                    if spec.id == fwd.id as u64 {
                        pushed_migrated = Some(spec.preferred_exit_node_ids);
                    }
                }
            }
        }
        assert_eq!(pushed_migrated, Some(vec![other_exit_id]));
    }
}
