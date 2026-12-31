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
    ForwardProto, PeerTarget, ProbeHopResult, RelayListenerSpec, RouteStrategy, TunnelDiagnose,
    TunnelForwardSpec, TunnelNodeRole, TunnelProbeReport, TunnelRouteSpec, TunnelTrafficReport,
    TunnelTransport, DEFAULT_HOP_TTL, ENTITY_RELAY_LISTENER, ENTITY_TUNNEL_FORWARD,
    ENTITY_TUNNEL_ROUTE,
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
    pub role: String,
    pub hop_index: i64,
    pub listen_port: u16,
    pub port_auto: bool,
    pub connect_ip: String,
    pub protocol: String,
    pub strategy: String,
    pub auth_version: i64,
    pub priority: i64,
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
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DiagnoseNodeReport {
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
    let tunnel_enabled: HashMap<i64, bool> = tunnels.iter().map(|t| (t.id, t.enabled)).collect();
    let node_status_snap = state.direct_tunnels.node_statuses.read().await;

    let mut nodes_by_tid: HashMap<i64, Vec<DirectTunnelNodeView>> = HashMap::new();
    for n in all_nodes {
        let t_enabled = tunnel_enabled.get(&n.tunnel_id).copied().unwrap_or(false);
        nodes_by_tid
            .entry(n.tunnel_id)
            .or_default()
            .push(build_node_view(
                state,
                t_enabled,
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
    let node_status_snap = state.direct_tunnels.node_statuses.read().await;
    let node_views = nodes
        .iter()
        .map(|n| build_node_view(state, t.enabled, n, &client_map, &node_status_snap))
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

fn compute_node_runtime_status(
    tunnel_enabled: bool,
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
    let mut keys = Vec::new();
    if n.role == "middle" || n.role == "exit" {
        keys.push((
            ENTITY_RELAY_LISTENER.to_string(),
            n.id as u64,
            n.client_id.clone(),
        ));
    }
    if n.role == "entry" || n.role == "middle" {
        keys.push((
            ENTITY_TUNNEL_ROUTE.to_string(),
            route_id_for(n.tunnel_id, n.hop_index),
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
    n: &DirectTunnelNodeRow,
    client_map: &HashMap<&str, &ClientRow>,
    node_statuses: &HashMap<(String, u64, String), NodeApplyStatus>,
) -> DirectTunnelNodeView {
    let sess = state.sessions.get(&n.client_id);
    let cli = client_map.get(n.client_id.as_str()).copied();
    let (runtime_status, runtime_message) =
        compute_node_runtime_status(tunnel_enabled, n, cli, node_statuses);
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
        role: n.role.clone(),
        hop_index: n.hop_index,
        listen_port: n.listen_port,
        port_auto: n.port_auto,
        connect_ip: n.connect_ip.clone(),
        protocol: n.protocol.clone(),
        strategy: n.strategy.clone(),
        auth_version: n.auth_version,
        priority: n.priority,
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

/// 解析从上游节点拨号到下游节点的目标主机（支持显式 `connect_ip`、客户端声明公网/内网 IP 与在线 `reported_ips`）。
pub fn resolve_dial_host(
    to_client: &ClientRow,
    connect_ip: &str,
    ip_preference: &str,
    state: &AppState,
) -> Option<String> {
    let explicit = connect_ip.trim();
    if !explicit.is_empty() {
        return parse_connect_endpoint(explicit).ok().map(|(h, _)| h);
    }
    let v4 = (!to_client.public_ipv4.trim().is_empty()).then(|| to_client.public_ipv4.trim());
    let v6 = (!to_client.public_ipv6.trim().is_empty()).then(|| to_client.public_ipv6.trim());
    let intra = (!to_client.intranet_ip.trim().is_empty()).then(|| to_client.intranet_ip.trim());
    let sess = state.sessions.get(&to_client.id);
    let rep_v4 = sess.as_ref().and_then(|s| {
        s.reported_ips
            .iter()
            .find(|ip| ip.parse::<std::net::Ipv4Addr>().is_ok())
            .map(String::as_str)
    });
    let rep_v6 = sess.as_ref().and_then(|s| {
        s.reported_ips
            .iter()
            .find(|ip| ip.parse::<std::net::Ipv6Addr>().is_ok())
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

/// 解析上游实际拨号地址 `host:port`：若 `connect_ip` 显式携带外部映射端口（如 `203.0.113.10:28888`），
/// 则上游按外部端口拨号而下游仍监听本机 `listen_port`；否则沿用 `listen_port`。
pub fn resolve_dial_addr(
    to_client: &ClientRow,
    connect_ip: &str,
    listen_port: u16,
    ip_preference: &str,
    state: &AppState,
) -> Option<String> {
    let explicit = connect_ip.trim();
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
    let host = resolve_dial_host(to_client, "", ip_preference, state)?;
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
        if n.role != "entry" && !n.connect_ip.trim().is_empty() {
            parse_connect_endpoint(&n.connect_ip).map_err(|e| (4102, e))?;
        }
        match n.role.as_str() {
            "entry" => {
                if n.hop_index != 0 {
                    return Err((4105, "entry 节点的 hop_index 必须为 0".into()));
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

    // 校验所有 middle / exit 节点必须能解析出拨号目标地址，并分配/校验监听端口
    let existing_by_key: HashMap<(&str, &str, i64), &DirectTunnelNodeRow> = existing_nodes
        .iter()
        .map(|n| ((n.client_id.as_str(), n.role.as_str(), n.hop_index), n))
        .collect();

    let mut prepared_nodes: Vec<NewDirectTunnelNode> = Vec::with_capacity(req.nodes.len());
    // 1. entry 节点（无中继监听端口，connect_ip 统一规范为空）
    for n in &entry_clients {
        prepared_nodes.push(NewDirectTunnelNode {
            client_id: n.client_id.clone(),
            role: "entry".to_string(),
            hop_index: 0,
            listen_port: 0,
            port_auto: false,
            connect_ip: String::new(),
            protocol: n.protocol.trim().to_ascii_lowercase(),
            strategy: n.strategy.trim().to_ascii_lowercase(),
            auth_secret: String::new(),
            auth_secret_old: String::new(),
            auth_version: 1,
            priority: n.priority,
        });
    }

    // 2. middle & exit 节点（须可解析拨号地址 + 分配/校验监听端口 + 保留旧密钥或生成新密钥）
    let mut relay_inputs: Vec<(&TunnelNodeInput, i64)> = Vec::new();
    for (&hop, list) in &middle_hops {
        for n in list {
            relay_inputs.push((n, hop));
        }
    }
    for n in &exit_nodes {
        relay_inputs.push((n, exit_hop_index));
    }

    for (n, resolved_hop) in relay_inputs {
        let cli = client_map
            .get(&n.client_id)
            .ok_or_else(|| (4104, format!("客户端不存在: {}", n.client_id)))?;
        let canonical_connect_ip = canonicalize_connect_ip(&n.connect_ip).map_err(|e| (4102, e))?;
        if resolve_dial_host(cli, &canonical_connect_ip, &ip_pref, state).is_none() {
            return Err((
                4106,
                format!(
                    "节点 {} 未配置公网/内网 IP 或 connect_ip，且当前无已上报 IP，上游无法直连",
                    cli.name
                ),
            ));
        }
        let nproto = n.protocol.trim().to_ascii_lowercase();
        let eff_proto = effective_node_proto(&proto, &nproto);
        let l4 = transport_l4(eff_proto);
        let listen_ip = effective_listen_ip("", cli).map_err(|e| (4102, e))?;
        let range_set = PortRangeSet::parse(&cli.port_range).ok_or_else(|| {
            (
                4102,
                format!("节点 {} port_range 非法: {}", cli.name, cli.port_range),
            )
        })?;
        let occupied = state
            .db
            .list_client_occupied_ports(&cli.id, existing_tunnel_id, None, None)
            .await
            .map_err(|e| (500, format!("{e}")))?;

        let (final_port, port_auto) = if n.listen_port > 0 {
            if !range_set.allows_manual(n.listen_port) {
                return Err((
                    4107,
                    format!(
                        "节点 {} 端口 {} 不在允许端口范围({})内",
                        cli.name, n.listen_port, cli.port_range
                    ),
                ));
            }
            if let Some(msg) = has_port_conflict(&occupied, &[l4], listen_ip, n.listen_port) {
                return Err((4108, format!("节点 {} {msg}", cli.name)));
            }
            // 编辑场景下若提交端口与该节点既有端口完全一致，沿用既有 port_auto 标记，避免改备注误翻为手工
            let keep_auto = existing_by_key
                .get(&(n.client_id.as_str(), n.role.as_str(), resolved_hop))
                .map(|old| old.listen_port == n.listen_port && old.port_auto)
                .unwrap_or(false);
            (n.listen_port, keep_auto)
        } else {
            // 若是编辑且节点此前已有自动分配端口且依然无冲突、在范围内，优先保留原端口减少扰动
            let reuse = existing_by_key
                .get(&(n.client_id.as_str(), n.role.as_str(), resolved_hop))
                .filter(|old| {
                    old.listen_port > 0
                        && range_set.allows_manual(old.listen_port)
                        && has_port_conflict(&occupied, &[l4], listen_ip, old.listen_port).is_none()
                })
                .map(|old| old.listen_port);
            if let Some(p) = reuse {
                (p, true)
            } else {
                let effective = range_set.effective_for_auto();
                let is_free = |p: u16| has_port_conflict(&occupied, &[l4], listen_ip, p).is_none();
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

        let (secret, secret_old, auth_ver) =
            match existing_by_key.get(&(n.client_id.as_str(), n.role.as_str(), resolved_hop)) {
                Some(old) if !old.auth_secret.is_empty() => (
                    old.auth_secret.clone(),
                    old.auth_secret_old.clone(),
                    old.auth_version.max(1),
                ),
                _ => (generate_node_secret(), String::new(), 1),
            };

        prepared_nodes.push(NewDirectTunnelNode {
            client_id: n.client_id.clone(),
            role: n.role.clone(),
            hop_index: resolved_hop,
            listen_port: final_port,
            port_auto,
            connect_ip: canonical_connect_ip,
            protocol: nproto,
            strategy: n.strategy.trim().to_ascii_lowercase(),
            auth_secret: secret,
            auth_secret_old: secret_old,
            auth_version: auth_ver,
            priority: n.priority,
        });
    }

    // 3. 若隧道编辑新增了 entry 节点，复核全部既有转发规则的端口范围、跨表冲突及同隧道既有规则互冲突（R1.2 / B-3）
    if !existing_forwards.is_empty() {
        let old_entries: HashSet<&str> = existing_nodes
            .iter()
            .filter(|n| n.role == "entry")
            .map(|n| n.client_id.as_str())
            .collect();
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
                .list_client_occupied_ports(&cli.id, existing_tunnel_id, None, None)
                .await
                .map_err(|e| (500, format!("{e}")))?;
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

// ---------------- 实体编译（DB -> RelayListenerSpec / TunnelRouteSpec / TunnelForwardSpec） ----------------

struct CompiledClientSpecs {
    listeners: Vec<RelayListenerSpec>,
    routes: Vec<TunnelRouteSpec>,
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

    // 1. 中继监听器（middle + exit）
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
        let spec = RelayListenerSpec {
            id: n.id as u64,
            tunnel_id: tunnel.id as u64,
            role,
            enabled: tunnel.enabled && cli.enabled,
            listen_addr: effective_listen_ip_str("", cli),
            listen_port: n.listen_port,
            transport,
            auth_secret: n.auth_secret.clone(),
            auth_secret_old: n.auth_secret_old.clone(),
            // 私网出站双保险交集（R3.1）：必须隧道级 AND 出口节点级同时允许
            allow_private_targets: tunnel.allow_private_targets && cli.allow_private_egress,
            next_route_id: (role == TunnelNodeRole::Middle)
                .then(|| route_id_for(tunnel.id, n.hop_index)),
        };
        by_client
            .entry(n.client_id.clone())
            .or_insert_with(|| CompiledClientSpecs {
                listeners: Vec::new(),
                routes: Vec::new(),
                forwards: Vec::new(),
            })
            .listeners
            .push(spec);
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
        for next in sorted_next {
            let Some(next_cli) = client_map.get(&next.client_id) else {
                continue;
            };
            if !next_cli.enabled {
                continue;
            }
            let Some(dial_addr) = resolve_dial_addr(
                next_cli,
                &next.connect_ip,
                next.listen_port,
                &tunnel.ip_preference,
                state,
            ) else {
                continue;
            };
            let eff_proto = effective_node_proto(&tunnel.protocol, &next.protocol);
            let transport = parse_transport(eff_proto).unwrap_or(TunnelTransport::Tls);
            peers.push(PeerTarget {
                node_id: next.id as u64,
                addr: dial_addr,
                transport,
                auth_secret: next.auth_secret.clone(),
                pool_carriers: default_pool_carriers(transport),
            });
        }
        let retries = peers.len().saturating_sub(1).min(3) as u32;
        let bw = (!tunnel.bandwidth_limit.is_empty()).then(|| tunnel.bandwidth_limit.clone());
        for cur in hop_nodes {
            let Some(cli) = client_map.get(&cur.client_id) else {
                continue;
            };
            let route = TunnelRouteSpec {
                id: route_id_for(tunnel.id, hop),
                tunnel_id: tunnel.id as u64,
                enabled: tunnel.enabled && cli.enabled && !peers.is_empty(),
                strategy: parse_strategy(&cur.strategy).unwrap_or(RouteStrategy::Fifo),
                fail_timeout_s: 60,
                max_fails: 1,
                retries,
                use_compression: tunnel.use_compression,
                bandwidth_limit: bw.clone(),
                peers: peers.clone(),
            };
            by_client
                .entry(cur.client_id.clone())
                .or_insert_with(|| CompiledClientSpecs {
                    listeners: Vec::new(),
                    routes: Vec::new(),
                    forwards: Vec::new(),
                })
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
            .or_insert_with(|| CompiledClientSpecs {
                listeners: Vec::new(),
                routes: Vec::new(),
                forwards: Vec::new(),
            });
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
            };
            entry.forwards.push(spec);
        }
    }

    by_client
}

/// 构造某客户端在全量 `ServiceSync` 阶段应收到的直连隧道实体集合。
/// 调用方须先确认该客户端会话具备 `"direct_tunnel"` capability。
pub async fn build_client_sync_entities(state: &AppState, client_id: &str) -> Vec<SyncEntity> {
    let Ok(my_nodes) = state
        .db
        .list_direct_tunnel_nodes_for_client(client_id)
        .await
    else {
        return Vec::new();
    };
    if my_nodes.is_empty() {
        return Vec::new();
    }
    let tids: BTreeSet<i64> = my_nodes.iter().map(|n| n.tunnel_id).collect();
    let Ok(clients) = state.db.list_clients().await else {
        return Vec::new();
    };
    let client_map: HashMap<String, ClientRow> =
        clients.into_iter().map(|c| (c.id.clone(), c)).collect();
    let mut out = Vec::new();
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
            for l in specs.listeners {
                if l.enabled {
                    out.push(SyncEntity::RelayListener(Box::new(l)));
                }
            }
            for r in specs.routes {
                if r.enabled {
                    out.push(SyncEntity::TunnelRoute(Box::new(r)));
                }
            }
            for f in specs.forwards {
                if f.enabled {
                    out.push(SyncEntity::TunnelForward(Box::new(f)));
                }
            }
        }
    }
    out
}

// ---------------- 两阶段下游优先下发（严格门控 direct_tunnel capability） ----------------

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

/// 两阶段下游优先推送整条隧道配置（含移除已摘除节点的旧实体）。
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

    // 停用状态：合并 nodes 与 old_nodes 去重后按上游 -> 下游逆序发送 ServiceRemove，
    // 防止单次编辑同时设 enabled=false 与移除节点时旧节点遗漏停服。
    if !tunnel.enabled {
        let mut seen_entry: HashSet<String> = HashSet::new();
        let mut seen_middle: HashSet<(String, i64, i64)> = HashSet::new();
        let mut seen_exit: HashSet<(String, i64)> = HashSet::new();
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
                "middle" if seen_middle.insert((n.client_id.clone(), n.id, n.hop_index)) => {
                    send_remove_capable(
                        state,
                        &n.client_id,
                        rev,
                        ENTITY_TUNNEL_ROUTE,
                        route_id_for(tunnel.id, n.hop_index),
                    )
                    .await;
                    send_remove_capable(
                        state,
                        &n.client_id,
                        rev,
                        ENTITY_RELAY_LISTENER,
                        n.id as u64,
                    )
                    .await;
                }
                "exit" if seen_exit.insert((n.client_id.clone(), n.id)) => {
                    send_remove_capable(
                        state,
                        &n.client_id,
                        rev,
                        ENTITY_RELAY_LISTENER,
                        n.id as u64,
                    )
                    .await;
                }
                _ => {}
            }
        }
        return;
    }

    // 预清理（Phase 0）：先移除被替换/摘除的旧节点实体，确保同客户端变更 hop_index/角色并复用原端口时，
    // 客户端 FIFO worker 严格先关闭旧监听器释放端口，再绑定新监听器（彻底消除 EADDRINUSE）。
    let new_node_ids: HashSet<i64> = nodes.iter().map(|n| n.id).collect();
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
        if (old.role == "middle" || old.role == "exit") && !new_node_ids.contains(&old.id) {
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
                ENTITY_RELAY_LISTENER,
                old.id as u64,
            )
            .await;
        }
    }

    // Phase 1：下游优先推送全部 RelayListener（从最大 hop_index 往 hop 1），并有界等待确认
    let mut relay_nodes: Vec<&DirectTunnelNodeRow> = nodes
        .iter()
        .filter(|n| n.role == "middle" || n.role == "exit")
        .collect();
    relay_nodes.sort_by_key(|a| std::cmp::Reverse(a.hop_index));

    let mut phase1_waiters = Vec::new();
    let mut registered_keys: Vec<(String, u64, String)> = Vec::new();
    for n in &relay_nodes {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        for l in &specs.listeners {
            if l.id == n.id as u64 && l.enabled {
                if capable_session(state, &n.client_id).is_none() {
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
                    registered_keys.push(key);
                    phase1_waiters.push(rx);
                } else {
                    // 显式先 drop(rx) 再按 tx.is_closed() 清理，避免词法作用域末尾才析构导致清理失效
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
    }
    if !phase1_waiters.is_empty() {
        let _ = tokio::time::timeout(
            PHASE1_WAIT_TIMEOUT,
            futures::future::join_all(phase1_waiters),
        )
        .await;
        // 无论超时与否，清扫所有 receiver 已 drop 的失效 sender，防止 rollout_waiters 增长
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

    // Phase 2：推送出向 TunnelRoute（middle 然后 entry）与入口 TunnelForward
    let mut route_nodes: Vec<&DirectTunnelNodeRow> = nodes
        .iter()
        .filter(|n| n.role == "middle" || n.role == "entry")
        .collect();
    route_nodes.sort_by_key(|a| std::cmp::Reverse(a.hop_index));
    for n in &route_nodes {
        let Some(specs) = compiled.get(&n.client_id) else {
            continue;
        };
        let rev = rev_for(revs, &n.client_id);
        for r in &specs.routes {
            if r.enabled {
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
        if n.role == "entry" {
            for f in &specs.forwards {
                if f.enabled {
                    send_update_capable(
                        state,
                        &n.client_id,
                        rev,
                        SyncEntity::TunnelForward(Box::new(f.clone())),
                    )
                    .await;
                } else {
                    send_remove_capable(state, &n.client_id, rev, ENTITY_TUNNEL_FORWARD, f.id)
                        .await;
                }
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
            ENTITY_RELAY_LISTENER => !old_node_ids.contains(eid),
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
            ENTITY_RELAY_LISTENER => !node_ids.contains(eid),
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
            ENTITY_RELAY_LISTENER => !node_id_set.contains(eid),
            ENTITY_TUNNEL_FORWARD => !fwd_id_set.contains(eid),
            ENTITY_TUNNEL_ROUTE => (*eid >> 4) != id as u64,
            _ => true,
        });
    }
    drop(_cli_g);

    // 逆序（上游 -> 下游）向在线具备 capability 的客户端发送 ServiceRemove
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
        send_remove_capable(state, &n.client_id, rev, ENTITY_RELAY_LISTENER, n.id as u64).await;
    }
    for n in nodes.iter().filter(|n| n.role == "exit") {
        let rev = rev_for(&revs, &n.client_id);
        send_remove_capable(state, &n.client_id, rev, ENTITY_RELAY_LISTENER, n.id as u64).await;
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
        let _tun_g = st_bg.direct_tunnels.lock_tunnels(&[id]).await;
        let mut any_cleared = false;
        for (node_id, target_ver) in &versions_bg {
            match st_bg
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
                st_bg.db.get_direct_tunnel(id).await,
                st_bg.db.list_direct_tunnel_nodes(id).await,
                st_bg.db.list_clients().await,
            ) {
                let relay_cids: Vec<String> = new_nodes
                    .iter()
                    .filter(|n| n.role == "middle" || n.role == "exit")
                    .map(|n| n.client_id.clone())
                    .collect();
                let cmap: HashMap<String, ClientRow> =
                    clients.into_iter().map(|c| (c.id.clone(), c)).collect();
                let compiled = compile_tunnel_specs(&st_bg, &t, &new_nodes, &[], &cmap);
                let mut to_push: Vec<(String, u64, RelayListenerSpec)> = Vec::new();
                {
                    let _cli_g = lock_clients(&st_bg, &relay_cids).await;
                    for n in new_nodes
                        .iter()
                        .filter(|n| n.role == "middle" || n.role == "exit")
                    {
                        if let Some(specs) = compiled.get(&n.client_id) {
                            for l in &specs.listeners {
                                if l.id == n.id as u64 && l.enabled {
                                    let rev =
                                        st_bg.db.bump_revision(&n.client_id).await.unwrap_or(0);
                                    st_bg.bump_cfg_gen(&n.client_id);
                                    to_push.push((n.client_id.clone(), rev, l.clone()));
                                }
                            }
                        }
                    }
                }
                for (cid, rev, l) in to_push {
                    send_update_capable(&st_bg, &cid, rev, SyncEntity::RelayListener(Box::new(l)))
                        .await;
                }
            }
        }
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

    for n in &nodes {
        let name = cname
            .get(&n.client_id)
            .cloned()
            .unwrap_or_else(|| n.client_id.clone());
        let Some(sess) = state.sessions.get(&n.client_id) else {
            pre_reports.insert(
                n.client_id.clone(),
                DiagnoseNodeReport {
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
    Ok(TunnelDiagnoseResponse {
        tunnel_id,
        forward_id: forward.map(|f| f.id),
        forward_name: forward.map(|f| f.name.clone()),
        listen_port: forward.map(|f| f.listen_port),
        request_id,
        target_addr: primary_target,
        target_addrs: clean_targets,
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

async fn load_entry_clients(
    state: &AppState,
    tunnel_id: i64,
) -> Result<(DirectTunnelRow, Vec<ClientRow>), (i32, String)> {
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
    Ok((tunnel, entries))
}

async fn push_single_forward(
    state: &Arc<AppState>,
    tunnel: &DirectTunnelRow,
    forward: &DirectTunnelForwardRow,
    entry_clients: &[ClientRow],
    revs: &[(String, i64)],
) {
    for cli in entry_clients {
        let rev = rev_for(revs, &cli.id);
        let enabled = tunnel.enabled && forward.enabled && cli.enabled;
        if enabled {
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
    let _tun_g = state.direct_tunnels.lock_tunnels(&[req.tunnel_id]).await;
    let _port_g = state.direct_tunnels.lock_port_alloc().await;

    let (tunnel, entries) = load_entry_clients(state, req.tunnel_id).await?;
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
            if let Ok(tnodes) = state.db.list_direct_tunnel_nodes(row.tunnel_id).await {
                aggregate_forward_status(state, row.id, &tnodes).await;
            }
        }
        push_single_forward(state, &tunnel, &row, &entries, &revs).await;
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
    let (old_row, _tun_g) = lock_forward_tunnels(state, id, Some(req.tunnel_id)).await?;
    let _port_g = state.direct_tunnels.lock_port_alloc().await;

    let (_, old_entries) = load_entry_clients(state, old_row.tunnel_id)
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
            )
        });
    let (tunnel, new_entries) = load_entry_clients(state, req.tunnel_id).await?;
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
            if let Ok(tnodes) = state.db.list_direct_tunnel_nodes(row.tunnel_id).await {
                aggregate_forward_status(state, row.id, &tnodes).await;
            }
        }
        push_single_forward(state, &tunnel, &row, &new_entries, &revs).await;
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
    let (tunnel, entries) = load_entry_clients(state, fwd.tunnel_id).await?;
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
            if let Ok(tnodes) = state.db.list_direct_tunnel_nodes(row.tunnel_id).await {
                aggregate_forward_status(state, row.id, &tnodes).await;
            }
        }
        push_single_forward(state, &tunnel, &row, &entries, &revs).await;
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

    let (tunnel, entries) = load_entry_clients(state, fwd.tunnel_id).await?;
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
            if let Ok(tnodes) = state.db.list_direct_tunnel_nodes(row.tunnel_id).await {
                aggregate_forward_status(state, row.id, &tnodes).await;
            }
        }
        push_single_forward(state, &tunnel, &row, &entries, &revs).await;
    }
    get_forward_view(state, id)
        .await
        .map_err(|e| (500, e))?
        .ok_or_else(|| (4204, "转发规则不存在".into()))
}

pub async fn delete_forward(state: &Arc<AppState>, id: i64) -> Result<(), (i32, String)> {
    let (fwd, _tun_g) = lock_forward_tunnels(state, id, None).await?;
    let (_, entries) = load_entry_clients(state, fwd.tunnel_id)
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

/// 修改客户端 `listen_ip`、`port_range` 或公网/内网 IP 前，复核其名下既有直连中继与转发端口是否兼容、
/// 以及作为 `middle`/`exit` 节点是否仍可解析直连拨号地址。
/// 若涉及 `listen_ip`/`port_range` 变更，调用方须已按全局锁序持有 `port_alloc_lock -> client serial_lock`。
pub async fn validate_client_network_compatibility(
    state: &AppState,
    current_client: &ClientRow,
    new_listen_ip: &str,
    new_port_range: &str,
    new_public_ipv4: &str,
    new_public_ipv6: &str,
    new_intranet_ip: &str,
) -> Result<(), String> {
    let client_id = current_client.id.as_str();
    let range_set = PortRangeSet::parse(new_port_range)
        .ok_or_else(|| format!("port_range 非法: {new_port_range}"))?;
    let eff_ip_str = if new_listen_ip.trim().is_empty() {
        "0.0.0.0"
    } else {
        new_listen_ip.trim()
    };
    let eff_ip =
        parse_bind_ip(eff_ip_str).ok_or_else(|| format!("listen_ip 非法: {eff_ip_str}"))?;

    let my_nodes = state
        .db
        .list_direct_tunnel_nodes_for_client(client_id)
        .await
        .map_err(|e| format!("{e}"))?;
    if my_nodes.is_empty() {
        return Ok(());
    }
    let mut candidate_client = current_client.clone();
    candidate_client.public_ipv4 = new_public_ipv4.trim().to_string();
    candidate_client.public_ipv6 = new_public_ipv6.trim().to_string();
    candidate_client.intranet_ip = new_intranet_ip.trim().to_string();

    // 1. 复核该客户端名下 middle/exit 中继端口与拨号地址可达性
    for n in my_nodes
        .iter()
        .filter(|n| n.role == "middle" || n.role == "exit")
    {
        if !range_set.allows_manual(n.listen_port) {
            return Err(format!(
                "新 port_range({new_port_range}) 不包含既有中继节点端口 {}",
                n.listen_port
            ));
        }
        let tunnel_row = state.db.get_direct_tunnel(n.tunnel_id).await.ok().flatten();
        let ip_pref = tunnel_row
            .as_ref()
            .map(|t| t.ip_preference.as_str())
            .unwrap_or("auto");
        if resolve_dial_addr(
            &candidate_client,
            &n.connect_ip,
            n.listen_port,
            ip_pref,
            state,
        )
        .is_none()
        {
            return Err(format!(
                "修改 IP 后中继节点 {} 在隧道 #{} 无法解析直连地址（请保留公网/内网 IP 或为节点配置 connect_ip）",
                current_client.name, n.tunnel_id
            ));
        }
        let tunnel_proto = tunnel_row
            .map(|t| t.protocol)
            .unwrap_or_else(|| "tls".into());
        let l4 = transport_l4(effective_node_proto(&tunnel_proto, &n.protocol));
        let occupied = state
            .db
            .list_client_occupied_ports(client_id, Some(n.tunnel_id), None, None)
            .await
            .map_err(|e| format!("{e}"))?;
        if let Some(msg) = has_port_conflict(&occupied, &[l4], eff_ip, n.listen_port) {
            return Err(format!("新监听地址导致中继端口冲突: {msg}"));
        }
    }
    // 2. 复核该客户端作为 entry 承载的全部直连转发规则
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
                    "新 port_range({new_port_range}) 不包含既有转发规则 {} 的端口 {}",
                    f.name, f.listen_port
                ));
            }
            if f.listen_ip.trim().is_empty() {
                let l4s: &[&str] = match f.protocol.as_str() {
                    "tcp" => &["tcp"],
                    "udp" => &["udp"],
                    _ => &["tcp", "udp"],
                };
                let occupied = state
                    .db
                    .list_client_occupied_ports(client_id, None, Some(f.id), None)
                    .await
                    .map_err(|e| format!("{e}"))?;
                if let Some(msg) = has_port_conflict(&occupied, l4s, eff_ip, f.listen_port) {
                    return Err(format!("新监听地址导致转发规则 {} 端口冲突: {msg}", f.name));
                }
            }
        }
    }
    Ok(())
}

/// 客户端启用/禁用或网络/私网出站参数变更后的统一热联动入口（须在释放客户端 `serial_lock` 后调用）。
/// 严格按 `tunnel_locks(升序) -> client serial_locks(字典升序)` 加锁，跳过已停用隧道：
/// - `allow_private_egress` 撤权/放行或 IP/`listen_ip` 变更立即推送更新至受影响上下游节点；
/// - 客户端禁用时移除其在各隧道的实体并摘除上游 peer，且状态聚合感知禁用节点；
/// - 客户端重新启用时自动恢复其监听/路由并重新加入上游 peer 列表。
pub async fn on_client_changed(state: &Arc<AppState>, client_id: &str, disabled_now: bool) {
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
    if disabled_now {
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
        // 清理本隧道旧节点状态缓存（含该客户端名下 ENTITY_TUNNEL_FORWARD，确保禁用/启用/网络变更后与 entry_statuses 严格一致）
        {
            let node_ids: HashSet<u64> = tnodes.iter().map(|n| n.id as u64).collect();
            let fwd_ids: HashSet<u64> = forwards.iter().map(|f| f.id as u64).collect();
            let mut st = state.direct_tunnels.node_statuses.write().await;
            st.retain(|(et, eid, cid), _| match et.as_str() {
                ENTITY_RELAY_LISTENER => !node_ids.contains(eid),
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
        if disabled_now {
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
                        ENTITY_RELAY_LISTENER,
                        n.id as u64,
                    )
                    .await;
                }
            }
        }
        // 推送最新收敛配置（含 allow_private_egress 撤权、IP/listen_ip 变更、禁用摘除或启用恢复）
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
        ENTITY_RELAY_LISTENER => {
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
                    listener_id = entity_id,
                    "apply result for foreign relay_listener; ignored"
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
    let (worst_status, worst_msg) = {
        let g = state.direct_tunnels.node_statuses.read().await;
        let mut worst_status = "running".to_string();
        let mut worst_msg = String::new();
        // 按节点（client_id）粒度合并（middle 同时有 listener + route 时只计 1 个节点），并统计处于最高异常严重级的去重节点数
        let mut worst_bad_clients: HashSet<&str> = HashSet::new();
        for n in &nodes {
            let cli = client_map.get(n.client_id.as_str()).copied();
            let cname = cli.map(|c| c.name.as_str()).unwrap_or(n.client_id.as_str());
            let (node_st, node_raw_msg) = compute_node_runtime_status(true, n, cli, &g);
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
            },
        )
        .await
        .unwrap();
        assert_eq!(f_stopped.runtime_status, "stopped");
        assert_eq!(f_stopped.entry_statuses[0].status, "stopped");
    }
}
