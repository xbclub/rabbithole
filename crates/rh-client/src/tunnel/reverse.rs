//! 反向拨号器 (`ReverseDialSpec`)：NAT 出口 / 无入站中间跳主动向上游维护常驻加密多路复用载体，
//! 并直接复用 `listener::serve_authenticated_mux_streams` 承接上游发起的业务流。
//!
//! 关键特性：
//! - 每上游维护 `k = pool_carriers.clamp(1, 4)` 条常驻反向连接，指数退避重连（`500ms..15s` + 抖动）；
//! - 反向握手严格传入 `PeerLinkMode::Reverse` 与 `node_id = spec.id`（严禁取上游 `node_id`）；
//! - 握手成功后（在 `PEER_CERT` / `PEER_AUTH_ACK` 之后）立即反转 0 号控制流角色：下游运行
//!   `run_server_keepalive` 响应上游 `PEER_PING`，确保上游 `PeerPool` 实时采集 EWMA RTT 与 1-RTT 诊断；
//! - **Make-Before-Break 热更新（密钥轮换零中断）**：当 `upstreams` 密钥或地址变更时，先中止旧拨号器
//!   的重连循环并立刻用新密钥拨出新反向载体，已建立的旧反向载体继续承载存量业务流直至远端上游优雅排空关闭
//!   （叠加本地 `REVERSE_DRAIN_GRACE = 60s` 兜底防孤儿）。

use crate::tunnel::auth::{
    client_handshake_with_mode, run_server_keepalive, to_transport_protocol, MuxShutdownGuard,
};
use crate::tunnel::listener::{
    serve_authenticated_mux_streams, RouteLookup, StreamHandlerConfig, MAX_EXIT_UDP_SOCKETS,
};
use crate::tunnel::pool::{extract_sni_host, resolve_peer_addr};
use anyhow::Result;
use rh_protocol::{PeerLinkMode, PeerTarget, ReverseDialSpec, TunnelNodeRole};
use rh_transport::{ClientTransportConfig, TlsClientOptions};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Make-Before-Break 退役旧反向载体的本地排空兜底宽限期（与上游 `CARRIER_DRAIN_GRACE` 对齐）。
const REVERSE_DRAIN_GRACE: Duration = Duration::from_secs(60);
const RECONNECT_MIN_MS: u64 = 500;
const RECONNECT_MAX_MS: u64 = 15_000;

type UpstreamKey = (u64, String, u8, String, u16);

fn upstream_key(u: &PeerTarget) -> UpstreamKey {
    (
        u.node_id,
        u.addr.clone(),
        u.transport as u8,
        u.auth_secret.clone(),
        u.pool_carriers.clamp(1, 4),
    )
}

struct UpstreamDialer {
    /// 仅控制重连循环与在途拨号；Make-Before-Break 退役时立刻取消它以停止重连，但让已建立载体自然排空。
    reconnect_cancel: CancellationToken,
    /// 控制已建立的存量反向载体；强制关闭或宽限期满时取消。
    active_cancel: CancellationToken,
}

impl UpstreamDialer {
    /// Make-Before-Break 优雅退役：立刻停重连与在途拨号，存量已建载体由远端排空自然关闭（60s 兜底强关）。
    fn retire_make_before_break(self, shutdown: CancellationToken) {
        self.reconnect_cancel.cancel();
        let active_cancel = self.active_cancel;
        tokio::spawn(async move {
            tokio::select! {
                _ = shutdown.cancelled() => {}
                _ = tokio::time::sleep(REVERSE_DRAIN_GRACE) => {}
            }
            active_cancel.cancel();
        });
    }

    /// 立即强制关停全部拨号与存量载体（规则禁用/删除/致命拒绝）。
    fn shutdown_immediately(self) {
        self.reconnect_cancel.cancel();
        self.active_cancel.cancel();
    }
}

/// 单个 `ReverseDialSpec`（NAT 出口 / 中转节点）的运行时句柄。
pub struct ReverseDialHandle {
    pub spec_id: u64,
    pub tunnel_id: u64,
    pub role: TunnelNodeRole,
    client_id: String,
    shared_cfg: Arc<RwLock<StreamHandlerConfig>>,
    route_lookup: RouteLookup,
    udp_sem: Arc<Semaphore>,
    /// 实例级总取消令牌（派生自 `parent_shutdown`）：`stop_immediately` 取消它可瞬间终止包括排空期旧载体在内的全部任务。
    handle_cancel: CancellationToken,
    dialers: Mutex<HashMap<UpstreamKey, UpstreamDialer>>,
}

impl ReverseDialHandle {
    pub async fn start(
        client_id: String,
        spec: ReverseDialSpec,
        route_lookup: RouteLookup,
        parent_shutdown: CancellationToken,
    ) -> Arc<Self> {
        let cfg = StreamHandlerConfig {
            id: spec.id,
            tunnel_id: spec.tunnel_id,
            role: spec.role,
            allow_private_targets: spec.allow_private_targets,
            next_route_id: spec.next_route_id,
        };
        let handle_cancel = parent_shutdown.child_token();
        let handle = Arc::new(Self {
            spec_id: spec.id,
            tunnel_id: spec.tunnel_id,
            role: spec.role,
            client_id,
            shared_cfg: Arc::new(RwLock::new(cfg)),
            route_lookup,
            udp_sem: Arc::new(Semaphore::new(MAX_EXIT_UDP_SOCKETS)),
            handle_cancel,
            dialers: Mutex::new(HashMap::new()),
        });
        handle.reconcile_upstreams(spec.upstreams).await;
        info!(
            node_id = spec.id,
            tunnel_id = spec.tunnel_id,
            role = ?spec.role,
            "direct tunnel reverse dialer started"
        );
        handle
    }

    pub async fn allow_private_targets(&self) -> bool {
        self.shared_cfg.read().await.allow_private_targets
    }

    /// Make-Before-Break 热更新：更新流处理策略，未变上游零中断，变更上游先建新载体再平滑排空旧载体。
    pub async fn update(&self, spec: ReverseDialSpec) {
        {
            let mut g = self.shared_cfg.write().await;
            g.role = spec.role;
            g.allow_private_targets = spec.allow_private_targets;
            g.next_route_id = spec.next_route_id;
        }
        self.reconcile_upstreams(spec.upstreams).await;
    }

    /// 立即停用并清理全部反向拨号与存量载体（含正在 Make-Before-Break 排空中的旧载体）。
    pub async fn stop_immediately(&self) {
        self.handle_cancel.cancel();
        let old: Vec<UpstreamDialer> = {
            let mut g = self.dialers.lock().await;
            g.drain().map(|(_, d)| d).collect()
        };
        for d in old {
            d.shutdown_immediately();
        }
    }

    async fn reconcile_upstreams(&self, upstreams: Vec<PeerTarget>) {
        let mut desired: HashMap<UpstreamKey, PeerTarget> = HashMap::with_capacity(upstreams.len());
        for u in upstreams {
            desired.insert(upstream_key(&u), u);
        }

        let mut to_retire: Vec<UpstreamDialer> = Vec::new();
        {
            let mut g = self.dialers.lock().await;
            let stale_keys: Vec<UpstreamKey> = g
                .keys()
                .filter(|k| !desired.contains_key(*k))
                .cloned()
                .collect();
            for k in stale_keys {
                if let Some(d) = g.remove(&k) {
                    to_retire.push(d);
                }
            }
            for (k, target) in desired {
                if g.contains_key(&k) {
                    continue;
                }
                let d = self.spawn_upstream_dialer(target);
                g.insert(k, d);
            }
        }
        for old in to_retire {
            old.retire_make_before_break(self.handle_cancel.clone());
        }
    }

    fn spawn_upstream_dialer(&self, target: PeerTarget) -> UpstreamDialer {
        let reconnect_cancel = self.handle_cancel.child_token();
        let active_cancel = self.handle_cancel.child_token();
        let k = target.pool_carriers.clamp(1, 4);

        for carrier_index in 0..k {
            let tunnel_id = self.tunnel_id;
            let node_id = self.spec_id;
            let client_id = self.client_id.clone();
            let target_c = target.clone();
            let shared_cfg = self.shared_cfg.clone();
            let route_lookup = self.route_lookup.clone();
            let udp_sem = self.udp_sem.clone();
            let r_cancel = reconnect_cancel.clone();
            let a_cancel = active_cancel.clone();

            tokio::spawn(async move {
                let mut backoff_ms = RECONNECT_MIN_MS;
                loop {
                    if r_cancel.is_cancelled() || a_cancel.is_cancelled() {
                        break;
                    }
                    let res = tokio::select! {
                        biased;
                        _ = r_cancel.cancelled() => break,
                        _ = a_cancel.cancelled() => break,
                        r = dial_and_auth_reverse(
                            tunnel_id,
                            node_id,
                            &client_id,
                            carrier_index,
                            &target_c,
                        ) => r,
                    };
                    match res {
                        Ok((mux, ctrl)) => {
                            if r_cancel.is_cancelled() || a_cancel.is_cancelled() {
                                mux.shutdown_all();
                                break;
                            }
                            backoff_ms = RECONNECT_MIN_MS;
                            debug!(
                                tunnel_id,
                                node_id,
                                upstream = %target_c.addr,
                                carrier_index,
                                "reverse carrier established"
                            );
                            let mut mux_guard = MuxShutdownGuard::new(mux.clone());
                            let carrier_cancel = a_cancel.child_token();
                            let ka_cancel = carrier_cancel.clone();
                            let mux_for_ka = mux.clone();
                            // 反向模式角色反转：拨号侧（下游）被动应答上游的 PEER_PING
                            tokio::spawn(async move {
                                run_server_keepalive(ctrl, ka_cancel).await;
                                mux_for_ka.shutdown_all();
                            });
                            let _ = &mut mux_guard;
                            serve_authenticated_mux_streams(
                                mux,
                                shared_cfg.clone(),
                                route_lookup.clone(),
                                udp_sem.clone(),
                                carrier_cancel,
                            )
                            .await;
                            // 若处于 Make-Before-Break 退役态（r_cancel 已取消），旧载体自然排空结束即退出不再重连
                            if r_cancel.is_cancelled() || a_cancel.is_cancelled() {
                                break;
                            }
                        }
                        Err(e) => {
                            warn!(
                                tunnel_id,
                                node_id,
                                upstream = %target_c.addr,
                                carrier_index,
                                error = %e,
                                backoff_ms,
                                "reverse carrier dial/auth failed; retrying"
                            );
                        }
                    }
                    let jitter = (rand::random::<u64>() % 250) + 1;
                    let sleep_d = Duration::from_millis(backoff_ms.saturating_add(jitter));
                    tokio::select! {
                        _ = r_cancel.cancelled() => break,
                        _ = a_cancel.cancelled() => break,
                        _ = tokio::time::sleep(sleep_d) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(RECONNECT_MAX_MS);
                }
            });
        }

        UpstreamDialer {
            reconnect_cancel,
            active_cancel,
        }
    }
}

async fn dial_and_auth_reverse(
    tunnel_id: u64,
    node_id: u64,
    client_id: &str,
    carrier_index: u16,
    target: &PeerTarget,
) -> Result<(Arc<rh_transport::Multiplexer>, rh_transport::BoxedIo)> {
    let addr = resolve_peer_addr(&target.addr).await?;
    let proto = to_transport_protocol(target.transport);
    let encrypted = target.transport.is_encrypted();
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
            server_name: Some(extract_sni_host(&target.addr)),
            ..Default::default()
        },
        alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        connect_timeout: Duration::from_secs(5),
        peer_cert_sink: cert_sink.clone(),
        ..Default::default()
    };
    let mux = rh_transport::connect(&cfg).await?;
    let mut guard = MuxShutdownGuard::new(mux.clone());
    // 严格传 PeerLinkMode::Reverse 与发起方下游节点 node_id（spec.id），绝不取上游 node_id
    let (ctrl, _hb) = client_handshake_with_mode(
        &mux,
        tunnel_id,
        client_id,
        carrier_index,
        PeerLinkMode::Reverse,
        node_id,
        target.transport,
        &target.auth_secret,
        cert_sink.as_ref(),
    )
    .await?;
    guard.disarm();
    Ok((mux, ctrl))
}
