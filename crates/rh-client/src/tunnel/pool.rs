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
    client_handshake, run_client_keepalive, to_transport_protocol, MuxShutdownGuard,
};
use anyhow::{anyhow, bail, Result};
use rh_core::bandwidth::BandwidthQuantity;
use rh_core::ratelimit::TokenBucket;
use rh_protocol::{
    frame, FrameType, PeerOpenStream, PeerTarget, ProbeHopResult, RouteStrategy, TunnelRouteSpec,
};
use rh_transport::{BoxedIo, ClientTransportConfig, Multiplexer, TlsClientOptions};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{Mutex, Notify, RwLock};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// 被替换/退役载体的最大自然排空宽限期，超时后强关防 fd 永久滞留。
const CARRIER_DRAIN_GRACE: Duration = Duration::from_secs(60);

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
    active_streams: Arc<AtomicUsize>,
    drain_notify: Arc<Notify>,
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

    /// 优雅排空退役：停止分配新流，等活跃流归零（或宽限期满/进程关闭）后立即关停载体。
    /// 先 `pin! + enable()` 再读取 `active_streams(Acquire)`，杜绝 `Notify::notify_waiters()` 丢失唤醒竞态。
    fn retire_gracefully(self: Arc<Self>, shutdown: CancellationToken) {
        self.dead.store(true, Ordering::Release);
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

    /// 立即强制关停（用于故障载体淘汰或进程关闭）。
    fn shutdown_immediately(&self) {
        self.dead.store(true, Ordering::Release);
        self.keepalive_cancel.cancel();
        self.mux.shutdown_all();
    }
}

struct BreakerState {
    fails: u32,
    open_until: Option<Instant>,
}

struct PeerSlot {
    tunnel_id: u64,
    client_id: String,
    target: PeerTarget,
    carrier: Mutex<Option<Arc<ActiveCarrier>>>,
    breaker: std::sync::Mutex<BreakerState>,
    ewma_rtt_us: Arc<AtomicU64>,
    last_pong_ms: Arc<AtomicU64>,
    /// 单航班拨号失败短暂冷却（防高并发排队等待者对死节点串行重拨雪崩）。
    last_dial_fail: std::sync::Mutex<Option<Instant>>,
    shutdown: CancellationToken,
}

impl PeerSlot {
    fn new(
        tunnel_id: u64,
        client_id: String,
        target: PeerTarget,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            tunnel_id,
            client_id,
            target,
            carrier: Mutex::new(None),
            breaker: std::sync::Mutex::new(BreakerState {
                fails: 0,
                open_until: None,
            }),
            ewma_rtt_us: Arc::new(AtomicU64::new(0)),
            last_pong_ms: Arc::new(AtomicU64::new(0)),
            last_dial_fail: std::sync::Mutex::new(None),
            shutdown,
        }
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
        self.ewma_rtt_us.load(Ordering::Relaxed)
    }

    /// 获取或懒加载建立健康载体。
    /// 拿锁后复查熔断、最近 500ms 单航班失败与关闭令牌，防止并发排队在死节点上串行重拨雪崩。
    async fn get_or_connect_carrier(&self, respect_breaker: bool) -> Result<Arc<ActiveCarrier>> {
        let mut guard = self.carrier.lock().await;
        if self.shutdown.is_cancelled() {
            bail!("tunnel route shutdown");
        }
        if let Some(c) = guard.as_ref() {
            if !c.is_dead() {
                return Ok(c.clone());
            }
            c.shutdown_immediately();
            *guard = None;
        }
        let now = Instant::now();
        if respect_breaker && self.is_circuit_open(now) {
            bail!("peer {} circuit open", self.target.node_id);
        }
        // 500ms 单航班失败冷却无条件生效（含单节点/全熔断回落与 attempt==1 并发重拨），
        // 成功建连会清空 last_dial_fail，故刚断开的首次重拨与每 500ms 一次的自愈探针均可立即执行。
        if let Some(prev) = *self.last_dial_fail.lock().unwrap() {
            if now.duration_since(prev) < Duration::from_millis(500) {
                bail!(
                    "peer {} dial recently failed (singleflight cooldown)",
                    self.target.node_id
                );
            }
        }
        match self.dial_new_carrier().await {
            Ok(created) => {
                *self.last_dial_fail.lock().unwrap() = None;
                *guard = Some(created.clone());
                Ok(created)
            }
            Err(e) => {
                *self.last_dial_fail.lock().unwrap() = Some(Instant::now());
                Err(e)
            }
        }
    }

    async fn invalidate_carrier(&self, failed: &Arc<ActiveCarrier>) {
        let mut guard = self.carrier.lock().await;
        if let Some(curr) = guard.as_ref() {
            if Arc::ptr_eq(curr, failed) {
                curr.shutdown_immediately();
                *guard = None;
            }
        }
    }

    async fn retire(&self) {
        let old = self.carrier.lock().await.take();
        if let Some(c) = old {
            c.retire_gracefully(self.shutdown.clone());
        }
    }

    async fn shutdown_now(&self) {
        let old = self.carrier.lock().await.take();
        if let Some(c) = old {
            c.shutdown_immediately();
        }
    }

    async fn dial_new_carrier(&self) -> Result<Arc<ActiveCarrier>> {
        tokio::select! {
            _ = self.shutdown.cancelled() => bail!("tunnel route shutdown during dial"),
            res = self.dial_new_carrier_inner() => res,
        }
    }

    async fn dial_new_carrier_inner(&self) -> Result<Arc<ActiveCarrier>> {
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
        let (ctrl, hb) = client_handshake(
            &mux,
            self.tunnel_id,
            &self.client_id,
            0,
            self.target.transport,
            &self.target.auth_secret,
            cert_sink.as_ref(),
        )
        .await?;

        let dead = Arc::new(AtomicBool::new(false));
        let keepalive_cancel = self.shutdown.child_token();
        let carrier = Arc::new(ActiveCarrier {
            mux: mux.clone(),
            keepalive_cancel: keepalive_cancel.clone(),
            dead: dead.clone(),
            active_streams: Arc::new(AtomicUsize::new(0)),
            drain_notify: Arc::new(Notify::new()),
        });
        mux_guard.disarm();

        // 启动 0 号控制流单写者保活 + EWMA RTT 采样；退出时标记 dead 并释放载体
        let dead2 = dead;
        let mux2 = mux;
        let rtt = self.ewma_rtt_us.clone();
        let last_pong_ms = self.last_pong_ms.clone();
        tokio::spawn(async move {
            run_client_keepalive(ctrl, hb, rtt, last_pong_ms, keepalive_cancel).await;
            dead2.store(true, Ordering::Release);
            mux2.shutdown_all();
        });
        Ok(carrier)
    }
}

async fn resolve_peer_addr(raw: &str) -> Result<SocketAddr> {
    if let Ok(a) = raw.parse::<SocketAddr>() {
        return Ok(a);
    }
    tokio::net::lookup_host(raw)
        .await?
        .next()
        .ok_or_else(|| anyhow!("failed to resolve peer addr {raw}"))
}

fn extract_sni_host(raw: &str) -> String {
    let host = if let Some(rest) = raw.strip_prefix('[') {
        rest.split_once("]:").map(|(h, _)| h).unwrap_or(raw)
    } else {
        raw.rsplit_once(':').map(|(h, _)| h).unwrap_or(raw)
    };
    if host.parse::<std::net::IpAddr>().is_ok() || host.is_empty() {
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

/// 单条出向路由运行时句柄（由多条 `TunnelForwardSpec` 或 `Middle` 中继共享）。
pub struct RouteHandle {
    client_id: String,
    shutdown: CancellationToken,
    inner: RwLock<RouteInner>,
    rr_cursor: AtomicUsize,
}

impl RouteHandle {
    pub fn new(client_id: String, spec: TunnelRouteSpec, shutdown: CancellationToken) -> Self {
        let tunnel_bucket = parse_bucket(spec.bandwidth_limit.as_deref(), spec.tunnel_id);
        let slots = spec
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
        Self {
            client_id,
            shutdown,
            inner: RwLock::new(RouteInner {
                spec,
                slots,
                tunnel_bucket,
            }),
            rr_cursor: AtomicUsize::new(0),
        }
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

    /// 热更新路由：未变更 peer 复用现有活跃载体；密钥变更或被移除 peer 优雅排空后关停。
    pub async fn update(&self, new_spec: TunnelRouteSpec) {
        let new_bucket = parse_bucket(new_spec.bandwidth_limit.as_deref(), new_spec.tunnel_id);
        let retired: Vec<Arc<PeerSlot>> = {
            let mut g = self.inner.write().await;
            let mut old_map: HashMap<(u64, String, u8, String), Arc<PeerSlot>> = HashMap::new();
            for s in g.slots.drain(..) {
                let key = (
                    s.target.node_id,
                    s.target.addr.clone(),
                    s.target.transport as u8,
                    s.target.auth_secret.clone(),
                );
                old_map.insert(key, s);
            }
            let mut next_slots = Vec::with_capacity(new_spec.peers.len());
            for p in &new_spec.peers {
                let key = (
                    p.node_id,
                    p.addr.clone(),
                    p.transport as u8,
                    p.auth_secret.clone(),
                );
                if let Some(reused) = old_map.remove(&key) {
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
            g.slots = next_slots;
            g.tunnel_bucket = new_bucket;
            old_map.into_values().collect()
        };
        for slot in retired {
            slot.retire().await;
        }
    }

    /// 优雅排空所有载体（路由移除时调用）。
    pub async fn retire_all(&self) {
        let slots: Vec<Arc<PeerSlot>> = {
            let mut g = self.inner.write().await;
            std::mem::take(&mut g.slots)
        };
        for s in slots {
            s.retire().await;
        }
    }

    /// 立即强制关停所有载体（致命拒绝 / 进程关闭时调用）。
    pub async fn shutdown_all_now(&self) {
        let slots: Vec<Arc<PeerSlot>> = {
            let mut g = self.inner.write().await;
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
            let Some(slot) = self.select_candidate(&slots, strategy, &excluded) else {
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
        // 首选现有载体；若遇到复用载体刚断开则允许在同槽位重拨一次
        for attempt in 0..2 {
            // 若尝试的是未熔断的候选，允许 respect_breaker 阻断并发雪崩；
            // 全熔断兜底重试时仅在首轮走直拨。
            let respect = attempt == 0 && !slot.is_circuit_open(Instant::now());
            let carrier = slot.get_or_connect_carrier(respect).await?;
            let lease = carrier.take_lease();
            match carrier.mux.open_stream().await {
                Ok(mut stream) => {
                    if let Err(e) =
                        frame::write_frame(&mut stream, FrameType::PEER_OPEN_STREAM, open_payload)
                            .await
                    {
                        slot.invalidate_carrier(&carrier).await;
                        drop(lease);
                        if attempt == 0 {
                            continue;
                        }
                        return Err(e.into());
                    }
                    if let Err(e) = stream.flush().await {
                        slot.invalidate_carrier(&carrier).await;
                        drop(lease);
                        if attempt == 0 {
                            continue;
                        }
                        return Err(e.into());
                    }
                    return Ok((stream, lease));
                }
                Err(e) => {
                    slot.invalidate_carrier(&carrier).await;
                    drop(lease);
                    if attempt == 0 {
                        continue;
                    }
                    return Err(e.into());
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
                // 优先选择已测得 RTT 的最小者；均未采样时退化为 fifo
                let best = healthy
                    .iter()
                    .enumerate()
                    .min_by_key(|(idx, s)| {
                        let r = s.rtt_us();
                        if r == 0 {
                            (u64::MAX, *idx)
                        } else {
                            (r, *idx)
                        }
                    })
                    .map(|(_, s)| (*s).clone());
                best
            }
        }
    }

    /// 针对该路由下全部下游候选并发执行一次真实连通性与 RTT 探测（供 `TUNNEL_DIAGNOSE` 使用）。
    pub async fn probe_peers(&self, timeout: Duration) -> Vec<ProbeHopResult> {
        let slots = self.inner.read().await.slots.clone();
        let futs = slots.into_iter().map(|slot| async move {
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
                let (_ctrl, _) = client_handshake(
                    &mux,
                    slot.tunnel_id,
                    &slot.client_id,
                    0,
                    slot.target.transport,
                    &slot.target.auth_secret,
                    cert_sink.as_ref(),
                )
                .await?;
                Ok::<(), anyhow::Error>(())
            };
            match tokio::time::timeout(timeout, probe_fut).await {
                Ok(Ok(())) => ProbeHopResult {
                    node_id: slot.target.node_id,
                    addr: slot.target.addr.clone(),
                    ok: true,
                    rtt_ms: Some(started.elapsed().as_millis() as u64),
                    error: None,
                },
                Ok(Err(e)) => ProbeHopResult {
                    node_id: slot.target.node_id,
                    addr: slot.target.addr.clone(),
                    ok: false,
                    rtt_ms: None,
                    error: Some(e.to_string()),
                },
                Err(_) => ProbeHopResult {
                    node_id: slot.target.node_id,
                    addr: slot.target.addr.clone(),
                    ok: false,
                    rtt_ms: None,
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
                    },
                    PeerTarget {
                        node_id: 102,
                        addr: backup_addr.to_string(),
                        transport: TunnelTransport::Tls,
                        auth_secret: sec,
                        pool_carriers: 1,
                    },
                ],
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
}
