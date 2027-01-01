//! 入口业务转发器 (`TunnelForwardSpec`)：TCP / UDP 监听、双桶限速、并发上限、
//! PROXY protocol 进出透传、每规则实时原子字节计数与退出闩锁。

use crate::tunnel::listener::{try_split_rh_mux, RouteLookup};
use anyhow::{anyhow, Result};
use bytes::BytesMut;
use futures::FutureExt as _;
use rh_core::bandwidth::BandwidthQuantity;
use rh_core::proxyproto::{self, ParseError};
use rh_core::ratelimit::{Reservation, TokenBucket};
use rh_protocol::message::{forward_flags, udp_packet, ProxyProto};
use rh_protocol::{
    frame, FrameType, PeerOpenStream, RouteStrategy, StreamProto, TunnelForwardSpec,
    DEFAULT_HOP_TTL,
};
use rh_transport::{BoxedIo, ChunkLimiter, ChunkReservation};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{mpsc, watch, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// 入站 PROXY protocol 头读取超时与最大探测缓冲。
const PROXY_PROTO_IN_TIMEOUT: Duration = Duration::from_secs(5);
const PROXY_PROTO_IN_MAX_BUF: usize = 4096;
/// 入口 UDP 会话默认硬上限（`max_conns == 0` 时防伪造源端口洪泛耗尽 fd）。
const DEFAULT_MAX_UDP_SESSIONS: usize = 4096;
/// 入口 UDP 会话空闲回收超时。
const ENTRY_UDP_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// 每条转发规则的零锁实时流量与活跃连接统计。
#[derive(Default)]
pub struct ForwardCounters {
    /// 自上次上报以来累计入站字节（用户 → 目标）。
    pub delta_in: AtomicU64,
    /// 自上次上报以来累计出站字节（目标 → 用户）。
    pub delta_out: AtomicU64,
    /// 当前活跃 TCP 连接数 + 活跃 UDP 会话数。
    pub active_conns: AtomicU32,
}

impl ForwardCounters {
    pub fn add_in(&self, n: u64) {
        self.delta_in.fetch_add(n, Ordering::Relaxed);
    }
    pub fn add_out(&self, n: u64) {
        self.delta_out.fetch_add(n, Ordering::Relaxed);
    }
    pub fn take_delta(&self) -> (u64, u64, u32) {
        let di = self.delta_in.swap(0, Ordering::AcqRel);
        let do_ = self.delta_out.swap(0, Ordering::AcqRel);
        let ac = self.active_conns.load(Ordering::Relaxed);
        (di, do_, ac)
    }
}

struct ActiveConnGuard(Arc<ForwardCounters>);
impl ActiveConnGuard {
    fn enter(c: Arc<ForwardCounters>) -> Self {
        c.active_conns.fetch_add(1, Ordering::Relaxed);
        Self(c)
    }
}
impl Drop for ActiveConnGuard {
    fn drop(&mut self) {
        self.0.active_conns.fetch_sub(1, Ordering::Relaxed);
    }
}

/// 轻量前缀读包装（仅实现 AsyncRead，用于把入站 PROXY protocol 解析后的残留字节前传）。
struct PrefixedRead<R> {
    prefix: Vec<u8>,
    pos: usize,
    inner: R,
}

impl<R: AsyncRead + Unpin> AsyncRead for PrefixedRead<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.pos < self.prefix.len() {
            let take = (self.prefix.len() - self.pos).min(buf.remaining());
            buf.put_slice(&self.prefix[self.pos..self.pos + take]);
            self.pos += take;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

/// 轻量无锁计数读半：每次读成功直接 `AtomicU64::fetch_add(n, Relaxed)`。
struct CountedReadHalf<R> {
    inner: R,
    counters: Arc<ForwardCounters>,
}

impl<R: AsyncRead + Unpin> AsyncRead for CountedReadHalf<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let res = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &res {
            let n = buf.filled().len().saturating_sub(before);
            if n > 0 {
                self.counters.add_in(n as u64);
            }
        }
        res
    }
}

/// 轻量无锁计数写半：每次写成功直接 `AtomicU64::fetch_add(n, Relaxed)`。
struct CountedWriteHalf<W> {
    inner: W,
    counters: Arc<ForwardCounters>,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for CountedWriteHalf<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let res = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = &res {
            if *n > 0 {
                self.counters.add_out(*n as u64);
            }
        }
        res
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let res = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(n)) = &res {
            if *n > 0 {
                self.counters.add_out(*n as u64);
            }
        }
        res
    }
}

/// 双桶限速器（规则级桶 + 隧道级桶协同），与 `rh-server/src/data.rs` 同构，支持取消退还。
struct DualBucketLimiter {
    rule: Option<Arc<TokenBucket>>,
    tunnel: Option<Arc<TokenBucket>>,
}

struct DualReservation {
    r1: Option<Reservation>,
    r2: Option<Reservation>,
}

impl ChunkReservation for DualReservation {
    fn consume(&mut self, n: usize) {
        if let Some(r) = &mut self.r1 {
            r.consume(n);
        }
        if let Some(r) = &mut self.r2 {
            r.consume(n);
        }
    }
}

impl ChunkLimiter for DualBucketLimiter {
    fn reserve(&self, n: usize) -> futures::future::BoxFuture<'static, Box<dyn ChunkReservation>> {
        let b1 = self.rule.clone();
        let b2 = self.tunnel.clone();
        Box::pin(async move {
            let r1 = match &b1 {
                Some(b) => Some(b.clone().acquire_reserved(n).await),
                None => None,
            };
            let r2 = match &b2 {
                Some(b) => Some(b.clone().acquire_reserved(n).await),
                None => None,
            };
            Box::new(DualReservation { r1, r2 }) as Box<dyn ChunkReservation>
        })
    }
}

fn make_dual_limiter(
    rule: Option<Arc<TokenBucket>>,
    tunnel: Option<Arc<TokenBucket>>,
) -> Option<Arc<dyn ChunkLimiter>> {
    if rule.is_none() && tunnel.is_none() {
        return None;
    }
    Some(Arc::new(DualBucketLimiter { rule, tunnel }))
}

fn parse_rule_bucket(spec: &TunnelForwardSpec) -> Option<Arc<TokenBucket>> {
    let raw = spec.bandwidth_limit.as_deref()?.trim();
    if raw.is_empty() {
        return None;
    }
    match BandwidthQuantity::parse(raw) {
        Some(q) if q.bytes_per_sec() > 0 => {
            Some(Arc::new(TokenBucket::new(q.bytes_per_sec() as f64)))
        }
        _ => {
            warn!(
                forward_id = spec.id,
                limit = raw,
                "invalid forward bandwidth_limit; ignoring"
            );
            None
        }
    }
}

/// 运行中入口转发器的句柄。
pub struct ForwardHandle {
    pub spec: TunnelForwardSpec,
    pub counters: Arc<ForwardCounters>,
    pub cancel: CancellationToken,
    pub exit: watch::Receiver<()>,
    preferred_exits: Arc<std::sync::RwLock<Vec<u64>>>,
}

impl ForwardHandle {
    /// 零中断热更新规则级优先出口列表（仅影响新建 TCP 连接 / 新 UDP 会话，不中断存量连接）。
    pub fn update_preferred_exits(&mut self, exits: Vec<u64>) {
        *self.preferred_exits.write().unwrap() = exits.clone();
        self.spec.preferred_exit_node_ids = exits;
    }

    pub async fn stop_and_wait(&self) {
        self.cancel.cancel();
        let mut rx = self.exit.clone();
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while rx.changed().await.is_ok() {}
        })
        .await;
    }
}

/// 启动一条 `TunnelForwardSpec` 监听（先真实 bind TCP/UDP，失败立刻返回 Err 上报 `bind_error`）。
pub async fn start_forward(
    spec: TunnelForwardSpec,
    route_lookup: RouteLookup,
    parent_shutdown: CancellationToken,
) -> Result<ForwardHandle> {
    if spec.remote_addrs.is_empty() {
        return Err(anyhow!("forward {} has empty remote_addrs", spec.id));
    }
    let bind_ip: IpAddr = rh_core::net::parse_bind_ip(&spec.bind_addr)
        .ok_or_else(|| anyhow!("invalid forward bind_addr: {}", spec.bind_addr))?;
    let bind_addr = SocketAddr::new(bind_ip, spec.bind_port);

    let tcp_listener = if spec.protocol.has_tcp() {
        Some(rh_transport::bind_tcp_listener_addr(
            bind_addr,
            rh_transport::DEFAULT_TCP_LISTEN_BACKLOG,
        )?)
    } else {
        None
    };
    let udp_socket = if spec.protocol.has_udp() {
        Some(UdpSocket::bind(bind_addr).await?)
    } else {
        None
    };

    let counters = Arc::new(ForwardCounters::default());
    let rule_bucket = parse_rule_bucket(&spec);
    // 单规则共享并发上限信号量（TCP 与 UDP 合并计入 max_conns；max_conns==0 时 TCP 不限、UDP 独立 4096 封顶）
    let shared_sem = if spec.max_conns > 0 {
        Some(Arc::new(Semaphore::new(spec.max_conns as usize)))
    } else {
        None
    };
    let cancel = parent_shutdown.child_token();
    let (exit_tx, exit_rx) = watch::channel(());
    let target_cursor = Arc::new(AtomicUsize::new(0));
    let preferred_exits = Arc::new(std::sync::RwLock::new(spec.preferred_exit_node_ids.clone()));

    let spec_arc = Arc::new(spec.clone());
    info!(
        forward_id = spec.id,
        tunnel_id = spec.tunnel_id,
        name = %spec.name,
        addr = %bind_addr,
        proto = spec.protocol.as_str(),
        "direct tunnel forward started"
    );

    let cancel_bg = cancel.clone();
    let counters_bg = counters.clone();
    let pref_bg = preferred_exits.clone();
    tokio::spawn(async move {
        // _exit_latch 在全部监听循环退出且 TcpListener / 独占 UdpSocket drop 后才 drop，杜绝重绑 EADDRINUSE
        let _exit_latch = exit_tx;
        let tcp_sem = shared_sem.clone();
        let udp_sem = shared_sem;
        let tcp_pref = pref_bg.clone();
        let udp_pref = pref_bg;
        let tcp_fut = async {
            if let Some(ln) = tcp_listener {
                run_tcp_accept_loop(
                    ln,
                    spec_arc.clone(),
                    tcp_pref,
                    route_lookup.clone(),
                    rule_bucket.clone(),
                    tcp_sem,
                    counters_bg.clone(),
                    target_cursor.clone(),
                    cancel_bg.clone(),
                )
                .await;
            }
        };
        let udp_fut = async {
            if let Some(sock) = udp_socket {
                run_udp_loop(
                    sock,
                    spec_arc.clone(),
                    udp_pref,
                    route_lookup.clone(),
                    rule_bucket.clone(),
                    udp_sem,
                    counters_bg.clone(),
                    target_cursor.clone(),
                    cancel_bg.clone(),
                )
                .await;
            }
        };
        tokio::join!(tcp_fut, udp_fut);
    });

    Ok(ForwardHandle {
        spec,
        counters,
        cancel,
        exit: exit_rx,
        preferred_exits,
    })
}

fn select_target(spec: &TunnelForwardSpec, cursor: &AtomicUsize) -> String {
    let n = spec.remote_addrs.len();
    if n <= 1 {
        return spec.remote_addrs[0].clone();
    }
    match spec.target_strategy {
        RouteStrategy::Fifo | RouteStrategy::BestRtt => spec.remote_addrs[0].clone(),
        RouteStrategy::Round => {
            let idx = cursor.fetch_add(1, Ordering::Relaxed) % n;
            spec.remote_addrs[idx].clone()
        }
        RouteStrategy::Rand => {
            let idx = (rand::random::<u64>() as usize) % n;
            spec.remote_addrs[idx].clone()
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_tcp_accept_loop(
    ln: TcpListener,
    spec: Arc<TunnelForwardSpec>,
    preferred_exits: Arc<std::sync::RwLock<Vec<u64>>>,
    route_lookup: RouteLookup,
    rule_bucket: Option<Arc<TokenBucket>>,
    sem: Option<Arc<Semaphore>>,
    counters: Arc<ForwardCounters>,
    cursor: Arc<AtomicUsize>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            res = ln.accept() => {
                let (stream, peer) = match res {
                    Ok(v) => v,
                    Err(e) => {
                        if !cancel.is_cancelled() {
                            warn!(forward_id = spec.id, error = %e, "forward tcp accept error");
                        }
                        continue;
                    }
                };
                rh_transport::configure_user_tcp(&stream);
                let permit = match &sem {
                    Some(s) => match s.clone().try_acquire_owned() {
                        Ok(p) => Some(p),
                        Err(_) => {
                            warn!(forward_id = spec.id, max_conns = spec.max_conns, "forward max_conns reached; rejecting tcp");
                            continue;
                        }
                    },
                    None => None,
                };
                let spec2 = spec.clone();
                let pref2 = preferred_exits.clone();
                let lookup2 = route_lookup.clone();
                let rb2 = rule_bucket.clone();
                let cnt2 = counters.clone();
                let cur2 = cursor.clone();
                let c2 = cancel.child_token();
                tokio::spawn(async move {
                    let _permit = permit;
                    let _active = ActiveConnGuard::enter(cnt2.clone());
                    if let Err(e) = handle_tcp_conn(stream, peer, &spec2, &pref2, &lookup2, rb2, cnt2, &cur2, c2).await {
                        debug!(forward_id = spec2.id, peer = %peer, error = %e, "forward tcp conn ended");
                    }
                });
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_tcp_conn(
    mut user_tcp: TcpStream,
    peer: SocketAddr,
    spec: &TunnelForwardSpec,
    preferred_exits: &std::sync::RwLock<Vec<u64>>,
    route_lookup: &RouteLookup,
    rule_bucket: Option<Arc<TokenBucket>>,
    counters: Arc<ForwardCounters>,
    cursor: &AtomicUsize,
    cancel: CancellationToken,
) -> Result<()> {
    // 1. 可选解析入站 PROXY protocol 头（严格 5s 超时、最大缓冲上限与版本一致性校验）
    let mut real_src = peer;
    let mut prefix: Vec<u8> = Vec::new();
    if spec.proxy_proto_in != ProxyProto::None {
        let mut pbuf = BytesMut::with_capacity(256);
        let parsed = tokio::time::timeout(PROXY_PROTO_IN_TIMEOUT, async {
            loop {
                match proxyproto::parse_header(&pbuf) {
                    Ok(Some((info, consumed))) => {
                        let is_v1 = pbuf.starts_with(b"PROXY ");
                        match spec.proxy_proto_in {
                            ProxyProto::V1 if !is_v1 => {
                                return Err(anyhow!("expected PROXY protocol v1 header, got v2"));
                            }
                            ProxyProto::V2 if is_v1 => {
                                return Err(anyhow!("expected PROXY protocol v2 header, got v1"));
                            }
                            _ => {}
                        }
                        let rem = pbuf[consumed..].to_vec();
                        return Ok((info, rem));
                    }
                    Ok(None) => {
                        if pbuf.len() >= PROXY_PROTO_IN_MAX_BUF {
                            return Err(anyhow!("inbound proxy protocol header exceeds limit"));
                        }
                        let n = user_tcp.read_buf(&mut pbuf).await?;
                        if n == 0 {
                            return Err(anyhow!("EOF before proxy protocol header complete"));
                        }
                    }
                    Err(ParseError::NotProxyProtocol) => {
                        return Err(anyhow!("expected inbound proxy protocol header"));
                    }
                    Err(e) => return Err(anyhow!("invalid proxy protocol header: {e}")),
                }
            }
        })
        .await
        .map_err(|_| anyhow!("inbound proxy protocol timeout"))??;
        if parsed.0.src.port() != 0 {
            real_src = parsed.0.src;
        }
        prefix = parsed.1;
    }

    // 2. 严格走链：从路由句柄开流（失败直接拒连，绝不直连目标）
    let route = route_lookup(spec.route_id)
        .ok_or_else(|| anyhow!("tunnel route {} unavailable", spec.route_id))?;
    let use_comp = route.use_compression().await;
    let tunnel_bucket = route.tunnel_bucket().await;
    let open = PeerOpenStream {
        tunnel_id: spec.tunnel_id,
        forward_id: spec.id,
        proto: StreamProto::Tcp,
        target_addr: select_target(spec, cursor),
        src_addr: real_src.to_string(),
        flags: if use_comp {
            forward_flags::COMPRESSED
        } else {
            0
        },
        proxy_proto_out: spec.proxy_proto_out,
        hop_ttl: DEFAULT_HOP_TTL,
        preferred_exit_node_ids: preferred_exits.read().unwrap().clone(),
    };
    let (tunnel_stream, _lease) = route.open_stream_with_retry(&open).await?;
    let tunnel_stream = if use_comp {
        rh_transport::compress_stream(tunnel_stream).await
    } else {
        tunnel_stream
    };

    // 3. 数据面转发：优先走无锁 `mux_relay_split`（支持双桶限速 + 零锁计数 + 取消）
    let limiter = make_dual_limiter(rule_bucket, tunnel_bucket);
    let cancel_fut: rh_transport::CancelFuture =
        async move { cancel.cancelled().await }.boxed().shared();

    let (ur, uw) = user_tcp.into_split();
    let cr: Box<dyn AsyncRead + Send + Unpin> = if prefix.is_empty() {
        Box::new(CountedReadHalf {
            inner: ur,
            counters: counters.clone(),
        })
    } else {
        Box::new(CountedReadHalf {
            inner: PrefixedRead {
                prefix,
                pos: 0,
                inner: ur,
            },
            counters: counters.clone(),
        })
    };
    let cw: Box<dyn AsyncWrite + Send + Unpin> = Box::new(CountedWriteHalf {
        inner: uw,
        counters: counters.clone(),
    });

    match try_split_rh_mux(tunnel_stream) {
        Ok((mr, mw)) => {
            rh_transport::mux::mux_relay_split(cr, cw, mr, mw, limiter, Some(cancel_fut)).await;
        }
        Err(tunnel_stream) => {
            relay_counted_generic(cr, cw, tunnel_stream, limiter, cancel_fut).await;
        }
    }
    Ok(())
}

/// QUIC / KCP / 压缩流等非 `RhMuxStream` 场景的通用限速+计数双向中继：
/// 对齐 `join_relay_pumps` 的双向收敛与半关闭超时语义，避免单边挂死泄漏 `StreamLease` 与信号量。
async fn relay_counted_generic(
    mut ur: Box<dyn AsyncRead + Send + Unpin>,
    mut uw: Box<dyn AsyncWrite + Send + Unpin>,
    tunnel: BoxedIo,
    limiter: Option<Arc<dyn ChunkLimiter>>,
    cancel: rh_transport::CancelFuture,
) {
    let pair_cancel = CancellationToken::new();
    let pc_ext = pair_cancel.clone();
    let ext_cancel = cancel.clone();
    let cancel_bridge = tokio::spawn(async move {
        ext_cancel.await;
        pc_ext.cancel();
    });

    let (mut g1, mut g2) = match rh_transport::split_boxed_io(tunnel) {
        Ok((mut tr, mut tw)) => {
            let lim_u = limiter.clone();
            let lim_d = limiter;
            let pc1 = pair_cancel.clone();
            let pc2 = pair_cancel.clone();
            let up = rh_transport::AbortOnDropHandle::new(tokio::spawn(async move {
                if !pump_with_limiter(&mut ur, &mut tw, lim_u, &pc1).await {
                    pc1.cancel();
                }
            }));
            let dn = rh_transport::AbortOnDropHandle::new(tokio::spawn(async move {
                if !pump_with_limiter(&mut tr, &mut uw, lim_d, &pc2).await {
                    pc2.cancel();
                }
            }));
            (up, dn)
        }
        Err(orig) => {
            let (mut r, mut w) = tokio::io::split(orig);
            let lim_u = limiter.clone();
            let lim_d = limiter;
            let pc1 = pair_cancel.clone();
            let pc2 = pair_cancel.clone();
            let up = rh_transport::AbortOnDropHandle::new(tokio::spawn(async move {
                if !pump_with_limiter(&mut ur, &mut w, lim_u, &pc1).await {
                    pc1.cancel();
                }
            }));
            let dn = rh_transport::AbortOnDropHandle::new(tokio::spawn(async move {
                if !pump_with_limiter(&mut r, &mut uw, lim_d, &pc2).await {
                    pc2.cancel();
                }
            }));
            (up, dn)
        }
    };
    rh_transport::join_relay_pumps(&mut g1, &mut g2).await;
    pair_cancel.cancel();
    cancel_bridge.abort();
}

/// 返回 `true` 表示正常 EOF 结束，`false` 表示出错/取消需联动中止对向。
async fn pump_with_limiter<R, W>(
    r: &mut R,
    w: &mut W,
    limiter: Option<Arc<dyn ChunkLimiter>>,
    cancel: &CancellationToken,
) -> bool
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; 32 * 1024];
    loop {
        let n = tokio::select! {
            _ = cancel.cancelled() => return false,
            res = r.read(&mut buf) => match res {
                Ok(0) => {
                    let _ = w.shutdown().await;
                    return true;
                }
                Ok(n) => n,
                Err(_) => return false,
            },
        };
        let mut resv = if let Some(lim) = &limiter {
            tokio::select! {
                _ = cancel.cancelled() => return false,
                r = lim.reserve(n) => Some(r),
            }
        } else {
            None
        };
        let wr = tokio::select! {
            _ = cancel.cancelled() => return false,
            r = w.write_all(&buf[..n]) => r,
        };
        if wr.is_err() {
            return false;
        }
        // 送达后消费令牌；若写失败/取消则 Drop 自动全额退还
        if let Some(r) = &mut resv {
            r.consume(n);
        }
    }
}

struct UdpSession {
    tx: mpsc::Sender<Vec<u8>>,
}

#[allow(clippy::too_many_arguments)]
async fn run_udp_loop(
    sock: UdpSocket,
    spec: Arc<TunnelForwardSpec>,
    preferred_exits: Arc<std::sync::RwLock<Vec<u64>>>,
    route_lookup: RouteLookup,
    rule_bucket: Option<Arc<TokenBucket>>,
    shared_sem: Option<Arc<Semaphore>>,
    counters: Arc<ForwardCounters>,
    cursor: Arc<AtomicUsize>,
    cancel: CancellationToken,
) {
    // UdpSocket 仅由本循环独占拥有，通过有界回包通道接收子会话回包，确保 cancel 时 fd 立即释放，绝无 EADDRINUSE。
    let (reply_tx, mut reply_rx) = mpsc::channel::<(SocketAddr, Vec<u8>)>(512);
    let sessions: Arc<Mutex<HashMap<SocketAddr, UdpSession>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let mut buf = vec![0u8; 65536];

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            Some((dst, data)) = reply_rx.recv() => {
                let _ = sock.send_to(&data, dst).await;
            }
            res = sock.recv_from(&mut buf) => {
                let (n, peer) = match res {
                    Ok(v) => v,
                    Err(e) => {
                        if !cancel.is_cancelled() {
                            warn!(forward_id = spec.id, error = %e, "forward udp recv error");
                        }
                        continue;
                    }
                };
                if n == 0 {
                    continue;
                }
                let pkt = buf[..n].to_vec();
                let existing_tx = {
                    let g = sessions.lock().await;
                    g.get(&peer).map(|s| s.tx.clone())
                };
                if let Some(tx) = existing_tx {
                    let _ = tx.try_send(pkt);
                    continue;
                }

                // 创建新 UDP 会话：若配置了 max_conns 则与 TCP 共享信号量；否则保留 4096 硬上限
                let permit: Option<OwnedSemaphorePermit> = match &shared_sem {
                    Some(sem) => match sem.clone().try_acquire_owned() {
                        Ok(p) => Some(p),
                        Err(_) => {
                            warn!(forward_id = spec.id, max_conns = spec.max_conns, "forward max_conns reached; dropping udp");
                            continue;
                        }
                    },
                    None => None,
                };
                let tx = {
                    let mut g = sessions.lock().await;
                    if shared_sem.is_none() && g.len() >= DEFAULT_MAX_UDP_SESSIONS {
                        warn!(forward_id = spec.id, max_sessions = DEFAULT_MAX_UDP_SESSIONS, "forward udp default session cap reached; dropping");
                        continue;
                    }
                    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(64);
                    g.insert(peer, UdpSession { tx: tx.clone() });

                    let rtx = reply_tx.clone();
                    let spec2 = spec.clone();
                    let pref2 = preferred_exits.clone();
                    let lookup2 = route_lookup.clone();
                    let rb2 = rule_bucket.clone();
                    let cnt2 = counters.clone();
                    let cur2 = cursor.clone();
                    let sess_map = sessions.clone();
                    let scancel = cancel.child_token();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let _active = ActiveConnGuard::enter(cnt2.clone());
                        run_single_udp_session(
                            peer,
                            rtx,
                            &mut rx,
                            &spec2,
                            &pref2,
                            &lookup2,
                            rb2,
                            cnt2,
                            &cur2,
                            scancel,
                        )
                        .await;
                        sess_map.lock().await.remove(&peer);
                    });
                    tx
                };
                let _ = tx.try_send(pkt);
            }
        }
    }
    // 退出即 drop sock，释放本地 UDP 绑定端口
}

#[allow(clippy::too_many_arguments)]
async fn run_single_udp_session(
    peer: SocketAddr,
    reply_tx: mpsc::Sender<(SocketAddr, Vec<u8>)>,
    rx: &mut mpsc::Receiver<Vec<u8>>,
    spec: &TunnelForwardSpec,
    preferred_exits: &std::sync::RwLock<Vec<u64>>,
    route_lookup: &RouteLookup,
    rule_bucket: Option<Arc<TokenBucket>>,
    counters: Arc<ForwardCounters>,
    cursor: &AtomicUsize,
    cancel: CancellationToken,
) {
    let Some(route) = route_lookup(spec.route_id) else {
        return;
    };
    let tunnel_bucket = route.tunnel_bucket().await;
    let limiter = make_dual_limiter(rule_bucket, tunnel_bucket);
    let peer_str = peer.to_string(); // 合法 SocketAddr 字符串（≤48B）
    let open = PeerOpenStream {
        tunnel_id: spec.tunnel_id,
        forward_id: spec.id,
        proto: StreamProto::Udp,
        target_addr: select_target(spec, cursor),
        src_addr: peer_str.clone(),
        flags: 0,
        proxy_proto_out: ProxyProto::None,
        hop_ttl: DEFAULT_HOP_TTL,
        preferred_exit_node_ids: preferred_exits.read().unwrap().clone(),
    };
    let stream_res = tokio::select! {
        _ = cancel.cancelled() => return,
        r = route.open_stream_with_retry(&open) => r,
    };
    let Ok((stream, _lease)) = stream_res else {
        return;
    };
    match rh_transport::split_boxed_io(stream) {
        Ok((sr, sw)) => {
            run_udp_session_io(
                sr, sw, peer, &peer_str, reply_tx, rx, limiter, counters, cancel,
            )
            .await
        }
        Err(orig) => {
            let (sr, sw) = tokio::io::split(orig);
            run_udp_session_io(
                sr, sw, peer, &peer_str, reply_tx, rx, limiter, counters, cancel,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_udp_session_io<R, W>(
    mut sr: R,
    mut sw: W,
    peer: SocketAddr,
    peer_str: &str,
    reply_tx: mpsc::Sender<(SocketAddr, Vec<u8>)>,
    rx: &mut mpsc::Receiver<Vec<u8>>,
    limiter: Option<Arc<dyn ChunkLimiter>>,
    counters: Arc<ForwardCounters>,
    cancel: CancellationToken,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut rbuf = BytesMut::with_capacity(4096);
    let idle = tokio::time::sleep(ENTRY_UDP_IDLE_TIMEOUT);
    tokio::pin!(idle);

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = &mut idle => break,
            pkt = rx.recv() => {
                let Some(data) = pkt else { break };
                idle.as_mut().reset(tokio::time::Instant::now() + ENTRY_UDP_IDLE_TIMEOUT);
                let mut resv = if let Some(lim) = &limiter {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        r = lim.reserve(data.len()) => Some(r),
                    }
                } else {
                    None
                };
                let payload = udp_packet::encode(peer_str, &data);
                let wr = tokio::select! {
                    _ = cancel.cancelled() => break,
                    r = async {
                        frame::write_frame(&mut sw, FrameType::UDP_PACKET, &payload).await?;
                        sw.flush().await
                    } => r,
                };
                if wr.is_err() {
                    break;
                }
                if let Some(r) = &mut resv {
                    r.consume(data.len());
                }
                counters.add_in(data.len() as u64);
            }
            rd = frame::read_frame(&mut sr, &mut rbuf) => {
                match rd {
                    Ok((FrameType::UDP_PACKET, payload)) => {
                        idle.as_mut().reset(tokio::time::Instant::now() + ENTRY_UDP_IDLE_TIMEOUT);
                        if let Some((_, data)) = udp_packet::decode(&payload) {
                            let mut resv = if let Some(lim) = &limiter {
                                tokio::select! {
                                    _ = cancel.cancelled() => break,
                                    r = lim.reserve(data.len()) => Some(r),
                                }
                            } else {
                                None
                            };
                            let send_ok = tokio::select! {
                                _ = cancel.cancelled() => break,
                                r = reply_tx.send((peer, data.to_vec())) => r.is_ok(),
                            };
                            if !send_ok {
                                break;
                            }
                            if let Some(r) = &mut resv {
                                r.consume(data.len());
                            }
                            counters.add_out(data.len() as u64);
                        }
                    }
                    _ => break,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tunnel::listener::start_relay_listener;
    use crate::tunnel::pool::RouteHandle;
    use rh_protocol::{
        ForwardProto, PeerTarget, RelayListenerSpec, TunnelNodeRole, TunnelRouteSpec,
        TunnelTransport,
    };

    #[tokio::test]
    async fn end_to_end_tcp_udp_counting_and_rate_limit() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        // TCP echo 目标
        let tcp_echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_echo_addr = tcp_echo.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = tcp_echo.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = s.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        if s.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        // UDP echo 目标
        let udp_echo = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let udp_echo_addr = udp_echo.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            while let Ok((n, p)) = udp_echo.recv_from(&mut buf).await {
                let _ = udp_echo.send_to(&buf[..n], p).await;
            }
        });

        let shutdown = CancellationToken::new();
        let sec = "a".repeat(64);
        let relay_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let exit_h = start_relay_listener(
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
            Arc::new(|_| None),
            shutdown.clone(),
        )
        .await
        .unwrap();

        let route = Arc::new(RouteHandle::new(
            "entry-test".into(),
            TunnelRouteSpec {
                id: 1,
                tunnel_id: 1,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: Some("10MB".into()),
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
            },
            shutdown.clone(),
        ));
        let r_ref = route.clone();
        let lookup: RouteLookup = Arc::new(move |rid| (rid == 1).then(|| r_ref.clone()));

        let tcp_fwd_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let tcp_h = start_forward(
            TunnelForwardSpec {
                id: 10,
                tunnel_id: 1,
                route_id: 1,
                name: "tcp-fwd".into(),
                enabled: true,
                protocol: ForwardProto::Tcp,
                bind_addr: "127.0.0.1".into(),
                bind_port: tcp_fwd_port,
                remote_addrs: vec![tcp_echo_addr.to_string()],
                target_strategy: RouteStrategy::Fifo,
                proxy_proto_in: ProxyProto::None,
                proxy_proto_out: ProxyProto::None,
                bandwidth_limit: Some("5MB".into()),
                max_conns: 16,
                preferred_exit_node_ids: Vec::new(),
            },
            lookup.clone(),
            shutdown.clone(),
        )
        .await
        .unwrap();

        let mut c = TcpStream::connect(format!("127.0.0.1:{tcp_fwd_port}"))
            .await
            .unwrap();
        let msg = b"hello-direct-tunnel";
        c.write_all(msg).await.unwrap();
        let mut resp = vec![0u8; msg.len()];
        c.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp, msg);
        drop(c);

        let (di, do_, _) = tcp_h.counters.take_delta();
        assert_eq!(di, msg.len() as u64);
        assert_eq!(do_, msg.len() as u64);

        // UDP 转发验证
        let udp_fwd_port = UdpSocket::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let udp_h = start_forward(
            TunnelForwardSpec {
                id: 11,
                tunnel_id: 1,
                route_id: 1,
                name: "udp-fwd".into(),
                enabled: true,
                protocol: ForwardProto::Udp,
                bind_addr: "127.0.0.1".into(),
                bind_port: udp_fwd_port,
                remote_addrs: vec![udp_echo_addr.to_string()],
                target_strategy: RouteStrategy::Fifo,
                proxy_proto_in: ProxyProto::None,
                proxy_proto_out: ProxyProto::None,
                bandwidth_limit: None,
                max_conns: 16,
                preferred_exit_node_ids: Vec::new(),
            },
            lookup,
            shutdown.clone(),
        )
        .await
        .unwrap();

        let ucli = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        ucli.send_to(b"udp-ping", format!("127.0.0.1:{udp_fwd_port}"))
            .await
            .unwrap();
        let mut ubuf = [0u8; 32];
        let (un, _) = tokio::time::timeout(Duration::from_secs(3), ucli.recv_from(&mut ubuf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&ubuf[..un], b"udp-ping");
        let (udi, udo, _) = udp_h.counters.take_delta();
        assert_eq!(udi, 8);
        assert_eq!(udo, 8);

        tcp_h.stop_and_wait().await;
        udp_h.stop_and_wait().await;
        route.shutdown_all_now().await;
        exit_h.stop_and_wait().await;
    }
}
