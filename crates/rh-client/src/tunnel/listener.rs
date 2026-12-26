//! 出口与中间跳中继监听器 (`RelayListenerSpec`)。
//!
//! 关键特性：
//! - 加密载体（`tls` / `wss` / `quic`）使用 `rh_transport::tls::generate_self_signed()` 内存生成
//!   自签证书并提取 `leaf_der_pem` 显式填入 `TlsServerOptions`（零落盘、兼容只读容器）；
//! - 每 IP 未认证并发上限（64）+ 10s 握手总超时；
//! - 仅密钥或策略变更（`listen_addr`/`listen_port`/`transport` 不变）时原子热更新配置，
//!   **不重启监听端口、不断开存量载体**；
//! - `Exit` 模式强制走 `ssrf::resolve_and_check_target` 并直拨校验后的 `SocketAddr`；
//!   出口 UDP 活跃 socket 设 4096 硬上限防 `EMFILE`；
//! - `Middle` 模式校验 `open.tunnel_id == cfg.tunnel_id`，将入站 `hop_ttl` 钳制 `min(8)` 且
//!   递减转发下一跳 `PeerPool`，双端 `RhMuxStream` 直接走 `mux_relay_mux` 零拷贝直通。

use crate::tunnel::auth::{
    run_server_keepalive, server_handshake, to_transport_protocol, MuxShutdownGuard,
};
use crate::tunnel::pool::RouteHandle;
use crate::tunnel::ssrf;
use anyhow::{anyhow, bail, Result};
use bytes::BytesMut;
use futures::FutureExt as _;
use rh_core::proxyproto::{self, ProxyProtoInfo};
use rh_protocol::message::{forward_flags, udp_packet, ProxyProto};
use rh_protocol::{
    frame, FrameType, PeerOpenStream, RelayListenerSpec, StreamProto, TunnelNodeRole,
    DEFAULT_HOP_TTL,
};
use rh_transport::{
    BoxedIo, PrependedIo, ServerTransportConfig, TlsServerOptions, TransportListener,
    MUX_STREAMS_UNLIMITED,
};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{watch, RwLock, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// 每 IP 未认证并发握手上限（防公网端口扫描/慢速握手洪泛）。
const MAX_UNAUTH_PER_IP: usize = 64;
/// 出口单监听器活跃 UDP socket 硬上限（防伪造源端口 UDP 洪泛耗尽 fd）。
const MAX_EXIT_UDP_SOCKETS: usize = 4096;
/// 业务流首帧 `PEER_OPEN_STREAM` 读取超时。
const OPEN_STREAM_TIMEOUT: Duration = Duration::from_secs(10);
/// 出口拨号目标 TCP 超时。
const EXIT_DIAL_TIMEOUT: Duration = Duration::from_secs(10);
/// 出口 UDP 会话空闲回收超时。
const EXIT_UDP_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// 供 `Middle` 模式查询下一跳路由的回调集合（打破 mod ↔ listener 循环依赖）。
pub type RouteLookup = Arc<dyn Fn(u64) -> Option<Arc<RouteHandle>> + Send + Sync>;

/// 运行中中继监听器的句柄（持热更新配置、取消令牌与退出闩锁）。
pub struct RelayListenerHandle {
    pub spec_bind_key: (String, u16, rh_protocol::TunnelTransport),
    pub shared_cfg: Arc<RwLock<RelayListenerSpec>>,
    pub cancel: CancellationToken,
    pub exit: watch::Receiver<()>,
}

impl RelayListenerHandle {
    /// 仅非绑定属性变化时热更新配置（零重启、不断存量载体）。
    pub async fn hot_update(&self, new_spec: RelayListenerSpec) {
        *self.shared_cfg.write().await = new_spec;
    }

    /// 请求优雅关闭并等待底层 listener drop 释放端口。
    pub async fn stop_and_wait(&self) {
        self.cancel.cancel();
        let mut rx = self.exit.clone();
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while rx.changed().await.is_ok() {}
        })
        .await;
    }
}

struct UnauthTracker {
    per_ip: std::sync::Mutex<HashMap<IpAddr, usize>>,
}

impl UnauthTracker {
    fn new() -> Self {
        Self {
            per_ip: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn try_enter(self: &Arc<Self>, ip: IpAddr) -> Option<UnauthPermit> {
        // 归一化 ::ffff:a.b.c.d -> a.b.c.d，防止 IPv4-mapped IPv6 绕过每 IP 限流
        let ip = ip.to_canonical();
        let mut g = self.per_ip.lock().unwrap();
        let cnt = g.entry(ip).or_insert(0);
        if *cnt >= MAX_UNAUTH_PER_IP {
            return None;
        }
        *cnt += 1;
        Some(UnauthPermit {
            tracker: self.clone(),
            ip,
        })
    }
}

struct UnauthPermit {
    tracker: Arc<UnauthTracker>,
    ip: IpAddr,
}

impl Drop for UnauthPermit {
    fn drop(&mut self) {
        let mut g = self.tracker.per_ip.lock().unwrap();
        if let Some(c) = g.get_mut(&self.ip) {
            *c = c.saturating_sub(1);
            if *c == 0 {
                g.remove(&self.ip);
            }
        }
    }
}

/// 启动一个 `RelayListenerSpec`：完成真实端口 `bind` 后返回句柄（bind 失败直接返回 Err 供上报 `bind_error`）。
pub async fn start_relay_listener(
    spec: RelayListenerSpec,
    route_lookup: RouteLookup,
    parent_shutdown: CancellationToken,
) -> Result<RelayListenerHandle> {
    let bind_ip: IpAddr = rh_core::net::parse_bind_ip(&spec.listen_addr)
        .ok_or_else(|| anyhow!("invalid relay listen_addr: {}", spec.listen_addr))?;
    let bind_addr = SocketAddr::new(bind_ip, spec.listen_port);
    let proto = to_transport_protocol(spec.transport);

    let (tls_opts, leaf_der) = if spec.transport.is_encrypted() {
        let (cert_pem, key_pem) = rh_transport::tls::generate_self_signed()?;
        let der = rh_transport::tls::leaf_der_pem(&cert_pem)?;
        (
            TlsServerOptions {
                cert_pem: Some(cert_pem),
                key_pem: Some(key_pem),
                persist_prefix: None,
            },
            Some(Arc::new(der)),
        )
    } else {
        (TlsServerOptions::default(), None)
    };

    let srv_cfg = ServerTransportConfig {
        protocol: proto,
        bind_addr,
        multiplex: true,
        tls: tls_opts,
        alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
    };
    let listener: TransportListener =
        rh_transport::listen(&srv_cfg, Arc::new(AtomicUsize::new(MUX_STREAMS_UNLIMITED))).await?;

    let bind_key = (spec.listen_addr.clone(), spec.listen_port, spec.transport);
    let shared_cfg = Arc::new(RwLock::new(spec.clone()));
    let cancel = parent_shutdown.child_token();
    let (exit_tx, exit_rx) = watch::channel(());

    let shared_cfg_bg = shared_cfg.clone();
    let cancel_bg = cancel.clone();
    let unauth = Arc::new(UnauthTracker::new());
    let udp_sem = Arc::new(Semaphore::new(MAX_EXIT_UDP_SOCKETS));

    info!(
        listener_id = spec.id,
        tunnel_id = spec.tunnel_id,
        role = ?spec.role,
        addr = %listener.local_addr,
        transport = spec.transport.as_str(),
        "direct tunnel relay listener started"
    );

    tokio::spawn(async move {
        let _exit_latch = exit_tx;
        let mut listener = listener;
        loop {
            tokio::select! {
                _ = cancel_bg.cancelled() => break,
                res = listener.accept() => {
                    let inc = match res {
                        Ok(i) => i,
                        Err(e) => {
                            if !cancel_bg.is_cancelled() {
                                warn!(error = %e, "relay listener accept error");
                            }
                            continue;
                        }
                    };
                    let Some(permit) = unauth.try_enter(inc.remote.ip()) else {
                        warn!(remote = %inc.remote, "relay listener unauth per-IP cap reached; dropping");
                        inc.mux.shutdown_all();
                        continue;
                    };
                    let cfg_ref = shared_cfg_bg.clone();
                    let der_ref = leaf_der.clone();
                    let lookup_ref = route_lookup.clone();
                    let udp_sem_ref = udp_sem.clone();
                    let conn_cancel = cancel_bg.child_token();
                    tokio::spawn(async move {
                        handle_carrier(
                            inc.mux,
                            inc.remote,
                            permit,
                            cfg_ref,
                            der_ref,
                            lookup_ref,
                            udp_sem_ref,
                            conn_cancel,
                        )
                        .await;
                    });
                }
            }
        }
        // listener 在此处 drop 释放端口，随后 _exit_latch drop 唤醒等待方
    });

    Ok(RelayListenerHandle {
        spec_bind_key: bind_key,
        shared_cfg,
        cancel,
        exit: exit_rx,
    })
}

#[allow(clippy::too_many_arguments)]
async fn handle_carrier(
    mux: Arc<rh_transport::Multiplexer>,
    remote: SocketAddr,
    unauth_permit: UnauthPermit,
    shared_cfg: Arc<RwLock<RelayListenerSpec>>,
    leaf_der: Option<Arc<Vec<u8>>>,
    route_lookup: RouteLookup,
    udp_sem: Arc<Semaphore>,
    cancel: CancellationToken,
) {
    let mut mux_guard = MuxShutdownGuard::new(mux.clone());
    let cfg_snap = shared_cfg.read().await.clone();
    // 合并 accept(stream 0) 与 server_handshake 为单一 10s 总超时，同时响应 cancel 立即中止
    let handshake_fut = async {
        let mut ctrl = mux
            .accept()
            .await
            .map_err(|e| anyhow!("accept stream 0 failed: {e}"))?;
        let hello = server_handshake(
            &mut ctrl,
            cfg_snap.tunnel_id,
            cfg_snap.transport,
            &cfg_snap.auth_secret,
            &cfg_snap.auth_secret_old,
            leaf_der.as_deref().map(|v| v.as_slice()),
        )
        .await?;
        Ok::<_, anyhow::Error>((ctrl, hello))
    };
    let (ctrl, hello) = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        res = tokio::time::timeout(crate::tunnel::auth::PEER_HANDSHAKE_TIMEOUT, handshake_fut) => {
            match res {
                Ok(Ok(pair)) => pair,
                Ok(Err(e)) => {
                    warn!(remote = %remote, tunnel_id = cfg_snap.tunnel_id, error = %e, "relay peer handshake failed");
                    return;
                }
                Err(_) => {
                    warn!(remote = %remote, tunnel_id = cfg_snap.tunnel_id, "relay peer handshake timeout");
                    return;
                }
            }
        }
    };
    // 认证完成，立即归还未认证并发额度
    drop(unauth_permit);
    debug!(
        remote = %remote,
        peer_client = %hello.client_id,
        tunnel_id = cfg_snap.tunnel_id,
        "relay peer authenticated"
    );

    let carrier_cancel = cancel.child_token();
    let ka_cancel = carrier_cancel.clone();
    let mux_for_ka = mux.clone();
    tokio::spawn(async move {
        run_server_keepalive(ctrl, ka_cancel).await;
        // 0 号控制流断开即终止载体，避免僵死半开连接
        mux_for_ka.shutdown_all();
    });

    // 认证通过后交由本循环管理，退出时依然确保 mux.shutdown_all()（不 disarm）
    let _ = &mut mux_guard;
    loop {
        tokio::select! {
            _ = carrier_cancel.cancelled() => break,
            res = mux.accept() => {
                let stream = match res {
                    Ok(s) => s,
                    Err(_) => break,
                };
                let cfg_ref = shared_cfg.clone();
                let lookup_ref = route_lookup.clone();
                let udp_sem_ref = udp_sem.clone();
                let st_cancel = carrier_cancel.child_token();
                tokio::spawn(async move {
                    if let Err(e) = handle_business_stream(stream, cfg_ref, lookup_ref, udp_sem_ref, st_cancel).await {
                        debug!(error = %e, "relay business stream ended with error");
                    }
                });
            }
        }
    }
    carrier_cancel.cancel();
}

async fn handle_business_stream(
    mut stream: BoxedIo,
    shared_cfg: Arc<RwLock<RelayListenerSpec>>,
    route_lookup: RouteLookup,
    udp_sem: Arc<Semaphore>,
    cancel: CancellationToken,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(512);
    let (ty, payload) = tokio::time::timeout(
        OPEN_STREAM_TIMEOUT,
        frame::read_frame(&mut stream, &mut buf),
    )
    .await
    .map_err(|_| anyhow!("read PEER_OPEN_STREAM timeout"))??;
    if ty != FrameType::PEER_OPEN_STREAM {
        bail!("expected PEER_OPEN_STREAM, got {ty:?}");
    }
    let open: PeerOpenStream = serde_json::from_slice(&payload)?;
    let cfg = shared_cfg.read().await.clone();
    if open.tunnel_id != cfg.tunnel_id {
        bail!(
            "stream tunnel_id {} != listener tunnel_id {}",
            open.tunnel_id,
            cfg.tunnel_id
        );
    }

    // 非压缩路径不再把裸 RhMuxStream 额外包进 PrependedIo，直接将同包余留字节透传给下游；
    // 压缩分支在 handle_exit_hop 中先 PrependedIo::wrap 再 compress_stream，确保不破坏 Snappy 帧边界。
    let prefix = if buf.is_empty() {
        Vec::new()
    } else {
        buf.to_vec()
    };

    match cfg.role {
        TunnelNodeRole::Middle => {
            handle_middle_hop(stream, prefix, open, &cfg, &route_lookup, cancel).await
        }
        TunnelNodeRole::Exit => handle_exit_hop(stream, prefix, open, &cfg, udp_sem, cancel).await,
    }
}

/// 中间跳透传：钳制 `hop_ttl <= 8` 并递减，向 `next_route_id` 开流，双端 `RhMuxStream` 走零拷贝 `mux_relay_mux`。
async fn handle_middle_hop(
    upstream: BoxedIo,
    prefix: Vec<u8>,
    open: PeerOpenStream,
    cfg: &RelayListenerSpec,
    route_lookup: &RouteLookup,
    cancel: CancellationToken,
) -> Result<()> {
    let clamped_ttl = open.hop_ttl.min(DEFAULT_HOP_TTL);
    if clamped_ttl <= 1 {
        bail!("hop_ttl exhausted (loop protection)");
    }
    let next_route_id = cfg
        .next_route_id
        .ok_or_else(|| anyhow!("middle listener {} missing next_route_id", cfg.id))?;
    let route = route_lookup(next_route_id)
        .ok_or_else(|| anyhow!("middle next route {next_route_id} not ready"))?;
    let mut next_open = open;
    next_open.hop_ttl = clamped_ttl - 1;

    let (mut downstream, _lease) = route.open_stream_with_retry(&next_open).await?;
    if !prefix.is_empty() {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            res = tokio::time::timeout(OPEN_STREAM_TIMEOUT, async {
                downstream.write_all(&prefix).await?;
                downstream.flush().await
            }) => {
                res.map_err(|_| anyhow!("middle prefix write timeout"))??;
            }
        }
    }
    bridge_two_streams(upstream, downstream, cancel).await;
    Ok(())
}

/// 出口跳：先做 SSRF 校验并直拨解析后的 `SocketAddr`，再执行 TCP/UDP 转发。
async fn handle_exit_hop(
    stream: BoxedIo,
    prefix: Vec<u8>,
    open: PeerOpenStream,
    cfg: &RelayListenerSpec,
    udp_sem: Arc<Semaphore>,
    cancel: CancellationToken,
) -> Result<()> {
    let addrs = tokio::select! {
        biased;
        _ = cancel.cancelled() => bail!("cancelled while resolving target"),
        res = tokio::time::timeout(
            EXIT_DIAL_TIMEOUT,
            ssrf::resolve_and_check_target(&open.target_addr, cfg.allow_private_targets),
        ) => {
            res.map_err(|_| anyhow!("resolve target {} timeout", open.target_addr))??
        }
    };
    let (stream, prefix) = if open.flags & forward_flags::COMPRESSED != 0 {
        let wrapped = if !prefix.is_empty() {
            PrependedIo::wrap(stream, prefix)
        } else {
            stream
        };
        (rh_transport::compress_stream(wrapped).await, Vec::new())
    } else {
        (stream, prefix)
    };

    match open.proto {
        StreamProto::Tcp => handle_exit_tcp(stream, prefix, &open, &addrs, cancel).await,
        StreamProto::Udp => handle_exit_udp(stream, prefix, &addrs, udp_sem, cancel).await,
    }
}

async fn handle_exit_tcp(
    stream: BoxedIo,
    prefix: Vec<u8>,
    open: &PeerOpenStream,
    addrs: &[SocketAddr],
    cancel: CancellationToken,
) -> Result<()> {
    let mut target_stream = None;
    let mut last_err = None;
    for &addr in addrs {
        match tokio::time::timeout(EXIT_DIAL_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(s)) => {
                rh_transport::configure_user_tcp(&s);
                target_stream = Some((s, addr));
                break;
            }
            Ok(Err(e)) => last_err = Some(e.into()),
            Err(_) => last_err = Some(anyhow!("dial target {addr} timeout")),
        }
    }
    let (mut tcp, dst_addr) = target_stream
        .ok_or_else(|| last_err.unwrap_or_else(|| anyhow!("failed to dial any resolved addr")))?;

    // 可选写入出站 PROXY protocol 头
    if open.proxy_proto_out != ProxyProto::None {
        if let Ok(src) = open.src_addr.parse::<SocketAddr>() {
            let info = ProxyProtoInfo { src, dst: dst_addr };
            let hdr = match open.proxy_proto_out {
                ProxyProto::V1 => proxyproto::encode_v1(&info),
                ProxyProto::V2 => proxyproto::encode_v2(&info),
                ProxyProto::None => unreachable!(),
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                res = tokio::time::timeout(EXIT_DIAL_TIMEOUT, tcp.write_all(&hdr)) => {
                    res.map_err(|_| anyhow!("exit proxy proto write timeout"))??;
                }
            }
        }
    }

    if !prefix.is_empty() {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Ok(()),
            res = tokio::time::timeout(EXIT_DIAL_TIMEOUT, tcp.write_all(&prefix)) => {
                res.map_err(|_| anyhow!("exit tcp prefix write timeout"))??;
            }
        }
    }

    bridge_tcp_and_tunnel(tcp, stream, cancel).await;
    Ok(())
}

async fn handle_exit_udp(
    stream: BoxedIo,
    prefix: Vec<u8>,
    addrs: &[SocketAddr],
    udp_sem: Arc<Semaphore>,
    cancel: CancellationToken,
) -> Result<()> {
    let _permit = udp_sem
        .try_acquire_owned()
        .map_err(|_| anyhow!("exit UDP socket limit ({MAX_EXIT_UDP_SOCKETS}) reached"))?;
    let target = addrs[0];
    let bind_addr: SocketAddr = if target.is_ipv6() {
        "[::]:0".parse().unwrap()
    } else {
        "0.0.0.0:0".parse().unwrap()
    };
    let sock = UdpSocket::bind(bind_addr).await?;
    sock.connect(target).await?;

    match rh_transport::split_boxed_io(stream) {
        Ok((sr, sw)) => run_exit_udp_loop(sr, sw, prefix, sock, target, cancel).await,
        Err(orig) => {
            // 极少数无法无锁拆半的流（如压缩流），退回 tokio::io::split
            let (sr, sw) = tokio::io::split(orig);
            run_exit_udp_loop(sr, sw, prefix, sock, target, cancel).await
        }
    }
    Ok(())
}

/// 出口 UDP 单循环双向泵：共享双向空闲计时器，任一侧 EOF/出错或取消立即退出释放 socket 与 permit。
async fn run_exit_udp_loop<R, W>(
    mut sr: R,
    mut sw: W,
    prefix: Vec<u8>,
    sock: UdpSocket,
    target: SocketAddr,
    cancel: CancellationToken,
) where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut fbuf = BytesMut::with_capacity(4096.max(prefix.len()));
    if !prefix.is_empty() {
        fbuf.extend_from_slice(&prefix);
    }
    let mut rbuf = vec![0u8; 65536];
    let src_label = target.to_string();
    let idle = tokio::time::sleep(EXIT_UDP_IDLE_TIMEOUT);
    tokio::pin!(idle);

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = &mut idle => break,
            res = frame::read_frame(&mut sr, &mut fbuf) => {
                match res {
                    Ok((FrameType::UDP_PACKET, payload)) => {
                        idle.as_mut().reset(tokio::time::Instant::now() + EXIT_UDP_IDLE_TIMEOUT);
                        if let Some((_, data)) = udp_packet::decode(&payload) {
                            let send_res = tokio::select! {
                                biased;
                                _ = cancel.cancelled() => break,
                                r = sock.send(data) => r,
                            };
                            if send_res.is_err() {
                                break;
                            }
                        }
                    }
                    _ => break,
                }
            }
            res = sock.recv(&mut rbuf) => {
                match res {
                    Ok(n) if n > 0 => {
                        idle.as_mut().reset(tokio::time::Instant::now() + EXIT_UDP_IDLE_TIMEOUT);
                        let payload = udp_packet::encode(&src_label, &rbuf[..n]);
                        let wr = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => break,
                            r = async {
                                frame::write_frame(&mut sw, FrameType::UDP_PACKET, &payload).await?;
                                sw.flush().await
                            } => r,
                        };
                        if wr.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        }
    }
}

/// 出口 TCP ↔ 隧道流桥接：优先走无锁 `mux_relay_split` 零拷贝快路径。
async fn bridge_tcp_and_tunnel(tcp: TcpStream, tunnel: BoxedIo, cancel: CancellationToken) {
    let cancel_fut: rh_transport::CancelFuture =
        async move { cancel.cancelled().await }.boxed().shared();
    match try_split_rh_mux(tunnel) {
        Ok((mr, mw)) => {
            let (tr, tw) = tcp.into_split();
            rh_transport::mux::mux_relay_split(
                Box::new(tr),
                Box::new(tw),
                mr,
                mw,
                None,
                Some(cancel_fut),
            )
            .await;
        }
        Err(tunnel) => {
            let mut tcp = tcp;
            let mut tunnel = tunnel;
            tokio::select! {
                _ = cancel_fut => {}
                _ = tokio::io::copy_bidirectional(&mut tcp, &mut tunnel) => {}
            }
        }
    }
}

/// 中间跳：双端均为 `RhMuxStream` 时直接走零拷贝 `mux_relay_mux`，否则走通用双向拷贝。
async fn bridge_two_streams(a: BoxedIo, b: BoxedIo, cancel: CancellationToken) {
    let cancel_fut: rh_transport::CancelFuture =
        async move { cancel.cancelled().await }.boxed().shared();
    match try_split_rh_mux(a) {
        Ok((ar, aw)) => match try_split_rh_mux(b) {
            Ok((br, bw)) => {
                rh_transport::mux::mux_relay_mux(
                    ar,
                    aw,
                    br,
                    bw,
                    rh_transport::mux::MuxRelayHooks {
                        cancel: Some(cancel_fut),
                        ..Default::default()
                    },
                )
                .await;
            }
            Err(b) => match rh_transport::split_boxed_io(b) {
                Ok((br, bw)) => {
                    rh_transport::mux::mux_relay_split(br, bw, ar, aw, None, Some(cancel_fut))
                        .await;
                }
                Err(b) => {
                    let (br, bw) = tokio::io::split(b);
                    rh_transport::mux::mux_relay_split(
                        Box::new(br),
                        Box::new(bw),
                        ar,
                        aw,
                        None,
                        Some(cancel_fut),
                    )
                    .await;
                }
            },
        },
        Err(a) => match try_split_rh_mux(b) {
            Ok((br, bw)) => match rh_transport::split_boxed_io(a) {
                Ok((ar, aw)) => {
                    rh_transport::mux::mux_relay_split(ar, aw, br, bw, None, Some(cancel_fut))
                        .await;
                }
                Err(a) => {
                    let (ar, aw) = tokio::io::split(a);
                    rh_transport::mux::mux_relay_split(
                        Box::new(ar),
                        Box::new(aw),
                        br,
                        bw,
                        None,
                        Some(cancel_fut),
                    )
                    .await;
                }
            },
            Err(mut b) => {
                let mut a = a;
                tokio::select! {
                    _ = cancel_fut => {}
                    _ = tokio::io::copy_bidirectional(&mut a, &mut b) => {}
                }
            }
        },
    }
}

/// 尝试将 `BoxedIo`（含带前缀的 `PrependedIo`）拆为 `(RhMuxStreamRead, RhMuxStreamWrite)`。
pub(crate) fn try_split_rh_mux(
    mut io: BoxedIo,
) -> std::result::Result<
    (
        rh_transport::mux::RhMuxStreamRead,
        rh_transport::mux::RhMuxStreamWrite,
    ),
    BoxedIo,
> {
    if let Some(halves) = rh_transport::mux::steal_mux_halves(&mut io) {
        return Ok(halves);
    }
    let is_prepended = {
        let dynio: &dyn rh_transport::Io = &*io;
        dynio.as_any().is::<PrependedIo>()
    };
    if is_prepended {
        let (prefix, mut inner) = PrependedIo::peel(io);
        if let Some((mut mr, mw)) = rh_transport::mux::steal_mux_halves(&mut inner) {
            if !prefix.is_empty() {
                mr.set_front_prefix(bytes::Bytes::from(prefix));
            }
            return Ok((mr, mw));
        }
        return Err(if prefix.is_empty() {
            inner
        } else {
            PrependedIo::wrap(inner, prefix)
        });
    }
    Err(io)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tunnel::pool::RouteHandle;
    use rh_protocol::{PeerTarget, RouteStrategy, TunnelRouteSpec, TunnelTransport};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn exit_listener_enforces_ssrf_and_relays_tcp() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        // 本地 echo 目标
        let echo_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_ln.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = echo_ln.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf).await {
                        let _ = s.write_all(&buf[..n]).await;
                    }
                });
            }
        });

        let sec = "f".repeat(64);
        let lookup: RouteLookup = Arc::new(|_| None);
        let shutdown = CancellationToken::new();

        // 1. allow_private_targets = false → 访问 127.0.0.1 必须被 SSRF 拦截
        let listener_port = {
            let tmp = TcpListener::bind("127.0.0.1:0").await.unwrap();
            tmp.local_addr().unwrap().port()
        };
        let spec = RelayListenerSpec {
            id: 1,
            tunnel_id: 9,
            role: TunnelNodeRole::Exit,
            enabled: true,
            listen_addr: "127.0.0.1".into(),
            listen_port: listener_port,
            transport: TunnelTransport::Tls,
            auth_secret: sec.clone(),
            auth_secret_old: String::new(),
            allow_private_targets: false,
            next_route_id: None,
        };
        let handle = start_relay_listener(spec.clone(), lookup, shutdown.clone())
            .await
            .unwrap();

        let route = RouteHandle::new(
            "entry-1".into(),
            TunnelRouteSpec {
                id: 9,
                tunnel_id: 9,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 1,
                    addr: format!("127.0.0.1:{listener_port}"),
                    transport: TunnelTransport::Tls,
                    auth_secret: sec,
                    pool_carriers: 1,
                }],
            },
            shutdown.clone(),
        );

        let open = PeerOpenStream {
            tunnel_id: 9,
            forward_id: 1,
            proto: StreamProto::Tcp,
            target_addr: echo_addr.to_string(),
            src_addr: "127.0.0.1:12345".into(),
            flags: 0,
            proxy_proto_out: ProxyProto::None,
            hop_ttl: DEFAULT_HOP_TTL,
        };
        let (mut st, _l1) = route.open_stream_with_retry(&open).await.unwrap();
        let _ = st.write_all(b"hi").await;
        let mut resp = [0u8; 2];
        assert!(
            st.read_exact(&mut resp).await.is_err(),
            "SSRF must close stream when allow_private_targets=false"
        );

        // 2. 热更新 allow_private_targets = true（不重启监听端口、不断开载体）→ 回显成功
        let mut spec2 = spec;
        spec2.allow_private_targets = true;
        handle.hot_update(spec2).await;

        let (mut st2, _l2) = route.open_stream_with_retry(&open).await.unwrap();
        st2.write_all(b"ok").await.unwrap();
        let mut resp2 = [0u8; 2];
        st2.read_exact(&mut resp2).await.unwrap();
        assert_eq!(&resp2, b"ok");

        route.shutdown_all_now().await;
        handle.stop_and_wait().await;
    }

    #[tokio::test]
    async fn middle_hop_forwards_and_blocks_loop_on_ttl_one() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let echo_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo_ln.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = echo_ln.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf).await {
                        let _ = s.write_all(&buf[..n]).await;
                    }
                });
            }
        });

        let shutdown = CancellationToken::new();
        let sec_exit = "1".repeat(64);
        let sec_mid = "2".repeat(64);
        let exit_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mid_port = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        let exit_handle = start_relay_listener(
            RelayListenerSpec {
                id: 2,
                tunnel_id: 20,
                role: TunnelNodeRole::Exit,
                enabled: true,
                listen_addr: "127.0.0.1".into(),
                listen_port: exit_port,
                transport: TunnelTransport::Tls,
                auth_secret: sec_exit.clone(),
                auth_secret_old: String::new(),
                allow_private_targets: true,
                next_route_id: None,
            },
            Arc::new(|_| None),
            shutdown.clone(),
        )
        .await
        .unwrap();

        let mid_to_exit = Arc::new(RouteHandle::new(
            "mid-1".into(),
            TunnelRouteSpec {
                id: 20,
                tunnel_id: 20,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 2,
                    addr: format!("127.0.0.1:{exit_port}"),
                    transport: TunnelTransport::Tls,
                    auth_secret: sec_exit,
                    pool_carriers: 1,
                }],
            },
            shutdown.clone(),
        ));
        let mid_route_ref = mid_to_exit.clone();
        let mid_handle = start_relay_listener(
            RelayListenerSpec {
                id: 1,
                tunnel_id: 20,
                role: TunnelNodeRole::Middle,
                enabled: true,
                listen_addr: "127.0.0.1".into(),
                listen_port: mid_port,
                transport: TunnelTransport::Tls,
                auth_secret: sec_mid.clone(),
                auth_secret_old: String::new(),
                allow_private_targets: false,
                next_route_id: Some(20),
            },
            Arc::new(move |rid| (rid == 20).then(|| mid_route_ref.clone())),
            shutdown.clone(),
        )
        .await
        .unwrap();

        let entry_to_mid = RouteHandle::new(
            "entry-1".into(),
            TunnelRouteSpec {
                id: 20,
                tunnel_id: 20,
                enabled: true,
                strategy: RouteStrategy::Fifo,
                fail_timeout_s: 60,
                max_fails: 1,
                retries: 0,
                use_compression: false,
                bandwidth_limit: None,
                peers: vec![PeerTarget {
                    node_id: 1,
                    addr: format!("127.0.0.1:{mid_port}"),
                    transport: TunnelTransport::Tls,
                    auth_secret: sec_mid,
                    pool_carriers: 1,
                }],
            },
            shutdown.clone(),
        );

        // 正常多跳 A -> Mid -> Exit -> Echo
        let open_ok = PeerOpenStream {
            tunnel_id: 20,
            forward_id: 1,
            proto: StreamProto::Tcp,
            target_addr: echo_addr.to_string(),
            src_addr: "127.0.0.1:4321".into(),
            flags: 0,
            proxy_proto_out: ProxyProto::None,
            hop_ttl: DEFAULT_HOP_TTL,
        };
        let (mut s, _l) = entry_to_mid.open_stream_with_retry(&open_ok).await.unwrap();
        s.write_all(b"multi").await.unwrap();
        let mut out = [0u8; 5];
        s.read_exact(&mut out).await.unwrap();
        assert_eq!(&out, b"multi");

        // hop_ttl == 1 时中间跳立即拒绝防环路
        let mut open_loop = open_ok;
        open_loop.hop_ttl = 1;
        let (mut s2, _l2) = entry_to_mid
            .open_stream_with_retry(&open_loop)
            .await
            .unwrap();
        let _ = s2.write_all(b"no").await;
        let mut out2 = [0u8; 2];
        assert!(s2.read_exact(&mut out2).await.is_err());

        entry_to_mid.shutdown_all_now().await;
        mid_to_exit.shutdown_all_now().await;
        mid_handle.stop_and_wait().await;
        exit_handle.stop_and_wait().await;
    }

    #[test]
    fn unauth_tracker_canonicalizes_ipv4_mapped_ipv6() {
        let tracker = Arc::new(UnauthTracker::new());
        let v4: IpAddr = "198.51.100.7".parse().unwrap();
        let v6_mapped: IpAddr = "::ffff:198.51.100.7".parse().unwrap();
        let mut permits = Vec::new();
        for _ in 0..MAX_UNAUTH_PER_IP {
            permits.push(tracker.try_enter(v4).expect("under cap"));
        }
        assert!(
            tracker.try_enter(v6_mapped).is_none(),
            "::ffff:198.51.100.7 必须与 198.51.100.7 共享未认证并发配额"
        );
        permits.pop();
        assert!(tracker.try_enter(v6_mapped).is_some());
    }

    /// 构造单次 write_all 合并 `PEER_OPEN_STREAM` 帧 + 后续首包载荷字节（覆盖 V1.2 四条分支）。
    fn encode_open_frame(open: &PeerOpenStream) -> BytesMut {
        let payload = serde_json::to_vec(open).unwrap();
        let mut out = BytesMut::with_capacity(frame::HEADER_LEN + payload.len() + 64);
        frame::encode_frame(&mut out, FrameType::PEER_OPEN_STREAM, &payload);
        out
    }

    #[tokio::test]
    async fn piggybacked_prefix_four_branches_tcp_compressed_udp_middle() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        // 1. 本地 TCP echo 服务
        let tcp_echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp_echo_addr = tcp_echo.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = tcp_echo.accept().await {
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

        // 2. 本地 UDP echo 服务
        let udp_echo = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let udp_echo_addr = udp_echo.local_addr().unwrap();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            while let Ok((n, peer)) = udp_echo.recv_from(&mut buf).await {
                let _ = udp_echo.send_to(&buf[..n], peer).await;
            }
        });

        let shutdown = CancellationToken::new();
        let exit_cfg = Arc::new(RwLock::new(RelayListenerSpec {
            id: 10,
            tunnel_id: 77,
            role: TunnelNodeRole::Exit,
            enabled: true,
            listen_addr: "127.0.0.1".into(),
            listen_port: 0,
            transport: TunnelTransport::Tcp,
            auth_secret: "a".repeat(64),
            auth_secret_old: String::new(),
            allow_private_targets: true,
            next_route_id: None,
        }));
        let udp_sem = Arc::new(Semaphore::new(64));

        // 分支 1：非压缩 Exit TCP（PEER_OPEN_STREAM 与首包载荷同包抵达）
        {
            let (mut client_io, server_io) = tokio::io::duplex(4096);
            let cfg_c = exit_cfg.clone();
            let sem_c = udp_sem.clone();
            let cancel_c = shutdown.child_token();
            let srv = tokio::spawn(async move {
                handle_business_stream(
                    Box::new(server_io),
                    cfg_c,
                    Arc::new(|_| None),
                    sem_c,
                    cancel_c,
                )
                .await
            });
            let open = PeerOpenStream {
                tunnel_id: 77,
                forward_id: 1,
                proto: StreamProto::Tcp,
                target_addr: tcp_echo_addr.to_string(),
                src_addr: "127.0.0.1:10001".into(),
                flags: 0,
                proxy_proto_out: ProxyProto::None,
                hop_ttl: DEFAULT_HOP_TTL,
            };
            let mut coalesced = encode_open_frame(&open);
            coalesced.extend_from_slice(b"plain-tcp-prefix");
            client_io.write_all(&coalesced).await.unwrap();
            client_io.flush().await.unwrap();
            let mut out = [0u8; 16];
            client_io.read_exact(&mut out).await.unwrap();
            assert_eq!(&out, b"plain-tcp-prefix");
            drop(client_io);
            let _ = srv.await;
        }

        // 分支 2：压缩 Exit TCP（PEER_OPEN_STREAM 与 Snappy 帧同包抵达，不可损坏解压流）
        {
            let (mut client_io, server_io) = tokio::io::duplex(4096);
            let cfg_c = exit_cfg.clone();
            let sem_c = udp_sem.clone();
            let cancel_c = shutdown.child_token();
            let srv = tokio::spawn(async move {
                handle_business_stream(
                    Box::new(server_io),
                    cfg_c,
                    Arc::new(|_| None),
                    sem_c,
                    cancel_c,
                )
                .await
            });
            let open = PeerOpenStream {
                tunnel_id: 77,
                forward_id: 2,
                proto: StreamProto::Tcp,
                target_addr: tcp_echo_addr.to_string(),
                src_addr: "127.0.0.1:10002".into(),
                flags: forward_flags::COMPRESSED,
                proxy_proto_out: ProxyProto::None,
                hop_ttl: DEFAULT_HOP_TTL,
            };
            // 先用临时 duplex 生成真实 Snappy 压缩首包字节，与 OPEN 帧拼成一个包一次写入
            let (snappy_in, mut snappy_wire) = tokio::io::duplex(4096);
            let mut comp_writer = rh_transport::compress_stream(Box::new(snappy_in)).await;
            comp_writer.write_all(b"snappy-tcp-prefix").await.unwrap();
            comp_writer.flush().await.unwrap();
            let mut compressed_bytes = vec![0u8; 256];
            let cn = snappy_wire.read(&mut compressed_bytes).await.unwrap();
            compressed_bytes.truncate(cn);

            let mut coalesced = encode_open_frame(&open);
            coalesced.extend_from_slice(&compressed_bytes);
            client_io.write_all(&coalesced).await.unwrap();
            client_io.flush().await.unwrap();

            // 读回出口回写的 Snappy 压缩响应并验证明文完整一致
            let mut comp_reader = rh_transport::compress_stream(Box::new(client_io)).await;
            let mut out = [0u8; 17];
            comp_reader.read_exact(&mut out).await.unwrap();
            assert_eq!(&out, b"snappy-tcp-prefix");
            drop(comp_reader);
            let _ = srv.await;
        }

        // 分支 3：非压缩 Exit UDP（PEER_OPEN_STREAM 与首个 UDP_PACKET 帧同包抵达，不可丢包/失步）
        {
            let (mut client_io, server_io) = tokio::io::duplex(4096);
            let cfg_c = exit_cfg.clone();
            let sem_c = udp_sem.clone();
            let cancel_c = shutdown.child_token();
            let srv = tokio::spawn(async move {
                handle_business_stream(
                    Box::new(server_io),
                    cfg_c,
                    Arc::new(|_| None),
                    sem_c,
                    cancel_c,
                )
                .await
            });
            let open = PeerOpenStream {
                tunnel_id: 77,
                forward_id: 3,
                proto: StreamProto::Udp,
                target_addr: udp_echo_addr.to_string(),
                src_addr: "127.0.0.1:10003".into(),
                flags: 0,
                proxy_proto_out: ProxyProto::None,
                hop_ttl: DEFAULT_HOP_TTL,
            };
            let udp_payload = udp_packet::encode("127.0.0.1:10003", b"udp-first-dgram");
            let mut coalesced = encode_open_frame(&open);
            frame::encode_frame(&mut coalesced, FrameType::UDP_PACKET, &udp_payload);
            client_io.write_all(&coalesced).await.unwrap();
            client_io.flush().await.unwrap();

            let mut rbuf = BytesMut::with_capacity(256);
            let (ty, payload) = frame::read_frame(&mut client_io, &mut rbuf).await.unwrap();
            assert_eq!(ty, FrameType::UDP_PACKET);
            let (_, body) = udp_packet::decode(&payload).unwrap();
            assert_eq!(body, b"udp-first-dgram");
            drop(client_io);
            let _ = srv.await;
        }

        // 分支 4：Middle 跳（PEER_OPEN_STREAM 与首包载荷同包抵达，直写下游流不丢字节）
        {
            let sec_exit = "b".repeat(64);
            let exit_port = TcpListener::bind("127.0.0.1:0")
                .await
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let exit_handle = start_relay_listener(
                RelayListenerSpec {
                    id: 22,
                    tunnel_id: 77,
                    role: TunnelNodeRole::Exit,
                    enabled: true,
                    listen_addr: "127.0.0.1".into(),
                    listen_port: exit_port,
                    transport: TunnelTransport::Tcp,
                    auth_secret: sec_exit.clone(),
                    auth_secret_old: String::new(),
                    allow_private_targets: true,
                    next_route_id: None,
                },
                Arc::new(|_| None),
                shutdown.clone(),
            )
            .await
            .unwrap();
            let mid_route = Arc::new(RouteHandle::new(
                "mid-prefix".into(),
                TunnelRouteSpec {
                    id: 770,
                    tunnel_id: 77,
                    enabled: true,
                    strategy: RouteStrategy::Fifo,
                    fail_timeout_s: 60,
                    max_fails: 1,
                    retries: 0,
                    use_compression: false,
                    bandwidth_limit: None,
                    peers: vec![PeerTarget {
                        node_id: 22,
                        addr: format!("127.0.0.1:{exit_port}"),
                        transport: TunnelTransport::Tcp,
                        auth_secret: sec_exit,
                        pool_carriers: 1,
                    }],
                },
                shutdown.clone(),
            ));
            let mid_cfg = Arc::new(RwLock::new(RelayListenerSpec {
                id: 21,
                tunnel_id: 77,
                role: TunnelNodeRole::Middle,
                enabled: true,
                listen_addr: "127.0.0.1".into(),
                listen_port: 0,
                transport: TunnelTransport::Tcp,
                auth_secret: "c".repeat(64),
                auth_secret_old: String::new(),
                allow_private_targets: false,
                next_route_id: Some(770),
            }));
            let (mut client_io, server_io) = tokio::io::duplex(4096);
            let mid_route_c = mid_route.clone();
            let cancel_c = shutdown.child_token();
            let srv = tokio::spawn(async move {
                handle_business_stream(
                    Box::new(server_io),
                    mid_cfg,
                    Arc::new(move |rid| (rid == 770).then(|| mid_route_c.clone())),
                    Arc::new(Semaphore::new(16)),
                    cancel_c,
                )
                .await
            });
            let open = PeerOpenStream {
                tunnel_id: 77,
                forward_id: 4,
                proto: StreamProto::Tcp,
                target_addr: tcp_echo_addr.to_string(),
                src_addr: "127.0.0.1:10004".into(),
                flags: 0,
                proxy_proto_out: ProxyProto::None,
                hop_ttl: DEFAULT_HOP_TTL,
            };
            let mut coalesced = encode_open_frame(&open);
            coalesced.extend_from_slice(b"middle-hop-prefix");
            client_io.write_all(&coalesced).await.unwrap();
            client_io.flush().await.unwrap();
            let mut out = [0u8; 17];
            client_io.read_exact(&mut out).await.unwrap();
            assert_eq!(&out, b"middle-hop-prefix");
            drop(client_io);
            let _ = srv.await;
            mid_route.shutdown_all_now().await;
            exit_handle.stop_and_wait().await;
        }
        shutdown.cancel();
    }
}
