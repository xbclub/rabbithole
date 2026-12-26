//! 直连隧道载体双向认证、零配置防 MITM (`PEER_CERT`) 与 0 号控制流保活/RTT 采样。
//!
//! 关键不变式：
//! 1. 任何早退、握手超时、认证失败或证书比对失败均通过 `MuxShutdownGuard` 立即调
//!    `mux.shutdown_all()`（覆盖 Yamux 与 QUIC），绝不泄漏后台任务与 fd；
//! 2. 加密载体（`tls` / `wss` / `quic`）强制校验 `PEER_CERT`（包括 1-RTT PSK 恢复会话），
//!    AEAD AAD 绑定 `PEER_CERT_INFO || tunnel_id(be64) || challenge_nonce`；
//! 3. 下游在轮换窗口内依次常量时间比对 `auth_secret` 与 `auth_secret_old`，并用命中的
//!    `matched_secret` 封装 `PEER_CERT`，保证零中断平滑轮换；
//! 4. 0 号控制流每个方向严格唯一写者，消除非向量 yamux 底层并发写撕帧隐患。

use anyhow::{anyhow, bail, Result};
use base64::Engine as _;
use bytes::BytesMut;
use hmac::{Hmac, Mac};
use rand::RngCore;
use rh_protocol::certprov::{open_peer_cert, random_nonce, seal_peer_cert, SealedCert};
use rh_protocol::{
    frame, FrameType, PeerAuth, PeerAuthAck, PeerCert, PeerChallenge, PeerHello, PeerPing,
    PeerPong, TunnelTransport, PEER_PROTOCOL_VERSION,
};
use rh_transport::{BoxedIo, Multiplexer};
use sha2::Sha256;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

/// 载体握手总超时（含 0 号流建连、挑战应答与 PEER_CERT 比对）。
pub const PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// 0 号控制流心跳判死阈值（连续无 PONG 超过此时间即主动淘汰载体）。
pub const PEER_HEARTBEAT_DEAD: Duration = Duration::from_secs(45);

/// RAII 载体关停守卫：未 `disarm()` 时在 Drop 立即调 `mux.shutdown_all()`。
pub struct MuxShutdownGuard {
    mux: Option<Arc<Multiplexer>>,
}

impl MuxShutdownGuard {
    pub fn new(mux: Arc<Multiplexer>) -> Self {
        Self { mux: Some(mux) }
    }

    /// 交接给长期持有者，解除早退关停。
    pub fn disarm(&mut self) {
        self.mux = None;
    }
}

impl Drop for MuxShutdownGuard {
    fn drop(&mut self) {
        if let Some(mux) = self.mux.take() {
            mux.shutdown_all();
        }
    }
}

/// 常量时间相等比对（防认证时序侧信道）。
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// 计算直连面 `PEER_AUTH` HMAC-SHA256 十六进制串。
pub fn peer_hmac_hex(secret: &str, tunnel_id: u64, challenge_nonce: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(format!("rh-peer-v1:{tunnel_id}:{challenge_nonce}").as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn gen_challenge_nonce() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// 上游侧在已建立的 `mux` 上执行 0 号控制流双向认证与 `PEER_CERT` 比对。
///
/// 成功后返回 `(control_stream, heartbeat_interval_s)`，由调用方交由单一后台任务运行保活与 RTT 采样。
#[allow(clippy::too_many_arguments)]
pub async fn client_handshake(
    mux: &Arc<Multiplexer>,
    tunnel_id: u64,
    client_id: &str,
    carrier_index: u16,
    transport: TunnelTransport,
    auth_secret: &str,
    peer_cert_sink: Option<&Arc<OnceLock<Vec<u8>>>>,
) -> Result<(BoxedIo, u32)> {
    if auth_secret.is_empty() {
        bail!("peer auth_secret must not be empty");
    }
    tokio::time::timeout(PEER_HANDSHAKE_TIMEOUT, async {
        let mut ctrl = mux.open_stream().await?;
        let hello = PeerHello {
            tunnel_id,
            version: PEER_PROTOCOL_VERSION,
            client_id: client_id.to_string(),
            carrier_index,
        };
        frame::write_frame(
            &mut ctrl,
            FrameType::PEER_HELLO,
            &serde_json::to_vec(&hello)?,
        )
        .await?;
        ctrl.flush().await?;

        let mut buf = BytesMut::with_capacity(1024);
        let (ty, payload) = frame::read_frame(&mut ctrl, &mut buf).await?;
        if ty != FrameType::PEER_CHALLENGE {
            bail!("expected PEER_CHALLENGE, got {ty:?}");
        }
        let ch: PeerChallenge = serde_json::from_slice(&payload)?;
        if ch.nonce.is_empty() {
            bail!("empty PEER_CHALLENGE nonce");
        }

        let auth = PeerAuth {
            auth: peer_hmac_hex(auth_secret, tunnel_id, &ch.nonce),
        };
        frame::write_frame(&mut ctrl, FrameType::PEER_AUTH, &serde_json::to_vec(&auth)?).await?;
        ctrl.flush().await?;

        let (ty, payload) = frame::read_frame(&mut ctrl, &mut buf).await?;
        if ty != FrameType::PEER_AUTH_ACK {
            bail!("expected PEER_AUTH_ACK, got {ty:?}");
        }
        let ack: PeerAuthAck = serde_json::from_slice(&payload)?;
        if !ack.ok {
            bail!(
                "peer auth rejected: {}",
                ack.error_code.unwrap_or_else(|| "AUTH_FAILED".into())
            );
        }

        if transport.is_encrypted() {
            let (ty, payload) = frame::read_frame(&mut ctrl, &mut buf).await?;
            if ty != FrameType::PEER_CERT {
                bail!("expected PEER_CERT on encrypted transport, got {ty:?}");
            }
            let pc: PeerCert = serde_json::from_slice(&payload)?;
            let nonce_vec = base64::engine::general_purpose::STANDARD
                .decode(pc.nonce_b64.as_bytes())
                .map_err(|e| anyhow!("invalid PEER_CERT nonce base64: {e}"))?;
            let nonce: [u8; 12] = nonce_vec
                .try_into()
                .map_err(|_| anyhow!("invalid PEER_CERT nonce length"))?;
            let ciphertext = base64::engine::general_purpose::STANDARD
                .decode(pc.cert_der_b64.as_bytes())
                .map_err(|e| anyhow!("invalid PEER_CERT ciphertext base64: {e}"))?;
            let sealed = SealedCert { nonce, ciphertext };
            let announced = open_peer_cert(auth_secret.as_bytes(), tunnel_id, &ch.nonce, &sealed)
                .ok_or_else(|| {
                anyhow!("PEER_CERT decrypt/verify failed (wrong secret or MITM)")
            })?;
            let seen = peer_cert_sink
                .and_then(|s| s.get())
                .ok_or_else(|| anyhow!("missing TLS peer leaf certificate DER"))?;
            if announced.as_slice() != seen.as_slice() {
                bail!("PEER_CERT mismatch with actual TLS peer certificate (possible MITM)");
            }
        }

        let hb = ack.heartbeat_interval_s.clamp(5, 60);
        Ok((ctrl, hb))
    })
    .await
    .map_err(|_| anyhow!("peer handshake timeout"))?
}

/// 下游侧在刚 accept 的 0 号控制流上执行认证、双密钥匹配与 `PEER_CERT` 下发。
pub async fn server_handshake(
    ctrl: &mut BoxedIo,
    expected_tunnel_id: u64,
    transport: TunnelTransport,
    auth_secret: &str,
    auth_secret_old: &str,
    leaf_cert_der: Option<&[u8]>,
) -> Result<PeerHello> {
    tokio::time::timeout(PEER_HANDSHAKE_TIMEOUT, async {
        let mut buf = BytesMut::with_capacity(1024);
        let (ty, payload) = frame::read_frame(ctrl, &mut buf).await?;
        if ty != FrameType::PEER_HELLO {
            bail!("expected PEER_HELLO, got {ty:?}");
        }
        let hello: PeerHello = serde_json::from_slice(&payload)?;
        if hello.version != PEER_PROTOCOL_VERSION {
            let ack = PeerAuthAck {
                ok: false,
                error_code: Some("VERSION_MISMATCH".into()),
                heartbeat_interval_s: 15,
            };
            let _ = frame::write_frame(ctrl, FrameType::PEER_AUTH_ACK, &serde_json::to_vec(&ack)?)
                .await;
            let _ = ctrl.flush().await;
            bail!("unsupported peer protocol version {}", hello.version);
        }
        if hello.tunnel_id != expected_tunnel_id {
            let ack = PeerAuthAck {
                ok: false,
                error_code: Some("TUNNEL_MISMATCH".into()),
                heartbeat_interval_s: 15,
            };
            let _ = frame::write_frame(ctrl, FrameType::PEER_AUTH_ACK, &serde_json::to_vec(&ack)?)
                .await;
            let _ = ctrl.flush().await;
            bail!(
                "peer tunnel_id mismatch: got {}, expected {}",
                hello.tunnel_id,
                expected_tunnel_id
            );
        }

        let nonce = gen_challenge_nonce();
        let ch = PeerChallenge {
            nonce: nonce.clone(),
        };
        frame::write_frame(ctrl, FrameType::PEER_CHALLENGE, &serde_json::to_vec(&ch)?).await?;
        ctrl.flush().await?;

        let (ty, payload) = frame::read_frame(ctrl, &mut buf).await?;
        if ty != FrameType::PEER_AUTH {
            bail!("expected PEER_AUTH, got {ty:?}");
        }
        let auth: PeerAuth = serde_json::from_slice(&payload)?;

        // 常量时间校验当前密钥；轮换窗口内回退校验旧密钥并记录命中的密钥用于 PEER_CERT 封装
        let matched_secret: Option<&str> = if !auth_secret.is_empty()
            && ct_eq(
                auth.auth.as_bytes(),
                peer_hmac_hex(auth_secret, expected_tunnel_id, &nonce).as_bytes(),
            ) {
            Some(auth_secret)
        } else if !auth_secret_old.is_empty()
            && ct_eq(
                auth.auth.as_bytes(),
                peer_hmac_hex(auth_secret_old, expected_tunnel_id, &nonce).as_bytes(),
            )
        {
            Some(auth_secret_old)
        } else {
            None
        };

        let Some(matched) = matched_secret else {
            let ack = PeerAuthAck {
                ok: false,
                error_code: Some("AUTH_FAILED".into()),
                heartbeat_interval_s: 15,
            };
            let _ = frame::write_frame(ctrl, FrameType::PEER_AUTH_ACK, &serde_json::to_vec(&ack)?)
                .await;
            let _ = ctrl.flush().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            bail!("peer authentication failed");
        };

        let ack = PeerAuthAck {
            ok: true,
            error_code: None,
            heartbeat_interval_s: 15,
        };
        frame::write_frame(ctrl, FrameType::PEER_AUTH_ACK, &serde_json::to_vec(&ack)?).await?;

        if transport.is_encrypted() {
            let der = leaf_cert_der
                .ok_or_else(|| anyhow!("missing local leaf_cert_der for encrypted listener"))?;
            let aead_nonce = random_nonce().ok_or_else(|| anyhow!("CSPRNG unavailable"))?;
            let sealed = seal_peer_cert(
                matched.as_bytes(),
                expected_tunnel_id,
                &nonce,
                aead_nonce,
                der,
            )
            .ok_or_else(|| anyhow!("seal_peer_cert failed"))?;
            let pc = PeerCert {
                nonce_b64: base64::engine::general_purpose::STANDARD.encode(sealed.nonce),
                cert_der_b64: base64::engine::general_purpose::STANDARD.encode(sealed.ciphertext),
            };
            frame::write_frame(ctrl, FrameType::PEER_CERT, &serde_json::to_vec(&pc)?).await?;
        }
        ctrl.flush().await?;
        Ok(hello)
    })
    .await
    .map_err(|_| anyhow!("peer server handshake timeout"))?
}

/// 0 号控制流写/读单次有界超时，避免 TCP 黑洞导致保活任务卡死在内核写缓冲。
const PEER_KEEPALIVE_IO_TIMEOUT: Duration = Duration::from_secs(10);

async fn write_and_flush_bounded(
    ctrl: &mut BoxedIo,
    ty: FrameType,
    payload: &[u8],
    cancel: &CancellationToken,
) -> bool {
    let io_fut = async {
        frame::write_frame(ctrl, ty, payload).await?;
        ctrl.flush().await
    };
    tokio::select! {
        _ = cancel.cancelled() => false,
        res = tokio::time::timeout(PEER_KEEPALIVE_IO_TIMEOUT, io_fut) => matches!(res, Ok(Ok(()))),
    }
}

/// 上游 0 号控制流唯一写者保活循环：周期发送 `PEER_PING`，读取 `PEER_PONG` 更新 EWMA RTT（微秒）
/// 与最近有效心跳时间戳（毫秒）。任何读/写异常或超时返回，由外层标记载体死亡并触发关停。
pub async fn run_client_keepalive(
    mut ctrl: BoxedIo,
    heartbeat_s: u32,
    ewma_rtt_us: Arc<AtomicU64>,
    last_pong_ms: Arc<AtomicU64>,
    cancel: CancellationToken,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(heartbeat_s.max(1) as u64));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut buf = BytesMut::with_capacity(256);
    let mut last_pong = Instant::now();
    last_pong_ms.store(now_ms().max(0) as u64, Ordering::Relaxed);

    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = interval.tick() => {
                if last_pong.elapsed() > PEER_HEARTBEAT_DEAD {
                    return;
                }
                let sent_at = Instant::now();
                let ping = PeerPing { ts_ms: now_ms() };
                let payload = match serde_json::to_vec(&ping) {
                    Ok(p) => p,
                    Err(_) => return,
                };
                if !write_and_flush_bounded(&mut ctrl, FrameType::PEER_PING, &payload, &cancel).await {
                    return;
                }
                // 单任务顺序收 PONG：保证同一流无并发写者，且有界超时并响应取消
                let read_res = tokio::select! {
                    _ = cancel.cancelled() => return,
                    r = tokio::time::timeout(
                        PEER_KEEPALIVE_IO_TIMEOUT,
                        frame::read_frame(&mut ctrl, &mut buf),
                    ) => r,
                };
                match read_res {
                    Ok(Ok((FrameType::PEER_PONG, _))) => {
                        last_pong = Instant::now();
                        last_pong_ms.store(now_ms().max(0) as u64, Ordering::Relaxed);
                        let sample_us = sent_at.elapsed().as_micros().max(1) as u64;
                        let prev = ewma_rtt_us.load(Ordering::Relaxed);
                        let next = if prev == 0 {
                            sample_us
                        } else {
                            // EWMA: 0.75 * prev + 0.25 * sample
                            (prev * 3 + sample_us) / 4
                        };
                        ewma_rtt_us.store(next.max(1), Ordering::Relaxed);
                    }
                    _ => return,
                }
            }
        }
    }
}

/// 下游 0 号控制流单一任务保活应答循环：顺序读取 `PEER_PING` 并带超时/取消保护回写 `PEER_PONG`。
pub async fn run_server_keepalive(mut ctrl: BoxedIo, cancel: CancellationToken) {
    let mut buf = BytesMut::with_capacity(256);
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            res = tokio::time::timeout(PEER_HEARTBEAT_DEAD * 2, frame::read_frame(&mut ctrl, &mut buf)) => {
                match res {
                    Ok(Ok((FrameType::PEER_PING, payload))) => {
                        let ping: PeerPing = match serde_json::from_slice(&payload) {
                            Ok(p) => p,
                            Err(_) => return,
                        };
                        let pong = PeerPong { ts_ms: ping.ts_ms };
                        let out = match serde_json::to_vec(&pong) {
                            Ok(v) => v,
                            Err(_) => return,
                        };
                        if !write_and_flush_bounded(&mut ctrl, FrameType::PEER_PONG, &out, &cancel).await {
                            return;
                        }
                    }
                    _ => return,
                }
            }
        }
    }
}

/// 根据 `TunnelTransport` 映射到 `rh_transport::Protocol`。
pub fn to_transport_protocol(t: TunnelTransport) -> rh_transport::Protocol {
    match t {
        TunnelTransport::Tls => rh_transport::Protocol::Tls,
        TunnelTransport::Quic => rh_transport::Protocol::Quic,
        TunnelTransport::Kcp => rh_transport::Protocol::Kcp,
        TunnelTransport::Ws => rh_transport::Protocol::Ws,
        TunnelTransport::Wss => rh_transport::Protocol::Wss,
        TunnelTransport::Tcp => rh_transport::Protocol::Tcp,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_transport::{
        ClientTransportConfig, ServerTransportConfig, TlsClientOptions, TlsServerOptions,
    };

    async fn run_handshake_for_transport(
        transport: TunnelTransport,
        server_secret: &str,
        server_old_secret: &str,
        client_secret: &str,
        tamper_cert: bool,
    ) -> Result<Arc<Multiplexer>> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (cert_pem, key_pem) = rh_transport::tls::generate_self_signed()?;
        let mut leaf_der = rh_transport::tls::leaf_der_pem(&cert_pem)?;
        if tamper_cert {
            leaf_der[0] ^= 0xFF;
        }
        let proto = to_transport_protocol(transport);
        let srv_cfg = ServerTransportConfig {
            protocol: proto,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: TlsServerOptions {
                cert_pem: Some(cert_pem),
                key_pem: Some(key_pem),
                persist_prefix: None,
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut listener =
            rh_transport::listen(&srv_cfg, Arc::new(std::sync::atomic::AtomicUsize::new(64)))
                .await?;
        let addr = listener.local_addr;

        let s_sec = server_secret.to_string();
        let s_old = server_old_secret.to_string();
        let s_der = leaf_der.clone();
        tokio::spawn(async move {
            if let Ok(inc) = listener.accept().await {
                let mut guard = MuxShutdownGuard::new(inc.mux.clone());
                if let Ok(mut ctrl) = inc.mux.accept().await {
                    if server_handshake(
                        &mut ctrl,
                        42,
                        transport,
                        &s_sec,
                        &s_old,
                        Some(s_der.as_slice()),
                    )
                    .await
                    .is_ok()
                    {
                        guard.disarm();
                        run_server_keepalive(ctrl, CancellationToken::new()).await;
                    }
                }
            }
        });

        let cert_sink = Arc::new(OnceLock::new());
        let cli_cfg = ClientTransportConfig {
            protocol: proto,
            server_addr: addr,
            multiplex: true,
            tls: TlsClientOptions {
                secret_verified: transport.is_encrypted(),
                server_name: Some("localhost".into()),
                ..Default::default()
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: if transport.is_encrypted() {
                Some(cert_sink.clone())
            } else {
                None
            },
            ..Default::default()
        };
        let mux = rh_transport::connect(&cli_cfg).await?;
        let mut guard = MuxShutdownGuard::new(mux.clone());
        let (_ctrl, _hb) = client_handshake(
            &mux,
            42,
            "entry-1",
            0,
            transport,
            client_secret,
            if transport.is_encrypted() {
                Some(&cert_sink)
            } else {
                None
            },
        )
        .await?;
        guard.disarm();
        Ok(mux)
    }

    #[tokio::test]
    async fn tls_wss_quic_tcp_handshake_and_mitm_rejection() {
        let sec = "a".repeat(64);
        let old = "b".repeat(64);

        // 1. TLS / WSS / QUIC / TCP 正常通过
        for t in [
            TunnelTransport::Tls,
            TunnelTransport::Wss,
            TunnelTransport::Quic,
            TunnelTransport::Tcp,
        ] {
            let mux = run_handshake_for_transport(t, &sec, "", &sec, false)
                .await
                .unwrap_or_else(|e| panic!("transport {t:?} should succeed: {e}"));
            mux.shutdown_all();
        }

        // 2. 轮换过渡窗：客户端持旧密钥，服务端用命中的 old_secret 加密 PEER_CERT 依然通过
        let mux = run_handshake_for_transport(TunnelTransport::Tls, &sec, &old, &old, false)
            .await
            .expect("rotation old secret should succeed");
        mux.shutdown_all();

        // 3. 错密钥必拒
        assert!(run_handshake_for_transport(
            TunnelTransport::Tls,
            &sec,
            "",
            &"c".repeat(64),
            false
        )
        .await
        .is_err());

        // 4. MITM（下发证书与实际 TLS 证书不一致）在 TLS/WSS/QUIC 一律硬拒
        for t in [
            TunnelTransport::Tls,
            TunnelTransport::Wss,
            TunnelTransport::Quic,
        ] {
            assert!(
                run_handshake_for_transport(t, &sec, "", &sec, true)
                    .await
                    .is_err(),
                "tampered PEER_CERT must be rejected on {t:?}"
            );
        }
    }

    #[tokio::test]
    async fn tls_psk_resumed_reconnect_still_verifies_peer_cert() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let sec = "d".repeat(64);
        let (cert_pem, key_pem) = rh_transport::tls::generate_self_signed().unwrap();
        let leaf_der = rh_transport::tls::leaf_der_pem(&cert_pem).unwrap();
        let srv_cfg = ServerTransportConfig {
            protocol: rh_transport::Protocol::Tls,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: TlsServerOptions {
                cert_pem: Some(cert_pem),
                key_pem: Some(key_pem),
                persist_prefix: None,
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut listener =
            rh_transport::listen(&srv_cfg, Arc::new(std::sync::atomic::AtomicUsize::new(64)))
                .await
                .unwrap();
        let addr = listener.local_addr;

        let s_sec = sec.clone();
        let s_der = leaf_der.clone();
        let srv_task = tokio::spawn(async move {
            for _ in 0..2 {
                let inc = listener.accept().await.unwrap();
                let mut ctrl = inc.mux.accept().await.unwrap();
                server_handshake(
                    &mut ctrl,
                    77,
                    TunnelTransport::Tls,
                    &s_sec,
                    "",
                    Some(&s_der),
                )
                .await
                .unwrap();
                // 等客户端校验完 PEER_CERT 并主动关停连接，避免提前 abort 丢帧
                let mut tmp = [0u8; 1];
                let _ = tokio::io::AsyncReadExt::read(&mut ctrl, &mut tmp).await;
                inc.mux.shutdown_all();
            }
        });

        // 连续两次 TLS 建连同一地址（第二次命中 rustls 1-RTT PSK 票据恢复缓存）
        for _ in 0..2 {
            let sink = Arc::new(OnceLock::new());
            let cli_cfg = ClientTransportConfig {
                protocol: rh_transport::Protocol::Tls,
                server_addr: addr,
                multiplex: true,
                tls: TlsClientOptions {
                    secret_verified: true,
                    server_name: Some("localhost".into()),
                    ..Default::default()
                },
                alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
                connect_timeout: Duration::from_secs(5),
                peer_cert_sink: Some(sink.clone()),
                ..Default::default()
            };
            let mux = rh_transport::connect(&cli_cfg).await.unwrap();
            let (_ctrl, _) = client_handshake(
                &mux,
                77,
                "entry-psk",
                0,
                TunnelTransport::Tls,
                &sec,
                Some(&sink),
            )
            .await
            .expect("PEER_CERT verification must succeed on both full and PSK-resumed TLS");
            mux.shutdown_all();
        }
        srv_task.await.unwrap();
    }
}
