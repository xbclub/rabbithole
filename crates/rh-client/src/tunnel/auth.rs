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
use rh_protocol::certprov::{
    open_peer_cert, open_reverse_peer_cert, random_nonce, seal_peer_cert, seal_reverse_peer_cert,
    SealedCert,
};
use rh_protocol::{
    frame, FrameType, PeerAuth, PeerAuthAck, PeerCert, PeerChallenge, PeerHello, PeerLinkMode,
    PeerPing, PeerPong, TunnelTransport, PEER_PROTOCOL_VERSION,
};
use rh_transport::{BoxedIo, Multiplexer, PrependedIo};
use sha2::Sha256;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot};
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

/// 计算直连面正向 `PEER_AUTH` HMAC-SHA256 十六进制串（兼容 `v0.10.x`）。
pub fn peer_hmac_hex(secret: &str, tunnel_id: u64, challenge_nonce: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(format!("rh-peer-v1:{tunnel_id}:{challenge_nonce}").as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// 计算直连面反向建链 `PEER_AUTH` HMAC-SHA256 十六进制串（与正向严格域分离，并绑定下游 `node_id`）。
pub fn peer_reverse_hmac_hex(
    secret: &str,
    tunnel_id: u64,
    node_id: u64,
    challenge_nonce: &str,
) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(format!("rh-peer-v1:reverse:{tunnel_id}:{node_id}:{challenge_nonce}").as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

/// 共享中继口 / 反向监听口查表返回的认证材料（供 `server_handshake_dispatch` 常量时间核验）。
#[derive(Clone)]
pub struct PeerAuthLookup {
    pub auth_secret: String,
    pub auth_secret_old: String,
    /// 非空时要求 `hello.client_id` 常量时间精确匹配（反向模式必设）。
    pub expected_client_id: Option<String>,
}

/// 未命中绑定或 `client_id` 失配时用于等量计算防微秒级时序侧信道的哑密钥。
const DUMMY_TIMING_SECRET: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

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

/// 上游侧在已建立的 `mux` 上执行 0 号控制流正向双向认证与 `PEER_CERT` 比对（供单测复用）。
#[cfg(test)]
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
    client_handshake_with_mode(
        mux,
        tunnel_id,
        client_id,
        carrier_index,
        PeerLinkMode::Forward,
        0,
        transport,
        auth_secret,
        peer_cert_sink,
    )
    .await
}

/// 拨号侧在已建立的 `mux` 上执行 0 号控制流双向认证与 `PEER_CERT` 比对（支持 `Forward` 与 `Reverse`）。
///
/// 关键不变式：若握手结束时 `BytesMut` 仍有同包粘连的后续帧字节（如反向模式下监听方在 `t=0` 立刻发出的
/// 首个 `PEER_PING`），通过 `PrependedIo::wrap` 无损透传给后续保活循环，绝不丢字节。
#[allow(clippy::too_many_arguments)]
pub async fn client_handshake_with_mode(
    mux: &Arc<Multiplexer>,
    tunnel_id: u64,
    client_id: &str,
    carrier_index: u16,
    mode: PeerLinkMode,
    node_id: u64,
    transport: TunnelTransport,
    auth_secret: &str,
    peer_cert_sink: Option<&Arc<OnceLock<Vec<u8>>>>,
) -> Result<(BoxedIo, u32)> {
    if auth_secret.is_empty() {
        bail!("peer auth_secret must not be empty");
    }
    if mode == PeerLinkMode::Reverse && node_id == 0 {
        bail!("reverse peer handshake requires non-zero node_id");
    }
    tokio::time::timeout(PEER_HANDSHAKE_TIMEOUT, async {
        let mut ctrl = mux.open_stream().await?;
        let hello = PeerHello {
            tunnel_id,
            version: PEER_PROTOCOL_VERSION,
            client_id: client_id.to_string(),
            carrier_index,
            mode,
            node_id,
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

        let auth_hex = match mode {
            PeerLinkMode::Forward => peer_hmac_hex(auth_secret, tunnel_id, &ch.nonce),
            PeerLinkMode::Reverse => {
                peer_reverse_hmac_hex(auth_secret, tunnel_id, node_id, &ch.nonce)
            }
        };
        let auth = PeerAuth { auth: auth_hex };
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
            let announced = match mode {
                PeerLinkMode::Forward => {
                    open_peer_cert(auth_secret.as_bytes(), tunnel_id, &ch.nonce, &sealed)
                }
                PeerLinkMode::Reverse => open_reverse_peer_cert(
                    auth_secret.as_bytes(),
                    tunnel_id,
                    node_id,
                    &ch.nonce,
                    &sealed,
                ),
            }
            .ok_or_else(|| anyhow!("PEER_CERT decrypt/verify failed (wrong secret or MITM)"))?;
            let seen = peer_cert_sink
                .and_then(|s| s.get())
                .ok_or_else(|| anyhow!("missing TLS peer leaf certificate DER"))?;
            if announced.as_slice() != seen.as_slice() {
                bail!("PEER_CERT mismatch with actual TLS peer certificate (possible MITM)");
            }
        }

        let hb = ack.heartbeat_interval_s.clamp(5, 60);
        let ctrl_out: BoxedIo = if buf.is_empty() {
            ctrl
        } else {
            PrependedIo::wrap(ctrl, buf.to_vec())
        };
        Ok((ctrl_out, hb))
    })
    .await
    .map_err(|_| anyhow!("peer handshake timeout"))?
}

/// 监听侧共享/反向通用两步握手（防存在性与时序枚举侧信道 + 残余字节保真）：
/// 1. 读 `PEER_HELLO` 并通过 `lookup(&hello)` 查找绑定与预期 `client_id`；
/// 2. 若未命中、`hello.client_id` 为空或 `expected_client_id` 失配，不提前泄露存在性——仍发随机
///    `PEER_CHALLENGE`、读 `PEER_AUTH` 后执行等量哑 HMAC + 常量时间比对，统一回 `AUTH_FAILED` + 20ms 延时；
/// 3. 命中后按 `hello.mode`（`Forward` / `Reverse`）校验当前/宽限旧密钥并封装对应域分离的 `PEER_CERT`；
/// 4. 退出前若 `buf` 仍有残余字节，经 `PrependedIo::wrap` 无损交接给后续保活循环。
pub async fn server_handshake_dispatch<F>(
    mut ctrl: BoxedIo,
    transport: TunnelTransport,
    leaf_cert_der: Option<&[u8]>,
    lookup: F,
) -> Result<(PeerHello, BoxedIo, bool)>
where
    F: FnOnce(&PeerHello) -> Option<PeerAuthLookup>,
{
    tokio::time::timeout(PEER_HANDSHAKE_TIMEOUT, async {
        let mut buf = BytesMut::with_capacity(1024);
        let (ty, payload) = frame::read_frame(&mut ctrl, &mut buf).await?;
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
            let _ = frame::write_frame(
                &mut ctrl,
                FrameType::PEER_AUTH_ACK,
                &serde_json::to_vec(&ack)?,
            )
            .await;
            let _ = ctrl.flush().await;
            bail!("unsupported peer protocol version {}", hello.version);
        }

        let found = if hello.client_id.trim().is_empty()
            || (hello.mode == PeerLinkMode::Reverse && hello.node_id == 0)
        {
            None
        } else {
            lookup(&hello).filter(|b| match &b.expected_client_id {
                Some(exp) => !exp.is_empty() && ct_eq(hello.client_id.as_bytes(), exp.as_bytes()),
                None => true,
            })
        };

        let nonce = gen_challenge_nonce();
        let ch = PeerChallenge {
            nonce: nonce.clone(),
        };
        frame::write_frame(
            &mut ctrl,
            FrameType::PEER_CHALLENGE,
            &serde_json::to_vec(&ch)?,
        )
        .await?;
        ctrl.flush().await?;

        let (ty, payload) = frame::read_frame(&mut ctrl, &mut buf).await?;
        if ty != FrameType::PEER_AUTH {
            bail!("expected PEER_AUTH, got {ty:?}");
        }
        let auth: PeerAuth = serde_json::from_slice(&payload)?;

        let matched_secret: Option<(String, bool)> = match found {
            Some(b) => {
                let expect_cur = match hello.mode {
                    PeerLinkMode::Forward => peer_hmac_hex(&b.auth_secret, hello.tunnel_id, &nonce),
                    PeerLinkMode::Reverse => peer_reverse_hmac_hex(
                        &b.auth_secret,
                        hello.tunnel_id,
                        hello.node_id,
                        &nonce,
                    ),
                };
                if !b.auth_secret.is_empty() && ct_eq(auth.auth.as_bytes(), expect_cur.as_bytes()) {
                    Some((b.auth_secret, true))
                } else if !b.auth_secret_old.is_empty() {
                    let expect_old = match hello.mode {
                        PeerLinkMode::Forward => {
                            peer_hmac_hex(&b.auth_secret_old, hello.tunnel_id, &nonce)
                        }
                        PeerLinkMode::Reverse => peer_reverse_hmac_hex(
                            &b.auth_secret_old,
                            hello.tunnel_id,
                            hello.node_id,
                            &nonce,
                        ),
                    };
                    if ct_eq(auth.auth.as_bytes(), expect_old.as_bytes()) {
                        Some((b.auth_secret_old, false))
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            None => {
                // 哑 HMAC + 常量时间比对，消除未命中与错密钥分支的微秒级时序差
                let dummy = match hello.mode {
                    PeerLinkMode::Forward => {
                        peer_hmac_hex(DUMMY_TIMING_SECRET, hello.tunnel_id, &nonce)
                    }
                    PeerLinkMode::Reverse => peer_reverse_hmac_hex(
                        DUMMY_TIMING_SECRET,
                        hello.tunnel_id,
                        hello.node_id,
                        &nonce,
                    ),
                };
                let _ = ct_eq(auth.auth.as_bytes(), dummy.as_bytes());
                None
            }
        };

        let Some((matched, used_current)) = matched_secret else {
            let ack = PeerAuthAck {
                ok: false,
                error_code: Some("AUTH_FAILED".into()),
                heartbeat_interval_s: 15,
            };
            let _ = frame::write_frame(
                &mut ctrl,
                FrameType::PEER_AUTH_ACK,
                &serde_json::to_vec(&ack)?,
            )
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
        frame::write_frame(
            &mut ctrl,
            FrameType::PEER_AUTH_ACK,
            &serde_json::to_vec(&ack)?,
        )
        .await?;

        if transport.is_encrypted() {
            let der = leaf_cert_der
                .ok_or_else(|| anyhow!("missing local leaf_cert_der for encrypted listener"))?;
            let aead_nonce = random_nonce().ok_or_else(|| anyhow!("CSPRNG unavailable"))?;
            let sealed = match hello.mode {
                PeerLinkMode::Forward => {
                    seal_peer_cert(matched.as_bytes(), hello.tunnel_id, &nonce, aead_nonce, der)
                }
                PeerLinkMode::Reverse => seal_reverse_peer_cert(
                    matched.as_bytes(),
                    hello.tunnel_id,
                    hello.node_id,
                    &nonce,
                    aead_nonce,
                    der,
                ),
            }
            .ok_or_else(|| anyhow!("seal_peer_cert failed"))?;
            let pc = PeerCert {
                nonce_b64: base64::engine::general_purpose::STANDARD.encode(sealed.nonce),
                cert_der_b64: base64::engine::general_purpose::STANDARD.encode(sealed.ciphertext),
            };
            frame::write_frame(&mut ctrl, FrameType::PEER_CERT, &serde_json::to_vec(&pc)?).await?;
        }
        ctrl.flush().await?;
        let ctrl_out: BoxedIo = if buf.is_empty() {
            ctrl
        } else {
            PrependedIo::wrap(ctrl, buf.to_vec())
        };
        Ok((hello, ctrl_out, used_current))
    })
    .await
    .map_err(|_| anyhow!("peer server handshake timeout"))?
}

/// 下游侧在刚 accept 的 0 号控制流上执行单隧道正向认证、双密钥匹配与 `PEER_CERT` 下发（供单测复用）。
#[cfg(test)]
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

/// 带即时 1-RTT 探测队列的 0 号控制流唯一写者保活循环（供正向载体与反向载体共用，零并发写者撕帧）。
///
/// - `carrier_dead`：载体已标记退役（如 `retire_gracefully` 排空期）时，仍可继续监控控制流活性，
///   但绝不再向共享 `ewma_rtt_us` / `last_pong_ms` 回写过期延迟。
/// - `rtt_lock`：与 `PeerSlot` 共享的叶级同步锁（永不跨 `.await`），串行化 PONG 更新与失活清零。
#[allow(clippy::too_many_arguments)]
pub async fn run_client_keepalive_with_probe(
    mut ctrl: BoxedIo,
    heartbeat_s: u32,
    ewma_rtt_us: Arc<AtomicU64>,
    last_pong_ms: Arc<AtomicU64>,
    mut probe_rx: Option<mpsc::Receiver<oneshot::Sender<Result<u64, String>>>>,
    carrier_dead: Option<Arc<std::sync::atomic::AtomicBool>>,
    rtt_lock: Option<Arc<std::sync::Mutex<usize>>>,
    cancel: CancellationToken,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(heartbeat_s.max(1) as u64));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut buf = BytesMut::with_capacity(256);
    let mut last_pong = Instant::now();
    if !carrier_dead
        .as_ref()
        .is_some_and(|d| d.load(Ordering::Acquire))
    {
        last_pong_ms.store(now_ms().max(0) as u64, Ordering::Relaxed);
    }

    #[allow(clippy::too_many_arguments)]
    async fn do_ping_once(
        ctrl: &mut BoxedIo,
        buf: &mut BytesMut,
        ewma_rtt_us: &Arc<AtomicU64>,
        last_pong_ms: &Arc<AtomicU64>,
        last_pong: &mut Instant,
        carrier_dead: Option<&Arc<std::sync::atomic::AtomicBool>>,
        rtt_lock: Option<&Arc<std::sync::Mutex<usize>>>,
        cancel: &CancellationToken,
    ) -> Result<u64, String> {
        let sent_at = Instant::now();
        let ping = PeerPing { ts_ms: now_ms() };
        let payload = serde_json::to_vec(&ping).map_err(|e| format!("encode ping failed: {e}"))?;
        if !write_and_flush_bounded(ctrl, FrameType::PEER_PING, &payload, cancel).await {
            return Err("peer ping write timeout or closed".into());
        }
        let read_res = tokio::select! {
            _ = cancel.cancelled() => return Err("cancelled".into()),
            r = tokio::time::timeout(
                PEER_KEEPALIVE_IO_TIMEOUT,
                frame::read_frame(ctrl, buf),
            ) => r,
        };
        match read_res {
            Ok(Ok((FrameType::PEER_PONG, _))) => {
                *last_pong = Instant::now();
                let elapsed = sent_at.elapsed();
                let sample_us = elapsed.as_micros().max(1) as u64;
                {
                    let _g = rtt_lock.map(|l| l.lock().unwrap());
                    if cancel.is_cancelled() {
                        return Err("cancelled".into());
                    }
                    if !carrier_dead.is_some_and(|d| d.load(Ordering::Acquire)) {
                        last_pong_ms.store(now_ms().max(0) as u64, Ordering::Relaxed);
                        let prev = ewma_rtt_us.load(Ordering::Acquire);
                        let next = if prev == 0 {
                            sample_us
                        } else {
                            (prev * 3 + sample_us) / 4
                        };
                        ewma_rtt_us.store(next.max(1), Ordering::Release);
                    }
                }
                Ok(elapsed.as_millis() as u64)
            }
            Ok(Ok((other, _))) => Err(format!("expected PEER_PONG, got {other:?}")),
            Ok(Err(e)) => Err(format!("peer pong read error: {e}")),
            Err(_) => Err("peer pong timeout".into()),
        }
    }

    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            req = async {
                match probe_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let Some(resp_tx) = req else {
                    probe_rx = None;
                    continue;
                };
                if resp_tx.is_closed() {
                    continue;
                }
                match do_ping_once(&mut ctrl, &mut buf, &ewma_rtt_us, &last_pong_ms, &mut last_pong, carrier_dead.as_ref(), rtt_lock.as_ref(), &cancel).await {
                    Ok(rtt_ms) => {
                        let _ = resp_tx.send(Ok(rtt_ms));
                    }
                    Err(e) => {
                        let _ = resp_tx.send(Err(e));
                        return;
                    }
                }
            }
            _ = interval.tick() => {
                if last_pong.elapsed() > PEER_HEARTBEAT_DEAD {
                    return;
                }
                if do_ping_once(&mut ctrl, &mut buf, &ewma_rtt_us, &last_pong_ms, &mut last_pong, carrier_dead.as_ref(), rtt_lock.as_ref(), &cancel).await.is_err() {
                    return;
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

    #[tokio::test]
    async fn reverse_handshake_mitm_enum_rejection_and_coalesced_ping_probe() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let sec = "e".repeat(64);
        let old = "f".repeat(64);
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
        let s_old = old.clone();
        let s_der = leaf_der.clone();
        let (probe_tx_out, mut probe_rx_out) = mpsc::channel(1);
        let cancel_srv = CancellationToken::new();
        let cancel_srv_bg = cancel_srv.clone();
        tokio::spawn(async move {
            while let Ok(inc) = listener.accept().await {
                let s_sec = s_sec.clone();
                let s_old = s_old.clone();
                let s_der = s_der.clone();
                let probe_tx_out = probe_tx_out.clone();
                let cancel = cancel_srv_bg.clone();
                tokio::spawn(async move {
                    let mut guard = MuxShutdownGuard::new(inc.mux.clone());
                    let Ok(ctrl) = inc.mux.accept().await else {
                        return;
                    };
                    let res = server_handshake_dispatch(
                        ctrl,
                        TunnelTransport::Tls,
                        Some(&s_der),
                        |hello| {
                            if hello.tunnel_id == 99
                                && hello.mode == PeerLinkMode::Reverse
                                && hello.node_id == 101
                            {
                                Some(PeerAuthLookup {
                                    auth_secret: s_sec.clone(),
                                    auth_secret_old: s_old.clone(),
                                    expected_client_id: Some("exit-nat".into()),
                                })
                            } else {
                                None
                            }
                        },
                    )
                    .await;
                    let Ok((_hello, ctrl, _used_cur)) = res else {
                        return;
                    };
                    guard.disarm();
                    // 反向模式：监听方立刻启动 run_client_keepalive_with_probe（t=0 首拍立刻发 PEER_PING）
                    let (ptx, prx) = mpsc::channel(4);
                    let _ = probe_tx_out.try_send(ptx);
                    let rtt = Arc::new(AtomicU64::new(0));
                    let lp = Arc::new(AtomicU64::new(0));
                    run_client_keepalive_with_probe(
                        ctrl,
                        15,
                        rtt,
                        lp,
                        Some(prx),
                        None,
                        None,
                        cancel,
                    )
                    .await;
                    inc.mux.shutdown_all();
                });
            }
        });

        let dial_reverse = |tid: u64, cid: &str, nid: u64, secret: &str| {
            let cid = cid.to_string();
            let secret = secret.to_string();
            async move {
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
                let mux = rh_transport::connect(&cli_cfg).await?;
                let mut guard = MuxShutdownGuard::new(mux.clone());
                let (ctrl, _hb) = client_handshake_with_mode(
                    &mux,
                    tid,
                    &cid,
                    0,
                    PeerLinkMode::Reverse,
                    nid,
                    TunnelTransport::Tls,
                    &secret,
                    Some(&sink),
                )
                .await?;
                guard.disarm();
                Ok::<(Arc<Multiplexer>, BoxedIo), anyhow::Error>((mux, ctrl))
            }
        };

        // 1. 未知 tunnel_id、错 client_id、空 client_id 均走统一 AUTH_FAILED 拒连（不暴露 TUNNEL_MISMATCH）
        let err_unknown = dial_reverse(888, "exit-nat", 101, &sec)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err_unknown.contains("AUTH_FAILED"), "got: {err_unknown}");
        let err_bad_cid = dial_reverse(99, "wrong-client", 101, &sec)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err_bad_cid.contains("AUTH_FAILED"), "got: {err_bad_cid}");
        let err_empty_cid = dial_reverse(99, "", 101, &sec)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(
            err_empty_cid.contains("AUTH_FAILED"),
            "got: {err_empty_cid}"
        );

        // 2. 正确反向握手（含旧密钥过渡窗）+ 粘包首拍 PEER_PING 保真 + probe_tx 实测 1-RTT
        let (mux, ctrl) = dial_reverse(99, "exit-nat", 101, &old)
            .await
            .expect("reverse handshake with rotation old secret must succeed");
        let cancel_cli = CancellationToken::new();
        let cancel_cli_bg = cancel_cli.clone();
        tokio::spawn(async move {
            run_server_keepalive(ctrl, cancel_cli_bg).await;
        });

        let ptx = tokio::time::timeout(Duration::from_secs(3), probe_rx_out.recv())
            .await
            .unwrap()
            .unwrap();
        let (rtx, rrx) = oneshot::channel();
        ptx.send(rtx).await.unwrap();
        let rtt_ms = tokio::time::timeout(Duration::from_secs(3), rrx)
            .await
            .unwrap()
            .unwrap()
            .expect("reverse live 1-RTT probe must succeed");
        assert!(rtt_ms < 2000);

        cancel_cli.cancel();
        cancel_srv.cancel();
        mux.shutdown_all();

        // 3. 反向 MITM：篡改下发叶子证书 DER 必须被客户端硬拒
        let (cert_pem2, key_pem2) = rh_transport::tls::generate_self_signed().unwrap();
        let mut tampered_der = rh_transport::tls::leaf_der_pem(&cert_pem2).unwrap();
        tampered_der[0] ^= 0xFF;
        let srv_cfg2 = ServerTransportConfig {
            protocol: rh_transport::Protocol::Tls,
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            multiplex: true,
            tls: TlsServerOptions {
                cert_pem: Some(cert_pem2),
                key_pem: Some(key_pem2),
                persist_prefix: None,
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
        };
        let mut ln2 =
            rh_transport::listen(&srv_cfg2, Arc::new(std::sync::atomic::AtomicUsize::new(16)))
                .await
                .unwrap();
        let addr2 = ln2.local_addr;
        let sec2 = sec.clone();
        tokio::spawn(async move {
            if let Ok(inc) = ln2.accept().await {
                if let Ok(ctrl) = inc.mux.accept().await {
                    if let Ok((_hello, mut ctrl, _)) = server_handshake_dispatch(
                        ctrl,
                        TunnelTransport::Tls,
                        Some(&tampered_der),
                        |_| {
                            Some(PeerAuthLookup {
                                auth_secret: sec2.clone(),
                                auth_secret_old: String::new(),
                                expected_client_id: Some("exit-nat".into()),
                            })
                        },
                    )
                    .await
                    {
                        // 等待对端读完 PEER_CERT 并主动断链，避免抢先 shutdown_all 掩盖 MITM 校验错误
                        let mut drain = [0u8; 1];
                        let _ = tokio::time::timeout(
                            Duration::from_secs(2),
                            tokio::io::AsyncReadExt::read(&mut ctrl, &mut drain),
                        )
                        .await;
                    }
                }
                inc.mux.shutdown_all();
            }
        });
        let sink2 = Arc::new(OnceLock::new());
        let cli_cfg2 = ClientTransportConfig {
            protocol: rh_transport::Protocol::Tls,
            server_addr: addr2,
            multiplex: true,
            tls: TlsClientOptions {
                secret_verified: true,
                server_name: Some("localhost".into()),
                ..Default::default()
            },
            alpn: vec![rh_transport::DEFAULT_ALPN.to_string()],
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: Some(sink2.clone()),
            ..Default::default()
        };
        let mux2 = rh_transport::connect(&cli_cfg2).await.unwrap();
        let mitm_err = client_handshake_with_mode(
            &mux2,
            99,
            "exit-nat",
            0,
            PeerLinkMode::Reverse,
            101,
            TunnelTransport::Tls,
            &sec,
            Some(&sink2),
        )
        .await
        .err()
        .expect("tampered reverse PEER_CERT must be rejected");
        assert!(
            mitm_err.to_string().contains("mismatch"),
            "expected MITM mismatch error, got: {mitm_err}"
        );
        mux2.shutdown_all();
    }
}
