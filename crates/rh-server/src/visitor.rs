//! visitor 中继:stcp/sudp 访问端在服务端的中继配对与 xtcp 协调入口。
//!
//! 配对模型:服务端为一次访问在两侧各签发一条数据通道
//! (visitor 侧 VisitorRelay / 代理侧 RelayProxy),到达后:
//! - TCP:代理侧写 START_FORWARD(自包含目标)后裸流,visitor 侧写
//!   START_VISITOR_RELAY 后裸流,服务端 splice 两条流;
//! - UDP(SUDP):两侧均为 UDP_PACKET 帧通道,帧对帧转发;
//! - XTCP:先打洞协调,失败回退以上中继。

use crate::session::{RequestPurpose, Session};
use crate::state::AppState;
use crate::state::VisitorResolution;
use rh_protocol::message::{ChannelEntity, StartForward, StartVisitorRelay, UserConnect};
use rh_protocol::{forward_flags, FrameType, ProxyKind, ProxySpec, VisitorSpec};
use rh_transport::BoxedIo;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

/// USER_CONNECT:visitor 本地新连接(stcp/xtcp TCP;sudp 首包触发)。
pub async fn on_user_connect(state: &Arc<AppState>, sess: &Arc<Session>, u: UserConnect) {
    // C1:解析结果按 (client_id, config_revision) 缓存。
    //
    // 修前每条用户连接两次全表 DB 读 + 全量 JSON 反序列化,并且内联在
    // **控制读循环**里(visitor 连接建立速率一高就把控制面拖住)。配置只在
    // revision 变化时更新,缓存命中即为最新。
    let cache_key = (sess.client_id.clone(), u.visitor_id);
    // R2:双 gen 复核 —— 访问器属主与目标客户端任一配置变更都失效。
    // ★必须先结束 `visitor_cache.get()` 返回的 `DashMap` 分片读锁守卫,
    // 再进入 miss 分支做 SQLite `.await` 与 `visitor_cache.insert()`。
    // 若直接写成 `match state.visitor_cache.get(&cache_key) { Some(c) if ... => ..., _ => { ... insert(...) } }`,
    // Rust 会把 `Option<Ref>` 保持到整个 `match` 结束,在缓存条目存在但
    // `target_gen` 过期时(跨客户端 STCP 典型场景)带着读锁对同一分片申请
    // 写锁,必然触发同线程自锁,进而卡死全部 Tokio worker 与 SIGTERM 退出。
    let cached = state.visitor_cache.get(&cache_key).and_then(|c| {
        if c.gen == state.cfg_gen(&sess.client_id)
            && c.target_gen == state.cfg_gen(&c.target_client)
        {
            Some(c.clone())
        } else {
            None
        }
    });
    let resolve = match cached {
        Some(c) => c,
        None => {
            // R4:seqlock 校验半边 —— 先捕获 gen,DB 读之后再复核;期间
            // 任何 bump_cfg_gen(属主或目标客户端)都令本次放弃入缓存
            //(结果照常返回,只是不缓存)。修前 gen 在 DB 读之后才读,
            // 「读完旧数据 → 管理 bump → 读到新 gen」的交错会把旧数据
            // 钉死在新 gen 上,直到下一次 bump 才自愈。
            let gen0_owner = state.cfg_gen(&sess.client_id);
            let visitors = state
                .db
                .list_visitors(Some(&sess.client_id))
                .await
                .unwrap_or_default();
            let Some((_vid, _v_client, v_target_client, vspec)) = visitors
                .into_iter()
                .find(|(id, _, _, s)| *id as u64 == u.visitor_id && s.enabled)
            else {
                return;
            };
            // R5:目标侧同样先捕获 gen(pspec 属目标客户端;R4 只做了
            // 属主半边 —— 「读 pspec(旧)→ 目标 bump → 读 gen_target(新)」
            // 仍可把旧 pspec 钉进新 gen)
            let gen0_target = state.cfg_gen(&v_target_client);
            let proxies = state
                .db
                .list_proxies(Some(&v_target_client))
                .await
                .unwrap_or_default();
            let Some((_pid, _pcid, pspec)) = proxies
                .into_iter()
                .find(|(_, _, s)| s.name == vspec.target_proxy_name && s.enabled)
            else {
                warn!(visitor = vspec.name, "target proxy not found/enabled");
                return;
            };
            let gen_owner = state.cfg_gen(&sess.client_id);
            let gen_target = state.cfg_gen(&v_target_client);
            let entry = Arc::new(VisitorResolution {
                gen: gen_owner,
                target_gen: gen_target,
                visitor_id: vspec.id,
                target_client: v_target_client,
                vspec,
                pspec,
            });
            if gen_owner == gen0_owner && gen_target == gen0_target {
                state.visitor_cache.insert(cache_key.clone(), entry.clone());
            }
            entry
        }
    };
    // 键已含 visitor_id,这里的复核退化为"配置是否仍启用"的兜底。
    if resolve.visitor_id != u.visitor_id || !resolve.vspec.enabled || !resolve.pspec.enabled {
        return;
    }
    // R1(第 1 轮扫描):Arc 借用即可,修前每连接三次深克隆(vspec/pspec/
    // target_client)——secret_ok/relay_* 全部按引用使用。pspec 在 xtcp/relay
    // 分支也只需引用;relay_tcp 内部的 spawn 深克隆另修(传 proxy_id)。
    let vspec = &resolve.vspec;
    let pspec = &resolve.pspec;
    let v_target_client = &resolve.target_client;
    if !secret_ok(pspec, vspec) {
        return;
    }
    let Some(target_sess) = state.sessions.get(v_target_client) else {
        warn!(visitor = vspec.name, target = %v_target_client, "target client offline");
        return;
    };

    if u.udp {
        relay_udp(state, sess, vspec, pspec, &target_sess).await;
        return;
    }
    if vspec.kind == rh_protocol::VisitorKind::Xtcp {
        // 同一 user_conn_id 的重发 UserConnect = 客户端打洞失败的回退信号:
        // 首次尝试打洞;重发直接走服务端中继。
        let already = state
            .nathole
            .mark_attempted(&sess.session_id, u.user_conn_id)
            .await;
        tracing::info!(
            visitor = vspec.name,
            conn = u.user_conn_id,
            reissue = already,
            "xtcp user connect: punch or relay"
        );
        if !already {
            let fallback =
                crate::nathole::start(state, sess, vspec, pspec, &target_sess, u.user_conn_id)
                    .await;
            if !fallback {
                return; // 打洞协调已发起
            }
        }
    }
    tracing::info!(
        visitor = vspec.name,
        conn = u.user_conn_id,
        "visitor relay established"
    );
    relay_tcp(state, sess, vspec, pspec, &target_sess, u.user_conn_id).await;
}

/// 密钥校验。访问授权由访问器记录本身保证(仅管理员可建,记录绑定客户端与
/// 目标规则,协议无客户端上行注册通道),不再比对规则侧客户端白名单。
fn secret_ok(pspec: &ProxySpec, vspec: &rh_protocol::VisitorSpec) -> bool {
    let Some(secret_cfg) = pspec.secret_cfg() else {
        return false;
    };
    // 密钥单一事实源在规则侧:访问器密钥留空 = 继承目标规则当前密钥
    // (访问器记录仅管理员可建,选了规则即视为授权,无需重复录入同一凭据;
    // 规则轮换密钥也不会留下过期副本)。非空仍比对,兼容两侧显式双写的旧部署。
    if !secret_cfg.secret_key.is_empty()
        && !vspec.secret_key.is_empty()
        && secret_cfg.secret_key != vspec.secret_key
    {
        warn!(visitor = vspec.name, "visitor secret mismatch");
        return false;
    }
    true
}

/// TCP 中继。
async fn relay_tcp(
    state: &Arc<AppState>,
    sess: &Arc<Session>,
    vspec: &VisitorSpec,
    pspec: &ProxySpec,
    target_sess: &Arc<Session>,
    user_conn_id: u64,
) {
    // 压缩必须两端一致(服务端裸 splice):任一侧未开启则整体不压缩
    let compress = vspec.use_compression && pspec.transport.use_compression;
    let Some((_visitor_rid, _proxy_rid, vr, pr)) = state
        .issue_relay_pair(
            sess,
            target_sess,
            ChannelEntity::Visitor {
                visitor_id: vspec.id,
                user_conn_id,
            },
            RequestPurpose::VisitorRelay {
                visitor_id: vspec.id,
                user_conn_id,
                compress,
            },
            ChannelEntity::Proxy { proxy_id: pspec.id },
            RequestPurpose::RelayProxy {
                proxy_id: pspec.id,
                compress,
            },
        )
        .await
    else {
        return;
    };
    let st = state.clone();
    let pid = pspec.id; // R1:spawn 只需 id,修前深克隆整个 ProxySpec
    let vid_sess = sess.session_id.clone();
    let pid_sess = target_sess.session_id.clone();
    tokio::spawn(async move {
        // 通道签发后 ≤15s 内必须两侧都到达;超时清理配对槽位,防任务与表项泄漏。
        // R1:两侧并发等待(互不依赖;修前串行,失败路径最坏 2×15s)。
        let (vr_res, pr_res) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(15), vr),
            tokio::time::timeout(Duration::from_secs(15), pr)
        );
        let (visitor_stream, proxy_stream) = match (vr_res, pr_res) {
            (Ok(Ok(v)), Ok(Ok(p))) => (v, p),
            _ => {
                cleanup_pair(&st, &vid_sess, _visitor_rid, &pid_sess, _proxy_rid).await;
                return;
            }
        };
        splice_relay(st, pid, proxy_stream, visitor_stream).await;
    });
}

/// 超时/失败路径:移除两条配对表登记(deliver_pair 只处理"抵达"路径)。
async fn cleanup_pair(
    state: &Arc<AppState>,
    vid_sess: &str,
    visitor_rid: u64,
    pid_sess: &str,
    proxy_rid: u64,
) {
    let mut pairs = state.relay_pairs.lock().await;
    pairs.remove(&(vid_sess.to_string(), visitor_rid));
    pairs.remove(&(pid_sess.to_string(), proxy_rid));
}

/// SUDP 帧中继(两侧常驻通道)。
async fn relay_udp(
    state: &Arc<AppState>,
    sess: &Arc<Session>,
    vspec: &VisitorSpec,
    pspec: &ProxySpec,
    target_sess: &Arc<Session>,
) {
    // 已有常驻中继则复用(每 visitor 一条)。
    // 先占位后签发:登记与检查之间不得隔 await,否则并发首包可建出第二条
    {
        let mut relays = state.udp_relays.lock().await;
        if relays.contains(&vspec.id) {
            return;
        }
        relays.insert(vspec.id);
    }
    // 压缩两端一致(同 relay_tcp)
    let compress = vspec.use_compression && pspec.transport.use_compression;
    let Some((visitor_rid, proxy_rid, vr, pr)) = state
        .issue_relay_pair(
            sess,
            target_sess,
            ChannelEntity::Visitor {
                visitor_id: vspec.id,
                user_conn_id: 0,
            },
            RequestPurpose::VisitorRelay {
                visitor_id: vspec.id,
                user_conn_id: 0,
                compress,
            },
            ChannelEntity::Proxy { proxy_id: pspec.id },
            RequestPurpose::RelayProxy {
                proxy_id: pspec.id,
                compress,
            },
        )
        .await
    else {
        state.udp_relays.lock().await.remove(&vspec.id);
        return;
    };
    let st = state.clone();
    let vid = vspec.id;
    let vid_sess = sess.session_id.clone();
    let pid_sess = target_sess.session_id.clone();
    let prt = state.proxies.get(pspec.id);
    tokio::spawn(async move {
        // 通道签发后 ≤15s 内必须到达;否则清理 udp_relays 与 relay_pairs 槽位避免泄漏。
        // R1:两侧并发等待(修前串行,失败路径最坏 2×15s)。
        let (pr_res, vr_res) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(15), pr),
            tokio::time::timeout(Duration::from_secs(15), vr)
        );
        let (a, b) = match (pr_res, vr_res) {
            (Ok(Ok(x)), Ok(Ok(y))) => (x, y),
            _ => {
                cleanup_pair(&st, &vid_sess, visitor_rid, &pid_sess, proxy_rid).await;
                st.udp_relays.lock().await.remove(&vid);
                return;
            }
        };
        // 计量归因到目标代理(visitor 流量按目标归属,design-parity 决策 3)
        let _conn_guard = match crate::data::try_open_user_conn(&st, prt.as_ref()) {
            Some(g) => g,
            None => {
                st.udp_relays.lock().await.remove(&vid);
                return;
            }
        };
        // S3c:sudp 接线,与 splice_relay(S3b)同式:user 位=b(visitor 侧
        // 计量流)、channel 位=a(代理侧通道,剥 QuotaIo 后偷 halves)。
        // prt 为 None(proxy 已删)保持现状回落 copy。
        let b = crate::data::CountedUserIo::user(b, &st, prt.clone());
        if let Some(rt) = prt {
            crate::data::relay_user_channel(&st, &rt, b, a).await;
        } else {
            let _ =
                crate::data::copy_bidirectional_bounded(Box::new(b) as rh_transport::BoxedIo, a)
                    .await;
        }
        st.udp_relays.lock().await.remove(&vid);
    });
}

/// visitor 侧通道抵达(route_data_stream 调用):
/// TCP 写 START_VISITOR_RELAY(最后一帧)→ 交付配对;UDP(user_conn_id=0)直接交付。
/// compress 来自签发时的两端一致性决策(purpose 携带,免再查库)。
pub async fn on_visitor_channel(
    state: &Arc<AppState>,
    session_id: &str,
    request_id: u64,
    visitor_id: u64,
    user_conn_id: u64,
    compress: bool,
    mut stream: BoxedIo,
) {
    if user_conn_id != 0 {
        let mut flags = 0u8;
        if compress {
            flags |= forward_flags::COMPRESSED;
        }
        let relay = StartVisitorRelay {
            visitor_id,
            user_conn_id,
            flags,
        };
        let payload = serde_json::to_vec(&relay).unwrap();
        if rh_protocol::write_frame(&mut stream, FrameType::START_VISITOR_RELAY, &payload)
            .await
            .is_err()
        {
            return;
        }
    }
    deliver_pair(state, session_id, request_id, stream).await;
}

/// 代理侧中继通道抵达:TCP 写 START_FORWARD 后交付;UDP 直接交付。
pub async fn on_relay_proxy_channel(
    state: &Arc<AppState>,
    session_id: &str,
    request_id: u64,
    proxy_id: u64,
    src_hint: &str,
    compress: bool,
    mut stream: BoxedIo,
) {
    let Some(rt) = state.proxies.get(proxy_id) else {
        warn!(proxy_id, "relay proxy channel: proxy runtime missing");
        return;
    };
    // R1:锁内只取 START_FORWARD 需要的 6 个字段,修前 `spec.clone()`
    // 深克隆整个 ProxySpec(每条被中继的连接一次)。
    let fwd = {
        let spec = rt.spec.read().await;
        if spec.kind == ProxyKind::Sudp {
            // UDP 语义:无指派帧,直接交付(客户端按 UDP 通道处理)
            drop(spec);
            deliver_pair(state, session_id, request_id, stream).await;
            return;
        }
        let mut flags = 0u8;
        if compress {
            flags |= forward_flags::COMPRESSED;
        }
        StartForward {
            proxy_id: spec.id,
            user_src: src_hint.to_string(),
            target_host: spec.target_host.clone(),
            target_port: spec.target_port,
            flags,
            proxy_proto: conv_proxy_proto(spec.transport.proxy_proto),
            proxy_name: spec.name.clone(),
            xtcp_auth: String::new(),
        }
    };
    let payload = serde_json::to_vec(&fwd).unwrap();
    if rh_protocol::write_frame(&mut stream, FrameType::START_FORWARD, &payload)
        .await
        .is_err()
    {
        warn!(proxy_id, "relay proxy channel: start forward write failed");
        return;
    }
    tracing::debug!(proxy_id, request_id, "relay proxy channel assigned");
    deliver_pair(state, session_id, request_id, stream).await;
}

async fn deliver_pair(state: &Arc<AppState>, session_id: &str, request_id: u64, stream: BoxedIo) {
    let slot = state
        .relay_pairs
        .lock()
        .await
        .remove(&(session_id.to_string(), request_id));
    if let Some(tx) = slot {
        let _ = tx.send(stream);
    } else {
        warn!(
            session_id,
            request_id, "relay pair slot missing (expired or collision)"
        );
    }
}

/// 中继拼管(TCP):裸双向搬运。指派帧(START_FORWARD/START_VISITOR_RELAY)
/// 已在两侧通道抵达时写入并带压缩 flags,压缩由两端客户端各自完成。
async fn splice_relay(
    state: Arc<AppState>,
    proxy_id: u64,
    proxy_stream: BoxedIo,
    visitor_stream: BoxedIo,
) {
    // 计量取 visitor 侧(用户口径),归因到目标代理(design-parity 决策 3)
    let rt = state.proxies.get(proxy_id);
    let _conn_guard = match crate::data::try_open_user_conn(&state, rt.as_ref()) {
        Some(g) => g,
        None => return, // F2 配额超限:中继不建立
    };
    // S3b:stcp 接线 —— 计量流 b 必须在 user 位(mux_relay 的 a 侧,读计
    // in/写计 out 与 CountedUserIo::user 语义不变)、proxy_stream 在
    // channel 位(剥 QuotaIo 后偷 RhMuxStream halves)。参数位相对现状
    // copy_bidirectional_bounded(proxy, b) 互换是设计要求:现状 proxy 在
    // user 位、计量流在 channel 位;两向泵语义逐向一致(现状 up=proxy读→
    // b写、down=b读→proxy写 = chunk 泵 b_read(proxy读)→a写 / a读(b读)
    // →b_write(proxy写))。快路径需要 rt 的 rule_cancel/bucket/归因,
    // None=proxy 已删,保持现状回落 copy。
    let b = crate::data::CountedUserIo::user(visitor_stream, &state, rt.clone());
    if let Some(rt) = rt {
        crate::data::relay_user_channel(&state, &rt, b, proxy_stream).await;
    } else {
        // user 位传 CountedUserIo(b)、channel 位传 QuotaIo(proxy_stream),
        // 与 copy_bidirectional_bounded(user, channel) 对齐,使两侧都能剥壳并走无锁拆半。
        let _ = crate::data::copy_bidirectional_bounded(
            Box::new(b) as rh_transport::BoxedIo,
            proxy_stream,
        )
        .await;
    }
}

fn conv_proxy_proto(v: rh_protocol::ProxyProtoVersion) -> rh_protocol::message::ProxyProto {
    match v {
        rh_protocol::ProxyProtoVersion::None => rh_protocol::message::ProxyProto::None,
        rh_protocol::ProxyProtoVersion::V1 => rh_protocol::message::ProxyProto::V1,
        rh_protocol::ProxyProtoVersion::V2 => rh_protocol::message::ProxyProto::V2,
    }
}

#[cfg(test)]
mod tests {
    //! S3b 接线点直驱:splice_relay 是 stcp 中继的唯一拼管入口(relay_tcp
    //! spawn 内调用),sudp 点(relay_udp spawn 内)依赖 issue_relay_pair
    //! 签发链不可单测,由本测试 + data.rs relay_user_channel 入口直测的
    //! 同构覆盖 + 编译期位次护栏覆盖(盲区如实声明)。
    use super::*;

    async fn state() -> Arc<AppState> {
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        Arc::new(AppState::new(crate::config::ServerConfig::default(), db))
    }

    fn tcp_spec() -> ProxySpec {
        serde_json::from_value(serde_json::json!({
            "name": "visitor-splice",
            "kind": "stcp",
            "client_id": "cid",
            "bind_ip": "127.0.0.1",
            "bind_port": 0,
            "target_host": "127.0.0.1",
            "target_port": 9,
        }))
        .unwrap()
    }

    fn relay_path_count(state: &Arc<AppState>, path: &str) -> u64 {
        state
            .metrics
            .relay_path_total
            .with_label_values(&[path])
            .get()
    }

    fn pseudo_random(n: usize, seed: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(n);
        let mut x = seed | 1;
        for _ in 0..n {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push((x >> 24) as u8);
        }
        out
    }

    /// proxy_stream 形态:QuotaIo 包 yamux server accept 流(route_data_stream
    /// 包装链复刻);测试持 client open 侧作对端。visitor_stream 为独立 duplex。
    /// 注意 open_stream/accept 已返回 BoxedIo,不得再 Box::new(会得到
    /// Box<Box<dyn Io>>,is_mux_stream 必 miss → 静默回落 copy)。
    async fn proxy_channel_pair() -> (BoxedIo, BoxedIo) {
        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = rh_transport::wrap_stream_as_server(Box::new(b), true, 64);
        let client = rh_transport::wrap_stream_as_client(Box::new(a), true, 64);
        let c = client.open_stream().await.unwrap();
        let s = server.accept().await.unwrap();
        (s, c)
    }

    /// 接线点直驱:rt 已注册 → splice_relay → relay_user_channel 命中 chunk;
    /// 断言 chunk +1 与双向穿透(visitor→proxy / proxy→visitor)。
    #[tokio::test]
    async fn visitor_splice_relay_chunk_engages() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let state = state().await;
        let rt = Arc::new(crate::state::ProxyRuntime::new(
            4001,
            "cid".to_string(),
            tcp_spec(),
        ));
        state.proxies.runtimes.insert(4001, rt.clone());
        let chunk0 = relay_path_count(&state, "chunk");

        let (s, c) = proxy_channel_pair().await;
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        sess.data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let proxy_stream = crate::control::QuotaIo::new(s, sess);

        let (mut vp, vs) = tokio::io::duplex(256 * 1024);
        let st = state.clone();
        let mut relay = tokio::spawn(splice_relay(
            st,
            4001,
            proxy_stream,
            Box::new(vs) as BoxedIo,
        ));

        // up:visitor(vp)写 → relay user 读计 in → proxy 通道 → c 收
        let up = pseudo_random(64 * 1024 + 21, 0x0f0f_0f0f_0f0f_0f0f);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        vp.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "visitor→proxy 方向必须穿透");

        // down:c 写 → relay mux 读 → user 写计 out → vp 收
        let down = pseudo_random(64 * 1024 + 43, 0xf0f0_f0f0_f0f0_f0f0);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        vp.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "proxy→visitor 方向必须穿透");

        c_w.shutdown().await.unwrap();
        vp.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut relay)
            .await
            .expect("双向 EOF 后 splice_relay 必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0 + 1,
            "stcp 接线点必须命中 chunk(剥 QuotaIo 后偷 halves)"
        );
    }

    /// rt=None 分支(proxy 已删):保持现状回落 copy_bidirectional_bounded,
    /// 不计任何 relay_path(与修前一致),数据照常穿透。
    #[tokio::test]
    async fn visitor_splice_relay_proxy_missing_falls_back() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let state = state().await;
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let (s, c) = proxy_channel_pair().await;
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        // proxy 缺失形态:splice_relay 不再包 QuotaIo 也成立;保留包装以
        // 忠实复刻交付链(QuotaIo::Drop 在 copy 内随流释放)
        sess.data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let proxy_stream = crate::control::QuotaIo::new(s, sess);

        let (mut vp, vs) = tokio::io::duplex(256 * 1024);
        let st = state.clone();
        let mut relay = tokio::spawn(splice_relay(
            st,
            4999,
            proxy_stream,
            Box::new(vs) as BoxedIo,
        ));

        let up = pseudo_random(8192, 1);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        vp.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "proxy 缺失时数据仍必须穿透(现状回落)");

        let down = pseudo_random(8192, 2);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        vp.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "proxy 缺失时 down 方向仍必须穿透");

        c_w.shutdown().await.unwrap();
        vp.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut relay)
            .await
            .expect("proxy 缺失回落 copy 也必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0,
            "rt=None 不进快路径(现状)"
        );
        assert_eq!(
            relay_path_count(&state, "copy"),
            copy0,
            "rt=None 回落不计数(与修前 copy_bidirectional_bounded 一致)"
        );
    }

    /// S3b copy 反向:relay_mode=copy 时接线点必须回落 copy(检查点 4 的
    /// 「且有 copy 模式反向断言走 copy」半句;此前的 rt=None 用例不是 copy 档)。
    #[tokio::test]
    async fn visitor_splice_relay_copy_mode_falls_back() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let cfg = crate::config::ServerConfig {
            relay_mode: "copy".to_string(),
            ..crate::config::ServerConfig::default()
        };
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(cfg, db));
        let rt = Arc::new(crate::state::ProxyRuntime::new(
            4002,
            "cid".to_string(),
            tcp_spec(),
        ));
        state.proxies.runtimes.insert(4002, rt.clone());
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let (s, c) = proxy_channel_pair().await;
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        sess.data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let proxy_stream = crate::control::QuotaIo::new(s, sess);

        let (mut vp, vs) = tokio::io::duplex(256 * 1024);
        let st = state.clone();
        let mut relay = tokio::spawn(splice_relay(
            st,
            4002,
            proxy_stream,
            Box::new(vs) as BoxedIo,
        ));

        let up = pseudo_random(8192, 3);
        let (mut c_r, mut c_w) = tokio::io::split(c);
        vp.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_r.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "copy 模式 visitor→proxy 必须照常穿透");

        let down = pseudo_random(8192, 4);
        c_w.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        vp.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "copy 模式 proxy→visitor 必须照常穿透");

        c_w.shutdown().await.unwrap();
        vp.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut relay)
            .await
            .expect("copy 模式 splice_relay 必须收敛")
            .unwrap();

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0,
            "copy 模式接线点不得走 chunk(红线 1)"
        );
        assert_eq!(
            relay_path_count(&state, "copy"),
            copy0 + 1,
            "copy 模式接线点必须回落 copy"
        );
    }

    /// S3c 调用点直驱(sudp):真 relay_udp 入口(issue_relay_pair 签发 +
    /// deliver_pair 交付生产形态通道),驱动到接线点。锁三件事:
    /// ① 生产交付链(QuotaIo 包装 mux 流)必须命中 chunk——任何交付形态
    ///    漂移(多一层壳 → is_mux_stream miss)在此显红;
    /// ② 双向数据完整性;
    /// ③ 收敛(spawn 尾部 udp_relays 槽位回收)。
    /// 关于 a/b 取位(复审关注点)的如实结论:接线点直接互换
    /// relay_user_channel(&st,&rt,a,b) **编译不过**(b 已先包 CountedUserIo,
    /// a 是裸 BoxedIo,位次护栏 E0308 拦截——mutation 实测);而交付端
    /// (pr_res, vr_res) 处的互换虽可编译,但 SUDP 两侧均为无协议帧的
    /// 对称透传流(START_FORWARD 不经此路;计量归属同一 rt,双向字节
    /// 相同),数据面行为**构造上等价**——mutation 实测方向断言不红,
    /// 且不存在可观测差异可供断言,故不为它虚构用例。
    async fn sudp_call_site_case(relay_mode: &'static str) -> (u64, u64) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let cfg = crate::config::ServerConfig {
            relay_mode: relay_mode.to_string(),
            ..crate::config::ServerConfig::default()
        };
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        let state = Arc::new(AppState::new(cfg, db));
        // sudp 目标规则(prt 来源;relay_user_channel 内部自读其 spec)
        let pspec: ProxySpec = serde_json::from_value(serde_json::json!({
            "id": 6001,
            "name": "sudp-target",
            "kind": "sudp",
            "client_id": "pcid",
            "bind_ip": "127.0.0.1",
            "bind_port": 0,
            "target_host": "127.0.0.1",
            "target_port": 9,
        }))
        .unwrap();
        let rt = Arc::new(crate::state::ProxyRuntime::new(
            6001,
            "pcid".to_string(),
            pspec.clone(),
        ));
        state.proxies.runtimes.insert(6001, rt.clone());
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        // relay_udp 不查 sessions 注册表(issue_relay_pair 直接用传入会话;
        // 签发的 CreateDataChannel 落入各自 queue_tx,测试不消费即可)
        let (vtx, _vrx) = tokio::sync::mpsc::channel(16);
        let vsess = crate::session::Session::new(
            "vcid".into(),
            "vsid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            vtx,
        );
        let (ptx, _prx) = tokio::sync::mpsc::channel(16);
        let psess = crate::session::Session::new(
            "pcid".into(),
            "psid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            ptx,
        );
        let vspec: rh_protocol::VisitorSpec = serde_json::from_value(serde_json::json!({
            "name": "sudp-visitor",
            "kind": "sudp",
            "bind_port": 0,
            "target_proxy_name": "sudp-target",
        }))
        .unwrap();

        relay_udp(&state, &vsess, &vspec, &pspec, &psess).await;

        // 两条独立 mux 流对:proxy 侧(交付给 RelayProxy 请求 → a)、
        // visitor 侧(交付给 VisitorRelay 请求 → b);QuotaIo 包装复刻
        // route_data_stream 交付形态
        let (s_p, mut c_p) = proxy_channel_pair().await;
        let (s_v, mut c_v) = proxy_channel_pair().await;
        psess
            .data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        vsess
            .data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // 从配对表按 session_id 摘 rid,经生产交付入口 deliver_pair 投递
        let (v_rid, p_rid) = {
            let pairs = state.relay_pairs.lock().await;
            let find = |sid: &str| {
                pairs
                    .keys()
                    .find(|(s, _)| s == sid)
                    .map(|(_, r)| *r)
                    .unwrap_or_else(|| panic!("配对表缺 {sid} 的槽位"))
            };
            (find(&vsess.session_id), find(&psess.session_id))
        };
        deliver_pair(
            &state,
            &psess.session_id,
            p_rid,
            crate::control::QuotaIo::new(s_p, psess.clone()),
        )
        .await;
        deliver_pair(
            &state,
            &vsess.session_id,
            v_rid,
            crate::control::QuotaIo::new(s_v, vsess.clone()),
        )
        .await;

        // ---- 双向数据完整性(经生产交付链)----
        // visitor 对端(c_v)写 → user 位(b)读 → channel 位(a)写 →
        // proxy 对端(c_p)收;反向同理。
        let up = pseudo_random(32 * 1024 + 7, 0x5ec5_0001);
        c_v.write_all(&up).await.unwrap();
        let mut got = vec![0u8; up.len()];
        c_p.read_exact(&mut got).await.unwrap();
        assert_eq!(got, up, "visitor→proxy 方向必须穿透(生产交付链)");

        let down = pseudo_random(32 * 1024 + 9, 0x5ec5_0002);
        c_p.write_all(&down).await.unwrap();
        let mut got = vec![0u8; down.len()];
        c_v.read_exact(&mut got).await.unwrap();
        assert_eq!(got, down, "proxy→visitor 方向必须穿透(生产交付链)");

        // 半关闭 + 收敛:relay 在 relay_udp 的 spawn 内,以计数器到达与
        // udp_relays 槽位回收(spawn 尾部语句)判定收敛
        c_v.shutdown().await.unwrap();
        c_p.shutdown().await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while state.udp_relays.lock().await.contains(&vspec.id) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "relay 完成后必须回收 udp_relays 槽位(收敛证明)"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (
            relay_path_count(&state, "chunk") - chunk0,
            relay_path_count(&state, "copy") - copy0,
        )
    }

    /// S3c:sudp 接线点必须命中 chunk(生产 issue_relay_pair→deliver_pair 交付链)。
    #[tokio::test]
    async fn relay_udp_call_site_chunk_engages() {
        let (chunk, copy) =
            tokio::time::timeout(Duration::from_secs(20), sudp_call_site_case("splice"))
                .await
                .expect("用例 deadline");
        assert_eq!(
            chunk, 1,
            "S3c 接线点必须走 chunk(chunk={chunk}, copy={copy})"
        );
        assert_eq!(copy, 0, "S3c 不得回落 copy(chunk={chunk}, copy={copy})");
    }

    /// S3c copy 反向:relay_mode=copy 关闭 chunk(红线 1)。
    #[tokio::test]
    async fn relay_udp_call_site_copy_mode_falls_back() {
        let (chunk, copy) =
            tokio::time::timeout(Duration::from_secs(20), sudp_call_site_case("copy"))
                .await
                .expect("用例 deadline");
        assert_eq!(
            chunk, 0,
            "copy 模式不得走 chunk(红线 1)(chunk={chunk}, copy={copy})"
        );
        assert_eq!(
            copy, 1,
            "copy 模式必须回落 copy(chunk={chunk}, copy={copy})"
        );
    }

    fn make_quota_session(cid: &str, sid: &str) -> Arc<crate::session::Session> {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let sess = crate::session::Session::new(
            cid.into(),
            sid.into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        sess.data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        sess
    }

    /// 驱动双侧 QuotaIo<RhMuxStream> 经 splice_relay 的通用断言骨架:
    /// 双向数据穿透、转发进行中两侧 data_conn_count 均为 1、clean EOF 收敛且释放归 0。
    async fn run_dual_quota_mux_splice_case(
        state: Arc<AppState>,
        proxy_id: u64,
    ) -> (
        crate::data::split_probe::Counts,
        crate::data::split_probe::Counts,
        (usize, usize),
        (usize, usize),
    ) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let psess = make_quota_session("pcid", "psid");
        let vsess = make_quota_session("vcid", "vsid");
        let (s_p, c_p) = proxy_channel_pair().await;
        let (s_v, c_v) = proxy_channel_pair().await;
        let proxy_stream = crate::control::QuotaIo::new(s_p, psess.clone());
        let visitor_stream = crate::control::QuotaIo::new(s_v, vsess.clone());

        let split_before = crate::data::split_probe::snapshot();
        let mux_before = rh_transport::mux::mux_relay_split_stats();

        let mut relay = tokio::spawn(splice_relay(state, proxy_id, proxy_stream, visitor_stream));

        let (mut cv_r, mut cv_w) = tokio::io::split(c_v);
        let (mut cp_r, mut cp_w) = tokio::io::split(c_p);

        let up = pseudo_random(64 * 1024 + 21, 0x0f0f_0f0f_0f0f_0f0f);
        let up2 = up.clone();
        let w_up = tokio::spawn(async move {
            cv_w.write_all(&up2).await.unwrap();
            cv_w
        });
        let mut got_up = vec![0u8; up.len()];
        cp_r.read_exact(&mut got_up).await.unwrap();
        assert_eq!(got_up, up, "visitor→proxy 方向必须穿透");
        let mut cv_w = w_up.await.unwrap();

        let down = pseudo_random(64 * 1024 + 43, 0xf0f0_f0f0_f0f0_f0f0);
        let down2 = down.clone();
        let w_dn = tokio::spawn(async move {
            cp_w.write_all(&down2).await.unwrap();
            cp_w
        });
        let mut got_down = vec![0u8; down.len()];
        cv_r.read_exact(&mut got_down).await.unwrap();
        assert_eq!(got_down, down, "proxy→visitor 方向必须穿透");
        let mut cp_w = w_dn.await.unwrap();

        assert_eq!(
            psess.data_conn_count.load(Ordering::Relaxed),
            1,
            "转发进行中 proxy 侧 data_conn_count 不得提前递减"
        );
        assert_eq!(
            vsess.data_conn_count.load(Ordering::Relaxed),
            1,
            "转发进行中 visitor 侧 data_conn_count 不得提前递减"
        );

        cp_w.shutdown().await.unwrap();
        cv_w.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut relay)
            .await
            .expect("双向 EOF 后 splice_relay 必须收敛")
            .unwrap();

        let mut eof = [0u8; 1];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), cp_r.read(&mut eof))
                .await
                .expect("cp_r EOF 超时")
                .unwrap(),
            0,
            "proxy 侧必须收到 clean EOF"
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), cv_r.read(&mut eof))
                .await
                .expect("cv_r EOF 超时")
                .unwrap(),
            0,
            "visitor 侧必须收到 clean EOF"
        );

        assert_eq!(
            psess.data_conn_count.load(Ordering::Relaxed),
            0,
            "完成后 proxy 侧 data_conn_count 必须归 0"
        );
        assert_eq!(
            vsess.data_conn_count.load(Ordering::Relaxed),
            0,
            "完成后 visitor 侧 data_conn_count 必须归 0"
        );

        (
            split_before,
            crate::data::split_probe::snapshot(),
            mux_before,
            rh_transport::mux::mux_relay_split_stats(),
        )
    }

    /// P0-5 / S3b 生产拓扑端到端:proxy_stream 与 visitor_stream 均包 QuotaIo<RhMuxStream>,
    /// splice_relay → relay_user_channel 命中 chunk,user 侧无锁拆半 + 零 fallback。
    #[tokio::test]
    async fn p0_5_s3b_splice_relay_dual_quota_mux_lockless_e2e() {
        let state = state().await;
        let rt = Arc::new(crate::state::ProxyRuntime::new(
            4101,
            "cid".to_string(),
            tcp_spec(),
        ));
        state.proxies.runtimes.insert(4101, rt);
        let chunk0 = relay_path_count(&state, "chunk");

        let (split_before, split_after, mux_before, mux_after) =
            run_dual_quota_mux_splice_case(state.clone(), 4101).await;

        assert_eq!(
            relay_path_count(&state, "chunk"),
            chunk0 + 1,
            "S3b 必须命中 chunk 快路径"
        );
        assert_eq!(
            split_after.user_lockless,
            split_before.user_lockless + 1,
            "visitor 侧 QuotaIo<RhMuxStream> 必须走无锁拆半"
        );
        assert_eq!(
            split_after.user_fallback, split_before.user_fallback,
            "visitor 侧不得发生 split fallback"
        );
        assert_eq!(
            mux_after.1, mux_before.1,
            "mux_relay 不得发生 split fallback"
        );
    }

    /// P0-5 / rt=None 回落路径:双侧均包 QuotaIo<RhMuxStream> 时,
    /// copy_bidirectional_bounded(CountedUserIo, QuotaIo) 两侧都必须走无锁拆半。
    #[tokio::test]
    async fn p0_5_splice_relay_proxy_missing_lockless_both_sides() {
        let state = state().await;
        let (split_before, split_after, _, _) = run_dual_quota_mux_splice_case(state, 4998).await;

        assert_eq!(
            split_after.user_lockless,
            split_before.user_lockless + 1,
            "rt=None 回落 copy_bidirectional_bounded 的 user 侧必须走无锁拆半"
        );
        assert_eq!(
            split_after.channel_lockless,
            split_before.channel_lockless + 1,
            "rt=None 回落 copy_bidirectional_bounded 的 channel 侧必须走无锁拆半"
        );
        assert_eq!(
            split_after.user_fallback, split_before.user_fallback,
            "user 侧不得发生 split fallback"
        );
        assert_eq!(
            split_after.channel_fallback, split_before.channel_fallback,
            "channel 侧不得发生 split fallback"
        );
    }

    /// P2-5:S3a (`CountedUserIo<BoxedIo(RhMuxStream)>` via `relay_user_channel`)
    /// 与 S3b (`QuotaIo<RhMuxStream>` via `splice_relay`) 均必须命中 `chunk_mux`
    /// (同时保持 `chunk` +1)、`user_lockless` +1、七项计量逐字节相等、
    /// `data_conn_count` 转发期保活为 1 且结束后归 0,并验证 `flow_cut` 立即中止
    /// `mux_relay_mux` 中继。
    #[tokio::test]
    async fn p2_5_s3a_and_s3b_hit_chunk_mux_and_preserve_quota_and_metering() {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        fn snapshot_metering(
            state: &Arc<AppState>,
            rt: &Arc<crate::state::ProxyRuntime>,
        ) -> (u64, u64, u64, u64, u64, u64, u64) {
            let usage = rt.usage(state);
            (
                state.metrics.bytes_in_total.get(),
                state.metrics.bytes_out_total.get(),
                state.metrics.console_bytes_in.load(Ordering::Relaxed),
                state.metrics.console_bytes_out.load(Ordering::Relaxed),
                rt.bytes_in.load(Ordering::Relaxed),
                rt.bytes_out.load(Ordering::Relaxed),
                usage.bytes.load(Ordering::Relaxed),
            )
        }

        // 1) S3a: CountedUserIo<BoxedIo(RhMuxStream)> via relay_user_channel
        {
            let state = state().await;
            let rt = Arc::new(crate::state::ProxyRuntime::new(
                4201,
                "cid".to_string(),
                tcp_spec(),
            ));
            state.proxies.runtimes.insert(4201, rt.clone());

            let chunk0 = relay_path_count(&state, "chunk");
            let chunk_mux0 = relay_path_count(&state, "chunk_mux");
            let m0 = snapshot_metering(&state, &rt);
            let split_before = crate::data::split_probe::snapshot();
            let mux_before = rh_transport::mux::mux_relay_split_stats();

            let (u_s, u_c) = proxy_channel_pair().await;
            let (ch_s, ch_c) = proxy_channel_pair().await;
            let sess = make_quota_session("cid", "sid-s3a");
            let channel = crate::control::QuotaIo::new(ch_s, sess.clone());
            let user = crate::data::CountedUserIo::user(u_s, &state, Some(rt.clone()));

            let st = state.clone();
            let rt2 = rt.clone();
            let relay = tokio::spawn(async move {
                crate::data::relay_user_channel(&st, &rt2, user, channel).await
            });

            let (mut u_r, mut u_w) = tokio::io::split(u_c);
            let (mut ch_r, mut ch_w) = tokio::io::split(ch_c);

            let up = pseudo_random(64 * 1024 + 333, 0x1111_2222_3333_4444);
            let up2 = up.clone();
            let w_up = tokio::spawn(async move {
                u_w.write_all(&up2).await.unwrap();
                u_w
            });
            let mut got_up = vec![0u8; up.len()];
            ch_r.read_exact(&mut got_up).await.unwrap();
            assert_eq!(got_up, up, "S3a up 方向必须穿透");
            let mut u_w = w_up.await.unwrap();

            let down = pseudo_random(64 * 1024 + 555, 0x5555_6666_7777_8888);
            let down2 = down.clone();
            let w_dn = tokio::spawn(async move {
                ch_w.write_all(&down2).await.unwrap();
                ch_w
            });
            let mut got_down = vec![0u8; down.len()];
            u_r.read_exact(&mut got_down).await.unwrap();
            assert_eq!(got_down, down, "S3a down 方向必须穿透");
            let mut ch_w = w_dn.await.unwrap();

            assert_eq!(
                sess.data_conn_count.load(Ordering::Relaxed),
                1,
                "S3a 转发进行中 data_conn_count 不得提前递减"
            );

            ch_w.shutdown().await.unwrap();
            u_w.shutdown().await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), relay)
                .await
                .expect("S3a 双向 EOF 后 relay_user_channel 必须收敛")
                .unwrap();

            let mut eof = [0u8; 1];
            assert_eq!(ch_r.read(&mut eof).await.unwrap(), 0);
            assert_eq!(u_r.read(&mut eof).await.unwrap(), 0);

            let m1 = snapshot_metering(&state, &rt);
            let split_after = crate::data::split_probe::snapshot();
            let mux_after = rh_transport::mux::mux_relay_split_stats();

            assert_eq!(relay_path_count(&state, "chunk"), chunk0 + 1);
            assert_eq!(relay_path_count(&state, "chunk_mux"), chunk_mux0 + 1);
            assert_eq!(split_after.user_lockless, split_before.user_lockless + 1);
            assert_eq!(split_after.user_fallback, split_before.user_fallback);
            assert_eq!(mux_after.1, mux_before.1);
            assert_eq!(sess.data_conn_count.load(Ordering::Relaxed), 0);
            assert_eq!(m1.0 - m0.0, up.len() as u64, "S3a bytes_in_total");
            assert_eq!(m1.1 - m0.1, down.len() as u64, "S3a bytes_out_total");
            assert_eq!(m1.2 - m0.2, up.len() as u64, "S3a console_bytes_in");
            assert_eq!(m1.3 - m0.3, down.len() as u64, "S3a console_bytes_out");
            assert_eq!(m1.4 - m0.4, up.len() as u64, "S3a rt.bytes_in");
            assert_eq!(m1.5 - m0.5, down.len() as u64, "S3a rt.bytes_out");
            assert_eq!(
                m1.6 - m0.6,
                (up.len() + down.len()) as u64,
                "S3a ClientUsage.bytes"
            );
        }

        // 2) S3b: QuotaIo<RhMuxStream> via splice_relay
        {
            let state = state().await;
            let rt = Arc::new(crate::state::ProxyRuntime::new(
                4202,
                "cid".to_string(),
                tcp_spec(),
            ));
            state.proxies.runtimes.insert(4202, rt.clone());

            let chunk0 = relay_path_count(&state, "chunk");
            let chunk_mux0 = relay_path_count(&state, "chunk_mux");
            let m0 = snapshot_metering(&state, &rt);
            let split_before = crate::data::split_probe::snapshot();
            let mux_before = rh_transport::mux::mux_relay_split_stats();

            let psess = make_quota_session("pcid", "psid-s3b");
            let vsess = make_quota_session("vcid", "vsid-s3b");
            let (s_p, c_p) = proxy_channel_pair().await;
            let (s_v, c_v) = proxy_channel_pair().await;
            let proxy_stream = crate::control::QuotaIo::new(s_p, psess.clone());
            let visitor_stream = crate::control::QuotaIo::new(s_v, vsess.clone());

            let mut relay = tokio::spawn(splice_relay(
                state.clone(),
                4202,
                proxy_stream,
                visitor_stream,
            ));

            let (mut cv_r, mut cv_w) = tokio::io::split(c_v);
            let (mut cp_r, mut cp_w) = tokio::io::split(c_p);

            let up = pseudo_random(64 * 1024 + 123, 0x2222_3333_4444_5555);
            let up2 = up.clone();
            let w_up = tokio::spawn(async move {
                cv_w.write_all(&up2).await.unwrap();
                cv_w
            });
            let mut got_up = vec![0u8; up.len()];
            cp_r.read_exact(&mut got_up).await.unwrap();
            assert_eq!(got_up, up, "S3b up 方向必须穿透");
            let mut cv_w = w_up.await.unwrap();

            let down = pseudo_random(64 * 1024 + 456, 0x6666_7777_8888_9999);
            let down2 = down.clone();
            let w_dn = tokio::spawn(async move {
                cp_w.write_all(&down2).await.unwrap();
                cp_w
            });
            let mut got_down = vec![0u8; down.len()];
            cv_r.read_exact(&mut got_down).await.unwrap();
            assert_eq!(got_down, down, "S3b down 方向必须穿透");
            let mut cp_w = w_dn.await.unwrap();

            assert_eq!(
                psess.data_conn_count.load(Ordering::Relaxed),
                1,
                "S3b proxy 侧 data_conn_count 不得提前递减"
            );
            assert_eq!(
                vsess.data_conn_count.load(Ordering::Relaxed),
                1,
                "S3b visitor 侧 data_conn_count 不得提前递减"
            );

            cp_w.shutdown().await.unwrap();
            cv_w.shutdown().await.unwrap();
            tokio::time::timeout(Duration::from_secs(10), &mut relay)
                .await
                .expect("S3b 双向 EOF 后 splice_relay 必须收敛")
                .unwrap();

            let mut eof = [0u8; 1];
            assert_eq!(cp_r.read(&mut eof).await.unwrap(), 0);
            assert_eq!(cv_r.read(&mut eof).await.unwrap(), 0);

            let m1 = snapshot_metering(&state, &rt);
            let split_after = crate::data::split_probe::snapshot();
            let mux_after = rh_transport::mux::mux_relay_split_stats();

            assert_eq!(relay_path_count(&state, "chunk"), chunk0 + 1);
            assert_eq!(relay_path_count(&state, "chunk_mux"), chunk_mux0 + 1);
            assert_eq!(split_after.user_lockless, split_before.user_lockless + 1);
            assert_eq!(split_after.user_fallback, split_before.user_fallback);
            assert_eq!(mux_after.1, mux_before.1);
            assert_eq!(psess.data_conn_count.load(Ordering::Relaxed), 0);
            assert_eq!(vsess.data_conn_count.load(Ordering::Relaxed), 0);
            assert_eq!(m1.0 - m0.0, up.len() as u64, "S3b bytes_in_total");
            assert_eq!(m1.1 - m0.1, down.len() as u64, "S3b bytes_out_total");
            assert_eq!(m1.2 - m0.2, up.len() as u64, "S3b console_bytes_in");
            assert_eq!(m1.3 - m0.3, down.len() as u64, "S3b console_bytes_out");
            assert_eq!(m1.4 - m0.4, up.len() as u64, "S3b rt.bytes_in");
            assert_eq!(m1.5 - m0.5, down.len() as u64, "S3b rt.bytes_out");
            assert_eq!(
                m1.6 - m0.6,
                (up.len() + down.len()) as u64,
                "S3b ClientUsage.bytes"
            );
        }

        // 3) flow_cut aborts active mux_relay_mux immediately (without waiting for halfclose_grace)
        {
            let state = state().await;
            let rt = Arc::new(crate::state::ProxyRuntime::new(
                4203,
                "cid".to_string(),
                tcp_spec(),
            ));
            state.proxies.runtimes.insert(4203, rt.clone());
            let chunk_mux0 = relay_path_count(&state, "chunk_mux");

            let psess = make_quota_session("pcid", "psid-cut");
            let vsess = make_quota_session("vcid", "vsid-cut");
            let (s_p, c_p) = proxy_channel_pair().await;
            let (s_v, c_v) = proxy_channel_pair().await;
            let proxy_stream = crate::control::QuotaIo::new(s_p, psess.clone());
            let visitor_stream = crate::control::QuotaIo::new(s_v, vsess.clone());

            let mut relay = tokio::spawn(splice_relay(
                state.clone(),
                4203,
                proxy_stream,
                visitor_stream,
            ));

            let (mut cv_r, mut cv_w) = tokio::io::split(c_v);
            let (mut cp_r, _cp_w) = tokio::io::split(c_p);

            // 通路建立且确认已走 chunk_mux;对端保持静默(不发数据不关闭)
            cv_w.write_u8(0x5A).await.unwrap();
            assert_eq!(cp_r.read_u8().await.unwrap(), 0x5A);
            assert_eq!(relay_path_count(&state, "chunk_mux"), chunk_mux0 + 1);

            // 设流量上限并在边界投喂 16 字节:on_bytes -> add_bytes 置 flow_cut,
            // mux_relay_mux 在写出前经 hooks.abort 立即断连并释放两侧 QuotaGuard
            rt.usage(&state).set_quota(crate::state::ClientQuota {
                flow_limit: 10,
                ..Default::default()
            });
            let _ = cv_w.write_all(&[0x7Fu8; 16]).await;
            tokio::time::timeout(Duration::from_secs(2), &mut relay)
                .await
                .expect("flow_cut 触发后 mux_relay_mux 必须立即收敛(不得等 30s halfclose_grace)")
                .unwrap();

            assert!(
                rt.usage(&state).flow_cut.load(Ordering::Relaxed),
                "flow_limit 超限后 flow_cut 必须置位"
            );
            let mut tail_p = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), cp_r.read_to_end(&mut tail_p))
                .await
                .expect("proxy 对端必须观测到流关闭")
                .unwrap();
            assert!(
                !tail_p.contains(&0x7F),
                "flow_cut 触发后新字节不得再被转发,实际={tail_p:?}"
            );
            let mut tail_v = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), cv_r.read_to_end(&mut tail_v))
                .await
                .expect("visitor 对端必须观测到流关闭")
                .unwrap();
            assert_eq!(psess.data_conn_count.load(Ordering::Relaxed), 0);
            assert_eq!(vsess.data_conn_count.load(Ordering::Relaxed), 0);
        }
    }

    /// 回归(2026-12-22 生产死锁):`visitor_cache` 已有条目但 `target_gen`
    /// 过期时,`on_user_connect` 必须先释放 DashMap 分片读锁再查库并
    /// `insert` 刷新缓存,绝不可带着读锁对同一分片加写锁导致自锁。
    #[tokio::test]
    async fn stale_target_gen_cache_miss_does_not_deadlock() {
        let state = state().await;
        state
            .db
            .create_client("visitor-c", "visitor", &"1".repeat(64), "")
            .await
            .unwrap();
        state
            .db
            .create_client("target-c", "target", &"2".repeat(64), "")
            .await
            .unwrap();

        let pspec = tcp_spec();
        let (pid, _) = state
            .db
            .insert_proxy_bump("target-c", &pspec, false, "console")
            .await
            .unwrap();
        let mut pspec_saved = pspec.clone();
        pspec_saved.id = pid as u64;

        let vspec: VisitorSpec = serde_json::from_value(serde_json::json!({
            "name": "v-tw",
            "kind": "stcp",
            "enabled": true,
            "bind_addr": "127.0.0.1",
            "bind_port": 6000,
            "target_proxy_name": pspec_saved.name,
            "secret_key": "",
        }))
        .unwrap();
        let vid = state
            .db
            .insert_visitor("visitor-c", "target-c", &vspec)
            .await
            .unwrap() as u64;
        let mut vspec_saved = vspec.clone();
        vspec_saved.id = vid;

        // 模拟目标客户端配置版本已推进(gen=1),但 visitor_cache 中仍滞留
        // 旧条目(target_gen=0):直接验证 on_user_connect 的 miss+insert 路径
        // 不会因持有分片读锁而自锁。
        state.client_cfg_gen.insert("target-c".to_string(), 1);
        let cache_key = ("visitor-c".to_string(), vid);
        state.visitor_cache.insert(
            cache_key.clone(),
            Arc::new(VisitorResolution {
                gen: 0,
                target_gen: 0,
                visitor_id: vid,
                target_client: "target-c".to_string(),
                vspec: vspec_saved,
                pspec: pspec_saved,
            }),
        );

        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let vsess = Arc::new(Session::new(
            "visitor-c".to_string(),
            "vsid-stale".to_string(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        ));
        let uc = UserConnect {
            visitor_id: vid,
            user_conn_id: 1,
            src_addr: "127.0.0.1:12345".to_string(),
            udp: false,
        };

        tokio::time::timeout(Duration::from_secs(2), on_user_connect(&state, &vsess, uc))
            .await
            .expect("过期 visitor_cache 刷新不得触发 DashMap 读写锁自锁");

        let refreshed = state
            .visitor_cache
            .get(&cache_key)
            .expect("刷新后的条目应回填进 visitor_cache");
        assert_eq!(
            refreshed.target_gen, 1,
            "缓存条目必须更新为最新的 target_gen"
        );
    }

    /// 回归:`bump_cfg_gen(target_client)` 应一并剔除指向该目标客户端的
    /// 跨客户端 visitor_cache 条目,减少过期缓存驻留。
    #[tokio::test]
    async fn bump_cfg_gen_evicts_target_client_visitor_cache() {
        let state = state().await;
        let pspec = tcp_spec();
        let vspec: VisitorSpec = serde_json::from_value(serde_json::json!({
            "id": 7,
            "name": "v-cross",
            "kind": "stcp",
            "enabled": true,
            "bind_addr": "127.0.0.1",
            "bind_port": 6001,
            "target_proxy_name": pspec.name,
            "secret_key": "",
        }))
        .unwrap();
        let cross_key = ("visitor-c".to_string(), 7u64);
        let other_key = ("visitor-c".to_string(), 8u64);
        state.visitor_cache.insert(
            cross_key.clone(),
            Arc::new(VisitorResolution {
                gen: 0,
                target_gen: 0,
                visitor_id: 7,
                target_client: "target-c".to_string(),
                vspec: vspec.clone(),
                pspec: pspec.clone(),
            }),
        );
        state.visitor_cache.insert(
            other_key.clone(),
            Arc::new(VisitorResolution {
                gen: 0,
                target_gen: 0,
                visitor_id: 8,
                target_client: "other-c".to_string(),
                vspec,
                pspec,
            }),
        );

        state.bump_cfg_gen("target-c");
        assert!(
            state.visitor_cache.get(&cross_key).is_none(),
            "指向 target-c 的跨客户端缓存条目应被剔除"
        );
        assert!(
            state.visitor_cache.get(&other_key).is_some(),
            "指向其它目标客户端的缓存条目应保留"
        );
    }
}
