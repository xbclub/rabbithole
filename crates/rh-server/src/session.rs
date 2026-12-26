//! 会话:客户端在线会话与下发队列。
//!
//! 语义(设计 §3.3/§3.4):
//! - 每客户端同时至多一个会话;新会话注册即替换旧会话(取消域级联)。
//! - 下发队列归属会话:会话替换即废弃;全量 SYNC 为队首。
//! - pending_requests:request_id 一次性消费,10s 过期。

use rh_protocol::message::ServerMessage;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_util::sync::CancellationToken;

/// 服务端数据流聚合源(round-9 多载体池):首条物理连接由
/// [`crate::control::run_session_loop`] 的数据接受循环直读;同会话的
/// 附加载体(HELLO 携带 session_id 报到的后续连接)聚合进池。None =
/// 单载体(旧行为);Some = 已有附加载体(自附加连接合流接收)。
/// 随 Session 移除/替换整体释放,池内附加载体连接随之关闭(不泄漏)。
pub type SessionMuxPool = Mutex<Option<Arc<rh_transport::Multiplexer>>>;

pub struct PendingRequest {
    pub expires: Instant,
    /// TCP 池场景:通道到达后进入哪个池;UDP/visitor 由对应管理器领取。
    pub purpose: RequestPurpose,
    /// 过期/被失效时调用的回收钩子。
    ///
    /// 修前 `add_pending_request` 只用 `retain` 删过期项、`invalidate_proxy_requests`
    /// 直接按 proxy 删,两者都**不通知**任何记账方。而 `tcp_refill` 在签发前
    /// 已经 `inflight.fetch_add(1)`,只有交付路径或 `send` 失败才减 ——
    /// "客户端在线但 10s 内不回报通道"时,inflight 永久 +1,池慢性饿死
    /// (`want` 通常 2~8,几次就再也签不出通道)。
    ///
    /// 这里存一个闭包:登记方(知道自己该减什么)负责回收,会话层只负责
    /// 在删条目时调用它。不给会话层硬编码"减 inflight",因为它同时服务
    /// UDP / visitor 等多条各有账本的路径。
    pub on_expire: Option<Box<dyn FnOnce() + Send>>,
}

#[derive(Debug, Clone)]
pub enum RequestPurpose {
    /// TCP 数据通道(入池或直接配对等待中的用户连接)。
    TcpPool { proxy_id: u64 },
    /// UDP 通道(该规则当前唯一通道)。
    UdpChannel { proxy_id: u64 },
    /// visitor 侧中继通道。compress 为签发时两端一致的中继压缩决策。
    VisitorRelay {
        visitor_id: u64,
        user_conn_id: u64,
        compress: bool,
    },
    /// stcp/sudp 中继的代理侧通道(到达即指派/直通并交付配对)。
    RelayProxy { proxy_id: u64, compress: bool },
}

/// 在途数据通道请求表:HashMap O(1) 索引 + 最小堆按过期时刻升序弹出。
///
/// 消除此前 `BTreeMap::extract_if` 每次插入全表 O(P) 扫描导致 4096 并发突发退化
/// 为 O(P^2) 持锁争用的问题;同时用 `std::sync::Mutex` 替代无 `.await` 的异步锁。
#[derive(Default)]
pub struct PendingTable {
    map: HashMap<u64, PendingRequest>,
    /// 可能含已消费/已覆写条目的陈旧槽位,弹出时对照 map 校验并惰性跳过。
    expiry: BinaryHeap<Reverse<(Instant, u64)>>,
}

impl PendingTable {
    pub fn insert(&mut self, id: u64, req: PendingRequest) {
        let expires = req.expires;
        self.map.insert(id, req);
        self.expiry.push(Reverse((expires, id)));
        // 惰性压缩:已消费槽位积累过多时按存活项重建堆,保证摊还 O(1) 与有界内存。
        if self.expiry.len() > self.map.len().saturating_mul(2).max(256) {
            self.compact_expiry();
        }
    }

    pub fn remove(&mut self, id: &u64) -> Option<PendingRequest> {
        let removed = self.map.remove(id);
        if self.map.is_empty() && self.expiry.capacity() > 1024 {
            self.expiry.clear();
            self.expiry.shrink_to(256);
            self.map.shrink_to(256);
        }
        removed
    }

    pub fn extract_expired(&mut self, now: Instant) -> Vec<PendingRequest> {
        let mut expired = Vec::new();
        while let Some(&Reverse((exp, id))) = self.expiry.peek() {
            if exp > now {
                break;
            }
            self.expiry.pop();
            // 仅当 map 中仍存在该 id 且其当前 expires 确实 <= now 时摘除:
            // 若同 id 已被覆写为更晚的 expires,此处跳过旧堆项,不误删新项。
            let is_expired = self.map.get(&id).is_some_and(|v| v.expires <= now);
            if is_expired {
                if let Some(v) = self.map.remove(&id) {
                    expired.push(v);
                }
            }
        }
        if self.map.is_empty() && self.expiry.capacity() > 1024 {
            self.expiry.clear();
            self.expiry.shrink_to(256);
            self.map.shrink_to(256);
        }
        expired
    }

    pub fn extract_proxy(&mut self, proxy_id: u64) -> Vec<PendingRequest> {
        let removed: Vec<PendingRequest> = self
            .map
            .extract_if(|_, v| {
                matches!(
                    v.purpose,
                    crate::session::RequestPurpose::UdpChannel { proxy_id: id }
                        | crate::session::RequestPurpose::RelayProxy { proxy_id: id, .. }
                        | crate::session::RequestPurpose::TcpPool { proxy_id: id }
                    if id == proxy_id
                )
            })
            .map(|(_, v)| v)
            .collect();
        if self.map.is_empty() && self.expiry.capacity() > 1024 {
            self.expiry.clear();
            self.expiry.shrink_to(256);
            self.map.shrink_to(256);
        }
        removed
    }

    pub fn has_udp_channel(&self, proxy_id: u64) -> bool {
        self.map.values().any(
            |p| matches!(p.purpose, RequestPurpose::UdpChannel { proxy_id: id } if id == proxy_id),
        )
    }

    fn compact_expiry(&mut self) {
        self.expiry.clear();
        self.expiry
            .extend(self.map.iter().map(|(&id, v)| Reverse((v.expires, id))));
        if self.expiry.capacity() > self.map.len().saturating_mul(4).max(1024) {
            self.expiry
                .shrink_to(self.map.len().saturating_mul(2).max(256));
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    #[cfg(test)]
    pub fn contains_key(&self, id: &u64) -> bool {
        self.map.contains_key(id)
    }
}

pub struct Session {
    pub client_id: String,
    pub session_id: String,
    pub epoch: u64,
    pub cancel: CancellationToken,
    /// 下发队列(控制消息,容量受限)。
    pub queue_tx: mpsc::Sender<ServerMessage>,
    /// 已入队未确认的 revision → 时间(确认超时管理)。
    /// 客户端已应用到的 revision(APPLY_RESULT 上报)。
    pub applied_revision: AtomicU64,
    /// 上次响应 `SyncRequest` 的时刻(限速用)。
    ///
    /// 客户端每发一条 SyncRequest 就触发一次 `build_sync_entities`
    /// (全量 DB 扫描)。修前无任何限制:单连接可高频刷,把 DB 打满。
    /// 这里做 1s 最小间隔 —— 正常客户端只在收到未知 revision 时才请求,
    /// 秒级足够。
    pub last_sync_request: Mutex<Option<Instant>>,
    /// N7:ApplyResult(!ok) 触发的全量 SYNC 重发限速(1s;与
    /// last_sync_request 同款)。修前每个失败 ACK 都全量重建实体
    /// + 全量序列化,N 条规则全失败 = O(N²) 压力,内联控制读循环。
    pub last_failed_resync: Mutex<Option<Instant>>,
    /// 会话内单调 request_id。
    next_request_id: AtomicU64,
    /// 在途数据通道请求(request_id → 记录;同步锁 + 最小堆 O(1) 过期清扫)。
    pub pending_requests: std::sync::Mutex<PendingTable>,
    pub started_at: Instant,
    /// 本会话数据连接计数(限额)。
    pub data_conn_count: AtomicU64,
    /// 多载体聚合池(round-9):见 [`SessionMuxPool`]。建会话时 None;
    /// 首个附加载体报到时升级为 Some(池);Session 被替换(epoch 变化)
    /// 或移除时随之 drop,附加载体连接关闭,不得泄漏到新会话。
    pub mux_pool: SessionMuxPool,
    /// mux_pool None→Some 升级通知(round-9):数据接受循环可能仍 park
    /// 在单源分支(首载体 accept)——池自身的 changed 只唤醒其订阅者,
    /// 唤不醒尚未观察到池的任务,须由升级方在此补一发通知。仅在升级
    /// 时触发;单载体会话永不通知。
    pub mux_pool_changed: Notify,
    /// 客户端在 `HELLO.capabilities` 中声明的能力集合（如 `"direct_tunnel"`）。
    /// 服务端所有直连隧道下发均严格门控此集合，避免向旧版客户端下发未知实体。
    pub capabilities: HashSet<String>,
    /// 客户端在 `HELLO.reported_ips` 中上报的本机地址列表（供直连地址自动推导兜底）。
    pub reported_ips: Vec<String>,
}

impl Session {
    #[cfg(test)]
    pub fn new(
        client_id: String,
        session_id: String,
        epoch: u64,
        cancel: CancellationToken,
        queue_tx: mpsc::Sender<ServerMessage>,
    ) -> Arc<Self> {
        Self::new_with_meta(
            client_id,
            session_id,
            epoch,
            cancel,
            queue_tx,
            Vec::new(),
            Vec::new(),
        )
    }

    pub fn new_with_meta(
        client_id: String,
        session_id: String,
        epoch: u64,
        cancel: CancellationToken,
        queue_tx: mpsc::Sender<ServerMessage>,
        capabilities: Vec<String>,
        reported_ips: Vec<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            client_id,
            session_id,
            epoch,
            cancel: cancel.clone(),
            queue_tx,
            applied_revision: AtomicU64::new(0),
            last_sync_request: Mutex::new(None),
            last_failed_resync: Mutex::new(None),
            next_request_id: AtomicU64::new(1),
            pending_requests: std::sync::Mutex::new(PendingTable::default()),
            started_at: Instant::now(),
            data_conn_count: AtomicU64::new(0),
            mux_pool: Mutex::new(None),
            mux_pool_changed: Notify::new(),
            capabilities: capabilities.into_iter().collect(),
            reported_ips,
        })
    }

    /// 检查本会话客户端是否具备某项扩展能力（例如 `"direct_tunnel"`）。
    pub fn has_capability(&self, cap: &str) -> bool {
        self.capabilities.contains(cap)
    }

    pub fn alloc_request_id(&self) -> u64 {
        self.next_request_id.fetch_add(1, Ordering::Relaxed)
    }

    /// 同步登记一个在途数据通道请求并触发已过期项的回收钩子(锁外执行)。
    pub fn add_pending_request_sync(&self, id: u64, req: PendingRequest) {
        let expired: Vec<PendingRequest> = {
            let mut tbl = self
                .pending_requests
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            let drop_list = tbl.extract_expired(now);
            tbl.insert(id, req);
            drop_list
        };
        for mut p in expired {
            if let Some(f) = p.on_expire.take() {
                f();
            }
        }
    }

    /// 登记一个在途数据通道请求。
    pub async fn add_pending_request(&self, id: u64, req: PendingRequest) {
        self.add_pending_request_sync(id, req);
    }

    /// 是否有该规则的在途 UDP 通道请求。
    pub fn has_pending_udp_channel(&self, proxy_id: u64) -> bool {
        self.pending_requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .has_udp_channel(proxy_id)
    }

    /// 失效某规则的全部在途数据通道请求(规则重建/删除的代次隔离)。
    pub async fn invalidate_proxy_requests(&self, proxy_id: u64) {
        let removed: Vec<PendingRequest> = {
            let mut tbl = self
                .pending_requests
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            tbl.extract_proxy(proxy_id)
        };
        for mut p in removed {
            if let Some(f) = p.on_expire.take() {
                f();
            }
        }
    }

    /// 同步摘掉条目但**不**触发 `on_expire` 钩子(调用方自行回收资源)。
    pub fn take_pending_request_quiet_sync(&self, id: u64) {
        self.pending_requests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }

    /// 摘掉条目但**不**触发 `on_expire` 钩子(调用方自行回收资源)。
    pub async fn take_pending_request_quiet(&self, id: u64) {
        self.take_pending_request_quiet_sync(id);
    }

    pub async fn take_pending_request(&self, id: u64) -> Option<PendingRequest> {
        let mut req = {
            self.pending_requests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id)?
        };
        if req.expires < Instant::now() {
            // 过期消费:同样要回收(此前直接 return None,资源无人释放)
            if let Some(f) = req.on_expire.take() {
                f();
            }
            return None;
        }
        Some(req)
    }

    /// 确认处理:单调推进已应用版本。
    ///
    /// C5:修前还有一张 `unconfirmed` 表(mark_unconfirmed 写入、这里
    /// retain),但它的返回值「仍在等待的最小 revision」在两个调用点
    /// 都被丢弃,也没有任何后台任务消费(无超时重发)—— 每次 ACK 的
    /// retain(O(P))+ insert 对任何行为都没有影响,纯白付,已删除。
    pub async fn confirm_applied(&self, revision: u64, ok: bool) {
        if ok {
            let prev = self.applied_revision.load(Ordering::Relaxed);
            if revision > prev {
                self.applied_revision.store(revision, Ordering::Relaxed);
            }
        }
    }

    pub fn applied(&self) -> u64 {
        self.applied_revision.load(Ordering::Relaxed)
    }

    /// 有界发送,**专供控制读循环的内联路径**。
    ///
    /// 控制读循环同时是 `queue_tx` 的**唯一消费者**:循环里任何一处
    /// `send().await` 在队列(256)满时都会 park 在"等自己消费"上,心跳、
    /// cancel 随之全部失联,任务与 fd 永久泄漏(A1 自锁形态)。
    ///
    /// 已在四处踩过:首次 ServiceSync、`on_apply_result` 的全量重发、
    /// `issue_relay_pair` 的双端 CREATE、nathole 的 prepare/connect。
    /// 这里收敛成一个入口,新代码只该用这个(或 [`Self::try_send_msg`])。
    ///
    /// 超时返回 false,调用方按"对端已不读"处理(通常放弃本次下发并收尾)。
    pub async fn send_bounded(&self, msg: ServerMessage, timeout: std::time::Duration) -> bool {
        matches!(
            tokio::time::timeout(timeout, self.queue_tx.send(msg)).await,
            Ok(Ok(()))
        )
    }

    /// 非阻塞发送:队列满立即返回 false,绝不 park 读循环。
    pub fn try_send_msg(&self, msg: ServerMessage) -> bool {
        self.queue_tx.try_send(msg).is_ok()
    }
}

/// 每客户端会话注册表。
pub struct SessionRegistry {
    map: dashmap::DashMap<String, (Arc<Session>, u64)>,
    /// C2:session_id → client_id 索引。裸模式/附加载体的数据连接首帧
    /// 只带 session_id;修前靠 O(在线客户端) 全表扫描,1000 客户端在线
    /// 时每次建连都要遍历一遍。
    by_session: dashmap::DashMap<String, String>,
    counter: AtomicU64,
    /// 在线数上报钩子(round-80)。`None` = 不接指标(单测构造)。
    ///
    /// # 为什么把上报放在注册表内部
    ///
    /// 修前只有**拆除**路径(`control.rs` 末尾)更新 `client_online` gauge,
    /// **上线路径从不设置** —— 于是 `/metrics` 的 `rabbithole_clients_online`
    /// 恒为 0,即使客户端已连上并在正常转发数据(实测复现)。
    ///
    /// 现在把上报**收敛到注册表的两个变更点**(`register` /
    /// `remove_if_current`),每个变更点完成"改 map + 写 gauge"这一对操作。
    /// gauge 用 `map.len()` 无条件写(幂等),不做增量加减——增量在并发
    /// 替换下容易多减/漏减,而 `len()` 永远反映真值。
    on_change: Option<Arc<dyn Fn(usize) + Send + Sync>>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self {
            map: dashmap::DashMap::new(),
            by_session: dashmap::DashMap::new(),
            counter: AtomicU64::new(1),
            on_change: None,
        }
    }

    /// 带在线数上报的构造(生产用):每次成员变更后以 `map.len()` 回调。
    pub fn with_online_gauge(f: Arc<dyn Fn(usize) + Send + Sync>) -> Self {
        Self {
            map: dashmap::DashMap::new(),
            by_session: dashmap::DashMap::new(),
            counter: AtomicU64::new(1),
            on_change: Some(f),
        }
    }

    pub fn next_epoch(&self) -> u64 {
        self.counter.fetch_add(1, Ordering::Relaxed)
    }

    /// 把当前在线数同步给指标。注册表每次变更(插入/移除)后调用。
    fn publish_online(&self) {
        if let Some(f) = self.on_change.as_ref() {
            f(self.map.len());
        }
    }

    /// 注册(替换)会话;返回被替换的旧会话(若有)。
    pub fn register(&self, sess: Arc<Session>) -> Option<Arc<Session>> {
        let prev = self
            .map
            .insert(sess.client_id.clone(), (sess.clone(), sess.epoch));
        // C2:维护 session_id 索引。
        //
        // ★必须先摘掉旧会话的索引条目,再插入新条目。
        // 每次认证都会生成**新的 UUID** session_id,旧 sid 是**不同的键**,
        // 不做显式删除就永远不会"被覆盖"(旧注释如此声称,是错的);
        // 而 `remove_if_current` 在"被替换"场景下 `was_current=false`
        // 也不会清理它 —— 结果每次重连泄漏一条索引,长期运行无界增长,
        // 持凭据者可高速重连放大。旧条目指向的 client_id 相同,而
        // `get_by_session` 会复核 sid 一致性,提前删除不影响正确性。
        if let Some((old, _)) = prev.as_ref() {
            self.by_session
                .remove_if(&old.session_id, |_k, v| v == &old.client_id);
        }
        self.by_session
            .insert(sess.session_id.clone(), sess.client_id.clone());
        // 替换(in-place)不改变 len,但首次插入会;统一重算最稳妥。
        self.publish_online();
        prev.map(|(s, _)| s)
    }

    pub fn get(&self, client_id: &str) -> Option<Arc<Session>> {
        self.map.get(client_id).map(|e| e.value().0.clone())
    }

    /// C2:按 session_id 取会话(裸模式/附加载体首帧路径)。
    ///
    /// 返回前复核 `sess.session_id` —— 索引可能在替换窗口内短暂指向
    /// 已被替换的旧会话,复核对调用方是不可见的正确性保证。
    pub fn get_by_session(&self, session_id: &str) -> Option<Arc<Session>> {
        let cid = self.by_session.get(session_id).map(|e| e.value().clone())?;
        let s = self.get(&cid)?;
        (s.session_id == session_id).then_some(s)
    }

    /// 移除会话,仅当当前注册的就是该会话(指针比对,防旧清理误删新会话)。
    /// remove_if 原子完成比对+删除,避免比对后、删除前新会话插入被误删。
    pub fn remove_if_current(&self, client_id: &str, sess: &Arc<Session>) {
        let was_current = self
            .map
            .get(client_id)
            .map(|e| Arc::ptr_eq(&e.value().0, sess))
            .unwrap_or(false);
        self.map
            .remove_if(client_id, |_k, (cur, _)| Arc::ptr_eq(cur, sess));
        if was_current {
            // 只删自己的索引条目,避免迟到清理误删已替换会话的索引
            self.by_session
                .remove_if(&sess.session_id, |_k, v| v == &sess.client_id);
        }
        // 无论是否真的移除都要发布:被替换的旧会话拆除时,
        // 当前值应仍是"新会话"的在线数(len 未变),写上不会错。
        self.publish_online();
    }

    pub fn count_online(&self) -> usize {
        self.map.len()
    }

    /// `by_session` 索引的条目数(**仅测试**用)。
    ///
    /// 必须直接看条目数:不能靠 `get_by_session` 断言 —— 它对残留条目也会
    /// 因 `s.session_id == session_id` 复核而返回 None,测不出内存泄漏。
    #[cfg(test)]
    pub fn by_session_len(&self) -> usize {
        self.by_session.len()
    }
}

impl Default for SessionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod online_gauge_tests {
    //! round-80 回归: `/metrics` 的 `rabbithole_clients_online` 必须反映
    //! 真实在线数。
    //!
    //! 修前只有拆除路径写 gauge、上线路径从不写,导致该值**恒为 0**
    //! (即使客户端已连上并在转发数据)。本套件用注入的计数器锁住
    //! "注册即上报、移除即上报"这条不变量。
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use tokio_util::sync::CancellationToken;

    /// 构造一个最小 Session(注册表只用 client_id / epoch)。
    fn sess(client_id: &str, epoch: u64) -> Arc<Session> {
        let (tx, _rx) = mpsc::channel(1);
        Session::new(
            client_id.to_string(),
            format!("sid-{client_id}-{epoch}"),
            epoch,
            CancellationToken::new(),
            tx,
        )
    }

    /// 带记录的注册表:每次 publish 把值写进 `last`。
    fn registry_with_probe() -> (SessionRegistry, Arc<AtomicUsize>) {
        let last = Arc::new(AtomicUsize::new(usize::MAX));
        let l = last.clone();
        let reg = SessionRegistry::with_online_gauge(Arc::new(move |n: usize| {
            l.store(n, AtomicOrdering::SeqCst);
        }));
        (reg, last)
    }

    // T-G1:注册一个客户端后,上报值必须是 1(修前这里是 0——上线不写)。
    #[test]
    fn register_publishes_online_count() {
        let (reg, last) = registry_with_probe();
        reg.register(sess("c1", 1));
        assert_eq!(
            last.load(AtomicOrdering::SeqCst),
            1,
            "注册后应立即上报在线数 1(修前上线路径不写 gauge,恒为 0)"
        );
        // 再注册一个不同客户端:2
        reg.register(sess("c2", 2));
        assert_eq!(
            last.load(AtomicOrdering::SeqCst),
            2,
            "第二个客户端上线后为 2"
        );
    }

    // T-G2:同一客户端重连(替换)不改变在线数。
    #[test]
    fn replace_keeps_count() {
        let (reg, last) = registry_with_probe();
        reg.register(sess("c1", 1));
        assert_eq!(last.load(AtomicOrdering::SeqCst), 1);
        // 同 client_id、新 epoch:替换而非新增
        reg.register(sess("c1", 2));
        assert_eq!(
            last.load(AtomicOrdering::SeqCst),
            1,
            "同一客户端替换会话,在线数仍为 1"
        );
    }

    // T-G3:移除会话后在线数归 0。
    #[test]
    fn remove_publishes_zero() {
        let (reg, last) = registry_with_probe();
        let s = sess("c1", 1);
        reg.register(s.clone());
        assert_eq!(last.load(AtomicOrdering::SeqCst), 1);
        reg.remove_if_current("c1", &s);
        assert_eq!(last.load(AtomicOrdering::SeqCst), 0, "拆除后应上报 0");
    }

    // T-G4:被替换的旧会话拆除时,不得把在线数错误写成 0。
    //
    // 这是修前的**第二个隐患**:拆除路径用 remove_if_current(比对失败、
    // 不删)后再 count_online(),虽然当下能算对,但顺序依赖调用点;
    // 现在统一由注册表在变更点发布,旧会话拆除时 len 仍是 1。
    #[test]
    fn stale_session_teardown_does_not_zero_count() {
        let (reg, last) = registry_with_probe();
        let old = sess("c1", 1);
        reg.register(old.clone());
        // 新会话顶替旧的
        reg.register(sess("c1", 2));
        assert_eq!(last.load(AtomicOrdering::SeqCst), 1);
        // 旧会话迟到的拆除:remove_if_current 比对失败(当前已是新会话)
        reg.remove_if_current("c1", &old);
        assert_eq!(
            last.load(AtomicOrdering::SeqCst),
            1,
            "旧会话拆除不得把在线数写成 0(新会话仍在线)"
        );
        // 且注册表里确实还是新会话
        assert_eq!(reg.count_online(), 1);
    }
}

#[cfg(test)]
mod session_index_tests {
    use super::*;

    fn make_sess(client_id: &str, session_id: &str, epoch: u64) -> Arc<Session> {
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        Session::new(
            client_id.to_string(),
            session_id.to_string(),
            epoch,
            tokio_util::sync::CancellationToken::new(),
            tx,
        )
    }

    /// 重连替换会话时,旧 session_id 的索引条目必须被摘掉。
    ///
    /// 修前 `register` 只 `insert` 新条目,注释称"旧会话的同名条目在替换时
    /// 被覆盖"——**这是错的**:每次认证都生成新的 UUID,旧 sid 是不同的键,
    /// 永远不会被同名覆盖;而 `remove_if_current` 在替换场景下
    /// `was_current=false` 也走不到清理分支。结果每次重连泄漏一条,
    /// 长期运行无界增长。
    #[test]
    fn register_evicts_previous_session_index() {
        let reg = SessionRegistry::new();
        let s1 = make_sess("c1", "sid-A", 1);
        assert!(reg.register(s1.clone()).is_none());

        // 重连:同一 client_id,新 sid
        let s2 = make_sess("c1", "sid-B", 2);
        let prev = reg.register(s2.clone());
        assert!(prev.is_some(), "替换必须返回旧会话");

        assert!(reg.get_by_session("sid-B").is_some(), "新会话可查到");
        // ★必须断言索引条目数:get_by_session 对残留条目也会因 sid 复核
        // 返回 None,只看它测不出泄漏(负向验证时实测不变红)。
        assert_eq!(
            reg.by_session_len(),
            1,
            "索引里只应剩最新一条;修前会残留旧 sid,每次重连泄漏一条"
        );
    }

    /// 反复重连不得让索引条目数持续增长。
    #[test]
    fn repeated_reconnect_does_not_grow_index() {
        let reg = SessionRegistry::new();
        for i in 0..50 {
            let s = make_sess("c1", &format!("sid-{i}"), i as u64 + 1);
            reg.register(s);
        }
        // 只剩最新一条
        assert!(reg.get_by_session("sid-49").is_some());
        assert_eq!(
            reg.by_session_len(),
            1,
            "50 次重连后索引必须恒为 1 条(修前会累积成 50 条)"
        );
    }
}

#[cfg(test)]
mod pending_expire_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering as AO};
    use std::sync::Arc;

    fn make_sess() -> Arc<Session> {
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        Session::new(
            "c".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        )
    }

    fn req(ttl_ms: u64, hook: Option<Box<dyn FnOnce() + Send>>) -> PendingRequest {
        PendingRequest {
            expires: Instant::now() + std::time::Duration::from_millis(ttl_ms),
            purpose: RequestPurpose::TcpPool { proxy_id: 1 },
            on_expire: hook,
        }
    }

    /// 过期条目被清理时,`on_expire` 必须被调用。
    ///
    /// 修前 `add_pending_request` 只 `retain` 删掉,不通知任何记账方;
    /// 而 `tcp_refill` 在签发前已 `inflight.fetch_add(1)`,于是每次过期都
    /// 让池永久少一个名额,几次之后再也签不出通道。
    #[tokio::test]
    async fn expired_entry_runs_hook() {
        let sess = make_sess();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        sess.add_pending_request(
            1,
            req(
                10,
                Some(Box::new(move || {
                    h.fetch_add(1, AO::SeqCst);
                })),
            ),
        )
        .await;
        // 等过期,再登记一条新请求触发清理
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        sess.add_pending_request(2, req(10_000, None)).await;
        assert_eq!(hits.load(AO::SeqCst), 1, "过期条目必须跑回收钩子");
    }

    /// 被 `invalidate_proxy_requests` 失效的条目也要跑钩子。
    #[tokio::test]
    async fn invalidated_entry_runs_hook() {
        let sess = make_sess();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        sess.add_pending_request(
            1,
            req(
                10_000,
                Some(Box::new(move || {
                    h.fetch_add(1, AO::SeqCst);
                })),
            ),
        )
        .await;
        sess.invalidate_proxy_requests(1).await;
        assert_eq!(hits.load(AO::SeqCst), 1, "被失效的条目必须跑回收钩子");
    }

    /// 过期后被 `take_pending_request` 消费,也要跑钩子。
    #[tokio::test]
    async fn taken_expired_entry_runs_hook() {
        let sess = make_sess();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        sess.add_pending_request(
            7,
            req(
                10,
                Some(Box::new(move || {
                    h.fetch_add(1, AO::SeqCst);
                })),
            ),
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        assert!(
            sess.take_pending_request(7).await.is_none(),
            "过期应返回 None"
        );
        assert_eq!(hits.load(AO::SeqCst), 1, "过期消费必须跑回收钩子");
    }

    /// `take_pending_request_quiet` **不得**跑钩子(调用方自行回收)。
    #[tokio::test]
    async fn quiet_take_does_not_run_hook() {
        let sess = make_sess();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        sess.add_pending_request(
            9,
            req(
                10_000,
                Some(Box::new(move || {
                    h.fetch_add(1, AO::SeqCst);
                })),
            ),
        )
        .await;
        sess.take_pending_request_quiet(9).await;
        assert_eq!(
            hits.load(AO::SeqCst),
            0,
            "quiet 版不得跑钩子,否则调用方会双减"
        );
    }

    /// 未过期的条目不受影响,钩子不得提前触发。
    #[tokio::test]
    async fn live_entry_does_not_run_hook() {
        let sess = make_sess();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        sess.add_pending_request(
            3,
            req(
                10_000,
                Some(Box::new(move || {
                    h.fetch_add(1, AO::SeqCst);
                })),
            ),
        )
        .await;
        sess.add_pending_request(4, req(10_000, None)).await;
        assert_eq!(hits.load(AO::SeqCst), 0, "未过期不得回收");
        assert!(sess.take_pending_request(3).await.is_some(), "未过期应可取");
    }
}

#[cfg(test)]
mod bounded_send_tests {
    use super::*;

    fn sess_with_queue(cap: usize) -> (Arc<Session>, tokio::sync::mpsc::Receiver<ServerMessage>) {
        let (tx, rx) = tokio::sync::mpsc::channel(cap);
        let s = Session::new(
            "c".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        (s, rx)
    }

    fn ping() -> ServerMessage {
        ServerMessage::Pong(rh_protocol::message::Pong {
            ts_ms: 0,
            probe: false,
        })
    }

    /// `send_bounded` 在队列满时必须**超时返回 false**,不得永久 park。
    ///
    /// 这是 A1/A2/A9 那批自锁修复的共同前提:控制读循环是 `queue_tx` 的
    /// 唯一消费者,循环里任何 `send().await` 在队列满时都会等自己,心跳与
    /// cancel 全部失联。`send_bounded` 用超时把它变成一次可失败的发送。
    #[tokio::test]
    async fn send_bounded_times_out_when_queue_full() {
        let (s, _rx) = sess_with_queue(1);
        // 填满队列(不消费)
        assert!(s.try_send_msg(ping()), "第一条应入队");
        assert!(!s.try_send_msg(ping()), "队列满应立即返回 false");

        let t0 = std::time::Instant::now();
        let ok = s
            .send_bounded(ping(), std::time::Duration::from_millis(120))
            .await;
        let el = t0.elapsed();
        assert!(!ok, "队列满时 send_bounded 必须返回 false");
        assert!(
            el >= std::time::Duration::from_millis(110),
            "应在超时后才返回(实际 {el:?})"
        );
        assert!(
            el < std::time::Duration::from_secs(2),
            "不得超时过久(实际 {el:?})"
        );
    }

    /// 队列有空间时 `send_bounded` 必须成功(不能因加了超时就误判失败)。
    #[tokio::test]
    async fn send_bounded_succeeds_when_space_available() {
        let (s, mut rx) = sess_with_queue(4);
        // 起个消费者把消息取走,保证 send 不会因无人收而卡住
        let consumer = tokio::spawn(async move {
            let mut n = 0;
            while rx.recv().await.is_some() {
                n += 1;
                if n == 1 {
                    return;
                }
            }
        });
        let ok = s
            .send_bounded(ping(), std::time::Duration::from_secs(1))
            .await;
        assert!(ok, "队列有空间时不得失败");
        let _ = consumer.await;
    }
}

#[cfg(test)]
mod pending_request_cleanup_tests {
    //! #9 回归:`add_pending_request` 的过期清扫改成 `BTreeMap::retain` 后,
    //! 语义必须完全不变 —— 过期项被摘除、钩子被调用、未过期项保留。
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn session() -> Arc<Session> {
        let (tx, _rx) = mpsc::channel(8);
        Session::new("c".into(), "s".into(), 1, CancellationToken::new(), tx)
    }

    fn req(expires_in: std::time::Duration, counter: Arc<AtomicUsize>) -> PendingRequest {
        PendingRequest {
            expires: Instant::now() + expires_in,
            purpose: RequestPurpose::TcpPool { proxy_id: 1 },
            on_expire: Some(Box::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
            })),
        }
    }

    /// 过期项的钩子必须被调用,条目必须被摘除。
    #[tokio::test]
    async fn expired_entries_removed_and_hook_called() {
        let sess = session();
        let hit = Arc::new(AtomicUsize::new(0));
        // 先塞一条已经过期的
        sess.pending_requests.lock().unwrap().insert(
            1,
            PendingRequest {
                expires: Instant::now() - std::time::Duration::from_secs(1),
                purpose: RequestPurpose::TcpPool { proxy_id: 1 },
                on_expire: Some({
                    let hit = hit.clone();
                    Box::new(move || {
                        hit.fetch_add(1, Ordering::SeqCst);
                    })
                }),
            },
        );
        // 再登记一条新的 → 触发清扫
        sess.add_pending_request(2, req(std::time::Duration::from_secs(60), hit.clone()))
            .await;

        assert_eq!(hit.load(Ordering::SeqCst), 1, "过期项的钩子必须被调用一次");
        let m = sess.pending_requests.lock().unwrap();
        assert!(!m.contains_key(&1), "过期项必须被摘除");
        assert!(m.contains_key(&2), "新登记的条目必须在表内");
    }

    /// 未过期项不得被误删、钩子不得被误调。
    #[tokio::test]
    async fn live_entries_preserved() {
        let sess = session();
        let hit = Arc::new(AtomicUsize::new(0));
        sess.add_pending_request(1, req(std::time::Duration::from_secs(60), hit.clone()))
            .await;
        sess.add_pending_request(2, req(std::time::Duration::from_secs(60), hit.clone()))
            .await;
        sess.add_pending_request(3, req(std::time::Duration::from_secs(60), hit.clone()))
            .await;
        assert_eq!(hit.load(Ordering::SeqCst), 0, "未过期项不得触发钩子");
        let m = sess.pending_requests.lock().unwrap();
        assert_eq!(m.len(), 3, "全部未过期项都必须保留");
    }

    /// 多条过期项:每条的钩子都要被调用,一条不漏。
    #[tokio::test]
    async fn multiple_expired_all_hooks_called() {
        let sess = session();
        let hit = Arc::new(AtomicUsize::new(0));
        for id in 1..=5u64 {
            sess.pending_requests.lock().unwrap().insert(
                id,
                PendingRequest {
                    expires: Instant::now() - std::time::Duration::from_secs(1),
                    purpose: RequestPurpose::TcpPool { proxy_id: 1 },
                    on_expire: Some({
                        let hit = hit.clone();
                        Box::new(move || {
                            hit.fetch_add(1, Ordering::SeqCst);
                        })
                    }),
                },
            );
        }
        sess.add_pending_request(9, req(std::time::Duration::from_secs(60), hit.clone()))
            .await;
        assert_eq!(hit.load(Ordering::SeqCst), 5, "5 条过期项必须各调一次钩子");
        let m = sess.pending_requests.lock().unwrap();
        assert_eq!(m.len(), 1, "只剩新登记的那条");
        assert!(m.contains_key(&9));
    }

    /// #9 基准(手动运行):在途表有 P 条时,单次登记耗时的变化。
    ///
    /// ```text
    /// cargo test -p rh-server --release pending_request_cleanup_tests::bench -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "耗时基准,手动运行(--ignored --nocapture)"]
    async fn bench_pending_cleanup_scaling() {
        for p in [10usize, 100, 500, 1000] {
            // 准备:表里 P 条未过期条目
            let sess = session();
            {
                let mut m = sess.pending_requests.lock().unwrap();
                for id in 0..p as u64 {
                    m.insert(
                        id,
                        PendingRequest {
                            expires: Instant::now() + std::time::Duration::from_secs(600),
                            purpose: RequestPurpose::TcpPool { proxy_id: 1 },
                            on_expire: None,
                        },
                    );
                }
            }
            let hit = Arc::new(AtomicUsize::new(0));
            let reps = 200;
            let t0 = std::time::Instant::now();
            for i in 0..reps as u64 {
                sess.add_pending_request(
                    p as u64 + i,
                    req(std::time::Duration::from_secs(600), hit.clone()),
                )
                .await;
            }
            let per = t0.elapsed() / reps;
            println!("P={p:>5}  add_pending_request={per:>12?}/次");
        }
    }

    /// 同一 id 重复登记:后写覆盖,且较早的过期堆项不得误删被覆写的新条目。
    #[tokio::test]
    async fn reinsert_same_id_overwrites() {
        let sess = session();
        let hit = Arc::new(AtomicUsize::new(0));
        // 先塞一条已过期的 id=1,再用更晚的过期时间覆写 id=1
        sess.pending_requests.lock().unwrap().insert(
            1,
            PendingRequest {
                expires: Instant::now() - std::time::Duration::from_secs(1),
                purpose: RequestPurpose::TcpPool { proxy_id: 1 },
                on_expire: Some({
                    let hit = hit.clone();
                    Box::new(move || {
                        hit.fetch_add(1, Ordering::SeqCst);
                    })
                }),
            },
        );
        sess.pending_requests
            .lock()
            .unwrap()
            .insert(1, req(std::time::Duration::from_secs(120), hit.clone()));
        // 触发清扫:旧堆项到期但 id=1 已被续期,绝不得误删或误调钩子
        sess.add_pending_request(2, req(std::time::Duration::from_secs(60), hit.clone()))
            .await;
        assert_eq!(
            hit.load(Ordering::SeqCst),
            0,
            "覆写后的新条目不得被旧堆项误伤"
        );
        let m = sess.pending_requests.lock().unwrap();
        assert_eq!(m.len(), 2, "id=1 与 id=2 均应保留");
        assert!(m.contains_key(&1));
    }
}
