//! 客户端会话:认证、配置同步应用、控制读写循环、数据通道建立。

use crate::config::ClientConfig;
use rh_protocol::message::{
    ApplyResult, ChannelEntity, ClientMessage, CreateDataChannel, DataChannelHello, Hello,
    ServerMessage, StartForward, StartVisitorRelay,
};
use rh_protocol::{frame, FrameType, ProxyKind, ProxySpec, VisitorSpec};
use rh_transport::BoxedIo;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// 会话级致命错误:重连再多次也不会有不同结果的失败。
///
/// # 为什么必须是类型而不是字符串
///
/// 修前 `main.rs` 用 `msg.contains("session rejected")` 判断要不要顶到最大
/// 退避,而那个串**只在 `dispatch_frame` 里产生**,并且:
///
/// * 握手阶段的真实措辞是 `server rejected: <code>: <msg>`
///   (`connect_and_run`)与 `hello rejected:` —— 都不含该串;
/// * `dispatch_frame` 产生的那个又被 `run_loop` 吞掉(`run_loop` 返回 `()`,
///   `connect_and_run` 恒 `Ok(())`),外层根本收不到。
///
/// 于是凭据错误仍按 1,2,4,...,60s 无限重试,「需人工修正凭据」的提示永不
/// 打印。字符串匹配本来就脆弱:改一句文案就静默失效,且没有任何编译期
/// 约束。这里改成**带 code 的错误类型**,由产生方直接标注,消费方只认
/// 变体 —— 文案怎么改都不会再影响判定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FatalKind {
    /// 服务端明确拒绝本次认证/报到(凭据错误、客户端被禁用等)。
    /// 携带服务端下发的错误码(`AUTH_FAILED` / `CLIENT_DISABLED` / …)。
    Rejected(String),
    /// 协议版本不兼容:重连也是同一个结果,必须升级其中一端。
    VersionMismatch,
}

impl FatalKind {
    /// 给运维看的处置建议(与错误码一一对应,不含任何猜测)。
    pub fn advice(&self) -> &'static str {
        match self {
            FatalKind::Rejected(code) if code == "CLIENT_DISABLED" => {
                "客户端已被控制台禁用:请启用该客户端,或换用其他 client_id"
            }
            FatalKind::Rejected(code) if code == "AUTH_FAILED" => {
                "认证被拒绝:请检查 client_id / secret 是否与服务端一致"
            }
            FatalKind::Rejected(_) => "服务端拒绝了本次会话:请检查客户端凭据与控制台状态",
            FatalKind::VersionMismatch => "协议版本不兼容:请升级客户端或服务端到同一版本",
        }
    }
}

impl std::fmt::Display for FatalKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FatalKind::Rejected(code) => write!(f, "rejected({code})"),
            FatalKind::VersionMismatch => f.write_str("version mismatch"),
        }
    }
}

/// 会话错误:要么致命(重连无用),要么是普通断线(重连有意义)。
#[derive(Debug)]
pub enum SessionError {
    /// 致命:调用方应顶到最大退避并给出醒目提示,而不是当作网络抖动。
    Fatal(FatalKind),
    /// 普通错误(网络、超时、IO):按退避重连即可。
    Transient(anyhow::Error),
}

impl SessionError {
    pub fn fatal_kind(&self) -> Option<&FatalKind> {
        match self {
            SessionError::Fatal(k) => Some(k),
            SessionError::Transient(_) => None,
        }
    }

    /// 构造致命错误(服务端拒绝)。
    fn rejected(code: impl Into<String>) -> Self {
        SessionError::Fatal(FatalKind::Rejected(code.into()))
    }
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SessionError::Fatal(k) => write!(f, "{k}"),
            SessionError::Transient(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for SessionError {}

impl From<anyhow::Error> for SessionError {
    fn from(e: anyhow::Error) -> Self {
        SessionError::Transient(e)
    }
}

/// 一次已建立会话的全部运行态。
/// [`ClientSession::try_send_msg_err`] 的失败原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrySendError {
    /// 队列已满:丢掉这条消息即可,会话应当继续。
    Full,
    /// 接收端已关闭:写侧任务已退出,会话应当结束。
    Closed,
}

pub struct ClientSession {
    pub cfg: Arc<ClientConfig>,
    pub session_id: String,
    pub heartbeat_s: u32,
    /// 控制写队列:**已编码的完整帧**(含头),发送侧直接 `write_all`。
    ///
    /// 修前队列存 `(FrameType, Vec<u8>)`(仅 payload),run_loop 再调
    /// `write_frame` → `encode_frame_bytes` 分配 `BytesMut` 并整包拷一遍。
    /// 现在序列化与成帧都只做一次,队列元素即可直接下发的 `Bytes`
    /// (引用计数移动,跨任务零拷贝)。
    pub send_tx: mpsc::Sender<bytes::Bytes>,
    pub cancel: CancellationToken,
    // 实体表
    /// N5:按 Arc 持有 —— open_data_channel 每条数据通道(TCP 池逐连接
    /// 签发 CREATE)都要 get().cloned(),修前在 proxies 锁的 guard 内
    /// 深克隆整份 ProxySpec(≈15+ 次分配)并拉长临界区。
    pub proxies: Mutex<HashMap<u64, std::sync::Arc<ProxySpec>>>,
    pub visitors: Mutex<HashMap<u64, VisitorSpec>>,
    /// visitor 监听任务登记表:visitor_id → 取消器 + 实际端口 + 退出通知。
    ///
    /// 修前这里只存 `CancellationToken`(名字是 `visitor_cancels`):
    /// `cancel()` 之后没有任何办法知道监听任务**何时**真正退出,于是
    /// ① 产品侧同端口重启只能靠 bind 重试硬吃 EADDRINUSE;
    /// ② 测试只能拿 connect 探针反复猜"关掉没有",而探针成功既可能来自
    /// 旧监听器未死、也可能来自别的接受者 —— 归因不了。
    /// 现在值里带 [端口](VisitorListener::port)与[退出通知](VisitorListener::exit),
    /// 两条都变成可等待的事实。
    pub visitor_listeners: Mutex<HashMap<u64, VisitorListener>>,
    /// 健康检查任务取消器。
    pub health_cancels: Mutex<HashMap<u64, CancellationToken>>,
    /// stcp/xtcp 等待配对的本地连接:user_conn_id → (连接本体, visitor_id, 登记时刻)。
    ///
    /// 第三个字段是**登记时刻**,TTL 淘汰由 [`ClientSession::waiting_sweeper`]
    /// 的单一后台任务按它判定;修前是每连接 spawn 一个 `sleep(10s)` 任务,
    /// 交付成功后无法 abort,只能空转到期后对已移除的 key 做一次无意义
    /// remove(高并发下任务数随连接数增长)。
    pub waiting: Mutex<HashMap<u64, WaitingEntry>>,
    /// XTCP 打洞成功后的直连多路复用:visitor_id → mux。
    pub punched: Mutex<HashMap<u64, Arc<rh_transport::Multiplexer>>>,
    /// 打洞事务保留 socket(候选与打洞同源)。每事务一个槽位队列:槽位在
    /// run_loop 收到 NatHolePrepare 时按到达顺序预留(先 visitor 后 proxy),
    /// on_prepare 就绪后回填;`None` = 该侧未就绪或上报失败。
    /// 角色由槽位序决定而非入池先后 —— 双端同进程时两个 prepare 并发处理,
    /// 完成顺序与 CONNECT 指令的到达顺序都不确定。
    pub nat_socks:
        Mutex<HashMap<String, std::collections::VecDeque<Option<Arc<tokio::net::UdpSocket>>>>>,
    /// A7:打洞成功的直连首帧凭据(visitor_id → auth)。与 `punched`
    /// (visitor_id → mux)同生命周期:每次打洞成功写入,替换 mux 时一并更新。
    pub punched_auth: Mutex<HashMap<u64, String>>,
    /// sudp 通道交付:visitor_id → sender。
    pub sudp_deliver: Mutex<HashMap<u64, mpsc::Sender<BoxedIo>>>,
    /// R1:实体启停的 FIFO 执行链(见 [`EntityOpChain`] / [`spawn_entity_op`])。
    pub entity_ops: EntityOpChain,
    pub mux: Arc<rh_transport::Multiplexer>,
    pub conn_counter: AtomicU64,
}

/// waiting 表条目:(本地连接, visitor_id, 登记时刻)。
pub type WaitingEntry = (tokio::net::TcpStream, u64, std::time::Instant);

/// 监听任务的退出闩锁。
///
/// 用 `watch` 而不是 `oneshot`:登记项在 `stop_visitor` 里被**取走**,
/// 之后表里就没有它了;而测试往往需要在 stop 之前先克隆一个 watcher,
/// 之后仍然等到**那一个**任务退出。`watch::Receiver` 可克隆,正好满足。
///
/// 信号本身就"发送端被 drop":监听任务把发送端持到函数返回(含 panic)
/// 为止,所以 `changed()` 返回 `Err` 的那一刻 = 任务已结束、listener 已
/// drop。不发送任何值(值类型是 `()`)。
pub type ListenerExit = watch::Receiver<()>;

/// 等一个监听任务退出,返回是否在 `budget` 内退出。
///
/// 语义边界:它证明的是**任务函数返回**(listener 随之 drop),不是
/// "端口在外部观测上已不可 connect" —— 后者还受内核 accept 队列残留
/// 影响。所以"已监听"的到达性检查仍然保留 connect 探针,但**只**做
/// 到达性,不自称证明"已关闭"。
pub async fn await_listener_exit(mut exit: ListenerExit, budget: Duration) -> bool {
    // `Err(RecvError)` = 发送端已 drop = 任务已结束。
    // 超时(`Elapsed`)→ false。任务主动发值(当前实现不发)→ `Ok(_)`,
    // 同样说明它跑到了收尾,但这里不据此返回,交给上面的 Err 分支 ——
    // 语义务必单一:只有"发送端消失"才算退出。
    matches!(
        tokio::time::timeout(budget, exit.changed()).await,
        Ok(Err(_))
    )
}

/// 一条 visitor 监听的登记项:取消器、**实际**监听端口、任务退出通知。
///
/// R4:`cancel()` 只表达意图,不保证监听器已经 drop。要断言"取消后监听
/// 必须关闭",必须能等到任务真的退出 —— 就是 [`Self::exit`]。
pub struct VisitorListener {
    /// 停止这条监听(幂等)。
    pub token: CancellationToken,
    /// 实际 bind 到的端口(`bind_port = 0` 时与 spec 不同)。
    /// R4 的一致性断言拿它比"表里说的端口"与"真在监听的端口"。
    pub port: u16,
    /// 监听任务的退出闩锁(见 [`ListenerExit`])。
    exit: ListenerExit,
}

impl VisitorListener {
    /// 登记一条监听(`exit` 的发送端由监听任务持有,任务结束即 drop)。
    pub fn new(token: CancellationToken, port: u16, exit: ListenerExit) -> Self {
        Self { token, port, exit }
    }

    /// 克隆一份退出闩锁(可在登记项被 stop 取走之后继续等待)。
    /// 目前只有测试需要(生产侧等的是"这一条"本身)。
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn exit_watcher(&self) -> ListenerExit {
        self.exit.clone()
    }

    /// 等待**这条**监听任务退出,返回是否在 `budget` 内退出。
    pub async fn await_exit(&mut self, budget: Duration) -> bool {
        await_listener_exit(self.exit.clone(), budget).await
    }
}

/// 一个已入链的实体启停操作:发起方等待它被执行(且执行完)。
///
/// R1:`spawn_entity_op` 的旧实现是 `spawn` + `Mutex` —— 只保证**互斥**,
/// 不保证**顺序**:tokio 不承诺唤醒顺序,两个已 spawn 的任务谁先拿到锁
/// 是调度器的自由。同一 visitor 的 sync 链与 update 链因此可能反序执行,
/// 于是陈旧 start 落在新 start 之后(旧 spec 的监听器成为孤儿)。
///
/// 生产路径不关心单条操作的完成时刻(入链即返回),票据的存在意义是让
/// **测试**能确定性地控制时序;故仅在测试构建里被读取。
#[cfg_attr(not(test), allow(dead_code))]
pub struct EntityOpTicket {
    /// 操作执行完毕(或链已关闭,操作被丢弃)。
    done: tokio::sync::oneshot::Receiver<()>,
}

#[cfg_attr(not(test), allow(dead_code))]
impl EntityOpTicket {
    /// 等待本操作执行完。返回 `false` 表示链已关闭、操作未被执行。
    pub async fn wait(self) -> bool {
        self.done.await.is_ok()
    }
}

/// R1:实体启停的 **FIFO** 执行链。
///
/// 单通道 + 单 worker:`send` 的返回就是"已入队",队列是 mpsc 的先进
/// 先出,worker 逐个 `await` 执行 —— 入链顺序严格等于执行顺序。
/// 修前 `spawn` + `Mutex` 只互斥不保序,反序执行是常态而非极端情况。
///
/// worker 懒启动(首次入链时才 `spawn`):`ClientSession` 的构造有若干
/// **非 async** 的调用点(测试里的 `bare_session`),构造期不能要求
/// tokio runtime。
pub struct EntityOpChain {
    tx: std::sync::Mutex<Option<mpsc::UnboundedSender<EntityOp>>>,
}

type EntityOp = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'static>>;

impl EntityOpChain {
    pub fn new() -> Self {
        Self {
            tx: std::sync::Mutex::new(None),
        }
    }

    /// 入链并拿到票据。票据 `wait()` 返回 `false` = 链已关闭、操作未执行。
    fn enqueue<F>(&self, op: F) -> EntityOpTicket
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let (done_tx, done) = tokio::sync::oneshot::channel();
        let boxed: EntityOp = Box::pin(async move {
            op.await;
            // 操作体跑完即通知(先发信号,再让局部变量自然 drop)
            let _ = done_tx.send(());
        });
        let mut slot = match self.tx.lock() {
            Ok(g) => g,
            // 毒化的锁:链本身没有跨 await 的不变式,取回内层即可。
            Err(p) => p.into_inner(),
        };
        let tx = slot.get_or_insert_with(|| {
            let (tx, mut rx) = mpsc::unbounded_channel::<EntityOp>();
            tokio::spawn(async move {
                // `recv` 逐个按入队顺序返回;执行期间的 await 天然把后续
                // 操作挡在队列里(不需要也不允许并行)。
                while let Some(op) = rx.recv().await {
                    op.await;
                }
            });
            tx
        });
        // 发送失败 → worker 已退出 → `boxed`(连同 done_tx)在此 drop,
        // 接收端立刻得到 Err,`wait` 返回 false。
        let _ = tx.send(boxed);
        EntityOpTicket { done }
    }
}

impl Default for EntityOpChain {
    fn default() -> Self {
        Self::new()
    }
}

/// waiting 表 TTL:语义不变(登记后 10s 未被配对即淘汰)。
pub const WAITING_TTL: Duration = Duration::from_secs(10);

/// TTL 清理扫描周期。取 1s:相对 10s TTL 足够细,单次扫描成本与条目数
/// 线性且无锁等待之外的额外开销。
const WAITING_SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// `stop_visitor` 等监听任务退出的上界。
///
/// 取消后任务需要被调度到才能看到 `cancelled()`;正常情况是毫秒级。
/// 1s 与 `start_with_retry` 的总预算(10 × 100ms)同量级:等不到就让
/// 后续 bind 重试去兜底,而不是把启停链无限期钉住。
///
/// `visitor_run::start` 替换"已 cancel 但未退出"的登记项时用同一个上界。
pub(crate) const VISITOR_STOP_WAIT: Duration = Duration::from_secs(1);

/// 在真实流之前回放一段残留字节(read_frame 缓冲丢失问题)。
pub use rh_transport::PrependedIo;

/// 当前自定义 DNS 服务器(见 dnsquery)。
pub fn dns_server() -> Option<std::sync::Arc<str>> {
    crate::dnsquery::server()
}

pub fn frame_type_of_client(m: &ClientMessage) -> FrameType {
    match m {
        ClientMessage::Hello(_) => FrameType::HELLO,
        ClientMessage::AuthResponse(_) => FrameType::AUTH_RESPONSE,
        ClientMessage::Ping(_) => FrameType::PING,
        ClientMessage::SyncRequest {} => FrameType::SYNC_REQUEST,
        ClientMessage::DataChannelHello(_) => FrameType::DATA_CHANNEL_HELLO,
        ClientMessage::ApplyResult(_) => FrameType::APPLY_RESULT,
        ClientMessage::UserConnect(_) => FrameType::USER_CONNECT,
        ClientMessage::HealthReport(_) => FrameType::HEALTH_REPORT,
        ClientMessage::NatHoleReport(_) => FrameType::NAT_HOLE_REPORT,
        ClientMessage::TunnelTrafficReport(_) => FrameType::TUNNEL_TRAFFIC_REPORT,
        ClientMessage::TunnelProbeReport(_) => FrameType::TUNNEL_PROBE_REPORT,
    }
}

/// 控制消息 → 完整帧字节(序列化 + 成帧各一次)。
///
/// 保留 [`frame::MAX_FRAME_LEN`] 校验,且**在成帧之前**判长度:超限载荷
/// 编码出去就是一个腐化帧(长度字段被截断),对端会以 `TooLarge` 关掉
/// 整条连接,不如本端直接拒绝。
///
/// 返回 `None` = 序列化失败或载荷超限(与修前 `unwrap_or_default()`
/// 一样按"发不出去"处理,调用方拿到 `false`)。
fn encode_control_frame(m: &ClientMessage) -> Option<bytes::Bytes> {
    let ty = frame_type_of_client(m);
    let payload = serde_json::to_vec(m).ok()?;
    if payload.len() > frame::MAX_FRAME_LEN {
        return None;
    }
    Some(frame::encode_frame_bytes(ty, &payload))
}

impl ClientSession {
    /// 登记一个等待配对的本地连接(带登记时刻,供 TTL 淘汰)。
    pub async fn insert_waiting(
        &self,
        user_conn_id: u64,
        conn: tokio::net::TcpStream,
        visitor_id: u64,
    ) {
        self.waiting
            .lock()
            .await
            .insert(user_conn_id, (conn, visitor_id, std::time::Instant::now()));
    }

    /// 取出一个等待中的连接(配对成功时调用)。
    pub async fn take_waiting(&self, user_conn_id: u64) -> Option<WaitingEntry> {
        self.waiting.lock().await.remove(&user_conn_id)
    }

    /// 等待项所属 visitor(仅需读 visitor_id 时用,避免取走连接)。
    pub async fn waiting_visitor(&self, user_conn_id: u64) -> Option<u64> {
        self.waiting
            .lock()
            .await
            .get(&user_conn_id)
            .map(|(_, v, _)| *v)
    }

    /// 放回等待项(打洞回退重放路径):保留原登记时刻,不重置 TTL。
    ///
    /// 这是**语义选择**:回退属于同一次用户连接的生命周期,重置 TTL 会
    /// 让它在打洞反复失败时无限续命,与修前的行为也不同(修前放回时
    /// 已经过了若干秒,剩余 TTL 变短)。
    pub async fn requeue_waiting(&self, user_conn_id: u64, entry: WaitingEntry) {
        self.waiting.lock().await.insert(user_conn_id, entry);
    }

    /// 淘汰超过 TTL 的等待项,返回淘汰数量。
    ///
    /// 修前每个连接 spawn 一个 `sleep(10s)` 任务:交付成功后任务无法
    /// abort,会活到 10s 才醒来对已移除的 key 做一次无意义 remove。
    /// 改成单一后台任务周期扫描后,任务数与连接数无关。
    pub async fn sweep_waiting(&self) -> usize {
        let now = std::time::Instant::now();
        let mut w = self.waiting.lock().await;
        let before = w.len();
        w.retain(|_, (_, _, at)| now.duration_since(*at) < WAITING_TTL);
        before - w.len()
    }

    /// 启动 waiting 表的 TTL 清理任务,返回其句柄(供调用方在会话结束时 abort)。
    ///
    /// 单一后台任务,与连接数无关。每 [`WAITING_SWEEP_INTERVAL`] 扫描一次,
    /// 淘汰登记超过 [`WAITING_TTL`] 的条目。
    pub fn spawn_waiting_sweeper(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let sess = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(WAITING_SWEEP_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                // 会话结束(或连接被丢弃)时随之退出,不 leak
                tokio::select! {
                    _ = sess.cancel.cancelled() => return,
                    _ = tick.tick() => {}
                }
                let evicted = sess.sweep_waiting().await;
                if evicted > 0 {
                    tracing::debug!(evicted, "waiting entries expired");
                }
            }
        })
    }

    pub async fn send_msg(&self, m: ClientMessage) -> bool {
        match encode_control_frame(&m) {
            Some(bytes) => self.send_tx.send(bytes).await.is_ok(),
            None => false,
        }
    }

    /// 同 [`Self::send_msg`],但**不等待队列容量**。
    ///
    /// ★专供 `run_loop` 的 `select!` 分支内联使用。
    ///
    /// 那个 select 的 `send_rx.recv()` 分支是 `send_tx` 的**唯一消费者**
    /// (grep 确认:`send_rx` 只在 `run_loop` 里被 `recv`,没有第二个消费方)。
    /// 所以只要在同一个 select 的其它分支里 `send().await`,队列(容量 256)
    /// 满时就会 park 在"等自己消费"上 —— 与服务端 A1 缺陷完全同形:
    /// select 不再回顶,读帧 / 写帧 / 心跳 / cancel 四条分支全部失联。
    ///
    /// 丢弃一条消息让调用方在**下一拍自愈**,远好于把整条会话钉死。
    #[cfg(test)]
    pub fn try_send_msg(&self, m: ClientMessage) -> bool {
        match encode_control_frame(&m) {
            Some(bytes) => self.send_tx.try_send(bytes).is_ok(),
            None => false,
        }
    }

    /// 同 [`Self::try_send_msg`],但区分「队列满」与「接收端已关闭」。
    ///
    /// 心跳路径需要这个区分:
    /// - `Full`  → 丢这一拍,会话继续(下一拍自愈);
    /// - `Closed` → 写侧任务已退出,会话确实该结束。
    fn try_send_msg_err(&self, m: ClientMessage) -> Result<(), TrySendError> {
        match encode_control_frame(&m) {
            Some(bytes) => self.send_tx.try_send(bytes).map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => TrySendError::Full,
                mpsc::error::TrySendError::Closed(_) => TrySendError::Closed,
            }),
            None => Err(TrySendError::Full), // 编码失败按"这条丢掉了"处理
        }
    }

    pub async fn next_conn_id(&self) -> u64 {
        self.conn_counter.fetch_add(1, Ordering::Relaxed) + 1
    }
}

/// 自动定容(round-10):协议基线 → 硬件上限三段中的前两段。
/// 返回 `(initial_k, hardware_cap)`;期望值来源优先级:显式配置 /
/// `RH_MUX_POOL_SIZE`(已由 config 归并为 `Some(n)`),其次 RTT 自适应
/// (round-77),最后协议基线。服务端上限在报到后收敛,K 恒在 [1,8]。
///
/// round-77:自动路径改为按**实测 RTT** 决定 K(而不是恒 1)。依据是
/// R3.1 多载体池结构化定容计划（区分 LAN 静态双载体与 WAN 弹性自愈起步：≥2 核 `K_init=3`、1 核 `2`）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PoolSizingPlan {
    pub initial_k: usize,
    pub min_k: usize,
    pub max_k: usize,
    pub hardware_cap: usize,
    pub is_wan: bool,
    pub elastic: bool,
}

impl PoolSizingPlan {
    /// 服务端收敛后的运行期控制隔离判定（R3.1）：
    /// - WAN 从 `final_k >= 2`（1 控制 + 1 数据）起立即隔离控制载体；
    /// - LAN `final_k == 2` 与显式 `mux_pool_size = 2` 不隔离，保 10GbE 聚合吞吐零回退；
    /// - 显式 `final_k >= 3` 继续隔离。
    #[inline]
    pub(crate) fn control_isolated(&self, final_k: usize) -> bool {
        final_k >= 3 || (self.is_wan && final_k >= 2)
    }

    /// 结合服务端下发的 `server_cap` 计算运行期有效弹性边界。
    #[inline]
    pub(crate) fn effective_bounds(&self, server_cap: usize) -> (usize, usize, bool) {
        let cap = server_cap.max(1);
        let eff_min = self.min_k.min(cap).max(1);
        let eff_max = self.max_k.min(cap).max(eff_min);
        let eff_elastic = self.elastic && eff_max > eff_min;
        (eff_min, eff_max, eff_elastic)
    }
}

/// 仅在 debug 构建下生效的 E2E 快速轮换时间旋钮（`RH_TEST_CARRIER_TIMING=fast`），
/// 供 `tests/e2e-carrier-rotation.sh` 拉起真实 `rh-server + rh-client` 双二进制在数秒内
/// 验证 Make-Before-Break 轮换、空闲流 FIN 冲刷与服务端 `TcpPool` 死流过滤闭环。
/// Release 构建中完全不编译，零运行期开销与零行为表面。
#[cfg(debug_assertions)]
fn debug_fast_carrier_timing_enabled() -> bool {
    std::env::var("RH_TEST_CARRIER_TIMING")
        .map(|v| v == "fast")
        .unwrap_or(false)
}

#[cfg(not(debug_assertions))]
#[inline]
fn debug_fast_carrier_timing_enabled() -> bool {
    false
}

/// 由 `ClientConfig` + 收敛后 `PoolSizingPlan` 构造传输层 `RuntimePoolConfig`（R3.1 / R3.3）。
/// 抽为纯函数以便单元测试直接锁定配置与环境变量到运行期策略的端到端贯通（杜绝假开关）。
pub(crate) fn build_runtime_pool_config(
    cfg: &ClientConfig,
    proxy_url_enabled: bool,
    plan: &PoolSizingPlan,
    final_k: usize,
    server_cap: usize,
) -> rh_transport::RuntimePoolConfig {
    let (eff_min, eff_max, eff_elastic) = plan.effective_bounds(server_cap);
    let cp = &cfg.carrier_pool;
    let mut rcfg = rh_transport::RuntimePoolConfig::new(final_k, server_cap);
    rcfg.is_wan = plan.is_wan;
    rcfg.health_probe = cp.health_probe && !proxy_url_enabled;
    rcfg.rotate_enabled = plan.is_wan && cp.rotate_enabled;
    rcfg.elastic = eff_elastic;
    rcfg.min_k = eff_min;
    rcfg.max_k = eff_max;
    rcfg.rotate_min_lifetime = Duration::from_secs(cp.rotate_min_secs);
    rcfg.rotate_max_lifetime = Duration::from_secs(cp.rotate_max_secs);
    rcfg.rotate_min_streams = cp.rotate_min_streams;
    rcfg.rotate_max_streams = cp.rotate_max_streams;
    #[cfg(debug_assertions)]
    if debug_fast_carrier_timing_enabled() && plan.is_wan {
        rcfg.timing = rh_transport::PoolTimingConfig {
            watch_tick: Duration::from_millis(50),
            rotate_cooldown: Duration::from_millis(100),
            emergency_cooldown: Duration::from_millis(100),
            dial_fail_backoff: Duration::from_millis(100),
            drain_settle_grace: Duration::from_millis(60),
            idle_fin_flush_grace: Duration::from_millis(40),
            ..rh_transport::PoolTimingConfig::default()
        };
        if cp.rotate_min_secs > 0 || cp.rotate_max_secs > 0 {
            rcfg.rotate_min_lifetime = Duration::from_millis(200);
            rcfg.rotate_max_lifetime = Duration::from_millis(200);
        }
    }
    rcfg
}

/// 低延迟下 K=1 快 8%、而 20ms 下 K=4 快 16%(§82),阈值见
/// [`rh_transport::carriers_for_rtt`]。
async fn sizing_plan_for(
    cfg: &ClientConfig,
    protocol: rh_transport::Protocol,
    server_addr: std::net::SocketAddr,
) -> PoolSizingPlan {
    sizing_plan_for_with_caps(
        cfg,
        protocol,
        crate::config::detect_hardware_cap(),
        crate::config::detect_wan_cap(),
        server_addr,
    )
    .await
}

/// [`sizing_plan_for`] 的异步测试包装（保留 `initial_k_for_async` 供既有测试无缝调用）。
#[cfg(test)]
pub(crate) async fn initial_k_for_async(
    cfg: &ClientConfig,
    protocol: rh_transport::Protocol,
    hardware_cap: usize,
    server_addr: std::net::SocketAddr,
) -> (usize, usize) {
    let p = sizing_plan_for_with_caps(
        cfg,
        protocol,
        hardware_cap,
        crate::config::detect_wan_cap(),
        server_addr,
    )
    .await;
    (p.initial_k, p.hardware_cap)
}

/// LAN/WAN 上限分离与弹性起步的异步定容实现（R3.1）：
/// - QUIC/KCP 与非 multiplex：恒 `1/1/1`, `is_wan=false, elastic=false`（跳过 RTT 探针）；
/// - 显式 `mux_pool_size = Some(n)`：固定 `K = n.clamp(1, 8)`, `is_wan=false, elastic=false`（跳过 RTT 探针）；
/// - 自动路径（`None`）：探测 RTT，LAN（`rtt_k < 4`）保持静态 `K`；WAN（`rtt_k >= 4`）在
///   `carrier_pool.elastic == true` 时以 `min_k`（≥2 核默认 `3`，1 控制 + 2 数据；1 核为 `2`，1 控制 + 1 数据；显式 `max_carriers` 可钳制默认下界）起步并弹性扩至 `max_k`（默认 `min(4, effective_cap)`）。
pub(crate) async fn sizing_plan_for_with_caps(
    cfg: &ClientConfig,
    protocol: rh_transport::Protocol,
    lan_cap: usize,
    wan_cap: usize,
    server_addr: std::net::SocketAddr,
) -> PoolSizingPlan {
    // 协议 gate **必须**在探测之前:quic/kcp 与非 multiplex 恒单载体,
    // 探测结果会被调用方直接丢弃。
    if !protocol.is_tcp_based() || !cfg.multiplex {
        return PoolSizingPlan {
            initial_k: 1,
            min_k: 1,
            max_k: 1,
            hardware_cap: lan_cap,
            is_wan: false,
            elastic: false,
        };
    }
    // 显式配置最高优先:不探测 RTT,也不再被本地硬件上限钳死(只受 [1,8]
    // 与服务端 max_carriers 约束),同时关闭弹性扩缩与 WAN 定时轮换。
    if let Some(n) = cfg.mux_pool_size {
        let k = n.clamp(1, 8);
        return PoolSizingPlan {
            initial_k: k,
            min_k: k,
            max_k: k,
            hardware_cap: lan_cap,
            is_wan: false,
            elastic: false,
        };
    }
    let proto_baseline = rh_transport::default_carriers(protocol);
    let rtt_k = if debug_fast_carrier_timing_enabled() {
        4
    } else {
        rh_transport::auto_carriers(
            server_addr,
            std::time::Duration::from_secs(2),
            cfg.proxy_url.clone(),
        )
        .await
    };
    resolve_auto_plan(rtt_k, proto_baseline, lan_cap, wan_cap, &cfg.carrier_pool)
}

/// 自动路径纯计算（R3.1）：区分 LAN（`<15ms`）静态双载体与 WAN（`>=15ms`）弹性起步。
pub(crate) fn resolve_auto_plan(
    rtt_k: usize,
    proto_baseline: usize,
    lan_cap: usize,
    wan_cap: usize,
    cp: &crate::config::CarrierPoolConfig,
) -> PoolSizingPlan {
    let is_wan = rtt_k >= 4;
    if !is_wan {
        let k = rtt_k.max(proto_baseline).min(lan_cap).clamp(1, 8);
        return PoolSizingPlan {
            initial_k: k,
            min_k: k,
            max_k: k,
            hardware_cap: lan_cap,
            is_wan: false,
            elastic: false,
        };
    }
    let effective_cap = wan_cap.max(lan_cap);
    let auto_max = 4usize.min(effective_cap).clamp(1, 8);
    if cp.elastic {
        let default_min = 3usize.min(effective_cap);
        let min_k = cp
            .min_carriers
            .unwrap_or_else(|| match cp.max_carriers {
                Some(explicit_max) => default_min.min(explicit_max),
                None => default_min,
            })
            .clamp(1, 8);
        let max_k = cp
            .max_carriers
            .unwrap_or_else(|| auto_max.max(min_k))
            .max(min_k)
            .clamp(min_k, 8);
        PoolSizingPlan {
            initial_k: min_k,
            min_k,
            max_k,
            hardware_cap: effective_cap,
            is_wan: true,
            elastic: max_k > min_k,
        }
    } else {
        PoolSizingPlan {
            initial_k: auto_max,
            min_k: auto_max,
            max_k: auto_max,
            hardware_cap: effective_cap,
            is_wan: true,
            elastic: false,
        }
    }
}

#[cfg(test)]
pub(crate) async fn initial_k_for_with_caps(
    cfg: &ClientConfig,
    protocol: rh_transport::Protocol,
    lan_cap: usize,
    wan_cap: usize,
    server_addr: std::net::SocketAddr,
) -> (usize, usize) {
    let p = sizing_plan_for_with_caps(cfg, protocol, lan_cap, wan_cap, server_addr).await;
    (p.initial_k, p.hardware_cap)
}

/// 纯函数(可单测):硬件上限由调用方注入,测试不依赖跑测机器的核数与
/// 网卡队列(≤3 核机器 cpu_cap=1,硬编码 tls K=2 的断言会假红)。
/// 生产入口 [`initial_k_for`] 传入真实探测值。
///
/// 本函数**不探测 RTT**(纯函数):只处理显式值与协议基线。RTT 自适应
/// 由 [`initial_k_for_with_caps`] 负责。仅供单测使用——生产路径已改走异步
/// 版本,故标 `cfg(test)` 避免 dead_code。
#[cfg(test)]
pub(crate) fn initial_k_for_with(
    cfg: &ClientConfig,
    protocol: rh_transport::Protocol,
    hardware_cap: usize,
) -> (usize, usize) {
    if !protocol.is_tcp_based() || !cfg.multiplex {
        return (1, hardware_cap);
    }
    if let Some(n) = cfg.mux_pool_size {
        return (n.clamp(1, 8), hardware_cap);
    }
    let protocol_baseline = rh_transport::default_carriers(protocol);
    (
        protocol_baseline.min(hardware_cap).clamp(1, 8),
        hardware_cap,
    )
}

/// 第三段收敛的纯函数(可单测):由成功报到载体的 `max_carriers` 计算
/// 最终 K;第二个返回值是"报到顺序尾部"的成员表下标(仅诊断/兼容既有
/// 断言——真正的摘除按身份走 [`plan_detach_set`],下标会随成员表压缩
/// 漂移)。
///
/// - `server_cap`:成功应答的最小上限;一个都没成功(旧服务端不回 ACK /
///   全部超时)时为 None → 按 1 处理(有意的保守行为:宁单不双)。
/// - 第二个返回值是"报到顺序尾部"的成员表下标,仅诊断/兼容既有断言——
///   真正的摘除按身份走 [`plan_detach_set`](保留额按表内成功数计,不按
///   位置取尾部),下标会随成员表压缩漂移。
fn plan_convergence(initial_k: usize, server_caps: &[usize]) -> usize {
    let server_cap = server_caps.iter().copied().min().unwrap_or(1);
    // 前缀始终保留至少一条(成员 0 = 控制流所在载体)
    initial_k.min(server_cap).clamp(1, 8)
}

/// C9:诊断/兼容既有断言的第二返回值(尾部成员下标)。生产调用方只取
/// final_k —— 修前生产路径每次调用都白白分配一个临时 Vec。
#[cfg(test)]
fn plan_convergence_diag(initial_k: usize, server_caps: &[usize]) -> (usize, Vec<usize>) {
    let final_k = plan_convergence(initial_k, server_caps);
    (final_k, (final_k..initial_k).collect())
}

/// 待摘除身份集合(round-10.1,纯函数):失败身份 ∪ 超出保留额的成功载体。
///
/// 保留额 = `final_k` 条载体,其中控制载体(`control_id`,必须存活)占一条,
/// 因此**非失败、非控制**的成员按成员表顺序保留前 `final_k - 1` 个,其余
/// 摘除。不能按 `member_ids.skip(final_k)` 取尾部:前缀内出现失败时
/// (initial_k=3、final_k=2、成员 2 失败而成员 3 成功)该式会把成功的
/// 成员 3 一并摘掉,物理载体只剩控制载体一条,且收敛只减不增无法补回。
/// 成员表顺序可能因 reaper 压缩/重拨补位与报到顺序不同,故按"当前表内
/// 成功数"计数而不用报到下标。`control_id` 同时从失败集合中剔除:成员表
/// 压缩后报到流可能落到控制载体上,该次报到必失败,摘除它等于关闭整条
/// 会话。结果去重并升序;调用方按逆序摘除。
///
/// 调用方传入的应是**存活**成员表(round-10.2 复核修复):dead-but-unreaped
/// 成员不得占用保留额,否则其后的健康成员会被误摘,而收敛只减不增、无法
/// 补回。两次收敛(初次/终态)都按同一口径取
/// [`rh_transport::Multiplexer::live_member_ids`]。
fn plan_detach_set(
    member_ids: &[u64],
    final_k: usize,
    failed_ids: &[u64],
    control_id: u64,
) -> Vec<u64> {
    let mut set: Vec<u64> = failed_ids.to_vec();
    // 控制载体若仍在表内,它已占一个保留名额(front 里的顺序不影响计数)。
    let control_present = member_ids.contains(&control_id);
    let keep_others = final_k.saturating_sub(usize::from(control_present));
    let mut kept = 0usize;
    for id in member_ids {
        if *id == control_id || failed_ids.contains(id) {
            continue;
        }
        if kept < keep_others {
            kept += 1;
        } else {
            set.push(*id);
        }
    }
    set.retain(|id| *id != control_id);
    set.sort_unstable();
    set.dedup();
    set
}

/// 初次收敛(round-10.2 复核修复):按 `final_k` 摘除失败身份与超出保留额
/// 的成功载体。保留额按**存活**成员计数([`rh_transport::Multiplexer::live_member_ids`]),
/// 与终态收敛同口径——dead-but-unreaped 成员不得占保留额,否则其后的健康
/// 成员会在初次收敛就被摘掉,而收敛只减不增,终态无法补回。返回实际成功
/// 摘除数。
async fn initial_convergence(
    mux: &rh_transport::Multiplexer,
    final_k: usize,
    failed_ids: &[u64],
    control_member_id: u64,
) -> usize {
    let to_detach = plan_detach_set(
        &mux.live_member_ids().await,
        final_k,
        failed_ids,
        control_member_id,
    );
    let mut detached = 0usize;
    for id in to_detach.into_iter().rev() {
        if mux.detach_carrier_by_id(id).await {
            detached += 1;
        }
    }
    detached
}

/// 终态收敛(round-10.2):detach 期间可能仍有补位落地(例如收敛前已在途、
/// 目标数检查前后脚到达的重拨)。重读成员表,按同一保留规则再摘除,最多
/// 3 轮;每轮留 50ms 给在途补位落地。返回实际成功摘除数。
///
/// 保留额必须按**存活**成员计数([`rh_transport::Multiplexer::live_member_ids`]):
/// 健康监视的 500ms 窗口内成员表可能仍含 dead-but-unreaped 成员;若按
/// `member_ids` 计数,保留额会被算给已死成员,从而误摘其后的健康成员
/// (终态 live 载体数 < final_k)。
async fn terminal_convergence(
    mux: &rh_transport::Multiplexer,
    final_k: usize,
    control_member_id: u64,
) -> usize {
    let mut detached = 0usize;
    for _ in 0..3 {
        let ids = mux.live_member_ids().await;
        let excess = plan_detach_set(&ids, final_k, &[], control_member_id);
        if excess.is_empty() {
            break;
        }
        for id in excess.iter().rev() {
            if mux.detach_carrier_by_id(*id).await {
                detached += 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    detached
}

/// 报到应答载荷判定(纯函数,便于单测):只有 `ok:true` 才算成功并返回
/// 服务端上限;`ok:false` 保留错误码用于日志;非法 JSON 归为坏报文。
/// 超时/非 ACK 帧/读错误在调用侧记日志并记录该次报到的载体身份,收敛时
/// 按身份摘除(round-10.1 起不再按成员下标摘除)。
#[derive(Debug, PartialEq)]
enum AckPayload {
    Ok(usize),
    Rejected(Option<String>),
    Bad(String),
}

fn parse_attach_ack_payload(p: &[u8]) -> AckPayload {
    match serde_json::from_slice::<rh_protocol::message::CarrierAttachAck>(p) {
        Ok(a) if a.ok => AckPayload::Ok(a.max_carriers.clamp(1, 8)),
        Ok(a) => AckPayload::Rejected(a.error_code),
        Err(e) => AckPayload::Bad(e.to_string()),
    }
}

/// 是否执行"服务端加密下发证书"的绑定校验。
///
/// 两个条件缺一不可:
/// - **协议必须是加密的**:明文 tcp/ws/kcp 根本没有 TLS 证书,服务端不会
///   下发该帧,要求它是纯粹的误伤。
/// - **本端必须是 `secret_verified`**:pin / CA 已在握手内完成认证,
///   insecure 是显式放弃;只有零配置档才把下发帧当作唯一信任来源。
///
/// 这两条都曾经写错过一次(`is_encrypted()` 单独用 → insecure 被误杀;
/// `secret_verified` 单独用 → 明文协议被误杀),故收敛成一个函数供
/// sink 安装点与校验点共用,避免两处判定再次漂移。
fn cert_binding_required(protocol: rh_transport::Protocol, secret_verified: bool) -> bool {
    protocol.is_encrypted() && secret_verified
}

/// 校验服务端加密下发的证书与本次 TLS 握手实际看到的一致。
///
/// 这是**唯一能挡住中间人转发**的检查:攻击者不知道 `secret`,因此无法
/// 伪造一段能解开的密文;它若用自己的证书冒充,解密结果与握手看到的
/// 对端证书不同,此处即失败。
///
/// **调用方只在 `tls.secret_verified` 时调用本函数**(见调用点注释):
/// pin / CA 已在握手内完成认证,insecure 则是显式放弃,都不该被这里
/// 的 fail-closed 误伤。
///
/// 三种情况必须区分清楚:
/// - 收到帧且解出的证书 == 对端证书 → 通过;
/// - 收到帧但解不开/不一致 → **拒绝连接**(有人在中间,或 secret 不符);
/// - 没收到帧(超时/旧服务端不下发)→ **拒绝连接**。
///
/// 第三条是**有意**的 fail-closed:中间人无法伪造/解密该帧,但它可以
/// *丢弃*该帧让比对被静默跳过——那正是可被主动利用的降级攻击。所以
/// "缺失"必须与"不一致"同等对待。
///
/// 代价:升级窗口内"新客户端 + 旧服务端"连不上(客户端日志会明确写出
/// 原因)。这是为堵住降级攻击付出的、有意接受的代价,不是缺陷。
async fn verify_server_cert(
    control: &mut (impl tokio::io::AsyncRead + Unpin),
    buf: &mut bytes::BytesMut,
    cfg: &ClientConfig,
    peer_cert: &Arc<std::sync::OnceLock<Vec<u8>>>,
) -> anyhow::Result<Vec<u8>> {
    use base64::Engine as _;
    // 短超时:该帧紧接 HELLO_ACK,不应久等。**超时即拒绝**(见下方 Err 分支)——
    // 不是"没收到就放过",否则中间人只要把这一帧拖住/丢掉就能让比对静默跳过。
    // 代价是升级窗口内"新客户端 + 旧服务端(不下发该帧)"会连不上,见调用点注释。
    let got = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        frame::read_frame(control, buf),
    )
    .await;
    let (ty, payload) = match got {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return Err(anyhow::anyhow!("读取证书下发帧失败: {e}")),
        Err(_) => {
            // 降级防护:本端已声明"靠 secret 验证对端"(secret_verified),
            // 此时**缺少**该帧必须视为失败。否则中间人只要丢弃这一帧
            // 就能让比对被静默跳过——那是可被主动利用的降级攻击。
            anyhow::bail!(
                "等待服务端证书下发帧超时:本端以 secret 验证对端身份,缺失该帧即拒绝连接\
                 (可能是旧服务端,或中间人丢弃了该帧)"
            );
        }
    };
    if ty != FrameType::SERVER_CERT {
        // 同理:声明了 secret 验证就不能接受"帧不存在"。旧服务端会在这里
        // 被明确拒绝(而不是静默降级),升级时客户端会看到明确原因。
        anyhow::bail!("期望服务端证书下发帧,实际收到 {ty:?}:无法验证对端身份,拒绝连接");
    }
    let msg: rh_protocol::message::ServerCert = serde_json::from_slice(&payload)?;
    let nonce_raw = base64::engine::general_purpose::STANDARD
        .decode(msg.nonce_b64.as_bytes())
        .map_err(|e| anyhow::anyhow!("证书下发帧 nonce 非法: {e}"))?;
    let nonce: [u8; 12] = nonce_raw
        .as_slice()
        .try_into()
        .map_err(|_| anyhow::anyhow!("证书下发帧 nonce 长度错误"))?;
    let ciphertext = base64::engine::general_purpose::STANDARD
        .decode(msg.cert_der_b64.as_bytes())
        .map_err(|e| anyhow::anyhow!("证书下发帧密文非法: {e}"))?;
    let sealed = rh_protocol::certprov::SealedCert { nonce, ciphertext };
    let seen = peer_cert
        .get()
        .ok_or_else(|| anyhow::anyhow!("未能取得本次 TLS 会话的对端证书,无法完成比对——拒绝连接"))?;
    let announced = compare_announced_cert(cfg.secret.as_bytes(), &sealed, seen)?;
    tracing::debug!("服务端证书比对通过");
    Ok(announced)
}

/// 比对"服务端加密自称的证书"与"握手实际看到的对端证书"。
///
/// 抽成独立函数是为了能对它做单元测试 —— 这是整套防中间人机制的唯一
/// 判据,必须能被精确验证(见本文件 tests 模块)。
fn compare_announced_cert(
    secret: &[u8],
    sealed: &rh_protocol::certprov::SealedCert,
    seen: &[u8],
) -> anyhow::Result<Vec<u8>> {
    let announced = rh_protocol::certprov::open_cert(secret, sealed).ok_or_else(|| {
        anyhow::anyhow!("服务端证书下发帧无法解密(secret 不符,或对端不是真服务端)——拒绝连接")
    })?;
    if announced != seen {
        anyhow::bail!(
            "服务端证书不一致:下发证书与 TLS 实际对端不同,可能存在中间人——拒绝连接\
             (下发 {} 字节,实际 {} 字节)",
            announced.len(),
            seen.len()
        );
    }
    Ok(announced)
}

/// 校验**每一条**载体的对端证书都与下发证书一致。
///
/// 修前只校验控制载体:`connect_pool` 为 K 条载体各做一次独立 TLS 握手
/// (LAN 默认 K=2, WAN ≥2 核默认 K_init=3),而 `peer_cert_sink` 是 `OnceLock` 只留首次写入 —— 附加载体
/// 的证书无人比对。中间人可**只截断附加载体**,控制流照常工作、不会察觉,
/// 而落到该载体上的数据已明文可读。
///
/// 任一载体不一致即整体失败(触发重连),绝不"只丢弃那条载体继续跑"——
/// 那等于把被截断的载体当作可用。
fn verify_all_carrier_certs(expected: &[u8], seen_all: &[Vec<u8>]) -> anyhow::Result<()> {
    if seen_all.is_empty() {
        anyhow::bail!("未能取得任何载体的对端证书:秘密验证模式下无法完成比对——拒绝连接");
    }
    for (i, seen) in seen_all.iter().enumerate() {
        if seen.as_slice() != expected {
            anyhow::bail!(
                "载体 #{i} 的服务端证书与下发证书不一致(下发 {} 字节,该载体 {} 字节),\
                 可能存在中间人截断了附加载体——拒绝连接",
                expected.len(),
                seen.len()
            );
        }
    }
    tracing::debug!(carriers = seen_all.len(), "全部载体证书比对通过");
    Ok(())
}

/// 运行期统一认证载体拨号器(R1.4):用于重拨补位、平滑轮换与弹性扩容。
/// 每次拨号使用独立局部 `OnceLock` 做 `secret_verified` 叶子证书一致性校验(不复用
/// 初始握手的 `peer_cert_all`,零内存增长),并通过底层 `YamuxMultiplexer::open_stream`
/// 发送 `HELLO { session_id, attach_auth }` 拿到 `CARRIER_ATTACH_ACK(ok: true)` 后
/// 才返回入池;任一步失败或被拒立即 `mux.shutdown()` 释放 driver 与 fd。
struct SessionCarrierDialer {
    base_tcfg: rh_transport::ClientTransportConfig,
    shards: usize,
    attach_payload: Arc<Vec<u8>>,
    announced_cert: Option<Arc<[u8]>>,
}

impl SessionCarrierDialer {
    async fn dial_and_attach(&self) -> std::io::Result<rh_transport::YamuxMultiplexer> {
        let mut tcfg = self.base_tcfg.clone();
        tcfg.peer_cert_sink = None;
        tcfg.peer_cert_sink_all = None;
        let cert_sink = self.announced_cert.as_ref().map(|_| {
            let sink = Arc::new(std::sync::OnceLock::new());
            tcfg.peer_cert_sink = Some(sink.clone());
            sink
        });

        let mux = rh_transport::dial_client_mux(&tcfg, self.shards)
            .await
            .map_err(|e| {
                std::io::Error::new(
                    e.kind(),
                    rh_transport::CarrierDialError::Transient(format!("carrier dial: {e}")),
                )
            })?;
        if let (Some(expected), Some(sink)) = (&self.announced_cert, &cert_sink) {
            let matched = sink
                .get()
                .is_some_and(|got| got.as_slice() == expected.as_ref());
            if !matched {
                tracing::warn!(
                    "carrier pool redial rejected: peer TLS certificate does not match session server certificate"
                );
                mux.shutdown();
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    rh_transport::CarrierDialError::CertMismatch,
                ));
            }
        }

        let mut s = match mux.open_stream().await {
            Ok(s) => s,
            Err(e) => {
                mux.shutdown();
                return Err(std::io::Error::other(
                    rh_transport::CarrierDialError::Transient(format!(
                        "carrier attach open stream: {e}"
                    )),
                ));
            }
        };
        if let Err(e) = frame::write_frame(&mut s, FrameType::HELLO, &self.attach_payload).await {
            let _ = s.shutdown().await;
            mux.shutdown();
            return Err(std::io::Error::other(
                rh_transport::CarrierDialError::Transient(format!(
                    "carrier attach hello write: {e}"
                )),
            ));
        }
        let mut abuf = bytes::BytesMut::with_capacity(512);
        let ack =
            tokio::time::timeout(Duration::from_secs(2), frame::read_frame(&mut s, &mut abuf))
                .await;
        let _ = s.shutdown().await;
        match ack {
            Ok(Ok((FrameType::CARRIER_ATTACH_ACK, p))) => match parse_attach_ack_payload(&p) {
                AckPayload::Ok(_cap) => Ok(mux),
                AckPayload::Rejected(code) => {
                    warn!(error_code = ?code, "runtime carrier attach rejected");
                    mux.shutdown();
                    let dial_err = if code.as_deref() == Some("POOL_FULL") {
                        rh_transport::CarrierDialError::PoolFull
                    } else {
                        rh_transport::CarrierDialError::Rejected(code)
                    };
                    Err(std::io::Error::other(dial_err))
                }
                AckPayload::Bad(e) => {
                    warn!(error = %e, "runtime carrier attach bad ack");
                    mux.shutdown();
                    Err(std::io::Error::other(
                        rh_transport::CarrierDialError::Transient(format!(
                            "carrier attach bad ack: {e}"
                        )),
                    ))
                }
            },
            other => {
                warn!(?other, "runtime carrier attach ack missing/timeout");
                mux.shutdown();
                Err(std::io::Error::other(
                    rh_transport::CarrierDialError::Transient(
                        "carrier attach ack missing/timeout".into(),
                    ),
                ))
            }
        }
    }

    fn into_pool_redial(self) -> rh_transport::PoolRedial {
        let this = Arc::new(self);
        Arc::new(move || {
            let dialer = this.clone();
            Box::pin(async move { dialer.dial_and_attach().await })
        })
    }
}

/// 建立:连接 → 控制流 → HELLO/挑战/应答 → 运行会话循环。
/// Err 返回触发外层重连。
#[cfg_attr(not(test), allow(dead_code))]
pub async fn connect_and_run(
    cfg: Arc<ClientConfig>,
    shutdown: CancellationToken,
) -> Result<(), SessionError> {
    connect_and_run_with_tunnel(cfg, shutdown, None).await
}

/// 带进程级 `TunnelRuntime` 的会话入口：控制面瞬断只解绑 `send_tx`，不中断存量直连数据面。
pub async fn connect_and_run_with_tunnel(
    cfg: Arc<ClientConfig>,
    shutdown: CancellationToken,
    tunnel: Option<Arc<crate::tunnel::TunnelRuntime>>,
) -> Result<(), SessionError> {
    match connect_and_run_inner(cfg, shutdown, tunnel).await {
        Ok(()) => Ok(()),
        Err(e) => match e.downcast::<SessionError>() {
            Ok(sess_err) => Err(sess_err),
            Err(other) => Err(SessionError::Transient(other)),
        },
    }
}

/// 把「服务端拒绝」包成带类型的错误(内层用它 bail,外层 downcast 还原)。
fn reject(code: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(SessionError::rejected(code))
}

/// 从 ERROR 帧载荷里取错误码。
///
/// 服务端统一用 `ServerMessage::Error` 信封(`send_error` 写的是
/// `serde_json::to_vec(&ServerMessage::Error(..))`),所以先按信封解;
/// 解不出再退一步按裸 `ErrorMessage` 解(兼容只写裸结构的老服务端),
/// 都失败才落到 `UNKNOWN`。**绝不因为解析失败就丢掉错误码** —— 上层靠它
/// 区分「凭据错」与「客户端被禁用」。
fn parse_error_code(payload: &[u8]) -> String {
    if let Ok(ServerMessage::Error(e)) = serde_json::from_slice::<ServerMessage>(payload) {
        return e.code;
    }
    if let Ok(e) = serde_json::from_slice::<rh_protocol::message::ErrorMessage>(payload) {
        return e.code;
    }
    "UNKNOWN".to_string()
}

/// 把「版本不兼容」包成带类型的错误。
fn reject_version() -> anyhow::Error {
    anyhow::Error::new(SessionError::Fatal(FatalKind::VersionMismatch))
}

/// 仅测试编译的运行期池参数覆盖钩子（R3.4 环回缩放时间集成测试专用，生产构建不存在）。
#[cfg(test)]
type TestPoolOverrideFn = Box<
    dyn FnOnce(&mut rh_transport::RuntimePoolConfig, &Arc<rh_transport::Multiplexer>)
        + Send
        + 'static,
>;
#[cfg(test)]
static TEST_RUNTIME_POOL_OVERRIDE: std::sync::Mutex<Option<TestPoolOverrideFn>> =
    std::sync::Mutex::new(None);
#[cfg(test)]
static TEST_RUNTIME_POOL_OVERRIDE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
fn set_test_runtime_pool_override(f: TestPoolOverrideFn) {
    *TEST_RUNTIME_POOL_OVERRIDE.lock().unwrap() = Some(f);
}

#[cfg(test)]
fn take_test_runtime_pool_override() -> Option<TestPoolOverrideFn> {
    TEST_RUNTIME_POOL_OVERRIDE.lock().unwrap().take()
}

async fn connect_and_run_inner(
    cfg: Arc<ClientConfig>,
    shutdown: CancellationToken,
    tunnel: Option<Arc<crate::tunnel::TunnelRuntime>>,
) -> anyhow::Result<()> {
    // 解析服务端地址(issue #2):IP 直连快路径零开销;域名经
    // forward::resolve(TTL 缓存/自定义 DNS)。放在重连循环**内部**:
    // 每次重连重新解析,服务端换 IP 后 ≤TTL 内跟上;DNS 故障是瞬态
    // 错误,按 session error 退避重连(负缓存 5s 防止打满解析超时)。
    let server = cfg.resolve_server_addr().await?;
    let mut tcfg = cfg.transport_cfg(&server)?;
    // 证书比对用:记录本次连接实际看到的对端证书(仅加密协议有意义)。
    // 必须逐次新建(不是复用):重连要对当前这次握手的证书做比对。
    //
    // 只在 `secret_verified` 时装 sink:那是唯一会读它的路径(见下方
    // verify_server_cert 调用点)。pin/CA/insecure 下装了也没人读,却要求
    // 传输层每种载体都支持写 sink —— quic 曾因没写而让默认配置无法连接。
    let peer_cert: Arc<std::sync::OnceLock<Vec<u8>>> = Arc::new(std::sync::OnceLock::new());
    // 多载体:记录**每一条**载体的对端证书,报到阶段逐条比对。
    // 只记控制载体(上面的 OnceLock)时,中间人可只截断附加载体 TLS,
    // 读走落到该载体的数据明文。
    let peer_cert_all: Arc<std::sync::Mutex<Vec<Vec<u8>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    if cert_binding_required(tcfg.protocol, tcfg.tls.secret_verified) {
        tcfg.peer_cert_sink = Some(peer_cert.clone());
        tcfg.peer_cert_sink_all = Some(peer_cert_all.clone());
    }
    // 三段式定容(round-10 / R3.1):显式值/协议基线/LAN-WAN 弹性起步先过本地上限,
    // 报到后再按服务端应答收敛。QUIC/KCP 与非 multiplex 不建池(恒单载体)。
    let plan = sizing_plan_for(&cfg, tcfg.protocol, tcfg.server_addr).await;
    let hardware_cap = plan.hardware_cap;
    let initial_k = if tcfg.protocol.is_tcp_based() && tcfg.multiplex {
        plan.initial_k
    } else {
        1
    };
    if tcfg.protocol.is_tcp_based()
        && tcfg.multiplex
        && !plan.is_wan
        && cfg.mux_pool_size.is_none()
        && cfg.carrier_pool.elastic
        && (cfg.carrier_pool.min_carriers.is_some() || cfg.carrier_pool.max_carriers.is_some())
    {
        static NON_WAN_BOUNDS_WARNED: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        if !NON_WAN_BOUNDS_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
            warn!(
                min_carriers = ?cfg.carrier_pool.min_carriers,
                max_carriers = ?cfg.carrier_pool.max_carriers,
                "non-WAN mode (LAN RTT < 15ms or RTT probe fallback): elastic carrier_pool min_carriers/max_carriers are not enabled"
            );
        }
    }
    // 多载体拨池(round-9 §3.2):carriers>1 时拨 K 条物理连接轮转分派;
    // K=1 走原 connect(红线:K=1 路径零回退,不建池、shard 仍为 4)。
    let mux = if initial_k > 1 {
        rh_transport::connect_pool(&tcfg, initial_k).await?
    } else {
        rh_transport::connect(&tcfg).await?
    };
    // RAII 关停守卫:无论握手阶段早退还是 run_loop 退出,都立即显式关停
    // YamuxPool / 单载体 Yamux driver 与物理 socket,杜绝旧会话跨重连滞留或重拨。
    struct MuxShutdownGuard(Arc<rh_transport::Multiplexer>);
    impl Drop for MuxShutdownGuard {
        fn drop(&mut self) {
            self.0.shutdown_all();
        }
    }
    let _mux_guard = MuxShutdownGuard(mux.clone());
    // 控制流的落点身份(round-10.1):收敛阶段绝不可摘除该载体——成员表
    // 压缩后轮转集合收缩,报到流可能落到控制载体上(服务端不会把它当报到流,
    // 该次报到必超时),若按失败身份摘除就会关闭整条会话。
    let (mut control, control_member_id) = mux.open_stream_tagged().await?;
    // HELLO
    let hostname = hostname_or_unknown();
    let hello = Hello {
        client_id: cfg.client_id.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        hostname,
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        capabilities: vec![
            "tcp",
            "udp",
            "http",
            "https",
            "stcp",
            "sudp",
            "xtcp",
            "tcpmux",
            rh_protocol::CAPABILITY_DIRECT_TUNNEL,
            rh_protocol::CAPABILITY_REVERSE_SHARED_RELAY,
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        // 首条连接:无会话归属,走完整挑战应答认证(附加载体报到见下方)
        session_id: None,
        attach_auth: None,
        reported_ips: Vec::new(),
    };
    frame::write_frame(&mut control, FrameType::HELLO, &serde_json::to_vec(&hello)?).await?;
    let mut buf = bytes::BytesMut::with_capacity(1024);
    // 挑战或错误
    let (ty, payload) = tokio::time::timeout(
        Duration::from_secs(10),
        frame::read_frame(&mut control, &mut buf),
    )
    .await
    .map_err(|_| anyhow::anyhow!("hello timeout"))??;
    match ty {
        FrameType::ERROR => {
            return Err(reject(parse_error_code(&payload)));
        }
        FrameType::AUTH_CHALLENGE => {
            let ch: rh_protocol::message::AuthChallenge = serde_json::from_slice(&payload)?;
            let auth = hmac_hex(
                cfg.secret.as_bytes(),
                &format!("rh2:{}:{}", cfg.client_id, ch.nonce),
            );
            // 裸帧携带 AuthResponse 本体(非 ClientMessage 信封)
            let resp = rh_protocol::message::AuthResponse {
                client_id: cfg.client_id.clone(),
                auth,
            };
            frame::write_frame(
                &mut control,
                FrameType::AUTH_RESPONSE,
                &serde_json::to_vec(&resp)?,
            )
            .await?;
        }
        other => anyhow::bail!("unexpected first frame {other:?}"),
    }
    // HELLO_ACK(或错误)
    let (ty, payload) = tokio::time::timeout(
        Duration::from_secs(10),
        frame::read_frame(&mut control, &mut buf),
    )
    .await
    .map_err(|_| anyhow::anyhow!("ack timeout"))??;
    if ty == FrameType::ERROR {
        // ★服务端发的是 **`ServerMessage::Error` 信封**(`{"Error":{...}}`),
        // 不是裸 `ErrorMessage`。修前这里按裸结构反序列化,必然失败,于是
        // 每一例拒绝都退化成 `server error (unparsable)` —— 错误码丢失,
        // 上层也就无法区分「凭据错」和「客户端被禁用」。
        //
        // 与上面 HELLO 首帧的错误分支保持同一解析方式(先信封、再兜底)。
        let code = parse_error_code(&payload);
        return Err(reject(code));
    }
    if ty != FrameType::HELLO_ACK {
        anyhow::bail!("expected HELLO_ACK, got {ty:?}");
    }
    let ack: rh_protocol::message::HelloAck = serde_json::from_slice(&payload)?;
    if !ack.ok {
        // 报到被拒:error_code 与 ERROR 帧同源,按致命处理
        let code = ack
            .error_code
            .clone()
            .map(|c| c.to_string())
            .unwrap_or_else(|| "UNKNOWN".to_string());
        return Err(reject(code));
    }
    let session_id = ack.session_id.clone().unwrap_or_default();
    // 证书下发校验:服务端用 secret 派生的密钥把它的 TLS 证书加密发来,
    // 解出后与本次握手"实际看到的对端证书"逐字节比对。
    // 不一致 = 有人在中间转发(它拿不出用真 secret 加密的真证书),必须断开。
    //
    // **只在 `secret_verified` 时做**,这不是为了省事,而是这个检查的
    // 契约只在那一档成立:
    // - pin / trusted_ca:握手本身已经把对端钉死或验过 CA,下发帧是冗余的
    //   附加证明。对它做 fail-closed 只会让**没有该帧的旧服务端**被新客户端
    //   无故拒绝,并不增加任何安全性。
    // - insecure:客户端已显式声明不做校验,再强制一个校验只会自相矛盾。
    // - secret_verified:握手阶段**什么都没验**(见 tls.rs 的 NoVerify),
    //   下发帧是唯一的信任来源。此时缺帧必须拒绝 —— 否则中间人只要丢弃
    //   这一帧就能让比对静默跳过,那是可被主动利用的降级攻击。
    //
    // **缺失该帧即拒绝连接**,不是放行。本端以 secret 验证对端身份时,
    // 下发帧是唯一的信任来源(握手阶段什么都没验);中间人虽伪造不了它,
    // 却能把它丢弃,从而让比对被静默跳过 —— 那是可被主动利用的降级攻击。
    //
    // 有意代价:升级窗口内**新客户端 + 旧服务端**(旧版不下发该帧)会连不上,
    // 客户端会明确报"缺失该帧即拒绝连接"并重连退避。要连上只能二选一:
    // 升级服务端,或在客户端显式配 pin / trusted_ca / insecure 换用别的
    // 信任来源。**不得**为了让旧服务端能连而把这里改成 fail-open。
    //
    // 历史:这里曾用 `is_encrypted()` 判定,导致 insecure 的客户端也被
    // fail-closed 打死(E2E 的 quic/tls/wss 用例正是踩在这里)。
    // 下发的证书(用于逐条载体校验;仅 secret_verified 有)
    let mut announced_cert: Option<Vec<u8>> = None;
    if cert_binding_required(tcfg.protocol, tcfg.tls.secret_verified) {
        announced_cert = Some(verify_server_cert(&mut control, &mut buf, &cfg, &peer_cert).await?);
    }
    // R1.4:全量载体证书绑定校验前移至并发发送 `HELLO{attach_auth}` 之前。
    // `connect_pool` 返回时全部初始载体的 TLS 握手与 `peer_cert_all` 均已完成;
    // 先验真证书再发 `attach_auth`,杜绝 MITM 截断附加载体提前窃取会话凭据。
    if let Some(expected) = announced_cert.as_ref() {
        let seen_all = peer_cert_all.lock().map(|v| v.clone()).unwrap_or_default();
        verify_all_carrier_certs(expected, &seen_all)?;
    }
    info!(server = %cfg.server_addr, session = %session_id, "connected");
    if tcfg.proxy_url.is_some() {
        static PROXY_PROBE_WARNED: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        if !PROXY_PROBE_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
            warn!("proxy_url enabled: TCP_INFO health probe disabled (socket terminates at proxy)");
        }
    }

    // 附加载体报到(round-9 §3.5 / round-10 §2.3.4):池化多载体时,其余
    // K-1 条物理连接需向服务端声明归属(各自首流写 HELLO{session_id},
    // 服务端据此把连接聚合进会话池),并在同一流上读服务端应答以确定
    // 最终 K。控制流已占用轮转序号 0,此后第 i 次 open_stream 通常落在
    // 第 i 个成员;但报到窗口内若某成员死亡被剔除/重拨,轮转集合收缩,
    // 第 i 次 open 可能落到别的成员——因此**失败下标不能当作成员表下标**
    // (复核 finding 4)。失败按身份记录,收敛阶段据此精确摘除,并额外
    // 保留 final_k 条成功载体(见 [`plan_detach_set`])。
    // 尽力而为:单条失败/超时不阻断主会话。
    //
    // ★报到改为并发(`buffer_unordered`),收集容器必须是并发安全的。
    // 用 `Mutex<Vec<_>>` 而不是原子计数:需要保留每个失败载体的**身份**
    // (`member_id`),收敛阶段据此精确摘除。
    //
    // 顺序语义:`server_caps` 的顺序不参与语义(`plan_convergence` 只看
    // `min()`);`failed_ids` 在 `plan_detach_set` 里只做 `contains` 与
    // 并集,同样与顺序无关(结果最终 `sort_unstable` + `dedup`)。
    // 因此并发写入导致的顺序不确定不影响任何下游判定。
    let server_caps: std::sync::Mutex<Vec<usize>> = std::sync::Mutex::new(Vec::new());
    // 报到失败/被拒/超时的载体身份(round-10.1):身份在下标漂移(成员表
    // 压缩、重拨补位)下仍稳定,收敛阶段据此精确摘除。open_stream_tagged
    // 本身失败时无法得知落点,不记 id(该载体可能仍健康)。
    let failed_ids: std::sync::Mutex<Vec<u64>> = std::sync::Mutex::new(Vec::new());
    let mut attach_payload: Option<Arc<Vec<u8>>> = None;
    // `initial_k == 1` 时 `connect_stream_pool` 回落单载体 `MultiplexerInner::Yamux`(无池、无 health_watch),
    // 故仅多载体池路径需要收敛与 `activate_runtime_pool`;若多载体收敛至 `final_k == 1`,仍走下方
    // `activate_runtime_pool(..., dialer=None, final_k=1)` 锁定控制宿主并维持无重拨。
    if initial_k > 1 {
        // B9:报到流必须证明持有 secret —— 仅凭明文 session_id 即可聚合
        // 会把"id 泄漏"升级为"会话池被混入"。
        let attach_auth = attach_hmac(cfg.secret.as_bytes(), &session_id);
        let attach = Hello {
            client_id: cfg.client_id.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            hostname: hostname_or_unknown(),
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            capabilities: Vec::new(),
            session_id: Some(session_id.clone()),
            attach_auth: Some(attach_auth),
            reported_ips: Vec::new(),
        };
        let payload = std::sync::Arc::new(serde_json::to_vec(&attach)?);
        attach_payload = Some(payload.clone());
        // ★并发报到。
        //
        // 修前逐条 `open_stream_tagged` → 写 HELLO → 等 ACK(最多 2s),
        // K 条载体串行累加。`initial_k` 在 LAN 默认 2、WAN ≥2 核默认 3,显式配置可达 8;
        // 一条卡住就拖住后续所有载体,进而拖住整个会话建立 —— 这是
        // **连接建立路径**,直接决定重连速度。
        //
        // 并发度上限 4,与 `initial_k` 的 clamp 上限一致(见
        // `plan_convergence` 的 `clamp(1, 8)` 与池化定容逻辑),再高没有
        // 更多载体可报到。
        use futures::stream::StreamExt as _;
        futures::stream::iter(1..initial_k)
            .map(|i| {
                let mux = mux.clone();
                let payload = payload.clone();
                let server_caps = &server_caps;
                let failed_ids = &failed_ids;
                async move {
                    let (mut s, member_id) = match mux.open_stream_tagged().await {
                        Ok(v) => v,
                        Err(e) => {
                            warn!(carrier = i, error = %e, "pool carrier attach failed (open stream)");
                            return;
                        }
                    };
                    if frame::write_frame(&mut s, FrameType::HELLO, &payload)
                        .await
                        .is_err()
                    {
                        warn!(
                            carrier = i,
                            member_id, "pool carrier attach failed (hello write)"
                        );
                        failed_ids
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(member_id);
                        let _ = s.shutdown().await;
                        return;
                    }
                    let mut abuf = bytes::BytesMut::with_capacity(512);
                    let ack = tokio::time::timeout(
                        Duration::from_secs(2),
                        frame::read_frame(&mut s, &mut abuf),
                    )
                    .await;
                    match ack {
                        Ok(Ok((FrameType::CARRIER_ATTACH_ACK, p))) => {
                            match parse_attach_ack_payload(&p) {
                                AckPayload::Ok(cap) => server_caps
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .push(cap),
                                AckPayload::Rejected(code) => {
                                    warn!(
                                        carrier = i,
                                        member_id,
                                        error_code = ?code,
                                        "pool carrier attach rejected"
                                    );
                                    failed_ids
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(member_id);
                                }
                                AckPayload::Bad(e) => {
                                    warn!(
                                        carrier = i,
                                        member_id,
                                        error = %e,
                                        "bad carrier attach ack"
                                    );
                                    failed_ids
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(member_id);
                                }
                            }
                        }
                        other => {
                            // 旧服务端(不回 ACK)走这里:该载体无法确认已聚合,
                            // 按失败处理并摘除(§2.2);不阻断主会话。
                            warn!(
                                carrier = i,
                                member_id,
                                ?other,
                                "carrier attach ack missing/timeout"
                            );
                            failed_ids
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push(member_id);
                        }
                    }
                    // 报到完成即 FIN;物理载体在收敛后按需 detach。
                    let _ = s.shutdown().await;
                }
            })
            .buffer_unordered(4)
            .collect::<Vec<()>>()
            .await;
    }
    let server_caps = server_caps.into_inner().unwrap_or_else(|e| e.into_inner());
    let failed_ids = failed_ids.into_inner().unwrap_or_else(|e| e.into_inner());
    // 服务端上限 = 成功报到载体的最小值;一个都没成功(旧服务端/全拒)
    // 按 1 处理——有意的保守行为(见兼容说明)。
    let final_k = plan_convergence(initial_k, &server_caps);
    let server_cap = server_caps.iter().copied().min().unwrap_or(1);
    // 每载体 shard 在拨号时按 initial_k 固化(见 connect_stream_pool);
    // 收敛保留控制载体 + (final_k-1) 个成功载体、不重建,故此处记录实际
    // 生效值。从 initial_k>1 收敛到 1 时沿用初始 shard(max(1, 4/initial_k)):
    // 载体 Worker 已 spawn,重建会拆掉控制流所在的载体 0,代价远超收益
    // (README 定容段)。
    // round-47:此处**不再**自行计算 shard 数。日志值改为从 `mux` 读实际
    // spawn 的数量(`mux.shard_workers()`)，见下方 info!。
    let shard_workers = mux.shard_workers().await.unwrap_or(0);

    let (effective_min_k, effective_max_k, effective_elastic) = plan.effective_bounds(server_cap);
    // `initial_k == 1` 时 `connect_stream_pool` 回落单载体 `MultiplexerInner::Yamux`(无池、无 health_watch),
    // 故仅多载体池路径需要收敛与 `activate_runtime_pool`;若多载体收敛至 `final_k == 1`,仍走下方
    // `activate_runtime_pool(..., dialer=None, final_k=1)` 锁定控制宿主并维持无重拨。
    if initial_k > 1 {
        // 先收缩分派集合,再摘除多余成员。待摘除集合 = 失败身份 ∪ 超出
        // 保留额的成功载体,见 [`plan_detach_set`]。
        mux.set_active_prefix(final_k).await;
        // 初次收敛与终态收敛同口径按**存活**成员计保留额(round-10.2 复核
        // 修复):dead-but-unreaped 成员若占掉 keep_others 名额,其后的健康
        // 成员会在此就被摘掉,而收敛只减不增,终态无法补回。
        let mut detached = initial_convergence(&mux, final_k, &failed_ids, control_member_id).await;
        // 终态收敛(L2/round-10.2):按**存活**成员重读并按同一保留规则再
        // 摘,见 [`terminal_convergence`];dead-but-unreaped 成员不占保留额。
        detached += terminal_convergence(&mux, final_k, control_member_id).await;
        info!(
            initial_k,
            final_k,
            server_cap,
            failed = failed_ids.len(),
            detached,
            "pool carriers converged"
        );
        // R1.4 / R3.1 / R3.3:激活运行期多载体池——无条件锁定 `control_host_id` 并禁用其重拨;
        // 仅当 `final_k >= 2` 时安装池级认证拨号器 `SessionCarrierDialer`(递增
        // `redial_epoch`)、放开 `active_prefix = usize::MAX`,并注入完整的健康/轮换/弹性策略。
        let dialer = if final_k >= 2 {
            let mut base_tcfg = tcfg.clone();
            base_tcfg.peer_cert_sink = None;
            base_tcfg.peer_cert_sink_all = None;
            let shards = shard_workers.max(1);
            attach_payload.map(|payload| {
                SessionCarrierDialer {
                    base_tcfg,
                    shards,
                    attach_payload: payload,
                    announced_cert: announced_cert.clone().map(Arc::from),
                }
                .into_pool_redial()
            })
        } else {
            None
        };
        #[cfg_attr(not(test), allow(unused_mut))]
        let mut runtime_cfg =
            build_runtime_pool_config(&cfg, tcfg.proxy_url.is_some(), &plan, final_k, server_cap);
        #[cfg(test)]
        if let Some(ov) = take_test_runtime_pool_override() {
            ov(&mut runtime_cfg, &mux);
        }
        mux.activate_runtime_pool(control_member_id, dialer, runtime_cfg)
            .await;
    }
    // 广域网从 `final_k >= 2`(1 控制 + 1 数据)起立即隔离控制载体;LAN 双载体(`final_k == 2`)
    // 与显式 `mux_pool_size = 2` 不隔离,保 10GbE 双载体聚合吞吐零回退(R3.1)。
    let control_isolated = plan.control_isolated(final_k);
    if control_isolated {
        mux.isolate_control_carrier(control_member_id);
    }
    info!(
        protocol = %tcfg.protocol,
        protocol_baseline = rh_transport::default_carriers(tcfg.protocol),
        hardware_cap,
        server_cap,
        initial_k,
        final_k,
        shard_workers,
        pooled = initial_k > 1,
        control_isolated,
        is_wan = plan.is_wan,
        min_k = effective_min_k,
        max_k = effective_max_k,
        elastic = effective_elastic,
        "pool sizing"
    );

    // 256 容量不变(背压语义:满了 send_msg 会 await,不丢帧)
    let (send_tx, send_rx) = mpsc::channel::<bytes::Bytes>(256);
    let sess = Arc::new(ClientSession {
        cfg: cfg.clone(),
        session_id: session_id.clone(),
        heartbeat_s: ack.heartbeat_interval_s.max(10),
        send_tx,
        cancel: CancellationToken::new(),
        proxies: Mutex::new(HashMap::new()),
        visitors: Mutex::new(HashMap::new()),
        visitor_listeners: Mutex::new(HashMap::new()),
        health_cancels: Mutex::new(HashMap::new()),
        waiting: Mutex::new(HashMap::new()),
        punched: Mutex::new(HashMap::new()),
        nat_socks: Mutex::new(HashMap::new()),
        punched_auth: Mutex::new(HashMap::new()),
        sudp_deliver: Mutex::new(HashMap::new()),
        entity_ops: EntityOpChain::new(),
        mux: mux.clone(),
        conn_counter: AtomicU64::new(0),
    });
    let _ = shutdown.clone();
    let tunnel_epoch = if let Some(rt) = &tunnel {
        rt.attach_control_tx(sess.send_tx.clone()).await
    } else {
        0
    };
    let sweeper = sess.spawn_waiting_sweeper();
    let outcome = run_loop(
        sess.clone(),
        control,
        send_rx,
        shutdown,
        buf,
        tunnel.clone(),
        tunnel_epoch,
    )
    .await;
    // 控制面断开只解绑 send_tx，绝不关停进程级 TunnelRuntime（仅致命拒绝/进程退出才清理）
    if let Some(rt) = &tunnel {
        rt.detach_control_tx().await;
    }
    sess.cancel.cancel();
    sweeper.abort();
    // 显式关停主载体与所有打洞直连载体,并释放会话内瞬态槽位
    mux.shutdown_all();
    {
        let mut punched = sess.punched.lock().await;
        for (_, pm) in punched.drain() {
            pm.shutdown_all();
        }
    }
    sess.punched_auth.lock().await.clear();
    sess.waiting.lock().await.clear();
    sess.nat_socks.lock().await.clear();
    sess.sudp_deliver.lock().await.clear();
    outcome.map_err(anyhow::Error::new)
}

fn hostname_or_unknown() -> String {
    #[cfg(unix)]
    {
        if let Ok(n) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
            return n.trim().to_string();
        }
    }
    std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".into())
}

/// B9:附加载体报到凭据(HMAC-SHA256,与 `auth` 用同一 secret 但域分隔)。
pub fn attach_hmac(secret: &[u8], session_id: &str) -> String {
    hmac_hex(secret, &format!("rh3:attach:{session_id}"))
}

pub fn hmac_hex(secret: &[u8], msg: &str) -> String {
    use hmac::Mac;
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(secret).expect("hmac key");
    mac.update(msg.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

// ---------------- 主循环 ----------------

async fn run_loop(
    sess: Arc<ClientSession>,
    mut control: BoxedIo,
    mut send_rx: mpsc::Receiver<bytes::Bytes>,
    shutdown: CancellationToken,
    mut buf: bytes::BytesMut,
    tunnel: Option<Arc<crate::tunnel::TunnelRuntime>>,
    tunnel_epoch: u64,
) -> Result<(), SessionError> {
    // 致命错误(服务端拒绝)必须一路传到 `main` 的重连循环:那里才知道
    // 该不该顶到最大退避并打印「需人工修正凭据」。修前这里返回 `()`,
    // 调用处直接丢弃,致命信号就此消失。
    let mut fatal: Option<SessionError> = None;
    let mut hb = tokio::time::interval(Duration::from_secs(sess.heartbeat_s as u64));
    hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let _ = hb.tick().await;
    // 活性看门狗:死链(NAT 老化/黑洞路由)下 TCP 写要 15-20 分钟才报错,
    // 3× 心跳周期无任何服务端帧即主动断开触发重连(与服务端 90s 看门狗对称)
    let mut last_rx = std::time::Instant::now();
    let watchdog = Duration::from_secs(sess.heartbeat_s as u64 * 3);
    // R2.1:电平触发的控制宿主黑洞快重连令牌(连续 3s penalty==3 立即跳出主循环,避免干等 90s 看门狗)。
    let ctrl_blackhole = sess.mux.control_blackhole_token();
    loop {
        tokio::select! {
            _ = async {
                match &ctrl_blackhole {
                    Some(tok) => tok.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                // 真实 TCP 黑洞下控制流 yamux cmd 队列可能已满,切勿无超时 await `control.shutdown()`;
                // 直接跳出循环由外层 `mux.shutdown_all()` 立即中止底层 driver 并触发重连。
                warn!("control carrier blackhole detected, fast reconnecting");
                break;
            }
            r = frame::read_frame(&mut control, &mut buf) => {
                match r {
                    Ok((ty, payload)) => {
                        last_rx = std::time::Instant::now();
                        if let Err(e) = dispatch_frame_with_tunnel(
                            &sess,
                            ty,
                            &payload,
                            &shutdown,
                            tunnel.as_ref(),
                            tunnel_epoch,
                        )
                        .await
                        {
                            warn!(error = %e, "control dispatch error");
                            // 致命错误(如服务端在会话中途下发 AUTH_FAILED /
                            // CLIENT_DISABLED)必须带出去;其它错误只是断线,
                            // 由外层按普通退避重连。
                            if let Some(f) = e.downcast_ref::<SessionError>() {
                                if let Some(k) = f.fatal_kind() {
                                    fatal = Some(SessionError::Fatal(k.clone()));
                                    sess.cancel.cancel();
                                }
                            }
                            break;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "control read error");
                        break;
                    }
                }
            }
            out = send_rx.recv() => {
                match out {
                    // 帧已在 send_msg 里编码好:这里只有一次 write_all,
                    // 不再分配、不再拷贝 payload。
                    Some(bytes) => {
                        use tokio::io::AsyncWriteExt as _;
                        // ★写必须有界。
                        //
                        // 修前直接 `write_all(&bytes).await`:死链(NAT 老化/
                        // 黑洞路由)下 TCP 写要 15~20 分钟才报错,而这一 await
                        // 在 select 分支**内部**——期间读分支、心跳 tick、
                        // 看门狗检查、cancel 全部轮不到。于是"看门狗 3×心跳
                        // 主动断开"形同虚设,重连被拖到分钟级。
                        //
                        // 超时取看门狗周期(3×心跳):正常写的耗时应是毫秒级,
                        // 卡满一个看门狗周期说明链路已死,交由外层重连。
                        // 同时竞争监听 `ctrl_blackhole` / `sess.cancel` / `shutdown`,
                        // 防止写阻塞在真实黑洞下形成 90s 快重连盲区。
                        let write_aborted = tokio::select! {
                            biased;
                            _ = async {
                                match &ctrl_blackhole {
                                    Some(tok) => tok.cancelled().await,
                                    None => std::future::pending::<()>().await,
                                }
                            } => {
                                warn!("control carrier blackhole detected during write, fast reconnecting");
                                true
                            }
                            _ = sess.cancel.cancelled() => true,
                            _ = shutdown.cancelled() => true,
                            w = tokio::time::timeout(watchdog, control.write_all(&bytes)) => {
                                match w {
                                    Ok(Ok(())) => false,
                                    Ok(Err(_)) => true,
                                    Err(_) => {
                                        warn!(
                                            after_secs = watchdog.as_secs(),
                                            "control write timeout: link is dead, reconnecting"
                                        );
                                        true
                                    }
                                }
                            }
                        };
                        if write_aborted {
                            break;
                        }
                    }
                    None => break,
                }
            }
            _ = hb.tick() => {
                if last_rx.elapsed() > watchdog {
                    warn!("control link watchdog: no server frames; reconnecting");
                    break;
                }
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                // ★心跳必须 try_send,不能 await。
                //
                // 本 select 的 `send_rx.recv()` 分支是 `send_tx` 的**唯一
                // 消费者**。在这里 `send().await` 且队列(256)已满,就是自锁:
                // park 在"等自己消费"上 → select 不再回顶 → 读帧 / 写帧 /
                // 心跳 / cancel 全部失联。与服务端 A1 缺陷完全同形
                // (control.rs 的 PING 分支早就改成了 try_send)。
                //
                // ★丢弃与断连必须区分(修前是混为一谈的):
                // - Full   → 队列满,丢这一拍心跳,下一拍自愈。**不能 break**
                //            (那是把"可自愈的背压"当成"会话已死");
                // - Closed → 接收端没了,会话确实该结束,break。
                match sess.try_send_msg_err(ClientMessage::Ping(rh_protocol::message::Ping {
                    ts_ms: now,
                    probe: false,
                })) {
                    Ok(()) => {}
                    Err(TrySendError::Full) => {
                        // 队列满:丢一拍。下一拍心跳会重试,看门狗仍在跑。
                        warn!("heartbeat ping dropped: control send queue full");
                    }
                    Err(TrySendError::Closed) => {
                        warn!("heartbeat ping failed: control send channel closed");
                        break;
                    }
                }
            }
            _ = sess.cancel.cancelled() => {
                let _ = control.shutdown().await;
                break;
            }
            _ = shutdown.cancelled() => {
                // 优雅退出前尽力冲刷最后一拍直连隧道流量增量，并把控制面待发帧写完再关闭流
                if let Some(rt) = &tunnel {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(500),
                        rt.flush_traffic_report(),
                    )
                    .await;
                    use tokio::io::AsyncWriteExt as _;
                    while let Ok(bytes) = send_rx.try_recv() {
                        match tokio::time::timeout(
                            Duration::from_millis(500),
                            control.write_all(&bytes),
                        )
                        .await
                        {
                            Ok(Ok(())) => {}
                            _ => break,
                        }
                    }
                }
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    control.shutdown(),
                )
                .await;
                break;
            }
        }
    }
    // 会话结束:停全部实体任务
    let ids: Vec<u64> = sess
        .visitor_listeners
        .lock()
        .await
        .keys()
        .copied()
        .collect();
    for id in ids {
        stop_visitor(&sess, id).await;
    }
    let ids: Vec<u64> = sess.health_cancels.lock().await.keys().copied().collect();
    for id in ids {
        stop_proxy(&sess, id).await;
    }
    match fatal {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// 供 main 循环/测试调用的读分发(不含进程级直连隧道运行时)。
#[cfg_attr(not(test), allow(dead_code))]
pub async fn dispatch_frame(
    sess: &Arc<ClientSession>,
    ty: FrameType,
    payload: &[u8],
    shutdown: &CancellationToken,
) -> anyhow::Result<()> {
    dispatch_frame_with_tunnel(sess, ty, payload, shutdown, None, 0).await
}

pub async fn dispatch_frame_with_tunnel(
    sess: &Arc<ClientSession>,
    ty: FrameType,
    payload: &[u8],
    shutdown: &CancellationToken,
    tunnel: Option<&Arc<crate::tunnel::TunnelRuntime>>,
    tunnel_epoch: u64,
) -> anyhow::Result<()> {
    // 控制流消息经会话队列下发,均为 ServerMessage 信封;
    // 裸帧(握手/数据通道指派)另见 open_data_channel。
    if matches!(
        ty,
        FrameType::SERVICE_SYNC
            | FrameType::SERVICE_UPDATE
            | FrameType::SERVICE_REMOVE
            | FrameType::CREATE_DATA_CHANNEL
            | FrameType::NAT_HOLE_PREPARE
            | FrameType::NAT_HOLE_CONNECT
            | FrameType::TUNNEL_DIAGNOSE
            | FrameType::ERROR
    ) {
        let m: ServerMessage = serde_json::from_slice(payload)?;
        match m {
            ServerMessage::ServiceSync(s) => {
                let mut new_proxies: HashMap<u64, ProxySpec> = HashMap::new();
                let mut new_visitors: HashMap<u64, VisitorSpec> = HashMap::new();
                let mut new_node_relay = None;
                let mut new_listeners = Vec::new();
                let mut new_routes = Vec::new();
                let mut new_reverse_dialers = Vec::new();
                let mut new_forwards = Vec::new();
                for e in s.entities {
                    match e {
                        rh_protocol::message::SyncEntity::Proxy(p) => {
                            new_proxies.insert(p.id, *p);
                        }
                        rh_protocol::message::SyncEntity::Visitor(v) => {
                            new_visitors.insert(v.id, v);
                        }
                        rh_protocol::message::SyncEntity::NodeRelay(nr) => {
                            new_node_relay = Some(*nr);
                        }
                        rh_protocol::message::SyncEntity::RelayListener(l) => {
                            new_listeners.push(*l);
                        }
                        rh_protocol::message::SyncEntity::TunnelRoute(r) => {
                            new_routes.push(*r);
                        }
                        rh_protocol::message::SyncEntity::ReverseDial(d) => {
                            new_reverse_dialers.push(*d);
                        }
                        rh_protocol::message::SyncEntity::TunnelForward(f) => {
                            new_forwards.push(*f);
                        }
                    }
                }
                let changes = collect_sync_changes(sess, &new_proxies, &new_visitors).await;
                let revision = s.revision;
                ack(sess, revision, None).await;
                if !changes.is_empty() {
                    let sess2 = sess.clone();
                    spawn_entity_op(sess, async move {
                        run_sync_changes(&sess2, changes).await;
                        info!(revision, "sync applied");
                    });
                }
                if let Some(rt) = tunnel {
                    rt.enqueue_sync(
                        tunnel_epoch,
                        revision,
                        new_node_relay,
                        new_listeners,
                        new_routes,
                        new_reverse_dialers,
                        new_forwards,
                    );
                }
            }
            ServerMessage::ServiceUpdate(u) => {
                let revision = u.revision;
                match u.entity {
                    rh_protocol::message::SyncEntity::Proxy(p) => {
                        let sid = Some(p.id);
                        upsert(sess, rh_protocol::message::SyncEntity::Proxy(p)).await;
                        ack(sess, revision, sid).await;
                    }
                    rh_protocol::message::SyncEntity::Visitor(v) => {
                        upsert(sess, rh_protocol::message::SyncEntity::Visitor(v)).await;
                        ack(sess, revision, None).await;
                    }
                    rh_protocol::message::SyncEntity::NodeRelay(nr) => {
                        if let Some(rt) = tunnel {
                            rt.enqueue_upsert_node_relay(tunnel_epoch, revision, *nr);
                        }
                    }
                    rh_protocol::message::SyncEntity::RelayListener(l) => {
                        if let Some(rt) = tunnel {
                            rt.enqueue_upsert_listener(tunnel_epoch, revision, *l);
                        }
                    }
                    rh_protocol::message::SyncEntity::TunnelRoute(r) => {
                        if let Some(rt) = tunnel {
                            rt.enqueue_upsert_route(tunnel_epoch, revision, *r);
                        }
                    }
                    rh_protocol::message::SyncEntity::ReverseDial(d) => {
                        if let Some(rt) = tunnel {
                            rt.enqueue_upsert_reverse_dial(tunnel_epoch, revision, *d);
                        }
                    }
                    rh_protocol::message::SyncEntity::TunnelForward(f) => {
                        if let Some(rt) = tunnel {
                            rt.enqueue_upsert_forward(tunnel_epoch, revision, *f);
                        }
                    }
                }
            }
            ServerMessage::ServiceRemove(r) => {
                if matches!(
                    r.entity_type.as_str(),
                    rh_protocol::ENTITY_NODE_RELAY
                        | rh_protocol::ENTITY_RELAY_LISTENER
                        | rh_protocol::ENTITY_TUNNEL_ROUTE
                        | rh_protocol::ENTITY_REVERSE_DIAL
                        | rh_protocol::ENTITY_TUNNEL_FORWARD
                ) {
                    if let Some(rt) = tunnel {
                        rt.enqueue_remove(tunnel_epoch, r.revision, r.entity_type, r.entity_id);
                    }
                } else {
                    remove_entity(sess, &r.entity_type, r.entity_id).await;
                    ack(sess, r.revision, None).await;
                }
            }
            ServerMessage::TunnelDiagnose(diag) => {
                if let Some(rt) = tunnel.cloned() {
                    tokio::spawn(async move {
                        crate::tunnel::stats::handle_diagnose(rt, diag).await;
                    });
                }
            }
            ServerMessage::CreateDataChannel(c) => {
                tracing::debug!(request_id = c.request_id, entity = ?c.entity, "create data channel received");
                let sess2 = sess.clone();
                tokio::spawn(async move {
                    if let Err(e) = open_data_channel(sess2, c).await {
                        warn!(error = %e, "data channel failed");
                    }
                });
            }
            ServerMessage::NatHolePrepare(p) => {
                // A8:与 NatHoleConnect 对齐改为 spawn。on_prepare 做 UDP
                // bind + STUN(最长 5s),修前内联 await 在 run_loop 的
                // select 读分支里 —— STUN 不可达时读帧/写帧/心跳/cancel
                // 四条分支全部轮不到,会话停摆 5s。
                // 槽位必须在 spawn 之前按 prepare 到达顺序同步预留:处理任务并发
                // 执行,完成先后不定;服务端收到双端 report 即下发 CONNECT。
                let slot = crate::nathole_cli::reserve_nat_slot(sess, &p.transaction_id).await;
                let s2 = sess.clone();
                tokio::spawn(async move {
                    crate::nathole_cli::on_prepare(s2, p, slot).await;
                });
            }
            ServerMessage::NatHoleConnect(c) => {
                let s2 = sess.clone();
                let sd = shutdown.clone();
                tokio::spawn(async move {
                    crate::nathole_cli::on_connect(s2, c, sd).await;
                });
            }
            ServerMessage::Error(e) => {
                warn!(code = %e.code, msg = %e.message, "server error frame");
                if e.code == "AUTH_FAILED" || e.code == "CLIENT_DISABLED" {
                    return Err(reject(e.code));
                }
                if e.code == "VERSION_MISMATCH" {
                    return Err(reject_version());
                }
            }
            _ => warn!("unexpected envelope frame {ty:?}"),
        }
        return Ok(());
    }
    match ty {
        FrameType::PING => {
            let p: rh_protocol::message::Ping =
                serde_json::from_slice(payload).unwrap_or(rh_protocol::message::Ping {
                    ts_ms: 0,
                    probe: false,
                });
            // ★PING 应答必须 try_send,不能 await。
            //
            // 本函数由 `run_loop` 的 `select!` **读分支内联**调用,而那个
            // select 的 `send_rx.recv()` 分支是 `send_tx` 的唯一消费者。
            // 队列(256)满时 `send().await` 会 park 在"等自己消费"上 ——
            // select 不再回顶,读帧 / 写帧 / 心跳 / cancel 全部失联。
            // 与心跳(第四批 Q2)完全同源。
            //
            // 丢一拍 PING 应答是安全的:服务端心跳判死是 90s
            // (`control.rs` 的 `hb.tick` 只看 `last_frame.elapsed() >= 90s`),
            // 而 PING 间隔通常 30s,丢一两拍完全无感;服务端下一拍 PING
            // 到达时,只要队列已排空就会正常回。
            //
            // 不需要按 Full/Closed 分叉:Closed 时后续分支(写/读)自然会
            // 退出循环,这里丢消息不会掩盖问题。
            let _ = sess.try_send_msg_err(ClientMessage::Ping(rh_protocol::message::Ping {
                ts_ms: p.ts_ms,
                probe: false,
            }));
        }
        FrameType::PONG => {}
        FrameType::SERVER_CERT => {
            // 服务端对所有加密协议在 HELLO_ACK 后无条件发送 SERVER_CERT,
            // 但客户端只在 secret_verified 模式下在握手阶段消费它;
            // pin / trusted_ca / insecure 模式下该帧会落进主循环,属预期冗余帧。
            tracing::debug!("ignored SERVER_CERT frame (not in secret_verified mode)");
        }
        other => {
            warn!(frame = ?other, "ignored frame");
        }
    }
    Ok(())
}

/// ACK(ApplyResult)的最长阻塞时间。
///
/// ★为什么是"短超时"而不是 try_send、也不是 spawn —— 这是本批唯一的
/// 业务判断,理由见下。
///
/// **丢 ACK 的后果不是自愈的**(与丢心跳/PING 应答不同):
/// 服务端对 `ok:true` 的 ACK 没有任何超时重发机制(`applied_revision`
/// 只随 ACK 单调推进,不会主动重发 SYNC)。所以丢一条 `ok:true` 的
/// ACK,会让那条规则停在 Pending,**直到下一次该客户端有任何配置变更
/// 或重连**才自愈。管理员改完一条规则后若不再操作,界面会一直显示
/// "未确认"。(历史上曾有一张 `unconfirmed` 表跟踪未确认版本,但返回
/// 值无人消费、无重发方,纯白付,已在静态审计 C5 中删除。)
///
/// **为什么不 spawn**:`ack` 的语义是「本次配置已应用」,它在
/// `dispatch_frame` 里紧跟 `apply_sync` / `upsert` / `remove_entity`。
/// spawn 出去会把这条因果顺序拆开 —— ACK 可能晚于下一条 `ServiceUpdate`
/// 的 upsert 才发出,服务端就会先收到更高 revision 的 ACK。
/// (服务端 `confirm_applied` 是单调的:只有 `revision > applied` 才推进,
/// `retain` 清 ≤ revision,所以乱序**无害** —— 但这是无谓的乱序,没必要制造。)
/// 且 spawn 无法保证一定发出:进程/会话收尾时未执行的 spawn 照样丢。
///
/// **为什么 50ms 足够**:它在 select 读分支内联执行,50ms 远小于
/// watchdog(3×心跳 = 30s)。正常情况队列有空间,`send` 是微秒级立即返回,
/// 根本走不到超时;只有真正拥塞(大量 REMOVE 集中下发)才会吃满 50ms,
/// 此时放弃这一条,等下次配置变更重发。
const ACK_SEND_TIMEOUT: Duration = Duration::from_millis(50);

async fn ack(sess: &Arc<ClientSession>, revision: u64, service_id: Option<u64>) {
    // 有界发送:队列满时最多阻塞 [`ACK_SEND_TIMEOUT`],不 park select。
    // service_id:proxy 实体的增量 ACK 定点指回该规则,服务端免全量扫
    // (D-3);sync/remove/visitor 为 None,服务端保持全量推进语义。
    let _ = tokio::time::timeout(
        ACK_SEND_TIMEOUT,
        sess.send_msg(ClientMessage::ApplyResult(ApplyResult {
            revision,
            ok: true,
            service_id,
            entity: None,
            error: None,
        })),
    )
    .await;
}

// ---------------- 同步应用 ----------------

/// 仅测试直调(E-5 后生产路径在 run_loop 内联 collect + spawn run,
/// 见 ServiceSync 分支);保留"收集+执行"完整形态供语义测试驱动。
#[cfg(test)]
async fn apply_sync(
    sess: &Arc<ClientSession>,
    revision: u64,
    entities: Vec<rh_protocol::message::SyncEntity>,
) {
    // 幂等全量替换:停掉不在新集合/已变更的,启动新增/变更的
    let mut new_proxies: HashMap<u64, ProxySpec> = HashMap::new();
    let mut new_visitors: HashMap<u64, VisitorSpec> = HashMap::new();
    for e in entities {
        match e {
            rh_protocol::message::SyncEntity::Proxy(p) => {
                new_proxies.insert(p.id, *p);
            }
            rh_protocol::message::SyncEntity::Visitor(v) => {
                new_visitors.insert(v.id, v);
            }
            rh_protocol::message::SyncEntity::NodeRelay(_)
            | rh_protocol::message::SyncEntity::RelayListener(_)
            | rh_protocol::message::SyncEntity::TunnelRoute(_)
            | rh_protocol::message::SyncEntity::ReverseDial(_)
            | rh_protocol::message::SyncEntity::TunnelForward(_) => {}
        }
    }
    let changes = collect_sync_changes(sess, &new_proxies, &new_visitors).await;
    run_sync_changes(sess, changes).await;
    info!(revision, "sync applied");
}

/// E-5:apply_sync 的表更新半部(锁内只收集)。run_loop 的 ServiceSync
/// 分支同步执行到这里即 ACK,启停 spawn 出去(见调用侧注释)。
struct SyncChanges {
    proxies_stop: Vec<u64>,
    proxies_start: Vec<(u64, std::sync::Arc<ProxySpec>)>,
    visitors_stop: Vec<u64>,
    visitors_start: Vec<(u64, VisitorSpec)>,
}

impl SyncChanges {
    fn is_empty(&self) -> bool {
        self.proxies_stop.is_empty()
            && self.proxies_start.is_empty()
            && self.visitors_stop.is_empty()
            && self.visitors_start.is_empty()
    }
}

async fn collect_sync_changes(
    sess: &Arc<ClientSession>,
    new_proxies: &HashMap<u64, ProxySpec>,
    new_visitors: &HashMap<u64, VisitorSpec>,
) -> SyncChanges {
    // proxies
    //
    // ★锁内只收集,锁外才启动/停止。
    //
    // 修前 `stop_proxy` / `start_health` 都在 `proxies` 写锁内 await ——
    // 前者取 `health_cancels` 锁,后者取 `health_cancels` 锁 + `spawn`。
    // 全量 ServiceSync(客户端每次重连必走)期间 `proxies` 一直被占,
    // 而 `open_data_channel` 要 `sess.proxies.lock().await.get(&proxy_id)`
    // 才能建数据通道 —— 表现为「重连后首批连接建立慢」。
    //
    // 同文件的 `upsert` 早就为此写了 `drop(cur)`(注释:「别持着 visitors
    // 锁去做重绑定」),`apply_sync` 是漏点。
    //
    // 锁获取顺序不变(仍是 proxies → health_cancels),只是不再嵌套持有。
    let (proxies_stop, proxies_start) = {
        let mut cur = sess.proxies.lock().await;
        let old: Vec<(u64, std::sync::Arc<ProxySpec>)> = cur.drain().collect();
        let mut to_stop: Vec<u64> = Vec::new();
        for (id, old_spec) in old {
            match new_proxies.get(&id) {
                Some(new) if *new == *old_spec => {
                    cur.insert(id, old_spec);
                }
                _ => to_stop.push(id),
            }
        }
        // 直接查 `cur` 本身(此刻它刚被重填完,语义与「先收集 existing
        // 再 contains」完全等价)。修前先 `keys().collect()` 成 Vec 再
        // `Vec::contains` 线性扫描,规则数 N 时全量同步是 O(N²)。
        let mut to_start: Vec<(u64, std::sync::Arc<ProxySpec>)> = Vec::new();
        for (id, spec) in new_proxies {
            if cur.contains_key(id) {
                continue;
            }
            let mut spec = spec.clone();
            spec.normalize_kind_configs();
            let spec = std::sync::Arc::new(spec);
            cur.insert(*id, spec.clone());
            to_start.push((*id, spec));
        }
        (to_stop, to_start)
    }; // ← proxies 写锁在这里释放
       // visitors:同上,锁内只收集。
    let (visitors_stop, visitors_start) = {
        let mut cur = sess.visitors.lock().await;
        let old: Vec<(u64, VisitorSpec)> = cur.drain().collect();
        let mut to_stop: Vec<u64> = Vec::new();
        for (id, old_spec) in old {
            match new_visitors.get(&id) {
                Some(new) if *new == old_spec => {
                    cur.insert(id, old_spec);
                }
                _ => to_stop.push(id),
            }
        }
        // 同上:直接查 `cur`,去掉 O(N²) 的 Vec + contains。
        let mut to_start: Vec<(u64, VisitorSpec)> = Vec::new();
        for (id, spec) in new_visitors {
            if cur.contains_key(id) {
                continue;
            }
            let spec = spec.clone();
            cur.insert(*id, spec.clone());
            to_start.push((*id, spec));
        }
        (to_stop, to_start)
    }; // ← visitors 写锁在这里释放
    SyncChanges {
        proxies_stop,
        proxies_start,
        visitors_stop,
        visitors_start,
    }
}

/// E-5:apply_sync 的启停半部(全部 await 在锁外)。既被 apply_sync
/// 同步执行(测试直调语义不变),也被 run_loop spawn 出去执行。
async fn run_sync_changes(sess: &Arc<ClientSession>, c: SyncChanges) {
    for id in c.proxies_stop {
        stop_proxy(sess, id).await;
    }
    for (id, spec) in c.proxies_start {
        start_health(sess, id, &spec).await;
    }
    for id in c.visitors_stop {
        stop_visitor(sess, id).await;
    }
    for (id, spec) in c.visitors_start {
        // R1:与 upsert 同款带重试启动。修前裸调 start 不看返回值 ——
        // ACK 已前置,bind 失败(旧监听器尚未释放端口的 E-5 窗口)
        // 后无机制重触发,规则静默失联到下次配置变更。
        //
        // 这里可能返回 `Stale`:一次 SYNC 的「停」与「起」之间,链上
        // 若已排入同一 visitor 更新的配置(表已改),本次 start 就该
        // 让位 —— 不重试、不 warn 到"bind 失败"那一档。
        crate::visitor_run::start_with_retry(sess.clone(), id, spec).await;
    }
}

async fn upsert(sess: &Arc<ClientSession>, e: rh_protocol::message::SyncEntity) {
    match e {
        rh_protocol::message::SyncEntity::Proxy(p) => {
            // ★锁内只做纯内存收集,stop_proxy / start_health 移到锁外。
            //
            // 修前整段在 `proxies` 写锁内 await:`stop_proxy` 与
            // `start_health` 都要取 `health_cancels` 锁。期间
            // `open_data_channel` 的 `sess.proxies.lock().await.get(&proxy_id)`
            // 被挡住 —— 表现为「改一条规则时,新建数据通道短暂变慢」。
            //
            // 这条路径的触发频率**高于** `apply_sync`(已修):后者只在
            // 客户端重连时的全量 ServiceSync 走一次,而 `upsert` 由
            // `ServiceUpdate` 驱动 —— 服务端每改一条规则、每启停一条规则
            // 就发一条。
            //
            // ★原代码的 `cur.remove -> cur.insert(id, old) -> stop_proxy ->
            // cur.remove` 顺序,中间那次插入的注释写着「供 stop 读取」。
            // 核对 `stop_proxy` 的实现:它**只**操作 `health_cancels`
            // (`remove` + `cancel`),完全不读 `proxies` 表。所以那次
            // 「供 stop 读取」的插入是历史遗留(可能来自更早的实现,当时
            // stop 需要读 spec),这里直接简化掉 —— 不再有「删除又插回再
            // 删除」的往返。
            //
            // 语义等价性:修前 changed 分支的净效果是「表里换成新 spec」
            // (旧条目最终被 remove 掉),修后同样是「先 remove 旧条目、
            // 再 insert 新 spec」,表内容一致。
            let to_start = {
                let mut cur = sess.proxies.lock().await;
                let changed = cur.get(&p.id).map(|o| **o != *p).unwrap_or(true);
                if !changed {
                    None
                } else {
                    cur.remove(&p.id);
                    let mut p2 = (*p).clone();
                    p2.normalize_kind_configs();
                    // E-6:构造一次 Arc 供表与 start_health 共用(修前
                    // 表内存 Arc 却再深克隆一份出来,≈15+ 次分配)
                    let id = p2.id;
                    let arc = std::sync::Arc::new(p2);
                    cur.insert(id, arc.clone());
                    Some(arc)
                }
            }; // ← proxies 写锁在这里释放
            if let Some(spec) = to_start {
                // 停止旧健康检查:只碰 health_cancels,与 proxies 表无关。
                // R1:启停入串行化链(修前同步执行,与在途的 SYNC 启停
                // 半部并发时 health_cancels 的 entry/remove 交错可留
                // 孤儿健康任务或漏起新任务)。
                let sess2 = sess.clone();
                spawn_entity_op(sess, async move {
                    stop_proxy(&sess2, spec.id).await;
                    start_health(&sess2, spec.id, &spec).await;
                });
            }
        }
        rh_protocol::message::SyncEntity::Visitor(v) => {
            // E-4:锁内只做 changed 判定与 insert(与 proxy 分支/apply_sync
            // 的"锁内只收集、await 全在锁外"纪律对齐)——修前在持
            // visitors 写锁期间 await stop_visitor(内部再取 visitor_listeners
            // 与 sudp_deliver 两把锁),期间 open_data_channel 等读者被挡。
            let changed = {
                let mut cur = sess.visitors.lock().await;
                let changed = cur.get(&v.id).map(|o| *o != v).unwrap_or(true);
                if changed {
                    cur.insert(v.id, v.clone());
                }
                changed
            };
            if changed {
                let sess2 = sess.clone();
                spawn_entity_op(sess, async move {
                    stop_visitor(&sess2, v.id).await;
                    crate::visitor_run::start_with_retry(sess2.clone(), v.id, v).await;
                });
            }
        }
        rh_protocol::message::SyncEntity::NodeRelay(_)
        | rh_protocol::message::SyncEntity::RelayListener(_)
        | rh_protocol::message::SyncEntity::TunnelRoute(_)
        | rh_protocol::message::SyncEntity::ReverseDial(_)
        | rh_protocol::message::SyncEntity::TunnelForward(_) => {}
    }
}

async fn remove_entity(sess: &Arc<ClientSession>, entity_type: &str, id: u64) {
    // 显式按实体类型匹配：未知类型仅告警跳过，绝不回落误删同 ID 的 visitor。
    match entity_type {
        "proxy" => {
            sess.proxies.lock().await.remove(&id);
            let sess2 = sess.clone();
            spawn_entity_op(sess, async move {
                stop_proxy(&sess2, id).await;
            });
        }
        "visitor" => {
            sess.visitors.lock().await.remove(&id);
            let sess2 = sess.clone();
            spawn_entity_op(sess, async move {
                stop_visitor(&sess2, id).await;
            });
        }
        other => {
            warn!(
                entity_type = other,
                id, "ignoring remove for unknown entity type"
            );
        }
    }
}

/// R1:实体启停操作的 **FIFO** 执行链。
///
/// E-5 把 ServiceSync 的启停 spawn 化后引入了并发窗口:SYNC 的启停
/// 半部与紧随其后的 ServiceUpdate / ServiceRemove 可并发对同一实体
/// stop/start —— visitor 侧两个 start 的 cancel token 互相覆盖,
/// 先完成者的监听器孤儿化(旧 spec 持续服务到会话结束);stop 取消
/// 的可能是 bind 失败残留的死 token。
///
/// **修前的实现(`spawn` + `Mutex`)并不兑现"按到达顺序执行"**:互斥只
/// 排除了并行,没排除反序 —— tokio 不保证同一批 `spawn` 的唤醒顺序,
/// 先 spawn 的操作完全可能后拿到锁。修复分两层:
///
/// * 本函数改用 [`EntityOpChain`](mpsc 先进先出 + 单 worker),入链顺序
///   即执行顺序;
/// * `visitor_run::start` 在落地前后各校验一次表内 spec(表由 dispatch
///   同步更新,是真正的配置真相源),即便链本身出问题,陈旧 start 也
///   不会被当成新配置的监听器 —— 见 `StartOutcome::Stale`。
///
/// 链在后台排队,不阻塞 run_loop,E-5 的「ACK 前置」保持。
fn spawn_entity_op<F>(sess: &Arc<ClientSession>, op: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    // 票据被丢弃是允许的(生产路径不关心单条操作的完成时刻);
    // 需要确定性时序的调用方(测试)用 `enqueue_entity_op` 拿票据 await。
    let _ = sess.entity_ops.enqueue(op);
}

/// 同 [`spawn_entity_op`],但返回票据供调用方等待"本操作已执行完"。
///
/// 生产路径不用票据(入链即返回),存在意义是让测试能确定性控制时序;
/// 故仅在测试构建里被调用。
#[cfg_attr(not(test), allow(dead_code))]
fn enqueue_entity_op<F>(sess: &Arc<ClientSession>, op: F) -> EntityOpTicket
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    sess.entity_ops.enqueue(op)
}

async fn stop_proxy(sess: &Arc<ClientSession>, id: u64) {
    if let Some(c) = sess.health_cancels.lock().await.remove(&id) {
        c.cancel();
    }
}

async fn stop_visitor(sess: &Arc<ClientSession>, id: u64) {
    // R4:取走登记项 → cancel → **等监听任务退出**。
    //
    // 修前只 `cancel()` 就返回:listener 要等任务被调度到下一次 accept
    // 分支才发现取消,端口在那之前一直占着(同端口重启只能靠 bind 重试
    // 硬吃 EADDRINUSE)。等退出还让"stop 之后端口已释放"成为可依赖的
    // 事实,而不是靠 connect 探针去猜。
    //
    // 等待有上界:任务卡在用户连接的 accept 分支之外(极端情况)时不能
    // 把整条启停链钉死 —— 超时后照常继续,端口由 bind 重试兜底。
    // 注意:`if let` 的临时 guard 会活到整个块末,所以先把登记项取出来
    // (`let` 语句末尾就释放锁),再 await 退出 —— 否则那 1s 等待期间整张
    // 登记表都被锁着,任何 start / stop 都进不来。
    let retired = sess.visitor_listeners.lock().await.remove(&id);
    if let Some(mut entry) = retired {
        // 端口先记下来:等退出之后登记项就没了,告警必须自带定位信息。
        let port = entry.port;
        entry.token.cancel();
        if !entry.await_exit(VISITOR_STOP_WAIT).await {
            warn!(
                visitor_id = id,
                port,
                "visitor listener did not exit within the stop budget; \
                 its port may still be held until the task is scheduled"
            );
        }
    }
    sess.sudp_deliver.lock().await.remove(&id);
    // ★打洞直连的 mux 与其凭据必须随 visitor 一起释放。
    //
    // 修前只清 cancels 与 sudp_deliver:`punched`(visitor_id → 打洞成功的
    // Multiplexer)与 `punched_auth` 会留到**整个会话结束**。而 mux 持有
    // socket/fd,visitor 删除后它就是无人再用的资源 —— 慢泄漏。
    //
    // 注:`visitor_run.rs` 里确实有 remove,但那是"复用直连失败后自愈"的
    // 路径(移除失效 mux 后回落中继),不是清理路径,不能替代这里。
    if let Some(pm) = sess.punched.lock().await.remove(&id) {
        pm.shutdown_all();
    }
    sess.punched_auth.lock().await.remove(&id);
}

/// E-6:收 `Arc<ProxySpec>`(表内即 Arc,调用方零额外克隆);
/// 健康任务拿同一 Arc(spawn 只 bump 引用计数)。
async fn start_health(sess: &Arc<ClientSession>, id: u64, spec: &std::sync::Arc<ProxySpec>) {
    let Some(hc) = spec.health_check.clone() else {
        return;
    };
    // 单次 entry() 完成「查重 + 插入」,不再 contains_key 再 insert 两次加锁。
    //
    // 修前两次加锁之间存在 TOCTOU 窗口(当前调用方都在单线程路径上,实际
    // 无竞态),但多取一次锁本身是白费,且这个形态容易被后来者当成
    // "可以并发调用"的依据。entry 是原子的:已存在则直接返回,不重复 spawn。
    let c = {
        let mut g = sess.health_cancels.lock().await;
        match g.entry(id) {
            std::collections::hash_map::Entry::Occupied(_) => return,
            std::collections::hash_map::Entry::Vacant(v) => {
                v.insert(CancellationToken::new()).clone()
            }
        }
    };
    let s2 = sess.clone();
    let spec = spec.clone(); // Arc 克隆:引用计数,非深拷
    tokio::spawn(async move {
        crate::health::run(s2, id, spec, hc, c).await;
    });
}

// ---------------- 数据通道 ----------------

async fn open_data_channel(sess: Arc<ClientSession>, m: CreateDataChannel) -> anyhow::Result<()> {
    let (scope, pooled) = match &m.entity {
        ChannelEntity::Proxy { proxy_id } => (*proxy_id, true),
        ChannelEntity::Visitor { visitor_id, .. } => (*visitor_id ^ (1u64 << 63), false),
    };
    // 会话退出时 `mux.shutdown_all()` 会立即中止全部底层载体并唤醒在途 open/write;
    // 此处不在 open_stream_for / write_frame 上套 `sess.cancel.cancelled()`,
    // 避免 64~4096 并发建连每秒数万次争抢同一 CancellationToken 内部等待链表锁。
    let mut stream = if pooled {
        sess.mux.open_stream_for_pooled(scope).await?
    } else {
        sess.mux.open_stream_for(scope).await?
    };
    let mut buf = bytes::BytesMut::with_capacity(512);
    let hello = DataChannelHello {
        session_id: sess.session_id.clone(),
        request_id: m.request_id,
    };
    let hello_bytes = serde_json::to_vec(&hello)?;
    frame::write_frame(&mut stream, FrameType::DATA_CHANNEL_HELLO, &hello_bytes)
        .await
        .map_err(|e| anyhow::anyhow!("hello write: {e}"))?;
    match m.entity {
        ChannelEntity::Proxy { proxy_id } => {
            // N5:实体表按 Arc 持有 —— 修前每条数据通道在锁 guard 内
            // 深克隆整份 ProxySpec(≈15+ 次分配)。
            let spec = sess.proxies.lock().await.get(&proxy_id).cloned();
            let Some(spec) = spec else {
                anyhow::bail!("unknown proxy {proxy_id}");
            };
            if spec.kind == ProxyKind::Udp || spec.kind == ProxyKind::Sudp {
                // UDP 语义:无指派帧,立即激活租约并进入 UDP 帧模式(代理侧)
                rh_transport::activate_mux_stream(&stream);
                // hello 之后可能紧跟已抵达的 UDP 帧:预置进帧缓冲
                crate::udpchan::run_proxy_side(stream, spec, buf.to_vec()).await;
                return Ok(());
            }
            // TCP 语义:等待 START_FORWARD(可能延迟到用户连接);
            // 握手缓冲放进独立作用域,进入长连接中继前释放 buf/payload,消除 4096 流常驻堆滞留。
            // yamux 载体在会话退出时经 `mux.shutdown_all()` 立即中断全部在途流,免在高频
            // 预热等待处争抢全局 `CancellationToken` 内部锁;非 yamux 载体保留 cancel 兜底。
            let (fwd, leftover) = {
                // R2.4:在进入 select! 前先克隆空闲流排空令牌,避免与 read_frame(&mut stream) 借用冲突。
                // LAN 关闭轮换与弹性时 drain_tok 为 None,保持零 select!/零 CancellationToken 热路径。
                let drain_tok = rh_transport::mux_stream_drain_token(&stream);
                let (ty, payload) = match (sess.mux.closes_streams_on_shutdown(), drain_tok) {
                    (true, None) => frame::read_frame(&mut stream, &mut buf).await?,
                    (true, Some(tok)) => tokio::select! {
                        biased;
                        r = frame::read_frame(&mut stream, &mut buf) => r?,
                        _ = tok.cancelled() => {
                            use tokio::io::AsyncWriteExt as _;
                            let _ = stream.shutdown().await;
                            return Ok(());
                        }
                    },
                    (false, None) => tokio::select! {
                        biased;
                        r = frame::read_frame(&mut stream, &mut buf) => r?,
                        _ = sess.cancel.cancelled() => return Ok(()),
                    },
                    (false, Some(tok)) => tokio::select! {
                        biased;
                        r = frame::read_frame(&mut stream, &mut buf) => r?,
                        _ = tok.cancelled() => {
                            use tokio::io::AsyncWriteExt as _;
                            let _ = stream.shutdown().await;
                            return Ok(());
                        }
                        _ = sess.cancel.cancelled() => return Ok(()),
                    },
                };
                if ty != FrameType::START_FORWARD {
                    anyhow::bail!("expected START_FORWARD, got {ty:?}");
                }
                // 收到业务指派帧:由预热空闲态转为活跃转发态,后续补池可立即识别该载体池空缺。
                rh_transport::activate_mux_stream(&stream);
                let fwd: StartForward = serde_json::from_slice(&payload)?;
                let leftover: Vec<u8> = if buf.is_empty() {
                    Vec::new()
                } else {
                    buf.to_vec()
                };
                drop(payload);
                drop(buf);
                (fwd, leftover)
            };
            crate::forward::handle_start_forward(sess.clone(), stream, &spec, fwd, leftover)
                .await?;
        }
        ChannelEntity::Visitor {
            visitor_id,
            user_conn_id,
        } => {
            // L-A e:修前锁内整份深克隆 VisitorSpec,只为喂给 deliver_relay
            // 的未用参数(该参数已删);改为存在性检查。visitors 表的
            // Arc 化只剩冷路径(sync/启停,配置变更频次)收益,本轮不做。
            if !sess.visitors.lock().await.contains_key(&visitor_id) {
                anyhow::bail!("unknown visitor {visitor_id}");
            }
            if user_conn_id == 0 {
                // sudp:无指派帧;交给 visitor 的 UDP 交付槽(预置已到帧)
                let tx = sess.sudp_deliver.lock().await.get(&visitor_id).cloned();
                if let Some(tx) = tx {
                    let _ = tx.send(PrependedIo::wrap(stream, buf.to_vec())).await;
                }
                return Ok(());
            }
            let (relay, leftover) = {
                let (ty, payload) = if sess.mux.closes_streams_on_shutdown() {
                    frame::read_frame(&mut stream, &mut buf).await?
                } else {
                    tokio::select! {
                        biased;
                        r = frame::read_frame(&mut stream, &mut buf) => r?,
                        _ = sess.cancel.cancelled() => return Ok(()),
                    }
                };
                if ty != FrameType::START_VISITOR_RELAY {
                    anyhow::bail!("expected START_VISITOR_RELAY, got {ty:?}");
                }
                let relay: StartVisitorRelay = serde_json::from_slice(&payload)?;
                let leftover: Vec<u8> = if buf.is_empty() {
                    Vec::new()
                } else {
                    buf.to_vec()
                };
                drop(payload);
                drop(buf);
                (relay, leftover)
            };
            crate::visitor_run::deliver_relay(sess.clone(), relay, stream, leftover).await;
        }
    }
    Ok(())
}

#[cfg(test)]
mod sizing_tests {
    //! round-10 定容公式的单测:T-E2/T-E3/T-S3 的判定核心是
    //! `plan_convergence` 的纯逻辑,不依赖真实网络即可锁定。
    use super::*;

    /// RTT 探测目标(issue #2 起 `initial_k_for_async` 显式传入,不再
    /// 自行 parse `cfg.server_addr`):不可达地址,探针失败退基线。
    const PROBE_ADDR: std::net::SocketAddr = std::net::SocketAddr::new(
        std::net::IpAddr::V4(std::net::Ipv4Addr::new(203, 0, 113, 9)),
        7000,
    );

    // T-E2(round-73 回退):tcp 默认基线 1 → initial_k=1,不建池。
    //
    // round-10 时 tcp 基线就是 1(单载体已接近路径上限)。round-54 曾改成
    // 4,依据是"K=1 吞吐随连接数下降(64 连接时 2.08 G,K=4 是 3.11~3.49 G)"
    // ——那组数据来自 iperf3 接收端先饱和,已证伪。round-73 在同一窗口严格
    // 交替 K=1/K=4 各 6 次,K=1 从未更慢、下行快 15~20%,故回退为 1。
    //
    // initial_k_for_with 注入硬件上限:本套件不得依赖跑测机器的核数。
    #[test]
    fn baseline_single_for_tcp() {
        let cfg = ClientConfig::default();
        let (k, _hw) = initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 8);
        // 2026-10-20 三机复测:K=2 把 4/16 流从 2.07/2.18G 提到 2.21/2.31G
        // (K=1 单载体封顶与流数无关)。详见 default_carriers 文档。
        assert_eq!(k, 2, "tcp 默认载体数为 2");
        // 显式请求多载体时收敛逻辑不变(基线回退不影响显式路径)。
        let (final_k, drops) = plan_convergence_diag(4, &[8, 8, 8]);
        assert_eq!(final_k, 4, "显式 K=4 且服务端允许 8 时保持 4");
        assert!(drops.is_empty(), "K=4 <= 服务端 8,无成员可摘");
        let (capped, _) = plan_convergence_diag(4, &[2]);
        assert_eq!(capped, 2, "服务端只允许 2 时收敛到 2");
    }

    // ---- RTT 探针的协议 gate(round-78)-------------------------------
    //
    // 修前 gate 在探测**之后**:quic/kcp 与非 multiplex 也会白打一条 TCP
    // (accept 完立刻断),探测结果随后被丢弃。现在 gate 提到探测之前。
    //
    // 用 rh-transport 的探针计数断言「一次都没有探测」——纯功能断言
    // (K 等于 1)在修前也成立,区分不了两条路径。

    static K_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// 非 tcp_based 协议(quic/kcp)不得触发探测。
    #[tokio::test]
    async fn non_tcp_protocol_skips_probe() {
        let _g = K_LOCK.lock().await;
        rh_transport::probe_cache_clear();
        let before = rh_transport::probe_call_count();
        for p in [rh_transport::Protocol::Quic, rh_transport::Protocol::Kcp] {
            let cfg = ClientConfig {
                server_addr: "203.0.113.9:7000".into(),
                ..ClientConfig::default()
            };
            let (k, _hw) = initial_k_for_async(&cfg, p, 8, PROBE_ADDR).await;
            assert_eq!(k, 1, "{p:?} 必须单载体");
        }
        assert_eq!(
            rh_transport::probe_call_count(),
            before,
            "quic/kcp 不得触发 RTT 探测"
        );
    }

    /// multiplex=false 的 tcp 同样不探测(恒单载体)。
    #[tokio::test]
    async fn non_multiplex_skips_probe() {
        let _g = K_LOCK.lock().await;
        rh_transport::probe_cache_clear();
        let before = rh_transport::probe_call_count();
        let cfg = ClientConfig {
            server_addr: "203.0.113.9:7000".into(),
            multiplex: false,
            ..ClientConfig::default()
        };
        let (k, _hw) = initial_k_for_async(&cfg, rh_transport::Protocol::Tcp, 8, PROBE_ADDR).await;
        assert_eq!(k, 1, "multiplex=false 必须单载体");
        assert_eq!(
            rh_transport::probe_call_count(),
            before,
            "multiplex=false 不得触发 RTT 探测"
        );
    }

    /// 红线:显式 mux_pool_size 最高优先,且**不探测**。
    #[tokio::test]
    async fn explicit_pool_size_skips_probe() {
        let _g = K_LOCK.lock().await;
        rh_transport::probe_cache_clear();
        let before = rh_transport::probe_call_count();
        let cfg = ClientConfig {
            server_addr: "203.0.113.9:7000".into(),
            mux_pool_size: Some(3),
            ..ClientConfig::default()
        };
        let (k, hw) = initial_k_for_async(&cfg, rh_transport::Protocol::Tcp, 8, PROBE_ADDR).await;
        assert_eq!(k, 3, "显式值必须原样生效");
        assert_eq!(hw, 8);
        assert_eq!(
            rh_transport::probe_call_count(),
            before,
            "显式配置不得触发 RTT 探测"
        );
    }

    /// tcp + multiplex + 无显式配置:确实会探测一次(反面证据)。
    #[tokio::test]
    async fn tcp_multiplex_does_probe() {
        let _g = K_LOCK.lock().await;
        rh_transport::probe_cache_clear();
        let before = rh_transport::probe_call_count();
        // 不可达地址:探针会失败,但**必须发生一次尝试**
        let cfg = ClientConfig {
            server_addr: "203.0.113.9:7000".into(),
            ..ClientConfig::default()
        };
        let (k, _hw) = initial_k_for_async(&cfg, rh_transport::Protocol::Tcp, 8, PROBE_ADDR).await;
        // 探测失败 → 1;再与协议基线(2)取 max → 2
        assert_eq!(k, 2, "失败退回 1 后与 tcp 基线 2 取 max");
        assert_eq!(
            rh_transport::probe_call_count(),
            before + 1,
            "tcp+multiplex 必须探测一次"
        );
    }

    /// 探针失败不得阻断连接:返回可用的 K,不 panic、不上抛错误。
    #[tokio::test]
    async fn probe_failure_does_not_block() {
        let _g = K_LOCK.lock().await;
        rh_transport::probe_cache_clear();
        let cfg = ClientConfig {
            server_addr: "203.0.113.9:7000".into(),
            ..ClientConfig::default()
        };
        // 2s 超时下不可达地址会失败;函数必须正常返回
        let (k, hw) = initial_k_for_async(&cfg, rh_transport::Protocol::Tcp, 8, PROBE_ADDR).await;
        assert!((1..=8).contains(&k), "K 必须在合法区间,实际 {k}");
        assert_eq!(hw, 8);
    }

    // 显式请求不再被本地硬件上限钳死(只受 [1,8] 与服务端 max_carriers 约束),
    // 确保 1~2 核云 VPS 上运维显式配置的 mux_pool_size 能生效。
    #[test]
    fn explicit_k_bypasses_hardware_cap_within_bounds() {
        let cfg = ClientConfig {
            mux_pool_size: Some(4),
            ..ClientConfig::default()
        };
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 1).0,
            4,
            "硬件上限 1 时显式 K=4 必须放行(不再被本地硬件上限压回 1)"
        );
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 2).0,
            4,
            "硬件上限 2 时显式 K=4 必须放行"
        );
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Quic, 1).0,
            1,
            "QUIC 恒单载体,不受显式 K 影响"
        );
    }

    /// 回归:广域网(RTT >= 15ms)自动路径按 `wan_cap` 收敛(1 核→2,2 核及以上→4),
    /// 不再被 2 核云 VPS 的 `lan_cap=1` 锁死在单条 TCP 载体。
    #[tokio::test]
    async fn wan_rtt_bypasses_lan_hardware_cap_for_small_vps() {
        // 用本机监听 + mock 慢 accept? 不必:直接测试 auto_carriers 命中
        // 环回(RTT<5ms, LAN) 与显式/边界路径;WAN 曲线的阈值由
        // carriers_for_rtt_thresholds 锁死,此处补测 LAN 2 核=1 与
        // WAN 1 核=2 / 2 核=4 的有效上限决策。
        let _g = K_LOCK.lock().await;
        rh_transport::probe_cache_clear();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acc = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let cfg = ClientConfig::default();
        // 环回 RTT < 5ms(LAN):2 核机(lan_cap=1, wan_cap=4)仍按 lan_cap 收敛到 1
        let (k_lan, cap_lan) =
            initial_k_for_with_caps(&cfg, rh_transport::Protocol::Tls, 1, 4, addr).await;
        assert_eq!(k_lan, 1, "LAN 低延迟下 2 核仍遵循 lan_cap=1");
        assert_eq!(cap_lan, 1);
        acc.abort();

        // 纯函数覆盖 LAN / WAN × 1核 / 2核 / 8核 × elastic=true/false × server_cap × 显式配置矩阵(R3.1):
        let cp_elastic = crate::config::CarrierPoolConfig::default();
        let cp_static = crate::config::CarrierPoolConfig {
            elastic: false,
            ..Default::default()
        };

        // 1) LAN (rtt_k < 4): 静态不开启弹性,不隔离 K=2
        let lan_1c = resolve_auto_plan(1, 2, 1, 2, &cp_elastic);
        assert_eq!(
            (
                lan_1c.initial_k,
                lan_1c.min_k,
                lan_1c.max_k,
                lan_1c.is_wan,
                lan_1c.elastic
            ),
            (1, 1, 1, false, false)
        );
        let lan_2c = resolve_auto_plan(2, 2, 1, 4, &cp_elastic);
        assert_eq!(
            (
                lan_2c.initial_k,
                lan_2c.min_k,
                lan_2c.max_k,
                lan_2c.is_wan,
                lan_2c.elastic
            ),
            (1, 1, 1, false, false)
        );
        let lan_8c = resolve_auto_plan(1, 2, 7, 4, &cp_elastic);
        assert_eq!(
            (
                lan_8c.initial_k,
                lan_8c.min_k,
                lan_8c.max_k,
                lan_8c.hardware_cap,
                lan_8c.is_wan,
                lan_8c.elastic
            ),
            (2, 2, 2, 7, false, false)
        );
        assert!(!lan_8c.control_isolated(2), "LAN K=2 绝不隔离控制载体");

        // 2) WAN (rtt_k >= 4) + elastic=true: 1 核 K=2 (1 控制 + 1 数据), ≥2 核默认 K_init=3 (1 控制 + 2 数据)
        // 1 核(lan_cap=1, wan_cap=2): min=2, max=2, elastic=false, K=2 仍隔离控制载体
        let wan_1c = resolve_auto_plan(4, 2, 1, 2, &cp_elastic);
        assert_eq!(
            (
                wan_1c.initial_k,
                wan_1c.min_k,
                wan_1c.max_k,
                wan_1c.hardware_cap,
                wan_1c.is_wan,
                wan_1c.elastic
            ),
            (2, 2, 2, 2, true, false)
        );
        assert!(wan_1c.control_isolated(2), "1 核 WAN K=2 必须隔离控制载体");
        assert!(!wan_1c.control_isolated(1));
        // 2 核(lan_cap=1, wan_cap=4): 起步 3 (1 控 + 2 数), 弹性 3..=4
        let wan_2c = resolve_auto_plan(4, 2, 1, 4, &cp_elastic);
        assert_eq!(
            (
                wan_2c.initial_k,
                wan_2c.min_k,
                wan_2c.max_k,
                wan_2c.hardware_cap,
                wan_2c.is_wan,
                wan_2c.elastic
            ),
            (3, 3, 4, 4, true, true)
        );
        assert!(wan_2c.control_isolated(3));
        assert!(wan_2c.control_isolated(2));
        // 8 核(lan_cap=7, wan_cap=4): 起步 3 (1 控 + 2 数), 弹性 3..=4(effective_cap=7)
        let wan_8c = resolve_auto_plan(4, 2, 7, 4, &cp_elastic);
        assert_eq!(
            (
                wan_8c.initial_k,
                wan_8c.min_k,
                wan_8c.max_k,
                wan_8c.hardware_cap,
                wan_8c.is_wan,
                wan_8c.elastic
            ),
            (3, 3, 4, 7, true, true)
        );
        // 服务端 cap 二次约束矩阵(server_cap=1/2/3/4/8)
        assert_eq!(wan_8c.effective_bounds(1), (1, 1, false));
        assert_eq!(wan_8c.effective_bounds(2), (2, 2, false));
        assert_eq!(wan_8c.effective_bounds(3), (3, 3, false));
        assert_eq!(wan_8c.effective_bounds(4), (3, 4, true));
        assert_eq!(wan_8c.effective_bounds(8), (3, 4, true));

        // 3) WAN + elastic=false: 一键回退静态 WAN K=auto_max
        let wan_static_2c = resolve_auto_plan(4, 2, 1, 4, &cp_static);
        assert_eq!(
            (
                wan_static_2c.initial_k,
                wan_static_2c.min_k,
                wan_static_2c.max_k,
                wan_static_2c.is_wan,
                wan_static_2c.elastic
            ),
            (4, 4, 4, true, false)
        );

        // 3b) WAN + 显式 min_carriers / max_carriers 覆盖与显式上限钳制矩阵(R3.1 / v0.9.1 方案 2)
        // 仅设 max_carriers=2 时必须钳制默认 min_k=3 → 2,绝不反向抬升用户显式上限
        let cp_max2 = crate::config::CarrierPoolConfig {
            min_carriers: None,
            max_carriers: Some(2),
            ..Default::default()
        };
        let p_max2 = resolve_auto_plan(4, 2, 7, 4, &cp_max2);
        assert_eq!(
            (
                p_max2.initial_k,
                p_max2.min_k,
                p_max2.max_k,
                p_max2.is_wan,
                p_max2.elastic
            ),
            (2, 2, 2, true, false)
        );
        // 仅设 max_carriers=3 时收敛为固定 3
        let cp_max3 = crate::config::CarrierPoolConfig {
            min_carriers: None,
            max_carriers: Some(3),
            ..Default::default()
        };
        let p_max3 = resolve_auto_plan(4, 2, 7, 4, &cp_max3);
        assert_eq!(
            (
                p_max3.initial_k,
                p_max3.min_k,
                p_max3.max_k,
                p_max3.is_wan,
                p_max3.elastic
            ),
            (3, 3, 3, true, false)
        );
        // 仅设 max_carriers=4 → (3, 3, 4, true, true)
        let cp_max4 = crate::config::CarrierPoolConfig {
            min_carriers: None,
            max_carriers: Some(4),
            ..Default::default()
        };
        let p_max4 = resolve_auto_plan(4, 2, 7, 4, &cp_max4);
        assert_eq!(
            (
                p_max4.initial_k,
                p_max4.min_k,
                p_max4.max_k,
                p_max4.is_wan,
                p_max4.elastic
            ),
            (3, 3, 4, true, true)
        );
        // 显式 min_carriers=2 下探省连接 → (2, 2, 4, true, true)
        let cp_min2 = crate::config::CarrierPoolConfig {
            min_carriers: Some(2),
            max_carriers: None,
            ..Default::default()
        };
        let p_min2 = resolve_auto_plan(4, 2, 7, 4, &cp_min2);
        assert_eq!(
            (
                p_min2.initial_k,
                p_min2.min_k,
                p_min2.max_k,
                p_min2.is_wan,
                p_min2.elastic
            ),
            (2, 2, 4, true, true)
        );
        let cp_min3_max4 = crate::config::CarrierPoolConfig {
            min_carriers: Some(3),
            max_carriers: Some(4),
            ..Default::default()
        };
        let p_3_4 = resolve_auto_plan(4, 2, 7, 4, &cp_min3_max4);
        assert_eq!(
            (
                p_3_4.initial_k,
                p_3_4.min_k,
                p_3_4.max_k,
                p_3_4.is_wan,
                p_3_4.elastic
            ),
            (3, 3, 4, true, true)
        );
        let cp_min8 = crate::config::CarrierPoolConfig {
            min_carriers: Some(8),
            max_carriers: None,
            ..Default::default()
        };
        let p_8 = resolve_auto_plan(4, 2, 7, 4, &cp_min8);
        assert_eq!(
            (p_8.initial_k, p_8.min_k, p_8.max_k, p_8.is_wan, p_8.elastic),
            (8, 8, 8, true, false)
        );
        let cp_max6 = crate::config::CarrierPoolConfig {
            min_carriers: None,
            max_carriers: Some(6),
            ..Default::default()
        };
        let p_3_6 = resolve_auto_plan(4, 2, 7, 4, &cp_max6);
        assert_eq!(
            (
                p_3_6.initial_k,
                p_3_6.min_k,
                p_3_6.max_k,
                p_3_6.is_wan,
                p_3_6.elastic
            ),
            (3, 3, 6, true, true)
        );

        // 4) 显式 mux_pool_size=3: is_wan=false, elastic=false, final_k=3 仍隔离控制载体, final_k=2 不隔离
        let cfg_exp = ClientConfig {
            mux_pool_size: Some(3),
            ..Default::default()
        };
        let p_exp =
            sizing_plan_for_with_caps(&cfg_exp, rh_transport::Protocol::Tcp, 8, 4, addr).await;
        assert_eq!(
            (
                p_exp.initial_k,
                p_exp.min_k,
                p_exp.max_k,
                p_exp.is_wan,
                p_exp.elastic
            ),
            (3, 3, 3, false, false)
        );
        assert!(p_exp.control_isolated(3));
        assert!(!p_exp.control_isolated(2));

        // 5) R3.3 杜绝假开关: carrier_pool 字段真实贯通至 RuntimePoolConfig
        let mut cfg_off = ClientConfig::default();
        cfg_off.carrier_pool.health_probe = false;
        cfg_off.carrier_pool.rotate_enabled = false;
        cfg_off.carrier_pool.rotate_min_secs = 600;
        cfg_off.carrier_pool.rotate_max_secs = 900;
        cfg_off.carrier_pool.rotate_min_streams = 1000;
        cfg_off.carrier_pool.rotate_max_streams = 2000;
        let rcfg = build_runtime_pool_config(&cfg_off, false, &wan_8c, 3, 8);
        assert!(rcfg.is_wan);
        assert!(!rcfg.health_probe);
        assert!(!rcfg.rotate_enabled);
        assert!(rcfg.elastic);
        assert_eq!((rcfg.min_k, rcfg.max_k), (3, 4));
        assert_eq!(rcfg.rotate_min_lifetime, Duration::from_secs(600));
        assert_eq!(rcfg.rotate_max_lifetime, Duration::from_secs(900));
        assert_eq!(
            (rcfg.rotate_min_streams, rcfg.rotate_max_streams),
            (1000, 2000)
        );
        // proxy_url 启用时即使 health_probe=true 也强制关闭探针
        let cfg_on = ClientConfig::default();
        let rcfg_proxy = build_runtime_pool_config(&cfg_on, true, &wan_8c, 3, 8);
        assert!(!rcfg_proxy.health_probe);
        assert!(rcfg_proxy.rotate_enabled);
    }

    // 红线 1(round-73 回退):**全部六个协议**的默认基线都是 1。
    // 只有显式配置才可能多载体;硬件上限 1 时任何协议都是单载体。
    #[test]
    fn baseline_single_for_all_protocols() {
        let cfg = ClientConfig::default();
        for p in [
            rh_transport::Protocol::Tcp,
            rh_transport::Protocol::Tls,
            rh_transport::Protocol::Ws,
            rh_transport::Protocol::Wss,
        ] {
            assert_eq!(
                initial_k_for_with(&cfg, p, 8).0,
                2,
                "{p:?} 默认载体数为 2(硬件上限充足时)"
            );
            assert_eq!(
                initial_k_for_with(&cfg, p, 1).0,
                1,
                "硬件上限 1 时任何协议都必须单载体"
            );
        }
        // QUIC/KCP 自带多路复用(且 KCP 背压语义依赖单通道),恒 1。
        for p in [rh_transport::Protocol::Quic, rh_transport::Protocol::Kcp] {
            assert_eq!(initial_k_for_with(&cfg, p, 8).0, 1, "{p:?} 必须单载体");
        }
    }

    // 红线 2:显式 Some(n) 压过基线与本地硬件上限,只受 [1,8] 与服务端 max_carriers 钳制。
    #[test]
    fn explicit_value_overrides_baseline() {
        let cfg = ClientConfig {
            mux_pool_size: Some(3),
            ..ClientConfig::default()
        };
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 4).0,
            3
        );
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 2).0,
            3,
            "显式值不再被本地硬件上限钳死"
        );

        let cfg = ClientConfig {
            mux_pool_size: Some(99),
            ..ClientConfig::default()
        };
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 4).0,
            8,
            "显式超大值只受全局上限 8 钳制"
        );
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tcp, 64).0,
            8,
            "硬件上限再大也钳制到 8"
        );

        // 服务端上限路径的 8 钳制(与硬件无关,纯函数可判定)
        assert_eq!(plan_convergence_diag(8, &[99]), (8, Vec::new()));

        let cfg = ClientConfig {
            mux_pool_size: Some(1),
            ..ClientConfig::default()
        };
        assert_eq!(
            initial_k_for_with(&cfg, rh_transport::Protocol::Tls, 4).0,
            1,
            "显式单载体必须压过任何协议基线"
        );
    }

    // T-E3:服务端 cap=1 → final_k=1,超出部分全部摘除。
    #[test]
    fn server_cap_converges_to_one() {
        let (final_k, drops) = plan_convergence_diag(2, &[1]);
        assert_eq!(final_k, 1);
        assert_eq!(drops, vec![1], "只摘成员 1(成员 0 = 控制流)");
    }

    // 旧服务端不回 ACK(server_caps 空)→ 保守收敛到 1,摘除报到顺序的
    // 尾部(不按失败下标摘——失败可能是轮转落点漂移造成的假失败)。
    #[test]
    fn missing_acks_conservatively_converge() {
        let (final_k, drops) = plan_convergence_diag(3, &[]);
        assert_eq!(final_k, 1);
        assert_eq!(drops, vec![1, 2], "尾部全部摘除");

        // 部分成功:取成功者最小值,只摘尾部
        let (final_k, drops) = plan_convergence_diag(4, &[8, 2]);
        assert_eq!(final_k, 2);
        assert_eq!(drops, vec![2, 3]);
    }

    // T-S3(报文判定部分):ok:true 计入上限并钳制 [1,8];ok:false 保留
    // 错误码;非法 JSON 归为坏报文;三者都不 panic、不阻断后续载体。
    #[test]
    fn attach_ack_payload_classification() {
        assert_eq!(
            parse_attach_ack_payload(br#"{"ok":true,"max_carriers":8}"#),
            AckPayload::Ok(8)
        );
        assert_eq!(
            parse_attach_ack_payload(br#"{"ok":true,"max_carriers":99}"#),
            AckPayload::Ok(8),
            "服务端上限必须钳制到 8"
        );
        assert_eq!(
            parse_attach_ack_payload(
                br#"{"ok":false,"error_code":"SESSION_MISMATCH","max_carriers":8}"#
            ),
            AckPayload::Rejected(Some("SESSION_MISMATCH".into()))
        );
        assert!(matches!(
            parse_attach_ack_payload(b"not-json"),
            AckPayload::Bad(_)
        ));
        // 超时/非 ACK 帧/读错误在调用侧归入"未确认"——不代表该成员死亡,
        // 但会记录该次报到的载体身份,收敛时按身份摘除(不按下标摘除);
        // 保守上限仍由 server_caps 为空时的 1 兜住。
    }

    // 服务端 cap 大于 initial_k:不补拨(红线 3),drop_set 为空。
    #[test]
    fn larger_server_cap_never_adds_carriers() {
        let (final_k, drops) = plan_convergence_diag(2, &[8]);
        assert_eq!(final_k, 2, "不因 max_carriers 变大而补拨");
        assert!(drops.is_empty());
    }

    // T-R4(round-10.1):待摘除集合 = 失败身份 ∪ 超出保留额的成功载体。注入
    // 成员表模拟"报到窗口内 reaper 已压缩成员表"与"重拨补位拿新 id"两种
    // 形态:保留额按**当前表内成功数**计,失败身份在表的任何位置都照样摘除。
    #[test]
    fn detach_set_merges_failed_ids_and_table_tail() {
        // 表未压缩:4 成员(1..=4),final_k=2 → 控制载体 1 占一个名额,成功
        // 成员 3 保留,成员 4 超出;失败身份 2 合并。成员 3 必须保留——
        // 按 skip(final_k) 取尾部会把它误摘,物理载体只剩控制载体一条。
        assert_eq!(plan_detach_set(&[1, 2, 3, 4], 2, &[2], 1), vec![2, 4]);
        // 复核 finding 的最小复现:initial_k=3、final_k=2、第 1 次报到失败
        // (成员 2)、第 2 次成功(成员 3)→ 只摘失败的 2。
        assert_eq!(plan_detach_set(&[1, 2, 3], 2, &[2], 1), vec![2]);
        // 表已压缩(成员 2 被 reaper 剔除,表 [1,3,4,5]):控制载体 + 成功
        // 成员 3 保留,尾部 4,5 摘除
        assert_eq!(plan_detach_set(&[1, 3, 4, 5], 2, &[], 1), vec![4, 5]);
        // 重拨补位:失败身份 7 已在表中(位置靠后),与尾部去重
        assert_eq!(plan_detach_set(&[1, 7, 8], 1, &[7], 1), vec![7, 8]);
        // 失败身份已不在表(被并发剔除):集合只含尾部,摘除时该 id 返回
        // false(幂等),不 panic 也不误摘其它成员
        assert_eq!(plan_detach_set(&[1, 2], 1, &[99], 1), vec![2, 99]);
        // 无失败且表长 == final_k:无需摘除
        assert!(plan_detach_set(&[1, 2], 2, &[], 1).is_empty());
        // failed_ids 重复去重
        assert_eq!(plan_detach_set(&[1, 2, 3], 1, &[2, 2], 1), vec![2, 3]);
        // 控制载体永不摘除:即便它落在尾部或出现在失败身份里
        assert_eq!(plan_detach_set(&[1, 2, 3], 1, &[1], 1), vec![2, 3]);
        assert_eq!(plan_detach_set(&[4, 1], 1, &[4], 1), vec![4]);
        // 控制载体已被 reaper 剔除时它不再占保留名额:保留成功的前 final_k 个
        assert_eq!(plan_detach_set(&[2, 3, 4], 2, &[], 1), vec![4]);
        // 前缀内失败多于名额:失败全摘;成功且非控制的只剩 2 条,少于保留
        // 额(final_k - 1)时不再多摘——不误杀任何一个成功载体
        assert_eq!(plan_detach_set(&[1, 2, 3, 4, 5], 3, &[2, 3], 1), vec![2, 3]);
    }

    // ===== round-10.2 §2.2:终态收敛存活过滤 =====

    use std::pin::Pin;
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll, Waker};

    struct KillState {
        dead: AtomicBool,
        waker: std::sync::Mutex<Option<Waker>>,
    }

    impl KillState {
        fn kill(&self) {
            self.dead.store(true, Ordering::SeqCst);
            if let Some(w) = self.waker.lock().unwrap().take() {
                w.wake();
            }
        }
    }

    /// 可杀载体 IO:kill 后读侧立即 BrokenPipe 并唤醒挂起的 driver。
    struct KillIo {
        inner: tokio::io::DuplexStream,
        state: Arc<KillState>,
    }

    impl tokio::io::AsyncRead for KillIo {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let this = self.get_mut();
            if this.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            let r = Pin::new(&mut this.inner).poll_read(cx, buf);
            if r.is_pending() {
                *this.state.waker.lock().unwrap() = Some(cx.waker().clone());
            }
            if this.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            r
        }
    }

    impl tokio::io::AsyncWrite for KillIo {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            if self.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }
        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    /// 建一条可杀客户端载体,返回 (池成员, 对端保活, kill 开关)。
    fn killable_client_carrier() -> (
        rh_transport::mux::YamuxMultiplexer,
        tokio::io::DuplexStream,
        Arc<KillState>,
    ) {
        let (a, b) = tokio::io::duplex(256 * 1024);
        let state = Arc::new(KillState {
            dead: AtomicBool::new(false),
            waker: std::sync::Mutex::new(None),
        });
        let io = KillIo {
            inner: a,
            state: state.clone(),
        };
        let mux = rh_transport::wrap_stream_as_client(Box::new(io), true, 16);
        let mux = Arc::try_unwrap(mux)
            .ok()
            .expect("sole owner")
            .into_yamux()
            .unwrap();
        (mux, b, state)
    }

    /// round-10.2 §2.2 regression:成员表 `[健康, dead-but-unreaped, 健康]`、
    /// final_k=2 时,终态收敛按存活表计保留额——必须**不摘**第三个健康
    /// 成员(修复前按全表计数会把保留额算给 dead 成员,误摘健康成员,
    /// 终态 live 载体只剩 1)。断言终态 live_carriers == 2。
    #[tokio::test]
    async fn termina_convergence_skips_dead_member() {
        let (m0, _peer0, _k0) = killable_client_carrier();
        let (m1, _peer1, k1) = killable_client_carrier();
        let (m2, _peer2, _k2) = killable_client_carrier();
        let pool = rh_transport::Multiplexer::yamux_pool_client(vec![m0, m1, m2], None);
        let ids = pool.member_ids().await;
        assert_eq!(ids.len(), 3);
        let control_id = ids[0];

        // 杀中间成员:等它被标记 dead,但健康监视(500ms 周期)尚未 reap
        // ——这正是"dead-but-unreaped"窗口。
        k1.kill();
        let t0 = std::time::Instant::now();
        while pool.member_ids().await.len() != 3 || pool.pool_live_carriers().await != Some(2) {
            assert!(
                t0.elapsed() < std::time::Duration::from_millis(400),
                "中间成员必须 dead 但未被 reap(窗口内)"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }

        // final_k=2:控制成员 1 + 一个健康成员应保留;第三个健康成员不得被摘。
        terminal_convergence(&pool, 2, control_id).await;

        let live_ids = pool.live_member_ids().await;
        assert_eq!(
            live_ids.len(),
            2,
            "终态存活载体必须为 2(不得把保留额算给 dead 成员后误摘健康成员)"
        );
        assert_eq!(pool.pool_live_carriers().await, Some(2));
        assert!(
            live_ids.contains(&ids[2]),
            "第三个健康成员必须保留(修复前会被误摘)"
        );
        assert!(live_ids.contains(&control_id), "控制成员必须保留");
    }

    /// round-10.2 复核回归:按**生产顺序**走初次收敛 + 终态收敛。成员表
    /// `[健康, dead-but-unreaped, 健康]`、final_k=2 时,初次收敛若按未过滤
    /// 的 `member_ids` 计保留额,会把 dead 成员算进 keep_others,第三个
    /// 健康成员在此就被摘掉;终态收敛只减不增,补不回来,终态 live=1。
    /// 修复后两次收敛同按存活表计额,终态 live=2。
    #[tokio::test]
    async fn initial_then_terminal_convergence_skips_dead_member() {
        let (m0, _peer0, _k0) = killable_client_carrier();
        let (m1, _peer1, k1) = killable_client_carrier();
        let (m2, _peer2, _k2) = killable_client_carrier();
        let pool = rh_transport::Multiplexer::yamux_pool_client(vec![m0, m1, m2], None);
        let ids = pool.member_ids().await;
        assert_eq!(ids.len(), 3);
        let control_id = ids[0];

        k1.kill();
        let t0 = std::time::Instant::now();
        while pool.member_ids().await.len() != 3 || pool.pool_live_carriers().await != Some(2) {
            assert!(
                t0.elapsed() < std::time::Duration::from_millis(400),
                "中间成员必须 dead 但未被 reap(窗口内)"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }

        // 生产顺序:初次收敛 → 终态收敛。
        initial_convergence(&pool, 2, &[], control_id).await;
        terminal_convergence(&pool, 2, control_id).await;

        let live_ids = pool.live_member_ids().await;
        assert_eq!(
            live_ids.len(),
            2,
            "生产顺序必须保留 2 条存活载体(初次收敛不得把额度算给 dead 成员)"
        );
        assert_eq!(pool.pool_live_carriers().await, Some(2));
        assert!(live_ids.contains(&ids[2]), "第三个健康成员必须保留");
        assert!(live_ids.contains(&control_id), "控制成员必须保留");
    }
}

#[cfg(test)]
mod cert_binding_tests {
    //! 证书下发机制的判定核心:**这是防中间人的唯一判据**,必须精确锁定。
    //!
    //! 中间人的可行路径被这三条测试覆盖:
    //! 1. 它不知道 secret → 造不出能解开的密文(改密文即失败);
    //! 2. 它能转发真密文,但自己的握手证书不同 → 比对不一致即失败;
    //! 3. 它想丢弃该帧让校验静默跳过 → 已由 `verify_server_cert` 的
    //!    降级防护拒绝(此处无法直接测超时,靠代码约束)。
    use super::*;

    // 绑定校验的开关判定。这里同时锁住两个曾经各自写错一次的方向:
    //   - 只看 `is_encrypted()`:insecure 的客户端被强制 fail-closed
    //     (E2E 的 tls/wss/quic 全红);
    //   - 只看 `secret_verified`:明文 tcp/ws/kcp 也在等一个永远不会来的帧
    //     (报 `收到 FrameType(258)` = SERVICE_SYNC)。
    #[test]
    fn cert_binding_requires_encrypted_protocol_and_secret_verified() {
        use rh_transport::Protocol;
        // 唯一该做的组合:加密协议 + 零配置档
        for p in [Protocol::Tls, Protocol::Wss, Protocol::Quic] {
            assert!(
                cert_binding_required(p, true),
                "{p:?} 在 secret_verified 下必须做绑定校验"
            );
        }
        // 明文协议:没有 TLS 证书,服务端不下发该帧
        for p in [Protocol::Tcp, Protocol::Ws, Protocol::Kcp] {
            assert!(
                !cert_binding_required(p, true),
                "{p:?} 无 TLS 证书,不得要求下发帧(否则等一条永不到来的帧)"
            );
        }
        // 加密协议但已有别的信任来源:pin/CA/insecure 都不该被这里拦
        for p in [Protocol::Tls, Protocol::Wss, Protocol::Quic] {
            assert!(
                !cert_binding_required(p, false),
                "{p:?} 在非 secret_verified 下不得强制下发帧绑定"
            );
        }
    }

    const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";

    fn seal(secret: &[u8], cert: &[u8]) -> rh_protocol::certprov::SealedCert {
        rh_protocol::certprov::seal_cert(secret, [9u8; 12], cert).expect("seal")
    }

    /// 诚实服务端:下发的就是握手出示的 → 通过。
    #[test]
    fn honest_server_passes() {
        let cert = b"real-server-leaf-der";
        let sealed = seal(SECRET, cert);
        assert!(compare_announced_cert(SECRET, &sealed, cert).is_ok());
    }

    /// 中间人用自己的证书与应用层握手,同时**原样转发**真服务端的密文。
    /// 客户端解出的是真证书,但握手看到的是中间人证书 → 必须拒绝。
    #[test]
    fn mitm_with_own_cert_is_rejected() {
        let real = b"real-server-leaf-der";
        let mitm = b"mitm-leaf-der-different";
        let sealed = seal(SECRET, real); // 真服务端发出的密文,中间人解不开只能转发
        let e = compare_announced_cert(SECRET, &sealed, mitm).unwrap_err();
        assert!(
            e.to_string().contains("中间人"),
            "应在错误里明确指出中间人风险,实际: {e}"
        );
    }

    /// 中间人不知道 secret,自行加密一张假证书:客户端解不开 → 拒绝。
    #[test]
    fn mitm_cannot_forge_sealed_cert() {
        let attacker_secret = b"attacker-guessed-wrong-secret";
        let sealed = seal(attacker_secret, b"forged");
        let e = compare_announced_cert(SECRET, &sealed, b"forged").unwrap_err();
        assert!(
            e.to_string().contains("无法解密"),
            "攻击者伪造的密文必须解不开,实际: {e}"
        );
    }

    /// 密文被篡改(位翻转)→ GCM tag 校验失败 → 拒绝。
    #[test]
    fn tampered_sealed_cert_is_rejected() {
        let cert = b"real-server-leaf-der";
        let mut sealed = seal(SECRET, cert);
        sealed.ciphertext[0] ^= 0x01;
        let e = compare_announced_cert(SECRET, &sealed, cert).unwrap_err();
        assert!(e.to_string().contains("无法解密"), "实际: {e}");
    }

    /// 客户端 secret 配错:同样解不开 → 明确报错而不是放行。
    #[test]
    fn wrong_local_secret_is_rejected() {
        let cert = b"real-server-leaf-der";
        let sealed = seal(SECRET, cert);
        let e = compare_announced_cert(b"wrong-local-secret", &sealed, cert).unwrap_err();
        assert!(e.to_string().contains("无法解密"), "实际: {e}");
    }
}

#[cfg(test)]
mod multi_carrier_cert_tests {
    use super::*;

    /// 所有载体证书都一致 → 通过。
    #[test]
    fn all_carriers_matching_passes() {
        let cert = vec![1u8; 32];
        let seen = vec![cert.clone(), cert.clone(), cert.clone()];
        assert!(verify_all_carrier_certs(&cert, &seen).is_ok());
    }

    /// **只有附加载体**不一致 → 必须失败。
    ///
    /// 这正是修前的漏洞:控制载体(第 0 条)正常,附加载体被中间人替换,
    /// 而旧代码只校验第 0 条,于是整体放行。
    #[test]
    fn one_tampered_extra_carrier_fails() {
        let cert = vec![1u8; 32];
        let mitm = vec![2u8; 32];
        let seen = vec![cert.clone(), mitm, cert.clone()];
        let e = verify_all_carrier_certs(&cert, &seen).unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("载体 #1"), "必须指出是第 1 条载体: {msg}");
        assert!(msg.contains("中间人"), "必须说明可能被截断: {msg}");
    }

    /// 一个证书都没记录 → 失败(不得当作"无需校验")。
    #[test]
    fn empty_seen_list_fails() {
        let cert = vec![1u8; 32];
        assert!(verify_all_carrier_certs(&cert, &[]).is_err());
    }

    /// 单载体正常路径不能误杀。
    #[test]
    fn single_carrier_ok() {
        let cert = vec![9u8; 16];
        assert!(verify_all_carrier_certs(&cert, std::slice::from_ref(&cert)).is_ok());
    }
}

#[cfg(test)]
mod fatal_error_tests {
    //! 回归:`main` 的重连退避必须能**认出**服务端拒绝。
    //!
    //! 修前这条判定是 `msg.contains("session rejected")`,而那个串只在
    //! `dispatch_frame` 里产生、又被 `run_loop` 的 `()` 吞掉;握手阶段的
    //! 措辞是 `server rejected:` / `hello rejected:`。于是「凭据错误 → 顶到
    //! 最大退避 + 醒目 error」整段是死代码,凭据错误照旧无限重试。
    //!
    //! 这里的断言全部落在**类型**上:文案随便改,这些用例都不该动。

    use super::*;

    #[test]
    fn handshake_rejection_is_fatal_and_carries_code() {
        // 握手阶段三处拒绝点都经 `reject(code)`,必须能还原成 Fatal
        for code in ["AUTH_FAILED", "CLIENT_DISABLED", "UNKNOWN"] {
            let err = reject(code);
            let sess = err
                .downcast::<SessionError>()
                .expect("reject() 必须产出可 downcast 的 SessionError");
            assert_eq!(
                sess.fatal_kind(),
                Some(&FatalKind::Rejected(code.to_string())),
                "code={code} 必须被判为致命并原样保留"
            );
        }
    }

    /// ERROR 帧的载荷是 `ServerMessage::Error` **信封**,不是裸结构。
    ///
    /// 修前按裸 `ErrorMessage` 反序列化,必然失败 → 每例拒绝都变成
    /// `server error (unparsable)`,错误码丢失。这里直接锁住三种形态。
    #[test]
    fn error_code_parsed_from_envelope_not_only_bare_struct() {
        // 服务端真实形态(信封)
        let envelope =
            serde_json::to_vec(&ServerMessage::Error(rh_protocol::message::ErrorMessage {
                code: "CLIENT_DISABLED".into(),
                message: "client disabled".into(),
            }))
            .unwrap();
        assert_eq!(parse_error_code(&envelope), "CLIENT_DISABLED");

        // 兼容老服务端的裸结构
        let bare = br#"{"code":"AUTH_FAILED","message":"bad credentials"}"#;
        assert_eq!(parse_error_code(bare), "AUTH_FAILED");

        // 完全解析不出:落 UNKNOWN,但不得 panic
        assert_eq!(parse_error_code(b"not json"), "UNKNOWN");
    }

    #[test]
    fn version_mismatch_is_fatal() {
        let err = reject_version();
        let sess = err.downcast::<SessionError>().unwrap();
        assert_eq!(sess.fatal_kind(), Some(&FatalKind::VersionMismatch));
    }

    /// 普通错误不得被判为致命 —— 否则一次网络抖动就会把客户端钉在 60s 退避。
    #[test]
    fn transient_errors_are_not_fatal() {
        for msg in [
            "connection reset by peer",
            "hello timeout",
            "control link watchdog: no server frames",
            // 修前的判定串:现在**故意**不再有任何特殊含义
            "session rejected: AUTH_FAILED",
        ] {
            let e = SessionError::Transient(anyhow::anyhow!(msg));
            assert!(e.fatal_kind().is_none(), "普通断线 {msg:?} 不得被判为致命");
        }
    }

    /// 运维提示必须与错误码对应,不能给「检查 secret」这类误导性建议。
    #[test]
    fn advice_matches_error_code() {
        assert!(FatalKind::Rejected("AUTH_FAILED".into())
            .advice()
            .contains("secret"));
        assert!(FatalKind::Rejected("CLIENT_DISABLED".into())
            .advice()
            .contains("禁用"));
        assert!(FatalKind::VersionMismatch.advice().contains("升级"));
    }

    /// `connect_and_run` 的公开签名必须保留致命信息:用一个必然失败的
    /// 握手路径(连不上的地址)验证「普通错误仍归为 Transient」。
    #[tokio::test]
    async fn unreachable_server_is_transient() {
        let cfg = Arc::new(crate::config::ClientConfig {
            server_addr: "127.0.0.1:1".into(),
            protocol: "tcp".into(),
            client_id: "c".into(),
            secret: "s".repeat(32),
            ..Default::default()
        });
        let r = connect_and_run(cfg, CancellationToken::new()).await;
        match r {
            Err(e) => assert!(
                e.fatal_kind().is_none(),
                "连不上服务端是普通错误,不得判为致命:{e}"
            ),
            Ok(()) => panic!("127.0.0.1:1 不该连上"),
        }
    }
}

#[cfg(test)]
mod control_frame_tests {
    use super::*;
    use rh_protocol::message::{HealthReport, NatHoleReport, Ping, UserConnect};

    /// 用真实的 `read_frame` 解一段字节,返回 (FrameType, payload)。
    async fn decode(bytes: &[u8]) -> (FrameType, bytes::Bytes) {
        let mut cur = std::io::Cursor::new(bytes.to_vec());
        let mut buf = bytes::BytesMut::new();
        rh_protocol::frame::read_frame(&mut cur, &mut buf)
            .await
            .expect("对端必须能解出该帧")
    }

    /// 回归:控制帧形状零变更 —— 与修前「先 to_vec 再 write_frame」的
    /// 字节完全一致(逐字节比对),且能被 read_frame 正确解出。
    #[tokio::test]
    async fn control_frame_bytes_identical_to_legacy_path() {
        let msgs = vec![
            ClientMessage::Ping(Ping {
                ts_ms: 1_700_000_000_123,
                probe: false,
            }),
            ClientMessage::UserConnect(UserConnect {
                visitor_id: 42,
                user_conn_id: 7,
                src_addr: "203.0.113.5:54321".into(),
                udp: false,
            }),
            ClientMessage::HealthReport(HealthReport {
                proxy_id: 9,
                healthy: true,
                reason: String::new(),
            }),
            ClientMessage::NatHoleReport(NatHoleReport {
                transaction_id: "tx-abc".into(),
                candidates: vec!["198.51.100.7:7000".into()],
                nat_behavior: "endpoint-independent".into(),
            }),
        ];
        for m in msgs {
            let ty = frame_type_of_client(&m);
            let payload = serde_json::to_vec(&m).unwrap();

            // 修前路径:write_frame 内部 encode_frame_bytes
            let mut legacy = Vec::new();
            rh_protocol::frame::write_frame(&mut legacy, ty, &payload)
                .await
                .unwrap();

            // 修后路径
            let now = encode_control_frame(&m).expect("必须编码成功");

            assert_eq!(
                now.as_ref(),
                legacy.as_slice(),
                "{ty:?} 的帧字节与修前不一致(线格式被改动)"
            );

            // 对端可解,且 FrameType 与 payload 语义不变
            let (got_ty, got_payload) = decode(&now).await;
            assert_eq!(got_ty, ty, "FrameType 映射被改动");
            assert_eq!(
                got_payload.as_ref(),
                payload.as_slice(),
                "payload 字节被改动"
            );
        }
    }

    /// 每种 ClientMessage 变体都映射到预期的 FrameType(红线:映射不变)。
    #[test]
    fn frame_type_mapping_unchanged() {
        use rh_protocol::message::{ApplyResult, DataChannelHello, Hello};
        let cases: Vec<(ClientMessage, FrameType)> = vec![
            (
                ClientMessage::Hello(Hello {
                    client_id: "c".into(),
                    version: "1".into(),
                    hostname: String::new(),
                    os: String::new(),
                    arch: String::new(),
                    capabilities: vec![],
                    session_id: None,
                    attach_auth: None,
                    reported_ips: Vec::new(),
                }),
                FrameType::HELLO,
            ),
            (
                ClientMessage::Ping(Ping {
                    ts_ms: 0,
                    probe: false,
                }),
                FrameType::PING,
            ),
            (ClientMessage::SyncRequest {}, FrameType::SYNC_REQUEST),
            (
                ClientMessage::DataChannelHello(DataChannelHello {
                    session_id: "s".into(),
                    request_id: 1,
                }),
                FrameType::DATA_CHANNEL_HELLO,
            ),
            (
                ClientMessage::ApplyResult(ApplyResult {
                    revision: 1,
                    ok: true,
                    service_id: None,
                    entity: None,
                    error: None,
                }),
                FrameType::APPLY_RESULT,
            ),
        ];
        for (m, want) in cases {
            assert_eq!(frame_type_of_client(&m), want, "FrameType 映射被改动");
        }
    }

    /// 红线:超限载荷必须被拒绝,**不得**编码出一个腐化帧。
    #[test]
    fn oversized_payload_is_rejected() {
        // 构造一条 payload 明确超过 MAX_FRAME_LEN 的消息:UserConnect 的
        // src_addr 是可变长字符串,直接塞满。
        let huge = "x".repeat(rh_protocol::frame::MAX_FRAME_LEN + 1);
        let m = ClientMessage::UserConnect(UserConnect {
            visitor_id: 1,
            user_conn_id: 2,
            src_addr: huge,
            udp: false,
        });
        assert!(
            encode_control_frame(&m).is_none(),
            "超限载荷必须被拒绝(否则对端会以 TooLarge 关连接)"
        );
    }

    /// 边界:恰好 MAX_FRAME_LEN 的载荷必须放行。
    #[test]
    fn payload_at_limit_is_accepted() {
        // 先算出一条消息的固定开销,再补齐到恰好 MAX_FRAME_LEN。
        let probe = ClientMessage::UserConnect(UserConnect {
            visitor_id: 1,
            user_conn_id: 2,
            src_addr: String::new(),
            udp: false,
        });
        let base = serde_json::to_vec(&probe).unwrap().len();
        let fill = rh_protocol::frame::MAX_FRAME_LEN - base;
        let m = ClientMessage::UserConnect(UserConnect {
            visitor_id: 1,
            user_conn_id: 2,
            src_addr: "x".repeat(fill),
            udp: false,
        });
        let payload_len = serde_json::to_vec(&m).unwrap().len();
        assert_eq!(payload_len, rh_protocol::frame::MAX_FRAME_LEN);
        assert!(encode_control_frame(&m).is_some(), "恰为上限的载荷必须放行");
    }

    /// 计数探针:每消息只编码一次(`encode_frame_bytes` 恰好被调用 1 次)。
    ///
    /// 修前的路径是「to_vec → 队列 → write_frame 内再 encode 一次」,即
    /// 同一消息会经历一次序列化 + 一次成帧拷贝;这里锁住「成帧只做一次」。
    #[tokio::test]
    async fn each_message_is_framed_exactly_once() {
        let (tx, mut rx) = mpsc::channel::<bytes::Bytes>(256);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });

        let m = ClientMessage::Ping(Ping {
            ts_ms: 99,
            probe: false,
        });
        assert!(sess.send_msg(m.clone()).await);
        let got = rx.recv().await.expect("队列里必须有一帧");

        // 队列元素**就是完整帧**:长度 = 头 + payload,且能被 read_frame 解出
        let payload = serde_json::to_vec(&m).unwrap();
        assert_eq!(
            got.len(),
            rh_protocol::frame::HEADER_LEN + payload.len(),
            "队列元素必须已是完整帧(头 + payload),否则下行还要再成帧一次"
        );
        let (ty, body) = decode(&got).await;
        assert_eq!(ty, frame_type_of_client(&m));
        assert_eq!(body.as_ref(), payload.as_slice());

        // run_loop 侧只做 write_all:用一个 Vec 承接,字节必须与原帧完全一致
        let mut sink: Vec<u8> = Vec::new();
        use tokio::io::AsyncWriteExt as _;
        sink.write_all(&got).await.unwrap();
        assert_eq!(sink, got.to_vec(), "write_all 不得改动帧字节");
    }

    /// 背压语义:队列容量 256,塞满 256 帧后第 257 次 send 必须 await
    /// (而不是丢弃或扩容)。
    #[tokio::test]
    async fn queue_capacity_preserves_backpressure() {
        let (tx, mut rx) = mpsc::channel::<bytes::Bytes>(256);
        // 256 条应能立即入队
        for i in 0..256 {
            tx.send(bytes::Bytes::from(vec![i as u8]))
                .await
                .expect("容量 256 内必须能入队");
        }
        // 第 257 条:通道满 → 必须 pending
        let extra = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            tx.send(bytes::Bytes::from_static(b"257")),
        )
        .await;
        assert!(
            extra.is_err(),
            "队满时 send 必须 await(背压语义),不得静默丢弃"
        );

        // 消费一条后应恢复可写
        let _ = rx.recv().await;
        let ok = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            tx.send(bytes::Bytes::from_static(b"257")),
        )
        .await;
        assert!(ok.is_ok(), "消费后必须能继续入队");
    }

    /// 序列化失败可选地返回 false(不 panic)。这里只验"不发出去"的语义:
    /// 用超限消息走 send_msg 路径,必须返回 false 且队列为空。
    #[tokio::test]
    async fn send_msg_returns_false_on_oversized() {
        let (tx, mut rx) = mpsc::channel::<bytes::Bytes>(256);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });
        let huge = "x".repeat(rh_protocol::frame::MAX_FRAME_LEN + 1);
        let m = ClientMessage::UserConnect(UserConnect {
            visitor_id: 1,
            user_conn_id: 2,
            src_addr: huge,
            udp: false,
        });
        assert!(!sess.send_msg(m).await, "超限消息必须返回 false");
        assert!(
            rx.try_recv().is_err(),
            "超限消息不得进入队列(否则会发出腐化帧)"
        );
    }
}

#[cfg(test)]
mod waiting_ttl_tests {
    use super::*;

    /// 测试用会话(只需 waiting 表与 cancel 可用)。
    async fn test_session() -> (Arc<ClientSession>, mpsc::Receiver<bytes::Bytes>) {
        let (tx, rx) = mpsc::channel::<bytes::Bytes>(256);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });
        (sess, rx)
    }

    /// 造一条真实的本地 TCP 连接对(登记进 waiting 表需要真 TcpStream)。
    async fn tcp_conn() -> tokio::net::TcpStream {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = l.local_addr().unwrap();
        let c = tokio::net::TcpStream::connect(a).await.unwrap();
        // listener 侧立即接受并丢弃,避免 accept 队列堆积
        tokio::spawn(async move {
            let _ = l.accept().await;
        });
        c
    }

    /// 验收:1000 个 waiting 条目、1s 内全部交付,结束后表为空。
    ///
    /// 「交付」= `take_waiting`(与 deliver_relay 成功路径同语义)。修前
    /// 每条会额外 spawn 一个 sleep 任务,交付后仍活到 10s;现在没有
    /// 每连接任务,交付即出表。
    #[tokio::test]
    async fn thousand_entries_delivered_within_1s_no_residual_tasks() {
        let (sess, _rx) = test_session().await;
        const N: u64 = 1000;

        for id in 0..N {
            let c = tcp_conn().await;
            sess.insert_waiting(id, c, 1).await;
        }
        assert_eq!(
            sess.waiting.lock().await.len() as u64,
            N,
            "1000 条必须全部登记"
        );

        // 1s 内全部交付
        let t0 = std::time::Instant::now();
        for id in 0..N {
            let got = sess.take_waiting(id).await;
            assert!(got.is_some(), "条目 {id} 必须可交付");
        }
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "1000 条交付耗时 {elapsed:?},超过 1s"
        );

        assert!(sess.waiting.lock().await.is_empty(), "全部交付后表必须为空");

        // 没有残留的每连接任务:交付后再 sweep 一轮,不应有可淘汰项
        assert_eq!(sess.sweep_waiting().await, 0, "交付后不得有残留条目");

        // 修前的 1000 个 sleep 任务此时仍会存活:用一个可观测的替代证明
        // —— 登记→交付全程没有 spawn 任何任务(见 spawn_waiting_sweeper 的
        // 单一任务设计);这里断言 tokio 运行时未因本测试产生额外常驻任务
        // 不现实,故以「表为空 + 无淘汰项」作为结构性证据。
    }

    /// **红线**:TTL 的绝对值必须是 10s —— 用字面量断言,不引用常量本身。
    ///
    /// 引用 `WAITING_TTL` 的测试是自证循环:把常量改成 1s,断言跟着改
    /// 就永远绿(实测过:第一版正是如此,负向验证抓不到)。
    #[test]
    fn ttl_is_exactly_ten_seconds() {
        assert_eq!(
            WAITING_TTL,
            Duration::from_secs(10),
            "waiting 表 TTL 语义是 10s,不得改动"
        );
    }

    /// 扫描周期应显著小于 TTL(否则过期条目会滞留一个周期量级)。
    #[test]
    fn sweep_interval_shorter_than_ttl() {
        assert!(
            WAITING_SWEEP_INTERVAL < WAITING_TTL / 2,
            "扫描周期必须明显小于 TTL"
        );
    }

    /// TTL 边界:9s 的保留、11s 的淘汰(用**字面量**秒数,不引用常量)。
    #[tokio::test]
    async fn sweep_evicts_only_expired() {
        let (sess, _rx) = test_session().await;
        // 一条「已超 10s」的条目
        let c = tcp_conn().await;
        sess.insert_waiting(1, c, 7).await;
        {
            let mut w = sess.waiting.lock().await;
            if let Some((_, _, at)) = w.get_mut(&1) {
                *at = std::time::Instant::now() - Duration::from_secs(11);
            }
        }
        // 一条「9s 前登记」的条目(未过期)
        let c2 = tcp_conn().await;
        sess.insert_waiting(2, c2, 7).await;
        {
            let mut w = sess.waiting.lock().await;
            if let Some((_, _, at)) = w.get_mut(&2) {
                *at = std::time::Instant::now() - Duration::from_secs(9);
            }
        }

        let evicted = sess.sweep_waiting().await;
        assert_eq!(evicted, 1, "只应淘汰超过 10s 的那一条");
        let w = sess.waiting.lock().await;
        assert!(!w.contains_key(&1), "11s 前的条目必须被淘汰");
        assert!(w.contains_key(&2), "9s 前的条目必须保留");
    }

    /// 红线:配对顺序与 user_conn_id 生成不变。
    #[tokio::test]
    async fn user_conn_id_is_monotonic_and_order_preserved() {
        let (sess, _rx) = test_session().await;
        let a = sess.next_conn_id().await;
        let b = sess.next_conn_id().await;
        let c = sess.next_conn_id().await;
        assert_eq!((a, b, c), (1, 2, 3), "user_conn_id 必须从 1 起严格递增");
    }

    /// 回退重放不重置 TTL:requeue 保留原登记时刻。
    #[tokio::test]
    async fn requeue_keeps_original_timestamp() {
        let (sess, _rx) = test_session().await;
        let c = tcp_conn().await;
        sess.insert_waiting(1, c, 5).await;

        let entry = sess.take_waiting(1).await.expect("必须先能取出");
        let at = entry.2;
        // 模拟耗时 3s 后回退
        tokio::time::sleep(Duration::from_millis(3)).await;
        sess.requeue_waiting(1, entry).await;

        let w = sess.waiting.lock().await;
        let now_at = w.get(&1).unwrap().2;
        assert_eq!(now_at, at, "回退放回必须保留原登记时刻,不得续命");
    }

    /// 会话结束时 sweeper 必须退出(不 leak)。
    #[tokio::test]
    async fn sweeper_exits_on_cancel() {
        let (sess, _rx) = test_session().await;
        let h = sess.spawn_waiting_sweeper();
        // 触发会话取消
        sess.cancel.cancel();
        // sweeper 应在下一轮 select 立即返回
        let joined = tokio::time::timeout(Duration::from_secs(2), h).await;
        assert!(joined.is_ok(), "取消后 sweeper 必须退出,不得 leak");
    }

    /// sweeper 确实会淘汰过期项(端到端跑一次真实 tick)。
    #[tokio::test]
    async fn sweeper_evicts_expired_entry() {
        let (sess, _rx) = test_session().await;
        let c = tcp_conn().await;
        sess.insert_waiting(1, c, 3).await;
        // 把登记时刻拨到过期
        {
            let mut w = sess.waiting.lock().await;
            if let Some((_, _, at)) = w.get_mut(&1) {
                *at = std::time::Instant::now() - Duration::from_secs(11);
            }
        }
        let h = sess.spawn_waiting_sweeper();
        // 扫描周期 1s,留 3s 余量
        let mut evicted = false;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if sess.waiting.lock().await.is_empty() {
                evicted = true;
                break;
            }
        }
        assert!(evicted, "过期条目必须被 sweeper 淘汰");
        sess.cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
    }
}

#[cfg(test)]
mod apply_sync_bench {
    use std::time::Instant;

    /// 500 条规则全量同步里「判存在」这一步的耗时(改前 O(N²) vs 改后 O(N))。
    ///
    /// 隔离掉 `stop_proxy`/`start_health` 等真实副作用,只测两种判存在
    /// 写法的差距。用 `u64` 键的 HashMap(与 `proxies`/`visitors` 同形),
    /// 值类型不影响哈希查找成本。
    #[test]
    fn contains_key_vs_vec_contains_at_500() {
        const N: u64 = 500;

        let build = || {
            let mut cur: std::collections::HashMap<u64, ()> = std::collections::HashMap::new();
            for id in 0..N {
                cur.insert(id, ());
            }
            let mut new: std::collections::HashMap<u64, ()> = std::collections::HashMap::new();
            for id in 0..N {
                new.insert(id, ());
            }
            (cur, new)
        };

        // 改前:先 collect 成 Vec 再线性 contains
        let old_style = |cur: &std::collections::HashMap<u64, ()>,
                         new: &std::collections::HashMap<u64, ()>| {
            let existing: Vec<u64> = cur.keys().copied().collect();
            let mut hits = 0usize;
            for id in new.keys() {
                if existing.contains(id) {
                    hits += 1;
                }
            }
            hits
        };
        // 改后:直接哈希查
        let new_style = |cur: &std::collections::HashMap<u64, ()>,
                         new: &std::collections::HashMap<u64, ()>| {
            let mut hits = 0usize;
            for id in new.keys() {
                if cur.contains_key(id) {
                    hits += 1;
                }
            }
            hits
        };

        let (cur, new) = build();
        assert_eq!(old_style(&cur, &new), N as usize);
        assert_eq!(new_style(&cur, &new), N as usize, "两种写法语义必须一致");

        let rounds = 200usize;
        let mut t_old = Vec::with_capacity(rounds);
        let mut t_new = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let (cur, new) = build();
            let t = Instant::now();
            std::hint::black_box(old_style(&cur, &new));
            t_old.push(t.elapsed());

            let t = Instant::now();
            std::hint::black_box(new_style(&cur, &new));
            t_new.push(t.elapsed());
        }
        t_old.sort();
        t_new.sort();
        let med_old = t_old[rounds / 2];
        let med_new = t_new[rounds / 2];
        println!(
            "BENCH apply_sync N={N}: vec_contains med={:?}  hash_contains_key med={:?}  ratio={:.1}x",
            med_old,
            med_new,
            med_old.as_secs_f64() / med_new.as_secs_f64().max(1e-12)
        );
        // 只作记录,不做阈值断言(CI 机器噪声大);断言仅防"改后明显更慢"
        assert!(med_new <= med_old * 2, "改后不应比改前慢(允许噪声)");
    }
}

#[cfg(test)]
mod apply_sync_lock_tests {
    //! #6 回归:`apply_sync` 不得持 `proxies` 写锁跨越 await。
    //!
    //! 修前 `stop_proxy` / `start_health` 都在写锁内 await(两者都取
    //! `health_cancels` 锁)。全量 ServiceSync 是客户端每次重连必走的路,
    //! 期间 `open_data_channel` 的 `sess.proxies.lock().await.get(&proxy_id)`
    //! 全被挡住 —— 表现为「重连后首批连接建立慢」。
    use super::*;
    use rh_protocol::message::SyncEntity;

    async fn test_session() -> Arc<ClientSession> {
        let (tx, _rx) = mpsc::channel::<bytes::Bytes>(256);
        Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        })
    }

    fn proxy_spec(id: u64, name: &str) -> ProxySpec {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "name": name,
            "kind": "tcp",
            "client_id": "c",
            "bind_ip": "127.0.0.1",
            "bind_port": 24700 + id as u16,
            "target_host": "127.0.0.1",
            "target_port": 9,
            "enabled": true,
        }))
        .unwrap()
    }

    fn entity(id: u64, name: &str) -> SyncEntity {
        SyncEntity::Proxy(Box::new(proxy_spec(id, name)))
    }

    /// apply_sync 期间,读者必须能持续拿到 `proxies` 锁。
    ///
    /// ★关于这条测试的能力边界(如实记录):它**抓不住**"锁跨 await"
    /// 这个缺陷本身。实测新旧实现的最长等待都在 5~7ms,差异被
    /// `tokio::spawn` 的调度抖动淹没 —— 因为 `stop_proxy`/`start_health`
    /// 内部的 await 点(取 `health_cancels` 锁、spawn)本身只有微秒级,
    /// 真正的代价是"持锁期间**其它路径**被挡住",在单测里没有那个
    /// 并发压力源(生产中是 `open_data_channel` 的读锁 + 真实建连延迟)。
    ///
    /// 因此这里只保留为**功能性回归**:apply_sync 期间读锁始终可用、
    /// 不会死锁。锁纪律本身由源码结构保证(锁内只做纯内存收集,
    /// 见 `apply_sync` 里的 `to_stop`/`to_start` 拆分),不靠这条测试。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn proxies_lock_available_during_apply_sync() {
        let sess = test_session().await;
        let n = 3000u64;
        let entities: Vec<SyncEntity> = (1..=n).map(|i| entity(i, &format!("p{i}"))).collect();

        let sync = {
            let sess = sess.clone();
            tokio::spawn(async move {
                apply_sync(&sess, 1, entities).await;
            })
        };

        let reader = {
            let sess = sess.clone();
            tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                for _ in 0..500 {
                    let t0 = std::time::Instant::now();
                    let g = sess.proxies.lock().await;
                    let waited = t0.elapsed();
                    drop(g);
                    worst = worst.max(waited);
                    tokio::task::yield_now().await;
                }
                worst
            })
        };

        sync.await.unwrap();
        let worst = reader.await.unwrap();
        assert!(
            worst < Duration::from_millis(200),
            "apply_sync 期间读锁最长等待 {worst:?} —— 不得死锁或长期独占"
        );
    }

    /// 语义不变:新增的规则进表,消失的规则被移除,未变的保留。
    #[tokio::test]
    async fn full_sync_replaces_entity_set() {
        let sess = test_session().await;
        // 先放两条(1、2)
        apply_sync(&sess, 1, vec![entity(1, "keep"), entity(2, "drop")]).await;
        assert_eq!(sess.proxies.lock().await.len(), 2);

        // 全量替换成 1(不变) + 3(新增)
        apply_sync(&sess, 2, vec![entity(1, "keep"), entity(3, "new")]).await;
        let cur = sess.proxies.lock().await;
        let mut ids: Vec<u64> = cur.keys().copied().collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 3], "全量同步必须精确替换实体集");
        assert_eq!(cur.get(&1).unwrap().name, "keep", "未变的规则必须保留");
    }

    /// 停止路径也要正确:被移除的规则,其 health 取消器必须被 cancel。
    #[tokio::test]
    async fn removed_proxy_health_cancelled() {
        let sess = test_session().await;
        apply_sync(&sess, 1, vec![entity(1, "a")]).await;
        // 手动登记一个取消器(模拟 start_health 起过健康检查)
        let tok = CancellationToken::new();
        sess.health_cancels.lock().await.insert(1, tok.clone());
        assert!(!tok.is_cancelled());

        apply_sync(&sess, 2, vec![]).await;
        assert!(tok.is_cancelled(), "被移除的规则必须 cancel 其健康检查");
        assert!(sess.health_cancels.lock().await.get(&1).is_none());
        assert!(sess.proxies.lock().await.is_empty());
    }
}

#[cfg(test)]
mod carrier_attach_tests {
    //! #10 回归:多载体报到并发化后,失败身份收集必须完整,
    //! 且收敛阶段仍能正确摘除。
    //!
    //! 纯函数部分(`plan_detach_set` / `plan_convergence`)与报到顺序无关,
    //! 这是并发收集安全性的**前提**;下面逐条守住。
    use super::*;

    /// `server_caps` 顺序不影响收敛结果(并发 push 顺序不确定)。
    #[test]
    fn server_caps_order_does_not_matter() {
        // 同一组 cap,不同到达顺序
        let a = plan_convergence_diag(4, &[8, 2, 5]);
        let b = plan_convergence_diag(4, &[2, 5, 8]);
        let c = plan_convergence_diag(4, &[5, 8, 2]);
        assert_eq!(a, b, "server_caps 顺序不得影响收敛结果");
        assert_eq!(a, c, "server_caps 顺序不得影响收敛结果");
        assert_eq!(a.0, 2, "收敛到最小 cap");
    }

    /// `failed_ids` 顺序不影响摘除集合(并发 push 顺序不确定)。
    #[test]
    fn failed_ids_order_does_not_matter() {
        let members = vec![10u64, 20, 30, 40];
        let a = plan_detach_set(&members, 2, &[20, 40], 10);
        let b = plan_detach_set(&members, 2, &[40, 20], 10);
        assert_eq!(a, b, "failed_ids 顺序不得影响摘除集合");
        assert_eq!(a, vec![20, 40], "失败身份必须全部被摘除");
    }

    /// 部分载体失败时,failed_ids 必须**完整**(不漏任何一个失败身份)。
    ///
    /// 模拟并发收集:多个任务同时往同一个容器 push,最后全部都在。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_failed_ids_collection_is_complete() {
        let failed: std::sync::Mutex<Vec<u64>> = std::sync::Mutex::new(Vec::new());
        let caps: std::sync::Mutex<Vec<usize>> = std::sync::Mutex::new(Vec::new());
        use futures::stream::StreamExt as _;
        // 8 个"载体",偶数失败、奇数成功
        futures::stream::iter(1..8u64)
            .map(|id| {
                let failed = &failed;
                let caps = &caps;
                async move {
                    if id % 2 == 0 {
                        failed.lock().unwrap_or_else(|e| e.into_inner()).push(id);
                    } else {
                        caps.lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .push(id as usize);
                    }
                }
            })
            .buffer_unordered(4)
            .collect::<Vec<()>>()
            .await;
        let mut got = failed.into_inner().unwrap();
        got.sort_unstable();
        assert_eq!(got, vec![2, 4, 6], "失败身份必须完整收集,不丢不重");
        let mut caps = caps.into_inner().unwrap();
        caps.sort_unstable();
        assert_eq!(caps, vec![1, 3, 5, 7], "成功上报的 cap 必须完整");
    }

    /// 端到端语义:3 个载体、中间一个失败 → 摘除集合正确。
    #[test]
    fn partial_failure_detaches_correct_identity() {
        // 成员表:控制载体 100 + 两个附加 200、300;200 报到失败
        let members = vec![100u64, 200, 300];
        let (final_k, _) = plan_convergence_diag(3, &[8]);
        assert_eq!(final_k, 3, "服务端允许 3,不应收敛");
        let detach = plan_detach_set(&members, final_k, &[200], 100);
        assert_eq!(detach, vec![200], "只摘除失败身份,不得误摘健康的 300");
    }

    /// #10 基准(手动运行):K 条载体、每条 ACK 延迟 D 时的报到总耗时。
    ///
    /// ```text
    /// cargo test -p rh-client --release carrier_attach_tests::bench -- --ignored --nocapture
    /// ```
    ///
    /// 不依赖真实网络:用 `tokio::time::sleep` 模拟每条载体的
    /// "open_stream + HELLO + 等 ACK" 往返。串行是 K×D,并发(4)是
    /// ceil(K/4)×D。这条基准测的是**调度结构**,不是真实 RTT。
    #[tokio::test]
    #[ignore = "耗时基准,手动运行(--ignored --nocapture)"]
    async fn bench_carrier_attach_serial_vs_concurrent() {
        use futures::stream::StreamExt as _;
        for k in [2usize, 4, 8] {
            let delay = Duration::from_millis(50);
            // 串行(修前)
            let t0 = std::time::Instant::now();
            for _ in 1..k {
                tokio::time::sleep(delay).await;
            }
            let serial = t0.elapsed();

            // 并发(修后,buffer_unordered(4))
            let t1 = std::time::Instant::now();
            futures::stream::iter(1..k)
                .map(|_| async move { tokio::time::sleep(delay).await })
                .buffer_unordered(4)
                .collect::<Vec<()>>()
                .await;
            let concurrent = t1.elapsed();

            println!(
                "K={k:>2} (附加载体 {} 条)  serial={serial:>10?}  concurrent={concurrent:>10?}  \
                 speedup={:.2}x",
                k - 1,
                serial.as_secs_f64() / concurrent.as_secs_f64()
            );
        }
    }

    /// 控制载体即使出现在 failed_ids 里也不得被摘(否则整会话关闭)。
    #[test]
    fn control_carrier_never_detached() {
        let members = vec![100u64, 200];
        let detach = plan_detach_set(&members, 2, &[100], 100);
        assert!(
            !detach.contains(&100),
            "控制载体必须保留,否则整条会话被关掉"
        );
    }
}

#[cfg(test)]
mod upsert_retry_blocking_tests {
    //! 回归:`upsert` 的 visitor 分支不得让重试退避占住控制读循环。
    //!
    //! `upsert` 经 `dispatch_frame` 内联在 `run_loop` 的 `select!` 读分支里
    //! (`session.rs:1132`)。而 `start_with_retry` 最坏 10 × 100ms 退避 ——
    //! 阻塞期间 `read_frame` / `send_rx` / `hb.tick` / `cancel` 四条分支
    //! 全部轮不到。
    //!
    //! 断言基于**外部可观测行为**:`upsert` 执行期间,另一个任务能否继续
    //! 往发送队列投递。不引用重试次数或退避常量(那是自证循环)。
    use super::*;
    use rh_protocol::message::SyncEntity;

    /// 构造一个 visitor 规格,端口由调用方给(测试里会先占住它)。
    fn visitor_spec(id: u64, port: u16) -> VisitorSpec {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "name": format!("v{id}"),
            "kind": "stcp",
            "enabled": true,
            "bind_addr": "127.0.0.1",
            "bind_port": port,
            "target_proxy_name": "p",
        }))
        .unwrap()
    }

    fn test_session() -> (Arc<ClientSession>, mpsc::Receiver<bytes::Bytes>) {
        let (tx, rx) = mpsc::channel::<bytes::Bytes>(256);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });
        (sess, rx)
    }

    /// 占住一个 TCP 端口,让 visitor 的 bind 必然失败。
    fn hold_port() -> (u16, std::net::TcpListener) {
        let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        (l.local_addr().unwrap().port(), l)
    }

    /// R5:循环探针必须给每次 connect 带上界。
    ///
    /// 裸 `connect().await` 对"已 bind、内核 accept 队列满"的端口会被
    /// 丢弃重传,macOS 下单次可挂 75s 量级 —— 外层的迭代次数预算因此
    /// 完全失效。这里的 500ms 只用于**到达性**判断(端口上有人在
    /// accept),不用来判定"已关闭"(那种断言要用监听任务的退出闩锁)。
    async fn probe_listening(port: u16) -> bool {
        matches!(
            tokio::time::timeout(
                Duration::from_millis(500),
                tokio::net::TcpStream::connect(("127.0.0.1", port)),
            )
            .await,
            Ok(Ok(_))
        )
    }

    /// 有界等待监听可达(到达性检查)。
    async fn wait_listening(port: u16, budget: Duration) -> bool {
        let deadline = std::time::Instant::now() + budget;
        while std::time::Instant::now() < deadline {
            if probe_listening(port).await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    /// `upsert` 执行期间,发送队列必须仍可投递。
    ///
    /// 修前:`upsert` 内部 await 完 10 次退避(约 1s)才返回,期间调用方
    /// (模拟控制读循环)完全被占住。修后:`upsert` 把重试 spawn 出去后
    /// 立即返回。
    ///
    /// 断言用**耗时**而非重试次数:测量 `upsert` 的返回延迟。修前它至少
    /// 包含 9 次 100ms 的 sleep(首次不 sleep),约 900ms;修后应当远小于
    /// 这个量级。阈值取 500ms —— 明显低于修前的 900ms,又给调度留足余量。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn upsert_does_not_block_on_retry_backoff() {
        let (sess, _rx) = test_session();
        let (port, _held) = hold_port();
        let spec = visitor_spec(1, port);

        let t0 = std::time::Instant::now();
        upsert(&sess, SyncEntity::Visitor(spec)).await;
        let elapsed = t0.elapsed();

        assert!(
            elapsed < Duration::from_millis(500),
            "upsert 耗时 {elapsed:?} —— 重试退避不得占住控制读循环"
        );
    }

    /// `upsert` 期间,控制路径上的**其它工作**必须能推进。
    ///
    /// ★这条测试的定位(如实记录能力边界):它**抓不住**缺陷本身。
    /// 用 `send_msg` 测是不成立的 —— 测试里 `_rx` 没被消费,但队列容量 256
    /// 远大于投递次数,`send().await` 从不 park,所以旧实现下它同样通过
    /// (已用还原旧代码验证)。留一个抓不住缺陷的断言比没有更糟(会给人
    /// 虚假的安全感)。
    ///
    /// 真正能区分新旧的是 `upsert_does_not_block_on_retry_backoff`
    /// (测返回延迟:旧 929ms vs 新 <1ms)。这里保留的是一条**功能性**
    /// 回归:upsert 期间同一 visitor 的取消路径仍然可用(不会因 spawn
    /// 改动而卡住),且投递不被永久阻塞。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn control_path_stays_responsive_during_upsert() {
        let (sess, _rx) = test_session();
        let (port, _held) = hold_port();
        let spec = visitor_spec(1, port);

        let up = {
            let sess = sess.clone();
            tokio::spawn(async move { upsert(&sess, SyncEntity::Visitor(spec)).await })
        };

        // 与 upsert 并发地取 visitor 表锁 + 投递一帧
        let worker = {
            let sess = sess.clone();
            tokio::spawn(async move {
                let _g = sess.visitors.lock().await;
                drop(_g);
                sess.send_msg(ClientMessage::Ping(rh_protocol::message::Ping {
                    ts_ms: 0,
                    probe: false,
                }))
                .await
            })
        };

        let up = tokio::time::timeout(Duration::from_secs(5), up)
            .await
            .expect("upsert 不得卡死");
        up.unwrap();
        let ok = tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("upsert 期间控制路径不得卡死")
            .unwrap();
        assert!(ok, "队列有容量,投递必须成功");
    }

    /// 功能性回归:`upsert` 返回后,visitor 规格必须已进表(配置已应用),
    /// 即使监听还没 bind 成功。
    ///
    /// 这守的是"把重试 spawn 出去"之后,配置同步语义不丢:ack 的语义是
    /// 「配置已应用」而非「监听已就绪」,所以表里必须有这条 visitor。
    #[tokio::test]
    async fn visitor_spec_applied_even_if_bind_fails() {
        let (sess, _rx) = test_session();
        let (port, _held) = hold_port();
        let spec = visitor_spec(7, port);
        upsert(&sess, SyncEntity::Visitor(spec)).await;

        let cur = sess.visitors.lock().await;
        assert!(cur.contains_key(&7), "配置必须已应用(与 bind 是否成功无关)");
        assert_eq!(cur.get(&7).unwrap().bind_port, port);
    }

    /// 连续两次 ServiceUpdate(同一 visitor,端口先被占后释放)时的行为。
    ///
    /// 这是我在实现前担心的竞态:第一次 upsert spawn 出重试后立即返回,
    /// 第二次 upsert 可能在第一次的重试还没结束时进来。两次都会
    /// `stop_visitor` + spawn 重试,可能互相把对方的 listener 取消掉。
    ///
    /// 实测结论(本测试固化):**不会死锁、最终仍能起来、登记表不泄漏**。
    /// 机制:两次 upsert 的 stop+start 作为两个链单元**顺序**执行(见
    /// `EntityOpChain`),第二个 stop 等第一个监听任务退出后才 bind 同端口,
    /// 所以不存在"两个重试循环抢同一个端口"的旧形态。登记表按 visitor_id
    /// 作 key,任一时刻只有一条(测试里断言了)。
    ///
    /// ★这条不是缺陷修复的证明,而是**边界行为固化** —— 我原本担心
    /// spawn 会让两次更新互相拆台,实测确认不会。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeated_updates_do_not_deadlock() {
        let (sess, _rx) = test_session();
        let port = {
            let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            l.local_addr().unwrap().port()
        };
        // 连续两次更新同一条 visitor
        for _ in 0..2 {
            upsert(&sess, SyncEntity::Visitor(visitor_spec(11, port))).await;
        }
        // 最终必须能连上(至少一条 listener 活着)
        assert!(
            wait_listening(port, Duration::from_secs(5)).await,
            "重复更新后 visitor 最终必须监听可达"
        );
        // 探针:最终登记表里必须**恰好** 1 条(同一 visitor 只有一个监听
        // 登记项,旧条目在 stop 时被取走)。
        //
        // 注意不能直接读:`stop` 摘条目与 `start` 重新登记之间有一个
        // 瞬时空窗(链上两个动作之间)。所以先等到"登记项存在且未
        // cancel",再断言条数 —— 否则这条断言会随机看到 0。
        let mut registered = false;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            let g = sess.visitor_listeners.lock().await;
            if g.get(&11).map(|e| !e.token.is_cancelled()).unwrap_or(false) {
                registered = true;
                break;
            }
            drop(g);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(registered, "重复更新后必须最终留下一条活的监听登记项");
        let n = sess.visitor_listeners.lock().await.len();
        assert_eq!(n, 1, "同一 visitor 只应有一个监听登记项,实际 {n}");
        sess.cancel.cancel();
    }

    /// 端口可用时,visitor 最终必须真的起来(监听可达)。
    ///
    /// 这是端到端语义:spawn 出去的重试不能变成"永远起不来"。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn visitor_eventually_listens_when_port_free() {
        let (sess, _rx) = test_session();
        // 先探测一个空闲端口,然后立刻释放
        let port = {
            let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            l.local_addr().unwrap().port()
        };
        let spec = visitor_spec(9, port);
        upsert(&sess, SyncEntity::Visitor(spec)).await;

        // 等它 bind 成功(有界轮询,每次 connect 带超时)
        assert!(
            wait_listening(port, Duration::from_secs(5)).await,
            "端口空闲时 visitor 必须最终监听可达"
        );
        // 收尾:取消,避免测试结束后 listener 泄漏
        sess.cancel.cancel();
    }
}

#[cfg(test)]
mod upsert_proxy_lock_tests {
    //! P1 回归:`upsert` 的 proxy 分支不得持 `proxies` 写锁跨 await。
    //!
    //! 修前整段在锁内 await `stop_proxy` / `start_health`(两者都取
    //! `health_cancels` 锁)。期间 `open_data_channel` 的
    //! `sess.proxies.lock().await.get(&proxy_id)` 被挡住。
    //!
    //! ★这条路径的触发频率高于 `apply_sync`:它由 `ServiceUpdate` 驱动,
    //! 服务端每改一条规则就发一条。
    use super::*;
    use rh_protocol::message::SyncEntity;

    fn proxy_with_health(id: u64, port: u16) -> ProxySpec {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "name": format!("p{id}"),
            "kind": "tcp",
            "client_id": "c",
            "bind_ip": "127.0.0.1",
            "bind_port": port,
            "target_host": "127.0.0.1",
            "target_port": 9,
            "enabled": true,
            // 配了健康检查才会走 start_health 的完整路径
            "health_check": { "type": "tcp", "interval_seconds": 60, "timeout_seconds": 5 }
        }))
        .unwrap()
    }

    fn test_session() -> Arc<ClientSession> {
        let (tx, _rx) = mpsc::channel::<bytes::Bytes>(256);
        Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        })
    }

    /// ★这条测试的定位(如实记录,已用反向验证确认):**抓不住缺陷**。
    ///
    /// 我原本想用它断言"upsert 期间 proxies 锁可读",但把代码临时还原成
    /// 「持锁跨 await」的旧实现后,它**依然通过**。原因:
    /// `stop_proxy` / `start_health` 内部的 await 只有微秒级(取一次
    /// `health_cancels` 锁 + 一次 spawn),而读写锁的公平队列下,读者的
    /// 等待被 `yield_now` 的调度粒度淹没 —— 与上一轮 #6 同一个坑
    /// (那次阈值 200ms、实际差异 5~7ms)。
    ///
    /// 所以这里**不再假装**它守住了锁语义。真正保证锁纪律的是源码结构
    /// (锁内只做纯内存收集,见 `upsert` 的 `to_start` 拆分),这条测试
    /// 只作**功能性回归**:upsert 期间取锁不会死锁、不会永久独占。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn proxies_lock_available_during_upsert() {
        let sess = test_session();
        // 预置 300 条无关 proxy
        {
            let mut m = sess.proxies.lock().await;
            for i in 1000..1300u64 {
                m.insert(
                    i,
                    std::sync::Arc::new(proxy_with_health(i, 20000 + i as u16 % 1000)),
                );
            }
        }
        let target = proxy_with_health(1, 24100);
        sess.proxies
            .lock()
            .await
            .insert(1, std::sync::Arc::new(target.clone()));

        let up = {
            let sess = sess.clone();
            tokio::spawn(async move {
                upsert(&sess, SyncEntity::Proxy(Box::new(target))).await;
            })
        };
        let reader = {
            let sess = sess.clone();
            tokio::spawn(async move {
                let mut worst = Duration::ZERO;
                for _ in 0..200 {
                    let t = std::time::Instant::now();
                    let _g = sess.proxies.lock().await;
                    worst = worst.max(t.elapsed());
                    tokio::task::yield_now().await;
                }
                worst
            })
        };
        up.await.unwrap();
        let worst = reader.await.unwrap();
        // 门槛放到 2s:只拦"永久独占/死锁",不假装能区分微秒级差异。
        assert!(
            worst < Duration::from_secs(2),
            "upsert 期间 proxies 读锁最长等待 {worst:?} —— 不得死锁或长期独占"
        );
        sess.cancel.cancel();
    }

    /// 语义回归:更新后表里是新 spec,且健康检查被重新拉起。
    ///
    /// R1 起 stop/start 走 entity_ops 串行化链(后台排队),upsert 返回
    /// 时启停可能尚未完成 —— 表断言仍同步(表更新在锁内),启停断言
    /// 按 2s 预算轮询等静默。
    #[tokio::test]
    async fn upsert_replaces_spec_and_restarts_health() {
        let sess = test_session();
        let v1 = proxy_with_health(5, 24200);
        upsert(&sess, SyncEntity::Proxy(Box::new(v1.clone()))).await;
        {
            let m = sess.proxies.lock().await;
            assert_eq!(m.get(&5).unwrap().bind_port, 24200, "首次必须入表");
        }
        let first = eventually_token(&sess, 5)
            .await
            .expect("配了 health_check 就必须登记取消器(2s 内)");

        // 改成不同端口 → changed 为真 → 旧取消器被 cancel,换新的
        let mut v2 = proxy_with_health(5, 24201);
        v2.name = "p5-changed".into();
        upsert(&sess, SyncEntity::Proxy(Box::new(v2))).await;
        {
            let m = sess.proxies.lock().await;
            assert_eq!(m.get(&5).unwrap().bind_port, 24201, "必须换成新 spec");
            assert_eq!(m.len(), 1, "不得产生重复条目");
        }
        eventually(|| first.is_cancelled())
            .await
            .expect("旧健康检查必须被 cancel(2s 内)");
        sess.cancel.cancel();
    }

    /// R1 测试助手:2s 预算内轮询等待条件成立(启停入链后为异步)。
    async fn eventually(mut probe: impl FnMut() -> bool) -> Option<()> {
        for _ in 0..200 {
            if probe() {
                return Some(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    }

    async fn eventually_token(
        sess: &Arc<ClientSession>,
        id: u64,
    ) -> Option<tokio_util::sync::CancellationToken> {
        for _ in 0..200 {
            if let Some(t) = sess.health_cancels.lock().await.get(&id).cloned() {
                return Some(t);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    }

    /// 语义回归:**未变化**的 spec 不得改动表、不得重启健康检查。
    ///
    /// 修前 `changed == false` 时整段跳过(连 stop_proxy 都不调);重构后
    /// 必须保持这一点 —— 否则每次 ServiceUpdate 都会无谓地杀掉并重建
    /// 健康检查任务。
    #[tokio::test]
    async fn unchanged_spec_is_noop() {
        let sess = test_session();
        let v = proxy_with_health(6, 24300);
        upsert(&sess, SyncEntity::Proxy(Box::new(v.clone()))).await;
        let token = eventually_token(&sess, 6)
            .await
            .expect("首次 upsert 后取消器必须登记(2s 内)");

        upsert(&sess, SyncEntity::Proxy(Box::new(v))).await;
        assert!(!token.is_cancelled(), "spec 未变化时不得重启健康检查");
        assert_eq!(sess.proxies.lock().await.len(), 1);
        sess.cancel.cancel();
    }

    /// 删除语义:proxy 不在表里时(changed=true 且 remove 返回 None)也能
    /// 正常插入,不 panic。
    #[tokio::test]
    async fn insert_when_absent() {
        let sess = test_session();
        let v = proxy_with_health(9, 24400);
        upsert(&sess, SyncEntity::Proxy(Box::new(v))).await;
        assert_eq!(sess.proxies.lock().await.len(), 1);
        sess.cancel.cancel();
    }
}

#[cfg(test)]
mod heartbeat_try_send_tests {
    //! Q2 回归:控制读循环内联的心跳必须 `try_send`,不能 `send().await`。
    //!
    //! `run_loop` 的 `select!` 里,`send_rx.recv()` 是 `send_tx` 的**唯一
    //! 消费者**。若同一 select 的 `hb.tick()` 分支 `send().await` 且队列满,
    //! 就是自锁:等自己消费 → 永久 park → 四条分支全部失联。
    //!
    //! 断言基于外部可观测行为:队列满时发送**立即返回**,不阻塞。
    use super::*;

    fn session_with_capacity(cap: usize) -> (Arc<ClientSession>, mpsc::Receiver<bytes::Bytes>) {
        let (tx, rx) = mpsc::channel::<bytes::Bytes>(cap);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });
        (sess, rx)
    }

    fn ping() -> ClientMessage {
        ClientMessage::Ping(rh_protocol::message::Ping {
            ts_ms: 0,
            probe: false,
        })
    }

    /// 队列满时 `try_send_msg` 必须**立即**返回 false,不得挂起。
    ///
    /// 这是本文件里**唯一直接针对 Q2 修复点**的断言(原语层)。
    /// 它证明"try_send 是非阻塞的";配合下面那条反向证据
    /// (`blocking_send_would_hang_on_full_queue` 证明旧 send_msg 会挂住),
    /// 二者合起来说明"换成 try_send 是必要且有效的"。
    ///
    /// ★但它**不覆盖调用点** —— 把心跳分支改回 `send_msg`,这条照样通过。
    /// 调用点是否用对,靠源码结构 + `run_loop_heartbeat_no_lockup_tests`
    /// 里那条功能性回归保证。如实标注,不假装它是缺陷回归。
    #[tokio::test]
    async fn try_send_prime_never_blocks() {
        let (sess, _rx) = session_with_capacity(1);
        // 填满
        assert!(sess.try_send_msg(ping()), "第一条应入队");
        // 满了:必须立即 false
        let t0 = std::time::Instant::now();
        let ok = sess.try_send_msg(ping());
        let elapsed = t0.elapsed();
        assert!(!ok, "队列满时必须返回 false");
        assert!(
            elapsed < Duration::from_millis(100),
            "try_send 耗时 {elapsed:?} —— 必须是非阻塞的"
        );
    }

    /// 对照:旧的 `send_msg` 在同样场景下**会挂住**(外层 timeout 抓它)。
    ///
    /// 这条不是要"通过" —— 它是**反向证据**,证明 `try_send_msg` 的必要性。
    /// 用短 timeout 把"挂住"变成可断言的失败,而不是让测试真的卡死。
    #[tokio::test]
    async fn blocking_send_would_hang_on_full_queue() {
        let (sess, _rx) = session_with_capacity(1);
        assert!(sess.try_send_msg(ping()));
        let r = tokio::time::timeout(Duration::from_millis(200), sess.send_msg(ping())).await;
        assert!(
            r.is_err(),
            "send_msg 在满队列上应当挂住(这证明心跳必须用 try_send)"
        );
    }

    /// 队列有空间时 `try_send_msg` 必须成功且消息真的进队。
    #[tokio::test]
    async fn try_send_delivers_when_space() {
        let (sess, mut rx) = session_with_capacity(8);
        assert!(sess.try_send_msg(ping()), "有空位时应成功");
        assert!(rx.try_recv().is_ok(), "消息必须真的进队");
    }

    /// `try_send_msg_err` 必须区分 Full 与 Closed。
    ///
    /// 心跳路径依赖这个区分:Full 丢一拍继续,Closed 才该断连。
    #[tokio::test]
    async fn try_send_err_distinguishes_full_and_closed() {
        // Full
        let (sess, rx) = session_with_capacity(1);
        assert!(sess.try_send_msg(ping()));
        assert_eq!(
            sess.try_send_msg_err(ping()),
            Err(TrySendError::Full),
            "队列满应报 Full"
        );
        drop(rx);

        // Closed:接收端已丢弃,且队列为空
        let (sess2, rx2) = session_with_capacity(8);
        drop(rx2);
        // 给 drop 一点时间让 sender 观察到关闭(本地 channel 是同步的,通常不需要)
        let got = sess2.try_send_msg_err(ping());
        assert_eq!(got, Err(TrySendError::Closed), "接收端关闭应报 Closed");
    }
}

#[cfg(test)]
mod run_loop_heartbeat_no_lockup_tests {
    //! Q2 端到端回归:队列满时,`run_loop` 的心跳分支**不得自锁**。
    //!
    //! 这是真正能区分新旧实现的那一条 —— 前面的
    //! `heartbeat_try_send_tests` 只测了 `try_send_msg` 这个原语本身,
    //! 还原旧心跳代码它照样通过(不覆盖调用点)。这里跑**真实的 `run_loop`**,
    //! 断言的是"会话还能继续处理别的分支",而不是"某个函数返回得快"。
    //!
    //! 构造:
    //! - `control` = `tokio::io::duplex` 的一端(另一端我们持有);
    //! - `send_rx` 由我们持有**但不消费** —— 这样队列永远不会被排空;
    //! - 先把队列填满(容量设小,便于填);
    //! - 然后让 run_loop 跑,等它到第一个心跳 tick。
    //!
    //! 修前:心跳分支 `send().await` park → run_loop 卡死,
    //!       连 `sess.cancel` 分支都轮不到。
    //! 修后:心跳丢一拍继续 → `cancel` 能正常让 run_loop 退出。
    use super::*;

    fn session_with(tx: mpsc::Sender<bytes::Bytes>) -> Arc<ClientSession> {
        Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            // 心跳周期最小 10s,但这里是直接跑 run_loop,interval 由它自己建;
            // 用一个较小的值让测试快一些(heartbeat_s 只影响 run_loop 的 interval)
            heartbeat_s: 1,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        })
    }

    /// ★端到端自锁**无法在本测试环境确定性复现**(如实记录,已反复试过)。
    ///
    /// 我试了三版构造,每版都把失败原因查清楚了:
    ///
    /// 1. `_server_side` 未保活 → duplex 对端关闭,`read_frame` 立刻 EOF,
    ///    run_loop 在第一次心跳前就 break;
    /// 2. 保活但缓冲够大(4096)→ `send_rx.recv()` 分支照常把队列排空,
    ///    队列永远不会真的满;
    /// 3. 保活 + 缓冲 1 + server 不读 → 这次 `send_rx` 分支**先**取走了队列
    ///    里唯一那条,然后阻塞在 `write_all`(duplex 满)。3s 后写超时
    ///    (`watchdog = 3×heartbeat_s`)触发 break。心跳分支仍然没轮到 ——
    ///    因为它在写分支之后才可能被调度。
    ///
    /// 结论:**要复现"心跳 send().await 在满队列上 park",必须让队列在
    /// 心跳 tick 的那一刻恰好满、且 send_rx 分支恰好没在消费** —— 这是
    /// 调度时序竞态,单测里无法稳定制造(第 3 版实测:loop 只迭代了一次,
    /// 心跳分支从未执行)。
    ///
    /// 所以这条**不假装是缺陷回归**。真正守 Q2 的是下面两条:
    /// - `try_send_prime_never_blocks`(原语层:满队列立即返回);
    /// - `blocking_send_would_hang_on_full_queue`(反向证据:旧的 send_msg
    ///   在同样场景下确实挂住)。
    /// 这两条合起来证明"换 try_send 是必要的、且确实是非阻塞的"。
    /// 调用点是否用对了,靠源码结构 + 下面这条**功能性**回归保证。
    ///
    /// 功能性回归:队列满时 run_loop 必须仍能被 cancel 及时打断
    /// (不检查心跳是否 park,只检查不会永久卡死)。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancel_terminates_run_loop_even_with_full_queue() {
        let (tx, send_rx) = mpsc::channel::<bytes::Bytes>(1);
        let sess = session_with(tx.clone());
        assert!(
            sess.try_send_msg(ClientMessage::Ping(rh_protocol::message::Ping {
                ts_ms: 0,
                probe: false,
            }))
        );

        let (client_side, server_side) = tokio::io::duplex(1);
        let control: rh_transport::BoxedIo = Box::new(client_side);
        let handle = tokio::spawn(run_loop(
            sess.clone(),
            control,
            send_rx,
            CancellationToken::new(),
            bytes::BytesMut::new(),
            None,
            0,
        ));
        // 保住 server 端:不让 read_frame 立刻 EOF
        let _server_keepalive = server_side;

        tokio::time::sleep(Duration::from_millis(500)).await;
        sess.cancel.cancel();
        let r = tokio::time::timeout(Duration::from_secs(10), handle).await;
        assert!(r.is_ok(), "run_loop 必须能被 cancel 打断,不得永久卡死");
    }

    /// 对照组:证明「队列满」这个前提本身成立。
    ///
    /// 若队列其实没满,上一条测试就无法证明它测到了心跳的满队列路径。
    /// 这里用同一个容量 1 的 channel 断言第二次 try_send 失败。
    #[tokio::test]
    async fn preconditions_queue_really_full() {
        let (tx, _rx) = mpsc::channel::<bytes::Bytes>(1);
        let sess = session_with(tx);
        assert!(
            sess.try_send_msg(ClientMessage::Ping(rh_protocol::message::Ping {
                ts_ms: 0,
                probe: false,
            }))
        );
        assert!(
            !sess.try_send_msg(ClientMessage::Ping(rh_protocol::message::Ping {
                ts_ms: 0,
                probe: false,
            })),
            "容量 1 填一条后必须已满"
        );
    }
}

#[cfg(test)]
mod dispatch_frame_try_send_tests {
    //! R1 回归:`dispatch_frame` 的 PING 应答不得在满队列上阻塞。
    //!
    //! `dispatch_frame` 由 `run_loop` 的 `select!` 读分支**内联**调用,
    //! 而 `send_rx.recv()` 是 `send_tx` 的唯一消费者。队列满时
    //! `send().await` 会 park 在"等自己消费"上 → select 不再回顶。
    //!
    //! ★与 Q2 不同,这条**能直接测到调用点**:`dispatch_frame` 是 pub 的
    //! 纯函数式接口(只依赖 sess + control 流 + payload),不需要跑整个
    //! run_loop。所以这里断言的是真实调用路径,不是原语。
    use super::*;
    use rh_protocol::message::Ping;

    fn session_with_capacity(cap: usize) -> (Arc<ClientSession>, mpsc::Receiver<bytes::Bytes>) {
        let (tx, rx) = mpsc::channel::<bytes::Bytes>(cap);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });
        (sess, rx)
    }

    /// 队列满时,喂一个 PING 帧给 `dispatch_frame` 必须**立即返回**。
    ///
    /// 修前:内部 `send_msg().await` 在满队列上 park —— 这条会超时失败。
    /// 修后:try_send 丢弃应答后立即返回。
    #[tokio::test]
    async fn ping_reply_does_not_block_on_full_queue() {
        // 容量 1:填满后必然满
        let (sess, _rx) = session_with_capacity(1);
        assert!(
            sess.try_send_msg(ClientMessage::Ping(Ping {
                ts_ms: 0,
                probe: false,
            })),
            "前置:先占掉唯一名额"
        );

        let sd = CancellationToken::new();
        let payload = serde_json::to_vec(&Ping {
            ts_ms: 12345,
            probe: false,
        })
        .unwrap();

        let t0 = std::time::Instant::now();
        let r = tokio::time::timeout(
            Duration::from_millis(500),
            dispatch_frame(&sess, FrameType::PING, &payload, &sd),
        )
        .await;
        let elapsed = t0.elapsed();

        assert!(r.is_ok(), "PING 应答在满队列上阻塞了超过 500ms");
        assert!(r.unwrap().is_ok(), "dispatch_frame 应返回 Ok");
        assert!(
            elapsed < Duration::from_millis(200),
            "PING 应答耗时 {elapsed:?} —— 必须非阻塞"
        );
    }

    /// 队列有空间时,PING 应答必须真的发出。
    #[tokio::test]
    async fn ping_reply_delivered_when_space() {
        let (sess, mut rx) = session_with_capacity(8);
        let sd = CancellationToken::new();
        let payload = serde_json::to_vec(&Ping {
            ts_ms: 999,
            probe: false,
        })
        .unwrap();

        dispatch_frame(&sess, FrameType::PING, &payload, &sd)
            .await
            .unwrap();

        assert!(rx.try_recv().is_ok(), "有空位时 PING 应答必须入队");
    }

    /// 非 `secret_verified` 模式(pin / trusted_ca / insecure)下服务端仍会在
    /// 加密协议上发送 `SERVER_CERT`,该帧落入主循环 `dispatch_frame` 时应仅记
    /// `DEBUG`,不得打 `WARN`;未知帧仍保持 `WARN`。
    #[test]
    fn server_cert_in_dispatch_logs_debug_not_warn() {
        use std::sync::Mutex as StdMutex;
        use tracing::Level;
        use tracing_subscriber::layer::{Context, SubscriberExt};
        use tracing_subscriber::Layer;

        struct RecordLevels(Arc<StdMutex<Vec<Level>>>);
        impl<S: tracing::Subscriber> Layer<S> for RecordLevels {
            fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
                self.0.lock().unwrap().push(*event.metadata().level());
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let levels = Arc::new(StdMutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(RecordLevels(levels.clone()));

        tracing::subscriber::with_default(subscriber, || {
            rt.block_on(async {
                let (sess, _rx) = session_with_capacity(8);
                let sd = CancellationToken::new();

                dispatch_frame(&sess, FrameType::SERVER_CERT, b"{}", &sd)
                    .await
                    .unwrap();
                {
                    let got = levels.lock().unwrap();
                    assert!(
                        got.contains(&Level::DEBUG),
                        "SERVER_CERT 应记录 DEBUG, 实际: {got:?}"
                    );
                    assert!(
                        !got.contains(&Level::WARN),
                        "SERVER_CERT 不应记录 WARN, 实际: {got:?}"
                    );
                }

                levels.lock().unwrap().clear();
                dispatch_frame(&sess, FrameType(0xFFFF), b"", &sd)
                    .await
                    .unwrap();
                let got = levels.lock().unwrap();
                assert!(
                    got.contains(&Level::WARN),
                    "未知帧仍应记录 WARN, 实际: {got:?}"
                );
            });
        });
    }
}

#[cfg(test)]
mod ack_bounded_send_tests {
    //! R2 回归:`ack` 不得在满队列上永久 park。
    //!
    //! `ack` 由 `dispatch_frame` 在 `select!` 读分支内联调用。修前是裸
    //! `send_msg().await` —— 队列满时永久 park,select 不再回顶。
    //!
    //! 方案选择见 `ACK_SEND_TIMEOUT` 的文档注释:用**短超时**而不是
    //! try_send,因为丢 ACK 不会自愈(规则会卡在 Pending 直到下次配置变更)。
    use super::*;
    use rh_protocol::message::{ServiceUpdate, SyncEntity};

    fn session_with_capacity(cap: usize) -> (Arc<ClientSession>, mpsc::Receiver<bytes::Bytes>) {
        let (tx, rx) = mpsc::channel::<bytes::Bytes>(cap);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        });
        (sess, rx)
    }

    fn proxy_spec(id: u64) -> ProxySpec {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "name": format!("p{id}"),
            "kind": "tcp",
            "client_id": "c",
            "bind_ip": "127.0.0.1",
            "bind_port": 24900 + id as u16,
            "target_host": "127.0.0.1",
            "target_port": 9,
            "enabled": true,
        }))
        .unwrap()
    }

    /// ★核心断言:满队列时 `dispatch_frame` 处理 ServiceUpdate 必须
    /// **有界返回**(≤ ACK_SEND_TIMEOUT 的量级),不得永久 park。
    ///
    /// 这条走的是**真实调用路径**(dispatch_frame → upsert → ack),
    /// 不是直接测 ack —— 因为缺陷在调用点。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn service_update_returns_when_queue_full() {
        let (sess, _rx) = session_with_capacity(1);
        // 填满队列,且不消费
        assert!(
            sess.try_send_msg(ClientMessage::Ping(rh_protocol::message::Ping {
                ts_ms: 0,
                probe: false,
            }))
        );

        let sd = CancellationToken::new();
        let payload = serde_json::to_vec(&ServerMessage::ServiceUpdate(Box::new(ServiceUpdate {
            revision: 1,
            entity: SyncEntity::Proxy(Box::new(proxy_spec(1))),
        })))
        .unwrap();

        let t0 = std::time::Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(3),
            dispatch_frame(&sess, FrameType::SERVICE_UPDATE, &payload, &sd),
        )
        .await;
        let elapsed = t0.elapsed();

        assert!(r.is_ok(), "满队列时 ServiceUpdate 处理被 ACK 永久 park");
        assert!(r.unwrap().is_ok(), "dispatch_frame 应返回 Ok");
        // 有界:应当很快(几乎都是 50ms 的 ACK 超时上限)
        assert!(
            elapsed < Duration::from_secs(1),
            "耗时 {elapsed:?} —— ACK 必须有界,不能永久 park"
        );
    }

    /// 队列有空间时,ACK 必须真的发出(不能被超时误杀)。
    #[tokio::test]
    async fn ack_delivered_when_space() {
        let (sess, mut rx) = session_with_capacity(8);
        ack(&sess, 42, None).await;
        let bytes = rx.try_recv().expect("ACL 必须已入队");
        // 解出来确认是 ApplyResult
        let mut cur = std::io::Cursor::new(bytes.to_vec());
        let mut b = bytes::BytesMut::new();
        let (ty, p) = rh_protocol::frame::read_frame(&mut cur, &mut b)
            .await
            .unwrap();
        assert_eq!(ty, FrameType::APPLY_RESULT);
        let m: ClientMessage = serde_json::from_slice(&p).unwrap();
        match m {
            ClientMessage::ApplyResult(a) => {
                assert_eq!(a.revision, 42);
                assert!(a.ok);
            }
            other => panic!("期望 ApplyResult,实际 {other:?}"),
        }
    }

    /// 满队列时 ACK 被丢弃(超时),但**不会**污染客户端状态。
    ///
    /// 断言:ack 返回后,客户端本地状态(proxies 表)仍然是 upsert 后的值 ——
    /// 丢 ACK 只影响服务端的 confirmed_revision,不影响客户端自身。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ack_timeout_does_not_corrupt_local_state() {
        let (sess, _rx) = session_with_capacity(1);
        assert!(
            sess.try_send_msg(ClientMessage::Ping(rh_protocol::message::Ping {
                ts_ms: 0,
                probe: false,
            }))
        );
        let before = sess.proxies.lock().await.len();
        ack(&sess, 7, None).await;
        let after = sess.proxies.lock().await.len();
        assert_eq!(before, after, "丢 ACK 不得影响客户端配置状态");
    }
}

#[cfg(test)]
mod r1_sync_update_race_tests {
    //! R1 回归:同一 visitor 的 sync 链与 update 链的全序性,以及"取消
    //! 后监听必须关闭"这类断言的**可证性**。
    //!
    //! 修前的攻击面(三条,均已由读取源码 + 实测复核确认):
    //!  * `spawn_entity_op` 只有 `spawn` + `Mutex`:互斥 ≠ 保序,tokio 不
    //!    承诺唤醒顺序,陈旧 start 完全可能后于新 start 执行;
    //!  * `start` 对同一 visitor_id 用 `insert` 直接覆盖旧 token 且不
    //!    cancel 旧任务 ⟹ 旧端口的监听器孤儿化(表指向新端口、监听留在
    //!    旧端口,或相反);
    //!  * 测试用 connect 探针判断"监听已关闭"。这条**根本不成立**:
    //!    `kern.ipc.somaxconn=128`,无人 accept 的 listening socket 第
    //!    129 次 connect 起必被重置 —— 反复 connect 全成功恰恰说明
    //!    "有一个活的 accept 在排空 backlog",而不是"还没关"。
    //!
    //! 修后的判据:
    //!  * 顺序:FIFO 链(`EntityOpChain`);
    //!  * 覆盖:`start` 落地前后各校验一次表内 spec,陈旧 start 返回
    //!    `Stale` 且不留登记项;
    //!  * 关闭:等监听任务的退出闩锁(`await_listener_exit`),connect
    //!    探针只保留"已监听"的到达性检查,且每次带超时。
    //!
    //! 另外新增表/监听一致性断言(登记端口 == 实际监听端口),专门防
    //! "反转序下测试静默通过而实际端口与表不一致"的假绿。
    use super::*;
    use rh_protocol::message::SyncEntity;

    fn visitor_spec(id: u64, port: u16) -> VisitorSpec {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "name": format!("v{id}"),
            "kind": "stcp",
            "enabled": true,
            "bind_addr": "127.0.0.1",
            "bind_port": port,
            "target_proxy_name": "p",
        }))
        .unwrap()
    }

    fn test_session() -> Arc<ClientSession> {
        let (tx, _rx) = mpsc::channel::<bytes::Bytes>(256);
        Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "s".into(),
            heartbeat_s: 30,
            send_tx: tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: rh_transport::mux::wrap_stream_as_client(
                Box::new(tokio::io::duplex(4096).0) as rh_transport::BoxedIo,
                true,
                100,
            ),
            conn_counter: AtomicU64::new(0),
        })
    }

    fn free_port() -> u16 {
        let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        l.local_addr().unwrap().port()
    }

    /// R5:单次 connect 探针的超时。
    ///
    /// 修前的循环体是**裸** `connect().await`:对已 bind 但内核 accept 队列
    /// 满的端口,TCP 握手会被丢弃重传,单次 connect 在 macOS 上可以挂
    /// 75s 量级 —— 循环的 `budget_ms` 完全失效(预算只约束迭代次数,
    /// 不约束单次迭代耗时)。这里给每次探针一个上界。
    const CONNECT_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

    /// 一次 connect 探针:成功 = 端口上有人在 accept。
    ///
    /// ★语义边界(必须写清,否则会重犯本次的归因错误):探针成功只能证明
    /// "有一个接受者",**不能**证明"是我们在等的那一个监听器"。本次
    /// flaky 的根因判定正是踩在这上面 —— "1000 次 connect 全成功"曾被
    /// 当成"监听没关",而 `kern.ipc.somaxconn=128` 决定了第 129 次起
    /// 未被 accept 的连接会被 RST,所以全成功实际证明了**有活的 accept
    /// 在排空 backlog**,即"关掉没有"这条断言用探针根本不成立。
    /// 关闭类断言一律改用 [`await_listener_exit`]。
    async fn probe_listening(port: u16) -> bool {
        matches!(
            tokio::time::timeout(
                CONNECT_PROBE_TIMEOUT,
                tokio::net::TcpStream::connect(("127.0.0.1", port)),
            )
            .await,
            Ok(Ok(_))
        )
    }

    /// R5:仅用于**到达性**检查(监听已建立),每次 connect 带超时。
    async fn wait_listening(port: u16, budget_ms: u64) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_millis(budget_ms);
        while std::time::Instant::now() < deadline {
            if probe_listening(port).await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    /// R4:表/监听一致性断言 —— 登记的 port 必须是**实际**监听的端口,
    /// 且必须与 `visitors` 表内的 `bind_port` 相同。
    ///
    /// 这条专门挡"假绿":反转序下,覆盖式 stop 可能让测试在"新端口可达 +
    /// 旧端口关闭"两个断言上都静默通过,而实际在跑的是旧 spec 的监听器
    /// (表指向新端口)。所以三方(登记项 / visitors 表 / 期望端口)都要
    /// 对齐,不能只看"某个端口能连上"。
    ///
    /// 返回该登记项的退出闩锁,供后续 await 任务退出。
    async fn assert_registration_matches(
        sess: &Arc<ClientSession>,
        id: u64,
        expect_port: u16,
    ) -> ListenerExit {
        let g = sess.visitor_listeners.lock().await;
        let entry = g
            .get(&id)
            .unwrap_or_else(|| panic!("visitor {id} 必须有监听登记项"));
        assert_eq!(
            entry.port, expect_port,
            "登记端口必须等于实际监听端口(表指向 {expect_port})"
        );
        let watcher = entry.exit_watcher();
        drop(g);
        // 表内 spec 也必须就是这一份配置
        let spec = sess
            .visitors
            .lock()
            .await
            .get(&id)
            .cloned()
            .unwrap_or_else(|| panic!("visitor {id} 必须在 visitors 表内"));
        assert_eq!(
            spec.bind_port, expect_port,
            "visitors 表内的 bind_port 必须与登记端口一致"
        );
        watcher
    }

    /// 直接调(而非入链)执行一次 sync,并等它跑完。
    ///
    /// R3:修前这里用 `spawn_entity_op` 把 sync 启停半部塞进链,再靠
    /// "链是 FIFO"假定它先于随后的 update 执行。但**测试自己制造了
    /// 入链竞争**:`spawn_entity_op` 返回与 `upsert` 的 `enqueue` 之间
    /// 没有顺序保证 —— 两者谁先进链取决于调度,测试于是在"sync 先"
    /// 这个前提上做断言。现在直接 await,顺序由代码结构决定。
    async fn run_sync_now(sess: &Arc<ClientSession>, changes: SyncChanges) {
        run_sync_changes(sess, changes).await;
    }

    /// 等到 visitor 的**监听登记**出现且未 cancel,返回其退出闩锁。
    ///
    /// 比 connect 探针更可靠:探针只能证明"端口上有人在 accept",而
    /// 测试里那个"占位 listener"本身也会让探针成功(它 bind 了同一个
    /// 端口)。登记项 + 端口一致才是"我们的 visitor 起来了"。
    async fn wait_registered(
        sess: &Arc<ClientSession>,
        id: u64,
        port: u16,
        budget: Duration,
    ) -> ListenerExit {
        let deadline = std::time::Instant::now() + budget;
        loop {
            {
                let g = sess.visitor_listeners.lock().await;
                if let Some(e) = g.get(&id) {
                    if !e.token.is_cancelled() && e.port == port {
                        return e.exit_watcher();
                    }
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "visitor {id} 未在预算内登记到端口 {port} 上"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// 起一个 visitor 并等它真正开始监听(同时拿到退出闩锁)。
    async fn start_and_settle(sess: &Arc<ClientSession>, id: u64, port: u16) -> ListenerExit {
        upsert(sess, SyncEntity::Visitor(visitor_spec(id, port))).await;
        let exit = wait_registered(sess, id, port, Duration::from_secs(10)).await;
        // 到达性(connect 探针,带超时):登记项存在还不等于 accept 在跑
        assert!(
            wait_listening(port, 10_000).await,
            "visitor {id} 必须最终监听可达(端口 {port})"
        );
        assert_registration_matches(sess, id, port).await;
        exit
    }

    /// R1+R2+R3+R4 主回归。
    ///
    /// 时序:sync 推旧 spec(port1)并**执行完**;update 推新 spec(port2)。
    /// 断言:
    ///  1. 新端口可达(到达性,connect 探针带超时);
    ///  2. 登记项、visitors 表、实际监听三者端口一致(防假绿);
    ///  3. stop 后监听任务**退出**(等退出闩锁,不用 connect 猜);
    ///  4. 旧端口无孤儿监听 —— 也改为"旧那代的监听任务已退出"。
    ///
    /// 第 3/4 条是本轮修复的核心:`cancel()` 只是意图,唯一可断言的
    /// 事实是任务已退出、listener 已 drop。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sync_then_update_same_visitor_single_listener() {
        let sess = test_session();
        let port1 = free_port();
        let port2 = free_port();

        // SYNC:表更新 + 启停(直接 await,不再入链制造竞争)
        let changes = {
            let mut nv = HashMap::new();
            nv.insert(21u64, visitor_spec(21, port1));
            collect_sync_changes(&sess, &HashMap::new(), &nv).await
        };
        run_sync_now(&sess, changes).await;

        // 第一代监听必须真的起来了,否则后面"旧端口无孤儿"是无意义的
        let gen1_exit = wait_registered(&sess, 21, port1, Duration::from_secs(10)).await;
        assert!(
            wait_listening(port1, 10_000).await,
            "sync 启动后端口 {port1} 必须监听可达"
        );
        assert_registration_matches(&sess, 21, port1).await;

        // 紧随的 ServiceUpdate(新端口新 spec)
        upsert(&sess, SyncEntity::Visitor(visitor_spec(21, port2))).await;

        // 1) 新端口最终可达。链序:update 的 stop(等 gen1 退出)→ start(p2)。
        let gen2_exit = wait_registered(&sess, 21, port2, Duration::from_secs(10)).await;
        assert!(
            wait_listening(port2, 10_000).await,
            "新 spec 端口 {port2} 必须最终监听可达"
        );
        // 2) 三者一致:登记端口 == 表内端口 == 实际监听端口
        assert_registration_matches(&sess, 21, port2).await;
        // 3) 旧那一代的监听任务必须已经退出(update 的 stop 等过它)
        assert!(
            await_listener_exit(gen1_exit, Duration::from_secs(10)).await,
            "旧 spec 端口 {port1} 的监听任务必须已退出(不得残留孤儿)"
        );
        // 4) 恰好一个登记项;cancel 它 → 新一代监听任务退出
        {
            let mut m = sess.visitor_listeners.lock().await;
            assert_eq!(m.len(), 1, "同一 visitor 只应有一个监听登记项");
            m.get_mut(&21).unwrap().token.cancel();
        }
        assert!(
            await_listener_exit(gen2_exit, Duration::from_secs(10)).await,
            "cancel token 后监听任务必须退出(端口 {port2})"
        );
        sess.cancel.cancel();
    }

    /// R2 直接回归:陈旧 start 不得覆盖新一代的登记项。
    ///
    /// 构造方式最贴近真实缺陷 —— **让旧 start 晚于新 start 执行**:
    /// 先把表改成新 spec(dispatch 时同步发生),再按旧 spec 调 `start`。
    /// 修前:一次 `insert` 就把新代 token 盖掉,新端口监听从此无人能
    /// stop(孤儿),而表与登记项都指向新端口 —— 恰好是"假绿"的形态。
    /// 修后:`start` 认出表内不是自己这份配置,返回 `Stale` 且不 insert。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_start_does_not_overwrite_live_registration() {
        let sess = test_session();
        let port_old = free_port();
        let port_new = free_port();

        // 表内先落地新 spec(等价于 update 的 dispatch 半部)
        sess.visitors
            .lock()
            .await
            .insert(31, visitor_spec(31, port_new));
        let gen_new_exit = {
            let outcome =
                crate::visitor_run::start(sess.clone(), 31, visitor_spec(31, port_new)).await;
            assert_eq!(
                outcome,
                crate::visitor_run::StartOutcome::Started,
                "新 spec 的 start 必须真的起监听"
            );
            assert!(wait_listening(port_new, 10_000).await, "新端口必须可达");
            assert_registration_matches(&sess, 31, port_new).await
        };

        // 晚到的旧 start:表内已是新 spec → 必须判陈旧
        let outcome = crate::visitor_run::start(sess.clone(), 31, visitor_spec(31, port_old)).await;
        assert_eq!(
            outcome,
            crate::visitor_run::StartOutcome::Stale,
            "表内 spec 已更新时,旧 spec 的 start 必须判为陈旧"
        );
        // 陈旧 start 不得留下任何痕迹:登记项仍指向新一代,且仍可 stop
        let gen_after = assert_registration_matches(&sess, 31, port_new).await;
        {
            let mut m = sess.visitor_listeners.lock().await;
            assert_eq!(m.len(), 1, "陈旧 start 不得新增登记项");
            m.get_mut(&31).unwrap().token.cancel();
        }
        assert!(
            await_listener_exit(gen_after, Duration::from_secs(10)).await,
            "新一代监听必须仍可被 cancel 到并退出(未被陈旧 start 覆盖)"
        );
        // 旧端口从未被 bind
        assert!(
            !probe_listening(port_old).await,
            "陈旧 start 不得在该端口上建立监听"
        );
        let _ = gen_new_exit;
        sess.cancel.cancel();
    }

    /// R2 第二层:spec 仍是表内那一条,但已有一条**活着的**登记项。
    ///
    /// 这是"直接 insert 覆盖"最赤裸的形态:同 spec 并发 start 一次就会
    /// 把上一代的 token 顶掉,旧 listener 从此无人可取消。修后必须拒绝
    /// 叠第二个监听器,并保留原登记项(仍可 stop)。
    ///
    /// 生产路径不会走到这里(链上每个 start 都有配对的 stop),所以这条
    /// 守的是"不被未来调用者误用",不是当前缺陷的直接复现。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_same_spec_start_does_not_stack_listeners() {
        let sess = test_session();
        let port = free_port();
        let exit = start_and_settle(&sess, 32, port).await;

        // 同 spec 再 start 一次(不先 stop)
        let again = crate::visitor_run::start(sess.clone(), 32, visitor_spec(32, port)).await;
        assert_eq!(
            again,
            crate::visitor_run::StartOutcome::Stale,
            "已有活监听时,同 spec 的第二次 start 必须被拒绝(不得叠第二个监听器)"
        );
        // 原登记项原封不动,且仍可 stop
        let watcher = assert_registration_matches(&sess, 32, port).await;
        {
            let mut m = sess.visitor_listeners.lock().await;
            assert_eq!(m.len(), 1, "不得出现第二条登记项");
            m.get_mut(&32).unwrap().token.cancel();
        }
        assert!(
            await_listener_exit(watcher, Duration::from_secs(10)).await,
            "被拒绝的 start 不得让原监听失去可停止性"
        );
        let _ = exit;
        sess.cancel.cancel();
    }

    /// R1 直接回归:FIFO 链的入链顺序 == 执行顺序。
    ///
    /// 修前 `spawn` + `Mutex` 只互斥不保序,反序执行是调度器的自由;
    /// 不同 visitor 的操作也被串成一条链,反序会让"先到的 stop"压住
    /// "后到的 start"。这条用序号自证:若链保序,执行序列必须等于入链
    /// 序列。
    ///
    /// 注:用 `std::sync::Mutex<Vec<_>>`(无异步)记录,避免测试自身
    /// 引入 await 打乱时序。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn entity_ops_chain_preserves_enqueue_order() {
        let sess = test_session();
        let seen = Arc::new(std::sync::Mutex::new(Vec::<usize>::new()));
        let mut tickets = Vec::new();
        for i in 0..16usize {
            let seen2 = seen.clone();
            tickets.push(enqueue_entity_op(&sess, async move {
                // 每条都让出一次:给"乱序执行"留出发生的机会
                tokio::task::yield_now().await;
                seen2.lock().unwrap().push(i);
            }));
        }
        for t in tickets {
            assert!(t.wait().await, "已入链的操作必须被执行");
        }
        let got = seen.lock().unwrap().clone();
        let expect: Vec<usize> = (0..16).collect();
        assert_eq!(got, expect, "链必须按入链顺序执行(观察到的顺序见左)");
    }

    /// sync 侧启动必须带重试:端口被占后在释放窗口内必须最终起来
    /// (修前裸调 start,bind 失败即永久失联)。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sync_visitor_start_retries_until_port_released() {
        let sess = test_session();
        // 占住端口,250ms 后释放 —— 模拟「外部进程占端口」的
        // EADDRINUSE 窗口(stop 已等任务退出,内部窗口基本消失,
        // 但重试仍要挡住外部占用)
        let port = {
            let l = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let p = l.local_addr().unwrap().port();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(250)).await;
                drop(l);
            });
            p
        };
        let changes = {
            let mut nv = HashMap::new();
            nv.insert(22u64, visitor_spec(22, port));
            collect_sync_changes(&sess, &HashMap::new(), &nv).await
        };
        // R3:直接 await(顺序由代码结构决定,不靠链的排程)
        run_sync_now(&sess, changes).await;

        // start_with_retry 预算 ~1s,250ms 释放后必须起来。
        //
        // 这里**不能**只用 connect 探针:占位 listener 在头 250ms 内自己
        // 就会让探针成功 —— 探针分不清"它"和"我们的 visitor"。先等登记
        // 项落地(登记 + 端口一致才是我们起来了),再补到达性检查。
        let exit = wait_registered(&sess, 22, port, Duration::from_secs(5)).await;
        assert!(
            wait_listening(port, 5000).await,
            "sync 启动必须带重试:端口释放后 visitor 要最终监听可达"
        );
        assert_registration_matches(&sess, 22, port).await;
        let _ = exit;
        sess.cancel.cancel();
    }

    /// 会话关闭与在途 start 的交错:start 在 bind 窗口内被关闭路径
    /// cancel 时不得复活监听器(start_with_retry 的会话级熔断)。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn visitor_start_does_not_revive_after_session_cancel() {
        let sess = test_session();
        let port = free_port();
        let exit = start_and_settle(&sess, 23, port).await;

        // 会话关闭:cancel + 全量 stop(shutdown 路径同款)
        sess.cancel.cancel();
        let ids: Vec<u64> = sess
            .visitor_listeners
            .lock()
            .await
            .keys()
            .copied()
            .collect();
        for id in ids {
            stop_visitor(&sess, id).await;
        }
        assert!(
            await_listener_exit(exit, Duration::from_secs(10)).await,
            "会话关闭后监听任务必须退出且不得被重试复活"
        );
        // 会话级熔断:再入链一次 start 也不得把监听拉回来
        let retried = tokio::time::timeout(
            Duration::from_secs(5),
            crate::visitor_run::start(sess.clone(), 23, visitor_spec(23, port)),
        )
        .await
        .expect("会话关闭后 start 必须立刻返回");
        assert_ne!(
            retried,
            crate::visitor_run::StartOutcome::Started,
            "会话已关闭,start 不得起监听"
        );
    }

    /// R1.4:`SessionCarrierDialer` 必须先发 `HELLO{session_id, attach_auth}` 并收到
    /// `CARRIER_ATTACH_ACK(ok: true)` 才返回载体;被拒(`POOL_FULL`)时立刻 `shutdown()` 载体。
    #[tokio::test]
    async fn r1_4_session_carrier_dialer_attaches_and_rejects_pool_full() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let attach_hello = Hello {
            client_id: "c-dialer".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            capabilities: Vec::new(),
            session_id: Some("sid-dialer".into()),
            attach_auth: Some(attach_hmac(b"secret", "sid-dialer")),
            reported_ips: Vec::new(),
        };
        let payload = Arc::new(serde_json::to_vec(&attach_hello).unwrap());

        // 服务端模拟 2 次接入:第 1 次回 ok:true,第 2 次回 ok:false (POOL_FULL)
        let srv_task = tokio::spawn(async move {
            let mut accepted_muxes = Vec::new();
            for ok in [true, false] {
                let (sock, _) = listener.accept().await.unwrap();
                let smux = rh_transport::wrap_stream_as_server(Box::new(sock), true, 64);
                let mut s = smux.accept().await.unwrap();
                let mut buf = bytes::BytesMut::with_capacity(512);
                let (ty, raw) = frame::read_frame(&mut s, &mut buf).await.unwrap();
                assert_eq!(ty, FrameType::HELLO);
                let h: Hello = serde_json::from_slice(&raw).unwrap();
                assert_eq!(h.session_id.as_deref(), Some("sid-dialer"));
                assert!(h.attach_auth.is_some());
                let ack = rh_protocol::message::CarrierAttachAck {
                    ok,
                    error_code: if ok { None } else { Some("POOL_FULL".into()) },
                    max_carriers: 2,
                };
                frame::write_frame(
                    &mut s,
                    FrameType::CARRIER_ATTACH_ACK,
                    &serde_json::to_vec(&ack).unwrap(),
                )
                .await
                .unwrap();
                let _ = s.shutdown().await;
                accepted_muxes.push((ok, smux));
            }
            accepted_muxes
        });

        let base_tcfg = rh_transport::ClientTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            server_addr: addr,
            multiplex: true,
            tls: rh_transport::TlsClientOptions::default(),
            proxy_url: None,
            alpn: Vec::new(),
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: None,
            peer_cert_sink_all: None,
        };
        let dialer = SessionCarrierDialer {
            base_tcfg,
            shards: 2,
            attach_payload: payload,
            announced_cert: None,
        };

        // 第 1 次:ok:true → 返回健康载体
        let m_ok = dialer.dial_and_attach().await.expect("ok:true 必须成功");
        assert!(!m_ok.is_dead());

        // 第 2 次:POOL_FULL → 返回分类错误 CarrierDialError::PoolFull 且客户端侧已立即关闭连接
        let err = match dialer.dial_and_attach().await {
            Ok(_) => panic!("POOL_FULL 必须返回 Err"),
            Err(e) => e,
        };
        assert_eq!(
            err.get_ref()
                .and_then(|e| e.downcast_ref::<rh_transport::CarrierDialError>()),
            Some(&rh_transport::CarrierDialError::PoolFull),
            "POOL_FULL 必须携带分类错误 CarrierDialError::PoolFull"
        );

        let accepted = srv_task.await.unwrap();
        let (_, rejected_srv_mux) = &accepted[1];
        // 客户端 shutdown 后服务端第二条载体应在 1s 内检测到关闭
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if rejected_srv_mux.accept().await.is_err() {
                    break;
                }
            }
        })
        .await
        .expect("被拒载体必须由客户端立即 shutdown 关闭");
        m_ok.shutdown();
    }

    /// R1.4:`SessionCarrierDialer` 每次拨号独立验证对端 TLS 证书与 `announced_cert` 逐字节一致:
    /// 匹配放行;不一致(MITM)返回 `CarrierDialError::CertMismatch` 且在发任何 `HELLO` 前立刻关停载体。
    #[tokio::test]
    async fn r1_4_session_carrier_dialer_verifies_announced_cert_and_rejects_mitm() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (legit_pem, legit_key) =
            rh_transport::tls::auto_cert(&rh_transport::TlsServerOptions::default()).unwrap();
        let legit_der = rh_transport::tls::leaf_der_pem(&legit_pem).unwrap();
        let legit_acceptor = tokio_rustls::TlsAcceptor::from(
            rh_transport::tls::server_config(&rh_transport::TlsServerOptions {
                cert_pem: Some(legit_pem),
                key_pem: Some(legit_key),
                persist_prefix: None,
            })
            .unwrap(),
        );
        let (mitm_pem, mitm_key) =
            rh_transport::tls::auto_cert(&rh_transport::TlsServerOptions::default()).unwrap();
        let mitm_acceptor = tokio_rustls::TlsAcceptor::from(
            rh_transport::tls::server_config(&rh_transport::TlsServerOptions {
                cert_pem: Some(mitm_pem),
                key_pem: Some(mitm_key),
                persist_prefix: None,
            })
            .unwrap(),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let attach_hello = Hello {
            client_id: "c-tls-dialer".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            capabilities: Vec::new(),
            session_id: Some("sid-tls".into()),
            attach_auth: Some(attach_hmac(b"secret", "sid-tls")),
            reported_ips: Vec::new(),
        };
        let payload = Arc::new(serde_json::to_vec(&attach_hello).unwrap());

        let mitm_saw_hello = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mitm_saw_hello_c = mitm_saw_hello.clone();
        let srv_task = tokio::spawn(async move {
            // 连接 1:合法证书 → 收 HELLO 回 ok:true
            let (sock1, _) = listener.accept().await.unwrap();
            let tls1 = legit_acceptor.accept(sock1).await.unwrap();
            let smux1 = rh_transport::wrap_stream_as_server(Box::new(tls1), true, 64);
            let mut s1 = smux1.accept().await.unwrap();
            let mut buf = bytes::BytesMut::with_capacity(512);
            let (ty, _) = frame::read_frame(&mut s1, &mut buf).await.unwrap();
            assert_eq!(ty, FrameType::HELLO);
            let ack = rh_protocol::message::CarrierAttachAck {
                ok: true,
                error_code: None,
                max_carriers: 4,
            };
            frame::write_frame(
                &mut s1,
                FrameType::CARRIER_ATTACH_ACK,
                &serde_json::to_vec(&ack).unwrap(),
            )
            .await
            .unwrap();
            let _ = s1.shutdown().await;

            // 连接 2:MITM 证书 → 客户端须在发任何 HELLO 前断开
            let (sock2, _) = listener.accept().await.unwrap();
            let tls2 = mitm_acceptor.accept(sock2).await.unwrap();
            let smux2 = rh_transport::wrap_stream_as_server(Box::new(tls2), true, 64);
            if let Ok(mut s2) = smux2.accept().await {
                let mut b2 = bytes::BytesMut::with_capacity(256);
                if frame::read_frame(&mut s2, &mut b2).await.is_ok() {
                    mitm_saw_hello_c.store(true, std::sync::atomic::Ordering::Release);
                }
            }
            smux1
        });

        let tls_opts = rh_transport::TlsClientOptions {
            secret_verified: true,
            ..Default::default()
        };
        let base_tcfg = rh_transport::ClientTransportConfig {
            protocol: rh_transport::Protocol::Tls,
            server_addr: addr,
            multiplex: true,
            tls: tls_opts,
            proxy_url: None,
            alpn: Vec::new(),
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: None,
            peer_cert_sink_all: None,
        };
        let dialer = SessionCarrierDialer {
            base_tcfg,
            shards: 2,
            attach_payload: payload,
            announced_cert: Some(Arc::from(legit_der)),
        };

        let m_ok = dialer
            .dial_and_attach()
            .await
            .expect("匹配 announced_cert 必须成功");
        let err = match dialer.dial_and_attach().await {
            Ok(_) => panic!("MITM 证书必须被拒绝"),
            Err(e) => e,
        };
        assert_eq!(
            err.get_ref()
                .and_then(|e| e.downcast_ref::<rh_transport::CarrierDialError>()),
            Some(&rh_transport::CarrierDialError::CertMismatch),
            "证书不匹配必须返回 CarrierDialError::CertMismatch"
        );
        let _keep_srv1 = srv_task.await.unwrap();
        assert!(
            !mitm_saw_hello.load(std::sync::atomic::Ordering::Acquire),
            "MITM 证书被拒前不得发送任何 HELLO/attach_auth"
        );
        m_ok.shutdown();
    }

    /// R1.4:初始握手 K=2 TLS(secret_verified)下,若第 2 条附加载体证书被 MITM 篡改,
    /// `verify_all_carrier_certs` 前移校验必须在发送任何 `HELLO{attach_auth}` 之前中止会话,
    /// 服务端在被篡改的附加载体上不得收到任何流或 `attach_auth`。
    #[tokio::test]
    async fn r1_4_initial_mitm_extra_carrier_aborts_before_attach_auth() {
        use base64::Engine as _;

        let _ = rustls::crypto::ring::default_provider().install_default();
        let secret = "r1-4-mitm-secret";
        let (legit_pem, legit_key) =
            rh_transport::tls::auto_cert(&rh_transport::TlsServerOptions::default()).unwrap();
        let legit_der = rh_transport::tls::leaf_der_pem(&legit_pem).unwrap();
        let legit_acceptor = tokio_rustls::TlsAcceptor::from(
            rh_transport::tls::server_config(&rh_transport::TlsServerOptions {
                cert_pem: Some(legit_pem),
                key_pem: Some(legit_key),
                persist_prefix: None,
            })
            .unwrap(),
        );
        let (mitm_pem, mitm_key) =
            rh_transport::tls::auto_cert(&rh_transport::TlsServerOptions::default()).unwrap();
        let mitm_acceptor = tokio_rustls::TlsAcceptor::from(
            rh_transport::tls::server_config(&rh_transport::TlsServerOptions {
                cert_pem: Some(mitm_pem),
                key_pem: Some(mitm_key),
                persist_prefix: None,
            })
            .unwrap(),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let mitm_received_attach = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mitm_received_attach_c = mitm_received_attach.clone();

        let srv_task = tokio::spawn(async move {
            // 并发接受 K=2 条 TLS 连接:先到的一条给真证书(若客户端挑它做控制流则完成握手),
            // 另一条给 MITM 证书。由于两条并发拨号竞速,控制流可能落在任一条上:
            // - 若控制流落在真证书连接:完成 HELLO/AUTH/SERVER_CERT,随后客户端校验 peer_cert_all
            //   发现 MITM 附加载体并立刻中止,MITM 连接绝不会收到 HELLO{attach_auth};
            // - 若控制流落在 MITM 连接:MITM 侧拿不出真 secret 加密的真证书(此处亦发真证书密文),
            //   verify_server_cert 直接在控制流比对失败中止,两条均不发 attach_auth!
            let (s1, _) = listener.accept().await.unwrap();
            let (s2, _) = listener.accept().await.unwrap();

            // 确定性栅栏:先完成真证书连接 s1 的 TLS 握手再放行 MITM 连接 s2 的 TLS 握手,
            // 保证 connect_stream_pool 的 FuturesUnordered 必然先收集 s1 为 members[0](控制流载体),
            // 从而 100% 稳定覆盖 `verify_all_carrier_certs` 前移校验拦截 MITM 附加载体的路径!
            let legit_tls_done = Arc::new(tokio::sync::Notify::new());
            let legit_tls_done_w = legit_tls_done.clone();

            let secret_b = secret.as_bytes().to_vec();
            let legit_der_c = legit_der.clone();
            let h1 = tokio::spawn(async move {
                let tls = legit_acceptor.accept(s1).await.unwrap();
                legit_tls_done_w.notify_one();
                let smux = rh_transport::wrap_stream_as_server(Box::new(tls), true, 64);
                if let Ok(mut ctrl) = smux.accept().await {
                    let mut buf = bytes::BytesMut::with_capacity(512);
                    if let Ok((FrameType::HELLO, raw)) =
                        frame::read_frame(&mut ctrl, &mut buf).await
                    {
                        let h: Hello = serde_json::from_slice(&raw).unwrap();
                        if h.attach_auth.is_some() {
                            return true;
                        }
                        // 正常控制握手
                        let ch = rh_protocol::message::AuthChallenge { nonce: "n1".into() };
                        let _ = frame::write_frame(
                            &mut ctrl,
                            FrameType::AUTH_CHALLENGE,
                            &serde_json::to_vec(&ch).unwrap(),
                        )
                        .await;
                        let _ = frame::read_frame(&mut ctrl, &mut buf).await;
                        let ack = rh_protocol::message::HelloAck {
                            ok: true,
                            session_id: Some("sid-mitm-test".into()),
                            error_code: None,
                            heartbeat_interval_s: 30,
                            server_version: env!("CARGO_PKG_VERSION").into(),
                        };
                        let _ = frame::write_frame(
                            &mut ctrl,
                            FrameType::HELLO_ACK,
                            &serde_json::to_vec(&ack).unwrap(),
                        )
                        .await;
                        let sealed =
                            rh_protocol::certprov::seal_cert(&secret_b, [1u8; 12], &legit_der_c)
                                .unwrap();
                        let cert_msg = rh_protocol::message::ServerCert {
                            nonce_b64: base64::engine::general_purpose::STANDARD
                                .encode(sealed.nonce),
                            cert_der_b64: base64::engine::general_purpose::STANDARD
                                .encode(sealed.ciphertext),
                        };
                        let _ = frame::write_frame(
                            &mut ctrl,
                            FrameType::SERVER_CERT,
                            &serde_json::to_vec(&cert_msg).unwrap(),
                        )
                        .await;
                    }
                }
                // 保持 smux 存活一小会儿直至客户端断开
                let _ = tokio::time::timeout(Duration::from_secs(2), smux.accept()).await;
                false
            });

            let secret_b2 = secret.as_bytes().to_vec();
            let legit_der_c2 = legit_der.clone();
            let h2 = tokio::spawn(async move {
                legit_tls_done.notified().await;
                let tls = mitm_acceptor.accept(s2).await.unwrap();
                let smux = rh_transport::wrap_stream_as_server(Box::new(tls), true, 64);
                let res = tokio::time::timeout(Duration::from_secs(2), async {
                    if let Ok(mut st) = smux.accept().await {
                        let mut buf = bytes::BytesMut::with_capacity(512);
                        if let Ok((FrameType::HELLO, raw)) =
                            frame::read_frame(&mut st, &mut buf).await
                        {
                            if let Ok(h) = serde_json::from_slice::<Hello>(&raw) {
                                if h.attach_auth.is_some() {
                                    mitm_received_attach_c
                                        .store(true, std::sync::atomic::Ordering::Release);
                                    return;
                                }
                            }
                            // 若控制流碰巧落到了 MITM 连接,同样跑完控制握手下发真证书密文,
                            // 客户端 verify_server_cert 会因 seen != legit_der 立即拒绝
                            let ch = rh_protocol::message::AuthChallenge { nonce: "n2".into() };
                            let _ = frame::write_frame(
                                &mut st,
                                FrameType::AUTH_CHALLENGE,
                                &serde_json::to_vec(&ch).unwrap(),
                            )
                            .await;
                            let _ = frame::read_frame(&mut st, &mut buf).await;
                            let ack = rh_protocol::message::HelloAck {
                                ok: true,
                                session_id: Some("sid-mitm-test".into()),
                                error_code: None,
                                heartbeat_interval_s: 30,
                                server_version: env!("CARGO_PKG_VERSION").into(),
                            };
                            let _ = frame::write_frame(
                                &mut st,
                                FrameType::HELLO_ACK,
                                &serde_json::to_vec(&ack).unwrap(),
                            )
                            .await;
                            let sealed = rh_protocol::certprov::seal_cert(
                                &secret_b2,
                                [2u8; 12],
                                &legit_der_c2,
                            )
                            .unwrap();
                            let cert_msg = rh_protocol::message::ServerCert {
                                nonce_b64: base64::engine::general_purpose::STANDARD
                                    .encode(sealed.nonce),
                                cert_der_b64: base64::engine::general_purpose::STANDARD
                                    .encode(sealed.ciphertext),
                            };
                            let _ = frame::write_frame(
                                &mut st,
                                FrameType::SERVER_CERT,
                                &serde_json::to_vec(&cert_msg).unwrap(),
                            )
                            .await;
                            let _ = smux.accept().await;
                        }
                    }
                })
                .await;
                let _ = res;
            });

            let legit_saw_attach = h1.await.unwrap();
            h2.await.unwrap();
            legit_saw_attach
        });

        let cfg = ClientConfig {
            server_addr: addr.to_string(),
            client_id: "c-mitm-test".into(),
            secret: secret.into(),
            protocol: "tls".into(),
            mux_pool_size: Some(2),
            ..Default::default()
        };
        let shutdown = CancellationToken::new();

        let res = connect_and_run_inner(Arc::new(cfg), shutdown, None).await;
        let err = res.expect_err("MITM 附加载体必须导致握手在发送 attach_auth 前中止");
        let msg = err.to_string();
        assert!(
            msg.contains("证书") || msg.contains("中间人"),
            "错误必须指向证书不一致/中间人,实际: {msg}"
        );

        let legit_saw_attach = srv_task.await.unwrap();
        assert!(
            !mitm_received_attach.load(std::sync::atomic::Ordering::Acquire),
            "MITM 附加载体绝不得收到任何 HELLO{{attach_auth}}"
        );
        assert!(
            !legit_saw_attach,
            "前移校验失败后也不应向任何附加载体发送 HELLO{{attach_auth}}"
        );
    }

    /// R2.1:`run_loop` 监听 `control_blackhole_token`,即使当前正卡在 `control.write_all`
    /// 写阻塞中,触发令牌后也必须在 500ms 内立刻跳出主循环(绝不等待 90s 看门狗或卡死在 `shutdown`)。
    #[tokio::test]
    async fn r2_1_run_loop_fast_reconnects_on_control_blackhole_even_when_write_blocked() {
        /// 模拟真实 TCP 黑洞:写缓冲永远 Pending,poll_shutdown 也永远 Pending。
        struct StalledControlIo;
        impl tokio::io::AsyncRead for StalledControlIo {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Pending
            }
        }
        impl tokio::io::AsyncWrite for StalledControlIo {
            fn poll_write(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                _buf: &[u8],
            ) -> std::task::Poll<std::io::Result<usize>> {
                std::task::Poll::Pending
            }
            fn poll_flush(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Pending
            }
            fn poll_shutdown(
                self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                std::task::Poll::Pending
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_acc = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            rh_transport::wrap_stream_as_server(Box::new(sock), true, 32)
        });
        let tcfg = rh_transport::ClientTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            server_addr: addr,
            multiplex: true,
            tls: rh_transport::TlsClientOptions::default(),
            proxy_url: None,
            alpn: Vec::new(),
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: None,
            peer_cert_sink_all: None,
        };
        let m1 = rh_transport::dial_client_mux(&tcfg, 1).await.unwrap();
        let _ks1 = srv_acc.await.unwrap();
        let mux = rh_transport::Multiplexer::yamux_pool_client(vec![m1], None);
        let blackhole_tok = mux
            .control_blackhole_token()
            .expect("YamuxPool 必须提供 control_blackhole_token");

        let (send_tx, send_rx) = mpsc::channel::<bytes::Bytes>(8);
        // 预先塞入一帧待写数据,让 run_loop 一进入循环就停在 `control.write_all(&bytes)` 上
        send_tx
            .send(bytes::Bytes::from_static(b"stalled-frame"))
            .await
            .unwrap();

        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "sid-bh".into(),
            heartbeat_s: 30, // watchdog = 90s
            send_tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: mux.clone(),
            conn_counter: AtomicU64::new(0),
        });

        let shutdown = CancellationToken::new();
        let loop_task = tokio::spawn(run_loop(
            sess,
            Box::new(StalledControlIo) as rh_transport::BoxedIo,
            send_rx,
            shutdown,
            bytes::BytesMut::new(),
            None,
            0,
        ));

        // 等 run_loop 确实进入 StalledControlIo::poll_write
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!loop_task.is_finished());

        let t0 = std::time::Instant::now();
        blackhole_tok.cancel();
        let outcome = tokio::time::timeout(Duration::from_millis(500), loop_task)
            .await
            .expect("触发 control_blackhole_token 后 run_loop 必须在 500ms 内跳出")
            .unwrap();
        assert!(
            outcome.is_ok(),
            "黑洞快重连应返回 Ok(()) 交外层普通退避重连"
        );
        assert!(t0.elapsed() < Duration::from_millis(500));
        mux.shutdown_all();
    }

    /// R2.4:`open_data_channel` 收到所属载体的 `drain_idle_cancel` 令牌取消后,
    /// 必须立即显式 `stream.shutdown().await` 发 yamux FIN 并正常退出 `Ok(())`,
    /// 服务端侧立即感知 `is_mux_stream_dead_or_closed == true`。
    #[tokio::test]
    async fn r2_4_open_data_channel_sends_fin_and_exits_on_drain_token_cancel() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_acc = tokio::spawn(async move {
            let (sock1, _) = listener.accept().await.unwrap();
            let sm1 = rh_transport::wrap_stream_as_server(Box::new(sock1), true, 32);
            let (sock2, _) = listener.accept().await.unwrap();
            let sm2 = rh_transport::wrap_stream_as_server(Box::new(sock2), true, 32);
            (sm1, sm2)
        });
        let tcfg = rh_transport::ClientTransportConfig {
            protocol: rh_transport::Protocol::Tcp,
            server_addr: addr,
            multiplex: true,
            tls: rh_transport::TlsClientOptions::default(),
            proxy_url: None,
            alpn: Vec::new(),
            connect_timeout: Duration::from_secs(5),
            peer_cert_sink: None,
            peer_cert_sink_all: None,
        };
        let m1 = rh_transport::dial_client_mux(&tcfg, 1).await.unwrap();
        let m2 = rh_transport::dial_client_mux(&tcfg, 1).await.unwrap();
        let (_ks1, srv2) = srv_acc.await.unwrap();

        let mux = rh_transport::Multiplexer::yamux_pool_client(vec![m1, m2], None);
        mux.isolate_control_carrier(1);
        let mut rcfg = rh_transport::RuntimePoolConfig::new(2, 4);
        rcfg.is_wan = true;
        rcfg.rotate_enabled = true;
        rcfg.timing.watch_tick = Duration::from_secs(3600);
        mux.activate_runtime_pool(1, None, rcfg).await;

        let (send_tx, _send_rx) = mpsc::channel::<bytes::Bytes>(8);
        let sess = Arc::new(ClientSession {
            cfg: Arc::new(ClientConfig::default()),
            session_id: "sid-drain".into(),
            heartbeat_s: 30,
            send_tx,
            cancel: CancellationToken::new(),
            proxies: Mutex::new(HashMap::new()),
            visitors: Mutex::new(HashMap::new()),
            visitor_listeners: Mutex::new(HashMap::new()),
            health_cancels: Mutex::new(HashMap::new()),
            waiting: Mutex::new(HashMap::new()),
            punched: Mutex::new(HashMap::new()),
            nat_socks: Mutex::new(HashMap::new()),
            punched_auth: Mutex::new(HashMap::new()),
            sudp_deliver: Mutex::new(HashMap::new()),
            entity_ops: EntityOpChain::new(),
            mux: mux.clone(),
            conn_counter: AtomicU64::new(0),
        });
        let spec: ProxySpec = serde_json::from_value(serde_json::json!({
            "id": 77,
            "name": "drain-tcp",
            "kind": "tcp",
            "client_id": "c-drain",
            "target_host": "127.0.0.1",
            "target_port": 80,
            "bind_port": 0
        }))
        .unwrap();
        sess.proxies.lock().await.insert(77, Arc::new(spec));

        // 启动真实的 open_data_channel,在载体 #2 上开预热流并停在等待 START_FORWARD 处
        let open_task = tokio::spawn(open_data_channel(
            sess.clone(),
            CreateDataChannel {
                request_id: 1,
                entity: ChannelEntity::Proxy { proxy_id: 77 },
            },
        ));

        // 服务端在载体 #2 accept 到该预热流并读出 DATA_CHANNEL_HELLO(验证已进入等待 START_FORWARD)
        let mut srv_stream = tokio::time::timeout(Duration::from_secs(2), srv2.accept())
            .await
            .expect("服务端应收到预热流")
            .unwrap();
        let mut rbuf = bytes::BytesMut::with_capacity(256);
        let (ty, _) = frame::read_frame(&mut srv_stream, &mut rbuf).await.unwrap();
        assert_eq!(ty, FrameType::DATA_CHANNEL_HELLO);
        assert!(!rh_transport::is_mux_stream_dead_or_closed(&srv_stream));

        // 获取同载体 #2 的 drain_idle_cancel 令牌并取消之(模拟 sweep_draining_members 触发冲刷)
        let probe_stream = mux.open_stream_for_pooled(77).await.unwrap();
        assert_eq!(rh_transport::mux_stream_carrier_id(&probe_stream), 2);
        let drain_tok = rh_transport::mux_stream_drain_token(&probe_stream)
            .expect("WAN 启用轮换时必须返回 Some(drain_tok)");
        drop(probe_stream);
        drain_tok.cancel();

        // open_data_channel 必须迅速退出 Ok(()),且服务端流立即可观测到 is_mux_stream_dead_or_closed == true
        let res = tokio::time::timeout(Duration::from_secs(2), open_task)
            .await
            .expect("取消 drain_tok 后 open_data_channel 必须迅速退出")
            .unwrap();
        assert!(res.is_ok());
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if rh_transport::is_mux_stream_dead_or_closed(&srv_stream) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("服务端流必须即时感知客户端发送的 yamux FIN");
        mux.shutdown_all();
    }

    /// R3.4:缩放时间环回端到端集成测试（50ms tick / 200ms TTL）：
    /// 真实拉起 `connect_and_run_inner`（客户端完整握手 + `SessionCarrierDialer` + `open_data_channel` +
    /// `forward::handle_start_forward`）对端多载体聚合 RHTP 服务端（`YamuxMultiplexerPool::new_server` +
    /// `attach_carrier_with_cap` + `is_mux_stream_dead_or_closed` 死流过滤 + 单次重试）与本地 TCP 回显目标，
    /// 在持续并发短连接流量下完成 >= 2 次真实 Make-Before-Break 载体轮换，验证：
    /// 1) >= 2 次真实轮换（新载体经 `HELLO{attach_auth}` + `CARRIER_ATTACH_ACK` 接入）；
    /// 2) 全部并发短连接请求 0 失败；
    /// 3) 旧载体排空关闭、两端存活载体数稳定回归 2（0 泄漏）。
    #[tokio::test]
    async fn r3_4_scaled_loopback_real_client_rotation_zero_failure_and_zero_leak() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        // 串行锁保护进程级 TEST_RUNTIME_POOL_OVERRIDE 测试钩子,杜绝未来并行测试互踩
        let _override_guard = TEST_RUNTIME_POOL_OVERRIDE_LOCK.lock().await;

        // 1) 本地 TCP 回显目标服务
        let echo_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_port = echo_listener.local_addr().unwrap().port();
        let echo_shutdown = CancellationToken::new();
        let echo_sd = echo_shutdown.clone();
        let echo_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = echo_sd.cancelled() => break,
                    res = echo_listener.accept() => {
                        let Ok((mut s, _)) = res else { break };
                        tokio::spawn(async move {
                            let mut buf = [0u8; 256];
                            if let Ok(n) = s.read(&mut buf).await {
                                if n > 0 {
                                    let _ = s.write_all(&buf[..n]).await;
                                }
                            }
                            let _ = s.shutdown().await;
                        });
                    }
                }
            }
        });

        // 2) 多载体 RHTP 环回服务端（支持首载体握手 + 附加载体报到 + 预热流池 + 死流过滤 + 单次重试）
        let srv_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let srv_addr = srv_listener.local_addr().unwrap();
        let secret = "r3-4-loopback-secret";
        let sid = "sid-r3-4-rot".to_string();

        let attach_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let attach_count_s = attach_count.clone();
        let srv_pool_slot: Arc<tokio::sync::OnceCell<Arc<rh_transport::YamuxMultiplexerPool>>> =
            Arc::new(tokio::sync::OnceCell::new());
        let srv_pool_acc = srv_pool_slot.clone();

        // 服务端控制发帧通道与数据通道交付槽（按 request_id 派发）
        let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<(FrameType, Vec<u8>)>(64);
        let ready_channels: Arc<
            tokio::sync::Mutex<std::collections::VecDeque<rh_transport::BoxedIo>>,
        > = Arc::new(tokio::sync::Mutex::new(std::collections::VecDeque::new()));
        let ready_notify = Arc::new(tokio::sync::Notify::new());
        let ready_channels_s = ready_channels.clone();
        let ready_notify_s = ready_notify.clone();
        let srv_shutdown = CancellationToken::new();
        let srv_sd = srv_shutdown.clone();
        let sid_s = sid.clone();
        let secret_s = secret.to_string();

        let srv_task = tokio::spawn(async move {
            // 接受首载体（控制载体）
            let (sock0, _) = srv_listener.accept().await.unwrap();
            let smux0 = rh_transport::YamuxMultiplexer::new_server_for_test(Box::new(sock0), 128);
            let pool = Arc::new(rh_transport::YamuxMultiplexerPool::new_server(vec![smux0]));
            let _ = srv_pool_acc.set(pool.clone());

            // 后台持续接受附加载体（含初始第 2 条与后续 Make-Before-Break 轮换载体）
            let pool_for_acc = pool.clone();
            let sd_acc = srv_sd.clone();
            let expected_auth = attach_hmac(secret_s.as_bytes(), &sid_s);
            let sid_acc = sid_s.clone();
            let acc_task = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = sd_acc.cancelled() => break,
                        res = srv_listener.accept() => {
                            let Ok((sock, _)) = res else { break };
                            let pool_c = pool_for_acc.clone();
                            let auth_c = expected_auth.clone();
                            let sid_c = sid_acc.clone();
                            let cnt_c = attach_count_s.clone();
                            tokio::spawn(async move {
                                let smux = rh_transport::YamuxMultiplexer::new_server_for_test(Box::new(sock), 128);
                                let Ok(mut s0) = smux.accept_stream().await else { return };
                                let mut buf = bytes::BytesMut::with_capacity(512);
                                let Ok((FrameType::HELLO, raw)) = frame::read_frame(&mut s0, &mut buf).await else { return };
                                let Ok(h) = serde_json::from_slice::<Hello>(&raw) else { return };
                                let ok = h.session_id.as_deref() == Some(sid_c.as_str())
                                    && h.attach_auth.as_deref() == Some(auth_c.as_str());
                                let ack = rh_protocol::message::CarrierAttachAck {
                                    ok,
                                    error_code: if ok { None } else { Some("AUTH_FAILED".into()) },
                                    max_carriers: 8,
                                };
                                let _ = frame::write_frame(
                                    &mut s0,
                                    FrameType::CARRIER_ATTACH_ACK,
                                    &serde_json::to_vec(&ack).unwrap(),
                                ).await;
                                let _ = s0.shutdown().await;
                                if ok {
                                    pool_c.attach_carrier(smux).await;
                                    cnt_c.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                                } else {
                                    smux.shutdown();
                                }
                            });
                        }
                    }
                }
            });

            // 接受控制流并完成握手 + 下发 1 条 TCP 代理规则
            let mut ctrl = pool.accept_stream().await.unwrap();
            let mut cbuf = bytes::BytesMut::with_capacity(512);
            let (ty, _) = frame::read_frame(&mut ctrl, &mut cbuf).await.unwrap();
            assert_eq!(ty, FrameType::HELLO);
            let ch = rh_protocol::message::AuthChallenge {
                nonce: "r3-4-nonce".into(),
            };
            frame::write_frame(
                &mut ctrl,
                FrameType::AUTH_CHALLENGE,
                &serde_json::to_vec(&ch).unwrap(),
            )
            .await
            .unwrap();
            let (ty2, _) = frame::read_frame(&mut ctrl, &mut cbuf).await.unwrap();
            assert_eq!(ty2, FrameType::AUTH_RESPONSE);
            let ack = rh_protocol::message::HelloAck {
                ok: true,
                session_id: Some(sid_s.clone()),
                error_code: None,
                heartbeat_interval_s: 30,
                server_version: env!("CARGO_PKG_VERSION").into(),
            };
            frame::write_frame(
                &mut ctrl,
                FrameType::HELLO_ACK,
                &serde_json::to_vec(&ack).unwrap(),
            )
            .await
            .unwrap();

            let spec: ProxySpec = serde_json::from_value(serde_json::json!({
                "id": 501,
                "name": "r3-4-echo",
                "kind": "tcp",
                "client_id": "c-r3-4",
                "target_host": "127.0.0.1",
                "target_port": echo_port,
                "bind_port": 0
            }))
            .unwrap();
            let sync_msg = ServerMessage::ServiceSync(rh_protocol::message::ServiceSync {
                revision: 1,
                entities: vec![rh_protocol::message::SyncEntity::Proxy(Box::new(spec))],
            });
            frame::write_frame(
                &mut ctrl,
                FrameType::SERVICE_SYNC,
                &serde_json::to_vec(&sync_msg).unwrap(),
            )
            .await
            .unwrap();

            // 后台接收客户端新建的数据通道(DATA_CHANNEL_HELLO)放入 ready 池
            let pool_data = pool.clone();
            let sd_data = srv_sd.clone();
            let data_acc = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = sd_data.cancelled() => break,
                        res = pool_data.accept_stream() => {
                            let Ok(mut st) = res else { break };
                            let rc = ready_channels_s.clone();
                            let rn = ready_notify_s.clone();
                            tokio::spawn(async move {
                                let mut b = bytes::BytesMut::with_capacity(256);
                                if let Ok((FrameType::DATA_CHANNEL_HELLO, _)) = frame::read_frame(&mut st, &mut b).await {
                                    // R1.2:入池前过滤已死/已关闭流
                                    if !rh_transport::is_mux_stream_dead_or_closed(&st) {
                                        rc.lock().await.push_back(st);
                                        rn.notify_one();
                                    }
                                }
                            });
                        }
                    }
                }
            });

            // 控制面收发循环
            let mut rbuf = bytes::BytesMut::with_capacity(512);
            loop {
                tokio::select! {
                    _ = srv_sd.cancelled() => break,
                    Some((ft, pl)) = ctrl_rx.recv() => {
                        if frame::write_frame(&mut ctrl, ft, &pl).await.is_err() {
                            break;
                        }
                    }
                    r = frame::read_frame(&mut ctrl, &mut rbuf) => {
                        if r.is_err() {
                            break;
                        }
                    }
                }
            }
            acc_task.abort();
            data_acc.abort();
            pool.shutdown();
        });

        // 3) 配置测试覆盖:缩放时间(50ms tick / 200ms TTL / 60ms settle / 50ms flush / 50ms cooldown)
        //    强制模拟 WAN 轮换策略(因环回 RTT < 15ms,通过 test-only 钩子开启 WAN 轮换与缩放时钟)
        //    同时捕获客户端侧 `Arc<Multiplexer>` 以便在结束时断言两端均无载体泄漏!
        let cli_mux_slot: Arc<tokio::sync::OnceCell<Arc<rh_transport::Multiplexer>>> =
            Arc::new(tokio::sync::OnceCell::new());
        let cli_mux_capture = cli_mux_slot.clone();
        set_test_runtime_pool_override(Box::new(move |rcfg, mux| {
            let _ = cli_mux_capture.set(mux.clone());
            rcfg.is_wan = true;
            rcfg.rotate_enabled = true;
            rcfg.elastic = false;
            rcfg.rotate_min_lifetime = Duration::from_millis(200);
            rcfg.rotate_max_lifetime = Duration::from_millis(200);
            rcfg.rotate_min_streams = 0;
            rcfg.rotate_max_streams = 0;
            rcfg.timing.watch_tick = Duration::from_millis(50);
            rcfg.timing.drain_settle_grace = Duration::from_millis(60);
            rcfg.timing.idle_fin_flush_grace = Duration::from_millis(50);
            rcfg.timing.rotate_cooldown = Duration::from_millis(50);
        }));

        let cfg = Arc::new(ClientConfig {
            server_addr: srv_addr.to_string(),
            protocol: "tcp".into(),
            multiplex: true,
            mux_pool_size: Some(2),
            client_id: "c-r3-4".into(),
            secret: secret.into(),
            ..Default::default()
        });
        let cli_shutdown = CancellationToken::new();
        let cli_sd = cli_shutdown.clone();
        let cli_task = tokio::spawn(async move { connect_and_run_inner(cfg, cli_sd, None).await });

        // 等待初始附加载体报到完成(attach_count >= 1)
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if attach_count.load(std::sync::atomic::Ordering::Acquire) >= 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("初始附加载体应完成报到");

        // 4) 持续发并发短连接请求(边压流量、边在 ready_channels 维持 2 条预热空闲流跨轮换边界,
        //    确定性触发 open_data_channel drain_idle_cancel FIN 冲刷 + 死流过滤,并经历 >= 2 次 Make-Before-Break 轮换)
        let req_id = Arc::new(AtomicU64::new(1));
        let prewarm_idle = |count: usize,
                            ctrl_tx: mpsc::Sender<(FrameType, Vec<u8>)>,
                            req_id: Arc<AtomicU64>| async move {
            for _ in 0..count {
                let rid = req_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let msg = ServerMessage::CreateDataChannel(CreateDataChannel {
                    request_id: rid,
                    entity: ChannelEntity::Proxy { proxy_id: 501 },
                });
                let _ = ctrl_tx
                    .send((
                        FrameType::CREATE_DATA_CHANNEL,
                        serde_json::to_vec(&msg).unwrap(),
                    ))
                    .await;
            }
        };
        // 先预热 2 条常驻空闲流
        prewarm_idle(2, ctrl_tx.clone(), req_id.clone()).await;
        let send_one_echo =
            |idx: u64,
             ctrl_tx: mpsc::Sender<(FrameType, Vec<u8>)>,
             ready: Arc<tokio::sync::Mutex<std::collections::VecDeque<rh_transport::BoxedIo>>>,
             notify: Arc<tokio::sync::Notify>,
             req_id: Arc<AtomicU64>| async move {
                let fwd_payload = serde_json::to_vec(&StartForward {
                    proxy_id: 501,
                    user_src: format!("127.0.0.1:{}", 12000 + (idx % 1000)),
                    target_host: String::new(),
                    target_port: 0,
                    flags: 0,
                    proxy_proto: Default::default(),
                    proxy_name: "r3-4-echo".into(),
                    xtcp_auth: String::new(),
                })
                .unwrap();

                // 同 R1.2 服务端逻辑:弹出时过滤死流 + START_FORWARD 失败单次重试
                for attempt in 0..2 {
                    let mut ch_opt = None;
                    {
                        let mut q = ready.lock().await;
                        while let Some(c) = q.pop_front() {
                            if !rh_transport::is_mux_stream_dead_or_closed(&c) {
                                ch_opt = Some(c);
                                break;
                            }
                        }
                    }
                    let mut ch = match ch_opt {
                        Some(c) => c,
                        None => {
                            let rid = req_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let msg = ServerMessage::CreateDataChannel(CreateDataChannel {
                                request_id: rid,
                                entity: ChannelEntity::Proxy { proxy_id: 501 },
                            });
                            ctrl_tx
                                .send((
                                    FrameType::CREATE_DATA_CHANNEL,
                                    serde_json::to_vec(&msg).unwrap(),
                                ))
                                .await
                                .unwrap();
                            tokio::time::timeout(Duration::from_secs(2), async {
                                loop {
                                    let notified = notify.notified();
                                    {
                                        let mut q = ready.lock().await;
                                        while let Some(c) = q.pop_front() {
                                            if !rh_transport::is_mux_stream_dead_or_closed(&c) {
                                                return c;
                                            }
                                        }
                                    }
                                    notified.await;
                                }
                            })
                            .await
                            .expect("应获取到健康数据通道")
                        }
                    };
                    if frame::write_frame(&mut ch, FrameType::START_FORWARD, &fwd_payload)
                        .await
                        .is_err()
                    {
                        if attempt == 0 {
                            continue;
                        }
                        return Err(format!("req {idx}: START_FORWARD failed twice"));
                    }
                    let msg = format!("ping-{idx:04}");
                    if ch.write_all(msg.as_bytes()).await.is_err() {
                        return Err(format!("req {idx}: write payload failed"));
                    }
                    let mut resp = vec![0u8; msg.len()];
                    if let Err(e) = ch.read_exact(&mut resp).await {
                        return Err(format!("req {idx}: read echo failed: {e}"));
                    }
                    if resp != msg.as_bytes() {
                        return Err(format!("req {idx}: echo mismatch"));
                    }
                    let _ = ch.shutdown().await;
                    return Ok(());
                }
                Err(format!("req {idx}: exhausted retries"))
            };

        // 并发批次驱动流量直到完成 >= 2 次真实轮换(初始 1 次 + 轮换 >= 2 次 => attach_count >= 3)
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        let mut total_ok = 0usize;
        let mut seq = 0u64;
        while std::time::Instant::now() < deadline {
            let mut batch = Vec::new();
            for _ in 0..4 {
                seq += 1;
                batch.push(tokio::spawn(send_one_echo(
                    seq,
                    ctrl_tx.clone(),
                    ready_channels.clone(),
                    ready_notify.clone(),
                    req_id.clone(),
                )));
            }
            for h in batch {
                h.await.unwrap().expect("轮换期间并发短连接请求必须 0 失败");
                total_ok += 1;
            }
            // 每次批次结束后补 2 条常驻预热空闲流跨越下一次轮换边界,确保触发 drain_idle_cancel FIN 冲刷
            prewarm_idle(2, ctrl_tx.clone(), req_id.clone()).await;
            if attach_count.load(std::sync::atomic::Ordering::Acquire) >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let total_attaches = attach_count.load(std::sync::atomic::Ordering::Acquire);
        assert!(
            total_attaches >= 3,
            "应在持续流量下完成至少 2 次真实 Make-Before-Break 轮换(总报到 >= 3),实际 {total_attaches}"
        );
        assert!(total_ok >= 12);

        // 5) 静置片刻等待旧 Draining 载体完全排空关闭,验证服务端与客户端**两端**存活载体均收敛回 2(0 泄漏)
        let srv_pool = srv_pool_slot.get().expect("srv pool initialized");
        let cli_mux = cli_mux_slot.get().expect("cli mux captured");
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let srv_live = srv_pool.live_carriers().await;
                let cli_live = cli_mux.live_member_ids().await.len();
                if srv_live == 2 && cli_live == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("旧载体排空关闭后客户端与服务端两端存活载体必须均回归 2(0 泄漏)");

        cli_shutdown.cancel();
        srv_shutdown.cancel();
        echo_shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(2), cli_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), srv_task).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), echo_task).await;
    }
}
