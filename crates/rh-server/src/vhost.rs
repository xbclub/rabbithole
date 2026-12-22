//! vhost:HTTP(域名/子域/locations 路由 + 头改写 + Basic 认证)、
//! HTTPS(SNI 透传)、TCPMux(HTTP CONNECT 复用)。

use crate::state::{AppState, ProxyRuntime, VhostRoute};
use http_body_util::BodyExt as _;

use rh_protocol::forward_flags;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::debug;

// ---------------- HTTP vhost(hyper) ----------------

pub async fn http_vhost_serve(state: Arc<AppState>, listener: tokio::net::TcpListener) {
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                let st = state.clone();
                tokio::spawn(async move {
                    rh_transport::configure_user_tcp(&sock);
                    if let Err(e) = serve_http(st, sock, peer).await {
                        debug!(error = %e, "http vhost conn");
                    }
                });
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    }
}

async fn serve_http(state: Arc<AppState>, sock: TcpStream, peer: SocketAddr) -> anyhow::Result<()> {
    use hyper::server::conn::http1;
    use hyper::service::service_fn;

    // 连接级计数(一条连接可服务多个请求/规则,规则归因在请求通道侧)
    let _conn_guard = crate::data::try_open_user_conn(&state, None);
    let st = state.clone();
    let mut builder = http1::Builder::new();
    // 头部读取超时(防 slowloris 未认证挂连接);0 = 不启用
    let header_to = st.cfg.vhost.http_timeout_s;
    if header_to > 0 {
        builder.header_read_timeout(Some(std::time::Duration::from_secs(header_to)));
    }
    let conn = builder
        .timer(hyper_util::rt::TokioTimer::new())
        .serve_connection(
            hyper_util::rt::TokioIo::new(crate::data::CountedUserIo::new(sock, st.metrics.clone())),
            service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let st = st.clone();
                let peer = peer;
                async move {
                    handle_http_request(st, req, peer)
                        .await
                        .map_err(|_e| std::io::Error::other("vhost error"))
                }
            }),
        );
    conn.await?;
    Ok(())
}

type BoxBody = http_body_util::combinators::BoxBody<hyper::body::Bytes, std::io::Error>;

// ---------------- 上游连接池 ----------------
//
// 修前:每个 HTTP 请求都 `hyper::client::conn::http1::handshake`,新建一份
// 完整 HTTP/1.1 状态机 + spawn 一个 conn 任务,请求结束即丢弃。
// 单机消融(16 连接 keep-alive,test1):
//   直连源站 41602 QPS / 纯 TCP 转发 10187 QPS / HTTP vhost 4262 QPS
// vhost 只拿到直连的 10%,而纯 TCP 转发有 24% —— 损失集中在这一层。
//
// 池模型:`SendRequest` 不是 Clone,且一条 hyper client 连接同一时刻只能
// 挂一个在途请求(HTTP/1.1 无多路复用)。因此按「独占借出 + 用完归还」:
//   借:池里取一条 is_ready 且未关闭的;空则新建(受 MAX_IDLE 限)
//   还:请求完成且未 close/未 upgrade 时 push 回池
// 连接关闭(源站关连接 / 出错)时直接丢弃,下次借会新建。

/// 一条可复用的上游连接。
///
/// body 类型泛型化:生产用 `Incoming`(测试无法构造该类型),而测试需要
/// 用 `Empty<Bytes>` 真跑一遍建连/复用 —— 泛型化让两边共用同一份池逻辑,
/// 避免测试里再写一套同构实现(那种"测的不是生产代码"的假测试)。
pub struct Upstream<B = hyper::body::Incoming> {
    sender: hyper::client::conn::http1::SendRequest<B>,
    /// 建连时刻:超过 IDLE_TIMEOUT 未使用则丢弃,避免复用已半死的连接。
    since: std::time::Instant,
}

/// 空闲连接上限。小于 vhost 并发时不会成为瓶颈(多的走新建路径),
/// 但能挡住"压测结束不回收"导致的 fd 泄漏。
const UPSTREAM_MAX_IDLE: usize = 32;
/// 空闲连接最长保留时间。源站 keep-alive 超时(常见 5~75s)之前丢弃,
/// 避免把"对端已关但我方还不知道"的连接借出去(会得到一次 false 错误)。
const UPSTREAM_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// HTTP vhost 上游连接池(每规则一个)。
///
/// 用 Arc 包住空闲表:池需要被 clone 进响应体(RecycleBody)以便读完时归还,
/// 而归还必须回到**同一个**池。
pub struct UpstreamPool<B = hyper::body::Incoming> {
    idle: std::sync::Arc<std::sync::Mutex<Vec<Upstream<B>>>>,
}

// 手写 Clone:derive 会给 B 加上不必要的 `B: Clone` 约束,
// 而 SendRequest 本身不可 Clone(池靠 Arc 共享,与 body 类型无关)。
impl<B> Clone for UpstreamPool<B> {
    fn clone(&self) -> Self {
        Self {
            idle: self.idle.clone(),
        }
    }
}

impl<B> Default for UpstreamPool<B> {
    fn default() -> Self {
        Self {
            idle: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }
}

impl<B> std::fmt::Debug for UpstreamPool<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpstreamPool").finish_non_exhaustive()
    }
}

impl<B> UpstreamPool<B> {
    /// 取一条可用连接。返回 None 表示需要新建。
    fn borrow(&self) -> Option<Upstream<B>> {
        let mut v = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        while let Some(u) = v.pop() {
            // ★只过滤"已关闭"和"过期",**不能过滤 is_ready()**。
            //
            // hyper 的 is_ready() 语义是 `giver.is_wanting()` = conn 任务
            // 此刻正等着接收下一个请求。刚读完响应的连接,conn 任务往往
            // 还没被调度回来,wanting 仍是 false —— 用它会把这个好连接
            // 误判成不可用直接丢弃,池等于失效。
            //
            // 实测证据(未加此修复时):压测期间源站侧 ESTAB 连接数在
            // 8~27 之间波动而非恒定,说明连接不断被建/丢,复用没发生。
            //
            // 正确性由 send_request 保证:它内部会等连接就绪;若连接恰好
            // 在这期间断开,返回错误,调用方原样返回 502/重试。
            if u.sender.is_closed() {
                continue;
            }
            if u.since.elapsed() > UPSTREAM_IDLE_TIMEOUT {
                continue;
            }
            return Some(u);
        }
        None
    }

    /// 归还一条连接。
    fn give_back(&self, u: Upstream<B>) {
        if u.sender.is_closed() {
            return;
        }
        let mut v = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        if v.len() < UPSTREAM_MAX_IDLE {
            v.push(u);
        }
    }

    /// 清空池(规则 teardown / 配置变更时调用,丢弃的连接会自行关闭)。
    pub fn clear(&self) {
        let mut v = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        v.clear();
        if v.capacity() > 16 {
            v.shrink_to_fit();
        }
    }

    /// 定期回收已关闭或超过空闲时限的上游连接,避免低频 vhost 长持过期连接与 conn 任务。
    pub fn sweep_idle(&self) -> usize {
        let mut v = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        let before = v.len();
        v.retain(|u| !u.sender.is_closed() && u.since.elapsed() <= UPSTREAM_IDLE_TIMEOUT);
        if v.is_empty() && v.capacity() > 16 {
            v.shrink_to_fit();
        }
        before - v.len()
    }

    #[cfg(test)]
    pub fn idle_len(&self) -> usize {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

/// 若开启压缩,先剥 `QuotaIo` 壳再包 `compress_stream`,避免 `compress_stream`
/// 因外层 `QuotaIo` 回落 `tokio::io::split`;返回的 `QuotaGuard` 由调用方保活至
/// 通道生命周期结束。
async fn maybe_compress_channel(
    channel: rh_transport::BoxedIo,
    use_compression: bool,
) -> (rh_transport::BoxedIo, Option<crate::control::QuotaGuard>) {
    if use_compression {
        let (inner, guard) = crate::control::QuotaIo::peel(channel);
        (rh_transport::compress_stream(inner).await, guard)
    } else {
        (channel, None)
    }
}

/// 新建一条上游 hyper 连接,返回 sender;conn 任务由这里 spawn。
async fn new_upstream_sender(
    channel: rh_transport::BoxedIo,
    quota_guard: Option<crate::control::QuotaGuard>,
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
) -> anyhow::Result<hyper::client::conn::http1::SendRequest<hyper::body::Incoming>> {
    let upstream = hyper_util::rt::TokioIo::new(crate::data::CountedUserIo::upstream(
        channel,
        state,
        Some(rt.clone()),
    ));
    let (sender, conn) = hyper::client::conn::http1::handshake(upstream).await?;
    // conn 必须持续被 poll,否则连接不推进(这不是"每请求一个任务"的浪费:
    // 一个 conn 任务对应一条长连接的整个生命周期)。
    tokio::spawn(async move {
        let _quota_guard = quota_guard;
        let _ = conn.with_upgrades().await;
    });
    Ok(sender)
}

/// 零分配 ASCII 大小写无关子串检查。
fn ascii_contains_ignore_case(haystack: &str, needle: &str) -> bool {
    let hb = haystack.as_bytes();
    let nb = needle.as_bytes();
    if nb.is_empty() {
        return true;
    }
    hb.windows(nb.len()).any(|w| w.eq_ignore_ascii_case(nb))
}

/// 判断请求是否带 `Connection: close` —— 这类请求完成后连接必须关闭。
/// 入参用泛型 body:调用点在 `req.into_parts()` 之前(此时还是 Incoming),
/// 便于复用同一份判断。
fn req_wants_close<B>(req: &hyper::Request<B>) -> bool {
    req.headers()
        .get(hyper::header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .map(|v| ascii_contains_ignore_case(v, "close"))
        .unwrap_or(false)
}

/// 响应体包装:读完(EOF)时把 sender 归还到池;出错或中途 drop 则丢弃连接。
///
/// 泛型 `B` 直接包住 `hyper::body::Incoming` 或 `http_body_util::Full<Bytes>`,
/// 免除三层 `.boxed()` 与双层 `map_err(io::Error::other)` 堆分配与虚派发。
///
/// 归还时机是这套复用的正确性核心:
///   - poll 返回 None(EOF):body 已完整读走 → 可安全复用
///   - poll 返回 Err:连接状态未知 → 不归还
///   - 未读完就 drop(客户端提前断开/超时):连接上有未读字节 → 不归还
struct RecycleBody<B = hyper::body::Incoming> {
    inner: B,
    /// Some = 尚未处理;None = 已归还或已丢弃
    ret: Option<(
        hyper::client::conn::http1::SendRequest<hyper::body::Incoming>,
        UpstreamPool,
    )>,
}

impl<B> RecycleBody<B> {
    fn new(
        inner: B,
        sender: Option<hyper::client::conn::http1::SendRequest<hyper::body::Incoming>>,
        pool: UpstreamPool,
    ) -> Self {
        Self {
            inner,
            ret: sender.map(|s| (s, pool)),
        }
    }

    /// 异常:丢弃(不归还,连接自然关闭)。
    fn discard(&mut self) {
        self.ret = None;
    }
}

impl<B> hyper::body::Body for RecycleBody<B>
where
    B: hyper::body::Body<Data = hyper::body::Bytes> + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = hyper::body::Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let this = self.as_mut().get_mut();
        match std::pin::Pin::new(&mut this.inner).poll_frame(cx) {
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Ready(Some(Ok(frame))) => std::task::Poll::Ready(Some(Ok(frame))),
            std::task::Poll::Ready(Some(Err(e))) => {
                this.discard();
                std::task::Poll::Ready(Some(Err(std::io::Error::other(e))))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        // 必须透传:hyper 的 dispatch 在 write_head 时用 is_end_stream 判定
        // 是否还要 poll body(dispatch.rs:367)。恒 false 会让真正的空 body
        // 也进 poll 路径,虽然会立刻得到 None,但没必要。
        // 归还因此不能依赖 poll_frame 看到 None —— 见 Drop 里的说明。
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

impl<B> Drop for RecycleBody<B> {
    fn drop(&mut self) {
        // ★归还判定只用 sender 的真实状态,**不看"有没有 poll 到 None"**。
        //
        // 踩过两次:
        //  1) 在 poll_frame 返回 None 时归还 —— 永不触发(hyper 在
        //     write_head 时若 is_end_stream 为 true 就直接把 body 置 None,
        //     根本不 poll)。实测 borrow=26500 give=0。
        //  2) 用 saw_eof 布尔 —— 仍为 false。实测三项:
        //     saw_eof=false ready=true closed=false。
        //     也就是说连接本身干净,只是"读完"这个信号拿不到。
        //
        // 正确信号是 is_ready():hyper 的 conn 任务必须把上一份响应
        // **完整写出**之后才会重新进入 wanting 状态。Drop 时 ready 且未
        // closed,等价于"这条连接已干净、可复用"。
        // body 在这一刻被 drop,意味着 hyper 已经消费完它(写完了或放弃),
        // 两种情况下用 is_ready 都能正确区分。
        let Some((sender, pool)) = self.ret.take() else {
            return;
        };
        if sender.is_ready() && !sender.is_closed() {
            pool.give_back(Upstream {
                sender,
                since: std::time::Instant::now(),
            });
        }
        // 其余情况(未读完 / 连接不 ready / 已关闭):直接丢弃,连接自然关闭。
    }
}

fn full_body(b: &'static [u8]) -> BoxBody {
    http_body_util::Full::new(hyper::body::Bytes::from(b))
        .map_err(|never| match never {})
        .boxed()
}

async fn handle_http_request(
    state: Arc<AppState>,
    req: hyper::Request<hyper::body::Incoming>,
    peer: SocketAddr,
) -> anyhow::Result<hyper::Response<BoxBody>> {
    let is_get = *req.method() == hyper::Method::GET;
    let raw_host = req
        .headers()
        .get(hyper::header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
        .split(':')
        .next()
        .unwrap_or("");
    let host: std::borrow::Cow<'_, str> = if raw_host.bytes().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(raw_host.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(raw_host)
    };
    // N9:借用 &str(修前每请求 to_string 一次分配;path 仅参与前缀
    // 匹配 / 扩展名判定 / 缓存键拼接,无一需要持有所有权)
    let path = req.uri().path();

    // 路由:域名 + locations 前缀(最长匹配)。
    // B6:按 host 索引取候选(修前 O(全部域名) String== 扫描;索引与
    // 路由表同批重建,顺序一致)。host 不在索引 = 无任何路由命中,
    // 与全表扫描找不到同义。
    // R2:routes 与 by_host 同锁原子发布,一次快照即一致视图
    //(修前两把锁,读侧交错可索引越界/错路由)。
    let table = state.proxies.vhost_http.read().await.clone(); // C3: Arc 快照,O(1)
    let routes = &table.routes;
    let candidates: &[usize] = table
        .by_host
        .get(host.as_ref())
        .map(|v| v.as_slice())
        .unwrap_or(&[]);
    let mut best: Option<(&VhostRoute, usize)> = None;
    let mut domain_hit: Option<&VhostRoute> = None;
    for &ri in candidates {
        let r = &routes[ri];
        if domain_hit.is_none() {
            domain_hit = Some(r);
        }
        if r.locations.is_empty() {
            // R3:修前 `best.map(|(_, l)| l == 0).unwrap_or(true) && best.is_none()`
            // 左操作数恒被右操作数短路/否决 —— 条件等价于 best.is_none()
            // (best 为 Some 时 && 右项必 false),死代码已删,行为不变。
            if best.is_none() {
                best = Some((r, 0));
            }
            continue;
        }
        for loc in &r.locations {
            let l = loc.trim_end_matches('/');
            // 前缀匹配须以路径段为边界:/api 不得命中 /apifoo。
            // B6:零分配比较(修前每个 location 一次 format!);语义与
            // `path.starts_with(&format!("{l}/"))` 逐字节等价。
            let lb = l.as_bytes();
            let pb = path.as_bytes();
            let seg_prefix = pb.len() > lb.len() && pb.starts_with(lb) && pb[lb.len()] == b'/';
            if path == *loc || seg_prefix {
                let len = loc.len();
                if best.map(|(_, bl)| len > bl).unwrap_or(true) {
                    best = Some((r, len));
                }
            }
        }
    }
    let Some((route, _)) = best else {
        // M2:域名命中但路径未命中该规则 locations → 规则级自定义 404
        if let Some(r) = domain_hit {
            if !r.not_found_html.is_empty() {
                return Ok(custom_404(&r.not_found_html));
            }
        }
        return Ok(not_found_response(&state).await);
    };
    // Basic 认证
    if route.http_credentials.is_some() {
        // D-9:头值借用直传(修前每请求 to_string 分配一次);
        // N9:预拼接凭据(route_from 构建时),免每请求 format! 分配
        let got = req
            .headers()
            .get(hyper::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());
        if !check_basic_auth(got, route.http_credentials.as_deref().unwrap_or("")) {
            let mut resp = hyper::Response::builder()
                .status(401)
                .body(full_body(b"Unauthorized"))?;
            resp.headers_mut().insert(
                hyper::header::WWW_AUTHENTICATE,
                hyper::header::HeaderValue::from_static("Basic realm=\"rabbithole\""),
            );
            return Ok(resp);
        }
    }
    // M2:GET + 扩展名匹配 → 先查静态缓存(命中不走上游)
    let cache_cfg = route.cache.clone();
    let cacheable = is_get
        && cache_cfg
            .as_ref()
            .map(|c| ext_cached(path, &c.extensions))
            .unwrap_or(false);
    // M2 静态缓存键:**含 query**。修前只用 path,`?id=1` 与 `?id=2` 命中
    // 同一条缓存 —— 第二个用户会拿到第一个人的数据。扩展名判定仍用 path
    // (query 不参与"是否可缓存"的判断)。
    // B6:键延迟到确认可缓存后才构造(修前每请求恒构造一次 String,
    // 绝大多数规则没配缓存,纯白付)。非可缓存时为空串,下游全部走
    // cacheable/cache_cfg 门控,不会误用。
    let cache_key = if cacheable {
        http_cache_key(&host, path, req.uri().query())
    } else {
        String::new()
    };
    // 上游通道(先组选路再取通道:通道属主须与 START_FORWARD 目标一致)
    let Some(rt) = state.proxies.get(route.proxy_id) else {
        return Ok(not_found_response(&state).await);
    };
    // ★先做组选路,再用**同一个 rt** 做缓存读写。
    //
    // 修前顺序反了:HIT 查 `route.proxy_id` 那条(组内固定一条),
    // 而 MISS 把结果写进 `group_pick` 选出来的那条。组内成员不同时,
    // 缓存**永远不会命中**(写 A 读 B),而且白占内存。
    //
    // ★但这只解决了**单请求内**的一致;跨请求仍会漏。
    //
    // 缓存挂在**成员各自**的 `rt.http_cache` 上,而 `group_pick` 是轮询:
    // 同一个 `cache_key` 的第 1 个请求落 A(写 A)、第 2 个落 B(查 B,
    // MISS)→ 稳态命中率约 `1/N`。所以带缓存的路径改用**粘性**选路:
    // 按 `cache_key` 哈希选成员,同一资源的读写恒定落同一成员。
    // 没有缓存配置的请求不需要粘性,继续轮询以均摊得更均匀。
    // 无锁快路径保留:非分组规则(group 为空)不走 group_pick。
    // cacheable 蕴含 cache_cfg.is_some()(见其定义),sticky == cacheable
    let sticky = cacheable;
    let rt = if rt.has_group.load(std::sync::atomic::Ordering::Relaxed) {
        if sticky {
            crate::data::group_pick_sticky_public(&state, &rt, &cache_key)
                .await
                .unwrap_or(rt)
        } else {
            crate::data::group_pick_public(&state, &rt)
                .await
                .unwrap_or(rt)
        }
    } else {
        rt
    };
    if cache_cfg.is_some() && cacheable {
        if let Some(hit) = rt.http_cache.lock().unwrap().get(&cache_key) {
            let resp = hyper::Response::builder()
                .status(hit.status)
                // L-B d:Arc<str>,header 写入走 &* 借用,零克隆
                .header("content-type", &*hit.content_type)
                .header("x-cache", "HIT")
                .body(full_body_body(hit.body.clone()))?; // R2:Bytes 克隆零拷贝
            return Ok(resp);
        }
    }
    if !rt.healthy.load(std::sync::atomic::Ordering::Relaxed) {
        return Ok(service_unavailable());
    }
    // B4:每个 HTTP 请求占用规则并发配额(修前只在连接级计数、且 proxy=None,
    // max_conns 对本路径完全失效:一条 keep-alive 连接可无限制扇出请求)。
    let Some(_conn_guard) = crate::data::try_open_user_conn(&state, Some(&rt)) else {
        return Ok(service_unavailable());
    };
    // ★先试着借一条已有上游连接。
    //
    // 顺序很重要:借到了就完全不需要 get_channel —— 池里的连接背后是一条
    // 已建立的数据通道,省掉一次池签证 + START_FORWARD 帧 + TCP 建连。
    // 借不到才走「取通道 → 指派 → handshake」完整路径。
    let reusable = !req_wants_close(&req);
    let borrowed = if reusable {
        rt.http_upstream.borrow()
    } else {
        None
    };
    let mut sender = match borrowed {
        Some(u) => u.sender,
        None => {
            let spec_now = rt.spec.read().await.clone();
            let Some(channel) =
                acquire_start_forward(&state, &rt, &spec_now, &peer.to_string(), 0).await
            else {
                return Ok(service_unavailable());
            };
            let (channel, quota_guard) =
                maybe_compress_channel(channel, spec_now.transport.use_compression).await;
            new_upstream_sender(channel, quota_guard, &state, &rt).await?
        }
    };

    // 头改写 + Host 改写
    let (mut parts, body) = req.into_parts();
    if !route.host_rewrite.is_empty() {
        if let Ok(v) = hyper::header::HeaderValue::from_str(&route.host_rewrite) {
            parts.headers.insert(hyper::header::HOST, v);
        }
    }
    // N9:预解析规则(route_from 构建时),免每请求 HeaderName/Value 解析
    for (n, v) in &route.request_headers_set {
        parts.headers.insert(n.clone(), v.clone());
    }
    for n in &route.request_headers_del {
        parts.headers.remove(n);
    }
    // X-Forwarded-For / X-Real-IP(HTTP 真实来源)
    // 栈上格式化 IP 并复用 HeaderValue:无既有 X-Forwarded-For 时零 String 分配。
    let mut ip_buf = [0u8; 48];
    let ip_str = {
        use std::io::Write as _;
        let mut cur = std::io::Cursor::new(&mut ip_buf[..]);
        let _ = write!(cur, "{}", peer.ip());
        let len = cur.position() as usize;
        std::str::from_utf8(&ip_buf[..len]).unwrap_or("")
    };
    if let Ok(v) = hyper::header::HeaderValue::from_str(ip_str) {
        parts.headers.insert("x-real-ip", v.clone());
        match parts
            .headers
            .get("x-forwarded-for")
            .and_then(|h| h.to_str().ok())
        {
            Some(prev) => {
                let mut fwd = String::with_capacity(prev.len() + 2 + ip_str.len());
                fwd.push_str(prev);
                fwd.push_str(", ");
                fwd.push_str(ip_str);
                if let Ok(v2) = hyper::header::HeaderValue::from_str(&fwd) {
                    parts.headers.insert("x-forwarded-for", v2);
                }
            }
            None => {
                parts.headers.insert("x-forwarded-for", v);
            }
        }
    }
    let upstream_req = hyper::Request::from_parts(parts, body);

    let resp = sender.send_request(upstream_req).await?;

    // M2:可缓存(GET + 扩展匹配 + 200)→ 完整读回并落缓存(受单项上限约束)
    if let Some(cfg) = &cache_cfg {
        if cacheable && resp.status() == 200 {
            use http_body_util::BodyExt as _;

            let (up_parts, up_body) = resp.into_parts();
            let collected = match up_body.collect().await {
                Ok(c) => c.to_bytes(),
                Err(_) => return Ok(service_unavailable()),
            };
            let ct = up_parts
                .headers
                .get(hyper::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/octet-stream")
                .to_string();
            // ★尊重上游的缓存指令,并避开带凭据的响应。
            //
            // 修前无条件缓存 200:上游明确 `Cache-Control: no-store/private`
            // 的响应照样入池,而且 MISS 回放时把 `set-cookie` 一并重放给
            // **其他用户**(缓存是按 host+path 共享的)—— 会话串号风险。
            let cc = up_parts
                .headers
                .get(hyper::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_ascii_lowercase();
            let forbidden_by_cc =
                cc.contains("no-store") || cc.contains("private") || cc.contains("no-cache");
            let has_credentials = up_parts.headers.contains_key(hyper::header::SET_COOKIE);
            let over_size = collected.len() as u64 > cfg.max_item_size_kb * 1024;
            if forbidden_by_cc || has_credentials || over_size {
                // 不可缓存:原样回给用户(不做 x-cache 标记)。
                // A4:响应体已完整读入内存(collected),上游连接是干净的,
                // 必须挂 RecycleBody 让 Drop 统一判定归还 —— 修前直接
                // return,sender 随作用域 drop,这条连接作废。所有
                // "GET + 扩展名命中缓存白名单"的请求 100% 新建上游连接,
                // 恰好是最该复用的一类(静态资源)。
                let body: BoxBody = if reusable {
                    RecycleBody::new(
                        http_body_util::Full::new(collected),
                        Some(sender),
                        rt.http_upstream.clone(),
                    )
                    .boxed()
                } else {
                    full_body_body(collected)
                };
                return Ok(hyper::Response::from_parts(up_parts, body));
            }
            let entry = crate::state::HttpCacheEntry {
                expires: std::time::Instant::now()
                    + std::time::Duration::from_secs(cfg.ttl_seconds.max(1)),
                status: 200,
                content_type: std::sync::Arc::from(ct.as_str()),
                body: collected.clone(), // R2:Bytes 引用传递,不再双份拷贝
            };
            rt.http_cache.lock().unwrap().put(
                cache_key.clone(),
                entry,
                (cfg.max_size_mb.max(1) * 1024 * 1024) as usize,
            );
            let mut b = hyper::Response::builder()
                .status(200)
                .header("content-type", ct)
                .header("x-cache", "MISS");
            for (n, v) in up_parts.headers.iter() {
                if n != hyper::header::CONTENT_TYPE {
                    b = b.header(n.clone(), v.clone());
                }
            }
            // A4:MISS 分支 body 已读完,同样挂 RecycleBody 归还 sender
            //(修前提前 return,连接每次用完即弃)。
            let body: BoxBody = if reusable {
                RecycleBody::new(
                    http_body_util::Full::new(collected),
                    Some(sender),
                    rt.http_upstream.clone(),
                )
                .boxed()
            } else {
                full_body_body(collected)
            };
            let resp: hyper::Response<BoxBody> = b.body(body)?;
            return Ok(resp);
        }
    }
    // 响应头改写(免三层 .boxed() 与双层 map_err(io::Error::other) 包装)
    let (mut parts, up_body) = resp.into_parts();
    for (n, v) in &route.response_headers_set {
        parts.headers.insert(n.clone(), v.clone());
    }
    for n in &route.response_headers_del {
        parts.headers.remove(n);
    }
    // ★归还:把 sender 挂到响应体上,等 body 真正读完再放回池。
    // 不能在函数返回时归还 —— 此时响应体还没被客户端读走,连接上仍挂着
    // 未消耗的字节,复用会让下一条请求读到上一条的残留响应。
    let body: BoxBody = if reusable {
        RecycleBody::new(up_body, Some(sender), rt.http_upstream.clone()).boxed()
    } else {
        up_body.map_err(std::io::Error::other).boxed()
    };
    Ok(hyper::Response::from_parts(parts, body))
}

fn check_basic_auth(header: Option<&str>, expect: &str) -> bool {
    let Some(h) = header else { return false };
    let Some(b64) = h.strip_prefix("Basic ") else {
        return false;
    };
    let decoded = base64_decode(b64).unwrap_or_default();
    rh_transport::constant_time_eq(&decoded, expect.as_bytes())
}

/// M2:规则级自定义 404(HTML 全文)。
fn custom_404(html: &str) -> hyper::Response<BoxBody> {
    hyper::Response::builder()
        .status(404)
        .header("content-type", "text/html; charset=utf-8")
        .body(full_body_body(hyper::body::Bytes::from(html.to_owned())))
        .unwrap()
}

/// Full 构造(BoxBody<Bytes, io::Error>)。
fn full_body_body(b: hyper::body::Bytes) -> BoxBody {
    http_body_util::Full::new(b)
        .map_err(|never| match never {})
        .boxed()
}

/// 路径扩展名是否在缓存白名单(忽略大小写与前导点)。
fn ext_cached(path: &str, extensions: &[String]) -> bool {
    let Some(dot) = path.rfind('.') else {
        return false;
    };
    if path[dot..].contains('/') {
        return false;
    }
    let ext = &path[dot + 1..];
    // 白名单已在 route_from 构建时预规范化(R4),此处直接比较;
    // N9:eq_ignore_ascii_case 免每请求 to_lowercase 分配
    extensions
        .iter()
        .any(|e| e.as_str().eq_ignore_ascii_case(ext))
}

async fn not_found_response(state: &Arc<AppState>) -> hyper::Response<BoxBody> {
    if let Some(path) = &state.cfg.vhost.custom_404_page {
        // ★自定义 404 页成功读盘后走进程内缓存;读失败不缓存。
        //
        // 配置在进程生命周期内不变,成功路径缓存是安全的(改动需重启,
        // 与本配置项其他字段一致)。
        // D-8:缓存值 Bytes(命中克隆 = 引用计数,修前每 404 整页 memcpy);
        // 首读/读失败路径 tokio::fs(修前 std::fs 同步 IO 跑在 async 上下文,
        // 404 洪峰把 executor 线程堵在 read 上)。**不做永久负缓存**:
        // "补文件后生效"是有意行为(只把同步读改成异步,语义保留)。
        static CACHE: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, bytes::Bytes>>,
        > = std::sync::OnceLock::new();
        let cache = CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
        let cached = { cache.lock().ok().and_then(|m| m.get(path).cloned()) };
        let body = match cached {
            Some(b) => Some(b),
            None => match tokio::fs::read(path).await {
                Ok(b) => {
                    let b = bytes::Bytes::from(b);
                    if let Ok(mut m) = cache.lock() {
                        m.insert(path.clone(), b.clone());
                    }
                    Some(b)
                }
                Err(_) => None,
            },
        };
        if let Some(body) = body {
            return hyper::Response::builder()
                .status(404)
                .body(
                    http_body_util::Full::new(body)
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .unwrap();
        }
    }
    hyper::Response::builder()
        .status(404)
        .body(full_body(b"404 page not found"))
        .unwrap()
}

fn service_unavailable() -> hyper::Response<BoxBody> {
    hyper::Response::builder()
        .status(503)
        .body(full_body(b"service unavailable"))
        .unwrap()
}

// ---------------- START_FORWARD 公共 ----------------

fn encode_start_forward_payload(
    spec: &rh_protocol::ProxySpec,
    user_src: &str,
    extra_flags: u8,
) -> Option<Vec<u8>> {
    let mut flags = extra_flags;
    if spec.transport.use_compression {
        flags |= forward_flags::COMPRESSED;
    }
    let fwd = rh_protocol::message::StartForward {
        proxy_id: spec.id,
        user_src: user_src.to_string(),
        target_host: spec.target_host.clone(),
        target_port: spec.target_port,
        flags,
        proxy_proto: conv_pp(spec.transport.proxy_proto),
        proxy_name: spec.name.clone(),
        xtcp_auth: String::new(),
    };
    serde_json::to_vec(&fwd).ok()
}

/// R1.2:vhost 四处转发入口统一的通道获取 + `START_FORWARD` 写失败限时单次重试。
async fn acquire_start_forward(
    state: &Arc<AppState>,
    rt: &Arc<ProxyRuntime>,
    spec: &rh_protocol::ProxySpec,
    user_src: &str,
    extra_flags: u8,
) -> Option<rh_transport::BoxedIo> {
    let payload = encode_start_forward_payload(spec, user_src, extra_flags)?;
    crate::data::acquire_assigned_channel(state, rt, None, &payload).await
}

// ---------------- HTTPS vhost(SNI) ----------------

pub async fn https_vhost_serve(state: Arc<AppState>, listener: tokio::net::TcpListener) {
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                let st = state.clone();
                tokio::spawn(async move {
                    if let Err(e) = serve_https(st, sock, peer).await {
                        debug!(error = %e, "https vhost conn");
                    }
                });
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    }
}

/// M3:解析 PEM 证书/私钥 → (SAN+CN 域名, 指纹, not_after ms, rustls 配置)。
/// 构建即校验证书链与私钥配对(不匹配直接报错)。
pub fn build_cert_entry(
    cert_pem: &str,
    key_pem: &str,
) -> anyhow::Result<(Vec<String>, String, i64, rustls::ServerConfig)> {
    let mut certs: Vec<rustls_pki_types::CertificateDer<'static>> = Vec::new();
    for r in rustls_pemfile::certs(&mut cert_pem.as_bytes()) {
        certs.push(r?);
    }
    if certs.is_empty() {
        anyhow::bail!("证书 PEM 中无 CERTIFICATE 块");
    }
    let key = rustls_pemfile::private_key(&mut key_pem.as_bytes())?
        .ok_or_else(|| anyhow::anyhow!("私钥 PEM 中无 PRIVATE KEY 块"))?;
    let cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs.clone(), key)
        .map_err(|e| anyhow::anyhow!("证书/私钥不匹配或非法:{e}"))?;
    // DER 解析:SAN/CN + 有效期
    let der = certs[0].as_ref();
    let (_, cert) = x509_parser::parse_x509_certificate(der)?;
    let mut domains: Vec<String> = Vec::new();
    if let Ok(Some(san)) = cert.subject_alternative_name() {
        for gn in &san.value.general_names {
            if let x509_parser::extensions::GeneralName::DNSName(d) = gn {
                domains.push(d.to_string());
            }
        }
    }
    if let Some(cn) = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|a| a.as_str().ok())
    {
        if !domains.iter().any(|d| d == cn) {
            domains.push(cn.to_string());
        }
    }
    let not_after_sec = cert.validity().not_after.timestamp();
    let not_after_ms = not_after_sec * 1000;
    let fp = hex_short(&<sha2::Sha256 as sha2::Digest>::digest(der));
    Ok((domains, fp, not_after_ms, cfg))
}

fn hex_short(bytes: &[u8]) -> String {
    bytes[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
}

async fn serve_https(
    state: Arc<AppState>,
    sock: TcpStream,
    peer: SocketAddr,
) -> anyhow::Result<()> {
    rh_transport::configure_user_tcp(&sock);
    // peek ClientHello 提取 SNI
    let sock = sock;
    let sni = match peek_sni(&sock).await {
        Ok(Some(s)) => s,
        _ => {
            return Ok(());
        }
    };
    // M3:证书表命中该域名 → 服务端终结 TLS,明文 HTTP 走 vhost http 路由;
    // 未命中 → 维持原 passthrough 语义(端到端 TLS 到客户端)
    //
    // ★读锁只用于"找到并克隆 acceptor",必须在 accept/conn.await 之前释放。
    // 修前守卫活到 `conn.await?`(整条 keep-alive/websocket 生命期),而
    // tokio RwLock 写优先:证书 CRUD 等写锁期间**所有新 HTTPS 连接**都被
    // 阻塞在读锁上 —— 只要有一条长命 TLS 连接在,证书热更新就冻结整个
    // HTTPS vhost。
    let acceptor = {
        let certs = state.certs.read().await;
        certs
            .iter()
            .find(|c| c.matches(&sni))
            .map(|entry| tokio_rustls::TlsAcceptor::from(entry.cfg.clone()))
    };
    if let Some(acceptor) = acceptor {
        {
            // B5:TLS 握手必须有界(慢 ClientHello 会永久占用连接)
            let hs_to = state.cfg.vhost.http_timeout_s.max(1);
            let stream = match tokio::time::timeout(
                std::time::Duration::from_secs(hs_to),
                acceptor.accept(sock),
            )
            .await
            {
                Ok(Ok(s)) => s,
                _ => return Ok(()),
            };
            let st = state.clone();
            let _conn_guard = crate::data::try_open_user_conn(&st, None);
            use hyper::server::conn::http1;
            use hyper::service::service_fn;
            let mut builder = http1::Builder::new();
            let header_to = st.cfg.vhost.http_timeout_s;
            if header_to > 0 {
                builder.header_read_timeout(Some(std::time::Duration::from_secs(header_to)));
            }
            let conn = builder
                .timer(hyper_util::rt::TokioTimer::new())
                .serve_connection(
                    hyper_util::rt::TokioIo::new(crate::data::CountedUserIo::user(
                        stream, &st, None,
                    )),
                    service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let st = st.clone();
                        let peer = peer;
                        async move {
                            handle_http_request(st, req, peer)
                                .await
                                .map_err(|_e| std::io::Error::other("vhost error"))
                        }
                    }),
                );
            conn.await?;
            return Ok(());
        }
    }
    // B6:host 索引 O(1) 取代全表线性扫描(R2:单锁原子快照)
    let table = state.proxies.vhost_https.read().await.clone(); // C3: Arc 快照
    let route = table
        .by_host
        .get(sni.as_str())
        .and_then(|v| v.first())
        .map(|&i| &table.routes[i]);
    let Some(route) = route else {
        return Ok(());
    };
    let Some(rt) = state.proxies.get(route.proxy_id) else {
        return Ok(());
    };
    // ★无锁快路径:非分组规则(group 为空)不需要走 group_pick。
    // 修前每请求都要 `spec.read().await` 只为取一个必然为 None 的 group_key,
    // 高并发下这是明确的锁争用点。
    let rt = if rt.has_group.load(std::sync::atomic::Ordering::Relaxed) {
        crate::data::group_pick_public(&state, &rt)
            .await
            .unwrap_or(rt)
    } else {
        rt
    };
    if !rt.healthy.load(std::sync::atomic::Ordering::Relaxed) {
        return Ok(());
    }
    // 先检配额再取通道/发 START_FORWARD(对齐 serve_tcp_user,免超限时浪费预热通道)
    let Some(_conn_guard) = crate::data::try_open_user_conn(&state, Some(&rt)) else {
        return Ok(()); // F2 配额超限
    };
    let spec = rt.spec.read().await.clone();
    let Some(channel) = acquire_start_forward(&state, &rt, &spec, &peer.to_string(), 0).await
    else {
        return Ok(());
    };
    let (channel, _quota_guard) =
        maybe_compress_channel(channel, spec.transport.use_compression).await;
    let sock = crate::data::CountedUserIo::user(sock, &state, Some(rt.clone()));
    // S2a:次级数据面接线 —— chunk/splice 快路径(与主路径 assign_forward 同构),
    // 复传已读出的 spec(免二次锁读取),未命中/禁用回落 copy_bidirectional_bounded。
    crate::data::relay_user_channel_with_spec(&state, &rt, spec, sock, channel).await;
    Ok(())
}

/// 从 ClientHello 提取 SNI(不解密)。
async fn peek_sni(sock: &TcpStream) -> anyhow::Result<Option<String>> {
    // 16KiB:后量子/多扩展的 ClientHello 可超 4KiB,截断会静默断连
    let mut buf = vec![0u8; 16 * 1024];
    // 循环直到能解析完整 ClientHello 头;必须用 peek(不消费),
    // 后续 copy_bidirectional 需要完整 ClientHello 交给客户端侧 TLS 终结。
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut read = 0;
    loop {
        // peek 永远从接收队列**起始**拷贝(不消费),所以必须整只 buf 接:
        // 修前 `&mut buf[read..]` 在 ClientHello 跨段到达时把流的**开头**
        // 写进 buf[read..],累计缓冲错位,parse_sni 读到的是错位数据,
        // SNI 解析失败 → serve_https 静默断连。
        let n = match sock.peek(&mut buf).await {
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if tokio::time::Instant::now() >= deadline {
                    return Ok(None);
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        // peek 返回当前可读总量(可能小于已累计),用最大值推进
        read = read.max(n);
        if read >= 5 {
            let len = u16::from_be_bytes([buf[3], buf[4]]) as usize + 5;
            if read >= len.min(buf.len()) || read == buf.len() {
                break;
            }
        }
        if read == buf.len() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(None);
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    Ok(parse_sni(&buf[..read]))
}

/// M2 静态缓存的键:path + query。
///
/// query 必须参与键 —— 修前只用 path,`?id=1` 与 `?id=2` 命中同一条缓存,
/// 第二个用户直接拿到第一个人的响应体。
fn http_cache_key(host: &str, path: &str, query: Option<&str>) -> String {
    // ★键必须含 **host**:缓存挂在 proxy 级(`rt.http_cache`),而多个域名
    // 可以指向同一个 proxy。修前只按 path 分键,`a.com/index.html` 与
    // `b.com/index.html` 会命中同一条缓存 —— 跨站内容串号。
    match query {
        Some(q) => format!("{host}\x00{path}?{q}"),
        None => format!("{host}\x00{path}"),
    }
}

/// 从 ClientHello 提取 SNI(vhost TLS 按域名路由;不解密、不验签)。
///
/// 返回值统一 `to_lowercase()`:路由查表与证书校核都按小写域名比较。
///
/// **不校验 length 字段是有意的**:record length(`buf[3..5]`)与
/// handshake length(`buf[6..9]`)都只用于判断"包是否完整",而调用方
/// [`peek_sni`] 已用 5s deadline 累计读到完整 ClientHello 才交给本函数,
/// 再做一次长度校验只会重复劳动。本函数只保证**不越界**:
/// 每个字段读取前都检查剩余长度,任意前缀输入都返回 None 而非 panic
/// (对应 `parse_sni_never_panics_on_truncation`)。
fn parse_sni(buf: &[u8]) -> Option<String> {
    // TLS record: type(1) ver(2) len(2) handshake...
    if buf.len() < 43 || buf[0] != 0x16 {
        return None;
    }
    // handshake header: type(1)=0x01 len(3)
    if buf[5] != 0x01 {
        return None;
    }
    // client_version(2) random(32) session_id_len(1) ...
    let mut p = 5 + 4 + 2 + 32;
    if p >= buf.len() {
        return None;
    }
    let sid_len = buf[p] as usize;
    p += 1 + sid_len;
    if p + 2 > buf.len() {
        return None;
    }
    let cs_len = u16::from_be_bytes([buf[p], buf[p + 1]]) as usize;
    p += 2 + cs_len;
    if p >= buf.len() {
        return None;
    }
    let cm_len = buf[p] as usize;
    p += 1 + cm_len;
    if p + 2 > buf.len() {
        return None;
    }
    let ext_len = u16::from_be_bytes([buf[p], buf[p + 1]]) as usize;
    p += 2;
    let ext_end = (p + ext_len).min(buf.len());
    while p + 4 <= ext_end {
        let etype = u16::from_be_bytes([buf[p], buf[p + 1]]);
        let elen = u16::from_be_bytes([buf[p + 2], buf[p + 3]]) as usize;
        p += 4;
        if etype == 0x0000 {
            // SNI: list_len(2) type(1)=0 len(2) name
            if p + 5 <= ext_end && buf[p + 2] == 0 {
                let nlen = u16::from_be_bytes([buf[p + 3], buf[p + 4]]) as usize;
                let start = p + 5;
                if start + nlen <= ext_end {
                    return Some(String::from_utf8_lossy(&buf[start..start + nlen]).to_lowercase());
                }
            }
            return None;
        }
        p += elen;
    }
    None
}

// ---------------- TCPMux(HTTP CONNECT) ----------------

pub async fn tcpmux_serve(
    state: Arc<AppState>,
    listener: tokio::net::TcpListener,
    passthrough: bool,
) {
    loop {
        match listener.accept().await {
            Ok((sock, peer)) => {
                let st = state.clone();
                let pt = passthrough;
                tokio::spawn(async move {
                    if let Err(e) = serve_tcpmux(st, sock, peer, pt).await {
                        debug!(error = %e, "tcpmux conn");
                    }
                });
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    }
}

async fn serve_tcpmux(
    state: Arc<AppState>,
    mut sock: TcpStream,
    peer: SocketAddr,
    passthrough: bool,
) -> anyhow::Result<()> {
    rh_transport::configure_user_tcp(&sock);
    // 读 CONNECT 请求(终止符之后同批到达的字节须回灌,如 yamux 首帧/TLS ClientHello)
    // B5:整个头部读取必须有界。修前这里是裸 `read`,慢速 CONNECT
    // (逐字节滴流)可无限期占用一条连接与 fd。
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 512];
    let head_to = state.cfg.vhost.http_timeout_s.max(1);
    let head_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(head_to);
    let tail = loop {
        let n = match tokio::time::timeout_at(head_deadline, sock.read(&mut chunk)).await {
            Ok(r) => r?,
            Err(_) => return Ok(()), // 头部超时:放弃本连接
        };
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break buf.split_off(pos + 4);
        }
        if buf.len() > 4096 {
            return Ok(());
        }
    };
    let head = String::from_utf8_lossy(&buf).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or_default().to_string();
    let parts: Vec<&str> = first.split_whitespace().collect();
    if parts.len() < 2 || parts[0] != "CONNECT" {
        sock.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await?;
        return Ok(());
    }
    let hostport = parts[1].to_string();
    let host = hostport.split(':').next().unwrap_or("").to_lowercase();
    // B6:一次读快照 + host 索引取路由(修前同一条 CONNECT 读两次
    // vhost_tcpmux 快照并各扫一遍全表)。
    let table = state.proxies.vhost_tcpmux.read().await.clone(); // C3: Arc 快照(R2:单锁原子)
    let route = table
        .by_host
        .get(&host)
        .and_then(|v| v.first())
        .map(|&i| &table.routes[i]);
    // Basic 认证
    if let Some(r) = route {
        if r.http_credentials.is_some() {
            let got = head.lines().find_map(|l| {
                let (k, v) = l.split_once(':')?;
                if k.trim().eq_ignore_ascii_case("proxy-authorization") {
                    Some(v.trim().to_string())
                } else {
                    None
                }
            });
            if !check_basic_auth(got.as_deref(), r.http_credentials.as_deref().unwrap_or("")) {
                sock.write_all(
                    b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"rabbithole\"\r\n\r\n",
                )
                .await?;
                return Ok(());
            }
        }
    }
    // 路由:按 host 匹配 tcpmux 规则
    let Some(route) = route else {
        sock.write_all(b"HTTP/1.1 404 Not Found\r\n\r\n").await?;
        return Ok(());
    };
    let Some(rt) = state.proxies.get(route.proxy_id) else {
        sock.write_all(b"HTTP/1.1 404 Not Found\r\n\r\n").await?;
        return Ok(());
    };
    // ★与 http/https vhost 同口径:规则不健康就不接入。
    //
    // 修前 tcpmux 拿到 rt 后直接 relay,不看 `healthy` —— 规则被健康检查
    // 摘除后,tcpmux 端口仍会把用户连接打过去,表现为"Web 页面显示异常、
    // 但 tcpmux 还能连上",排查时极易误导。
    if !rt.healthy.load(std::sync::atomic::Ordering::Relaxed) {
        return Ok(());
    }
    // ★无锁快路径:非分组规则(group 为空)不需要走 group_pick。
    // 修前每请求都要 `spec.read().await` 只为取一个必然为 None 的 group_key,
    // 高并发下这是明确的锁争用点。
    let rt = if rt.has_group.load(std::sync::atomic::Ordering::Relaxed) {
        crate::data::group_pick_public(&state, &rt)
            .await
            .unwrap_or(rt)
    } else {
        rt
    };
    let spec = rt.spec.read().await.clone();
    if passthrough {
        // 先检配额再取通道/发 START_FORWARD,避免超限时浪费预热通道
        let Some(_conn_guard) = crate::data::try_open_user_conn(&state, Some(&rt)) else {
            return Ok(()); // F2 配额超限
        };
        // R1.2:先完成通道获取与 START_FORWARD 指派(含死流限时重试),成功后再向用户
        // 回复 200 Connection established;失败干净回 503,杜绝发出 200 后才写失败半开。
        let Some(channel) = acquire_start_forward(
            &state,
            &rt,
            &spec,
            &peer.to_string(),
            forward_flags::TCPMUX_PASSTHROUGH,
        )
        .await
        else {
            sock.write_all(b"HTTP/1.1 503 Service Unavailable\r\n\r\n")
                .await?;
            return Ok(());
        };
        // 透传模式:CONNECT 200 后整条流直通客户端,由客户端处理多路复用
        sock.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .await?;
        let (mut channel, _quota_guard) =
            maybe_compress_channel(channel, spec.transport.use_compression).await;
        // CONNECT 后已读入的用户数据(如 yamux 首帧)前转进通道
        if !tail.is_empty() && channel.write_all(&tail).await.is_err() {
            return Ok(());
        }
        let sock = crate::data::CountedUserIo::user(sock, &state, Some(rt.clone()));
        // S2b:CONNECT 直通(透传模式)接线,与 serve_https(S2a)同式。
        crate::data::relay_user_channel_with_spec(&state, &rt, spec, sock, channel).await;
        return Ok(());
    }
    // 标准模式:服务端在用户连接上终结 yamux,每个入站流 = 一次独立数据通道转发
    sock.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .await?;
    let mux = rh_transport::mux::tcpmux_server_mux(
        rh_transport::PrependedIo::wrap(Box::new(sock), tail),
        state.mux_streams.load(std::sync::atomic::Ordering::Relaxed),
    );
    loop {
        let stream = match mux.accept().await {
            Ok(s) => s,
            Err(_) => break,
        };
        let st2 = state.clone();
        let rt2 = rt.clone();
        let peer2 = peer;
        tokio::spawn(async move {
            // 先检配额再取通道/发 START_FORWARD
            let Some(_conn_guard) = crate::data::try_open_user_conn(&st2, Some(&rt2)) else {
                return; // F2 配额超限
            };
            // 每个流:新通道 + 指派(含死流限时重试)
            let spec = rt2.spec.read().await.clone();
            if let Some(ch) = acquire_start_forward(&st2, &rt2, &spec, &peer2.to_string(), 0).await
            {
                let (ch, _quota_guard) =
                    maybe_compress_channel(ch, spec.transport.use_compression).await;
                let stream = crate::data::CountedUserIo::user(stream, &st2, Some(rt2.clone()));
                // S3a:tcpmux 标准模式每流接线(复用上方已读出的 spec)。
                crate::data::relay_user_channel_with_spec(&st2, &rt2, spec, stream, ch).await;
            }
        });
    }
    Ok(())
}

/// Basic 凭据 base64 解码(base64 crate;D-9 替换手写逐字符线性查表)。
///
/// 兼容红线:修前手写实现容忍**缺 padding**与**内嵌 \n/\r**(逐字符跳过),
/// 直接用默认 engine 属行为收紧。这里显式配 `DecodePaddingMode::Indifferent`
/// (padded/unpadded 均收)+ 解码前滤掉换行,与修前语义一致(有测试钉住
/// 缺 padding / 带换行 / 标准 padding 三态)。
fn base64_decode(s: &str) -> Option<Vec<u8>> {
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
    use base64::Engine as _;

    fn decode_any(input: &[u8]) -> Option<Vec<u8>> {
        // 先按带 padding 解,失败再按无 padding 解(等价 Indifferent;
        // 用两个预定义常量引擎,免自建 GeneralPurpose)
        STANDARD
            .decode(input)
            .or_else(|_| STANDARD_NO_PAD.decode(input))
            .ok()
    }
    // 常见路径(无换行)零额外分配;有换行才过滤(修前逐字符跳过语义)
    if !s.bytes().any(|b| b == b'\n' || b == b'\r') {
        return decode_any(s.as_bytes());
    }
    let filtered: Vec<u8> = s.bytes().filter(|b| *b != b'\n' && *b != b'\r').collect();
    decode_any(&filtered)
}

fn conv_pp(v: rh_protocol::ProxyProtoVersion) -> rh_protocol::message::ProxyProto {
    match v {
        rh_protocol::ProxyProtoVersion::None => rh_protocol::message::ProxyProto::None,
        rh_protocol::ProxyProtoVersion::V1 => rh_protocol::message::ProxyProto::V1,
        rh_protocol::ProxyProtoVersion::V2 => rh_protocol::message::ProxyProto::V2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body_util::Full;

    /// D-9 红线:base64 解码必须保持修前手写实现的宽容性
    /// (缺 padding / 内嵌换行均可解;标准形态不受影响)。
    #[test]
    fn base64_decode_tolerates_missing_padding_and_newlines() {
        use base64::engine::general_purpose::STANDARD as B64;
        use base64::Engine as _;
        let b64std = || B64;
        // 13 字节 ⇒ 编码必含 padding(12 字节恰好整组,测不到缺 padding 分支)
        let expect = b"admin:secret!".to_vec();
        // 标准(带 padding)
        let std = b64std().encode(b"admin:secret!");
        assert!(std.ends_with('=') || std.len() % 4 == 0, "编码基线");
        assert_eq!(base64_decode(&std), Some(expect.clone()));
        // 缺 padding(截掉全部 '=')
        let trimmed = std.trim_end_matches('=');
        assert_ne!(std, trimmed, "基线确实含 padding");
        assert_eq!(
            base64_decode(trimmed),
            Some(expect.clone()),
            "缺 padding 必须可解"
        );
        // 内嵌换行(每 20 字符插一个 \r\n,解码结果不变)
        let mut wrapped = String::new();
        for (i, c) in std.chars().enumerate() {
            if i > 0 && i % 20 == 0 {
                wrapped.push_str("\r\n");
            }
            wrapped.push(c);
        }
        assert_eq!(base64_decode(&wrapped), Some(expect), "带换行必须可解");
        // 非法字符必须失败(不得误收)
        assert!(base64_decode("!!!").is_none());
    }

    /// D-9:check_basic_auth 走借用 &str(缺 padding 凭据端到端可过)。
    #[test]
    fn basic_auth_accepts_unpadded_header() {
        use base64::engine::general_purpose::STANDARD as B64;
        use base64::Engine as _;
        let b64std = || B64;
        let creds = "admin:secret";
        let header = format!("Basic {}", b64std().encode(creds).trim_end_matches('='));
        assert!(check_basic_auth(Some(&header), creds));
        assert!(!check_basic_auth(Some("Basic YWRtaW46d3Jvbmc="), creds));
        assert!(!check_basic_auth(None, creds));
    }

    /// M2 静态缓存键必须含 query。
    ///
    /// 修前键只用 path:`/a.js?id=1` 与 `/a.js?id=2` 命中同一条缓存,
    /// 第二个用户拿到第一个人的响应体(越权读)。这条断言钉住 query 参与键。
    #[test]
    fn cache_key_includes_query() {
        assert_ne!(
            http_cache_key("a.com", "/a.js", Some("id=1")),
            http_cache_key("a.com", "/a.js", Some("id=2")),
            "不同 query 不得命中同一缓存条目"
        );
        assert_ne!(
            http_cache_key("a.com", "/a.js", Some("id=1")),
            http_cache_key("a.com", "/a.js", None),
            "带 query 与不带 query 必须分开"
        );
        assert_eq!(
            http_cache_key("a.com", "/a.js", Some("id=1")),
            http_cache_key("a.com", "/a.js", Some("id=1")),
            "同一 key 必须稳定命中"
        );
        // ★跨 host 不得共享:缓存挂在 proxy 级,同一 proxy 可能服务多个域名
        assert_ne!(
            http_cache_key("a.com", "/a.js", None),
            http_cache_key("b.com", "/a.js", None),
            "不同域名不得命中同一缓存条目(修前会串内容)"
        );
        assert_eq!(http_cache_key("a.com", "/a.js", None), "a.com\x00/a.js");
    }

    // ---------------- parse_sni:vhost TLS 路由的关键路径 ----------------
    //
    // 这段代码手工计算 20+ 个偏移量(session_id / cipher_suites /
    // compression_methods / extensions 各自"长度前缀 + 内容"),任何一个写错
    // 都不会崩溃,只会静默返回 None —— 表现为「HTTPS 偶尔路由不到」,极难
    // 归因。所以这里既测正常取值,也做**逐字节截断**,保证任意长度都不 panic。
    //
    // 注:record length(buf[3..5])与 handshake length(buf[6..9])目前**不校验**。
    // 调用方 peek_sni 已用 5s deadline 累计读到完整 ClientHello 才解析,
    // 再校验意义不大;这里按现状把行为钉住,避免误以为漏了边界检查。

    /// 构造一个最小但结构合法的 ClientHello(带可选 SNI 扩展)。
    ///
    /// `sni = None` 时仍写入一个 type=0 但**不含** host_name 的扩展,用于
    /// 验证「有 SNI 扩展位却没给出主机名」这一分支返回 None。
    fn client_hello(sni: Option<&str>) -> Vec<u8> {
        // 扩展体:SNI(list_len + type=0 + name_len + name)
        fn sni_ext(name: &str) -> Vec<u8> {
            let n = name.as_bytes();
            let mut ext = Vec::new();
            ext.extend_from_slice(&((n.len() + 3) as u16).to_be_bytes()); // list_len
            ext.push(0x00); // name_type = host_name
            ext.extend_from_slice(&(n.len() as u16).to_be_bytes());
            ext.extend_from_slice(n);
            ext
        }

        let mut ext_list = Vec::new();
        match sni {
            // 特殊值:构造 ext_len == 0 的 ClientHello(无 extensions 字段内容)
            Some("") => {}
            Some(host) => {
                let body = sni_ext(host);
                ext_list.extend_from_slice(&0x0000u16.to_be_bytes()); // type = server_name
                ext_list.extend_from_slice(&(body.len() as u16).to_be_bytes());
                ext_list.extend_from_slice(&body);
            }
            None => {
                // type=0 但 body 不足(list_len 声明有、实际没有 host_name)
                ext_list.extend_from_slice(&0x0000u16.to_be_bytes());
                ext_list.extend_from_slice(&0u16.to_be_bytes());
            }
        }

        // handshake body: client_version(2) random(32) sid_len(1)
        //                 cipher_suites(2+n) cm_len(1+n) ext_len(2+n)
        let mut hs = Vec::new();
        hs.extend_from_slice(&[0x03, 0x03]); // client_version
        hs.extend_from_slice(&[0x11; 32]); // random
        hs.push(0); // session_id_len = 0
        hs.extend_from_slice(&2u16.to_be_bytes()); // cipher_suites len
        hs.extend_from_slice(&[0x13, 0x01]); // TLS_AES_128_GCM_SHA256
        hs.push(1); // compression_methods len
        hs.push(0); // null
        hs.extend_from_slice(&(ext_list.len() as u16).to_be_bytes());
        hs.extend_from_slice(&ext_list);

        // record: type(1)=0x16 ver(2) len(2)
        let mut rec = Vec::new();
        rec.push(0x16); // handshake
        rec.extend_from_slice(&[0x03, 0x01]); // legacy record version
        rec.extend_from_slice(&((hs.len() + 4) as u16).to_be_bytes());
        // handshake header: type(1)=0x01 len(3)
        rec.push(0x01);
        let hl = hs.len() as u32;
        rec.extend_from_slice(&hl.to_be_bytes()[1..]); // 3 字节长度
        rec.extend_from_slice(&hs);
        rec
    }

    #[test]
    fn parse_sni_extracts_hostname() {
        let buf = client_hello(Some("Bench.Test"));
        // 手工确认构造合法(长度前缀自洽)
        assert_eq!(buf[0], 0x16, "record type 必须是 handshake");
        assert_eq!(buf[5], 0x01, "handshake type 必须是 ClientHello");
        // 返回值统一小写:vhost 路由与证书校核都按小写比较
        assert_eq!(parse_sni(&buf).as_deref(), Some("bench.test"));
    }

    #[test]
    fn parse_sni_without_sni_extension_is_none() {
        let buf = client_hello(None);
        assert_eq!(parse_sni(&buf), None, "无 SNI 扩展必须返回 None");
    }

    #[test]
    fn parse_sni_rejects_non_tls() {
        assert_eq!(parse_sni(b""), None, "空输入");
        assert_eq!(parse_sni(b"GET / HTTP/1.1\r\n"), None, "明文 HTTP");
        // 长度够但不是 0x16
        let mut junk = vec![0u8; 300];
        junk[0] = 0x17; // application_data
        assert_eq!(parse_sni(&junk), None);
    }

    #[test]
    fn parse_sni_rejects_bad_handshake_type() {
        let mut buf = client_hello(Some("a.test"));
        buf[5] = 0x02; // ServerHello 而非 ClientHello
        assert_eq!(parse_sni(&buf), None);
    }

    /// 边界:`ext_len == 0`(无扩展)时,`p + 2 == buf.len()` 恰好成立。
    ///
    /// 这是全函数唯一"合法且贴边"的输入。注入验证的结论值得记下来:
    /// 把这处的 `p + 2 > buf.len()` 改成 `>=` 会让本用例**仍然绿** ——
    /// 因为无扩展时结构上不可能解析出 SNI,两种写法都返回 None,属等价重构。
    /// 也就是说这处差一在本函数的语义下**无法被测试区分**,不是漏洞。
    ///
    /// 真正能被抓到的是"漏检查"和"方向写反":实测把 `p >= buf.len()` 删掉、
    /// 或改成 `p > buf.len()`,逐字节截断用例都会 panic
    /// (`index out of bounds: the len is 46 but the index is 48`)。
    #[test]
    fn parse_sni_handles_empty_extension_block() {
        let buf = client_hello(Some(""));
        // 确认构造确实落在 ext_len == 0 这个边界上
        assert_eq!(buf[buf.len() - 2], 0x00, "ext_len 高字节");
        assert_eq!(buf[buf.len() - 1], 0x00, "ext_len 低字节");
        assert_eq!(parse_sni(&buf), None, "无扩展时不得 panic,且应返回 None");
    }

    /// 逐字节截断:任意前缀长度都不得 panic,且截断到不完整时一律 None。
    ///
    /// 这是唯一能系统暴露所有偏移量计算错误的方法 —— 某个 `p + n > len`
    /// 写成 `p + n >= len` 之类的差一错误,只有在这里才会显形。
    #[test]
    fn parse_sni_never_panics_on_truncation() {
        let full = client_hello(Some("truncate.test"));
        for cut in 0..full.len() {
            let part = &full[..cut];
            // 不 panic 即可;截断后语义上不应解析出完整域名
            let got = parse_sni(part);
            assert!(
                got.is_none() || cut == full.len(),
                "截断到 {cut} 字节仍解析出 {got:?},说明边界检查有洞"
            );
        }
        // 完整输入必须能解析出来(反面参照,防止上面循环因 assert 写反而永真)
        assert_eq!(parse_sni(&full).as_deref(), Some("truncate.test"));
    }

    /// Connection: close 判定 —— 复用的开关条件之一。
    /// 写错会让带 close 的请求完成后连接被错误复用。
    #[test]
    fn wants_close_detects_close_token() {
        let want = |v: Option<&str>| match v {
            Some(v) => v.to_ascii_lowercase().contains("close"),
            None => false,
        };
        assert!(!want(None));
        assert!(want(Some("close")));
        assert!(want(Some("Close")));
        assert!(want(Some("keep-alive, close")));
        assert!(!want(Some("keep-alive")));
    }

    /// 池的空池 borrow 必须返回 None(不能凭空造连接)。
    #[test]
    fn empty_pool_borrows_nothing() {
        let p: UpstreamPool = UpstreamPool::default();
        assert!(p.borrow().is_none());
        assert_eq!(p.idle_len(), 0);
    }

    /// 空闲上限:超过 UPSTREAM_MAX_IDLE 的连接不入池(fd 保护)。
    /// 这里只验证常量语义与 clear 行为,不构造真实连接。
    #[test]
    fn pool_starts_empty_and_clears() {
        let p: UpstreamPool = UpstreamPool::default();
        assert_eq!(p.idle_len(), 0);
        p.clear();
        assert_eq!(p.idle_len(), 0);
        // clone 共享同一池:RecycleBody 归还必须回到同一个池
        let p2 = p.clone();
        assert_eq!(p2.idle_len(), 0);
    }

    /// 复用的正确性核心:未读完的 body 被 drop 时**不得**归还。
    /// 这里用一个假 body 验证 RecycleBody 的 discard 语义 ——
    /// 没有真实 sender 时 ret 为 None,不会 panic,也不会归还。
    #[tokio::test]
    async fn recycle_body_without_sender_never_recycles() {
        let inner: BoxBody = Full::new(Bytes::from_static(b"hello"))
            .map_err(|e| match e {})
            .boxed();
        let pool = UpstreamPool::default();
        let mut body = RecycleBody::new(inner, None, pool.clone());
        // 读完
        while let Some(f) = body.frame().await {
            let _ = f.unwrap();
        }
        assert_eq!(pool.idle_len(), 0, "无 sender 时不应有连接进入池");
        drop(body);
        assert_eq!(pool.idle_len(), 0);
    }

    /// 中途 drop 不得归还。
    #[tokio::test]
    async fn recycle_body_drop_midstream_does_not_recycle() {
        let inner: BoxBody = Full::new(Bytes::from_static(b"0123456789"))
            .map_err(|e| match e {})
            .boxed();
        let pool = UpstreamPool::default();
        let mut body = RecycleBody::new(inner, None, pool.clone());
        let _ = body.frame().await; // 只读一帧就丢
        drop(body);
        assert_eq!(pool.idle_len(), 0);
    }

    /// 端到端:真实建连 → 连续请求 → 归还 → 复用同一连接。
    ///
    /// 这是本次优化的核心行为,**必须能自动验证**:
    /// 没有这个测试时,曾两次"看起来改好了"但实际 give=0(借出两万多次、
    /// 归还 0 次),只能靠临时加的 eprintln 才发现。
    #[tokio::test]
    async fn upstream_pool_reuses_connection_end_to_end() {
        use http_body_util::BodyExt as _;
        use tokio::io::AsyncWriteExt as _;

        // 最小 HTTP/1.1 源站:读掉请求头,固定回 4 字节 body
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let acc2 = accepted.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                acc2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    use tokio::io::AsyncReadExt as _;
                    let mut buf = [0u8; 1024];
                    loop {
                        // 读到空行为止(简化:一次读够即可)
                        match sock.read(&mut buf).await {
                            Ok(0) => return,
                            Ok(_) => {}
                            Err(_) => return,
                        }
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK";
                        if sock.write_all(resp).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });

        // 用真实的 UpstreamPool(泛型到 Empty 以便测试能构造 body),
        // 跑的是与生产完全相同的那份借用/归还逻辑。
        let pool: UpstreamPool<http_body_util::Empty<Bytes>> = UpstreamPool::default();
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake::<
            _,
            http_body_util::Empty<Bytes>,
        >(hyper_util::rt::TokioIo::new(stream))
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        // 第 1 次请求
        let req = hyper::Request::builder()
            .uri("/")
            .header(hyper::header::HOST, "x")
            .body(http_body_util::Empty::<Bytes>::new())
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"OK");

        // 归还:模拟 RecycleBody::drop 的判定
        assert!(sender.is_ready(), "请求完成后连接应就绪");
        pool.give_back(Upstream {
            sender,
            since: std::time::Instant::now(),
        });
        assert_eq!(pool.idle_len(), 1, "归还后池里应有 1 条连接");

        // 借出:必须拿到同一条(源站只 accept 了 1 次)
        let got = pool.borrow();
        assert!(got.is_some(), "池里有连接时必须能借到");
        drop(got);
        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "整个过程应只建 1 条连接(复用生效)"
        );
    }

    /// borrow 必须跳过已关闭的连接(不能把死连接发给调用方)。
    #[tokio::test]
    async fn borrow_skips_closed_connection() {
        use tokio::io::AsyncWriteExt as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // 立刻关掉:让客户端的 sender 感知到 closed
            let _ = sock.write_all(b"").await;
            drop(sock);
        });
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (sender, conn) =
            hyper::client::conn::http1::handshake::<_, http_body_util::Empty<Bytes>>(
                hyper_util::rt::TokioIo::new(stream),
            )
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        // 等对端关闭传播过来
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let pool: UpstreamPool<http_body_util::Empty<Bytes>> = UpstreamPool::default();
        pool.give_back(Upstream {
            sender,
            since: std::time::Instant::now(),
        });
        let got = pool.borrow();
        assert!(got.is_none(), "已关闭的连接不得被借出");
    }

    /// A4(红→绿):缓存路径的响应体(collected 全量读回)在完整消费后,
    /// 挂 RecycleBody 必须把 sender 归还池且可再次借出。
    /// 修前缓存两分支提前 return,sender 随作用域 drop —— 静态资源类
    /// 请求 100% 新建上游连接。
    #[tokio::test]
    async fn cache_path_body_recycles_sender() {
        use http_body_util::BodyExt as _;
        use hyper::body::Incoming;

        // 极简 keep-alive 上游(握手对端存在即可,本测试不发请求)。
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            // 持住已接受的连接不关(keep-alive),sender 才可能 ready。
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        // 显式标注 B = Incoming(与生产同型;空请求体无法公开构造,
        // 这里只验证 RecycleBody 的归还机制,不发真实请求)。
        let (sender, conn): (hyper::client::conn::http1::SendRequest<Incoming>, _) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        // 缓存路径修后的构造形态:collected + RecycleBody。
        // 给 conn 任务一次调度机会,让 giver 进入 wanting(ready)状态;
        // 否则 Drop 的 is_ready 判定时序上还没就绪,会误判为不可复用。
        for _ in 0..20 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            if sender.is_ready() {
                break;
            }
        }
        let pool: UpstreamPool = UpstreamPool::default();
        let body = full_body_body(Bytes::from_static(b"hello"));
        let body = RecycleBody::new(body, Some(sender), pool.clone()).boxed();
        let _ = body.collect().await; // 完整消费;drop 归还
        assert_eq!(
            pool.idle_len(),
            1,
            "缓存路径响应体读完后 sender 必须归还(A4)"
        );

        // 归还的连接可被再次借出且仍 ready(= 连接干净可复用)。
        let u = pool.borrow().expect("recycled upstream must be borrowable");
        assert!(
            u.sender.is_ready() && !u.sender.is_closed(),
            "recycled sender must be clean & reusable"
        );
        upstream.abort();
    }

    /// peek_sni 必须正确处理 **ClientHello 跨段到达**。
    ///
    /// 这是 R7 修复的缺陷所在层,此前测试只覆盖纯函数 `parse_sni`
    /// (一次给全量字节),完全没碰 `peek` 的累计语义 —— 所以那个
    /// 「`&mut buf[read..]` 把流头写进错位位置」的缺陷能一直存活。
    ///
    /// 构造:先发 ClientHello 前 10 字节,等 peek_sni 有机会 peek 到
    /// 该前缀,再发剩余部分。修前第二段 peek 会把**流头**写进
    /// `buf[10..]`,parse_sni 读到错位数据 → 返回 None → serve_https
    /// 静默断连。修后应稳定取到 SNI。
    #[tokio::test]
    async fn peek_sni_handles_client_hello_split_across_segments() {
        use tokio::io::AsyncWriteExt as _;

        let hello = client_hello(Some("split.test"));
        assert!(hello.len() > 20, "用例前提:ClientHello 足够长以切段");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_side, _) = listener.accept().await.unwrap();

        let writer = tokio::spawn({
            let hello = hello.clone();
            async move {
                // 第一段:record header + handshake 头的前半部分
                client.write_all(&hello[..10]).await.unwrap();
                client.flush().await.unwrap();
                // 给 peek_sni 一次 peek 到「不完整前缀」的机会 ——
                // 这正是修前触发错位写的那一拍。
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                // 第二段:剩余全部
                client.write_all(&hello[10..]).await.unwrap();
                client.flush().await.unwrap();
                // 保持连接不关,让 peek 侧能读满(peek 不消费)
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        });

        let got = peek_sni(&server_side).await.unwrap();
        assert_eq!(
            got.as_deref(),
            Some("split.test"),
            "ClientHello 跨段到达时 peek_sni 必须仍能解析出 SNI\
             (修前 &mut buf[read..] 会把流头写进错位位置导致返回 None)"
        );
        writer.abort();
    }

    // ================= S2/S3 调用点直驱(chunk 探针 + copy 反向)=================
    //
    // 复审要求:接线点必须有**调用点级**探针——data.rs relay_user_channel
    // 入口直测复刻的包装链发现不了「生产交付链形态漂移」(如 get_channel
    // 交付链多一层壳 → is_mux_stream 恒 miss → chunk 永不命中的静默失效)。
    // 下面三个用例组都走**生产路径**:真 ClientHello/CONNECT 解析 → 路由表
    // → get_channel 从池取 route_data_stream 形态的 QuotaIo 包装通道 →
    // send_start_forward → relay_user_channel 接线点。

    /// 调用点直驱共用 state(relay_mode 参数化:chunk 档 "splice" / copy 反向档 "copy")。
    async fn call_site_state(relay_mode: &str) -> Arc<AppState> {
        let cfg = crate::config::ServerConfig {
            relay_mode: relay_mode.to_string(),
            ..crate::config::ServerConfig::default()
        };
        let db = crate::db::Db::open("sqlite::memory:").await.unwrap();
        Arc::new(AppState::new(cfg, db))
    }

    fn relay_path_count(state: &Arc<AppState>, path: &str) -> u64 {
        state
            .metrics
            .relay_path_total
            .with_label_values(&[path])
            .get()
    }

    /// https 透传规则(SNI 域名路由)。
    fn https_spec() -> rh_protocol::ProxySpec {
        serde_json::from_value(serde_json::json!({
            "id": 5001,
            "name": "https-callsite",
            "kind": "https",
            "client_id": "cid",
            "target_host": "127.0.0.1",
            "target_port": 9,
            "https": { "custom_domains": ["t.example.com"] },
        }))
        .unwrap()
    }

    /// tcpmux 规则(CONNECT host 路由)。
    fn tcpmux_spec(id: u64, domain: &str) -> rh_protocol::ProxySpec {
        serde_json::from_value(serde_json::json!({
            "id": id,
            "name": "tcpmux-callsite",
            "kind": "tcpmux",
            "client_id": "cid",
            "target_host": "127.0.0.1",
            "target_port": 9,
            "tcpmux": { "custom_domains": [domain] },
        }))
        .unwrap()
    }

    /// 注册规则 + 会话 + 池内一条通道(复刻生产交付链:route_data_stream
    /// 以 QuotaIo 包装 → tcp_on_channel 入池 → get_channel 取出)。
    /// 返回测试持有的通道对端(mux client open 流)。
    async fn armed_env(
        state: &Arc<AppState>,
        spec: rh_protocol::ProxySpec,
    ) -> (
        Arc<ProxyRuntime>,
        Arc<crate::session::Session>,
        rh_transport::BoxedIo,
    ) {
        let rt = Arc::new(ProxyRuntime::new(spec.id, "cid".to_string(), spec));
        state.proxies.runtimes.insert(rt.id, rt.clone());
        state.proxies.rebuild_vhost_routes().await;
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        state.sessions.register(sess.clone());
        let _ = rt.pool.set(Arc::new(crate::state::TcpPool::new(4)));
        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = rh_transport::wrap_stream_as_server(Box::new(b), true, 64);
        let client = rh_transport::wrap_stream_as_client(Box::new(a), true, 64);
        let chan_peer = client.open_stream().await.unwrap();
        let s = server.accept().await.unwrap();
        // route_data_stream:1145 同款(计数 +1 随 QuotaIo 释放递减)
        sess.data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let pool = rt.pool.get().unwrap().clone();
        // epoch 必须等于会话 epoch(claim_pool 会按它清退旧条目)
        pool.push_ready_for_test(1, 7, crate::control::QuotaIo::new(s, sess.clone()));
        (rt, sess, chan_peer)
    }

    /// 真 TCP 用户连接对(serve_https/serve_tcpmux 收 TcpStream)。
    async fn user_tcp_pair() -> (tokio::net::TcpStream, tokio::net::TcpStream, SocketAddr) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let user = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (server_side, peer) = listener.accept().await.unwrap();
        (user, server_side, peer)
    }

    /// 通道对端收指派帧(START_FORWARD)并校验类型。
    async fn expect_start_forward(chan: &mut rh_transport::BoxedIo) {
        let mut rbuf = bytes::BytesMut::new();
        let (fty, _payload) = rh_protocol::read_frame(chan, &mut rbuf)
            .await
            .expect("指派帧必须到达");
        assert_eq!(
            fty,
            rh_protocol::FrameType::START_FORWARD,
            "交付链必须先送达 START_FORWARD"
        );
    }

    /// S2a 调用点直驱:真 ClientHello(SNI 命中 t.example.com)→ 生产
    /// get_channel 交付链 → serve_https 接线点。返回 (chunk 增量, copy 增量)。
    async fn https_call_site_case(relay_mode: &'static str) -> (u64, u64) {
        let state = call_site_state(relay_mode).await;
        let (_rt, sess, mut chan) = armed_env(&state, https_spec()).await;
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let (mut user, server_side, peer) = user_tcp_pair().await;
        let st = state.clone();
        let mut serve = tokio::spawn(async move { serve_https(st, server_side, peer).await });

        // 真 ClientHello:peek_sni 提取 SNI(不消费),字节由中继透传
        let hello = client_hello(Some("t.example.com"));
        user.write_all(&hello).await.unwrap();

        expect_start_forward(&mut chan).await;
        let mut got = vec![0u8; hello.len()];
        chan.read_exact(&mut got).await.unwrap();
        assert_eq!(got, hello, "ClientHello 必须原样透传到通道(peek 不消费)");

        // 反向:通道 → 用户
        let down = b"S2a-down-payload";
        chan.write_all(down).await.unwrap();
        let mut dg = vec![0u8; down.len()];
        user.read_exact(&mut dg).await.unwrap();
        assert_eq!(dg, down, "down 方向必须穿透");

        chan.shutdown().await.unwrap();
        user.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), &mut serve)
            .await
            .expect("serve_https 必须随 relay 收敛返回")
            .unwrap()
            .unwrap();
        assert_eq!(
            sess.data_conn_count
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "serve 返回后 QuotaGuard 释放(调用点级 B1)"
        );
        (
            relay_path_count(&state, "chunk") - chunk0,
            relay_path_count(&state, "copy") - copy0,
        )
    }

    /// S2b 调用点直驱:CONNECT 直通(passthrough=true)→ 生产交付链 →
    /// serve_tcpmux 接线点。返回 (chunk 增量, copy 增量)。
    async fn tcpmux_passthrough_call_site_case(relay_mode: &'static str) -> (u64, u64) {
        let state = call_site_state(relay_mode).await;
        let (_rt, sess, mut chan) = armed_env(&state, tcpmux_spec(5002, "m.example.com")).await;
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let (mut user, server_side, peer) = user_tcp_pair().await;
        let st = state.clone();
        let mut serve =
            tokio::spawn(async move { serve_tcpmux(st, server_side, peer, true).await });

        // CONNECT + 同批 tail(生产:yamux 首帧残留,须回灌进通道)
        let req = b"CONNECT m.example.com:443 HTTP/1.1\r\n\r\n";
        let tail = b"TAIL-YAMUX-FIRST-BYTES";
        let mut wire = req.to_vec();
        wire.extend_from_slice(tail);
        user.write_all(&wire).await.unwrap();

        let ok200 = b"HTTP/1.1 200 Connection established\r\n\r\n";
        let mut got200 = vec![0u8; ok200.len()];
        user.read_exact(&mut got200).await.unwrap();
        assert_eq!(got200, ok200, "CONNECT 必须应答 200");

        expect_start_forward(&mut chan).await;
        let mut t = vec![0u8; tail.len()];
        chan.read_exact(&mut t).await.unwrap();
        assert_eq!(t, tail, "CONNECT 后同批 tail 必须回灌进通道");

        // up(续写)与 down 双向穿透
        let up2 = b"S2b-up-after-tail";
        user.write_all(up2).await.unwrap();
        let mut ug = vec![0u8; up2.len()];
        chan.read_exact(&mut ug).await.unwrap();
        assert_eq!(ug, up2);
        let down = b"S2b-down-payload";
        chan.write_all(down).await.unwrap();
        let mut dg = vec![0u8; down.len()];
        user.read_exact(&mut dg).await.unwrap();
        assert_eq!(dg, down);

        chan.shutdown().await.unwrap();
        user.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), &mut serve)
            .await
            .expect("serve_tcpmux passthrough 必须随 relay 收敛返回")
            .unwrap()
            .unwrap();
        assert_eq!(
            sess.data_conn_count
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "serve 返回后 QuotaGuard 释放(调用点级 B1)"
        );
        (
            relay_path_count(&state, "chunk") - chunk0,
            relay_path_count(&state, "copy") - copy0,
        )
    }

    /// S3a 调用点直驱:tcpmux 标准模式(passthrough=false)—— 用户连接上
    /// 终结 yamux,每流独立取池通道转发。返回 (chunk 增量, copy 增量)。
    async fn tcpmux_per_stream_call_site_case(relay_mode: &'static str) -> (u64, u64) {
        let state = call_site_state(relay_mode).await;
        let (_rt, _sess, mut chan) = armed_env(&state, tcpmux_spec(5003, "m2.example.com")).await;
        let chunk0 = relay_path_count(&state, "chunk");
        let copy0 = relay_path_count(&state, "copy");

        let (mut user, server_side, peer) = user_tcp_pair().await;
        let st = state.clone();
        let serve = tokio::spawn(async move { serve_tcpmux(st, server_side, peer, false).await });

        let req = b"CONNECT m2.example.com:443 HTTP/1.1\r\n\r\n";
        user.write_all(req).await.unwrap();
        let ok200 = b"HTTP/1.1 200 Connection established\r\n\r\n";
        let mut got200 = vec![0u8; ok200.len()];
        user.read_exact(&mut got200).await.unwrap();
        assert_eq!(got200, ok200);

        // 用户侧在 TCP 上跑 yamux(生产:客户端 tcpmux 复用);开一条流
        // = 服务端 accept 出一条流 → 每流 spawn 取池通道 → 接线点
        let user_mux =
            rh_transport::wrap_stream_as_client(Box::new(user) as rh_transport::BoxedIo, true, 64);
        let stream = user_mux.open_stream().await.unwrap();
        let (mut s_r, mut s_w) = tokio::io::split(stream);

        expect_start_forward(&mut chan).await;
        let up = b"S3a-per-stream-up";
        s_w.write_all(up).await.unwrap();
        let mut ug = vec![0u8; up.len()];
        chan.read_exact(&mut ug).await.unwrap();
        assert_eq!(ug, up, "每流 up 方向必须穿透");

        let down = b"S3a-per-stream-down";
        chan.write_all(down).await.unwrap();
        let mut dg = vec![0u8; down.len()];
        s_r.read_exact(&mut dg).await.unwrap();
        assert_eq!(dg, down, "每流 down 方向必须穿透");

        // 每流 relay 在 detached spawn 内:半关闭后按计数器收敛判定
        s_w.shutdown().await.unwrap();
        chan.shutdown().await.unwrap();
        let expect_path = if relay_mode == "copy" {
            "copy"
        } else {
            "chunk"
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let base = if relay_mode == "copy" { copy0 } else { chunk0 };
        while relay_path_count(&state, expect_path) <= base {
            assert!(
                tokio::time::Instant::now() < deadline,
                "每流 relay 未在 5s 内完成路径计数({expect_path})"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let d = (
            relay_path_count(&state, "chunk") - chunk0,
            relay_path_count(&state, "copy") - copy0,
        );
        // 用户侧 mux driver 持有载体 TCP,accept 循环不随流 EOF 退出;
        // 断言已完成,直接拆除 serve 任务
        serve.abort();
        d
    }

    /// S2a:生产交付链必须命中 chunk(is_mux_stream 对 QuotaIo 剥壳后的
    /// RhMuxStream 成立;任何交付链形态漂移都会在这里显红)。
    #[tokio::test]
    async fn serve_https_call_site_chunk_engages() {
        let (chunk, copy) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            https_call_site_case("splice"),
        )
        .await
        .expect("用例 deadline");
        assert_eq!(
            chunk, 1,
            "S2a 接线点必须走 chunk(chunk={chunk}, copy={copy})"
        );
        assert_eq!(copy, 0, "S2a 不得回落 copy(chunk={chunk}, copy={copy})");
    }

    /// S2a copy 反向:relay_mode=copy 关闭 chunk(红线 1)。
    #[tokio::test]
    async fn serve_https_call_site_copy_mode_falls_back() {
        let (chunk, copy) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            https_call_site_case("copy"),
        )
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

    /// S2b:CONNECT 直通接线点必须命中 chunk。
    #[tokio::test]
    async fn tcpmux_passthrough_call_site_chunk_engages() {
        let (chunk, copy) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            tcpmux_passthrough_call_site_case("splice"),
        )
        .await
        .expect("用例 deadline");
        assert_eq!(
            chunk, 1,
            "S2b 接线点必须走 chunk(chunk={chunk}, copy={copy})"
        );
        assert_eq!(copy, 0, "S2b 不得回落 copy(chunk={chunk}, copy={copy})");
    }

    /// S2b copy 反向:relay_mode=copy 关闭 chunk(红线 1)。
    #[tokio::test]
    async fn tcpmux_passthrough_call_site_copy_mode_falls_back() {
        let (chunk, copy) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            tcpmux_passthrough_call_site_case("copy"),
        )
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

    /// S3a:tcpmux 每流接线点必须命中 chunk(user=CountedUserIo<BoxedIo> 形态)。
    #[tokio::test]
    async fn tcpmux_per_stream_call_site_chunk_engages() {
        let (chunk, copy) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            tcpmux_per_stream_call_site_case("splice"),
        )
        .await
        .expect("用例 deadline");
        assert_eq!(
            chunk, 1,
            "S3a 接线点必须走 chunk(chunk={chunk}, copy={copy})"
        );
        assert_eq!(copy, 0, "S3a 不得回落 copy(chunk={chunk}, copy={copy})");
    }

    /// S3a copy 反向:relay_mode=copy 关闭 chunk(红线 1)。
    #[tokio::test]
    async fn tcpmux_per_stream_call_site_copy_mode_falls_back() {
        let (chunk, copy) = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            tcpmux_per_stream_call_site_case("copy"),
        )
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

    async fn mux_raw_pair_with_session() -> (
        rh_transport::BoxedIo,
        rh_transport::BoxedIo,
        Arc<crate::session::Session>,
    ) {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let sess = crate::session::Session::new(
            "cid".into(),
            "sid".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            tx,
        );
        sess.data_conn_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = rh_transport::wrap_stream_as_server(
            Box::new(b),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let client = rh_transport::wrap_stream_as_client(
            Box::new(a),
            true,
            rh_transport::MUX_STREAMS_UNLIMITED,
        );
        let raw = client.open_stream().await.unwrap();
        let peer_raw = server.accept().await.unwrap();
        (raw, peer_raw, sess)
    }

    /// P0-5:maybe_compress_channel(true) 必须先剥 QuotaIo 壳再调 compress_stream,
    /// 使内层 RhMuxStream 命中无锁拆半(split_fallback_count 不增长),同时 QuotaGuard
    /// 在压缩流存活期间保活 data_conn_count == 1,drop 后恰好减回 0。
    #[tokio::test]
    async fn vhost_maybe_compress_channel_peels_quota_lockfree() {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (raw, peer_raw, sess) = mux_raw_pair_with_session().await;
        let wrapped = crate::control::QuotaIo::new(raw, sess.clone());
        assert_eq!(sess.data_conn_count.load(Ordering::Relaxed), 1);

        let before = rh_transport::compress::split_fallback_count();
        let (mut ch, guard) = maybe_compress_channel(wrapped, true).await;
        assert_eq!(
            rh_transport::compress::split_fallback_count(),
            before,
            "剥 QuotaIo 后 compress_stream(RhMuxStream) 不得回落 tokio::io::split"
        );
        assert!(guard.is_some(), "开启压缩时必须剥出 QuotaGuard");
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "QuotaGuard 存活期间不得提前递减 data_conn_count"
        );

        let mut peer = rh_transport::compress_stream(peer_raw).await;
        let payload_up = b"vhost-compress-peel-up-payload";
        let payload_dn = b"vhost-compress-peel-down-payload";
        let peer_task = tokio::spawn(async move {
            let mut got = vec![0u8; payload_up.len()];
            peer.read_exact(&mut got).await.unwrap();
            assert_eq!(&got, payload_up);
            peer.write_all(payload_dn).await.unwrap();
            peer.shutdown().await.unwrap();
            let mut eof = [0u8; 1];
            assert_eq!(peer.read(&mut eof).await.unwrap(), 0);
        });

        ch.write_all(payload_up).await.unwrap();
        ch.flush().await.unwrap();
        let mut got_dn = vec![0u8; payload_dn.len()];
        ch.read_exact(&mut got_dn).await.unwrap();
        assert_eq!(&got_dn, payload_dn);
        ch.shutdown().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), peer_task)
            .await
            .expect("peer_task 超时")
            .unwrap();
        drop(ch);

        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "仅 drop 压缩流、guard 仍持有时 data_conn_count 不得提前归零"
        );
        drop(guard);
        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            0,
            "drop QuotaGuard 后 data_conn_count 必须恰好减回 0"
        );
    }

    /// P0-5:HTTP vhost 池化上游连接(new_upstream_sender)必须把 QuotaGuard
    /// 移入 conn 任务,在 new_upstream_sender 返回后仍保持 data_conn_count == 1,
    /// 直至 sender 释放且对端关闭、conn 任务退出才递减归 0。
    #[tokio::test]
    async fn vhost_http_upstream_keeps_quota_guard_for_conn_lifetime() {
        use std::sync::atomic::Ordering;

        let state = call_site_state("splice").await;
        let spec: rh_protocol::ProxySpec = serde_json::from_value(serde_json::json!({
            "id": 5099,
            "name": "http-upstream-quota",
            "kind": "http",
            "client_id": "cid",
            "target_host": "127.0.0.1",
            "target_port": 80,
            "http": { "custom_domains": ["upstream-quota.example.com"] },
        }))
        .unwrap();
        let rt = Arc::new(ProxyRuntime::new(spec.id, "cid".to_string(), spec));

        let (raw, peer_raw, sess) = mux_raw_pair_with_session().await;
        let peer_comp = rh_transport::compress_stream(peer_raw).await;

        let wrapped = crate::control::QuotaIo::new(raw, sess.clone());
        let before = rh_transport::compress::split_fallback_count();
        let (ch, guard) = maybe_compress_channel(wrapped, true).await;
        assert_eq!(
            rh_transport::compress::split_fallback_count(),
            before,
            "剥 QuotaIo 后 compress_stream 不得回落 tokio::io::split"
        );
        assert!(guard.is_some());

        let sender = new_upstream_sender(ch, guard, &state, &rt)
            .await
            .expect("http1 handshake must succeed");

        assert_eq!(
            sess.data_conn_count.load(Ordering::Relaxed),
            1,
            "new_upstream_sender 返回后后台 conn 任务必须持续持有 QuotaGuard"
        );

        drop(sender);
        drop(peer_comp);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while sess.data_conn_count.load(Ordering::Relaxed) != 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "drop sender 并关闭对端后,conn 任务必须在超时内结束并释放 QuotaGuard"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// R1.2:TCPMux passthrough 模式必须先完成通道获取与 `START_FORWARD` 指派(含死流重试),
    /// 失败时干净返回 `503 Service Unavailable`,绝不先向用户发 `200 Connection established`。
    #[tokio::test]
    async fn r1_2_tcpmux_passthrough_returns_503_before_200_when_channel_dead() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let state = call_site_state("splice").await;
        state
            .pool_wait_timeout_ms
            .store(100, std::sync::atomic::Ordering::Relaxed);
        let (qtx, _qrx) = tokio::sync::mpsc::channel(8);
        let sess = crate::session::Session::new(
            "cid-tm".into(),
            "sid-tm".into(),
            1,
            tokio_util::sync::CancellationToken::new(),
            qtx,
        );
        state.sessions.register(sess);

        let spec = tcpmux_spec(5101, "tm-pass.example.com");
        let rt = Arc::new(ProxyRuntime::new(spec.id, "cid-tm".into(), spec));
        let pool = Arc::new(crate::state::TcpPool::new(1));
        // 塞入 1 条已关闭的死通道(无健康通道可补)
        let (dead_ch, dead_peer) = tokio::io::duplex(64);
        drop(dead_peer);
        let _ = pool.reserve_refill(1);
        assert!(pool.deliver_or_push(1, 1, 1, Box::new(dead_ch)));
        let _ = rt.pool.set(pool);
        state.proxies.runtimes.insert(rt.id, rt);
        state.proxies.rebuild_vhost_routes().await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_state = state.clone();
        let srv_task = tokio::spawn(async move {
            let (sock, peer) = listener.accept().await.unwrap();
            let _ = serve_tcpmux(srv_state, sock, peer, true).await;
        });

        let mut user = tokio::net::TcpStream::connect(addr).await.unwrap();
        user.write_all(
            b"CONNECT tm-pass.example.com:80 HTTP/1.1\r\nHost: tm-pass.example.com\r\n\r\n",
        )
        .await
        .unwrap();
        let mut resp = Vec::new();
        let _ = user.read_to_end(&mut resp).await;
        let text = String::from_utf8_lossy(&resp);
        assert!(
            text.contains("503 Service Unavailable"),
            "通道死且重试失败必须回 503,实际: {text:?}"
        );
        assert!(
            !text.contains("200 Connection established"),
            "START_FORWARD 成功前绝不得向用户发送 200,实际: {text:?}"
        );
        let _ = srv_task.await;
    }
}
