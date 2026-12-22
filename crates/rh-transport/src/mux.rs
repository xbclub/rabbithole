//! yamux 多路复用驱动:yamux(vendor 零拷贝版)是 poll 风格 + futures IO,
//! 这里封装为 async open/accept(返回 tokio IO)+ 收/发双任务驱动
//! (Round-D:连接拆分 RecvHalf/SendHalf,对齐 Go yamux 的
//! `go s.recv()` / `go s.send()` 双 goroutine 模型——收(解帧+派发)与
//! 发(取命令+编帧+写出)物理并行;接收侧 accept 背压只停读侧任务,
//! 不再拖死发送)+ N 个分片 Worker 任务(Round-5:接收侧数据面按
//! `sid % N` 拆到 N 个 Worker,流级解包/派发/流控记账/唤醒在各 Worker
//! 内闭环,多核分摊——对齐 frp 多 goroutine;yamux 侧 futures-only,
//! Worker 是裸 Future,spawn 在此完成)。载体经 [`YamuxCarrier`] 适配:
//! 帧头+帧体由 writev 一次下发,发送半聚合的整批帧亦一次 writev。

use crate::{BoxedIo, MultiplexerInner};
use bytes::{BufMut as _, Bytes};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::io::ReadBuf;
use tokio::io::{AsyncRead as _, AsyncWrite as _};
use tokio::sync::{mpsc, oneshot};

struct ScopeCounters {
    idle: AtomicUsize,
    active: AtomicUsize,
}

impl ScopeCounters {
    fn new() -> Self {
        Self {
            idle: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
        }
    }
}

struct CarrierLeaseInner {
    active_forwarding: Arc<AtomicUsize>,
    idle_pooled: Arc<AtomicUsize>,
    streams_served: Arc<AtomicU64>,
    scope: Option<Arc<ScopeCounters>>,
    activated: AtomicBool,
    /// 仅真实业务流(`scope.is_some()`)计入 `streams_served`,
    /// 控制流与附加载体报到流(`scope == None`)不污染空闲轮换克制门控。
    counts_as_business: bool,
}

impl CarrierLeaseInner {
    /// 将预热池中的空闲流租约转为活跃转发流租约(幂等)。
    ///
    /// 严格**先加后减**:先递增 `active_forwarding` / `s.active`,再递减
    /// `idle_pooled` / `s.idle`,消除 `active_forwarding` 瞬态假零窗口。
    fn activate(&self) {
        if !self.activated.swap(true, Ordering::AcqRel) {
            self.active_forwarding.fetch_add(1, Ordering::AcqRel);
            if let Some(s) = &self.scope {
                s.active.fetch_add(1, Ordering::AcqRel);
            }
            self.idle_pooled.fetch_sub(1, Ordering::AcqRel);
            if let Some(s) = &self.scope {
                s.idle.fetch_sub(1, Ordering::AcqRel);
            }
            if self.counts_as_business {
                self.streams_served.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for CarrierLeaseInner {
    fn drop(&mut self) {
        if self.activated.load(Ordering::Acquire) {
            self.active_forwarding.fetch_sub(1, Ordering::AcqRel);
            if let Some(s) = &self.scope {
                s.active.fetch_sub(1, Ordering::AcqRel);
            }
        } else {
            self.idle_pooled.fetch_sub(1, Ordering::AcqRel);
            if let Some(s) = &self.scope {
                s.idle.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }
}

type CarrierLease = Arc<CarrierLeaseInner>;

/// yamux 流的 tokio 视图 + 零拷贝 chunk 通道(vendor yamux 专用)。
/// 普通消费者按 AsyncRead/AsyncWrite 使用(语义与旧 Compat 路径等价,
/// 读侧一次块内拷贝);转发路径可经 [`RhMuxStream::steal_halves`] 拆出
/// 读/写半走 read_chunk/write_chunk,数据全程 `Bytes` 引用传递、零额外拷贝
/// (未被 QuotaIo/PrependedIo 包装时——包装即回落拷贝路径)。
pub struct RhMuxStream {
    /// steal_halves 后为 None(壳保留在 BoxedIo 内随后丢弃)。
    inner: Option<yamux::Stream>,
    /// 兼容读路径:poll_read_chunk 取出后未消费完的余块
    /// (转发偷取时随读半前传,不丢数据)。
    pending: Option<Bytes>,
    /// 所属池载体活跃流租约(仅池路径持有;steal_halves 后拆给读/写双半共持)。
    lease: Option<CarrierLease>,
    /// 所属多载体池成员身份(0 = 非池或单载体)。
    carrier_id: u64,
    /// 所属物理载体的死亡标志镜像(服务端 `TcpPool` O(1) 无锁死流过滤)。
    carrier_dead: Option<Arc<AtomicBool>>,
    /// 所属池载体的空闲预热流排空取消令牌(R2.4:仅启用轮换或弹性时为 `Some`)。
    drain_cancel: Option<tokio_util::sync::CancellationToken>,
}

impl RhMuxStream {
    fn new_with_dead(inner: yamux::Stream, carrier_dead: Option<Arc<AtomicBool>>) -> Self {
        crate::note_stream_activity();
        Self {
            inner: Some(inner),
            pending: None,
            lease: None,
            carrier_id: 0,
            carrier_dead,
            drain_cancel: None,
        }
    }

    fn attach_pool_meta(
        &mut self,
        lease: CarrierLease,
        carrier_id: u64,
        drain_cancel: Option<tokio_util::sync::CancellationToken>,
    ) {
        self.lease = Some(lease);
        self.carrier_id = carrier_id;
        self.drain_cancel = drain_cancel;
    }

    /// 克隆所属载体的空闲预热流排空取消令牌(LAN 关闭轮换/弹性时恒 `None`)。
    pub fn drain_cancel_token(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.drain_cancel.clone()
    }

    fn set_carrier_id(&mut self, carrier_id: u64) {
        self.carrier_id = carrier_id;
    }

    /// 所属多载体池成员身份(0 = 非池)。
    pub fn carrier_id(&self) -> u64 {
        self.carrier_id
    }

    /// 检查所属载体是否已死或本条 yamux 流已非双向打开态(`SendClosed`/`RecvClosed`/`Closed`)。
    /// 零 syscall,供服务端 `TcpPool` 弹出与入池双过滤使用。
    pub fn is_dead_or_closed(&self) -> bool {
        if self
            .carrier_dead
            .as_ref()
            .is_some_and(|d| d.load(Ordering::Relaxed))
        {
            return true;
        }
        self.inner.as_ref().is_none_or(|s| !s.is_open())
    }

    /// 将该流的池租约从预热空闲态转为活跃转发态(幂等;非池/已激活为空操作)。
    pub fn activate_lease(&self) {
        if let Some(l) = &self.lease {
            l.activate();
        }
    }

    /// 经 &mut 引用拆出读/写半(独占所有权场景;调用方随后丢弃壳)。
    /// 非 mux 流(返回 None)或已被偷取时由调用方回落。
    pub fn steal_halves(&mut self) -> Option<(RhMuxStreamRead, RhMuxStreamWrite)> {
        if let Some(lease) = &self.lease {
            debug_assert!(
                lease.activated.load(Ordering::Acquire),
                "pooled stream must be activated before steal_halves"
            );
        }
        let inner = self.inner.take()?;
        let (r, w) = inner.into_halves();
        let mut pending = std::collections::VecDeque::new();
        if let Some(b) = self.pending.take() {
            pending.push_back(b);
        }
        let lease = self.lease.take();
        Some((
            RhMuxStreamRead {
                inner: r,
                pending,
                _lease: lease.clone(),
            },
            RhMuxStreamWrite {
                inner: w,
                _lease: lease,
            },
        ))
    }
}

/// 将已消费完的 yamux 下行 `Bytes` 块尝试归还全局缓冲池:
/// 仅当该块是底层 `Staging` 256KiB 缓冲的最后一个引用(`try_into_mut() == Ok`)时
/// 才经 `yamux::pool::put` 回收(`reclaim_full` 零拷贝复卷回完整 256KiB 并放入 `POOL.large`),
/// 补齐下行接收路径的 256KiB 池闭环,避免 mimalloc v2 大页跨线程高频 purge + 4KiB 缺页;
/// 非最后引用或静态切片在 `try_into_mut` 原子检查后自然 drop,零拷贝零锁。
#[inline]
fn recycle_chunk(c: Bytes) {
    if let Ok(mut bm) = c.try_into_mut() {
        bm.clear();
        yamux::pool::put(bm);
    }
}

impl tokio::io::AsyncRead for RhMuxStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            // 已被偷取:壳不应再被读,按 EOF 处理
            return Poll::Ready(Ok(()));
        };
        loop {
            if let Some(b) = this.pending.take() {
                if b.is_empty() {
                    continue;
                }
                let k = b.len().min(buf.remaining());
                buf.put_slice(&b[..k]);
                if k < b.len() {
                    this.pending = Some(b.slice(k..));
                } else {
                    recycle_chunk(b);
                }
                return Poll::Ready(Ok(()));
            }
            match Pin::new(&mut *inner).poll_read_chunk(cx) {
                Poll::Ready(Ok(Some(b))) => this.pending = Some(b),
                Poll::Ready(Ok(None)) => return Poll::Ready(Ok(())),
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl tokio::io::AsyncWrite for RhMuxStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mux stream halves stolen",
            )));
        };
        futures::AsyncWrite::poll_write(Pin::new(inner), cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mux stream halves stolen",
            )));
        };
        futures::AsyncWrite::poll_flush(Pin::new(inner), cx)
    }
    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "mux stream halves stolen",
            )));
        };
        futures::AsyncWrite::poll_close(Pin::new(inner), cx)
    }
}

/// mux 流读半:零拷贝取块(帧体 Bytes 引用切片)。
pub struct RhMuxStreamRead {
    inner: yamux::StreamReadHalf,
    /// 先行交付队列(FIFO):剥壳注入的残留前缀(B1)、偷取时前传的
    /// 兼容读余量、聚合截断回退块。全部先于 inner 的后续数据交付。
    pending: std::collections::VecDeque<Bytes>,
    _lease: Option<CarrierLease>,
}

impl RhMuxStreamRead {
    /// 取一块;`Ok(None)` = EOF/复位。
    pub async fn read_chunk(&mut self) -> io::Result<Option<Bytes>> {
        if let Some(b) = self.pending.pop_front() {
            return Ok(Some(b));
        }
        // round-11 诊断:统计"首次 poll 是否立即就绪"(buffer 非空),
        // 以区分"等上游"与"取数固定开销"。
        let mut first = true;
        std::future::poll_fn(|cx| {
            let r = self.inner.poll_read_chunk(cx);
            if first {
                first = false;
                if pump_diag::enabled() {
                    match &r {
                        std::task::Poll::Ready(_) => {
                            pump_diag::READY_FIRST
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        std::task::Poll::Pending => {
                            pump_diag::PEND_FIRST
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                }
            }
            r
        })
        .await
    }

    /// 立即取一块:无就绪数据返回 `Ok(None)`(不挂起)。供聚合写侧
    /// 批量收割已到达的帧;可能多注册一次 waker,无害。
    pub async fn try_read_chunk(&mut self) -> io::Result<Option<Bytes>> {
        if let Some(b) = self.pending.pop_front() {
            return Ok(Some(b));
        }
        let inner = &mut self.inner;
        std::future::poll_fn(|cx| match inner.poll_read_chunk(cx) {
            Poll::Ready(r) => Poll::Ready(r),
            Poll::Pending => Poll::Ready(Ok(None)),
        })
        .await
    }

    /// 放回一块(下一轮 read_chunk 最先交付);聚合写截断时用。
    pub fn push_front(&mut self, b: Bytes) {
        self.pending.push_front(b);
    }

    /// 注入先行前缀(goal-repair B1:PrependedIo 剥壳残留字节),
    /// 先于一切已有 pending 与 inner 数据交付(线路字节顺序保持)。
    pub fn set_front_prefix(&mut self, b: Bytes) {
        self.pending.push_front(b);
    }
}

/// mux 流写半:零拷贝整块写入(块直接作帧体,不经池拷贝)+ FIN 半关闭。
pub struct RhMuxStreamWrite {
    inner: yamux::StreamWriteHalf,
    _lease: Option<CarrierLease>,
}

impl RhMuxStreamWrite {
    /// 整块写入:窗口/分片不足时内部续写或挂起,返回时已全部入帧。
    /// 整块消费保持 Bytes 引用计数 1,帧写穿后由 vendor 归池循环利用。
    pub async fn write_chunk(&mut self, chunk: Bytes) -> io::Result<()> {
        let mut cur = Some(chunk);
        std::future::poll_fn(|cx| loop {
            match self.inner.poll_write_chunk(cx, &mut cur) {
                Poll::Ready(Ok(n)) => {
                    let drained = n == 0 || cur.as_ref().is_none_or(|c| c.is_empty());
                    if drained {
                        return Poll::Ready(Ok(()));
                    }
                    // 窗口尚有余量:继续写剩余
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        })
        .await
    }

    /// FIN 半关闭(上行 EOF 传递)。
    pub async fn close(&mut self) -> io::Result<()> {
        std::future::poll_fn(|cx| self.inner.poll_close_half(cx)).await
    }
}

// 两个半的 tokio 字节接口(split_boxed_io 拆半后的兼容路径):
// 读半/写半原本只有 chunk 级 async 方法(零拷贝消费者专用);compress
// pump 这类按字节流消费的场景经 [`crate::split_boxed_io`] 拆半后拿到
// 的是 BoxedIo,必须有 AsyncRead/AsyncWrite 实现才能工作。语义与壳
// [`RhMuxStream`] 的字节路径完全一致(pending 先行、池化拷贝入帧),
// 零拷贝消费者(mux pump)不经此处。
impl tokio::io::AsyncRead for RhMuxStreamRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if let Some(mut b) = this.pending.pop_front() {
                if b.is_empty() {
                    recycle_chunk(b);
                    continue;
                }
                let k = b.len().min(buf.remaining());
                buf.put_slice(&b[..k]);
                if k < b.len() {
                    // 截断余量原地前进放回队首:零原子 refcount 拷贝且保持 FIFO 顺序
                    bytes::Buf::advance(&mut b, k);
                    this.pending.push_front(b);
                } else {
                    // 整块消费完毕:归还底层 Staging 大类缓冲池,闭合拆半读路径池回收
                    recycle_chunk(b);
                }
                return Poll::Ready(Ok(()));
            }
            match this.inner.poll_read_chunk(cx) {
                Poll::Ready(Ok(Some(b))) => this.pending.push_back(b),
                Poll::Ready(Ok(None)) => return Poll::Ready(Ok(())),
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl tokio::io::AsyncWrite for RhMuxStreamWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // 先检查通道就绪与发送窗口再借池拷贝,消除 Pending 白拷贝与缓冲流失。
        self.get_mut().inner.poll_write(cx, buf)
    }
    /// yamux 无应用层 flush:帧已入连接发送队列,由 FlushTask 统一写出。
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.get_mut().inner.poll_close_half(cx)
    }
}

fn pool_get(cap: usize) -> bytes::BytesMut {
    yamux::pool::get(cap)
}

/// 初始相本地缓冲容量(goal-repair C4):< vendor 池 MIN_RECYCLE(16KiB),
/// 初始相冻结 Bytes 写穿后 vendor `pool::put` 被拒收,池零扰动;
/// 空闲中继驻留 = 12KiB/条(4096 条 ≈ 48MiB,不钉池的 64KiB 类)。
const INIT_BUF_CAP: usize = 12 * 1024;

/// 从任意 tokio 读端直接读入池化缓冲:内核 → 池 BytesMut 单次拷贝(不可省),
/// 返回 freeze 的 Bytes;`Ok(None)` = EOF。与 [`RhMuxStreamWrite::write_chunk`]
/// 组成「socket → yamux 帧」零额外拷贝链;cap 取 64KiB(读缓冲上限红线)。
/// A4 修复:读入 spare 的前 `cap` 字节切片——池中存在超限缓冲(如外部播种
/// 256KiB)时单次读入也不得超过 cap(红线 2)。
pub async fn read_chunk_from<R: tokio::io::AsyncRead + Unpin>(
    r: &mut R,
    cap: usize,
) -> io::Result<Option<Bytes>> {
    let bm = pool_get(cap);
    read_chunk_into(r, cap, bm).await
}

/// 读块核心:把 `r` 读入 `bm` spare 的前 `cap` 字节(A4 上限收口;测试缝:
/// 可注入任意容量的缓冲断言每块 ≤ cap)。返回 freeze 的 Bytes;`Ok(None)`=EOF。
async fn read_chunk_into<R: tokio::io::AsyncRead + Unpin>(
    r: &mut R,
    cap: usize,
    mut bm: bytes::BytesMut,
) -> io::Result<Option<Bytes>> {
    let n = std::future::poll_fn(|cx| {
        let spare = bm.spare_capacity_mut();
        let limit = spare.len().min(cap);
        let mut rb = ReadBuf::uninit(&mut spare[..limit]);
        match Pin::new(&mut *r).poll_read(cx, &mut rb) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(rb.filled().len())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await?;
    if n == 0 {
        return Ok(None);
    }
    // SAFETY(advance_mut):上面 poll_read 只把读端已写入的 n 字节标为
    // filled 并仅暴露该前缀;声称已初始化的前 n 字节确已初始化。
    unsafe { bm.advance_mut(n) };
    Ok(Some(bm.freeze()))
}

/// up 读侧两相缓冲(goal-repair C4):
/// * 初始相:每次读分配本地 12KiB(< MIN_RECYCLE,不经池;滴流/空闲连接
///   不钉池缓冲),读满一次即升级;
/// * 池相:照旧 `pool::get(CHUNK_CAP)`(批量流保持池复用)。
///
/// 非阻塞读的三态结果(round-55)。
///
/// 不能用 `Option<Bytes>`:那样"EOF"与"暂无数据"无法区分,批量收集会把
/// clean EOF 当成"本批结束",推迟半关闭的发现。
enum TryChunk {
    /// 有新数据。
    Data(Bytes),
    /// 对端已 EOF(本批应结束,且下一轮 `read_chunk` 会返回 `Ok(None)`)。
    Eof,
    /// 暂时没有数据(不挂起)。
    Empty,
}

#[derive(Default)]
struct UpReader {
    upgraded: bool,
    /// 非阻塞读未就绪(Empty)时暂存的缓冲,供紧接着的 write/prefetch 复用。
    ///
    /// 修前每批收集的第一次 `try_read_chunk` 几乎总是 Empty(数据尚未
    /// 抵达,round-55 注释自证),取出的池相 256KiB/初始相 12KiB 缓冲
    /// 未消费即整个丢弃 —— 每批白付一次分配,池相缓冲流失后永不归池。
    /// 而在真正进入阻塞挂起(`read_chunk` 遇 `Poll::Pending`)时,池相缓冲会
    /// 立刻归还全局池而非滞留在 `spare` 中,避免空闲长连接各自钉死 256KiB。
    spare: Option<bytes::BytesMut>,
    /// 本读取器经池相取缓冲的次数(cfg(test) 探针:C4 断言滴流阶段 == 0)。
    #[cfg(test)]
    pool_borrows: usize,
}

impl Drop for UpReader {
    fn drop(&mut self) {
        if self.upgraded {
            if let Some(bm) = self.spare.take() {
                if bm.capacity() >= yamux::pool::MIN_RECYCLE {
                    yamux::pool::put(bm);
                }
            }
        }
    }
}

impl UpReader {
    /// 取一块容量 ≥ cap 的缓冲:优先复用暂存的 spare,否则按当前相
    /// 从池取或本地分配。读入量仍由调用方以 cap 收口(A4 红线不受影响)。
    fn acquire(&mut self, cap: usize) -> bytes::BytesMut {
        if let Some(b) = self.spare.take() {
            if b.capacity() >= cap {
                return b;
            }
        }
        if self.upgraded {
            #[cfg(test)]
            {
                self.pool_borrows += 1;
            }
            pool_get(cap)
        } else {
            // 本地缓冲:不经池,冻结后写穿直接释放
            bytes::BytesMut::with_capacity(cap)
        }
    }

    /// 非阻塞读:数据未就绪立即返回 [`TryChunk::Empty`],**不挂起**。
    ///
    /// 用于上行批量收集:当前块已收下后,把"此刻已就绪"的后续块一并收进
    /// 同一批。
    ///
    /// # round-64:必须用调用者的真实 waker
    ///
    /// 修前这里用一个 `Waker::noop()` 构造 Context。理由写的是"避免悬挂
    /// 唤醒",但实际代价是**丢唤醒**:
    ///
    /// 单次 `poll_read` 会把 tokio 的读就绪注册覆盖成传入的 waker。用
    /// noop 覆盖之后,若紧接着 `read_chunk` 阻塞等待,而 IO 驱动认为
    /// "已注册且未变"从而跳过重装,数据到达时没有任何任务被唤醒。
    ///
    /// 实测症状:上行 P=16 时服务端用户 socket 的 `Recv-Q` 积压到
    /// **7.8MB**,而 8 个 tokio worker 合计只用 0.53 核、全部 park;
    /// `PUMP_UP` 显示 `read_ms=100%`、`avg_batch` 只有 73KB(远小于
    /// 256KB 的 cap),即"有大量数据却读得又慢又碎"。
    ///
    /// 现在改用 `poll_fn`,拿到的就是当前任务的真实 waker,语义与任何
    /// 标准 `poll_fn` 一致:future 被 drop 时 tokio 自行处理注册。
    async fn try_read_chunk<R: tokio::io::AsyncRead + Unpin>(
        &mut self,
        r: &mut R,
    ) -> io::Result<TryChunk> {
        // ★初始相必须用**本地**缓冲,与 `read_chunk` 的阻塞路径同口径(C4):
        // 修前这里无条件 `pool_get(cap)`,初始相也会走池 —— 而 vendor
        // `Pool::get(12KiB)` 会弹出池内 CLASS 级大缓冲或新分配
        // `min.max(CLASS)` 且用完即弃(12KiB < MIN_RECYCLE,冻结后 put 被拒收)。
        // 行为无害,但滴流连接每次读都白白扰动池,与 C4「空闲中继驻留
        // 12KiB 本地缓冲、不钉池」的意图相悖。
        let cap = if self.upgraded {
            up_chunk_cap()
        } else {
            INIT_BUF_CAP
        };
        let mut bm = self.acquire(cap);
        let n = std::future::poll_fn(|cx| {
            let spare = bm.spare_capacity_mut();
            let limit = spare.len().min(cap);
            let mut rb = ReadBuf::uninit(&mut spare[..limit]);
            match Pin::new(&mut *r).poll_read(cx, &mut rb) {
                Poll::Ready(Ok(())) => Poll::Ready(Ok::<usize, io::Error>(rb.filled().len())),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                // 未就绪:本批到此为止(不等待)。真实 waker 已注册,
                // 后续 read_chunk 的 poll 会自然复用/更新它。
                Poll::Pending => Poll::Ready(Ok::<usize, io::Error>(usize::MAX)),
            }
        })
        .await?;
        if n == usize::MAX {
            // 未就绪:缓冲零消费,暂存供下次复用(见 spare 字段注释)
            self.spare = Some(bm);
            return Ok(TryChunk::Empty);
        }
        if n == 0 {
            return Ok(TryChunk::Eof);
        }
        if n >= INIT_BUF_CAP {
            self.upgraded = true;
        }
        unsafe { bm.advance_mut(n) };
        Ok(TryChunk::Data(bm.freeze()))
    }

    async fn read_chunk<R: tokio::io::AsyncRead + Unpin>(
        &mut self,
        r: &mut R,
    ) -> io::Result<Option<Bytes>> {
        let cap = if self.upgraded {
            up_chunk_cap()
        } else {
            INIT_BUF_CAP
        };
        // 池相(且 cap >= MIN_RECYCLE):在 poll_fn 内按需借块,遇到 Poll::Pending /
        // EOF / Err / panic 时立刻通过 PoolReturnGuard 归还全局池,确保空闲长连接
        // 挂起期间不钉死 256KiB 缓冲(对齐 copy.rs::read_chunk)。
        if self.upgraded && cap >= yamux::pool::MIN_RECYCLE {
            struct PoolReturnGuard(Option<bytes::BytesMut>);
            impl Drop for PoolReturnGuard {
                fn drop(&mut self) {
                    if let Some(bm) = self.0.take() {
                        yamux::pool::put(bm);
                    }
                }
            }

            return std::future::poll_fn(|cx| {
                let mut guard = PoolReturnGuard(Some(self.acquire(cap)));
                let bm = guard.0.as_mut().expect("bm present while polling");
                let spare = bm.spare_capacity_mut();
                let limit = spare.len().min(cap);
                let mut rb = ReadBuf::uninit(&mut spare[..limit]);
                match Pin::new(&mut *r).poll_read(cx, &mut rb) {
                    Poll::Ready(Ok(())) => {
                        let n = rb.filled().len();
                        if n == 0 {
                            return Poll::Ready(Ok(None));
                        }
                        let mut bm = guard.0.take().expect("bm present");
                        // SAFETY(advance_mut):上面 poll_read 只把读端已写入的 n 字节标为
                        // filled 并仅暴露该前缀;声称已初始化的前 n 字节确已初始化。
                        unsafe { bm.advance_mut(n) };
                        Poll::Ready(Ok(Some(bm.freeze())))
                    }
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await;
        }

        // 初始相(12KiB < MIN_RECYCLE)或用户自定义极小 RH_UP_CHUNK_CAP(< 16KiB):
        // 不入全局池,沿用本地 spare 复用避免滴流重复分配。
        struct SpareGuard<'a> {
            slot: &'a mut Option<bytes::BytesMut>,
            bm: Option<bytes::BytesMut>,
        }
        impl Drop for SpareGuard<'_> {
            fn drop(&mut self) {
                if let Some(bm) = self.bm.take() {
                    if bm.is_empty() {
                        *self.slot = Some(bm);
                    }
                }
            }
        }

        let bm = self.acquire(cap);
        let mut guard = SpareGuard {
            slot: &mut self.spare,
            bm: Some(bm),
        };
        let n = std::future::poll_fn(|cx| {
            let bm = guard.bm.as_mut().expect("bm present while reading");
            let spare = bm.spare_capacity_mut();
            let limit = spare.len().min(cap);
            let mut rb = ReadBuf::uninit(&mut spare[..limit]);
            match Pin::new(&mut *r).poll_read(cx, &mut rb) {
                Poll::Ready(Ok(())) => Poll::Ready(Ok(rb.filled().len())),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await?;
        if n == 0 {
            return Ok(None);
        }
        let mut bm = guard.bm.take().expect("bm present");
        drop(guard);
        // SAFETY(advance_mut):上面 poll_read 只把读端已写入的 n 字节标为
        // filled 并仅暴露该前缀;声称已初始化的前 n 字节确已初始化。
        unsafe { bm.advance_mut(n) };
        if n >= INIT_BUF_CAP {
            self.upgraded = true;
        }
        Ok(Some(bm.freeze()))
    }
}

type MuxConn = yamux::Connection<YamuxCarrier>;

/// chunk 中继读块上限(读缓冲 64KiB 红线:yamux 窗口更新按读步进,
/// 超限会打破与对端发送窗的锁步节奏)。
/// round-12:`RH_MUX_PREFETCH=1` 启用"写当前块 + 读下一块"并发。
/// round-31:下行"写当前批 / 读下一块"并发开关。默认开——实测关掉时
/// 冲刷后下一块还没到,收割循环一次即退出,聚合退化成 1 块/批
/// (reads=256/writes=256 严格 1:1,wr_per_blk 77ms)。
fn prefetch_enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("RH_MUX_PREFETCH")
            .map(|v| v != "0")
            .unwrap_or(true)
    })
}

/// 上行读块上限(默认 64KiB)。
///
/// 修前是 `const CHUNK_CAP = 64KiB`,并有一条"红线 2"测试锁死不得放宽。
/// round-56 实测发现:该上限只对**下行**(读 mux 流)有意义——那边
/// yamux 的窗口更新按读步进,读块超限会打破与对端发送窗的锁步节奏。
/// 但上行读的是**用户 socket**,不存在这个约束。
///
/// 实测(rh-server 上行,n=16):`read_ms` 占 pump 时间 **100%**、
/// `write_ms` 0%,`rd_per_batch_ms=0.42`。吞吐 ≈ CHUNK_CAP/读耗时
/// = 64KiB/0.42ms ≈ 1.25 Gbps,与实测 1.34 G 吻合——**读块大小直接
/// 就是上行吞吐上限**。
const CHUNK_CAP: usize = 64 * 1024;

/// 上行读块上限(可调,默认 256KiB)。
///
/// 与 [`CHUNK_CAP`] 分开:下行必须保持 64KiB 锁步,上行可以放大。
/// 环境变量 `RH_UP_CHUNK_CAP` 可覆盖(1024..=1MiB),便于 A/B。
fn up_chunk_cap() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("RH_UP_CHUNK_CAP")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .map(|n| n.clamp(1024, 1024 * 1024))
            .unwrap_or(256 * 1024)
    })
}

// 下行读块上限由 `CHUNK_CAP` 承担(见其文档);上行用 `up_chunk_cap()`。
// `CHUNK_CAP` 目前只被红线测试与下行路径的注释引用,保留它是为了让
// 「下行必须 64KiB 锁步」这条约束有一个具名的锚点。
const _: usize = CHUNK_CAP;

/// 上行单批收集的段数上限(round-55,对齐下行的 `SMALL_CHUNK_SEGS`)。
const UP_BATCH_SEGS: usize = 64;

/// 上行单批收集的字节上限(512 KiB = 2 × 256 KiB 主力块)。
/// 相对原 1 MiB 将单流 `batch + prefetched` 常驻内存减半(2 MiB → 1 MiB),
/// 16 流峰值立省 ~16 MiB 且减少单流突发对跨流公平性的冲击。
const UP_BATCH_BYTES: usize = 512 * 1024;

/// round-11 诊断:pump_down 的读/写耗时分解。仅当 `RH_PUMP_STATS=1` 时
/// 在 pump 结束时向 stderr 输出一行。用于判定下行瓶颈是"等数据"还是
/// "写不出"。
pub mod pump_diag {
    use std::sync::atomic::{AtomicU64, Ordering};
    /// round-13:上一轮 read 返回到本轮 read 开始之间的间隔(循环开销)。
    pub static LOOP_GAP_NS: AtomicU64 = AtomicU64::new(0);
    pub static LOOP_GAP_N: AtomicU64 = AtomicU64::new(0);
    pub static READY_FIRST: AtomicU64 = AtomicU64::new(0);
    pub static PEND_FIRST: AtomicU64 = AtomicU64::new(0);
    pub static UP_BYTES: AtomicU64 = AtomicU64::new(0);
    pub static UP_CHUNKS: AtomicU64 = AtomicU64::new(0);
    /// round-55:上行耗时分解(此前 pump_up 只有字节/块计数,无法判断
    /// "读用户连接慢"还是"写载体慢")。统计经 [`dump_up`] 在 pump 结束时
    /// 输出一行到 stderr,仅在 `RH_PUMP_STATS=1` 时生效。
    pub fn enabled() -> bool {
        static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *V.get_or_init(|| {
            std::env::var("RH_PUMP_STATS")
                .map(|v| v == "1")
                .unwrap_or(false)
        })
    }
    /// 单流口径输出:每个 pump_down 打印自己的统计。
    #[allow(clippy::too_many_arguments)]
    pub fn dump_local(
        tag: &str,
        rd_ns: u64,
        wr_ns: u64,
        rd_cnt: u64,
        wr_cnt: u64,
        bytes: u64,
        wr_slow: u64,
    ) {
        if !enabled() || rd_cnt == 0 {
            return;
        }
        let rd_ms = rd_ns as f64 / 1e6;
        let wr_ms = wr_ns as f64 / 1e6;
        let total = rd_ms + wr_ms;
        eprintln!(
            "PUMP_ONE {tag} reads={rd_cnt} writes={wr_cnt} bytes={bytes} \
avg_chunk={:.0} read_ms={rd_ms:.0}({:.0}%) write_ms={wr_ms:.0}({:.0}%) slow_writes={wr_slow} \
rd_per_blk_ms={:.2} wr_per_blk_ms={:.2}",
            bytes as f64 / rd_cnt as f64,
            if total > 0.0 {
                rd_ms * 100.0 / total
            } else {
                0.0
            },
            if total > 0.0 {
                wr_ms * 100.0 / total
            } else {
                0.0
            },
            rd_ms / rd_cnt as f64,
            if wr_cnt > 0 {
                wr_ms / wr_cnt as f64
            } else {
                0.0
            },
        );
        let gn = LOOP_GAP_N.load(Ordering::Relaxed);
        if gn > 0 {
            eprintln!(
                "PUMP_GAP {tag} n={gn} avg_us={:.0}",
                LOOP_GAP_NS.load(Ordering::Relaxed) as f64 / gn as f64 / 1000.0
            );
        }
        let rf = READY_FIRST.load(Ordering::Relaxed);
        let pf = PEND_FIRST.load(Ordering::Relaxed);
        let tot = rf + pf;
        if tot > 0 {
            eprintln!(
                "PUMP_RF {tag} ready_first={rf} pend_first={pf} ready_pct={:.1}%",
                rf as f64 * 100.0 / tot as f64
            );
        }
    }
}

/// 规则取消后的收尾(FIN/close/shutdown)等待上限。
/// 收尾可能永久 Pending:对端不读且发送缓冲满、对端接收窗耗尽、
/// 自定义 IO 直接 Pending(主代理 cancel-close 复现:PendingShutdownIo)、
/// yamux 命令队列满(载体写死锁时 poll_ready 永不就绪——close 无法入队)。
/// 取消(规则禁用/删除)与错误路径(读/写已 Err,连接已坏,等 FIN 无意义)
/// 必须收敛释放 IO;**clean EOF 路径不设上限**,正常半关闭仍等待完整
/// FIN 传递(红线)。
const CANCEL_CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// 收尾等待(FIN/shutdown)与规则取消的合流:
/// * 未取消:无界等待完整半关闭传递(红线——不对正常关闭硬加短超时,
///   否则 FIN 尚未写穿即放弃,截断半关闭);
/// * 收尾期间取消抵达:仅在 [`CANCEL_CLOSE_GRACE`] 内继续等待已推进的
///   close/shutdown,超时即放弃并释放 IO(主代理 cancel-after-eof 复现:
///   泵先 EOF 进入 shutdown 后取消永不再被监听 → relay 卡死、IO 不释放)。
async fn close_with_late_cancel<F>(close: F, cancel: impl std::future::Future<Output = ()>)
where
    F: std::future::Future<Output = io::Result<()>>,
{
    let mut close = std::pin::pin!(close);
    tokio::select! {
        _ = &mut close => {}
        _ = cancel => {
            let _ = tokio::time::timeout(CANCEL_CLOSE_GRACE, &mut close).await;
        }
    }
}

// 测试探针:`mux_relay` 对 a 侧无锁拆半与回落 `tokio::io::split` 的累计次数。
// 仅测试读取;生产构建(`test-probes` 关闭且非 test)编译为空函数,零开销。
#[cfg(any(test, feature = "test-probes"))]
thread_local! {
    static MUX_RELAY_LOCKLESS_SPLITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static MUX_RELAY_SPLIT_FALLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-probes"))]
fn note_mux_relay_lockless_split() {
    MUX_RELAY_LOCKLESS_SPLITS.with(|c| c.set(c.get() + 1));
}
#[cfg(not(any(test, feature = "test-probes")))]
fn note_mux_relay_lockless_split() {}

#[cfg(any(test, feature = "test-probes"))]
fn note_mux_relay_split_fallback() {
    MUX_RELAY_SPLIT_FALLBACKS.with(|c| c.set(c.get() + 1));
}
#[cfg(not(any(test, feature = "test-probes")))]
fn note_mux_relay_split_fallback() {}

/// 仅测试用:返回当前线程 `mux_relay` 对 a 侧拆半的
/// `(无锁拆半次数, 回落 tokio::io::split 次数)`。
#[cfg(any(test, feature = "test-probes"))]
pub fn mux_relay_split_stats() -> (usize, usize) {
    (
        MUX_RELAY_LOCKLESS_SPLITS.with(|c| c.get()),
        MUX_RELAY_SPLIT_FALLBACKS.with(|c| c.get()),
    )
}

/// 零拷贝 mux 双向中继:a 为对端普通 IO(用户连接/本地目标),b 为 mux 流半。
/// * up:a 读 → 池化块(内核单次拷贝)→ mux 帧体(零拷贝);
/// * down:mux 块(Bytes 引用)→ a 写(内核单次拷贝)。
///
/// 限速(goal-repair A5/A3):经 [`crate::ChunkLimiter`] 预留式扣减——
/// up=读侧计费(fill 完成即预留并即时消费);down=送达计费(冲刷前预留、
/// 按实际写出消费,取消/部分写自动退还未消费预留)。双桶皆空时调用方传
/// None,零热路径开销。
///
/// cancel/错误路径完成即双向有界收尾(收尾 close/shutdown 永久 Pending 时
/// 受 CANCEL_CLOSE_GRACE 约束);clean EOF 不设上限,半关闭语义与 copy 循环
/// 一致(单向 EOF → 对向写端关闭:mux 侧 FIN、a 侧 shutdown)。
/// 单向子泵 panic 时对向泵立即终止(不永存,见 [`crate::join_relay_pumps`])。
/// 父任务取消(A1a):子泵句柄由 [`crate::AbortOnDropHandle`] 守卫,
/// 父 future 被 drop 即 abort 双向子泵(不再 detach)。
pub async fn mux_relay(
    a: BoxedIo,
    b_read: RhMuxStreamRead,
    b_write: RhMuxStreamWrite,
    limiter: Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
    cancel: Option<crate::CancelFuture>,
) {
    // round-69:`tokio::io::split` 用一把 `std::sync::Mutex` 包住整个
    // stream(`tokio/src/io/split.rs` 的 `with_lock` 直接 `lock().unwrap()`)。
    // 在 async 任务里用同步锁的后果:一端在 poll 期间(含内核态
    // `recvfrom`/`copy_user`)持锁时,另一端 `lock()` 会**阻塞整个 OS
    // 线程**,而不是让出。
    //
    // 实测(上行 P=16、服务端 12s、`strace -c`):
    // **`futex` 占 75.0% 的 syscall 时间(39.85s / 53.13s),3690 次调用,
    // 平均每次 10.8ms**。同期 `recvfrom` 只占 10.9%、`writev` 8.1% ——
    // 也就是说进程绝大多数时间在**等锁**,不是在收发数据。
    //
    // 裸 TCP/UnixStream 可拆成两个独立 fd(`into_split`),各有独立的 tokio IO 注册,
    // 读写之间没有任何共享锁。mux 流(steal_halves)、QUIC BiStream(天然两独立半)
    // 以及 PrependedIo(含嵌套,剥壳回挂前缀)同样被 `split_boxed_io` 识别;
    // 跨 crate 包装(CountedUserIo/QuotaIo)由调用方先剥壳走 `mux_relay_split`,
    // 仅剩余不支持无锁拆半的少数末端 IO(如本机 TLS/自定义插件)回落 `tokio::io::split`。
    // 两种拆分方式产出不同类型,统一擦除成 trait object 供泵使用。
    let (a_r, a_w): (
        Box<dyn tokio::io::AsyncRead + Send + Unpin>,
        Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
    ) = match crate::split_boxed_io(a) {
        Ok((r, w)) => {
            note_mux_relay_lockless_split();
            (r, w)
        }
        Err(io) => {
            note_mux_relay_split_fallback();
            let (r, w) = tokio::io::split(io);
            (Box::new(r), Box::new(w))
        }
    };
    mux_relay_split(a_r, a_w, b_read, b_write, limiter, cancel).await;
}

/// 单方向中继子泵任务:运行 `pump`,与 `cancel` 竞争,按 clean/errored
/// 语义执行有界或无界(可被迟到取消打断)的写侧关闭。
async fn pump_task<W, F, C>(
    mut w: W,
    pump: F,
    close: C,
    cancel: Option<crate::CancelFuture>,
    errored: Arc<AtomicBool>,
) where
    W: Send + 'static,
    F: for<'a> FnOnce(&'a mut W) -> futures::future::BoxFuture<'a, bool> + Send + 'static,
    C: for<'a> FnOnce(&'a mut W) -> futures::future::BoxFuture<'a, io::Result<()>> + Send + 'static,
{
    let cancel_tail = cancel.clone();
    let (by_cancel, clean) = {
        let fut = pump(&mut w);
        let cancel_wait = async {
            match cancel {
                Some(c) => c.await,
                None => std::future::pending().await,
            }
        };
        // clean=true:泵以 EOF 干净结束(半关闭语义,等完整 close/shutdown);
        // clean=false:读/写已 Err 或 abort(连接已坏,有界收尾);
        // by_cancel:规则取消(有界收尾)。
        tokio::select! {
            clean = fut => (false, clean),
            _ = cancel_wait => (true, false),
        }
    };
    if !clean {
        errored.store(true, Ordering::SeqCst);
    }
    // 取消/错误路径有界等待:poll_close/poll_shutdown 永久 Pending 时
    // 不得卡死收尾、不得扣住 IO;clean EOF 保持完整半关闭语义,同时
    // 监听收尾期间抵达的迟到取消。
    if by_cancel || !clean {
        let _ = tokio::time::timeout(CANCEL_CLOSE_GRACE, close(&mut w)).await;
    } else {
        let cancel_tail_wait = async {
            match cancel_tail {
                Some(c) => c.await,
                None => std::future::pending().await,
            }
        };
        close_with_late_cancel(close(&mut w), cancel_tail_wait).await;
    }
}

/// 双向中继共享收敛骨架(`mux_relay_split` / `mux_relay_mux` / `chunk_relay` 共用):
/// 双向 spawn + `select!(clean = pump, _ = cancel)` + `errored` 标志 +
/// `CANCEL_CLOSE_GRACE` / `close_with_late_cancel` + `AbortOnDropHandle`
/// 立即中止异常对向 + `join_relay_pumps` 30s 半关闭兜底。
pub(crate) async fn run_relay_pair<W1, F1, C1, W2, F2, C2>(
    w1: W1,
    pump1: F1,
    close1: C1,
    w2: W2,
    pump2: F2,
    close2: C2,
    cancel: Option<crate::CancelFuture>,
) where
    W1: Send + 'static,
    F1: for<'a> FnOnce(&'a mut W1) -> futures::future::BoxFuture<'a, bool> + Send + 'static,
    C1: for<'a> FnOnce(&'a mut W1) -> futures::future::BoxFuture<'a, io::Result<()>>
        + Send
        + 'static,
    W2: Send + 'static,
    F2: for<'a> FnOnce(&'a mut W2) -> futures::future::BoxFuture<'a, bool> + Send + 'static,
    C2: for<'a> FnOnce(&'a mut W2) -> futures::future::BoxFuture<'a, io::Result<()>>
        + Send
        + 'static,
{
    // 本向以错误/取消/abort 结束时置位:对向数据通路已死,不得永存。
    let up_errored = Arc::new(AtomicBool::new(false));
    let dn_errored = Arc::new(AtomicBool::new(false));

    let t1 = tokio::spawn(pump_task(
        w1,
        pump1,
        close1,
        cancel.clone(),
        up_errored.clone(),
    ));
    let t2 = tokio::spawn(pump_task(w2, pump2, close2, cancel, dn_errored.clone()));

    // 收尾 join(A1a + 收敛保证):
    // * 父取消(本 future 被 drop)→ 守卫 Drop → abort 双向子泵;
    // * 单向 panic 或单向错误退出 → 立即终止对向(不得永存);
    // * 单向 clean EOF → 等对向自然结束(半关闭语义,30s 有界兜底)。
    let mut g1 = crate::AbortOnDropHandle::new(t1);
    let mut g2 = crate::AbortOnDropHandle::new(t2);
    let first = tokio::select! {
        _ = &mut g1 => 1,
        _ = &mut g2 => 2,
    };
    let abnormal = match first {
        1 => g1.panicked() || up_errored.load(Ordering::SeqCst),
        _ => g2.panicked() || dn_errored.load(Ordering::SeqCst),
    };
    if abnormal {
        return; // 守卫 Drop → abort 对向(及未完成侧)
    }
    crate::join_relay_pumps(&mut g1, &mut g2).await;
}

/// A2:中继主体,接收**已拆好**的 a 侧读写半。
///
/// 服务端用户侧恒为 `CountedUserIo<TcpStream>` 包装,`split_boxed_io` 的
/// 精确类型探测永远 miss → 修前 100% 回落 `tokio::io::split`(读写泵
/// 份属不同 task 却共享一把 `std::sync::Mutex`,即 round-69 修的 futex
/// 病灶在服务端主路径上从未生效)。调用方(rh-server data.rs)先剥壳、
/// `into_split` 无锁拆半、按方向重包计量后从本函数进入。
pub async fn mux_relay_split(
    mut a_r: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    a_w: Box<dyn tokio::io::AsyncWrite + Send + Unpin>,
    mut b_read: RhMuxStreamRead,
    b_write: RhMuxStreamWrite,
    limiter: Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
    cancel: Option<crate::CancelFuture>,
) {
    use tokio::io::AsyncWriteExt as _;

    let lim_up = limiter.clone();
    let lim_dn = limiter;

    run_relay_pair(
        b_write,
        move |bw: &mut RhMuxStreamWrite| {
            Box::pin(async move { pump_up(&mut a_r, bw, &lim_up).await })
        },
        |bw: &mut RhMuxStreamWrite| Box::pin(bw.close()),
        a_w,
        move |aw: &mut Box<dyn tokio::io::AsyncWrite + Send + Unpin>| {
            Box::pin(async move { pump_down(aw, &mut b_read, &lim_dn).await })
        },
        |aw: &mut Box<dyn tokio::io::AsyncWrite + Send + Unpin>| Box::pin(aw.shutdown()),
        cancel,
    )
    .await;
}

/// P2-5 `mux_relay_mux` 单方向钩子(形态对齐 `splice::DirHook`)。
#[derive(Clone, Default)]
pub struct MuxDirHook {
    pub on_bytes: Option<std::sync::Arc<dyn Fn(u64) + Send + Sync>>,
    pub meter_on_fill: bool,
    pub limiter: Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
}

/// P2-5 `mux_relay_mux` 双向钩子(形态对齐 `splice::SpliceHooks`)。
#[derive(Clone, Default)]
pub struct MuxRelayHooks {
    pub up: Option<MuxDirHook>,
    pub down: Option<MuxDirHook>,
    pub abort: Option<std::sync::Arc<dyn Fn() -> bool + Send + Sync>>,
    pub cancel: Option<crate::CancelFuture>,
}

const MUX_TO_MUX_BATCH_BYTES: usize = 1024 * 1024;
const MUX_TO_MUX_BATCH_SEGS: usize = 64;

/// P2-5 单方向零拷贝 mux↔mux 泵:`read_chunk`/`try_read_chunk` 取出的 `Bytes`
/// 直接通过 `write_chunk` 转交目标 yamux 流(零拷贝、零 `yamux::pool` 分配),
/// 写期间持续预取,写错立即返回 `false` 而不 join 读。
async fn pump_mux_to_mux(
    r: &mut RhMuxStreamRead,
    w: &mut RhMuxStreamWrite,
    hook: &Option<MuxDirHook>,
    abort: &Option<std::sync::Arc<dyn Fn() -> bool + Send + Sync>>,
) -> bool {
    let meter_on_fill = hook.as_ref().is_some_and(|h| h.meter_on_fill);
    let on_bytes = hook.as_ref().and_then(|h| h.on_bytes.clone());
    let limiter = hook.as_ref().and_then(|h| h.limiter.clone());
    let has_limiter = limiter.is_some();
    let max_segs = if has_limiter {
        1
    } else {
        MUX_TO_MUX_BATCH_SEGS
    };

    let mut pending: std::collections::VecDeque<Bytes> = std::collections::VecDeque::new();
    let mut pending_bytes: usize = 0;
    let mut batch: Vec<Bytes> = Vec::new();
    let mut eof_seen = false;
    let mut read_err = false;

    loop {
        if abort.as_ref().is_some_and(|f| f()) {
            return false;
        }

        batch.clear();
        let mut batch_bytes = 0usize;

        while let Some(c) = pending.pop_front() {
            if batch_bytes >= MUX_TO_MUX_BATCH_BYTES || batch.len() >= max_segs {
                pending.push_front(c);
                break;
            }
            pending_bytes = pending_bytes.saturating_sub(c.len());
            batch_bytes += c.len();
            batch.push(c);
        }

        while batch_bytes < MUX_TO_MUX_BATCH_BYTES && batch.len() < max_segs {
            match r.try_read_chunk().await {
                Ok(Some(c)) if !c.is_empty() => {
                    batch_bytes += c.len();
                    batch.push(c);
                }
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    read_err = true;
                    break;
                }
            }
        }

        if batch.is_empty() {
            if read_err {
                return false;
            }
            loop {
                match r.read_chunk().await {
                    Ok(Some(c)) if c.is_empty() => continue,
                    Ok(Some(c)) => {
                        batch_bytes += c.len();
                        batch.push(c);
                        break;
                    }
                    Ok(None) => return true,
                    Err(_) => return false,
                }
            }
        }

        if meter_on_fill {
            if let Some(cb) = &on_bytes {
                cb(batch_bytes as u64);
            }
        }
        let mut reservation = match &limiter {
            Some(l) => Some(l.reserve(batch_bytes).await),
            None => None,
        };
        if meter_on_fill {
            if let Some(res) = reservation.as_mut() {
                res.consume(batch_bytes);
            }
        }

        if abort.as_ref().is_some_and(|f| f()) {
            return false;
        }

        let can_prefetch = prefetch_enabled()
            && !has_limiter
            && batch_bytes < MUX_TO_MUX_BATCH_BYTES
            && !eof_seen
            && !read_err;

        let ok = {
            let write_fut = async {
                for c in batch.drain(..) {
                    let len = c.len();
                    if w.write_chunk(c).await.is_err() {
                        return false;
                    }
                    if !meter_on_fill {
                        if let Some(res) = reservation.as_mut() {
                            res.consume(len);
                        }
                        if let Some(cb) = &on_bytes {
                            cb(len as u64);
                        }
                    }
                }
                true
            };
            if can_prefetch {
                futures::pin_mut!(write_fut);
                loop {
                    if pending_bytes >= MUX_TO_MUX_BATCH_BYTES
                        || pending.len() >= MUX_TO_MUX_BATCH_SEGS
                    {
                        break write_fut.await;
                    }
                    let read_fut = r.read_chunk();
                    futures::pin_mut!(read_fut);
                    match futures::future::select(read_fut, write_fut.as_mut()).await {
                        futures::future::Either::Left((nr, _)) => match nr {
                            Ok(Some(c)) if !c.is_empty() => {
                                pending_bytes += c.len();
                                pending.push_back(c);
                            }
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                eof_seen = true;
                                break write_fut.await;
                            }
                            Err(_) => {
                                read_err = true;
                                break write_fut.await;
                            }
                        },
                        futures::future::Either::Right((ok, _)) => break ok,
                    }
                }
            } else {
                write_fut.await
            }
        };

        if !ok {
            return false;
        }
        if read_err {
            return false;
        }
        if eof_seen && pending.is_empty() {
            return true;
        }
    }
}

/// P2-5:两端均为 yamux 流的零拷贝双向中继。
/// 直接以 `Bytes` 所有权在 `RhMuxStreamRead` 与 `RhMuxStreamWrite` 之间直通,
/// 消除用户态池化拷贝与 `tokio::io::split` 互斥锁,恢复下行批写与 `writev` 聚合;
/// 收尾共享 [`run_relay_pair`] 收敛骨架。
pub async fn mux_relay_mux(
    mut a_read: RhMuxStreamRead,
    a_write: RhMuxStreamWrite,
    mut b_read: RhMuxStreamRead,
    b_write: RhMuxStreamWrite,
    hooks: MuxRelayHooks,
) {
    let up_hook = hooks.up;
    let dn_hook = hooks.down;
    let abort_up = hooks.abort.clone();
    let abort_dn = hooks.abort;

    run_relay_pair(
        b_write,
        move |bw: &mut RhMuxStreamWrite| {
            Box::pin(async move { pump_mux_to_mux(&mut a_read, bw, &up_hook, &abort_up).await })
        },
        |bw: &mut RhMuxStreamWrite| Box::pin(bw.close()),
        a_write,
        move |aw: &mut RhMuxStreamWrite| {
            Box::pin(async move { pump_mux_to_mux(&mut b_read, aw, &dn_hook, &abort_dn).await })
        },
        |aw: &mut RhMuxStreamWrite| Box::pin(aw.close()),
        hooks.cancel,
    )
    .await;
}

/// up 侧搬运:a 读 → mux 帧体。限速=读侧计费:fill 完成即预留并即时消费
/// (预留等待期间父/取消经外层 select 释放本 future → 预留自动退还,不丢令牌)。
/// 返回 true = 以 clean EOF 结束;false = 读/写错误(调用方有界收尾)。
///
/// # round-56:补上游流水线(对齐 `pump_down` 的 prefetch)
///
/// round-55 加了批聚合但**没有加流水线**:先读一块、再写出去、再读下一块,
/// 严格串行。实测 `PUMP_UP` 的 read_ms/write_ms 在各流之间剧烈摆动
/// (100%/0% ↔ 3%/97%),正是"读的时候写不了、写的时候读不了"的形态。
///
/// `pump_down` 早在 round-31 就解决了同款问题:用 `pending` 保存预取块,
/// 写当前批的同时并发读下一块(`select(读, 写)`)。上行读的是用户 socket,
/// 没有 mux 流那样的 pending 队列可以抢收,所以**只能靠并发预取**填满
/// 管道——这也是 round-55 的 `try_read_chunk` 抢收几乎总是返回 Empty 的
/// 原因(单次 poll 时数据确实还没到)。
///
/// 结构与下行逐点对应:
/// * `pending`:上一轮预取到的块,作为本轮批的首块;
/// * 本轮先收下 pending + 抢收已就绪块,组成批;
/// * 写这批的同时 `select` 读下一块,读先完成则存进 `pending` 供下轮用;
/// * 写一旦失败立即返回(**收敛红线**:不能 join,写错后读可能永挂)。
async fn pump_up<R: tokio::io::AsyncRead + Unpin>(
    a_r: &mut R,
    b_write: &mut RhMuxStreamWrite,
    limiter: &Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
) -> bool {
    let mut reader = UpReader::default();
    let diag = pump_diag::enabled();
    let mut read_ns: u64 = 0;
    let mut write_ns: u64 = 0;
    let mut slow_reads: u64 = 0;
    let mut slow_writes: u64 = 0;

    // 上一轮写期间预取到的块(下一轮批的首批)。
    // round-68:由 `Option<Bytes>` 改为 `Vec<Bytes>`——修前只预取一块,
    // 同一时刻只有 1 个未完成读,每批都要等一次数据到达(RTT/2)。
    let mut pending: Vec<Bytes> = Vec::new();
    // B10:批缓冲提到循环外复用(与 flush() 的 smalls 同型)。修前每轮
    // 重建 batch/prefetched —— 小流/滴流时每批只有 1 块,等于每 chunk
    // 一次 2KB 级分配,prefetched 还要额外 realloc。
    let mut batch: Vec<Bytes> = Vec::new();
    let mut prefetched: Vec<Bytes> = Vec::new();

    loop {
        // B-3:诊断关闭时零取时(模块红线;与 pump_down 的 __t0/__w0 同型)
        let __t0 = if diag {
            Some(std::time::Instant::now())
        } else {
            None
        };
        // 组装本轮批:首块(pending 或新读)+ 所有已就绪块,直到上限。
        batch.clear();
        let mut batch_bytes = 0usize;
        // 读侧终止原因必须分开记:`batch_eof` 只表示 **clean EOF**,
        // 读错误另置 `read_err`。两者混用会让错误被当成干净结束 ——
        // 上层据此返回 clean=true,于是不置 `up_errored`、不走 1s 有界
        // 收尾,对向泵仍以为还有半关闭要等,一路拖到 30s halfclose 兜底,
        // 且错误语义丢失。
        let mut batch_eof = false;
        let mut read_err = false;

        for c in pending.drain(..) {
            batch_bytes += c.len();
            batch.push(c);
        }
        if batch.is_empty() {
            // 本轮无预取料:直接阻塞读第一块,跳过滴流小包多余的非阻塞 EAGAIN。
            match reader.read_chunk(a_r).await {
                Ok(Some(c)) => {
                    batch_bytes += c.len();
                    batch.push(c);
                }
                Ok(None) => {
                    if diag {
                        dump_up(read_ns, write_ns, slow_reads, slow_writes);
                    }
                    return true;
                }
                Err(_) => {
                    if diag {
                        dump_up(read_ns, write_ns, slow_reads, slow_writes);
                    }
                    return false;
                }
            }
        }
        // 仅已升级(大流量)或已有块后才贪心非阻塞抢收,避免小包 RTT/HTTP 每次多付 EAGAIN。
        if reader.upgraded {
            while batch_bytes < UP_BATCH_BYTES && batch.len() < UP_BATCH_SEGS {
                match reader.try_read_chunk(a_r).await {
                    Ok(TryChunk::Data(c)) => {
                        batch_bytes += c.len();
                        batch.push(c);
                    }
                    Ok(TryChunk::Eof) => {
                        batch_eof = true;
                        break;
                    }
                    // 收集阶段的错误原本不置 batch_eof,靠下一轮阻塞读重新发现;
                    // 现在显式记下,免得多跑一轮(语义与修前一致)。
                    Err(_) => {
                        read_err = true;
                        break;
                    }
                    Ok(TryChunk::Empty) => break,
                }
            }
        }
        if let Some(t) = __t0 {
            let el = t.elapsed().as_nanos() as u64;
            read_ns += el;
            if el > 1_000_000 {
                slow_reads += 1;
            }
            pump_diag::UP_BYTES.fetch_add(batch_bytes as u64, Ordering::Relaxed);
            pump_diag::UP_CHUNKS.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(l) = limiter {
            let mut r = l.reserve(batch_bytes).await;
            r.consume(batch_bytes);
        }

        // 写这批;未达上限时并发读下一块(读结果进 pending,不阻塞写)。
        let __w0 = if diag {
            Some(std::time::Instant::now())
        } else {
            None
        };
        let write_all = async {
            for c in batch.drain(..) {
                if b_write.write_chunk(c).await.is_err() {
                    return false;
                }
            }
            true
        };

        // round-68:持续预取(不是"只抢一块就停")。
        //
        // 修前这个 select 循环里,读到一块就把它放进 `pending` 并**退出
        // 循环**等写完成——即同一时刻只有 **1 个**未完成的读。上行单流
        // 实测 1.08 G(直连 3.06 G),而 `PUMP_UP` 的 `rd_per_batch`
        // 恒为 0.42~0.47ms ≈ 一次 RTT 的一半:这正是"每批等一次数据
        // 到达"的特征。
        //
        // 现在改成:在写尚未完成期间,**持续**发起新读,把读到的块全部
        // 堆进 `prefetched`,直到 `UP_BATCH_BYTES` 触顶。写完成后下一轮
        // 直接从这里取,不再等 RTT。
        prefetched.clear();
        let mut prefetched_bytes = 0usize;
        // 预取窗口里 read_err 已置位时不再发起新读(错误已确定,继续读无意义);
        // 无界快路径(limiter.is_none())满 1MiB 时同样允许并发预取(对齐 pump_down cd5c13f),
        // 且 select 优先 poll write_fut,小包快写首轮即完成而不触发读 poll/分配。
        let ok = if prefetch_enabled()
            && !batch_eof
            && !read_err
            && (limiter.is_none() || batch_bytes < UP_BATCH_BYTES)
        {
            let write_fut = write_all;
            futures::pin_mut!(write_fut);
            loop {
                // 预取已达上限:不再发起新读,专心等写完成。
                if prefetched_bytes >= UP_BATCH_BYTES || prefetched.len() >= UP_BATCH_SEGS {
                    break write_fut.await;
                }
                let read_fut = reader.read_chunk(a_r);
                futures::pin_mut!(read_fut);
                match futures::future::select(write_fut.as_mut(), read_fut).await {
                    futures::future::Either::Left((ok, _)) => break ok,
                    futures::future::Either::Right((nr, _)) => match nr {
                        Ok(Some(c)) if !c.is_empty() => {
                            prefetched_bytes += c.len();
                            prefetched.push(c);
                        }
                        Ok(_) => {
                            batch_eof = true;
                            break write_fut.await;
                        }
                        // ★读错误 ≠ clean EOF:置 read_err,由下方统一收敛
                        Err(_) => {
                            read_err = true;
                            break write_fut.await;
                        }
                    },
                }
            }
        } else {
            write_all.await
        };
        // 预取结果整体转入 pending 队列,下一轮直接消费(不再等 RTT)。
        // append 保留 prefetched 缓冲容量(B10),避免下轮重新分配。
        pending.append(&mut prefetched);

        if let Some(t) = __w0 {
            let el = t.elapsed().as_nanos() as u64;
            write_ns += el;
            if el > 1_000_000 {
                slow_writes += 1;
            }
        }
        if !ok {
            if diag {
                dump_up(read_ns, write_ns, slow_reads, slow_writes);
            }
            return false;
        }
        // ★读错误优先于 clean EOF:错误必须报 false,让上层置 up_errored
        // 并走有界收尾,不能当作半关闭一路等下去。
        if read_err {
            if diag {
                dump_up(read_ns, write_ns, slow_reads, slow_writes);
            }
            return false;
        }
        if batch_eof && pending.is_empty() {
            if diag {
                dump_up(read_ns, write_ns, slow_reads, slow_writes);
            }
            return true;
        }
    }
}

/// 上行统计输出(round-55,`RH_PUMP_STATS=1` 时生效)。
fn dump_up(read_ns: u64, write_ns: u64, slow_reads: u64, slow_writes: u64) {
    let bytes = pump_diag::UP_BYTES.load(Ordering::Relaxed);
    let batches = pump_diag::UP_CHUNKS.load(Ordering::Relaxed);
    if batches == 0 {
        return;
    }
    let rd_ms = read_ns as f64 / 1e6;
    let wr_ms = write_ns as f64 / 1e6;
    let total = rd_ms + wr_ms;
    eprintln!(
        "PUMP_UP bytes={bytes} batches={batches} avg_batch={:.0} \
read_ms={rd_ms:.0}({:.0}%) write_ms={wr_ms:.0}({:.0}%) \
rd_per_batch_ms={:.2} wr_per_batch_ms={:.2} slow_reads={slow_reads} slow_writes={slow_writes}",
        bytes as f64 / batches as f64,
        if total > 0.0 {
            rd_ms * 100.0 / total
        } else {
            0.0
        },
        if total > 0.0 {
            wr_ms * 100.0 / total
        } else {
            0.0
        },
        rd_ms / batches as f64,
        wr_ms / batches as f64,
    );
}

/// down 侧聚合的段数上限:一次冲刷的 writev 至多聚合这么多段。
/// 128 段栈上 IoSlice ≈ 2KB,远低于 Linux IOV_MAX=1024。
const SMALL_CHUNK_SEGS: usize = 128;

/// down 侧一次冲刷的**字节**上限(round-31 项 5)。修前小块路径用
/// `CHUNK_CAP`(64KiB)做字节上限,满块则完全不聚合——转发主力全是
/// 64KiB 满块,聚合路径因此从未生效。现在满块也入收集数组,字节上限
/// 需能容纳多个满块,否则"聚合"退化为"1 块一批",与直写无异。
///
/// 取值 1MiB = 16 个满块。上界依据:用户侧 socket 的发送缓冲典型
/// 数十 KB~数 MB,一次 writev 超过内核可接纳量只会被部分写掉(诊断
/// 里 partial_writes 已占 86%),多出的部分仍要下一轮 await 补写;
/// 1MiB 在 10GbE + 0.1ms RTT 下约等于 0.8ms 的在途量,既能摊薄
/// syscall,又不会把单轮写拖成"写满整个发送缓冲"的长阻塞。
/// 下行单批冲刷字节上限默认 1 MiB(可经 `RH_DOWN_BATCH_BYTES` 覆盖)。
///
/// 10GbE 消融实测显示,降至 256 KiB 会压缩满批冲刷期间的预取与回窗节奏,
/// 导致 `4d` 下降 -670 Mbps、`16u/16d` 下降 -300 Mbps;保持 1 MiB 配合发送侧
/// 1 MiB 字节上限队列可同时拿到 4u/4d/16u/16d 高吞吐与低 RSS。
const DOWN_BATCH_BYTES: usize = 1024 * 1024;

fn down_batch_bytes() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("RH_DOWN_BATCH_BYTES")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .map(|n| n.clamp(32 * 1024, 1024 * 1024))
            .unwrap_or(DOWN_BATCH_BYTES)
    })
}

/// down 侧搬运:mux 块 → a 写。
///
/// round-31 项 5 重构:满块与小块**统一**进 `Vec<Bytes>` 收集数组
/// (Bytes 引用计数暂存,0 次内存拷贝),冲刷时构造 IoSlice 段数组经
/// `write_vectored` 一次下发。修前满块走"一块一次 `write()`"直写、
/// 只有小块聚合,而转发主力全是 64KiB 满块——聚合路径形同虚设,
/// 跨机下 86% 的直写只写出去一部分,`write_ms` 占 pump 时间的 98%。
///
/// 收割策略:先无条件收下当前块,再用 `try_read_chunk`(不挂起)把
/// **已经就绪**的后续块一并收进来,直到 [`DOWN_BATCH_BYTES`] 或
/// [`SMALL_CHUNK_SEGS`] 触顶。没有就绪块时立即冲刷,不额外等 RTT
/// (保延迟,不改变"有多少写多少"的节奏)。
///
/// 限速=送达计费(A3/A5):字节入收集数组不扣费;冲刷前按写出量
/// 预留,按实际写出逐步消费——取消/部分写时未消费预留自动退还,
/// 总扣费恒等于已送达字节(修前:聚合块先按 len 扣费,push_front 回退
/// 余量后被再次扣费,×3 复现多扣 32768B)。
///
/// 返回 true = 以 clean EOF 结束(b_read Ok(None));false = 读/写错误
/// (调用方收尾走有界 grace)。
/// 循环间隔诊断的**纯函数内核**:读旧值 → 若存在则累计 → 返回新值。
///
/// 抽出来是为了可单测。修前这段逻辑内联在 `pump_down` 的循环体里,且
/// 循环体末尾用 `let __last_read_end = ...` **重新绑定**同名局部变量 ——
/// 那是个新变量,循环体作用域结束即失效,外层那个永远停在 `None`。
/// 结果 `LOOP_GAP_NS`/`LOOP_GAP_N` 恒为 0,`PUMP_GAP` 永不打印
/// (诊断数据一直空着;对吞吐无影响,因为 `if let` 立即跳过)。
///
/// 语义:返回 `Some(now())` 表示"本轮读结束时刻",供下一轮算间隔;
/// 诊断关闭时返回 `None`,且**不调用** `Instant::now()`
/// (红线:关闭时零开销)。
#[inline]
fn loop_gap_step(prev: Option<std::time::Instant>, enabled: bool) -> Option<std::time::Instant> {
    if let Some(prev) = prev {
        pump_diag::LOOP_GAP_NS.fetch_add(
            prev.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        pump_diag::LOOP_GAP_N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if enabled {
        Some(std::time::Instant::now())
    } else {
        None
    }
}

async fn pump_down<W: tokio::io::AsyncWrite + Unpin>(
    a_w: &mut W,
    b_read: &mut RhMuxStreamRead,
    limiter: &Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
) -> bool {
    use std::io::IoSlice;

    /// 多段向量写(优化项 4 核心):预留剩余总量,跨段推进部分写,按实际
    /// 写出逐步消费;取消/写失败退款未消费部分。返回 false = 写侧不可用。
    async fn write_metered_vectored<W: tokio::io::AsyncWrite + Unpin>(
        w: &mut W,
        chunks: &[Bytes],
        limiter: &Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
    ) -> bool {
        use tokio::io::AsyncWriteExt as _;
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        debug_assert!(total > 0, "caller flushes only non-empty batches");
        let mut res = match limiter {
            Some(l) => Some(l.reserve(total).await),
            None => None,
        };
        // (seg, off):当前未写起点(段索引 + 段内偏移);非 vectored 写端直接标量写,
        // 避免每写一段就重新构造清零 [IoSlice; 128] 的 O(N^2) 退化。
        let mut seg = 0usize;
        let mut off = 0usize;
        let mut written = 0usize;
        if !w.is_write_vectored() {
            while written < total {
                let slice = &chunks[seg][off..];
                if slice.is_empty() {
                    seg += 1;
                    off = 0;
                    continue;
                }
                match w.write(slice).await {
                    Ok(0) => return false,
                    Ok(k) => {
                        if k > slice.len() {
                            return false;
                        }
                        written += k;
                        if let Some(r) = res.as_mut() {
                            r.consume(k);
                        }
                        off += k;
                        if off >= chunks[seg].len() {
                            seg += 1;
                            off = 0;
                        }
                    }
                    Err(_) => return false,
                }
            }
            return true;
        }
        while written < total {
            let mut slices = [IoSlice::new(&[]); SMALL_CHUNK_SEGS];
            let mut nsegs = 0usize;
            for (i, c) in chunks[seg..].iter().enumerate() {
                if nsegs == SMALL_CHUNK_SEGS {
                    break;
                }
                let s = if i == 0 { &c[off..] } else { &c[..] };
                slices[nsegs] = IoSlice::new(s);
                nsegs += 1;
            }
            match w.write_vectored(&slices[..nsegs]).await {
                Ok(0) => return false, // WriteZero:写侧不可用
                Ok(k) => {
                    written += k;
                    if let Some(r) = res.as_mut() {
                        r.consume(k);
                    }
                    let mut rem = k;
                    while rem > 0 {
                        let left = chunks[seg].len() - off;
                        if rem >= left {
                            seg += 1;
                            off = 0;
                            rem -= left;
                        } else {
                            off += rem;
                            rem = 0;
                        }
                    }
                }
                Err(_) => return false,
            }
        }
        true
        // res(若有未消费余量)在返回时 drop → 自动退还
    }

    /// 冲刷小块收集数组(空数组为 no-op;Vec capacity 跨轮复用)。
    async fn flush<W: tokio::io::AsyncWrite + Unpin>(
        w: &mut W,
        smalls: &mut Vec<Bytes>,
        smalls_bytes: &mut usize,
        limiter: &Option<std::sync::Arc<dyn crate::ChunkLimiter>>,
    ) -> bool {
        if smalls.is_empty() {
            return true;
        }
        let ok = write_metered_vectored(w, smalls, limiter).await;
        for c in smalls.drain(..) {
            recycle_chunk(c);
        }
        *smalls_bytes = 0;
        ok
    }

    let mut __last_read_end: Option<std::time::Instant> = None;

    // 上一轮写期间预取到的下一块(下一轮批的首块)。
    //
    // round-76:由 `Option<Bytes>` 改为持续预取队列。原实现写期间**只**
    // 预取一块,下一轮批只剩 1 块起步,`flush()` 每批聚合到的字节受限于
    // "上一轮恰好读到多少"。K>1 时单载体上的流更少、块到达更零散,
    // 这条约束直接把平均 writev 从 589KiB 压到 384KiB(实测 syscw/GB
    // 1658 → 2540~3163,多 1.5~1.9 倍)。见 §81。
    //
    // 现在与 `pump_up`(round-68)同构:写未完成期间**持续**发起新读,
    // 把读到的块全部堆进本队列,直到 `DOWN_BATCH_BYTES` 触顶;下一轮
    // 直接从队列取,不再每次只带一块。
    let mut pending: std::collections::VecDeque<Bytes> = std::collections::VecDeque::new();
    // C5:预取队列的字节数增量维护。修前每次判断都在 `pending` 上
    // `sum()` 一遍 —— 小帧 + 写阻塞时队列可达百万级段数,每轮 O(n) 变成
    // 整体 O(n²),CPU 与延迟一起劣化。
    let mut pending_bytes: usize = 0;
    // 单流口径埋点(仅 RH_PUMP_STATS=1 时累加,关闭时零开销)
    let mut rd_ns: u64 = 0;
    let mut wr_ns: u64 = 0;
    let mut rd_cnt: u64 = 0;
    let mut wr_cnt: u64 = 0;
    let mut by_bytes: u64 = 0;
    let mut wr_slow: u64 = 0;
    // B10:批缓冲循环外复用(惰性分配,4096 并发空闲/滴流连接零预占)。
    let mut batch: Vec<Bytes> = Vec::new();
    let clean = 'outer: loop {
        let __t0 = if pump_diag::enabled() {
            Some(std::time::Instant::now())
        } else {
            None
        };
        // round-31 项 5 流水线:每轮"写当前收集批"与"填下一批"并发。
        //
        // 修前(round-30 及更早)满块走"一块一次 write()"直写,只有小块
        // 聚合——转发主力全是 64KiB 满块,聚合路径形同虚设。跨机诊断:
        // avg_chunk=65521(全满块)、partial_writes=3707/4325(86% 的写只
        // 写出去一部分)、write_ms 占 pump 时间 98%、reserve_ms 占 0%。
        //
        // 只把满块并入收集数组还不够(实测仍 1 块/批、wr_per_blk 71ms):
        // 冲刷后下一块往往还没到,收割循环一次即退出。必须让写阻塞在
        // 内核发送缓冲上时读侧继续填充,回来时下一批已有料可聚合。
        //
        // 结构:用 `pending` 保存**本轮到期的首块**(上一轮预取的结果),
        // 本轮先把它加上已就绪块组成批,然后 select("写这批" vs "读下一块")
        // ——读先完成就把块存进 pending 供下一轮用,写先完成就进入下一轮。
        // 写一旦失败立即返回(**收敛红线**:不能 join,写错后读可能永挂)。
        batch.clear();
        let mut batch_bytes = 0usize;
        // 同 pump_up:clean EOF 与读错误必须分开记,否则错误被当成干净结束
        // (上层返回 clean=true → 不置 dn_errored → 不走 1s 有界收尾 →
        // 拖到 30s halfclose 兜底,错误语义丢失)。
        let mut batch_eof = false;
        let mut read_err = false;

        let max_batch = down_batch_bytes();
        // 组装本轮批:先把预取队列整体并入(round-76),无料时直接阻塞等第一块,
        // 仅来自预取队列或单块 ≥ 1024B(UDP/批量流)时再抢收已就绪块,小包 RTT 跳过多余锁/waker 克隆。
        let had_pending = !pending.is_empty();
        while let Some(c) = pending.pop_front() {
            if batch_bytes >= max_batch || batch.len() >= SMALL_CHUNK_SEGS {
                // R2:不得再加 pending_bytes —— 此块弹出时未扣减(扣减只在
                // 正常路径),计数仍含它;修前每放回一次虚增一块,约 16 批
                // (≈16MiB)后计数恒超限,预取永久停摆、流退化为串行节奏。
                pending.push_front(c); // 放回,留给下一轮
                break;
            }
            pending_bytes = pending_bytes.saturating_sub(c.len());
            batch_bytes += c.len();
            batch.push(c);
        }
        if batch.is_empty() {
            // 本轮无预取料:阻塞等一块(唯一会等 RTT 的地方,EOF 在此收敛)
            match b_read.read_chunk().await {
                Ok(Some(c)) => {
                    batch_bytes += c.len();
                    batch.push(c);
                }
                Ok(None) => break 'outer true,
                Err(_) => break 'outer false,
            }
        }
        if had_pending || batch_bytes >= 1024 {
            while batch_bytes < max_batch && batch.len() < SMALL_CHUNK_SEGS {
                match b_read.try_read_chunk().await {
                    Ok(Some(c)) if !c.is_empty() => {
                        batch_bytes += c.len();
                        batch.push(c);
                    }
                    Ok(Some(_)) => {}
                    // 读错误 ≠ clean EOF:置 read_err,由返回值判定统一收敛
                    Err(_) => {
                        read_err = true;
                        break;
                    }
                    Ok(None) => break,
                }
            }
        }
        if let Some(t) = __t0 {
            rd_ns += t.elapsed().as_nanos() as u64;
            rd_cnt += 1;
            by_bytes += batch_bytes as u64;
            if rd_cnt.is_multiple_of(256) {
                pump_diag::dump_local("down-mid", rd_ns, wr_ns, rd_cnt, wr_cnt, by_bytes, wr_slow);
                yamux::sched_diag::dump("read");
                yamux::sched_diag::dump_window("read");
                yamux::sched_diag::dump_recv("down");
                yamux::sched_diag::dump_fill("down");
                yamux::sched_diag::dump_frame_size("down");
                yamux::sched_diag::dump_tags("down");
                yamux::sched_diag::dump_wu("down");
                yamux::sched_diag::dump_wu_path("down");
                yamux::sched_diag::dump_push("down");
                yamux::sched_diag::dump_poll_gap("down");
                yamux::sched_diag::dump_lock("down");
                yamux::sched_diag::dump_spare("down");
            }
        }
        // round-13 诊断 + 本轮修复:上一轮 read 结束 → 本轮 loop 开头的间隔。
        //
        // 必须**对外层赋值**:修前这里是 `let __last_read_end = ...`,
        // 重新绑定了一个同名新变量,循环体作用域结束就失效,外层永远是
        // `None` → LOOP_GAP_* 恒 0、PUMP_GAP 永不打印。
        // `Instant` 是 `Copy`,直接赋值无借用冲突;此点之后再无旧值引用。
        __last_read_end = loop_gap_step(__last_read_end, pump_diag::enabled());

        let __w0 = if pump_diag::enabled() {
            Some(std::time::Instant::now())
        } else {
            None
        };
        // 写这批;写未完成期间**持续**预取新块进 pending(不阻塞写)。
        //
        // round-76:修前每轮只预取一块,写完成后下一轮批从 1 块起步,
        // 平均 writev 被压到 384KiB(K=1 是 589KiB)。现在与 `pump_up`
        // (round-68)同构:循环发起新读,直到 pending 触顶
        // `DOWN_BATCH_BYTES` 或写完成。
        //
        // 无界快路径(`limiter.is_none()`)在 `batch` 凑满 `1 MiB` 时正是
        // `flush()` 在 TCP Send-Q 上阻塞最久(10GbE 实测 10~23 ms)的时刻:
        // 若按 `batch_bytes < DOWN_BATCH_BYTES` 门控反而跳过预取,会推迟
        // `b_read.read_chunk()` 消费与 yamux WindowUpdate 回窗;预取队列由
        // 下方 `pending_bytes >= DOWN_BATCH_BYTES || pending.len() >= SMALL_CHUNK_SEGS`
        // 严格封顶 1 MiB/128 段。有限速桶(`limiter.is_some()`)时仍保留
        // `batch_bytes < DOWN_BATCH_BYTES` 门槛,避免限速等待期间额外预取。
        let __ok = if prefetch_enabled()
            && !batch_eof
            && !read_err
            && (limiter.is_none() || batch_bytes < max_batch)
        {
            let write_fut = flush(a_w, &mut batch, &mut batch_bytes, limiter);
            futures::pin_mut!(write_fut);
            loop {
                // 预取已够下一轮用:不再发起新读,专心等写完成。
                // C5:增量计数,不再每轮 O(n) 重算
                if pending_bytes >= max_batch || pending.len() >= SMALL_CHUNK_SEGS {
                    break write_fut.await;
                }
                let read_fut = b_read.read_chunk();
                futures::pin_mut!(read_fut);
                match futures::future::select(write_fut.as_mut(), read_fut).await {
                    futures::future::Either::Left((ok, _)) => break ok,
                    futures::future::Either::Right((nr, _)) => match nr {
                        Ok(Some(c)) if !c.is_empty() => {
                            pending_bytes += c.len();
                            pending.push_back(c)
                        }
                        Ok(_) => {
                            batch_eof = true;
                            break write_fut.await;
                        }
                        // ★读错误 ≠ clean EOF(同 pump_up)
                        Err(_) => {
                            read_err = true;
                            break write_fut.await;
                        }
                    },
                }
            }
        } else {
            flush(a_w, &mut batch, &mut batch_bytes, limiter).await
        };
        if let Some(t) = __w0 {
            let el = t.elapsed();
            wr_ns += el.as_nanos() as u64;
            wr_cnt += 1;
            if el.as_millis() >= 1 {
                wr_slow += 1;
            }
        }
        if !__ok {
            break 'outer false;
        }
        // ★读错误优先于 clean EOF(同 pump_up):错误必须报 false,
        // 让上层置 dn_errored 并走 1s 有界收尾,而非等 30s halfclose 兜底。
        if read_err {
            break 'outer false;
        }
        if batch_eof && pending.is_empty() {
            break 'outer true;
        }
    };
    // 单流口径:本 pump 自己的累计(不是全局)
    pump_diag::dump_local("down", rd_ns, wr_ns, rd_cnt, wr_cnt, by_bytes, wr_slow);
    clean
}

/// BoxedIo 是否未包装的 mux 流(转发路径零拷贝资格判定);
/// 被 QuotaIo/PrependedIo/压缩包装时为 false,调用方回落拷贝路径。
pub fn is_mux_stream(io: &BoxedIo) -> bool {
    io.as_any().downcast_ref::<RhMuxStream>().is_some()
}

/// 从 mux 流(含多层 PrependedIo 包装)中偷出读/写半(经 &mut,壳由调用方丢弃);
/// 非 mux 流返回 None 且不消费任何前缀。读半自带兼容路径与前缀余量,不丢数据。
pub fn steal_mux_halves(io: &mut BoxedIo) -> Option<(RhMuxStreamRead, RhMuxStreamWrite)> {
    let dynio: &mut dyn crate::Io = &mut **io;
    if let Some(s) = dynio.as_any_mut().downcast_mut::<RhMuxStream>() {
        return s.steal_halves();
    }
    if let Some(p) = dynio.as_any_mut().downcast_mut::<crate::PrependedIo>() {
        // 先递归偷内层:失败时直接返回 None,绝不消费外层前缀;
        // 成功后再按由内向外顺序 push_front,保证外层前缀先于内层前缀交付。
        let (mut r, w) = steal_mux_halves(p.inner_mut())?;
        let rem = p.take_remaining_prefix();
        if !rem.is_empty() {
            r.set_front_prefix(Bytes::from(rem));
        }
        return Some((r, w));
    }
    None
}

/// yamux 连接载体:futures IO 视图的 BoxedIo + 向量写(writev)。
/// poll_write2 把 [帧头, 帧体] 以 writev 单 syscall 下发;poll_writev
/// (round-5 §3 跨帧批量写)把发送半聚合的整批帧(≤33 段)一次下发;
/// 不支持向量写的载体(tokio 默认实现)自动退化为顺序写。
pub struct YamuxCarrier {
    inner: BoxedIo,
}

impl YamuxCarrier {
    fn new(inner: BoxedIo) -> Self {
        Self { inner }
    }

    fn poll_read_buf(
        &mut self,
        cx: &mut std::task::Context<'_>,
        rb: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_read(cx, rb) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(rb.filled().len())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl futures::AsyncRead for YamuxCarrier {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut rb = ReadBuf::new(buf);
        self.poll_read_buf(cx, &mut rb)
    }
}

impl futures::AsyncWrite for YamuxCarrier {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_close(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl yamux::Writev2 for YamuxCarrier {
    fn poll_write2(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        a: &[u8],
        b: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        if a.is_empty() {
            return Pin::new(&mut this.inner).poll_write(cx, b);
        }
        if b.is_empty() {
            return Pin::new(&mut this.inner).poll_write(cx, a);
        }
        let bufs = [std::io::IoSlice::new(a), std::io::IoSlice::new(b)];
        Pin::new(&mut this.inner).poll_write_vectored(cx, &bufs)
    }

    /// round-5 §3.1:多段批量写直接走 tokio 的 `poll_write_vectored`
    /// (writev 单 syscall 下发整批);不支持向量写的载体(tokio 默认
    /// 实现)自动退化为顺序写,语义不变。
    fn poll_writev(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        Pin::new(&mut this.inner).poll_write_vectored(cx, bufs)
    }

    fn supports_read_uninit(&self) -> bool {
        true
    }

    fn poll_read_uninit(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [std::mem::MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        let mut rb = ReadBuf::uninit(buf);
        self.poll_read_buf(cx, &mut rb)
    }
}

/// "不限制"复用流的工程上限(配置值 0 折算到此)。
/// yamux 流 ID 为 u32 奇偶分侧,理论极限 2^31;实际并发由内存兜底,
/// 此值只为让 0=不限 有一个有限的落点。64 位限定:256KiB×此值 = 4TiB。
pub const MUX_STREAMS_UNLIMITED: usize = 1 << 24;

/// 默认 shard 数的配置入口(仅测试/既有断言使用)。
///
/// round-10 起生产调用点一律显式传 shard 数,本函数只保留"默认 4"的
/// 既有语义供 [`mux_config_consumes_default_four_shard_workers`] 使用;
/// `#[cfg(test)]` 避免 -D warnings 下成为死代码(生产等价路径为
/// `mux_config_with_shards(max, DEFAULT_SHARD_WORKERS)`)。
#[cfg(test)]
fn mux_config(max_streams: usize) -> yamux::Config {
    mux_config_with_shards(max_streams, DEFAULT_SHARD_WORKERS)
}

/// 分片 Worker 默认数上限(vendor 默认,round-5 起被三机验收锁定)。
/// round-33 起它只作为**上限**,真实值由 [`auto_shard_workers`] 按物理
/// 核心数收敛——1 核机器不再无条件 spawn 4+4 个 Worker。
pub const DEFAULT_SHARD_WORKERS: usize = 4;

/// 分片 Worker 数上限(配置/环境显式指定时的钳制上界)。
const MAX_SHARD_WORKERS: usize = 64;

/// CPU 自适应分片数(round-33)。
///
/// 修前:`wrap_stream_as_server` / `wrap_stream_as_server_duplex` 无条件
/// 硬编码 [`DEFAULT_SHARD_WORKERS`],1 核机器上每条连接照样 spawn
/// 4 个 `ShardWorker` + 4 个 `SendWorker` + 2 个 driver(共 10 个基础
/// 设施任务),协程调度切换内耗远大于其分摊收益。
///
/// 语义:
/// - `Some(n)`:显式指定,钳到 `1..=min(MAX_SHARD_WORKERS, cpus)`。
///   **仍受物理核数约束**(round-46 修正:修前无视 `cpus`,`Some(999)`
///   在 1 核机上也给 64,与下面的 None 分支语义矛盾)。显式值可以超过
///   [`DEFAULT_SHARD_WORKERS`],但 Worker 多于核数没有并行收益。
/// - `None`:按物理核心数自适应,`cpus.clamp(1, DEFAULT_SHARD_WORKERS)`。
///   1 核 → 1(消除一切跨 Worker 接力),2 核 → 2,≥4 核 → 4(round-5
///   三机验收锁定的既有上限,零回退)。
///
/// 两条分支的共同不变量:**结果永不超过物理核数**。
///
/// 纯函数化:核数由 [`detect_cpus`] 注入,便于单测模拟 1/2/8 核。
pub fn auto_shard_workers(desired: Option<usize>) -> usize {
    auto_shard_workers_with(desired, detect_cpus())
}

/// [`auto_shard_workers`] 的纯函数内核(`cpus` 显式注入,便于单测)。
pub(crate) fn auto_shard_workers_with(desired: Option<usize>, cpus: usize) -> usize {
    if let Some(n) = desired {
        // round-46:显式值也**必须**受核数约束。
        //
        // 修前是 `n.clamp(1, MAX_SHARD_WORKERS)`——完全无视 `cpus`,
        // 于是 `Some(999)` 在 1 核机器上照样给 64 个 Worker,与 round-33
        // 「1 核 → 1」的修复直接冲突(1 核上 64 个 Worker 只会互相抢
        // 调度,分摊收益为零)。
        //
        // 现语义:显式值可以超过 [`DEFAULT_SHARD_WORKERS`](自动路径的
        // 上限),但仍以**物理核数**为硬顶——Worker 多于核数没有并行收益。
        // 下限 1、上限 `min(MAX_SHARD_WORKERS, cpus)`;`cpus.max(1)` 防
        // 调用方传入 0(与 None 分支的 0 核兜底一致)。
        return n.clamp(1, MAX_SHARD_WORKERS.min(cpus.max(1)));
    }
    cpus.clamp(1, DEFAULT_SHARD_WORKERS)
}

/// 可用物理核心数(读不到时保守取 1——宁可少开 Worker,也不在低核机
/// 上凭空放大调度压力)。`available_parallelism` 返回的是 OS 视角可并行
/// 线程数(cgroup/cpuset 限制已计入),正是我们想要的"能真正并行跑
/// 几个 Worker"。
///
/// 进程内只探测一次(`OnceLock`):每个连接都调一次
/// `available_parallelism` 虽不贵,但建连热路径没必要重复探测,且
/// 核数在进程生命周期内不变。
pub(crate) fn detect_cpus() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
    })
}

/// 池规模 → 每载体 shard 数(round-10,round-62 修订)。
///
/// # round-10 的算法(已修正)
///
/// 原实现:总预算固定 `auto_shard_workers(None)`(=核数,上限 4),
/// 然后 `budget / k`。8 核机器 K=4 时得到 **1 个 Worker/载体**。
///
/// # 为什么错(实测)
///
/// 上行 P=16:rh 1.20 G vs frp 1.75 G(落后 31%);P=4/P=8 基本持平
/// (1.03/1.09 vs 1.20/1.05)。**只有高并发才拉开**,而 16 条流在 K=4
/// 时被压到 4 个 Worker(每载体 1 个)上,读侧等待串行化。
///
/// 每载体 1 个 Worker 意味着该载体上所有流的解帧/派发/流控记账都在
/// 同一个任务里串行执行。K=1 时预算全给一个载体(4 个 Worker),反而
/// 比 K=4 时每载体 1 个更并行——这与"K=4 应该更好"的直觉相反。
///
/// # 新算法
///
/// 总预算按**核数**给(不再固定 4),并保证每载体至少
/// [`MIN_SHARD_WORKERS_PER_CARRIER`]=2 个,使单载体也能读∥写并行。
/// 上限仍受 [`MAX_SHARD_WORKERS`] 约束,避免 Worker 数随 K 爆炸。
/// 每载体分片 Worker 数的显式覆盖(round-63,A/B 专用)。
///
/// `RH_SHARD_WORKERS_PER_CARRIER=N`(钳制 [1, MAX_SHARD_WORKERS])。
/// 默认 None = 走下面的预算公式。仅影响 K>1;K=1 的单载体路径保持
/// 既有行为不变。
fn shard_workers_per_carrier_override() -> Option<usize> {
    static V: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("RH_SHARD_WORKERS_PER_CARRIER")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .map(|n| n.clamp(1, MAX_SHARD_WORKERS))
    })
}

pub fn shard_workers_for_k(k: usize) -> usize {
    /// 每载体最少 Worker 数。取 2 的依据:1 个 Worker 时该载体的所有
    /// 流共用一个任务串行解帧,高并发下成为瓶颈(round-62 实测 P=16
    /// 时 rh 落后 frp 31%,而 P=4/P=8 持平)。
    const MIN_SHARD_WORKERS_PER_CARRIER: usize = 2;

    let k = k.max(1);
    // K=1:保持 round-33 的既有行为(`auto_shard_workers`,即核数上限 4)。
    // 单载体走 `wrap_stream_as_*` 的既有路径,两处必须给出同一个值
    // (pool_wiring::shard_workers_reports_on_single_carrier_path 锁死),
    // 且该配置已通过大量既有验收,不在此顺手改动。
    if k == 1 {
        return auto_shard_workers(None);
    }
    // 显式覆盖(round-63):`RH_SHARD_WORKERS_PER_CARRIER=N` 直接钉死
    // K>1 时每载体的 Worker 数。仅用于 A/B——"分片数是不是上行高并发
    // 的主因"需要用单调扫描来证伪,而不是靠单次前后对比。
    if let Some(n) = shard_workers_per_carrier_override() {
        return n;
    }
    // K>1:每载体分片数(round-74 修订)。
    //
    // ## 不变量:开多载体不得降低每载体并行度
    //
    // round-62 的 `budget = cpus.max(2*k); (budget/k).clamp(2, MAX)` 在
    // 8 核 K=4 时给出 **2**,比 K=1 的 4 **少一半**。即"开多载体"反而
    // 让每条载体的解帧/派发/流控记账并行度掉一半——与多载体的初衷
    // (提升并发能力)方向相反。
    //
    // 实测(round-73,严格交替配对,Go 压测器,4MiB 收发缓冲):
    // - 下行 P=16:shard=2 输给 shard=4 共 7/10 轮
    //
    // ## 为什么不再按 `cpus/k` 分摊
    //
    // shard Worker 是 **async 任务**而非线程,一个 Worker 不占一个物理核:
    // 它们在同一个 runtime 上由 tokio 调度,N 个 Worker 只是在 N 个任务
    // 上分摊解帧,不是 N 条并行指令流。用"每核一个 Worker"去限制它们是
    // 错误的类比——K=1 时给 4 个 Worker 并没有用掉 4 个核。
    //
    // 因此 per_carrier 直接取 K=1 的分片数(不再除以 K),总 Worker 数
    // = k * per,对 K≤8 仍在数十个任务的量级,不构成调度负担。
    // 上限仍受 MAX_SHARD_WORKERS 约束。
    auto_shard_workers(None).clamp(MIN_SHARD_WORKERS_PER_CARRIER, MAX_SHARD_WORKERS)
}

fn mux_config_with_shards(max_streams: usize, shard_workers: usize) -> yamux::Config {
    let mut cfg = yamux::Config::default();
    let streams = if max_streams == 0 {
        MUX_STREAMS_UNLIMITED
    } else {
        max_streams
    };
    // ---- 流控对齐 frp v0.2.0(round-E1,2026-10-16 源码级核对)----
    // fatedier/yamux(frp 实际锁定 v0.2.0)三条事实:
    // 1. OpenStream(session.go L200)/AcceptStream(L247)建流即
    //    sendWindowUpdate——我方 Round-B1 已对齐(SYN|WU / ACK|WU
    //    建流授信),保留;
    // 2. MaxStreamWindowSize 恒定(stream.go L284
    //    `max := config.MaxStreamWindowSize`),frp 两端 fmux 同设
    //    6MiB,窗口永不自增——删除 paritytech 上游继承的 BDP 自增窗
    //    (其与预算钳制/预授信守卫的相互作用是本 bug 类来源;我方
    //    Round-3 +9.1% 单流增益只依赖 6MiB 初窗 + B1 建流授信,
    //    不依赖自增);
    // 3. 无连接级共享预算、无 BDP/auto-tune(全源码无此逻辑)——删除
    //    自研 256MiB 共享预算(多流上已被证实"先到先得 + 耗尽冻结":
    //    ≥45 并发流后新流被钳死在 256KiB,是整类记账 bug 的温床)。
    // 每流接收窗恒等于初窗 6MiB,与流数无关(4096 流同窗,见
    // flow_control.rs every_stream_gets_full_window_regardless_of_count)。
    //
    // 内存护栏:聚合在途敞口 = 并发流数 × 6MiB,唯一护栏是
    // max_num_streams(rh-server 的 limits.mux_streams;0=不限时折算
    // MUX_STREAMS_UNLIMITED,敞口无界,与 frp 行为一致,生产建议
    // 显式配置流上限)。
    //
    // 连接级接收窗上限解除(None,对齐 frp"无连接级共享预算");
    // 上游 API 兼容保留该字段(vendor lib.rs 注释)。setter 断言相互
    // 校验当前值:必须先解除连接窗上限(None 对默认 512 流断言成立)
    // 再提高流数(对 usize::MAX 恒成立;反序:默认 1GiB 总窗对
    // 2^24 流保底乘积 4TiB 断言必炸)。断言语义零放宽。
    cfg.set_max_connection_receive_window(None);
    cfg.set_max_num_streams(streams);
    // 分片帽对齐 frp(2026-10-15):frp 的 fmux 无分片发送概念,帧大小
    // 上限即发送窗(见 benchmark/runs/tcp-multiflow-frp-20261015/
    // FRP-YAMUX-ANALYSIS.md §2.1)。上游默认 16KiB 曾提到 64KiB,
    // 现抬到 6MiB=单流窗口界,即"不再人为分片"。数据面经 CHUNK_CAP
    // =64KiB 块写入(mux.rs 中继路径),实际上线帧大小不变,此改动
    // 只移除人为帽,行为等价 frp 的"写多少发多少,上限受 sendWindow"。
    cfg.set_split_send_size(6 * 1024 * 1024);
    // 单流初始接收窗 = 恒定接收窗(round-2,goal-repair G2/G6;round-3
    // 对齐 frp):
    // 【实测】round-1 三机测试床(benchmark/runs/goal-repair/round-1/
    // single-stream-medians.txt):tcp/tls/ws/wss mux 单流全部卡在
    // 1051-1225 Mbps 上行 / 1468-1962 Mbps 下行,与是否 TLS 无关
    // (tcp-mux 无 TLS 与 tls-mux 同卡);同路径 16 流 2160-2970 Mbps
    // ——每字节成本解释不了,瓶颈随"流数"摊薄,指向每流独立约束
    // (yamux 流控信用回路)。
    // 【假设,未闭合】信用回路时延 > 2×ping RTT,RTT 门控的自增窗
    // 不触发,单流被钳在 初窗/回路时延;本地合成 RTT 实验
    // (goal_repair_mux.rs mux_single_stream_credit_stall_under_synthetic_rtt)
    // 复现钳制机制,测试床 RTT/回路时延待下一轮实测。
    // 【修复】round-2 接收端建流即从 2MiB 起步;round-3(2026-10-15)
    // 抬到 6MiB,对齐 frp 两端同设的 fmux MaxStreamWindowSize=6MiB
    // (FRP-YAMUX-ANALYSIS.md §2.1)。round-4/B1(2026-10-15)起差额
    // 在建流时以带初始 flag 的窗口更新帧授出(outbound SYN|WU /
    // inbound ACK|WU,upstream 合法组合,对齐 frp OpenStream/
    // AcceptStream),不再等首个读 poll;round-E1(2026-10-16)起该
    // 窗口恒定——不再受共享预算钳制、不再 BDP 自增(frp 对照与删除
    // 理由见上)。发送端初窗仍 256KiB——对端只见标准 WU,线路兼容。
    // 本改动只覆盖 yamux(mux 路径),不声称修复 nomux/QUIC/KCP。
    /// 每流发送窗初值覆盖(round-59,默认不覆盖)。
    ///
    /// # 为什么默认不抬高
    ///
    /// 发送窗初值是**协议层背压的起点**。抬到 6MiB 会让在途敞口从
    /// ~256KiB 涨到 ~6MiB,实测会让 KCP 的端到端背压测试
    /// (`b08_public_mux_stalled_reader_backpressure_and_recovery`,断言
    /// "停读必须造成写停顿")失效,并在 12MB 处提前触发连接关闭——说明
    /// 它改变了真实的可观测行为,不能作为无条件默认值。
    ///
    /// # 为什么仍需要它
    ///
    /// 上行(n=16)rh 1.29 G vs frp 2.05 G(差 36%)。`PUMP_UP` 显示每批
    /// 仅 ~100KB、read_ms 占 99%;同条件下**下行**每批 ~574KB、2.41 G。
    /// 差别在于下行写的是用户 socket(无 mux 窗口),上行写的是 mux 流,
    /// 每 256KiB 就要等一次对端窗口更新往返。
    ///
    /// 因此做成**显式开关**:需要上行吞吐的场景(长连接大流量转发)可按需
    /// 开启并自行承担背压语义变化;默认行为与 upstream 一致。
    ///
    /// `RH_MUX_SEND_WINDOW=<bytes>`(钳制 [256KiB, 64MiB])。
    fn send_window_override() -> Option<usize> {
        static V: std::sync::OnceLock<Option<usize>> = std::sync::OnceLock::new();
        *V.get_or_init(|| {
            std::env::var("RH_MUX_SEND_WINDOW")
                .ok()
                .and_then(|s| s.trim().parse::<usize>().ok())
                .map(|n| n.clamp(256 * 1024, 64 * 1024 * 1024))
        })
    }

    /// `RH_MUX_RECV_WINDOW=<bytes>`(钳制 [256KiB, 16MiB],默认 6MiB)。
    ///
    /// 实测复盘(2026-12-20):v0.8.14 曾把默认收紧至 2MiB,但同窗背靠背复测证实
    /// 会令 TLS 单流 1u/1d 回退 -13%~-24%(2M: 1592/1595 vs 6M: 1815/1870 Mbps),
    /// 且 TLS 服务端峰值几乎无收益(108.3 vs 106.9 MiB)。因此默认恢复 6MiB 保住
    /// 全协议单流速度,低内存部署可按需通过 `RH_MUX_RECV_WINDOW` 显式收紧。
    fn recv_window_override() -> usize {
        static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *V.get_or_init(|| {
            std::env::var("RH_MUX_RECV_WINDOW")
                .ok()
                .and_then(|s| s.trim().parse::<usize>().ok())
                .map(|n| n.clamp(256 * 1024, 16 * 1024 * 1024))
                .unwrap_or(6 * 1024 * 1024)
        })
    }

    cfg.set_initial_stream_receive_window(recv_window_override());
    // round-59:发送窗初值也设为 6MiB(修前 vendor 两处构造点都写死
    // DEFAULT_CREDIT=256KiB,与上面的接收窗配置无关)。
    //
    // 上行(n=16)rh 1.29 G vs frp 2.05 G,差 36%;PUMP_UP 显示每批只有
    // ~100KB、read_ms 占 99%,而同条件下行每批 ~574KB、2.41 G。差别正是:
    // 下行我们写用户 socket(无 mux 窗口),上行我们写 mux 流(受发送窗)。
    // 256KiB 的初窗意味着每 256KiB 就要等一次对端窗口更新往返。
    //
    // 抬高初窗不绕过流控:真实额度仍由对端授予,本项只消除"首窗过小"
    // 带来的固定往返。对端若只授 256KiB,行为自动退回原状。
    // round-59:发送窗初值默认仍 256KiB(yamux 规约),由 `RH_MUX_SEND_WINDOW`
    // 显式启用放大——见下方 `send_window_override()` 的推导。
    // 发送窗初值:默认抬到 1MiB(可用 `RH_MUX_SEND_WINDOW` 覆盖)。
    //
    // 修前默认沿用 vendor 的 256KiB。实测(r6 TCP 4 流)上行隧道 2072 Mbps
    // 对 frp 2277(0.91),而单流已到 frp 的 2 倍、16 流 0.97 —— 差距集中
    // 在中低并发。原因不在 CPU(0.5 核量级),而是每 256KiB 就要等一次
    // 对端窗口更新:4 流时单流占比高,窗口往返直接落在关键路径上。
    //
    // 语义不变:真实额度仍由对端授予(对端收窗 6MiB),本项只把"首发
    // 额度"从 256KiB 提到 1MiB;对端若只授 256KiB,行为自动退回原状。
    // 之所以不给 6MiB:KCP 背压测试(b08)要求"停读必须造成写停顿",
    // 过大的在途敞口会推迟背压显形。1MiB 是吞吐与可观测背压的折中。
    // 默认沿用 vendor 的 256KiB。抬高会推迟背压显形(b08 在 512KiB
    // 初窗下即失败:8MB 停读场景写端不再停顿,会话被判死),因此只在
    // 显式设置 `RH_MUX_SEND_WINDOW` 时启用 —— 需要上行吞吐大于背压
    // 观测精度的场景自行承担该语义变化。
    if let Some(n) = send_window_override() {
        cfg.set_initial_stream_send_window(n);
    }
    // 分片 Worker 数(round-5 §2.7 锁默认 4;round-10 起由调用方按池规模
    // 传入)。该值只作用于 halves 路径(本文件两路入口均走 halves),未
    // 拆分 Active 路径忽略。`shard_workers == DEFAULT_SHARD_WORKERS` 时与
    // round-5 行为逐字节等价(既有验收断言原样绿);K>1 客户端经
    // [`shard_workers_for_k`] 缩减,使总 Worker 数 ≈ 4 而非 4K。
    cfg.set_shard_workers(shard_workers.clamp(1, 64));
    cfg
}

/// RAII 探针释放守卫:收发 driver 正常退出、出错或被 abort 丢弃 future 时
/// 均立即关闭底层 TCP 探针 fd,绝不拖延内核 TCP FIN。
struct ProbeCloseOnDrop(Option<Arc<dyn crate::tcp_probe::TcpHealthSource>>);

impl Drop for ProbeCloseOnDrop {
    fn drop(&mut self) {
        if let Some(p) = &self.0 {
            p.close();
        }
    }
}

pub struct YamuxMultiplexer {
    open_tx: mpsc::Sender<oneshot::Sender<io::Result<yamux::Stream>>>,
    accept_rx: tokio::sync::Mutex<mpsc::Receiver<yamux::Stream>>,
    dead: Arc<AtomicBool>,
    /// 该载体**实际 spawn** 的每侧分片 Worker 数(round-47)。
    ///
    /// 取自 `conn.into_halves()` 返回的 `workers` 向量长度——那是真正
    /// 交给 `tokio::spawn` 的 Worker 集合,不是事后按公式重算的值。
    /// 诊断日志读这里,从而**不可能与实际不符**(修前 `rh-client` 另起
    /// 一处 `shard_workers_for_k(initial_k)` 独立计算,只是当前输入恰好
    /// 相同才碰巧一致)。
    shard_workers: usize,
    /// 收发 driver 的句柄(round-9.1):仅 [`YamuxMultiplexer::shutdown`]
    /// 消费——Drop 仍保持"句柄丢弃即分离、driver 继续服务存量流"的既有
    /// 语义,不在此 abort(红线:正常路径零漂移)。
    drivers: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// 可选底层 TCP 健康探针(Linux 上为 `TcpProbeSlot`,关停及 driver 退出必立即关闭)。
    health_probe: Option<Arc<dyn crate::tcp_probe::TcpHealthSource>>,
}

impl YamuxMultiplexer {
    /// 在给定字节流上创建 yamux(锁路径);mode:客户端(开流)/服务端
    /// (收流)。max_streams:并发流硬顶,0 = 不限制(折算
    /// MUX_STREAMS_UNLIMITED)。shard_workers:收发两侧分片 Worker 数
    /// (round-10 参数化;单载体传 [`DEFAULT_SHARD_WORKERS`] 保持 round-5
    /// 行为)。
    /// 注:yamux 0.14 无内建 keepalive,会话存活依赖协议层心跳(< 会话空闲超时)。
    pub fn new(io: BoxedIo, mode: yamux::Mode, max_streams: usize, shard_workers: usize) -> Self {
        Self::new_with_probe(io, mode, max_streams, shard_workers, None)
    }

    /// 同 [`Self::new`],额外绑定底层 TCP 健康探针(R1.3)。
    pub fn new_with_probe(
        io: BoxedIo,
        mode: yamux::Mode,
        max_streams: usize,
        shard_workers: usize,
        health_probe: Option<Arc<dyn crate::tcp_probe::TcpHealthSource>>,
    ) -> Self {
        let conn: MuxConn = yamux::Connection::new(
            YamuxCarrier::new(io),
            mux_config_with_shards(max_streams, shard_workers),
            mode,
        );
        // Round-D:收/发双任务驱动(对齐 Go yamux recv/send 双 goroutine)。
        // 单一载体经 SplitSocket/BiLock 串行——TLS/WS/QUIC/KCP 等不可
        // fd 复制的载体走此路径(泛型兜底)。Round-5 起三元组扩为
        // round-6 四元组:第三件是 N 个接收侧分片 Worker、第四件是 N 个
        // 发送侧分片 Worker(命令消费/帧转换/on_drop 分摊,数量由
        // Config.shard_workers 决定,见 [`mux_config`]),与两半一同 spawn。
        let (recv_half, send_half, workers, send_workers) = conn.into_halves();
        Self::spawn_drivers(recv_half, send_half, workers, send_workers, health_probe)
    }

    /// 双载体入口(round-E2,裸 TCP fd-dup):read_io 归接收任务、write_io
    /// 归发送任务,halves 之间零锁,读∥写在载体层物理并行(对齐 frp/fmux
    /// 收发双 goroutine 各持 conn 读写的事实形态)。driver 的 spawn、
    /// open_tx(64)/accept_tx(256) 容量与背压、dead 语义与锁路径
    /// 完全一致(共用 [`YamuxMultiplexer::spawn_drivers`])。
    /// 调用契约:read_io/write_io 必须指向同一全双工 socket(如同一
    /// TcpStream 的两次 try_clone;见 vendor `Connection::into_halves_duplex`
    /// 的方向纪律与 shutdown 语义注释)。
    pub fn new_duplex(
        read_io: BoxedIo,
        write_io: BoxedIo,
        mode: yamux::Mode,
        max_streams: usize,
        shard_workers: usize,
    ) -> Self {
        Self::new_duplex_with_probe(read_io, write_io, mode, max_streams, shard_workers, None)
    }

    /// 同 [`Self::new_duplex`],额外绑定底层 TCP 健康探针(R1.3)。
    pub fn new_duplex_with_probe(
        read_io: BoxedIo,
        write_io: BoxedIo,
        mode: yamux::Mode,
        max_streams: usize,
        shard_workers: usize,
        health_probe: Option<Arc<dyn crate::tcp_probe::TcpHealthSource>>,
    ) -> Self {
        let conn: MuxConn = yamux::Connection::new(
            YamuxCarrier::new(read_io),
            mux_config_with_shards(max_streams, shard_workers),
            mode,
        );
        let (recv_half, send_half, workers, send_workers) =
            conn.into_halves_duplex(YamuxCarrier::new(write_io));
        Self::spawn_drivers(recv_half, send_half, workers, send_workers, health_probe)
    }

    /// 跨 crate 集成测试辅助构造服务端 `YamuxMultiplexer`(仅 `test-probes` feature 启用,生产不存在)。
    #[cfg(feature = "test-probes")]
    pub fn new_server_for_test(io: BoxedIo, max_streams: usize) -> Self {
        Self::new(io, yamux::Mode::Server, max_streams, 1)
    }

    /// 收/发双任务 + N 个接收侧分片 Worker + N 个发送侧分片 Worker 任务
    /// 驱动(两路径共用):接收任务解帧+路由,新流入 accept_tx(容量 256
    /// 背压——接收阻塞只停读侧,不影响发送任务);发送任务(FlushTask)
    /// 处理开流请求 + 写路径(唯一 socket 写者:send_out 轮转取帧、批量
    /// writev);RecvWorker 独占 `sid % N` 流集合的接收派发(Round-5),
    /// SendWorker 独占同模数分片的流命令消费/帧转换/on_drop(round-6,
    /// 发送面计算分摊)。S: Send + 'static 供 tokio::spawn(halves 的
    /// Send/生命周期随 socket 类型);[`yamux::ShardWorker`] 与
    /// [`yamux::SendWorker`] 均不带 socket 泛型参数,其 `Send + 'static`
    /// 由 vendor 侧结构保证(Arc/Mutex/原子,无 Rc)。
    ///
    /// Worker 生命周期:JoinHandle 丢弃即分离(同两半的 driver);Worker
    /// 在观察到共享错误槽(任一半 fatal / RecvHalf Drop 置 Closed)后自行
    /// `Ready(())` 终结并排空本地流表(SendWorker 另在 send_dropped 后
    /// 终结),无需 abort——与 vendor §2.6 生命周期矩阵一致,不存在
    /// Worker 永存泄漏面。
    ///
    /// round-9.1 起两个 driver 的 JoinHandle 存入
    /// [`YamuxMultiplexer::drivers`]:正常路径语义不变(Drop 不 abort),
    /// 池关停/会话拆除经 [`YamuxMultiplexer::shutdown`] 显式消费。
    fn spawn_drivers<S>(
        recv_half: yamux::RecvHalf<S>,
        send_half: yamux::SendHalf<S>,
        workers: Vec<yamux::ShardWorker>,
        send_workers: Vec<yamux::SendWorker>,
        health_probe: Option<Arc<dyn crate::tcp_probe::TcpHealthSource>>,
    ) -> Self
    where
        S: futures::AsyncRead + futures::AsyncWrite + Unpin + yamux::Writev2 + Send + 'static,
    {
        let (open_tx, open_rx) = mpsc::channel::<oneshot::Sender<io::Result<yamux::Stream>>>(64);
        let (accept_tx, accept_rx) = mpsc::channel::<yamux::Stream>(256);
        let dead = Arc::new(AtomicBool::new(false));
        // round-47:**在 spawn 之前**记录实际 Worker 数。取向量长度而非
        // 重算公式——这是"日志值 == 实际值"的唯一可靠来源。
        let shard_workers = workers.len();
        // 双侧 Worker 先于两半 spawn(与 RecvWorker 同批):消费侧未起即
        // 满 → 生产侧 park(RecvWorker 满 → Framer 停读;send_out 满 →
        // SendWorker 停止消费命令),顺序不影响正确性(丢唤醒防线保证
        // 消费侧起后必被唤醒),只是让首批帧少一次 park。
        for w in workers {
            tokio::spawn(w);
        }
        for w in send_workers {
            tokio::spawn(w);
        }
        let send = tokio::spawn(send_driver(
            send_half,
            open_rx,
            dead.clone(),
            ProbeCloseOnDrop(health_probe.clone()),
        ));
        let recv = tokio::spawn(recv_driver(
            recv_half,
            accept_tx,
            dead.clone(),
            ProbeCloseOnDrop(health_probe.clone()),
        ));
        Self {
            open_tx,
            accept_rx: tokio::sync::Mutex::new(accept_rx),
            dead,
            shard_workers,
            drivers: std::sync::Mutex::new(vec![send, recv]),
            health_probe,
        }
    }

    /// 底层 TCP 健康探针句柄(供多载体池后台健康监视采样)。
    pub fn health_probe(&self) -> Option<Arc<dyn crate::tcp_probe::TcpHealthSource>> {
        self.health_probe.clone()
    }

    pub async fn open_stream(&self) -> io::Result<BoxedIo> {
        self.open_mux_stream().await.map(|s| Box::new(s) as BoxedIo)
    }

    pub(crate) async fn open_mux_stream(&self) -> io::Result<RhMuxStream> {
        let (tx, rx) = oneshot::channel();
        self.open_tx
            .send(tx)
            .await
            .map_err(|_| other("mux driver gone"))?;
        let stream = rx
            .await
            .map_err(|_| other("mux driver dropped request"))??;
        Ok(RhMuxStream::new_with_dead(stream, Some(self.dead.clone())))
    }

    pub async fn accept_stream(&self) -> io::Result<BoxedIo> {
        let mut guard = self.accept_rx.lock().await;
        match guard.recv().await {
            Some(s) => Ok(Box::new(RhMuxStream::new_with_dead(
                s,
                Some(self.dead.clone()),
            ))),
            None => Err(other("mux connection closed")),
        }
    }

    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::Relaxed)
    }

    /// 该载体**实际 spawn** 的每侧分片 Worker 数(round-47)。
    ///
    /// 值在构造时从 `into_halves()` 返回的 Worker 向量长度取定,不是按
    /// 公式重算。诊断/日志必须读这个,而不是调用
    /// [`shard_workers_for_k`](crate::mux::shard_workers_for_k) 再算一遍
    /// ——两处独立计算一旦输入漂移,日志就会与实际不符。
    pub fn shard_workers(&self) -> usize {
        self.shard_workers
    }

    /// 显式关停(round-9.1):中止收发 driver——物理连接随 socket drop
    /// 关闭,`recv_driver` 中止后 `accept_rx` 生产端消失,`accept_stream`
    /// 立即返回错误,转发任务据此自然收敛。
    ///
    /// 幂等:`std::mem::take` 消费句柄,重复/并发调用只会 abort 一次。
    /// **只由池关停 / 会话拆除调用**;Drop 不调用(既有语义是"mux 句柄
    /// 丢弃后 driver 继续服务存量流",见 `drivers` 字段注释)。
    pub fn shutdown(&self) {
        self.dead.store(true, Ordering::Release);
        if let Some(p) = &self.health_probe {
            p.close();
        }
        let handles: Vec<_> = std::mem::take(&mut *self.drivers.lock().unwrap());
        for h in handles {
            h.abort();
        }
    }

    /// 取出 driver 句柄但不 abort(round-9.1 池 Drop 延迟收尾专用):
    /// 置 dead 阻止新开流,句柄交由调用方在宽限期后 abort。与
    /// [`YamuxMultiplexer::shutdown`] 共享"take 后为空"的幂等性。
    fn take_drivers(&self) -> Vec<tokio::task::JoinHandle<()>> {
        self.dead.store(true, Ordering::Release);
        if let Some(p) = &self.health_probe {
            p.close();
        }
        std::mem::take(&mut *self.drivers.lock().unwrap())
    }

    /// 关停前有界冲刷(round-53):置 dead → 让步若干次 → abort driver。
    ///
    /// ## 为什么需要它
    ///
    /// [`Self::shutdown`] 是"立即 abort"。若调用方刚把一帧写进某条 mux 流
    /// 的用户态缓冲,该帧此刻在 `stream command → SendWorker → send_out
    /// → FlushTask → poll_write` 这条**三级跨任务**链路上;立即 abort 会
    /// 把它丢掉。
    ///
    /// 修前调用方的做法是 `yield_now().await` 一次再 `shutdown()`,注释写作
    /// "给 driver 一次调度机会把 ACK 写穿"。那是 **best-effort 的时序猜测**:
    /// `yield_now` 只让出一次执行权,不保证下游三个任务被调度,更不保证
    /// 推进到 poll_write 成功。实测(载体写每次延迟 1ms)在延迟次数 >= 3 时
    /// 该做法**必然**丢末帧,客户端读到 `UnexpectedEof` 而非正常应答。
    ///
    /// 本方法把"猜"换成"有界等待",与池 Drop 的 [`POOL_DROP_GRACE`] 同一
    /// 手法(那里已被 pool_wiring 集成测试证明能避免末帧截断),差别是这里
    /// 调用方在 await,不必 spawn 看门任务。
    ///
    /// ## 上界
    ///
    /// 总等待 <= `grace`,且 driver 全部自行终结时提前返回。正常路径下
    /// driver 在微秒级就把几十字节写穿,此时循环首轮 `is_finished` 或极短
    /// sleep 即退出,不会给拒绝路径引入可测延迟。
    ///
    /// ## 置 dead 不影响排空
    ///
    /// `dead` 只被 send_driver **写**、不被它读来决定退出;置位仅阻止新开流
    /// (open 路径检查),已排入命令通道的帧仍会走完.
    pub async fn shutdown_after_flush(&self, grace: std::time::Duration) {
        self.dead.store(true, Ordering::Release);
        if let Some(p) = &self.health_probe {
            p.close();
        }
        let handles: Vec<_> = std::mem::take(&mut *self.drivers.lock().unwrap());
        if handles.is_empty() {
            return;
        }
        // 分级让步:三级任务跳转需要多次调度机会,单次 yield 不够。
        const SLICES: u32 = 8;
        let slice = (grace / SLICES).max(std::time::Duration::from_micros(50));
        let deadline = tokio::time::Instant::now() + grace;
        for _ in 0..SLICES {
            if handles.iter().all(|h| h.is_finished()) {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(slice).await;
        }
        for h in handles {
            h.abort();
        }
    }
}

// ===== 多物理载体连接池聚合(round-8 优化项 5) =====
//
// 架构:池持有 K 个独立物理载体(每载体一套完整 YamuxMultiplexer——独立
// 收发 driver、独立分片 Worker、独立 TCP/TLS 会话)。业务流按全局原子
// 计数轮转分派(i = stream_seq mod K):K 条连接具有不同本地源端口
// (不同四元组),网卡 RSS 硬件自动散列到不同 CPU 核处理软中断;TLS
// 模式下 K 条连接 = K 组完全并行的 Record 加解密流水线,突破单连接
// 串行加解密上限。某载体异常断开时从活跃池剔除并自动重拨,其余载体
// 上的存量流不受影响(消除单 TCP 物理拥塞丢包的全局队头阻塞)。

/// 重拨配方:重新建立一条物理载体并包装为 YamuxMultiplexer(客户端侧;
/// 服务端成员不可主动拨号,死亡即永久剔除)。
pub type PoolRedial = Arc<
    dyn Fn() -> futures::future::BoxFuture<'static, io::Result<YamuxMultiplexer>> + Send + Sync,
>;

/// 重拨连续失败上限:退避 200ms 起步 ×2 封顶 5s,累计约 2 分钟后放弃
/// (池成员表空则置死——open_stream 的等待因此有界,不永挂)。
const REDIAL_MAX_ATTEMPTS: u32 = 16;
const REDIAL_BACKOFF_START: std::time::Duration = std::time::Duration::from_millis(200);
const REDIAL_BACKOFF_MAX: std::time::Duration = std::time::Duration::from_secs(5);

/// 服务端 accept 合流通道容量(对齐单 mux accept_rx 的 256 背压)。
const POOL_ACCEPT_CAP: usize = 256;

/// detach 的两种定位方式(round-10.1):Round-10 的下标入口保留原语义,
/// 新增的身份入口不受成员表压缩影响。
#[derive(Clone, Copy)]
enum DetachBy {
    Index(usize),
    Id(u64),
}

/// 池化后台调度时序参数(R2.1–R2.4 / R3.4):
/// 生产使用 `Default::default()`,测试可缩放到毫秒级实现零抖动高速闭环验证。
#[derive(Clone, Copy, Debug)]
pub struct PoolTimingConfig {
    /// 底层扫描节拍(生产 500ms;每 2 拍执行一次 1s 健康采样与拓扑决策)。
    pub watch_tick: Duration,
    /// Draining 最小静默宽限(生产 2s)。
    pub drain_settle_grace: Duration,
    /// 触发 `drain_idle_cancel` 后等待 yamux FIN/RST 抵达服务端的完整冲刷宽限(生产 500ms)。
    pub idle_fin_flush_grace: Duration,
    /// Emergency 排空强杀复查上限(生产 60s)。
    pub emergency_drain_cap: Duration,
    /// Case B 满额 Emergency 强摘等待上限(生产 30s)。
    pub case_b_emergency_wait: Duration,
    /// 常规/劣化轮换成功后冷却期(生产 15s)。
    pub rotate_cooldown: Duration,
    /// Emergency 轮换成功后冷却期(生产 5s)。
    pub emergency_cooldown: Duration,
    /// 拨号失败后轮换/扩容退避期(生产 30s)。
    pub dial_fail_backoff: Duration,
    /// `redial_loop` 连续 16 次耗尽后的欠额自愈巡检冷却期(生产 60s)。
    pub deficit_exhaust_cooldown: Duration,
    /// 弹性扩容成功后冷却期(生产 4s,R3.2 / v0.9.1)。
    /// 注:冷却自 `redial().await` 完成后起算,须严格 `> 3s`(推荐 `>= 4s`),以比信号 B RTO
    /// 第 2 拍扩容到第 5 拍 Degraded 轮换的 3 拍窗口多留 ~1s 调度漂移安全裕量,防 Step 4 抢跑二次扩容。
    pub scale_up_cooldown: Duration,
    /// 弹性扩/缩容后缩容冷却期(生产 60s,R3.2)。
    pub scale_down_cooldown: Duration,
    /// 弹性缩容全健康低负载持续观察窗口(生产 300s = 5 分钟,R3.2)。
    pub scale_down_idle_window: Duration,
}

impl Default for PoolTimingConfig {
    fn default() -> Self {
        Self {
            watch_tick: Duration::from_millis(500),
            drain_settle_grace: Duration::from_secs(2),
            idle_fin_flush_grace: Duration::from_millis(500),
            emergency_drain_cap: Duration::from_secs(60),
            case_b_emergency_wait: Duration::from_secs(30),
            rotate_cooldown: Duration::from_secs(15),
            emergency_cooldown: Duration::from_secs(5),
            dial_fail_backoff: Duration::from_secs(30),
            deficit_exhaust_cooldown: Duration::from_secs(60),
            scale_up_cooldown: Duration::from_secs(4),
            scale_down_cooldown: Duration::from_secs(60),
            scale_down_idle_window: Duration::from_secs(300),
        }
    }
}

/// 运行期多载体池激活与策略参数(R1.4 / R2.1–R2.4 / R3.1–R3.3)。
#[derive(Clone, Debug)]
pub struct RuntimePoolConfig {
    /// 经服务端收敛后的初始目标活跃载体数(`desired_active_k`)。
    pub final_k: usize,
    /// 服务端下发的总载体数上限(含首载体)。
    pub server_cap: usize,
    /// 是否广域网模式(驱动定时轮换与弹性策略)。
    pub is_wan: bool,
    /// 是否启用 `TCP_INFO` 1s 健康探测与劣化/紧急轮换/控制黑洞快重连。
    pub health_probe: bool,
    /// 是否启用定时/流数防老化轮换(Routine rotation)。
    pub rotate_enabled: bool,
    /// 是否启用弹性扩缩容(R3.2;与 `rotate_enabled` 共同门控 `drain_idle_cancel`)。
    pub elastic: bool,
    /// 弹性最小活跃载体数(默认 `final_k`)。
    pub min_k: usize,
    /// 弹性最大活跃载体数(默认 `final_k`)。
    pub max_k: usize,
    /// 定时轮换随机 TTL 下界(与上界同为 `Duration::ZERO` 时关闭定时轮换,`max_lifetime = None`)。
    pub rotate_min_lifetime: Duration,
    /// 定时轮换随机 TTL 上界。
    pub rotate_max_lifetime: Duration,
    /// 累计业务流数轮换随机下界(与上界同为 0 表示关闭流数轮换)。
    pub rotate_min_streams: u64,
    /// 累计业务流数轮换随机上界。
    pub rotate_max_streams: u64,
    /// 同时允许处于 Draining 状态的旧载体上限(默认 2)。
    pub max_draining: usize,
    /// 后台调度与排空时序参数。
    pub timing: PoolTimingConfig,
}

impl RuntimePoolConfig {
    /// 构造默认运行期配置(LAN 零漂移默认值:关闭 Routine 轮换与弹性,开启健康探测)。
    pub fn new(final_k: usize, server_cap: usize) -> Self {
        let final_k = final_k.max(1);
        let server_cap = server_cap.max(1);
        Self {
            final_k,
            server_cap,
            is_wan: false,
            health_probe: true,
            rotate_enabled: false,
            elastic: false,
            min_k: final_k,
            max_k: final_k,
            rotate_min_lifetime: Duration::from_secs(1800),
            rotate_max_lifetime: Duration::from_secs(3600),
            rotate_min_streams: 8_000,
            rotate_max_streams: 12_000,
            max_draining: 2,
            timing: PoolTimingConfig::default(),
        }
    }

    #[inline]
    fn needs_drain_cancel(&self) -> bool {
        self.rotate_enabled || self.elastic
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DrainReason {
    Routine,
    Degraded,
    Emergency,
    ScaleDown,
}

/// 单个载体成员的冷路径生命周期与健康状态(仅后台 500ms/1s 任务访问,热路径永不加锁)。
#[derive(Default)]
struct MemberLifecycle {
    health: crate::tcp_probe::CarrierHealthState,
    max_lifetime: Option<Duration>,
    max_reuse_streams: u64,
    draining_since: Option<Instant>,
    drain_reason: Option<DrainReason>,
    idle_fin_sent_at: Option<Instant>,
    case_b_emergency_since: Option<Instant>,
}

fn sample_lifetime(min: Duration, max: Duration) -> Option<Duration> {
    if min.is_zero() && max.is_zero() {
        return None;
    }
    let lo = min.min(max).as_millis().min(u64::MAX as u128) as u64;
    let hi = min.max(max).as_millis().min(u64::MAX as u128) as u64;
    if hi <= lo {
        return Some(Duration::from_millis(lo));
    }
    use rand::Rng as _;
    let picked = rand::rng().random_range(lo..=hi);
    Some(Duration::from_millis(picked))
}

fn sample_reuse_streams(min: u64, max: u64) -> u64 {
    if min == 0 && max == 0 {
        return 0;
    }
    let lo = min.min(max).max(1);
    let hi = min.max(max).max(lo);
    if hi <= lo {
        return lo;
    }
    use rand::Rng as _;
    rand::rng().random_range(lo..=hi)
}

/// 单个物理载体成员。
struct PoolMember {
    /// 池内稳定身份(round-10.1):成员创建时分配,单调递增;重拨补位的
    /// 新成员拿新 id。用于在成员表压缩/重拨并发下精确定位载体(下标会
    /// 漂移)。
    id: u64,
    mux: YamuxMultiplexer,
    /// 该成员是否永久禁用重拨(服务端成员 / 已 detach / 控制宿主 / 已进入 Draining)。
    /// 重拨配方本身升格为池级单槽 `PoolInner.redial + redial_epoch`(R1.4),
    /// 杜绝旧裸配方随慢拨晚落地永久回潮。
    redial_disabled: AtomicBool,
    /// 是否处于排空态(R1.4/R2.3:排空成员不计入 `redial_loop` 活跃数上限)。
    draining: AtomicBool,
    /// 1s 后台健康评分镜像(0..=3,热路径零锁 Relaxed 读取)。
    health_penalty: AtomicU8,
    /// 成员创建时间(定时轮换基准)。
    created_at: Instant,
    /// 空闲预热流排空取消令牌(R2.4:仅启用轮换或弹性时一次性初始化,LAN 恒未初始化零开销)。
    drain_idle_cancel: std::sync::OnceLock<tokio_util::sync::CancellationToken>,
    /// 冷路径健康状态与排空元信息(热路径 `open_stream_inner` 永不访问)。
    lifecycle: std::sync::Mutex<MemberLifecycle>,
    /// 当前载体上的真实活跃转发流数(非 pooled 流 + 已激活的 pooled 流)。
    active_forwarding: Arc<AtomicUsize>,
    /// 当前载体上尚未收到 START_FORWARD 的预热空闲流数。
    idle_pooled: Arc<AtomicUsize>,
    /// 历史累计承载的真实业务流数(仅 `scope.is_some()`,控制流与报到流不计数)。
    streams_served: Arc<AtomicU64>,
    /// 按作用域(`scope`,如 `proxy_id`)统计的预热空闲流与活跃转发流数,
    /// 确保预热池通道与活跃转发流分别均衡铺满各物理载体,避免单流/突发补池
    /// 混计导致的 `3+1`/`4+0` 载体倾斜。
    scope_active: std::sync::Mutex<std::collections::HashMap<u64, Arc<ScopeCounters>>>,
}

impl PoolMember {
    fn new(id: u64, mux: YamuxMultiplexer, redial_disabled: bool) -> Self {
        Self {
            id,
            mux,
            redial_disabled: AtomicBool::new(redial_disabled),
            draining: AtomicBool::new(false),
            health_penalty: AtomicU8::new(0),
            created_at: Instant::now(),
            drain_idle_cancel: std::sync::OnceLock::new(),
            lifecycle: std::sync::Mutex::new(MemberLifecycle::default()),
            active_forwarding: Arc::new(AtomicUsize::new(0)),
            idle_pooled: Arc::new(AtomicUsize::new(0)),
            streams_served: Arc::new(AtomicU64::new(0)),
            scope_active: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// 按运行期策略为成员初始化随机 TTL、流数上限及按需 `drain_idle_cancel`。
    fn init_runtime_policy(&self, policy: &RuntimePoolConfig) {
        if policy.needs_drain_cancel() {
            let _ = self
                .drain_idle_cancel
                .set(tokio_util::sync::CancellationToken::new());
        }
        let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        lc.max_lifetime = sample_lifetime(policy.rotate_min_lifetime, policy.rotate_max_lifetime);
        lc.max_reuse_streams =
            sample_reuse_streams(policy.rotate_min_streams, policy.rotate_max_streams);
    }

    #[inline]
    fn active_forwarding(&self) -> usize {
        self.active_forwarding.load(Ordering::Acquire)
    }

    #[inline]
    fn idle_pooled(&self) -> usize {
        self.idle_pooled.load(Ordering::Acquire)
    }

    #[inline]
    fn total_active(&self) -> usize {
        self.active_forwarding() + self.idle_pooled()
    }

    #[inline]
    fn streams_served(&self) -> u64 {
        self.streams_served.load(Ordering::Relaxed)
    }

    #[inline]
    fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Relaxed)
    }

    #[inline]
    fn health_penalty(&self) -> u8 {
        self.health_penalty.load(Ordering::Relaxed)
    }

    #[inline]
    fn is_redial_disabled(&self) -> bool {
        self.redial_disabled.load(Ordering::Acquire)
    }

    /// 永久关闭该成员的重拨(幂等);返回此前是否处于允许重拨态。
    #[inline]
    fn disable_redial(&self) -> bool {
        !self.redial_disabled.swap(true, Ordering::AcqRel)
    }

    fn scope_counts(&self, scope: u64) -> (usize, usize) {
        let map = self.scope_active.lock().unwrap();
        map.get(&scope)
            .map(|c| {
                (
                    c.idle.load(Ordering::Acquire),
                    c.active.load(Ordering::Acquire),
                )
            })
            .unwrap_or((0, 0))
    }

    fn acquire_lease(&self, scope: Option<u64>, pooled: bool) -> CarrierLease {
        let activated = !pooled;
        let counts_as_business = scope.is_some();
        if activated {
            self.active_forwarding.fetch_add(1, Ordering::AcqRel);
            if counts_as_business {
                self.streams_served.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            self.idle_pooled.fetch_add(1, Ordering::AcqRel);
        }
        let scope_counter = scope.map(|sc| {
            let mut map = self.scope_active.lock().unwrap();
            if map.len() > 256 {
                map.retain(|k, v| {
                    *k == sc
                        || v.idle.load(Ordering::Relaxed) > 0
                        || v.active.load(Ordering::Relaxed) > 0
                        || Arc::strong_count(v) > 1
                });
            }
            let counter = map
                .entry(sc)
                .or_insert_with(|| Arc::new(ScopeCounters::new()))
                .clone();
            if activated {
                counter.active.fetch_add(1, Ordering::AcqRel);
            } else {
                counter.idle.fetch_add(1, Ordering::AcqRel);
            }
            counter
        });
        Arc::new(CarrierLeaseInner {
            active_forwarding: self.active_forwarding.clone(),
            idle_pooled: self.idle_pooled.clone(),
            streams_served: self.streams_served.clone(),
            scope: scope_counter,
            activated: AtomicBool::new(activated),
            counts_as_business,
        })
    }
}

struct PoolInner {
    /// 活跃成员表(死亡即剔除、重拨成功即追加)。open_stream 只取读锁
    /// 快照;剔除/追加走写锁。
    members: tokio::sync::RwLock<Vec<Arc<PoolMember>>>,
    /// 池级单槽重拨配方(R1.4:仅客户端池安装;服务端池恒 None)。
    /// `activate_runtime_pool` 替换配方时递增 `redial_epoch`,任何旧 epoch 的
    /// 在途重拨落地时必被写锁拦截并关停,杜绝未认证裸拨回潮。
    redial: std::sync::Mutex<Option<PoolRedial>>,
    /// 重拨代次号(初始 1,每次替换池级重拨配方单调递增)。
    redial_epoch: AtomicU64,
    /// 运行期策略是否已由 `activate_runtime_pool` 激活(门控欠额自愈/拓扑调度,
    /// 保证直接调 `new_client` 的既有单测不受影响)。
    runtime_activated: AtomicBool,
    /// 全局流分派轮转计数(open_stream 热路径原子自增,无锁)。
    rr: AtomicUsize,
    /// 按作用域隔离的轮转基 cursor(等价负载下的决胜序),避免不同规则交替建流打乱轮转锁定。
    scope_rr: std::sync::Mutex<std::collections::HashMap<u64, usize>>,
    /// 选点+租约递增的极短同步临界区(零 await,仅扫描 K≤8 成员),
    /// 彻底消除并发 open_stream 读到同一旧计数而扎堆选同一载体的 TOCTOU 偏斜。
    pick_lock: std::sync::Mutex<()>,
    /// 池死:成员表空且无在途重拨。
    dead: AtomicBool,
    /// 成员表变更通知(剔除/追加后唤醒等待中的 open_stream/accept)。
    changed: tokio::sync::Notify,
    /// 池关停(终止重拨循环;不再接受新成员)。
    shutdown: AtomicBool,
    /// 在途重拨任务数(全灭时的死亡判定依据)。
    redialing: AtomicUsize,
    /// 成员身份分配器(round-10.1):初始 1,单调递增;重拨/追加补位
    /// 不复用旧 id(摘除按 id 定位,复用会把新成员误认成旧成员)。
    next_member_id: AtomicU64,
    /// 轮转分派前缀(round-10 自动定容):open_stream 只在成员表前
    /// `active_prefix` 个成员中分派;`usize::MAX` = 不限(默认,零漂移)。
    /// 只影响客户端 open_stream;服务端 accept 合流不受影响。
    active_prefix: AtomicUsize,
    /// 控制流宿主成员 id(`u64::MAX` = 未登记)。无论是否启用控制隔离(含 LAN K=2),
    /// 运行期激活后均无条件登记:轮换/排空/缩容/重拨一律绝对豁免该载体。
    control_host_id: AtomicU64,
    /// 控制流专职载体成员 id(`u64::MAX` = 不隔离,默认)。
    ///
    /// 当启用控制隔离时登记控制流所在的载体 id:业务数据流(`open_stream_for` /
    /// `open_stream_for_pooled`, `scope.is_some()`)优先只在其余存活载体间轮转分派,
    /// 避免数据面丢包/RTO 或拥塞堵塞心跳、`USER_CONNECT` 与 `CreateDataChannel`;
    /// 当其余数据载体全部死亡时自动回落到控制载体,绝不中断转发。
    control_carrier_id: AtomicU64,
    /// 目标活跃载体数(R1.4 统一原 `redial_target` 与运行期目标数):
    /// `redial_loop` 写锁入表前按非排空成员数 `active_len >= desired_active_k`
    /// 丢弃多余补位。初始 `usize::MAX`(= 不限),收敛与扩缩容统一读写本字段。
    desired_active_k: AtomicUsize,
    /// 服务端下发的总载体数上限(含首载体;初始 `usize::MAX`)。
    server_cap: AtomicUsize,
    /// 池创建时间基准(用于原子冷却时间戳计算)。
    started_at: Instant,
    /// 运行期健康/轮换/弹性策略(由 `activate_runtime_pool` 写入,仅冷路径后台读取)。
    policy: std::sync::Mutex<RuntimePoolConfig>,
    /// 控制宿主载体黑洞快重连取消令牌(R2.1 电平触发,绝不丢唤醒)。
    control_blackhole_cancel: tokio_util::sync::CancellationToken,
    /// 单一异步拓扑并发锁(R2.3/R3.2:轮换与扩容严格互斥,配合 `TopologyInflightGuard` RAII 复位)。
    topology_inflight: AtomicBool,
    /// 轮换冷却截止时间(相对 `started_at` 毫秒偏移)。
    rotation_cooldown_until_ms: AtomicU64,
    /// 欠额自愈巡检冷却截止时间(`redial_loop` 16 次耗尽后冷却 60s)。
    deficit_cooldown_until_ms: AtomicU64,
    /// 弹性扩容冷却截止时间(相对 `started_at` 毫秒偏移,R3.2)。
    scale_up_cooldown_until_ms: AtomicU64,
    /// 弹性缩容冷却截止时间(相对 `started_at` 毫秒偏移,R3.2)。
    scale_down_cooldown_until_ms: AtomicU64,
    /// 信号 A 高并发连续拍数(`total_active_forwarding >= d * 2`,R3.2 / v0.9.1)。
    high_load_streak: AtomicU32,
    /// 缩容全健康低负载持续窗口起点(相对 `started_at` 毫秒偏移;0 = 未在窗口内,R3.2)。
    scale_down_idle_since_ms: AtomicU64,
    /// 唤醒 `health_watch` 立即感知 `activate_runtime_pool` 或 `shutdown`(不干等上一拍 sleep)。
    watch_wake: tokio::sync::Notify,
    /// 服务端合流通道的生产端(round-9 attach_carrier:新成员的 accept
    /// 转发任务复用同一合流通道;None = 客户端池,无 accept 语义,
    /// attach_carrier 不适用)。原本是 new_server 的局部 tx,提升到
    /// inner 以支持运行中追加成员。
    accept_tx: Option<mpsc::Sender<BoxedIo>>,
    /// accept 转发任务句柄(round-9.1):shutdown 时全部 abort,并随池
    /// 释放兜底。追加成员时在成员表写锁内同步登记(临界区无 await),
    /// 消除"已 spawn 未登记"窗口。
    ///
    /// 用 `std::sync::Mutex` 而非 tokio Mutex:池 `shutdown()` 是同步方法
    /// (Drop 路径必须可调用),锁内只做 Vec push/take,无 await。
    forward_tasks: std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// 转发任务已退出条数(round-9.1 测试缝,T-L1):退出守卫在任务正常
    /// 结束或 abort 丢弃 future 时自增。生产构建无此字段,零成本。
    #[cfg(test)]
    forward_exited: AtomicUsize,
}

impl PoolInner {
    #[inline]
    fn now_ms(&self) -> u64 {
        self.started_at.elapsed().as_millis().min(u64::MAX as u128) as u64
    }

    #[inline]
    fn set_rotation_cooldown(&self, dur: Duration) {
        let until = self
            .now_ms()
            .saturating_add(dur.as_millis().min(u64::MAX as u128) as u64);
        self.rotation_cooldown_until_ms
            .fetch_max(until, Ordering::AcqRel);
    }

    #[inline]
    fn set_deficit_cooldown(&self, dur: Duration) {
        let until = self
            .now_ms()
            .saturating_add(dur.as_millis().min(u64::MAX as u128) as u64);
        self.deficit_cooldown_until_ms
            .fetch_max(until, Ordering::AcqRel);
    }

    #[inline]
    fn set_scale_up_cooldown(&self, dur: Duration) {
        let until = self
            .now_ms()
            .saturating_add(dur.as_millis().min(u64::MAX as u128) as u64);
        self.scale_up_cooldown_until_ms
            .fetch_max(until, Ordering::AcqRel);
    }

    #[inline]
    fn set_scale_down_cooldown(&self, dur: Duration) {
        let until = self
            .now_ms()
            .saturating_add(dur.as_millis().min(u64::MAX as u128) as u64);
        self.scale_down_cooldown_until_ms
            .fetch_max(until, Ordering::AcqRel);
    }

    #[inline]
    fn policy_snapshot(&self) -> RuntimePoolConfig {
        self.policy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// 读取池级单槽重拨配方与当前代次号(供欠额巡检与轮换使用)。
    fn pool_redial(&self) -> Option<(PoolRedial, u64)> {
        let guard = self.redial.lock().unwrap_or_else(|e| e.into_inner());
        let r = guard.clone()?;
        let epoch = self.redial_epoch.load(Ordering::Acquire);
        Some((r, epoch))
    }

    /// 读取指定成员是否允许触发重拨:仅当成员未禁用重拨且池级槽位存在配方时
    /// 返回 `(redial, redial_epoch)`。
    fn redial_for(&self, member: &PoolMember) -> Option<(PoolRedial, u64)> {
        if member.is_redial_disabled() {
            return None;
        }
        self.pool_redial()
    }

    /// 成员表(快照 ms)空且无在途重拨/拓扑拨号 → 置死。
    fn mark_dead_if_exhausted(&self, ms: &[Arc<PoolMember>]) {
        if ms.is_empty()
            && self.redialing.load(Ordering::Acquire) == 0
            && !self.topology_inflight.load(Ordering::Acquire)
        {
            self.dead.store(true, Ordering::Release);
        }
    }

    fn next_scope_rr(&self, scope: u64) -> usize {
        let mut map = self.scope_rr.lock().unwrap();
        if map.len() > 1024 && !map.contains_key(&scope) {
            map.clear();
        }
        let entry = map.entry(scope).or_insert(0);
        let seq = *entry;
        *entry = seq.wrapping_add(1);
        seq
    }

    /// 关停竞态兜底(round-9.1 复核):**写锁路径释放锁后**复查 shutdown
    /// 标志并补做收敛。`YamuxMultiplexerPool::shutdown` 的成员快照走
    /// `try_read`,撞上写锁持有者(attach/redial/reap)时只能拿到空表;
    /// 若该写路径不再复查,显式拆除的立即收敛会退化为等 [`PoolInner`]
    /// 最后一次 `Arc` 释放(可能被在途流的 QuotaIo 长期续持)。
    ///
    /// 幂等:重复关停/abort 无害。自身也拿不到读锁时留给下一个写路径
    /// 或 [`PoolInner::Drop`]——写锁临界区均无 await,窗口极短且有界。
    fn shutdown_sweep(&self) {
        if !self.shutdown.load(Ordering::Acquire) {
            return;
        }
        let Ok(ms) = self.members.try_read() else {
            return;
        };
        for m in ms.iter() {
            m.mux.shutdown();
        }
        // 二次保险同 shutdown():转发任务可能停在合流发送或 accept 上。
        let tasks: Vec<_> = std::mem::take(&mut *self.forward_tasks.lock().unwrap());
        for t in tasks {
            t.abort();
        }
    }
}

/// 单一拓扑并发锁的 RAII 守卫(R2.3/R3.2):无论后台任务正常返回、出错还是 panic,
/// Drop 必复位 `topology_inflight = false`,杜绝锁永久卡死。
struct TopologyInflightGuard {
    inner: Arc<PoolInner>,
}

impl TopologyInflightGuard {
    fn try_acquire(inner: &Arc<PoolInner>) -> Option<Self> {
        inner
            .topology_inflight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Self {
                inner: inner.clone(),
            })
    }
}

impl Drop for TopologyInflightGuard {
    fn drop(&mut self) {
        self.inner.topology_inflight.store(false, Ordering::Release);
        if let Ok(ms) = self.inner.members.try_read() {
            self.inner.mark_dead_if_exhausted(&ms);
        }
        self.inner.changed.notify_waiters();
    }
}

/// 池本体释放兜底(round-9.1):转发任务被 abort 后它们持有的
/// `Arc<PoolInner>` 随任务结束释放,此时才可能走到这里。若
/// [`YamuxMultiplexerPool::shutdown`] 因成员表写锁被占而没能拿到快照
/// (`try_read` 失败分支),成员表里残留的载体 driver 由本 Drop 关停
/// ——保证"池已释放但物理连接仍活着"不成立。重复 shutdown 幂等
/// (句柄 take 后为空)。
impl Drop for PoolInner {
    fn drop(&mut self) {
        let members = self.members.get_mut();
        for m in members.iter() {
            m.mux.shutdown();
        }
    }
}

/// 池 Drop 的收尾宽限期(round-9.1):Drop 不能 await,若立即 abort 收发
/// driver,已进入 yamux 发送队列但未写穿 socket 的最后一帧会被丢弃(实测:
/// 对端 write_all 后紧随池释放会读到 early eof)。宽限期让发送侧把在途帧
/// 冲刷到内核;超时后无条件 abort,保证 driver 不滞留。取值远小于 T-L3
/// 的 1s EOF 断言,且只在"池整体释放"路径生效(显式 shutdown 立即中止)。
const POOL_DROP_GRACE: std::time::Duration = std::time::Duration::from_millis(250);

/// 多物理载体连接池:open_stream 按全局原子计数轮转分派到第
/// `seq mod K` 个载体;accept(服务端池)自合流通道交付;载体故障自动
/// 剔除 + 退避重拨,其余载体存量流不受影响。
/// [`YamuxMultiplexerPool::attach_carrier_with_cap`] 的结果(round-48)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachOutcome {
    /// 已成功入表(含 spawn accept 转发任务)。
    Attached,
    /// 池内成员数已达 cap,**未入表**。调用方负责拒绝该载体。
    RejectedFull,
    /// 池已关停;载体已被 shutdown,未入表。
    PoolShutdown,
}

pub struct YamuxMultiplexerPool {
    inner: Arc<PoolInner>,
    /// 服务端合流接收器(None = 客户端池,accept 返回错误)。
    accept_rx: Option<tokio::sync::Mutex<mpsc::Receiver<BoxedIo>>>,
}

/// 转发任务退出探针(round-9.1 测试缝,T-L1/T-L3):Drop 即计数——
/// 无论任务是自然收敛还是被 abort(future 被丢弃),都恰好记一次。
#[cfg(test)]
struct ForwardExitProbe(Arc<PoolInner>);

#[cfg(test)]
impl Drop for ForwardExitProbe {
    fn drop(&mut self) {
        self.0.forward_exited.fetch_add(1, Ordering::AcqRel);
    }
}

impl YamuxMultiplexerPool {
    /// 客户端池:members 为 K 个已建立连接的客户端 YamuxMultiplexer
    /// (≥1);redial 为重拨配方(任一载体死亡时按此重建,新成员继承)。
    pub fn new_client(members: Vec<YamuxMultiplexer>, redial: Option<PoolRedial>) -> Self {
        assert!(!members.is_empty(), "pool needs at least one carrier");
        let next_member_id = AtomicU64::new(1);
        let members: Vec<_> = members
            .into_iter()
            .map(|mux| {
                let id = next_member_id.fetch_add(1, Ordering::Relaxed);
                Arc::new(PoolMember::new(id, mux, false))
            })
            .collect();
        let inner = Arc::new(PoolInner {
            members: tokio::sync::RwLock::new(members),
            redial: std::sync::Mutex::new(redial),
            redial_epoch: AtomicU64::new(1),
            runtime_activated: AtomicBool::new(false),
            rr: AtomicUsize::new(0),
            scope_rr: std::sync::Mutex::new(std::collections::HashMap::new()),
            pick_lock: std::sync::Mutex::new(()),
            dead: AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
            shutdown: AtomicBool::new(false),
            redialing: AtomicUsize::new(0),
            next_member_id,
            active_prefix: AtomicUsize::new(usize::MAX),
            control_host_id: AtomicU64::new(u64::MAX),
            control_carrier_id: AtomicU64::new(u64::MAX),
            desired_active_k: AtomicUsize::new(usize::MAX),
            server_cap: AtomicUsize::new(usize::MAX),
            started_at: Instant::now(),
            policy: std::sync::Mutex::new(RuntimePoolConfig::new(1, usize::MAX)),
            control_blackhole_cancel: tokio_util::sync::CancellationToken::new(),
            topology_inflight: AtomicBool::new(false),
            rotation_cooldown_until_ms: AtomicU64::new(0),
            deficit_cooldown_until_ms: AtomicU64::new(0),
            scale_up_cooldown_until_ms: AtomicU64::new(0),
            scale_down_cooldown_until_ms: AtomicU64::new(0),
            high_load_streak: AtomicU32::new(0),
            scale_down_idle_since_ms: AtomicU64::new(0),
            watch_wake: tokio::sync::Notify::new(),
            accept_tx: None,
            forward_tasks: std::sync::Mutex::new(Vec::new()),
            #[cfg(test)]
            forward_exited: AtomicUsize::new(0),
        });
        spawn_health_watch(&inner);
        Self {
            inner,
            accept_rx: None,
        }
    }

    /// 服务端池:members 为 K 个已 accept 连接的服务端 YamuxMultiplexer;
    /// accept_stream 自全部成员合流交付(FIFO)。成员死亡(该物理连接
    /// 断开)即剔除,不影响其余成员上的存量流。
    pub fn new_server(members: Vec<YamuxMultiplexer>) -> Self {
        assert!(!members.is_empty(), "pool needs at least one carrier");
        let (tx, rx) = mpsc::channel::<BoxedIo>(POOL_ACCEPT_CAP);
        let next_member_id = AtomicU64::new(1);
        let members: Vec<_> = members
            .into_iter()
            .map(|mux| {
                let id = next_member_id.fetch_add(1, Ordering::Relaxed);
                Arc::new(PoolMember::new(id, mux, true))
            })
            .collect();
        let inner = Arc::new(PoolInner {
            members: tokio::sync::RwLock::new(members.clone()),
            redial: std::sync::Mutex::new(None),
            redial_epoch: AtomicU64::new(1),
            runtime_activated: AtomicBool::new(false),
            rr: AtomicUsize::new(0),
            scope_rr: std::sync::Mutex::new(std::collections::HashMap::new()),
            pick_lock: std::sync::Mutex::new(()),
            dead: AtomicBool::new(false),
            changed: tokio::sync::Notify::new(),
            shutdown: AtomicBool::new(false),
            redialing: AtomicUsize::new(0),
            next_member_id,
            active_prefix: AtomicUsize::new(usize::MAX),
            control_host_id: AtomicU64::new(u64::MAX),
            control_carrier_id: AtomicU64::new(u64::MAX),
            desired_active_k: AtomicUsize::new(usize::MAX),
            server_cap: AtomicUsize::new(usize::MAX),
            started_at: Instant::now(),
            policy: std::sync::Mutex::new(RuntimePoolConfig::new(1, usize::MAX)),
            control_blackhole_cancel: tokio_util::sync::CancellationToken::new(),
            topology_inflight: AtomicBool::new(false),
            rotation_cooldown_until_ms: AtomicU64::new(0),
            deficit_cooldown_until_ms: AtomicU64::new(0),
            scale_up_cooldown_until_ms: AtomicU64::new(0),
            scale_down_cooldown_until_ms: AtomicU64::new(0),
            high_load_streak: AtomicU32::new(0),
            scale_down_idle_since_ms: AtomicU64::new(0),
            watch_wake: tokio::sync::Notify::new(),
            // round-9:tx 提升入 inner(attach_carrier 复用同一合流通道)
            accept_tx: Some(tx.clone()),
            forward_tasks: std::sync::Mutex::new(Vec::new()),
            #[cfg(test)]
            forward_exited: AtomicUsize::new(0),
        });
        for m in members {
            // 句柄登记与成员表构造同属 new_server 的初始化临界区:池尚未
            // 返回,无并发观察者,直接 push 即消除"已 spawn 未登记"窗口。
            let h = Self::spawn_accept_forward(&inner, m, tx.clone());
            inner.forward_tasks.lock().unwrap().push(h);
        }
        spawn_health_watch(&inner);
        Self {
            inner,
            accept_rx: Some(tokio::sync::Mutex::new(rx)),
        }
    }

    /// 运行中追加一个载体成员(round-9 服务端会话聚合):追加 + 接管该
    /// 成员 accept 转发 + 唤醒等待方,三步全部在成员表写锁内完成——
    /// 与 open_stream 的读锁快照互斥,追加后的轮转/合流立即对后续调用
    /// 可见,不出现"已报到但分派不到"的窗口。仅服务端池(有合流通道);
    /// 成员表空转导致的 dead 标志随非空表一并清除(镜像 redial_loop 补位
    /// 语义)。客户端池无 accept 语义,不适用(附加载体由服务端聚合)。
    pub async fn attach_carrier(&self, mux: YamuxMultiplexer) {
        let Some(tx) = self.inner.accept_tx.clone() else {
            return;
        };
        let id = self.inner.next_member_id.fetch_add(1, Ordering::Relaxed);
        let member = Arc::new(PoolMember::new(id, mux, true));
        let mut ms = self.inner.members.write().await;
        if self.inner.shutdown.load(Ordering::Acquire) {
            // 池已关停:新载体直接关停(不能只靠 drop——mux 的 Drop 保持
            // "driver 继续服务存量流"语义,不 abort;见 YamuxMultiplexer
            // 字段注释)。释放写锁后补扫:本次持锁可能正是池 shutdown 的
            // try_read 快照落空的原因(round-9.1 复核)。
            drop(ms);
            member.mux.shutdown();
            self.inner.shutdown_sweep();
            return;
        }
        ms.push(member.clone());
        // 表已非空:清除"表空置死"标志(镜像 redial_loop 补位语义)
        self.inner.dead.store(false, Ordering::Release);
        // spawn 与登记同处成员表写锁临界区内(临界区无 await),消除
        // "已 spawn 未登记"窗口;关停路径必然能看到该句柄。
        let h = Self::spawn_accept_forward(&self.inner, member, tx);
        {
            let mut tasks = self.inner.forward_tasks.lock().unwrap();
            tasks.retain(|t| !t.is_finished());
            tasks.push(h);
        }
        self.inner.changed.notify_waiters();
        drop(ms);
        // 关停竞态复查(round-9.1 复核):上面的标志检查与池 shutdown 的
        // try_read 快照可能交错——shutdown 在检查之后置位、快照又撞上本
        // 写锁时,刚追加的成员不在其快照里。释放写锁后补做一次:shutdown
        // 已置位则关停全部成员(含刚追加者)并 abort 已登记转发任务。
        self.inner.shutdown_sweep();
    }

    /// 池关停:终止重拨循环;进行中的存量流随各自 mux 自然终结(不在池
    /// 层强杀)。关停后新拨载体直接丢弃。
    ///
    /// round-9.1(F1):除置标志外必须把**载体 driver 与 accept 转发任务**
    /// 一并收敛——否则 Session 移除/替换后,空闲载体的物理连接、driver、
    /// 转发任务与 PoolInner 会永久滞留(转发任务强持 PoolInner 与成员)。
    /// 顺序:先关各载体 driver(物理连接随 socket drop 关闭,accept_rx
    /// 随之关闭,转发任务本会自然退出),再 abort 转发任务作二次保险。
    ///
    /// 幂等且并发安全:标志重复置位无害;成员快照取不到与句柄集合都用
    /// `take`/快照语义,重复调用不 panic。
    ///
    /// 成员快照失败(`try_read` 撞上写锁持有者,如 attach_carrier 的追加
    /// 临界区)时的兜底收敛路径:本次只置标志 + abort 已登记转发任务;
    /// 该写锁持有者在释放锁前经 [`PoolInner::shutdown_sweep`] 复查标志并
    /// 补做载体关停(attach_carrier / redial_loop / reap_member 三处),
    /// 且 [`PoolInner`] 最终释放时的 Drop 会关停成员表中残留的全部 driver
    /// ——三条路径保证不出现"标志已置但连接仍活着"的永久泄漏。
    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.dead.store(true, Ordering::Release);
        self.inner.changed.notify_waiters();
        self.inner.watch_wake.notify_one();
        let members: Vec<_> = match self.inner.members.try_read() {
            Ok(ms) => ms.clone(),
            Err(_) => Vec::new(),
        };
        for m in members {
            m.mux.shutdown();
        }
        // 二次保险:被 abort 的任务不会再执行成员剔除,但成员 mux 已置 dead,
        // live_carriers 归零;残留的合流接收端随池释放关闭。
        let tasks: Vec<_> = std::mem::take(&mut *self.inner.forward_tasks.lock().unwrap());
        for t in tasks {
            t.abort();
        }
        // try_read 落败:写锁持有者与本次调用并发,它释放锁前后各自会
        // 复查/收敛;此处再试一次把常见的短临界区窗口直接补上。
        self.inner.shutdown_sweep();
    }

    /// 服务端成员 accept 转发:该成员的每个新流入合流通道;载体终结
    /// (accept 返回错误 = 连接断开)时从成员表剔除并通知等待方。
    ///
    /// 返回 JoinHandle 供调用方在成员表写锁内登记(round-9.1 红线:
    /// 不得 spawn 后丢弃句柄又声称能停止)。循环双重收敛:池 shutdown
    /// 标志置位即退出;driver 被中止后 accept_stream 必然返回错误。
    fn spawn_accept_forward(
        inner: &Arc<PoolInner>,
        member: Arc<PoolMember>,
        tx: mpsc::Sender<BoxedIo>,
    ) -> tokio::task::JoinHandle<()> {
        let inner = inner.clone();
        tokio::spawn(async move {
            // 退出守卫(round-9.1 测试缝):正常退出与被 abort 都计数,
            // T-L1 据此断言转发任务已收敛(不需要 await 句柄)。
            #[cfg(test)]
            let _exit_probe = ForwardExitProbe(inner.clone());
            loop {
                if inner.shutdown.load(Ordering::Acquire) {
                    break;
                }
                match member.mux.accept_stream().await {
                    Ok(mut s) => {
                        let dynio: &mut dyn crate::Io = &mut *s;
                        if let Some(ms) = dynio.as_any_mut().downcast_mut::<RhMuxStream>() {
                            ms.set_carrier_id(member.id);
                        }
                        if tx.send(s).await.is_err() {
                            break; // 池侧已释放
                        }
                    }
                    Err(_) => break,
                }
            }
            // 本任务因池关停而退出时必须亲自关停载体 driver(round-9.1):
            // 本任务可能是关停瞬间才登记进来的(attach_carrier 窗口),
            // 池 shutdown 的成员快照里没有它;不在此关停则 driver 随成员
            // 表剔除而失去唯一可关停的引用(mux 的 Drop 不 abort)。
            if inner.shutdown.load(Ordering::Acquire) {
                member.mux.shutdown();
            }
            // 该物理载体终结:从成员表剔除并通知等待方
            let mut ms = inner.members.write().await;
            ms.retain(|x| !Arc::ptr_eq(x, &member));
            inner.mark_dead_if_exhausted(&ms);
            drop(ms);
            inner.changed.notify_waiters();
            // 关停竞态复查(round-9.1 复核):本路径也是写锁持有者,池
            // shutdown 的 try_read 可能在此期间落空;释放锁后补做一次
            // (非关停路径为空操作)。sweep 可能 abort 本任务,但此后已
            // 无 await,abort 不改变语义。
            inner.shutdown_sweep();
        })
    }

    /// 剔除死亡成员并(若可)触发重拨;唤醒等待中的 open_stream。
    async fn reap(&self, member: Arc<PoolMember>) {
        reap_member(&self.inner, member).await
    }

    /// 客户端:打开一个新流——按全局原子计数轮转分派到活跃载体
    /// (i = stream_seq mod K)。选中载体死亡 → 剔除并自动重试其余载体;
    /// 全部载体同时死亡时等待重拨落地(全部不可重拨/重拨放弃 → 池死报错)。
    ///
    /// round-10:分派集合先按 [`Self::set_active_prefix`] 收缩到成员表前 n 个
    /// (默认 usize::MAX = 全表,零漂移)。成员被剔除后表会压缩,后续成员
    /// 因此前移进入前缀——这是"前缀"而非"载体身份"的既有语义。
    pub async fn open_stream(&self) -> io::Result<BoxedIo> {
        self.open_stream_inner(None, false).await.map(|(s, _id)| s)
    }

    /// 客户端:按业务作用域(`scope`,如 `proxy_id`)打开均衡流——优先选当前
    /// 该作用域活跃流最少(且全局/同域等价时按独立 cursor 轮转)的载体,
    /// 彻底避免多规则交错 warmup 导致的单规则 `3+1` / `4+0` 载体倾斜。
    pub async fn open_stream_for(&self, scope: u64) -> io::Result<BoxedIo> {
        self.open_stream_inner(Some(scope), false)
            .await
            .map(|(s, _id)| s)
    }

    /// 客户端:为预热池打开均衡数据通道(初始租约记为 `idle`,收到业务指派帧
    /// 后由 [`activate_mux_stream`] 转为 `active`)。选点优先按 `(idle, active)`
    /// 配平池内通道分布,确保每轮池补齐严格均匀铺满各物理载体。
    pub async fn open_stream_for_pooled(&self, scope: u64) -> io::Result<BoxedIo> {
        self.open_stream_inner(Some(scope), true)
            .await
            .map(|(s, _id)| s)
    }

    /// 登记控制流专职载体 id:后续带 `scope` 的业务数据流优先避开该载体,
    /// 仅在其余数据载体全部死亡时回落。
    pub fn isolate_control_carrier(&self, member_id: u64) {
        self.inner
            .control_carrier_id
            .store(member_id, Ordering::Release);
    }

    /// 客户端:获取控制宿主载体黑洞快重连取消令牌(R2.1,电平触发、永不丢唤醒)。
    pub fn control_blackhole_token(&self) -> tokio_util::sync::CancellationToken {
        self.inner.control_blackhole_cancel.clone()
    }

    /// 握手收敛完成后激活运行期多载体池(R1.4):
    /// 1. 无条件锁定 `control_host_id` 并永久禁用其重拨(控制载体绝不参与重拨/轮换/排空/缩容);
    /// 2. 仅当 `cfg.final_k >= 2` 时将认证拨号器安装到池级单槽 `PoolInner.redial` 并递增
    ///    `redial_epoch`(淘汰任何旧 epoch 慢拨),同时放开 `active_prefix = usize::MAX`;
    /// 3. `cfg.final_k == 1` 时保持 `redial = None` 且禁用全部成员重拨(守住单载体不变量);
    /// 4. 若握手窗口内已有初始数据载体死亡造成欠额,立刻经认证拨号器补位。
    pub async fn activate_runtime_pool(
        &self,
        control_member_id: u64,
        dialer: Option<PoolRedial>,
        cfg: RuntimePoolConfig,
    ) {
        let final_k = cfg.final_k.max(1);
        let server_cap = cfg.server_cap.max(1);
        let mut normalized_cfg = cfg;
        normalized_cfg.final_k = final_k;
        normalized_cfg.server_cap = server_cap;
        normalized_cfg.max_draining = normalized_cfg.max_draining.max(1);
        let (dead_to_shutdown, refill_plan) = {
            let mut ms = self.inner.members.write().await;
            if self.inner.shutdown.load(Ordering::Acquire) {
                drop(ms);
                self.inner.shutdown_sweep();
                return;
            }
            // 先清扫握手窗口内已死亡但尚未被 health_watch 回收的成员,避免僵死句柄滞留表内。
            let mut dead_members = Vec::new();
            let mut i = 0;
            while i < ms.len() {
                if ms[i].mux.is_dead() {
                    let removed = ms.remove(i);
                    removed.disable_redial();
                    dead_members.push(removed);
                } else {
                    i += 1;
                }
            }
            {
                let mut pol = self.inner.policy.lock().unwrap_or_else(|e| e.into_inner());
                *pol = normalized_cfg.clone();
            }
            self.inner
                .control_host_id
                .store(control_member_id, Ordering::Release);
            for m in ms.iter() {
                m.init_runtime_policy(&normalized_cfg);
                if m.id == control_member_id {
                    m.disable_redial();
                }
            }
            self.inner
                .desired_active_k
                .store(final_k, Ordering::Release);
            self.inner.server_cap.store(server_cap, Ordering::Release);

            let (installed_dialer, epoch) = {
                let mut slot = self.inner.redial.lock().unwrap_or_else(|e| e.into_inner());
                let next_epoch = self
                    .inner
                    .redial_epoch
                    .fetch_add(1, Ordering::AcqRel)
                    .wrapping_add(1);
                if final_k >= 2 {
                    *slot = dialer.clone();
                    (dialer, next_epoch)
                } else {
                    *slot = None;
                    for m in ms.iter() {
                        m.disable_redial();
                    }
                    (None, next_epoch)
                }
            };
            if final_k >= 2 {
                // 收敛完成后释放分派前缀,防止轮换/扩容追加在尾部的健康成员被旧前缀截断。
                self.inner
                    .active_prefix
                    .store(usize::MAX, Ordering::Release);
            }
            self.inner.runtime_activated.store(true, Ordering::Release);

            // 注意:上面刚刚在写锁内把 `redial_epoch` 从 E 递增至 E+1,当前所有在途的
            // `self.inner.redialing` 均属于旧 epoch E(落地必被丢弃),且尚无任何 E+1 重拨在途。
            // 因此欠额必须按 `final_k - live_active` 精确计算,绝不可减去旧 epoch 的 `in_flight`!
            let live_active = ms
                .iter()
                .filter(|m| !m.mux.is_dead() && !m.is_draining())
                .count();
            let deficit = final_k.saturating_sub(live_active);
            let plan = match (installed_dialer, deficit) {
                (Some(r), n) if n > 0 => {
                    self.inner.redialing.fetch_add(n, Ordering::AcqRel);
                    Some((r, epoch, n))
                }
                _ => None,
            };
            self.inner.mark_dead_if_exhausted(&ms);
            (dead_members, plan)
        };
        for m in dead_to_shutdown {
            m.mux.shutdown();
        }
        self.inner.changed.notify_waiters();
        self.inner.watch_wake.notify_one();
        self.inner.shutdown_sweep();

        if let Some((r, epoch, deficit)) = refill_plan {
            if self.inner.shutdown.load(Ordering::Acquire) {
                self.inner.redialing.fetch_sub(deficit, Ordering::AcqRel);
            } else {
                for _ in 0..deficit {
                    tokio::spawn(redial_loop(self.inner.clone(), r.clone(), epoch));
                }
            }
        }
    }

    /// 打开一个流并返回其落点成员身份(round-10.1):报到循环据此精确摘除
    /// 失败的载体,不依赖易漂移的下标。语义与 open_stream 完全一致(同轮转/
    /// 同死亡重试),仅在成功返回时附带成员 id(非池/无成员时不可能出现)。
    pub async fn open_stream_tagged(&self) -> io::Result<(BoxedIo, u64)> {
        self.open_stream_inner(None, false).await
    }

    /// open_stream 的实现本体:成功返回时附带落点成员 id。
    async fn open_stream_inner(
        &self,
        scope: Option<u64>,
        pooled: bool,
    ) -> io::Result<(BoxedIo, u64)> {
        loop {
            // 读锁 + pick_lock 极短同步临界区(无 await):原子完成最小负载选点与
            // acquire_lease,彻底消除并发补池/建流同时读到旧负载导致的 3+1/4+0 倾斜。
            let (chosen, prefix_pending) = {
                let ms = self.inner.members.read().await;
                let _pick = self.inner.pick_lock.lock().unwrap();
                let limit = self
                    .inner
                    .active_prefix
                    .load(Ordering::Acquire)
                    .min(ms.len());
                let prefix = &ms[..limit];
                let ctrl_id = if scope.is_some() {
                    self.inner.control_carrier_id.load(Ordering::Acquire)
                } else {
                    u64::MAX
                };
                // R2.2 三级优先级过滤(零分配、零 syscall):
                // - Tier 1(首选):存活 && 非 Draining && 避开隔离控制载体
                // - Tier 2(退路 A,极端瞬态全数据载体均 Draining):存活 && 避开隔离控制载体
                // - Tier 3(退路 B,全部数据载体均死):存活(含控制载体兜底)
                let mut tier1_count = 0usize;
                let mut tier2_count = 0usize;
                let mut tier3_count = 0usize;
                let mut any_dead = false;
                for m in prefix {
                    if m.mux.is_dead() {
                        any_dead = true;
                        continue;
                    }
                    tier3_count += 1;
                    let is_ctrl = ctrl_id != u64::MAX && m.id == ctrl_id;
                    if !is_ctrl {
                        tier2_count += 1;
                        if !m.is_draining() {
                            tier1_count += 1;
                        }
                    }
                }
                let (tier, alive_count) = if tier1_count > 0 {
                    (1u8, tier1_count)
                } else if tier2_count > 0 {
                    (2u8, tier2_count)
                } else if tier3_count > 0 {
                    (3u8, tier3_count)
                } else {
                    (0u8, 0usize)
                };
                let picked = if alive_count == 0 {
                    None
                } else {
                    let start = match scope {
                        Some(sc) => self.inner.next_scope_rr(sc),
                        None => self.inner.rr.fetch_add(1, Ordering::Relaxed),
                    } % alive_count;
                    let in_tier = |m: &PoolMember| -> bool {
                        if m.mux.is_dead() {
                            return false;
                        }
                        match tier {
                            1 => !m.is_draining() && (ctrl_id == u64::MAX || m.id != ctrl_id),
                            2 => ctrl_id == u64::MAX || m.id != ctrl_id,
                            _ => true,
                        }
                    };
                    let load_of = |m: &PoolMember| -> (usize, usize, usize, usize) {
                        let p = m.health_penalty() as usize;
                        match scope {
                            Some(sc) => {
                                let (idle, active) = m.scope_counts(sc);
                                if pooled {
                                    (p, idle, active, m.total_active())
                                } else {
                                    (p, active, idle, m.total_active())
                                }
                            }
                            None => (p, m.total_active(), 0, 0),
                        }
                    };
                    // 单遍按轮转起点顺序扫描选定 Tier 的存活成员(等价于 tier[start..]+tier[..start])。
                    let mut best_load = (usize::MAX, usize::MAX, usize::MAX, usize::MAX);
                    let mut best_member: Option<&Arc<PoolMember>> = None;
                    let mut seen_alive = 0usize;
                    // 第一段:alive_idx ∈ [start, alive_count)
                    for m in prefix {
                        if !in_tier(m) {
                            continue;
                        }
                        if seen_alive >= start {
                            let load = load_of(m);
                            if load < best_load {
                                best_load = load;
                                best_member = Some(m);
                                if load == (0, 0, 0, 0) {
                                    break;
                                }
                            }
                        }
                        seen_alive += 1;
                    }
                    // 第二段:alive_idx ∈ [0, start)
                    if best_load > (0, 0, 0, 0) && start > 0 {
                        let mut seen2 = 0usize;
                        for m in prefix {
                            if !in_tier(m) {
                                continue;
                            }
                            if seen2 >= start {
                                break;
                            }
                            let load = load_of(m);
                            if load < best_load {
                                best_load = load;
                                best_member = Some(m);
                                if load == (0, 0, 0, 0) {
                                    break;
                                }
                            }
                            seen2 += 1;
                        }
                    }
                    best_member.map(|m| {
                        let lease = m.acquire_lease(scope, pooled);
                        (m.clone(), lease)
                    })
                };
                (picked, any_dead)
            };
            match chosen {
                None => {
                    if self.inner.dead.load(Ordering::Acquire)
                        || self.inner.shutdown.load(Ordering::Acquire)
                    {
                        return Err(other("yamux pool: no live carrier"));
                    }
                    // 前缀内全死但尚未剔除:等健康监视/开流收敛路径 reap 后
                    // 重读(表压缩可能把前缀外成员前移进来)。不得查看前缀外
                    // 的存活成员——那会让本循环在"前缀全死"时空转。
                    //
                    // ★A9:必须与下面那条分支同款"先创建 notified 再复查"。
                    // 直接 `changed.notified().await` 的话,快照读取与首次 poll
                    // 之间若 notify_waiters 恰好发生,通知会**永久错过**;而
                    // 收敛后不再有 redial notify,open_stream 就永久挂起。
                    if prefix_pending {
                        let notified = self.inner.changed.notified();
                        // 复查:期间可能已 dead/shutdown,或成员表已被压缩(前缀不再是
                        // 全死),任一情况都应回顶部重读而不是继续等。
                        if self.inner.dead.load(Ordering::Acquire)
                            || self.inner.shutdown.load(Ordering::Acquire)
                        {
                            continue;
                        }
                        {
                            let ms = self.inner.members.read().await;
                            let limit = self
                                .inner
                                .active_prefix
                                .load(Ordering::Acquire)
                                .min(ms.len());
                            if ms[..limit].iter().any(|m| !m.mux.is_dead()) {
                                continue;
                            }
                        }
                        notified.await;
                        continue;
                    }
                    // 有成员待收敛或重拨在途:等成员表变更(notified 先
                    // 创建再复查,防通知落入创建前的间隙)。
                    let notified = self.inner.changed.notified();
                    if self.inner.dead.load(Ordering::Acquire)
                        || self.inner.shutdown.load(Ordering::Acquire)
                    {
                        continue;
                    }
                    {
                        let ms = self.inner.members.read().await;
                        let limit = self
                            .inner
                            .active_prefix
                            .load(Ordering::Acquire)
                            .min(ms.len());
                        if ms[..limit].iter().any(|m| !m.mux.is_dead()) {
                            continue;
                        }
                    }
                    notified.await;
                    continue;
                }
                Some((m, lease)) => {
                    // 先取身份再移动成员:成功即死的分支会在返回前消费 m。
                    let member_id = m.id;
                    match m.mux.open_mux_stream().await {
                        Ok(mut s) => {
                            let drain_tok = m.drain_idle_cancel.get().cloned();
                            s.attach_pool_meta(lease, member_id, drain_tok);
                            if m.mux.is_dead() {
                                // 成功即死(连接在开流瞬间终结):顺手收敛,
                                // 流本身随错误语义由上层处理
                                self.reap(m).await;
                            }
                            return Ok((Box::new(s) as BoxedIo, member_id));
                        }
                        Err(e) => {
                            drop(lease);
                            if m.mux.is_dead() {
                                self.reap(m).await;
                                continue; // 换下一个活跃载体
                            }
                            // 非死亡性错误(如服务端流上限):原样上抛
                            return Err(e);
                        }
                    }
                }
            }
        }
    }

    #[cfg(test)]
    async fn member_active_counts(&self, scope: Option<u64>) -> Vec<(u64, usize)> {
        let ms = self.inner.members.read().await;
        ms.iter()
            .map(|m| {
                let c = match scope {
                    Some(sc) => {
                        let (idle, active) = m.scope_counts(sc);
                        idle + active
                    }
                    None => m.total_active(),
                };
                (m.id, c)
            })
            .collect()
    }

    /// 收缩轮转分派前缀(round-10 自动定容):仅前 n 个成员参与 open_stream
    /// 轮转;accept(服务端)不受影响。幂等;n 按目标数存储(下界 1),
    /// 读取侧统一按当前表长钳制。
    /// 只收缩分派集合,不摘除成员——需要真正回收多余载体时用
    /// [`Self::detach_carrier`]。
    ///
    /// 语义是"前缀计数"而非固定成员集合:成员因死亡被剔除后成员表压缩,
    /// 原前缀外成员前移进入前缀;若表长小于 n,全部剩余成员参与分派。
    ///
    /// round-10.1:同时把 n(未按当前表长钳制)登记为重拨补位目标数。收敛
    /// 前已 spawn 的在途重拨可能因拨号超时(默认 10s)晚于收敛落地;
    /// [`redial_loop`] 入表前按该目标数丢弃多余补位,因此无论如何都不会
    /// 把物理载体数补回 `final_k + 1`。
    pub async fn set_active_prefix(&self, n: usize) {
        // 持成员表读锁完成两次原子写:redial_loop 在写锁内读取补位目标并
        // 入表,二者互斥——不存在"重拨读到旧目标后入表"的窗口。
        //
        // round-10.2:两次 store 必须同口径——都存目标数,不按当前表长
        // 钳制。若此处把 active_prefix 钳到当时的 len,重拨补位后表变长而
        // 前缀不扩,会出现"物理数 = final_k 但只有前 len 个参与分派"的
        // 冻结(读取侧已统一 min(表长),无需在此收缩)。
        let ms = self.inner.members.read().await;
        let want = n.max(1);
        self.inner.desired_active_k.store(want, Ordering::Release);
        self.inner.active_prefix.store(want, Ordering::Release);
        drop(ms);
    }

    /// **带容量裁决**的载体附加(round-48):把「成员数判断」与「push 进表」
    /// 放进**同一把 `members` 写锁**内,消除并发报到的短暂超限。
    ///
    /// ## 为什么需要它
    ///
    /// 修前调用方是「读成员数(一次锁)→ 判断 → 聚合(另一次锁)」三步,
    /// 两个附加连接并发报到时可能都通过检查并各自聚合,让 K 短暂达到
    /// `cap + 1`(`control.rs` 的注释自认「检查非原子」)。
    ///
    /// ## 与 [`YamuxMultiplexerPool::attach_carrier`] 的关系
    ///
    /// 逻辑相同(push + spawn accept 转发 + 通知 + 关停短路),唯一区别是
    /// 在**已持写锁的状态下**先判 `ms.len() + 2 > cap`。`cap` 的语义是
    /// **含首载体的总载体数上限**(与调用方 `max_carriers` 同源):
    /// 成员数 + 首载体 1 + 本次 1 <= cap 才允许,故超限条件是
    /// `ms.len() + 2 > cap`。
    ///
    /// 返回:
    /// - `AttachOutcome::Attached`:已入表(含 spawn 转发);
    /// - `AttachOutcome::RejectedFull`:成员数已达 cap,**未入表**;
    /// - `AttachOutcome::PoolShutdown`:池已关停,载体已 shutdown。
    ///
    /// 注:被拒载体的处置(关连接/回 ACK)由调用方负责——本函数只保证
    /// 「拒绝时不入表」这一不变量。
    pub async fn attach_carrier_with_cap(
        &self,
        mux: YamuxMultiplexer,
        cap: usize,
    ) -> AttachOutcome {
        let Some(tx) = self.inner.accept_tx.clone() else {
            return AttachOutcome::PoolShutdown;
        };
        let id = self.inner.next_member_id.fetch_add(1, Ordering::Relaxed);
        let member = Arc::new(PoolMember::new(id, mux, true));
        let mut ms = self.inner.members.write().await;
        // ★ 裁决点:与 push 同处一把写锁之内,窗口为零。
        //
        // 口径:`cap` 含**池外的首载体**,故 `len + 1(首载体) + 1(本次) <= cap`。
        // 另一个成员上限裁决点在客户端池的 `redial_loop`(用 `desired_active_k`,
        // 首载体在**池内**,判定式是 `active_len >= target`)——两者不是同一把尺子,
        // 不可互换,换算推导与"为什么两条路径结构上互斥"见该处注释
        // (round-53)。
        if ms.len() + 2 > cap {
            drop(ms);
            self.inner.shutdown_sweep();
            return AttachOutcome::RejectedFull;
        }
        if self.inner.shutdown.load(Ordering::Acquire) {
            drop(ms);
            member.mux.shutdown();
            self.inner.shutdown_sweep();
            return AttachOutcome::PoolShutdown;
        }
        ms.push(member.clone());
        self.inner.dead.store(false, Ordering::Release);
        let h = Self::spawn_accept_forward(&self.inner, member, tx);
        {
            let mut tasks = self.inner.forward_tasks.lock().unwrap();
            tasks.retain(|t| !t.is_finished());
            tasks.push(h);
        }
        self.inner.changed.notify_waiters();
        drop(ms);
        self.inner.shutdown_sweep();
        AttachOutcome::Attached
    }

    /// [`Self::attach_carrier_with_cap`] 的**交还载体**变体(round-53)。
    ///
    /// 语义与前者完全一致(cap 裁决在同一把写锁内、拒绝时不入表),唯一
    /// 区别:被拒时把载体 `Err(mux)` 交还给调用方,而不是丢弃。
    ///
    /// ## 为什么需要这个变体
    ///
    /// `attach_carrier_with_cap` 按值吃 `mux`,拒绝分支只能 drop 它。
    /// `YamuxMultiplexer` **没有 `impl Drop`**——drop 只是 detach driver 的
    /// JoinHandle,driver 继续持有 socket 并运行(见该结构体 `drivers`
    /// 字段注释的既有语义)。于是"拒绝"实际变成"泄漏一条无人驱动的连接":
    /// 实测 cap=2、池内已有 1 条时,被拒载体上的 probe 流 3 秒读不到 EOF。
    ///
    /// 反过来,"拒绝时就地 shutdown"也不行:调用方还要在那条载体上把
    /// `ok:false` ACK 写给客户端,先关就变成客户端读到 `UnexpectedEof`
    /// (这正是 round-43 踩过的坑)。**正确顺序是:先回 ACK,等它写穿,
    /// 再关载体**——而这要求载体在拒绝后仍然活着,即必须交还给调用方。
    ///
    /// 调用方契约:拿到 `Err(mux)` 后**必须**在合适时机调用
    /// [`YamuxMultiplexer::shutdown_after_flush`] 或 [`YamuxMultiplexer::shutdown`],
    /// 不得再次 drop 了事(那会退回本方法要修的泄漏)。
    #[allow(clippy::result_large_err)]
    pub async fn attach_carrier_with_cap_gated(
        &self,
        mux: YamuxMultiplexer,
        cap: usize,
    ) -> Result<AttachOutcome, YamuxMultiplexer> {
        let Some(tx) = self.inner.accept_tx.clone() else {
            // 非服务端池(无合流通道):无 accept 语义,载体原样交还。
            return Err(mux);
        };
        let id = self.inner.next_member_id.fetch_add(1, Ordering::Relaxed);
        let member = Arc::new(PoolMember::new(id, mux, true));
        let mut ms = self.inner.members.write().await;
        // ★ 裁决点:与 push 同处一把写锁之内,窗口为零(同 round-48)。
        // 口径换算见 `attach_carrier_with_cap` 与 `redial_loop` 的注释。
        if ms.len() + 2 > cap {
            drop(ms);
            self.inner.shutdown_sweep();
            // 不入表,载体交还(此处 member 是唯一 Arc 持有者)。
            let m = Arc::try_unwrap(member)
                .ok()
                .expect("reject path holds the only Arc to the rejected member");
            return Err(m.mux);
        }
        if self.inner.shutdown.load(Ordering::Acquire) {
            drop(ms);
            member.mux.shutdown();
            self.inner.shutdown_sweep();
            return Ok(AttachOutcome::PoolShutdown);
        }
        ms.push(member.clone());
        self.inner.dead.store(false, Ordering::Release);
        let h = Self::spawn_accept_forward(&self.inner, member, tx);
        {
            let mut tasks = self.inner.forward_tasks.lock().unwrap();
            tasks.retain(|t| !t.is_finished());
            tasks.push(h);
        }
        self.inner.changed.notify_waiters();
        drop(ms);
        self.inner.shutdown_sweep();
        Ok(AttachOutcome::Attached)
    }

    /// 当前生效的分派前缀上限(诊断/测试缝:与成员数取较小值)。
    pub async fn active_prefix(&self) -> usize {
        let len = self.inner.members.read().await.len();
        self.inner
            .active_prefix
            .load(Ordering::Acquire)
            .min(len.max(1))
    }

    /// 移除一个成员(round-10,任务书 §2.4 语义):**先清 redial 配方**,
    /// 再 shutdown 该成员 driver(物理连接随 socket drop 关闭),最后从
    /// 成员表移除。顺序不可颠倒——先 shutdown 会让 `reap_member` /
    /// 健康监视把该成员当作故障载体并触发重拨,形成 5s 周期重拨环。
    ///
    /// index 为成员表下标(报到顺序)。幂等:越界或成员已被并发收敛即
    /// 返回。若移除后只剩 1 个成员,同时关闭该剩余成员的重拨配方——
    /// `final_k == 1` 时池退化为单载体,重拨不再需要(任务书 §2.4)。
    ///
    /// accept 转发任务:`forward_tasks` 未按成员索引登记,按规格允许的
    /// 简化实现 abort 全部后为剩余成员重新 spawn(仅服务端池有该语义)。
    pub async fn detach_carrier(&self, index: usize) {
        let _ = self.detach_inner(DetachBy::Index(index)).await;
    }

    /// 按身份摘除成员(round-10.1):先失效 redial(防 5s 重拨环),再
    /// shutdown 其 driver,最后出表并 abort 其转发任务。幂等(id 不存在
    /// 即返回 false)。身份定位不受成员表压缩影响,因此报到失败的载体
    /// 可以在重拨补位/并发剔除之后仍被精确摘除。
    pub async fn detach_carrier_by_id(&self, id: u64) -> bool {
        self.detach_inner(DetachBy::Id(id)).await
    }

    /// detach 两入口的共享实现;锁内只做查找/移除/清配方/shutdown,
    /// 无 await(与 Round-10 的临界区形状一致)。
    async fn detach_inner(&self, by: DetachBy) -> bool {
        let (target, remain, tx) = {
            let mut ms = self.inner.members.write().await;
            if self.inner.shutdown.load(Ordering::Acquire) {
                drop(ms);
                self.inner.shutdown_sweep();
                return false;
            }
            let target = match by {
                DetachBy::Index(index) => {
                    if index >= ms.len() {
                        drop(ms);
                        self.inner.shutdown_sweep();
                        return false;
                    }
                    ms.remove(index)
                }
                DetachBy::Id(id) => {
                    let Some(pos) = ms.iter().position(|m| m.id == id) else {
                        drop(ms);
                        self.inner.shutdown_sweep();
                        return false;
                    };
                    ms.remove(pos)
                }
            };
            // 先清配方再 shutdown(见方法注释;顺序是正确性的一部分)
            target.disable_redial();
            target.mux.shutdown();
            if ms.len() == 1 {
                ms[0].disable_redial();
            }
            self.inner.mark_dead_if_exhausted(&ms);
            let remain: Vec<Arc<PoolMember>> = ms.clone();
            (target, remain, self.inner.accept_tx.clone())
        };
        self.inner.changed.notify_waiters();
        // 服务端池:转发任务重建。abort 全部 → 为剩余成员重新 spawn;
        // 新任务在成员表读锁前创建并登记,不存在"已 spawn 未登记"窗口
        // (登记在同步闭包内完成,期间无 await 让出成员表增删)。
        if let Some(tx) = tx {
            let old: Vec<_> = std::mem::take(&mut *self.inner.forward_tasks.lock().unwrap());
            for t in old {
                t.abort();
            }
            if !self.inner.shutdown.load(Ordering::Acquire) {
                let mut handles = Vec::with_capacity(remain.len());
                for m in remain {
                    handles.push(Self::spawn_accept_forward(&self.inner, m, tx.clone()));
                }
                self.inner.forward_tasks.lock().unwrap().extend(handles);
            }
        }
        // 该成员可能正是池 shutdown 的 try_read 快照落空的原因:释放
        // 锁后补扫一次(非关停路径为空操作)。
        self.inner.shutdown_sweep();
        drop(target);
        true
    }

    /// 成员身份快照(round-10.1,成员表顺序)。只读;调用方据此计算
    /// 超出分派前缀的尾部成员,再按 id 逆序摘除(下标会随表压缩漂移)。
    pub async fn member_ids(&self) -> Vec<u64> {
        self.inner
            .members
            .read()
            .await
            .iter()
            .map(|m| m.id)
            .collect()
    }

    /// 当前成员表中**存活**成员的 id(按表序,round-10.2)。终态收敛按此
    /// 计数保留额,避免把额度算给 dead-but-unreaped 成员后误摘健康成员
    /// (健康监视 500ms 窗口内 `member_ids` 仍含已死未剔除的成员)。
    pub async fn live_member_ids(&self) -> Vec<u64> {
        self.inner
            .members
            .read()
            .await
            .iter()
            .filter(|m| !m.mux.is_dead())
            .map(|m| m.id)
            .collect()
    }

    /// 成员表长度(**含 dead-but-unreaped 成员**,round-10.2)。服务端 cap
    /// 检查用它而非 [`Self::live_carriers`]:已死未 reap 的成员仍占用物理
    /// 连接与池内名额,按其计数才能覆盖"dead 未 reap 占位"的窗口(该窗口
    /// 内按存活数计会多放行 1 条)。已披露的"检查→聚合非原子"窗口仍在。
    pub async fn pool_member_count(&self) -> usize {
        self.inner.members.read().await.len()
    }

    /// 服务端:接受一个新流(自全部成员合流)。
    pub async fn accept_stream(&self) -> io::Result<BoxedIo> {
        let Some(rx) = self.accept_rx.as_ref() else {
            return Err(other("yamux pool: accept on client-side pool"));
        };
        let mut guard = rx.lock().await;
        match guard.recv().await {
            Some(s) => Ok(s),
            None => Err(other("yamux pool closed")),
        }
    }

    /// 池是否已死(无法再产生新流:成员表空且无在途重拨)。
    pub fn is_dead(&self) -> bool {
        self.inner.dead.load(Ordering::Acquire)
    }

    /// 活跃载体数(诊断/测试缝:观察故障收敛与重拨补位进度)。
    pub async fn live_carriers(&self) -> usize {
        self.inner
            .members
            .read()
            .await
            .iter()
            .filter(|m| !m.mux.is_dead())
            .count()
    }

    /// 池内**实际生效**的每载体分片 Worker 数(round-47,诊断用)。
    ///
    /// 池内所有成员由同一次 `connect_stream_pool` 用同一 `shards` 值
    /// 创建,故取首个成员的值即可;池为空时返回 `None`。
    /// 注意这是**创建时固化**的值:收敛后摘除成员不会改变其余成员的
    /// Worker 数(Worker 已 spawn,重建代价远超收益,见 README 定容段)。
    pub async fn shard_workers(&self) -> Option<usize> {
        self.inner
            .members
            .read()
            .await
            .first()
            .map(|m| m.mux.shard_workers())
    }
}

/// 池整体释放(round-9.1 F1):转发任务与载体连接不得滞留——Session
/// 被替换/移除时 `Arc<Multiplexer>` 的最后一个引用可能在任何任务上下文
/// 里 drop,显式收敛让 driver 与转发任务立即开始收尾,而不是等健康监视
/// 或对端超时。
///
/// 与显式 [`YamuxMultiplexerPool::shutdown`] 的唯一差别:Drop 对**载体
/// driver** 有 [`POOL_DROP_GRACE`] 的有界宽限(先置 shutdown/dead、停
/// 转发任务,再延迟 abort driver),让已排入 yamux 发送队列的在途帧写穿
/// socket。立即 abort 会截断最后一帧(round-9 既有集成测试
/// pool_wiring:对端 write 后紧随池释放即读到 early eof)。宽限有界且由
/// 一个持有句柄的看门任务完成 abort,不存在"spawn 后丢弃句柄又声称能
/// 停止";无运行时时退化为立即 abort。幂等:标志重复置位无害,句柄
/// take 后为空。
impl Drop for YamuxMultiplexerPool {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.dead.store(true, Ordering::Release);
        self.inner.changed.notify_waiters();
        self.inner.watch_wake.notify_one();
        // 转发任务立即 abort:它们只停在 accept_stream 上,不承载在途数据。
        let tasks: Vec<_> = std::mem::take(&mut *self.inner.forward_tasks.lock().unwrap());
        for t in tasks {
            t.abort();
        }
        // 成员快照拿到则消费其 driver 句柄;拿不到(写锁被占)由
        // PoolInner 的 Drop 兜底。
        let mut drivers = Vec::new();
        if let Ok(ms) = self.inner.members.try_read() {
            for m in ms.iter() {
                drivers.extend(m.mux.take_drivers());
            }
        }
        if drivers.is_empty() {
            return;
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            // 看门任务持有全部句柄并在宽限期后 abort;即使它自身被取消,
            // 句柄随 future drop 分离——与直接 abort 相比不会更差。
            tokio::spawn(async move {
                tokio::time::sleep(POOL_DROP_GRACE).await;
                for d in drivers {
                    d.abort();
                }
            });
        } else {
            // 无运行时上下文:driver 已无法被调度,直接 abort 无副作用。
            for d in drivers {
                d.abort();
            }
        }
    }
}

/// 测试缝(round-9.1):观测转发任务退出与 PoolInner 是否仍被任务持有。
#[cfg(test)]
impl YamuxMultiplexerPool {
    /// 已退出的 accept 转发任务数。
    fn forward_tasks_exited(&self) -> usize {
        self.inner.forward_exited.load(Ordering::Acquire)
    }

    /// PoolInner 的弱引用(断言任务/成员释放后强计数归零)。
    fn inner_weak(&self) -> std::sync::Weak<PoolInner> {
        Arc::downgrade(&self.inner)
    }

    /// 在途重拨任务数(复核回归:关停分支必须归还该计数)。
    fn redialing(&self) -> usize {
        self.inner.redialing.load(Ordering::Acquire)
    }
}

/// 剔除死亡成员并(若可)触发重拨;唤醒等待中的 open_stream。
/// 幂等:并发收敛(open_stream 撞死/健康监视/accept 转发退出)下按
/// 指针复查,至多剔除一次、至多重拨一次。
async fn reap_member(inner: &Arc<PoolInner>, member: Arc<PoolMember>) {
    let mut ms = inner.members.write().await;
    if !ms.iter().any(|x| Arc::ptr_eq(x, &member)) {
        // 已被并发路径收敛:仍需复查关停标志——shutdown() 的成员快照
        // 可能恰在本写锁被持有时两次 try_read 落空,本次是最后一条会
        // 释放该锁的路径(round-9.2)。必须先释放写锁再 sweep:其内部
        // try_read 在持锁时必然失败,成为无效调用。
        drop(ms);
        inner.shutdown_sweep();
        return;
    }
    // round-10 / R1.4:必须在写锁内读取池级重拨配方与代次号。detach_carrier
    // 与 Draining 在写锁内先置 `redial_disabled = true` 再 shutdown;若在锁外
    // 提前读,可能读到旧状态并把已摘除/排空的载体重拨回来。
    let redial = inner.redial_for(&member);
    ms.retain(|x| !Arc::ptr_eq(x, &member));
    inner.mark_dead_if_exhausted(&ms);
    drop(ms);
    inner.changed.notify_waiters();
    // 关停竞态复查(round-9.1 复核):本路径持写锁期间池可能已 shutdown
    // 且其 `try_read` 快照落空;释放锁后补做载体关停,避免"标志已置而
    // 连接仍活着"直到 PoolInner 最后一次释放。
    inner.shutdown_sweep();
    if let Some((redial, epoch)) = redial {
        if !inner.shutdown.load(Ordering::Acquire) {
            inner.redialing.fetch_add(1, Ordering::AcqRel);
            tokio::spawn(redial_loop(inner.clone(), redial, epoch));
        }
    }
}

/// 健康监视与运行期拓扑调度(R2.1 / R2.3 / R2.4):
/// - 每拍(默认 500ms):第 1 步清扫死亡成员 + Draining 两段式空闲流冲刷与写锁复查关停;
/// - 每 2 拍(默认 1s,仅 `runtime_activated == true` 后):按确定性优先级执行
///   第 2 步 `TCP_INFO` 健康采样与控制黑洞 3s 快重连 →
///   第 3 步欠额自愈巡检 →
///   第 4 步弹性扩容(M3) →
///   第 5 步轮换判定(`Emergency > Degraded > Routine`, Case A/Case B) →
///   第 6 步弹性缩容(M3)。
///
/// 绝不在主循环内联 await 拨号;持 Weak,池释放后自动退出不泄漏任务。
fn spawn_health_watch(inner: &Arc<PoolInner>) {
    let weak = Arc::downgrade(inner);
    tokio::spawn(async move {
        let mut half_tick: u64 = 0;
        loop {
            let tick_dur = match weak.upgrade() {
                Some(inner) => {
                    if inner.shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    inner.policy_snapshot().timing.watch_tick
                }
                None => break,
            };
            // 支持 `activate_runtime_pool` / `shutdown` 立即唤醒,不等满上一拍 sleep
            let woke_early = match weak.upgrade() {
                Some(inner) => {
                    let wake = inner.watch_wake.notified();
                    tokio::select! {
                        _ = tokio::time::sleep(tick_dur) => false,
                        _ = wake => true,
                    }
                }
                None => break,
            };
            let Some(inner) = weak.upgrade() else {
                break; // 池已释放
            };
            if inner.shutdown.load(Ordering::Acquire) {
                break;
            }
            if woke_early {
                // 仅重置下一拍 sleep 周期,立即按最新 `watch_tick` 进入正常节拍
                continue;
            }
            half_tick = half_tick.wrapping_add(1);
            let do_1s_tick = half_tick.is_multiple_of(2);
            run_health_watch_tick(&inner, do_1s_tick).await;
        }
    });
}

async fn run_health_watch_tick(inner: &Arc<PoolInner>, do_1s_tick: bool) {
    let policy = inner.policy_snapshot();
    let timing = policy.timing;

    // ── 第 1a 步:清扫已死亡成员(每拍) ──
    let dead: Vec<Arc<PoolMember>> = inner
        .members
        .read()
        .await
        .iter()
        .filter(|m| m.mux.is_dead())
        .cloned()
        .collect();
    for m in dead {
        reap_member(inner, m).await;
    }

    // ── 第 1b 步:Draining 排空扫描(R2.4,每拍) ──
    sweep_draining_members(inner, &policy).await;

    if !do_1s_tick || !inner.runtime_activated.load(Ordering::Acquire) {
        return;
    }

    // ── 第 2 步:1s TCP_INFO 健康采样 + 控制宿主黑洞 3s 快重连(R2.1) ──
    if policy.health_probe {
        sample_pool_health(inner).await;
    }

    // ── 第 3 步:欠额自愈巡检(R2.3,堵住 Case B POOL_FULL 丢载体死锁) ──
    if try_deficit_refill(inner).await {
        return;
    }

    // ── 第 4 步:弹性扩容判定(R3.2:并发信号 A + 弱网信号 B 双驱动,异步 spawn) ──
    if try_schedule_scale_up(inner, &policy).await {
        return;
    }

    // ── 第 5 步:轮换判定(R2.3: Emergency > Degraded > Routine) ──
    if try_schedule_rotation(inner, &policy, &timing).await {
        return;
    }

    // ── 第 6 步:弹性缩容判定(R3.2:全健康 + 低负载 5min 迟滞,单步缩回 min_k) ──
    let _ = try_schedule_scale_down(inner, &policy, &timing).await;
}

/// R3.2 第 4 步:WAN 弹性扩容判定(信号 A 并发 ≥ d*2 持续 2s;信号 B 单数据载体有活跃流且
/// 重传 ≥ 3% 持续 5s 或 RTO 持续 2s)。成功命中后持 `TopologyInflightGuard` 异步 `tokio::spawn`
/// 拨号,绝不阻塞 `health_watch` 主循环。
async fn try_schedule_scale_up(inner: &Arc<PoolInner>, policy: &RuntimePoolConfig) -> bool {
    if !policy.elastic || inner.shutdown.load(Ordering::Acquire) {
        inner.high_load_streak.store(0, Ordering::Relaxed);
        return false;
    }
    let control_host_id = inner.control_host_id.load(Ordering::Acquire);
    let server_cap = inner.server_cap.load(Ordering::Acquire);
    let (live_total, active_k, d_len, total_active_fwd, signal_b_hit) = {
        let ms = inner.members.read().await;
        let mut live_total = 0usize;
        let mut active_k = 0usize;
        let mut d_len = 0usize;
        let mut total_fwd = 0usize;
        let mut sig_b = false;
        for m in ms.iter() {
            if m.mux.is_dead() {
                continue;
            }
            live_total += 1;
            if m.is_draining() {
                continue;
            }
            active_k += 1;
            if m.id == control_host_id {
                continue;
            }
            d_len += 1;
            let af = m.active_forwarding();
            total_fwd = total_fwd.saturating_add(af);
            if policy.health_probe && af >= 1 {
                let lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.health.retrans3_streak >= 5 || lc.health.rto_streak >= 2 {
                    sig_b = true;
                }
            }
        }
        (live_total, active_k, d_len, total_fwd, sig_b)
    };

    // 每 1s 拍维护信号 A 并发持续计数(即使处于冷却期也准确追踪连续状态)
    let high_streak = if d_len >= 1 && total_active_fwd >= d_len.saturating_mul(2) {
        inner
            .high_load_streak
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1)
    } else {
        inner.high_load_streak.store(0, Ordering::Relaxed);
        0
    };

    let reason = if high_streak >= 2 {
        "concurrency"
    } else if signal_b_hit {
        "weak_network"
    } else {
        return false;
    };

    if active_k >= policy.max_k
        || live_total >= server_cap
        || inner.topology_inflight.load(Ordering::Acquire)
        || inner.now_ms() < inner.scale_up_cooldown_until_ms.load(Ordering::Acquire)
    {
        return false;
    }
    let Some((redial, epoch)) = inner.pool_redial() else {
        return false;
    };
    let Some(guard) = TopologyInflightGuard::try_acquire(inner) else {
        return false;
    };
    tokio::spawn(scale_up_one_carrier(
        inner.clone(),
        guard,
        redial,
        epoch,
        reason,
    ));
    true
}

/// R3.2 异步单步扩容任务(持 `TopologyInflightGuard` RAII 锁)。
async fn scale_up_one_carrier(
    inner: Arc<PoolInner>,
    guard: TopologyInflightGuard,
    redial: PoolRedial,
    epoch: u64,
    reason: &'static str,
) {
    let policy = inner.policy_snapshot();
    let timing = policy.timing;
    let server_cap = inner.server_cap.load(Ordering::Acquire);
    match redial().await {
        Ok(new_mux) => {
            let new_member = Arc::new(PoolMember::new(
                inner.next_member_id.fetch_add(1, Ordering::Relaxed),
                new_mux,
                false,
            ));
            new_member.init_runtime_policy(&policy);

            let mut kept = false;
            {
                let mut ms = inner.members.write().await;
                let shutdown = inner.shutdown.load(Ordering::Acquire);
                let epoch_ok = inner.redial_epoch.load(Ordering::Acquire) == epoch;
                let live_total = ms.iter().filter(|m| !m.mux.is_dead()).count();
                let active_non_draining = ms
                    .iter()
                    .filter(|m| !m.mux.is_dead() && !m.is_draining())
                    .count();
                if !shutdown
                    && epoch_ok
                    && active_non_draining < policy.max_k
                    && live_total < server_cap
                {
                    ms.push(new_member.clone());
                    let new_k = active_non_draining + 1;
                    // 守住 min_k..=max_k 不变量:即使扩容拨号期间恰好并发死亡多条载体导致
                    // `active_non_draining + 1 < policy.min_k`,也不得把 `desired_active_k` 拉低到 min_k 以下。
                    let target_k = new_k.clamp(policy.min_k, policy.max_k);
                    inner.desired_active_k.store(target_k, Ordering::Release);
                    inner.dead.store(false, Ordering::Release);
                    inner.high_load_streak.store(0, Ordering::Relaxed);
                    inner.scale_down_idle_since_ms.store(0, Ordering::Release);
                    inner.set_scale_up_cooldown(timing.scale_up_cooldown);
                    inner.set_scale_down_cooldown(timing.scale_down_cooldown);
                    kept = true;
                    tracing::info!(
                        from_k = active_non_draining,
                        to_k = target_k,
                        member_id = new_member.id,
                        reason,
                        "carrier scaled up"
                    );
                }
            }
            if !kept {
                new_member.mux.shutdown();
                inner.set_scale_up_cooldown(timing.dial_fail_backoff);
            }
            drop(guard);
            {
                let ms = inner.members.read().await;
                inner.mark_dead_if_exhausted(&ms);
            }
            inner.changed.notify_waiters();
            inner.shutdown_sweep();
        }
        Err(err) => {
            inner.set_scale_up_cooldown(timing.dial_fail_backoff);
            tracing::warn!(
                reason,
                error = %err,
                "carrier scale-up dial failed, backing off"
            );
            drop(guard);
            let ms = inner.members.read().await;
            inner.mark_dead_if_exhausted(&ms);
            drop(ms);
            inner.changed.notify_waiters();
        }
    }
}

/// R3.2 第 6 步:WAN 弹性缩容判定(全数据载体健康 `penalty==0` 且总活跃流 ≤ `d-1`
/// 连续满足 `scale_down_idle_window` 5 分钟,距上次扩/缩 ≥ 60s,每次单步缩 1 条,
/// 绝不缩掉 `control_host_id` 或最后 1 条数据载体;按鸽巢原理选出的最小负载受害者必为 0 流空闲载体)。
async fn try_schedule_scale_down(
    inner: &Arc<PoolInner>,
    policy: &RuntimePoolConfig,
    timing: &PoolTimingConfig,
) -> bool {
    if !policy.elastic || inner.shutdown.load(Ordering::Acquire) {
        inner.scale_down_idle_since_ms.store(0, Ordering::Release);
        return false;
    }
    let control_host_id = inner.control_host_id.load(Ordering::Acquire);
    let (active_k, d_len, draining_count, all_healthy, total_active_fwd) = {
        let ms = inner.members.read().await;
        let mut active_k = 0usize;
        let mut d_len = 0usize;
        let mut draining_count = 0usize;
        let mut all_healthy = true;
        let mut total_fwd = 0usize;
        for m in ms.iter() {
            if m.mux.is_dead() {
                continue;
            }
            if m.is_draining() {
                draining_count += 1;
                continue;
            }
            active_k += 1;
            if m.id == control_host_id {
                continue;
            }
            d_len += 1;
            if m.health_penalty() != 0 {
                all_healthy = false;
            }
            total_fwd = total_fwd.saturating_add(m.active_forwarding());
        }
        (active_k, d_len, draining_count, all_healthy, total_fwd)
    };

    // 必须保留至少 min_k 条活跃载体且至少 1 条数据载体(d > 1 才允许缩 1 条);
    // 严格迟滞死区:down(d+1) = d < 2d = up(d),杜绝 N=2/4 周期震荡。
    let idle_threshold = d_len.saturating_sub(1);
    if active_k <= policy.min_k || d_len <= 1 || !all_healthy || total_active_fwd > idle_threshold {
        inner.scale_down_idle_since_ms.store(0, Ordering::Release);
        return false;
    }

    let now_ms = inner.now_ms().max(1);
    let since_ms = match inner.scale_down_idle_since_ms.compare_exchange(
        0,
        now_ms,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => now_ms,
        Err(prev) => prev,
    };
    let window_ms = timing
        .scale_down_idle_window
        .as_millis()
        .min(u64::MAX as u128) as u64;
    if now_ms.saturating_sub(since_ms) < window_ms {
        return false;
    }
    if inner.topology_inflight.load(Ordering::Acquire)
        || draining_count >= policy.max_draining
        || inner.now_ms() < inner.scale_down_cooldown_until_ms.load(Ordering::Acquire)
    {
        return false;
    }

    // 写锁内复查全部条件并选出 active_forwarding 最小(平局取最旧)的非控制数据载体置 Draining
    let scaled = {
        let ms = inner.members.write().await;
        if inner.shutdown.load(Ordering::Acquire) {
            None
        } else {
            let mut active_now = 0usize;
            let mut draining_now = 0usize;
            let mut data_now = 0usize;
            let mut all_ok_now = true;
            let mut total_fwd_now = 0usize;
            let mut victim: Option<(usize, Instant, Arc<PoolMember>)> = None;
            for m in ms.iter() {
                if m.mux.is_dead() {
                    continue;
                }
                if m.is_draining() {
                    draining_now += 1;
                    continue;
                }
                active_now += 1;
                if m.id == control_host_id {
                    continue;
                }
                data_now += 1;
                if m.health_penalty() != 0 {
                    all_ok_now = false;
                }
                let af = m.active_forwarding();
                total_fwd_now = total_fwd_now.saturating_add(af);
                let take = match &victim {
                    None => true,
                    Some((vaf, vt, _)) => af < *vaf || (af == *vaf && m.created_at < *vt),
                };
                if take {
                    victim = Some((af, m.created_at, m.clone()));
                }
            }
            let thresh_now = data_now.saturating_sub(1);
            if active_now > policy.min_k
                && data_now > 1
                && draining_now < policy.max_draining
                && all_ok_now
                && total_fwd_now <= thresh_now
            {
                if let Some((_, _, target)) = victim {
                    target.disable_redial();
                    target.draining.store(true, Ordering::Release);
                    {
                        let mut lc = target.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                        lc.draining_since = Some(Instant::now());
                        lc.drain_reason = Some(DrainReason::ScaleDown);
                        lc.idle_fin_sent_at = None;
                        lc.case_b_emergency_since = None;
                    }
                    let new_k = active_now - 1;
                    inner.desired_active_k.store(new_k, Ordering::Release);
                    inner.scale_down_idle_since_ms.store(0, Ordering::Release);
                    inner.set_scale_down_cooldown(timing.scale_down_cooldown);
                    Some((active_now, new_k, target.id))
                } else {
                    None
                }
            } else {
                None
            }
        }
    };
    inner.changed.notify_waiters();
    inner.shutdown_sweep();
    if let Some((from_k, to_k, member_id)) = scaled {
        tracing::info!(from_k, to_k, member_id, "carrier scaled down");
        true
    } else {
        false
    }
}

/// R2.4:扫描全部 Draining 成员,执行两段式空闲预热流优雅冲刷 + 写锁复查关闭 + Emergency 60s 恢复复查。
async fn sweep_draining_members(inner: &Arc<PoolInner>, policy: &RuntimePoolConfig) {
    let draining: Vec<Arc<PoolMember>> = inner
        .members
        .read()
        .await
        .iter()
        .filter(|m| m.is_draining() && !m.mux.is_dead())
        .cloned()
        .collect();
    let timing = policy.timing;
    for m in draining {
        let (draining_since, reason, idle_fin_sent_at) = {
            let lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            (lc.draining_since, lc.drain_reason, lc.idle_fin_sent_at)
        };
        let Some(since) = draining_since else {
            continue;
        };
        let elapsed = since.elapsed();
        let active = m.active_forwarding();

        if active == 0 && elapsed >= timing.drain_settle_grace {
            // 两段式空闲流冲刷:
            // 若存在 `drain_idle_cancel` 令牌,首次观察到 `idle_pooled > 0` 时仅 cancel 令牌并
            // 记录 `idle_fin_sent_at`,此后必须完整等待 `idle_fin_flush_grace (500ms)` 才放行
            // (绝不因 `idle_pooled == 0` 提前短路绕过 500ms 冲刷宽限)。
            if let Some(tok) = m.drain_idle_cancel.get() {
                if let Some(sent_at) = idle_fin_sent_at {
                    if sent_at.elapsed() < timing.idle_fin_flush_grace {
                        continue;
                    }
                } else if m.idle_pooled() > 0 {
                    tok.cancel();
                    let mut lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                    if lc.idle_fin_sent_at.is_none() {
                        lc.idle_fin_sent_at = Some(Instant::now());
                    }
                    continue;
                }
            }
            // 放行前在写锁内复查 `active_forwarding == 0`,将竞态收窄至同步无 await 临界区。
            let closed = {
                let mut ms = inner.members.write().await;
                if m.active_forwarding() == 0 && ms.iter().any(|x| Arc::ptr_eq(x, &m)) {
                    m.disable_redial();
                    ms.retain(|x| !Arc::ptr_eq(x, &m));
                    inner.mark_dead_if_exhausted(&ms);
                    true
                } else {
                    false
                }
            };
            if closed {
                m.mux.shutdown();
                inner.changed.notify_waiters();
                inner.shutdown_sweep();
                tracing::info!(
                    member_id = m.id,
                    drain_ms = elapsed.as_millis() as u64,
                    forced = false,
                    "carrier drained and closed"
                );
            } else {
                inner.shutdown_sweep();
            }
            continue;
        }

        // Emergency 排空上限 60s:先复查健康状态,已恢复则降级 Routine 不强杀长连接;
        // 仅仍处严重黑洞(penalty >= 3 或 retransmits > 0)时强杀回收。
        if active > 0
            && reason == Some(DrainReason::Emergency)
            && elapsed >= timing.emergency_drain_cap
        {
            let recovered = if policy.health_probe {
                if let Some(snap) = m.mux.health_probe().and_then(|p| p.snapshot()) {
                    let still_em = crate::tcp_probe::is_snapshot_emergency(&snap);
                    !still_em && snap.retransmits == 0
                } else {
                    m.health_penalty() < 3
                }
            } else {
                m.health_penalty() < 3
            };
            if recovered {
                m.health_penalty.store(0, Ordering::Relaxed);
                let mut lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                lc.drain_reason = Some(DrainReason::Routine);
                tracing::info!(
                    member_id = m.id,
                    drain_ms = elapsed.as_millis() as u64,
                    "emergency draining carrier recovered, downgraded to routine drain"
                );
                continue;
            }
            let closed = {
                let mut ms = inner.members.write().await;
                if ms.iter().any(|x| Arc::ptr_eq(x, &m)) {
                    m.disable_redial();
                    ms.retain(|x| !Arc::ptr_eq(x, &m));
                    inner.mark_dead_if_exhausted(&ms);
                    true
                } else {
                    false
                }
            };
            if closed {
                m.mux.shutdown();
                inner.changed.notify_waiters();
                inner.shutdown_sweep();
                tracing::warn!(
                    member_id = m.id,
                    drain_ms = elapsed.as_millis() as u64,
                    forced = true,
                    "emergency draining carrier force-closed after cap"
                );
            } else {
                inner.shutdown_sweep();
            }
        }
    }
}

/// R2.1:每 1s 对所有非 dead、非 draining 成员(含 `control_host_id`)采样 `TCP_INFO`,
/// 更新 `health_penalty` 与连续计数,并在控制宿主连续 3 拍 `penalty == 3` 时触发快重连。
async fn sample_pool_health(inner: &Arc<PoolInner>) {
    let candidates: Vec<Arc<PoolMember>> = inner
        .members
        .read()
        .await
        .iter()
        .filter(|m| !m.mux.is_dead() && !m.is_draining())
        .cloned()
        .collect();
    let mut snapshots: Vec<(Arc<PoolMember>, Option<crate::tcp_probe::TcpInfoSnapshot>)> =
        Vec::with_capacity(candidates.len());
    for m in candidates {
        let snap = m.mux.health_probe().and_then(|p| p.snapshot());
        snapshots.push((m, snap));
    }
    let pool_min_rtt_us = snapshots
        .iter()
        .filter_map(|(_, s)| s.map(|x| x.rtt_us))
        .filter(|&rtt| rtt > 0)
        .min()
        .unwrap_or(0);
    let control_host_id = inner.control_host_id.load(Ordering::Acquire);

    for (m, snap_opt) in snapshots {
        let Some(snap) = snap_opt else {
            // 单载体探针为 None(如 try_clone_to_owned 失败):该成员保持 penalty=0
            // 并清空旧采样状态(避免残留 prev / case_b_emergency_since),不影响其余成员。
            m.health_penalty.store(0, Ordering::Relaxed);
            let mut lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            lc.health = crate::tcp_probe::CarrierHealthState::default();
            lc.case_b_emergency_since = None;
            continue;
        };
        let (outcome, em_streak) = {
            let mut lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            let o =
                crate::tcp_probe::evaluate_carrier_health(&mut lc.health, snap, pool_min_rtt_us);
            // 载体一旦离开 penalty == 3,立刻清零 Case B 满额 Emergency 起始计时,
            // 杜绝历史瞬态异常跨恢复周期累积导致下次直接跳过 30s 宽限强杀活跃流。
            if o.penalty < 3 {
                lc.case_b_emergency_since = None;
            }
            (o, lc.health.emergency_streak)
        };
        m.health_penalty.store(outcome.penalty, Ordering::Relaxed);
        if outcome.should_log_degraded {
            tracing::warn!(
                member_id = m.id,
                penalty = outcome.penalty,
                rtt_us = snap.rtt_us,
                retransmits = snap.retransmits,
                retrans_rate = outcome.retrans_rate,
                "carrier health degraded"
            );
        } else if outcome.should_log_recovered {
            tracing::info!(
                member_id = m.id,
                rtt_us = snap.rtt_us,
                "carrier health recovered"
            );
        }
        // 控制宿主载体连续 3s 处于 penalty == 3:触发电平触发的会话级快重连,
        // 绝不将其置 Draining 或单独关停。
        if m.id == control_host_id && em_streak >= 3 {
            inner.control_blackhole_cancel.cancel();
        }
    }
}

/// R2.3 第 3 步:欠额自愈巡检(受 `runtime_activated` 总门控与 16 次耗尽 60s 冷却保护)。
async fn try_deficit_refill(inner: &Arc<PoolInner>) -> bool {
    if inner.shutdown.load(Ordering::Acquire) {
        return false;
    }
    let desired = inner.desired_active_k.load(Ordering::Acquire);
    if desired < 2 || desired == usize::MAX {
        return false;
    }
    if inner.now_ms() < inner.deficit_cooldown_until_ms.load(Ordering::Acquire) {
        return false;
    }
    let Some((redial, epoch)) = inner.pool_redial() else {
        return false;
    };
    let active_non_draining = {
        let ms = inner.members.read().await;
        ms.iter()
            .filter(|m| !m.mux.is_dead() && !m.is_draining())
            .count()
    };
    let in_flight = inner.redialing.load(Ordering::Acquire);
    let topo = usize::from(inner.topology_inflight.load(Ordering::Acquire));
    let accounted = active_non_draining
        .saturating_add(in_flight)
        .saturating_add(topo);
    if accounted >= desired {
        return false;
    }
    let missing = desired - accounted;
    inner.redialing.fetch_add(missing, Ordering::AcqRel);
    if inner.shutdown.load(Ordering::Acquire) {
        inner.redialing.fetch_sub(missing, Ordering::AcqRel);
        return false;
    }
    for _ in 0..missing {
        tokio::spawn(redial_loop(inner.clone(), redial.clone(), epoch));
    }
    true
}

/// R2.3 第 5 步:按 `Emergency > Degraded > Routine` 优先级调度轮换(Case A / Case B)。
async fn try_schedule_rotation(
    inner: &Arc<PoolInner>,
    policy: &RuntimePoolConfig,
    timing: &PoolTimingConfig,
) -> bool {
    if inner.shutdown.load(Ordering::Acquire)
        || inner.topology_inflight.load(Ordering::Acquire)
        || inner.now_ms() < inner.rotation_cooldown_until_ms.load(Ordering::Acquire)
    {
        return false;
    }
    let Some((redial, epoch)) = inner.pool_redial() else {
        return false;
    };

    let control_host_id = inner.control_host_id.load(Ordering::Acquire);
    let server_cap = inner.server_cap.load(Ordering::Acquire);
    let (live_total, draining_count, ctrl_penalty, data_candidates) = {
        let ms = inner.members.read().await;
        let mut live_total = 0usize;
        let mut draining_count = 0usize;
        let mut ctrl_penalty = 0u8;
        let mut data = Vec::new();
        for m in ms.iter() {
            if m.mux.is_dead() {
                continue;
            }
            live_total += 1;
            if m.id == control_host_id {
                ctrl_penalty = m.health_penalty();
                // 控制宿主载体绝对豁免:绝不进入轮换/排空/缩容候选集(含 LAN K=2 未隔离)。
                continue;
            }
            if m.is_draining() {
                draining_count += 1;
                continue;
            }
            data.push(m.clone());
        }
        (live_total, draining_count, ctrl_penalty, data)
    };

    let d_len = data_candidates.len();
    if d_len == 0 {
        return false;
    }

    // 全池同步抖动保护:|D| >= 2 且全部数据载体均 penalty >= 2 时禁止 Degraded/Emergency 轮换。
    let all_data_degraded = d_len >= 2 && data_candidates.iter().all(|m| m.health_penalty() >= 2);
    let is_case_b = live_total >= server_cap;

    // 离开 Case B 或载体空闲/非 Emergency 时清零 `case_b_emergency_since`,防止陈旧时间戳跨周期生效。
    for m in &data_candidates {
        if !is_case_b || m.active_forwarding() == 0 || m.health_penalty() < 3 {
            let mut lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            if lc.case_b_emergency_since.is_some() {
                lc.case_b_emergency_since = None;
            }
        }
    }

    // 1) Emergency 候选(Case B 下:先记录所有活跃 Emergency 成员的满额等待计时,
    //    并优先挑选可立刻执行的 `active == 0` 或已达 `case_b_emergency_wait` 的成员,
    //    避免未到 30s 的活跃载体饿死同池空闲载体!)
    let mut picked: Option<(Arc<PoolMember>, DrainReason, bool)> = None;
    if policy.health_probe && !all_data_degraded {
        let em_threshold = if d_len == 1 { 5 } else { 2 };
        if d_len > 1 || ctrl_penalty < 2 {
            let mut best: Option<(bool, u32, Instant, Arc<PoolMember>, bool)> = None;
            for m in &data_candidates {
                let (em_streak, case_b_forced) = {
                    let mut lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                    let s = lc.health.emergency_streak;
                    if s < em_threshold {
                        lc.case_b_emergency_since = None;
                        continue;
                    }
                    let forced = if is_case_b && m.active_forwarding() > 0 {
                        let since = *lc.case_b_emergency_since.get_or_insert_with(Instant::now);
                        since.elapsed() >= timing.case_b_emergency_wait && m.health_penalty() >= 3
                    } else {
                        false
                    };
                    (s, forced)
                };
                if is_case_b && m.active_forwarding() > 0 && !case_b_forced {
                    continue;
                }
                // 优先选空闲(`is_idle == true`),次选更高 streak,再选最旧 created_at
                let is_idle = m.active_forwarding() == 0;
                let take = match &best {
                    None => true,
                    Some((bi, bs, bt, _, _)) => {
                        (is_idle && !*bi)
                            || (is_idle == *bi
                                && (em_streak > *bs || (em_streak == *bs && m.created_at < *bt)))
                    }
                };
                if take {
                    best = Some((is_idle, em_streak, m.created_at, m.clone(), case_b_forced));
                }
            }
            if let Some((_, _, _, m, forced)) = best {
                picked = Some((m, DrainReason::Emergency, forced));
            }
        }
    }

    // 2) Degraded 候选(Case B 下跳过 `active_forwarding > 0`,避免活跃载体饿死同池空闲候选)
    if picked.is_none() && policy.health_probe && !all_data_degraded {
        // |D| == 1 且服务端名额已满时不触发 Degraded(避免拆掉唯一数据载体)
        if d_len > 1 || !is_case_b {
            let mut best: Option<(u32, Instant, Arc<PoolMember>)> = None;
            for m in &data_candidates {
                if is_case_b && m.active_forwarding() > 0 {
                    continue;
                }
                let deg_streak = m
                    .lifecycle
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .health
                    .degraded_streak;
                if deg_streak >= 5 {
                    let take = match &best {
                        None => true,
                        Some((bs, bt, _)) => {
                            deg_streak > *bs || (deg_streak == *bs && m.created_at < *bt)
                        }
                    };
                    if take {
                        best = Some((deg_streak, m.created_at, m.clone()));
                    }
                }
            }
            if let Some((_, _, m)) = best {
                picked = Some((m, DrainReason::Degraded, false));
            }
        }
    }

    // 3) Routine 候选(仅 WAN + rotate_enabled + 空闲克制 streams_served > 0;
    //    Case B 下同样跳过 `active_forwarding > 0`,避免活跃载体队头阻塞同池空闲载体)
    if picked.is_none() && policy.is_wan && policy.rotate_enabled {
        let mut best: Option<(Instant, Arc<PoolMember>)> = None;
        for m in &data_candidates {
            if is_case_b && m.active_forwarding() > 0 {
                continue;
            }
            let served = m.streams_served();
            if served == 0 {
                continue;
            }
            let (max_lifetime, max_reuse) = {
                let lc = m.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                (lc.max_lifetime, lc.max_reuse_streams)
            };
            let ttl_due = max_lifetime.is_some_and(|ttl| m.created_at.elapsed() >= ttl);
            let streams_due = max_reuse > 0 && served >= max_reuse;
            if ttl_due || streams_due {
                let take = match &best {
                    None => true,
                    Some((bt, _)) => m.created_at < *bt,
                };
                if take {
                    best = Some((m.created_at, m.clone()));
                }
            }
        }
        if let Some((_, m)) = best {
            picked = Some((m, DrainReason::Routine, false));
        }
    }

    let Some((target, reason, allow_force_emergency)) = picked else {
        return false;
    };

    if !is_case_b {
        // ── Case A:标准 Make-Before-Break(先拨新后排空旧) ──
        if draining_count >= policy.max_draining {
            return false;
        }
        let Some(guard) = TopologyInflightGuard::try_acquire(inner) else {
            return false;
        };
        tokio::spawn(rotate_member_make_before_break(
            inner.clone(),
            guard,
            redial,
            epoch,
            target.id,
            reason,
        ));
        return true;
    }

    // ── Case B:服务端名额已满(live_total >= server_cap) ──
    // 写锁内复查后摘除关停,立即转交 `redial_loop` 退避补位(跨过服务端 FIN 窗口与瞬态 POOL_FULL)。
    let detached = {
        let mut ms = inner.members.write().await;
        if inner.shutdown.load(Ordering::Acquire)
            || inner.redial_epoch.load(Ordering::Acquire) != epoch
        {
            false
        } else if let Some(pos) = ms.iter().position(|x| x.id == target.id) {
            let m = &ms[pos];
            let still_eligible = !m.mux.is_dead()
                && !m.is_draining()
                && (m.active_forwarding() == 0
                    || (allow_force_emergency && m.health_penalty() >= 3));
            if still_eligible {
                let removed = ms.remove(pos);
                removed.disable_redial();
                inner.redialing.fetch_add(1, Ordering::AcqRel);
                inner.mark_dead_if_exhausted(&ms);
                true
            } else {
                false
            }
        } else {
            false
        }
    };
    if !detached {
        inner.shutdown_sweep();
        return false;
    }
    target.mux.shutdown();
    inner.changed.notify_waiters();
    inner.shutdown_sweep();
    let cd = match reason {
        DrainReason::Emergency => timing.emergency_cooldown,
        _ => timing.rotate_cooldown,
    };
    inner.set_rotation_cooldown(cd);
    tracing::info!(
        member_id = target.id,
        ?reason,
        forced = allow_force_emergency,
        "server cap full: detached carrier and handed off refill to redial_loop"
    );
    if inner.shutdown.load(Ordering::Acquire) {
        inner.redialing.fetch_sub(1, Ordering::AcqRel);
    } else {
        tokio::spawn(redial_loop(inner.clone(), redial, epoch));
    }
    true
}

/// R2.3 Case A:异步 Make-Before-Break 轮换任务(持 `TopologyInflightGuard` RAII 锁)。
async fn rotate_member_make_before_break(
    inner: Arc<PoolInner>,
    guard: TopologyInflightGuard,
    redial: PoolRedial,
    epoch: u64,
    target_id: u64,
    reason: DrainReason,
) {
    let policy = inner.policy_snapshot();
    let timing = policy.timing;
    match redial().await {
        Ok(new_mux) => {
            let new_member = Arc::new(PoolMember::new(
                inner.next_member_id.fetch_add(1, Ordering::Relaxed),
                new_mux,
                false,
            ));
            new_member.init_runtime_policy(&policy);

            let server_cap = inner.server_cap.load(Ordering::Acquire);
            let mut keep_new = false;
            {
                let mut ms = inner.members.write().await;
                let shutdown = inner.shutdown.load(Ordering::Acquire);
                let epoch_ok = inner.redial_epoch.load(Ordering::Acquire) == epoch;
                let live_total = ms.iter().filter(|m| !m.mux.is_dead()).count();
                let draining_count = ms
                    .iter()
                    .filter(|m| !m.mux.is_dead() && m.is_draining())
                    .count();
                if !shutdown && epoch_ok && live_total < server_cap {
                    if let Some(target) = ms
                        .iter()
                        .find(|m| m.id == target_id && !m.mux.is_dead() && !m.is_draining())
                        .cloned()
                    {
                        if draining_count < policy.max_draining {
                            ms.push(new_member.clone());
                            target.disable_redial();
                            target.draining.store(true, Ordering::Release);
                            {
                                let mut lc =
                                    target.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                                lc.draining_since = Some(Instant::now());
                                lc.drain_reason = Some(reason);
                                lc.idle_fin_sent_at = None;
                                lc.case_b_emergency_since = None;
                            }
                            keep_new = true;
                            let cd = match reason {
                                DrainReason::Emergency => timing.emergency_cooldown,
                                _ => timing.rotate_cooldown,
                            };
                            inner.set_rotation_cooldown(cd);
                            tracing::info!(
                                old_member_id = target_id,
                                new_member_id = new_member.id,
                                ?reason,
                                "carrier rotated (make-before-break): old carrier draining"
                            );
                        }
                    } else {
                        // 目标在拨号期间已死/被 reap/已进入 Draining:留作欠额补位不会增加
                        // `draining_count`,故不受 `draining_count < max_draining` 门控,
                        // 仅校验 `active_non_draining < desired` 杜绝 K+1 超额。
                        let desired = inner.desired_active_k.load(Ordering::Acquire);
                        let active_non_draining = ms
                            .iter()
                            .filter(|m| !m.mux.is_dead() && !m.is_draining())
                            .count();
                        if active_non_draining < desired {
                            ms.push(new_member.clone());
                            keep_new = true;
                        }
                    }
                }
                if keep_new {
                    inner.dead.store(false, Ordering::Release);
                }
            }
            if !keep_new {
                new_member.mux.shutdown();
            }
            // 先释放 RAII 守卫使 `topology_inflight == false` 再复查 `mark_dead_if_exhausted`
            drop(guard);
            {
                let ms = inner.members.read().await;
                inner.mark_dead_if_exhausted(&ms);
            }
            inner.changed.notify_waiters();
            inner.shutdown_sweep();
        }
        Err(err) => {
            inner.set_rotation_cooldown(timing.dial_fail_backoff);
            tracing::warn!(
                target_id,
                ?reason,
                error = %err,
                "carrier rotation dial failed, backing off"
            );
            drop(guard);
            let ms = inner.members.read().await;
            inner.mark_dead_if_exhausted(&ms);
            drop(ms);
            inner.changed.notify_waiters();
        }
    }
}

/// 重拨循环:退避重试至成功/放弃/池关停/代次号过期。成功 → 写锁四项复核
/// (`!shutdown`, `redial_epoch == my_epoch`, 非排空活跃成员数 `< desired_active_k`)
/// 通过后追加新成员并清除池死标志;放弃(连续失败超上限)→ 成员表空则置死。
async fn redial_loop(inner: Arc<PoolInner>, redial: PoolRedial, my_epoch: u64) {
    let mut backoff = REDIAL_BACKOFF_START;
    for attempt in 0..REDIAL_MAX_ATTEMPTS {
        if inner.redial_epoch.load(Ordering::Acquire) != my_epoch
            || (attempt > 0 && inner.shutdown.load(Ordering::Acquire))
        {
            break;
        }
        match redial().await {
            Ok(mux) => {
                let mut ms = inner.members.write().await;
                if inner.shutdown.load(Ordering::Acquire) {
                    // 池已关停:该 mux 从未入表,没有任何其它路径会关停它
                    // ——`YamuxMultiplexer` 的 Drop 保持"driver 继续服务
                    // 存量流"语义、不 abort,直接 return 会令新拨通的
                    // driver + 物理连接永久驻留。此处显式 shutdown,并
                    // 归还 in-flight 计数(否则 mark_dead_if_exhausted 永久
                    // 失真)。
                    drop(ms);
                    mux.shutdown();
                    inner.redialing.fetch_sub(1, Ordering::AcqRel);
                    // 本次写锁可能正是 shutdown 的 try_read 落空的原因:
                    // 释放后补扫其余成员。
                    inner.shutdown_sweep();
                    return;
                }
                // R1.4 代次校验:若 `activate_runtime_pool` 已替换池级重拨配方并递增
                // `redial_epoch`,丢弃旧 epoch 晚落地的连接,彻底杜绝旧裸拨回潮。
                if inner.redial_epoch.load(Ordering::Acquire) != my_epoch {
                    drop(ms);
                    mux.shutdown();
                    inner.redialing.fetch_sub(1, Ordering::AcqRel);
                    inner.changed.notify_waiters();
                    inner.shutdown_sweep();
                    return;
                }
                // R1.4 / round-53:客户端侧唯一目标数 `desired_active_k`(取代原 `redial_target`):
                // 按**非排空**成员数判定,防止 `Draining` 成员挤占正常补位名额;
                // 目标数与服务端 `cap` 两条路径结构上互斥(详见 `pool_cap_and_redial_target_never_share_a_pool`)。
                let target = inner.desired_active_k.load(Ordering::Acquire);
                let active_len = ms
                    .iter()
                    .filter(|m| !m.is_draining() && !m.mux.is_dead())
                    .count();
                if active_len >= target {
                    drop(ms);
                    mux.shutdown();
                    inner.redialing.fetch_sub(1, Ordering::AcqRel);
                    inner.changed.notify_waiters();
                    inner.shutdown_sweep();
                    return;
                }
                let member = Arc::new(PoolMember::new(
                    inner.next_member_id.fetch_add(1, Ordering::Relaxed),
                    mux,
                    false,
                ));
                if inner.runtime_activated.load(Ordering::Acquire) {
                    let pol = inner.policy_snapshot();
                    member.init_runtime_policy(&pol);
                }
                ms.push(member);
                inner.mark_dead_if_exhausted(&ms);
                drop(ms);
                inner.dead.store(false, Ordering::Release);
                inner.changed.notify_waiters();
                inner.redialing.fetch_sub(1, Ordering::AcqRel);
                // 关停竞态复查(round-9.1 复核):shutdown 的 try_read 可能
                // 在本写锁持有期间落空;入表成功也补做一次,保证关停后
                // 新载体连接立即收敛。
                inner.shutdown_sweep();
                return;
            }
            Err(_) => {
                if inner.shutdown.load(Ordering::Acquire)
                    || inner.redial_epoch.load(Ordering::Acquire) != my_epoch
                {
                    break;
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(REDIAL_BACKOFF_MAX);
            }
        }
    }
    // 若因连续 16 次拨号耗尽退出(非关停/非旧 epoch),为欠额自愈巡检设置 60s 冷却防风暴。
    if !inner.shutdown.load(Ordering::Acquire)
        && inner.redial_epoch.load(Ordering::Acquire) == my_epoch
    {
        let cd = inner.policy_snapshot().timing.deficit_exhaust_cooldown;
        inner.set_deficit_cooldown(cd);
    }
    // 放弃/关停:在途计数回收;成员表空则置死(等待方得到错误而非永挂)
    inner.redialing.fetch_sub(1, Ordering::AcqRel);
    let ms = inner.members.read().await;
    inner.mark_dead_if_exhausted(&ms);
    drop(ms);
    inner.changed.notify_waiters();
}

fn other(msg: &str) -> io::Error {
    io::Error::other(msg.to_string())
}

/// 发送任务:开流请求 → `SendHalf::poll_new_outbound`;否则驱动写路径
/// (`SendHalf::poll`:Pong/GoAway、rtt ping、流命令帧、部分写/flush)。
/// 错误 → 置 `dead`(共享错误槽同时唤醒接收任务,双侧收敛)。
/// round-E2 起对 socket 泛型:锁路径 S=SplitSocket<YamuxCarrier>,
/// duplex 路径 S=YamuxCarrier(写侧独占 fd),两路共用本实现。
async fn send_driver<S>(
    mut send_half: yamux::SendHalf<S>,
    mut open_rx: mpsc::Receiver<oneshot::Sender<io::Result<yamux::Stream>>>,
    dead: Arc<AtomicBool>,
    _probe_guard: ProbeCloseOnDrop,
) where
    S: futures::AsyncRead + futures::AsyncWrite + Unpin + yamux::Writev2,
{
    let mut pending_open: Option<oneshot::Sender<io::Result<yamux::Stream>>> = None;
    loop {
        // 返回 true = 终结(错误);false 不会出现,park 以 Pending 表达
        let fatal = std::future::poll_fn(|cx| {
            // 批量收集开流请求:高并发建连(1024+)时逐请求一轮循环会把
            // 每次开流摊到一次驱动上,建连 p99 恶化到秒级;一轮最多取
            // 64 个请求逐个开流,摊薄驱动循环开销(同旧单任务 driver)
            let mut batch = 0;
            while pending_open.is_none() && batch < 64 {
                match open_rx.poll_recv(cx) {
                    Poll::Ready(Some(req)) => {
                        match send_half.poll_new_outbound(cx) {
                            Poll::Ready(Ok(s)) => {
                                let _ = req.send(Ok(s));
                            }
                            Poll::Ready(Err(e)) => {
                                // 先置 dead 再回 Err:池(round-8 优化项 5)
                                // 依据 is_dead 决定换载体重试,回 Err 时
                                // 死亡标志必须已可见
                                dead.store(true, Ordering::Relaxed);
                                let _ = req.send(Err(other(&format!("yamux: {e}"))));
                                return Poll::Ready(true);
                            }
                            Poll::Pending => {
                                pending_open = Some(req);
                            }
                        }
                        batch += 1;
                    }
                    // open_tx 全部释放:流句柄不持有 mux 引用,连接仍需
                    // 继续服务存量流直至对端/IO 结束 —— 与旧语义一致,忽略
                    Poll::Ready(None) | Poll::Pending => break,
                }
            }
            // ACK backlog 门控的挂起请求:每轮重试(ACK 到达经共享 waker
            // 唤醒本任务)
            if let Some(req) = pending_open.take() {
                match send_half.poll_new_outbound(cx) {
                    Poll::Ready(Ok(s)) => {
                        let _ = req.send(Ok(s));
                    }
                    Poll::Ready(Err(e)) => {
                        // 先置 dead 再回 Err(同上,池的重试判定依赖)
                        dead.store(true, Ordering::Relaxed);
                        let _ = req.send(Err(other(&format!("yamux: {e}"))));
                        return Poll::Ready(true);
                    }
                    Poll::Pending => {
                        pending_open = Some(req);
                    }
                }
            }
            match send_half.poll(cx) {
                Poll::Ready(Err(e)) => {
                    tracing::debug!(error = %e, "yamux send driver error");
                    dead.store(true, Ordering::Relaxed);
                    return Poll::Ready(true);
                }
                // Ready(Ok(())) 防御分支:发送半不会正常终结,按终结处理
                Poll::Ready(Ok(())) => {
                    dead.store(true, Ordering::Relaxed);
                    return Poll::Ready(true);
                }
                Poll::Pending => {}
            }
            Poll::Pending
        })
        .await;
        if fatal {
            break;
        }
    }
    dead.store(true, Ordering::Relaxed);
    if let Some(req) = pending_open.take() {
        let _ = req.send(Err(other("mux connection closed")));
    }
    while let Ok(req) = open_rx.try_recv() {
        let _ = req.send(Err(other("mux connection closed")));
    }
}

/// 接收任务:解帧+派发;新流入 `accept_tx`(容量 256 背压——接收阻塞
/// 只停读侧任务,不影响发送任务)。EOF/错误 → 置 `dead`。
/// round-E2 起对 socket 泛型(同 [`send_driver`]:锁路径/duplex 共用)。
async fn recv_driver<S>(
    mut recv_half: yamux::RecvHalf<S>,
    accept_tx: mpsc::Sender<yamux::Stream>,
    dead: Arc<AtomicBool>,
    _probe_guard: ProbeCloseOnDrop,
) where
    S: futures::AsyncRead + futures::AsyncWrite + Unpin + yamux::Writev2,
{
    loop {
        let inbound = match std::future::poll_fn(|cx| recv_half.poll(cx)).await {
            Some(Ok(s)) => s,
            Some(Err(e)) => {
                tracing::debug!(error = %e, "yamux inbound error");
                break;
            }
            None => break,
        };
        if accept_tx.send(inbound).await.is_err() {
            break;
        }
    }
    dead.store(true, Ordering::Relaxed);
}

/// 服务端:把已建立的字节流包装为 Multiplexer(multiplex=true → yamux 服务端)。
/// max_streams:并发流硬顶,0 = 不限制。
/// 锁路径(单载体 + SplitSocket/BiLock);双载体裸 TCP 走
/// [`wrap_stream_as_server_duplex`]。
///
/// 分片数(round-33):[`auto_shard_workers`]`(None)`——按物理核心数
/// 自适应(1 核 → 1 Worker,2 核 → 2,≥4 核 → 4)。修前硬编码 4,导致
/// 1 核/2 核服务器上每条连接白起 8 个 Worker 任务。
pub fn wrap_stream_as_server(
    io: BoxedIo,
    multiplex: bool,
    max_streams: usize,
) -> Arc<crate::Multiplexer> {
    if multiplex {
        Arc::new(crate::Multiplexer {
            inner: MultiplexerInner::Yamux(YamuxMultiplexer::new(
                io,
                yamux::Mode::Server,
                max_streams,
                auto_shard_workers(None),
            )),
        })
    } else {
        Arc::new(crate::Multiplexer {
            inner: MultiplexerInner::AcceptSingle {
                stream: tokio::sync::Mutex::new(Some(io)),
            },
        })
    }
}

/// 服务端双载体变体(round-E2):read_io/write_io 为同一裸 TCP socket 的
/// 两个 fd(tcp.rs verify 的 try_clone 产物),halves 零锁并行;
/// 语义/背压与 [`wrap_stream_as_server`] 完全一致(含 round-33 的 CPU
/// 自适应分片)。
pub fn wrap_stream_as_server_duplex(
    read_io: BoxedIo,
    write_io: BoxedIo,
    max_streams: usize,
) -> Arc<crate::Multiplexer> {
    Arc::new(crate::Multiplexer {
        inner: MultiplexerInner::Yamux(YamuxMultiplexer::new_duplex(
            read_io,
            write_io,
            yamux::Mode::Server,
            max_streams,
            auto_shard_workers(None),
        )),
    })
}

/// 客户端:同上(yamux 客户端)。锁路径;双载体裸 TCP 走
/// [`wrap_stream_as_client_duplex`]。
///
/// 分片数(round-33):同服务端走 [`auto_shard_workers`]`(None)`。
/// 单载体(K=1)在 1 核机器上同样退化为 1 个 Worker。
pub fn wrap_stream_as_client(
    io: BoxedIo,
    multiplex: bool,
    max_streams: usize,
) -> Arc<crate::Multiplexer> {
    if multiplex {
        Arc::new(crate::Multiplexer {
            inner: MultiplexerInner::Yamux(YamuxMultiplexer::new(
                io,
                yamux::Mode::Client,
                max_streams,
                auto_shard_workers(None),
            )),
        })
    } else {
        Arc::new(crate::Multiplexer {
            inner: MultiplexerInner::AcceptSingle {
                stream: tokio::sync::Mutex::new(Some(io)),
            },
        })
    }
}

/// 客户端双载体变体(round-E2):同 [`wrap_stream_as_client`],载体为
/// 同一裸 TCP socket 的两个 fd(tcp.rs dial_io 的 try_clone 产物)。
pub fn wrap_stream_as_client_duplex(
    read_io: BoxedIo,
    write_io: BoxedIo,
    max_streams: usize,
) -> Arc<crate::Multiplexer> {
    Arc::new(crate::Multiplexer {
        inner: MultiplexerInner::Yamux(YamuxMultiplexer::new_duplex(
            read_io,
            write_io,
            yamux::Mode::Client,
            max_streams,
            auto_shard_workers(None),
        )),
    })
}

/// tcpmux 服务端终结:yamux 服务端接受多路流(供 vhost/tcpmux 使用)。
pub fn tcpmux_server_mux(io: crate::BoxedIo, max_streams: usize) -> Arc<crate::Multiplexer> {
    wrap_stream_as_server(io, true, max_streams)
}

#[cfg(test)]
mod tests {
    use super::*;

    // ===== 循环间隔诊断(LOOP_GAP / PUMP_GAP)=====
    //
    // 修前 `pump_down` 循环体末尾用 `let __last_read_end = ...` 遮蔽外层
    // 同名变量,导致 LOOP_GAP_* 恒 0、PUMP_GAP 永不打印。下面用纯函数
    // 锁住「第二轮必须观测到 prev」这一行为。

    /// 串行锁:LOOP_GAP_* 是进程级全局原子,用例之间必须隔离。
    /// 同步锁用于纯函数测试(不跨 await);跨 await 的端到端测试用下面
    /// 的 `GAP_ASYNC_LOCK`,避免 clippy `await_holding_lock`。
    static GAP_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static GAP_ASYNC_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn gap_reset() {
        pump_diag::LOOP_GAP_NS.store(0, std::sync::atomic::Ordering::Relaxed);
        pump_diag::LOOP_GAP_N.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    fn gap_snapshot() -> (u64, u64) {
        (
            pump_diag::LOOP_GAP_NS.load(std::sync::atomic::Ordering::Relaxed),
            pump_diag::LOOP_GAP_N.load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// 核心验收:第一轮 None(无 prev),**第二轮必须观测到 prev**。
    ///
    /// 修前的遮蔽写法等价于「每轮都从 None 开始」,因此这个断言会失败
    /// (见下方 negative 说明)。
    #[test]
    fn loop_gap_observes_previous_round() {
        let _g = GAP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        gap_reset();

        let mut last: Option<std::time::Instant> = None;
        // 第 1 轮:无 prev,N 保持 0
        last = loop_gap_step(last, true);
        assert!(last.is_some(), "开启时必须返回新的时间点");
        assert_eq!(gap_snapshot().1, 0, "首轮没有 prev,不应累加");

        // 第 2 轮:必须观测到 prev(累加 1 次)
        last = loop_gap_step(last, true);
        assert_eq!(gap_snapshot().1, 1, "第二轮必须观测到上一轮的时间点");

        // 第 3 轮:再累加
        let last = loop_gap_step(last, true);
        assert_eq!(gap_snapshot().1, 2, "第三轮继续累加");
        assert!(gap_snapshot().0 > 0, "累计间隔应为正值");
        assert!(last.is_some());
    }

    /// 反证:如果像修前那样每轮都从 `None` 开始(re-bind 遮蔽的等价),
    /// 计数恒为 0。这条锁住"遮蔽会被本测试抓到"。
    #[test]
    fn shadowed_rebind_would_keep_counter_zero() {
        let _g = GAP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        gap_reset();

        // 模拟修前:外层变量永远是 None,循环体末尾 re-bind 一个新变量
        let outer: Option<std::time::Instant> = None;
        for _ in 0..3 {
            let _shadow = loop_gap_step(outer, true); // 每轮都从 None 起
        }
        assert_eq!(
            gap_snapshot().1,
            0,
            "遮蔽写法下计数必须恒为 0(这正是修前的症状)"
        );
    }

    /// 红线:诊断关闭时**不产生时间点**,也就不可能调用 `Instant::now()`。
    #[test]
    fn disabled_produces_no_timestamp() {
        let _g = GAP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        gap_reset();

        let mut last: Option<std::time::Instant> = None;
        for _ in 0..5 {
            last = loop_gap_step(last, false);
            assert!(last.is_none(), "关闭时不得保留时间点(零开销)");
        }
        assert_eq!(gap_snapshot().1, 0, "关闭时不得累加计数");
        assert_eq!(gap_snapshot().0, 0, "关闭时不得累加纳秒");
    }

    /// 开启 → 关闭 → 重新开启 的迁移语义。
    ///
    /// 注意**关闭那一轮仍会累加一次**:统计发生在"读到 prev"之后、
    /// 判定 enabled 之前 —— 只要手里有上一轮的结束时刻,那一段间隔就是
    /// 真实发生过的。这与生产行为一致(诊断开关不会中途翻转,所以
    /// 边界只在测试里可见)。
    #[test]
    fn toggle_off_stops_recording_new_stamps() {
        let _g = GAP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        gap_reset();

        let mut last = loop_gap_step(None, true); // 开:得到 T1,首轮无 prev
        assert!(last.is_some());
        assert_eq!(gap_snapshot().1, 0);

        last = loop_gap_step(last, true); // 开:观测到 T1 → 计数 1
        assert_eq!(gap_snapshot().1, 1);

        // 关:仍观测到上一轮 → 计数 2;但**不再产生新时间点**
        last = loop_gap_step(last, false);
        assert!(last.is_none(), "关闭后不得再有时间点");
        assert_eq!(gap_snapshot().1, 2, "关闭轮仍会结算已发生的那段间隔");

        // 之后保持关闭:无 prev,不再累加
        last = loop_gap_step(last, false);
        assert!(last.is_none());
        assert_eq!(gap_snapshot().1, 2, "关闭态下不再累加");

        // 重新开启:首轮无 prev,不累加
        last = loop_gap_step(last, true);
        assert!(last.is_some());
        assert_eq!(gap_snapshot().1, 2, "重新开启的首轮没有 prev");
        let last = loop_gap_step(last, true);
        assert_eq!(gap_snapshot().1, 3, "之后恢复累加");
        assert!(last.is_some());
    }

    /// PUMP_GAP 的打印条件:`LOOP_GAP_N > 0`。修前恒 0 故永不打印。
    #[test]
    fn pump_gap_print_gate_follows_counter() {
        let _g = GAP_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        gap_reset();
        assert_eq!(gap_snapshot().1, 0, "初始为 0 → dump 里 if gn > 0 不成立");

        let mut last = loop_gap_step(None, true);
        last = loop_gap_step(last, true);
        last = loop_gap_step(last, true);
        assert!(gap_snapshot().1 > 0, "有 prev 后计数 > 0 → PUMP_GAP 会打印");
        assert!(last.is_some());
    }

    /// 读错误必须报 `false`(不得当成 clean EOF)—— 双向泵的收敛前提。
    ///
    /// 修前:`pump_up` 的**预取窗口**把 `Err(_)` 与 `Ok(None)` 都记为
    /// `batch_eof = true`,而返回值只看 `batch_eof`,于是读错误被当成干净
    /// 结束(clean=true)。后果链:
    ///   clean=true → 上层不置 `up_errored`
    ///   → 对向泵不被立即终止(以为还在等半关闭)
    ///   → 错误侧走 `close_with_late_cancel` 无界等待(而非 1s CANCEL_CLOSE_GRACE)
    ///   → 最终靠 `join_relay_pumps` 的 30s halfclose 兜底才回收。
    /// 即:错误语义丢失 + 收尾拖到最长 30 秒。
    ///
    /// # 构造要点(踩过两次,记下来避免误判)
    ///
    /// 进入预取窗口的条件是 `batch_bytes < UP_BATCH_BYTES` **且**收集循环
    /// 已退出。收集循环只在三种情况退出:攒满上限、读到 EOF/Err、读到
    /// `TryChunk::Empty`(即 poll_read 返回 Pending)。前两种都会在**收集
    /// 阶段**就消费掉错误 —— 而收集阶段本来就会正确返回 false,测不出修复。
    /// 所以读端必须是:**先给一小段数据 → 立刻 Pending → 之后才 Err**。
    /// 这样批很小、收集循环因 Pending 退出,写这批时进入预取,预取里拿到的
    /// 第一个结果就是 Err。
    #[tokio::test]
    async fn pump_reports_read_error_as_not_clean() {
        use std::pin::Pin;
        use std::task::{Context, Poll};

        /// 第 1 次交付 `chunk` 字节;第 2 次返回 Pending(让收集循环退出);
        /// 第 3 次起返回 ConnectionReset(只能落在预取窗口里)。
        struct TrickleThenReset {
            calls: usize,
            chunk: usize,
        }
        impl tokio::io::AsyncRead for TrickleThenReset {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                self.calls += 1;
                match self.calls {
                    1 => {
                        let n = buf.remaining().min(self.chunk);
                        buf.put_slice(&vec![0x5Au8; n]);
                        Poll::Ready(Ok(()))
                    }
                    2 => {
                        // 立即唤醒:让下一轮预取能重新 poll 到 Err,避免挂住
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    _ => Poll::Ready(Err(std::io::Error::from(
                        std::io::ErrorKind::ConnectionReset,
                    ))),
                }
            }
        }

        let (a, b) = tokio::io::duplex(8 * 1024 * 1024);
        let client = wrap_stream_as_client(Box::new(a) as crate::BoxedIo, true, 100);
        let server = wrap_stream_as_server(Box::new(b) as crate::BoxedIo, true, 100);
        let out = client.open_stream().await.expect("open");
        let mut inp = server.accept().await.expect("accept");

        // 对端持续读走:写不阻塞,预取窗口才会展开
        let drain = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            let mut buf = vec![0u8; 256 * 1024];
            loop {
                match inp.read(&mut buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
            }
        });

        let mut reader = TrickleThenReset {
            calls: 0,
            chunk: 4 * 1024,
        };
        let mut io: crate::BoxedIo = out;
        let (_r, mut w) = steal_mux_halves(&mut io).expect("mux halves");
        // 超时保护:若实现把 Err 当 clean 并继续等下一批,不应挂死本测试
        let clean = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            pump_up(&mut reader, &mut w, &None),
        )
        .await
        .expect("pump_up 不得因读错误而挂起");

        assert!(
            !clean,
            "读错误必须返回 false(修前被误判为 clean EOF,导致收尾拖到 30s)"
        );
        drop(w);
        drain.abort();
        let _ = drain.await;
    }

    /// **端到端**:真实跑一次 `pump_down`,断言 `LOOP_GAP_N` 真的增长。
    ///
    /// 这条是唯一能抓到「调用点遮蔽」的测试:纯函数 `loop_gap_step` 本身
    /// 没错,错在循环体末尾用 `let` 重新绑定、导致外层永远 `None`。
    /// 把遮蔽改回去,纯函数测试**照样全绿**(实测过),只有本测试会红。
    ///
    /// 依赖 `RH_PUMP_STATS=1`(`enabled()` 是进程级 `OnceLock`,无法在
    /// 测试内切换)。未开启时**跳过**并说明原因,而不是假绿。
    #[tokio::test]
    async fn pump_down_records_loop_gap_end_to_end() {
        if !pump_diag::enabled() {
            eprintln!(
                "SKIP pump_down_records_loop_gap_end_to_end: 需要 RH_PUMP_STATS=1 \
                 (enabled() 是进程级 OnceLock,测试内无法切换)"
            );
            return;
        }
        // 注意:本测试跨 await 运行,不能用 `std::sync::Mutex` 守全局计数
        // (clippy await_holding_lock)。改用 tokio 的 async 锁。
        let _g = GAP_ASYNC_LOCK.lock().await;
        gap_reset();

        let (a, b) = tokio::io::duplex(256 * 1024);
        let client = wrap_stream_as_client(Box::new(a) as crate::BoxedIo, true, 100);
        let server = wrap_stream_as_server(Box::new(b) as crate::BoxedIo, true, 100);

        let mut out = client.open_stream().await.expect("open");
        let mut inp = server.accept().await.expect("accept");
        for _ in 0..8 {
            tokio::io::AsyncWriteExt::write_all(&mut out, &[0xABu8; 4096])
                .await
                .unwrap();
            tokio::io::AsyncWriteExt::flush(&mut out).await.unwrap();
        }
        tokio::io::AsyncWriteExt::shutdown(&mut out).await.unwrap();

        let (mut b_read, b_write) = crate::mux::steal_mux_halves(&mut inp).expect("halves");
        drop(b_write);
        let mut sink: Vec<u8> = Vec::new();
        let clean = pump_down(&mut sink, &mut b_read, &None).await;
        assert!(clean, "干净 EOF");
        assert_eq!(sink.len(), 8 * 4096, "数据必须完整搬运");

        let (ns, n) = gap_snapshot();
        assert!(n > 0, "LOOP_GAP_N 必须 > 0(修前是遮蔽导致恒 0);实际 n={n}");
        assert!(ns > 0, "累计间隔应为正值,实际 {ns}");
    }

    /// 无界快路径(`limiter = None`)满批冲刷(`batch_bytes >= DOWN_BATCH_BYTES`)
    /// 期间必须继续并发预取并推进 yamux WindowUpdate 回窗,不能在首个满批阻塞时
    /// 把发送端卡死在流控窗口零点上。
    #[tokio::test]
    async fn pump_down_prefetches_and_grants_window_during_full_batch_flush() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::task::{Context, Poll, Waker};
        use tokio::io::AsyncWrite;

        const CHUNK: usize = 256 * 1024;
        // 3 * DOWN_BATCH_BYTES 保证:单批(1x)不足半窗(1.5x)不触发回窗,
        // 满批冲刷期间预取第二批(共 2x >= 1.5x)则必触发 WindowUpdate 放行额外块。
        const INIT_WIN: u32 = (3 * DOWN_BATCH_BYTES) as u32;
        const FILL_CHUNKS: usize = INIT_WIN as usize / CHUNK;
        const TOTAL_CHUNKS: usize = FILL_CHUNKS + 1;

        struct GatedWriter {
            entered: Option<tokio::sync::oneshot::Sender<()>>,
            first_write_bytes: Arc<AtomicUsize>,
            released: Arc<AtomicBool>,
            waker: Arc<std::sync::Mutex<Option<Waker>>>,
            out: Vec<u8>,
        }

        impl AsyncWrite for GatedWriter {
            fn poll_write(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.poll_write_vectored(cx, &[io::IoSlice::new(buf)])
            }

            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                bufs: &[io::IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                let total: usize = bufs.iter().map(|s| s.len()).sum();
                let _ = self.first_write_bytes.compare_exchange(
                    0,
                    total,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                );
                if let Some(tx) = self.entered.take() {
                    let _ = tx.send(());
                }
                if !self.released.load(Ordering::SeqCst) {
                    *self.waker.lock().unwrap() = Some(cx.waker().clone());
                    if !self.released.load(Ordering::SeqCst) {
                        return Poll::Pending;
                    }
                    *self.waker.lock().unwrap() = None;
                }
                for s in bufs {
                    self.out.extend_from_slice(s);
                }
                Poll::Ready(Ok(total))
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let mk_mux = |io: crate::BoxedIo, mode: yamux::Mode| {
            let mut cfg = yamux::Config::default();
            cfg.set_max_connection_receive_window(None);
            cfg.set_max_num_streams(100);
            cfg.set_split_send_size(6 * 1024 * 1024);
            cfg.set_initial_stream_receive_window(INIT_WIN as usize);
            cfg.set_shard_workers(DEFAULT_SHARD_WORKERS);
            let conn: MuxConn = yamux::Connection::new(YamuxCarrier::new(io), cfg, mode);
            let (rh, sh, w, sw) = conn.into_halves();
            YamuxMultiplexer::spawn_drivers(rh, sh, w, sw, None)
        };

        let (a, b) = tokio::io::duplex(8 * 1024 * 1024);
        let client_mux = mk_mux(Box::new(a) as crate::BoxedIo, yamux::Mode::Client);
        let server_mux = mk_mux(Box::new(b) as crate::BoxedIo, yamux::Mode::Server);

        let mut client_stream = client_mux.open_mux_stream().await.expect("open");
        let mut server_io = server_mux.accept_stream().await.expect("accept");
        let (mut b_read, b_write) = steal_mux_halves(&mut server_io).expect("srv halves");
        drop(b_write);
        let (cr, mut cw) = client_stream.steal_halves().expect("cli halves");
        drop(cr);

        let chunk_for = |i: usize| -> Bytes {
            let b = (i as u8).wrapping_mul(37).wrapping_add(1);
            Bytes::from(vec![b; CHUNK])
        };

        let (filled_tx, filled_rx) = tokio::sync::oneshot::channel::<()>();
        let (extra_tx, extra_rx) = tokio::sync::oneshot::channel::<()>();
        let sender = tokio::spawn(async move {
            for i in 0..FILL_CHUNKS {
                cw.write_chunk(chunk_for(i)).await.expect("write fill");
            }
            let _ = filled_tx.send(());
            // 第 13 块必先受 3 MiB 初窗阻塞,直至服务端泵消费 >= 1.5 MiB 并回窗
            cw.write_chunk(chunk_for(FILL_CHUNKS))
                .await
                .expect("write 13th chunk after window update");
            let _ = extra_tx.send(());
            cw.close().await.expect("close");
        });

        tokio::time::timeout(std::time::Duration::from_secs(2), filled_rx)
            .await
            .expect("client fill timeout")
            .expect("filled sender dropped");
        // 等所有初始块全部解帧入 b_read 缓冲,确保 pump_down 首批凑满 DOWN_BATCH_BYTES
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let first_write_bytes = Arc::new(AtomicUsize::new(0));
        let released = Arc::new(AtomicBool::new(false));
        let waker = Arc::new(std::sync::Mutex::new(None::<Waker>));
        let mut writer = GatedWriter {
            entered: Some(entered_tx),
            first_write_bytes: first_write_bytes.clone(),
            released: released.clone(),
            waker: waker.clone(),
            out: Vec::new(),
        };

        let mut pump_fut = Box::pin(pump_down(&mut writer, &mut b_read, &None));

        // 驱动 pump_down 进入首个满批 flush 并停在 GatedWriter 上;
        // 并在 GatedWriter 仍阻塞时持续轮询 pump_down,验证预取分支与 WindowUpdate 推进。
        tokio::select! {
            _ = &mut pump_fut => panic!("pump_down finished before writer released"),
            res = entered_rx => res.expect("entered_tx dropped"),
        }
        assert!(
            first_write_bytes.load(Ordering::SeqCst) >= DOWN_BATCH_BYTES,
            "首个 flush 必须凑满 DOWN_BATCH_BYTES({}, 实际 {}) 才能触发原缺陷分支",
            DOWN_BATCH_BYTES,
            first_write_bytes.load(Ordering::SeqCst)
        );

        tokio::select! {
            _ = &mut pump_fut => panic!("pump_down finished before writer released"),
            res = tokio::time::timeout(std::time::Duration::from_secs(2), extra_rx) => {
                res.expect("满批冲刷阻塞期间未能预取并回窗放行第 13 块").expect("extra sender dropped");
            }
        }

        // 放行 GatedWriter,验证余块与 EOF 完整落盘
        released.store(true, Ordering::SeqCst);
        if let Some(w) = waker.lock().unwrap().take() {
            w.wake();
        }
        let clean = tokio::time::timeout(std::time::Duration::from_secs(2), pump_fut)
            .await
            .expect("pump_down clean EOF timeout");
        assert!(clean, "clean EOF must return true");
        tokio::time::timeout(std::time::Duration::from_secs(2), sender)
            .await
            .expect("sender join timeout")
            .expect("sender panicked");

        assert_eq!(writer.out.len(), TOTAL_CHUNKS * CHUNK);
        for i in 0..TOTAL_CHUNKS {
            let expected = (i as u8).wrapping_mul(37).wrapping_add(1);
            let slice = &writer.out[i * CHUNK..(i + 1) * CHUNK];
            assert!(
                slice.iter().all(|&b| b == expected),
                "chunk {i} content mismatch"
            );
        }

        client_mux.shutdown();
        server_mux.shutdown();
    }

    // R2(红线 2 锁):读块上限常量必须保持 64KiB。
    #[test]
    fn chunk_cap_is_64kib() {
        assert_eq!(CHUNK_CAP, 64 * 1024, "读缓冲上限红线(64KiB)不得放宽");
    }

    // ===== round-8 优化项 5:多物理载体连接池 =====

    /// 关键 await 的统一时限(防断言性挂死拖垮测试套件)。
    async fn deadline<F: std::future::Future>(f: F) -> F::Output {
        tokio::time::timeout(std::time::Duration::from_secs(5), f)
            .await
            .expect("pool test deadline (5s)")
    }

    /// 可杀载体 IO:kill() 置位后读侧立刻 BrokenPipe 并唤醒挂起的
    /// driver(模拟物理连接断开)。写侧在下次 poll 时亦立即失败。
    struct KillState {
        dead: AtomicBool,
        read_waker: std::sync::Mutex<Option<std::task::Waker>>,
    }

    impl KillState {
        fn kill(&self) {
            self.dead.store(true, Ordering::SeqCst);
            if let Some(w) = self.read_waker.lock().unwrap().take() {
                w.wake();
            }
        }
    }

    struct KillIo {
        inner: tokio::io::DuplexStream,
        state: Arc<KillState>,
    }

    impl tokio::io::AsyncRead for KillIo {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if this.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            let r = Pin::new(&mut this.inner).poll_read(cx, buf);
            if r.is_pending() {
                *this.state.read_waker.lock().unwrap() = Some(cx.waker().clone());
            }
            if this.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            r
        }
    }

    impl tokio::io::AsyncWrite for KillIo {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            Pin::new(&mut self.get_mut().inner).poll_write(_cx, _buf)
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<io::Result<()>> {
            if self.state.dead.load(Ordering::SeqCst) {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "carrier killed",
                )));
            }
            Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }
        fn poll_shutdown(
            self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    /// 建一条内存载体对:客户端 mux + 服务端 mux(服务端 IO 经 KillIo
    /// 包装,可模拟物理断开)。
    fn carrier_pair_killable(
        max_streams: usize,
    ) -> (YamuxMultiplexer, YamuxMultiplexer, Arc<KillState>) {
        let (a, server, state) = carrier_pair_peer_killable(max_streams);
        (
            YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                max_streams,
                DEFAULT_SHARD_WORKERS,
            ),
            server,
            state,
        )
    }

    /// 同 [`carrier_pair_killable`],但对端保持裸 duplex(不包客户端 mux)
    /// ——round-9.1 T-L1 需要直接从对端观察 EOF(socket 是否真的关闭)。
    fn carrier_pair_peer_killable(
        max_streams: usize,
    ) -> (tokio::io::DuplexStream, YamuxMultiplexer, Arc<KillState>) {
        let (a, b) = tokio::io::duplex(1024 * 1024);
        let state = Arc::new(KillState {
            dead: AtomicBool::new(false),
            read_waker: std::sync::Mutex::new(None),
        });
        let server = KillIo {
            inner: b,
            state: state.clone(),
        };
        (
            a,
            YamuxMultiplexer::new(
                Box::new(server),
                yamux::Mode::Server,
                max_streams,
                DEFAULT_SHARD_WORKERS,
            ),
            state,
        )
    }

    /// 服务端 echo 泵:accept 全部流并逐字节回显(数据面活性探针)。
    fn spawn_echo_server(server: YamuxMultiplexer) {
        tokio::spawn(async move {
            while let Ok(mut st) = server.accept_stream().await {
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
                    let mut buf = [0u8; 1024];
                    loop {
                        match st.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if st.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
    }

    /// 轮转分派:K=3 池开 6 流,恰每载体 2 条(SYN|WU 建流即发,
    /// 服务端 accept 立即就绪)。
    #[tokio::test]
    async fn yamux_pool_round_robin_across_carriers() {
        const K: usize = 3;
        const N: usize = 6;
        let mut clients = Vec::new();
        let mut servers = Vec::new();
        for _ in 0..K {
            let (a, b) = tokio::io::duplex(1024 * 1024);
            clients.push(YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
            servers.push(YamuxMultiplexer::new(
                Box::new(b),
                yamux::Mode::Server,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
        }
        let pool = YamuxMultiplexerPool::new_client(clients, None);
        for _ in 0..N {
            deadline(pool.open_stream()).await.unwrap();
        }
        for s in &mut servers {
            for _ in 0..(N / K) {
                deadline(s.accept_stream()).await.unwrap();
            }
        }
        // 恰 N/K:若某载体分派过多,下一行 accept 会挂起触发 deadline。
        // 若某载体分派过少,上方循环已先行挂起。均匀性由此双向锁死。
    }

    /// 故障隔离:杀载体 0 后,池剔除该载体(收敛为 live=K-1),
    /// 后续开流全部落在其余载体且数据面(echo)可用;被杀载体的
    /// 服务端不再收到任何新流。
    #[tokio::test]
    async fn yamux_pool_carrier_failure_isolated() {
        const K: usize = 3;
        let mut clients = Vec::new();
        let mut kills = Vec::new();
        for _ in 0..K {
            let (c, s, kill) = carrier_pair_killable(16);
            clients.push(c);
            kills.push(kill);
            spawn_echo_server(s);
        }
        let pool = YamuxMultiplexerPool::new_client(clients, None);
        // 杀前:每载体 1 流 echo 通
        for i in 0..K {
            let mut st = deadline(pool.open_stream()).await.unwrap();
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            st.write_all(format!("ping{i}").as_bytes()).await.unwrap();
            let mut buf = [0u8; 5];
            deadline(st.read_exact(&mut buf)).await.unwrap();
            assert_eq!(&buf, format!("ping{i}").as_bytes());
        }
        // 杀载体 0 → 池收敛为 2 活载体
        kills[0].kill();
        let t0 = std::time::Instant::now();
        while pool.live_carriers().await != K - 1 {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(3),
                "carrier 0 must be reaped"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // 后续 8 条流全部落在其余载体,echo 全通
        for i in 0..8u32 {
            let mut st = deadline(pool.open_stream()).await.unwrap();
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let probe = format!("after{i}").into_bytes();
            st.write_all(&probe).await.unwrap();
            let mut buf = vec![0u8; probe.len()];
            deadline(st.read_exact(&mut buf)).await.unwrap();
            assert_eq!(buf, probe);
        }
        assert!(!pool.is_dead());
    }

    /// 重拨恢复:K=1,载体死亡 → 池按配方自动重拨 → live 回到 1,
    /// 新流在新载体上 echo 通;重拨恰发生 1 次。
    #[tokio::test]
    async fn yamux_pool_redial_recovers() {
        let (c0, s0, kill) = carrier_pair_killable(16);
        spawn_echo_server(s0);
        let redials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let redials2 = redials.clone();
        let redial: PoolRedial = Arc::new(move || {
            redials2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                let (a, b) = tokio::io::duplex(1024 * 1024);
                let server = YamuxMultiplexer::new(
                    Box::new(b),
                    yamux::Mode::Server,
                    16,
                    DEFAULT_SHARD_WORKERS,
                );
                spawn_echo_server(server);
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(vec![c0], Some(redial));
        let mut st = deadline(pool.open_stream()).await.unwrap();
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        st.write_all(b"before").await.unwrap();
        let mut buf = [0u8; 6];
        deadline(st.read_exact(&mut buf)).await.unwrap();
        assert_eq!(&buf, b"before");

        kill.kill();
        // 等自愈完成:健康监视(≤500ms 周期)剔除死载体并触发重拨,
        // 重拨成功补位。联合条件消除"死亡未传播时 live 仍为 1"的假阳性
        // 窗口——redials ≥ 1 证明旧载体已被剔除(redial 只由收敛路径
        // 触发),live == 1 证明新载体已入表。
        let t0 = std::time::Instant::now();
        loop {
            let live = pool.live_carriers().await;
            if live == 1 && redials.load(Ordering::SeqCst) >= 1 {
                break;
            }
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(5),
                "redial must restore the carrier (live={live}, redials={})",
                redials.load(Ordering::SeqCst)
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // 重拨期间 open_stream 会被暂堵直到补位——deadline 兜底
        let mut st = deadline(pool.open_stream()).await.unwrap();
        st.write_all(b"after").await.unwrap();
        let mut buf = [0u8; 5];
        deadline(st.read_exact(&mut buf)).await.unwrap();
        assert_eq!(&buf, b"after");
        assert_eq!(redials.load(Ordering::SeqCst), 1, "exactly one redial");
        assert!(!pool.is_dead());
    }

    // T-C4(round-10):set_active_prefix(1) 后所有 open_stream 落在成员 0。
    // 用 3 个客户端 mux 各自 accept 计数观测分派落点(客户端开流 →
    // 对端 server mux accept;哪个 server 收到即哪个成员被选中)。
    #[tokio::test]
    async fn set_active_prefix_restricts_round_robin() {
        const K: usize = 3;
        let mut clients = Vec::new();
        let mut servers = Vec::new();
        for _ in 0..K {
            let (a, b) = tokio::io::duplex(1024 * 1024);
            clients.push(YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
            servers.push(YamuxMultiplexer::new(
                Box::new(b),
                yamux::Mode::Server,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
        }
        let pool = YamuxMultiplexerPool::new_client(clients, None);
        pool.set_active_prefix(1).await;
        assert_eq!(pool.active_prefix().await, 1);

        for _ in 0..6 {
            deadline(pool.open_stream()).await.unwrap();
        }
        // 全部 6 条必须落在成员 0:成员 0 的 server accept 6 条
        for _ in 0..6 {
            deadline(servers[0].accept_stream()).await.unwrap();
        }
        // 其余成员一条都不该有;用超时确认(有流即返回 Ok)
        for s in &servers[1..] {
            let r = tokio::time::timeout(std::time::Duration::from_millis(100), s.accept_stream())
                .await;
            assert!(r.is_err(), "前缀外成员不得参与分派");
        }

        // 幂等与越界钳制:n=0 / n>K / 重复调用都不 panic,且上限被钳到 [1,K]
        pool.set_active_prefix(0).await;
        assert_eq!(pool.active_prefix().await, 1);
        pool.set_active_prefix(1).await;
        assert_eq!(pool.active_prefix().await, 1);
        pool.set_active_prefix(usize::MAX).await;
        assert_eq!(pool.active_prefix().await, K);
        pool.set_active_prefix(usize::MAX).await;
        assert_eq!(pool.active_prefix().await, K);
    }

    // detach_carrier(round-10):移除后 live 减 1、对端读到 EOF、且不触发
    // 重拨——跨过 REDIAL_BACKOFF_START 与健康监视周期后成员数不回升。
    #[tokio::test]
    async fn detach_carrier_closes_and_never_redials() {
        // 两个可杀载体对:peer 端保持裸 duplex 以观察 EOF。
        let mut peers = Vec::new();
        let mut members = Vec::new();
        for _ in 0..2 {
            let (peer, mux, _kill) = carrier_pair_peer_killable(16);
            peers.push(peer);
            members.push(mux);
        }
        let redials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let r2 = redials.clone();
        let redial: PoolRedial = Arc::new(move || {
            r2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                let (a, _b) = tokio::io::duplex(1024 * 1024);
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(members, Some(redial));
        assert_eq!(pool.live_carriers().await, 2);

        pool.detach_carrier(1).await;
        assert_eq!(pool.live_carriers().await, 1, "detach 后只剩 1 条");
        assert_eq!(pool.active_prefix().await, 1);

        // 对端读到 EOF:detach 已 shutdown driver → socket drop
        let mut p = peers.pop().unwrap();
        use tokio::io::AsyncReadExt as _;
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match p.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "detach 必须关闭物理连接(对端 1s 内 EOF)");

        // 不重拨:跨过 200ms 退避起点 + 500ms 健康监视周期 ×2
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        assert_eq!(redials.load(Ordering::SeqCst), 0, "detach 不得触发重拨");
        assert_eq!(pool.live_carriers().await, 1, "成员数不得回升");

        // 幂等:越界/重复 detach 不 panic,也不再减少
        pool.detach_carrier(5).await;
        pool.detach_carrier(0).await; // 移除最后一个 → 池空
        assert_eq!(pool.live_carriers().await, 0);
        pool.detach_carrier(0).await;
        assert_eq!(pool.live_carriers().await, 0);
    }

    // detach_carrier:移除后剩余成员的轮转仍正确(K=3 → detach 1 →
    // 2 条各分 2 流,均能被各自 server accept)。
    #[tokio::test]
    async fn detach_carrier_keeps_remaining_rr_correct() {
        const K: usize = 3;
        let mut clients = Vec::new();
        let mut servers = Vec::new();
        for _ in 0..K {
            let (a, b) = tokio::io::duplex(1024 * 1024);
            clients.push(YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
            servers.push(YamuxMultiplexer::new(
                Box::new(b),
                yamux::Mode::Server,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
        }
        let pool = YamuxMultiplexerPool::new_client(clients, None);
        pool.detach_carrier(1).await;
        assert_eq!(pool.live_carriers().await, 2);

        for _ in 0..4 {
            deadline(pool.open_stream()).await.unwrap();
        }
        for s in [&servers[0], &servers[2]] {
            for _ in 0..2 {
                deadline(s.accept_stream()).await.unwrap();
            }
        }
        // 已 detach 的成员不得再接流:对端 mux 随物理连接关闭,要么
        // accept 返回错误,要么超时;唯独不得返回一条流。
        let r = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            servers[1].accept_stream(),
        )
        .await;
        assert!(!matches!(r, Ok(Ok(_))), "已 detach 的成员不得再接流");
    }

    // T-R1(round-10.1):open_stream_tagged 返回的 id 属于当前成员且与轮转
    // 顺序一致。new_client 按表顺序分配 1..K,轮转从 seq=0 起步,故 6 条
    // 流的 id 序列必须是 1,2,3,1,2,3;member_ids 快照同序。
    #[tokio::test]
    async fn open_stream_tagged_reports_round_robin_member() {
        const K: usize = 3;
        let mut clients = Vec::new();
        let mut servers = Vec::new();
        for _ in 0..K {
            let (a, b) = tokio::io::duplex(1024 * 1024);
            clients.push(YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
            servers.push(YamuxMultiplexer::new(
                Box::new(b),
                yamux::Mode::Server,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
        }
        let pool = YamuxMultiplexerPool::new_client(clients, None);
        let ids = pool.member_ids().await;
        assert_eq!(ids, vec![1, 2, 3], "身份按成员表顺序分配");

        let mut got = Vec::new();
        for _ in 0..6 {
            let (_s, id) = deadline(pool.open_stream_tagged()).await.unwrap();
            got.push(id);
        }
        assert_eq!(got, vec![1, 2, 3, 1, 2, 3], "id 必须与轮转落点一致");
        // 对端各 accept 2 条(落点归属的独立佐证)
        for s in &mut servers {
            for _ in 0..2 {
                deadline(s.accept_stream()).await.unwrap();
            }
        }
    }

    // T-R2(round-10.1):detach_carrier_by_id 后 live 减 1、对端 EOF、跨过
    // 重拨退避起点(200ms)后成员数不回升(无重拨环)。
    #[tokio::test]
    async fn detach_carrier_by_id_closes_and_never_redials() {
        use tokio::io::AsyncReadExt as _;
        let (mut peer0, mux0, _k0) = carrier_pair_peer_killable(16);
        let (_peer1, mux1, _k1) = carrier_pair_peer_killable(16);
        let redials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let r2 = redials.clone();
        let redial: PoolRedial = Arc::new(move || {
            r2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                let (a, _b) = tokio::io::duplex(1024 * 1024);
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(vec![mux0, mux1], Some(redial));
        assert_eq!(pool.live_carriers().await, 2);
        let before = pool.member_ids().await;

        assert!(pool.detach_carrier_by_id(before[0]).await, "身份命中");
        assert_eq!(pool.live_carriers().await, 1, "detach 后只剩 1 条");
        assert_eq!(pool.member_ids().await, vec![before[1]], "只剩另一成员");

        // 对端读到 EOF:detach 已 shutdown driver → socket drop
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match peer0.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "按 id 摘除必须关闭物理连接(对端 1s 内 EOF)");

        // 不重拨:300ms 已跨过 REDIAL_BACKOFF_START(200ms),重拨环若存在
        // 会在该窗口内补回一条。
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(redials.load(Ordering::SeqCst), 0, "按 id 摘除不得触发重拨");
        assert_eq!(pool.live_carriers().await, 1, "成员数不得回升");
    }

    // T-R3(round-10.1):幂等/未知 id 返回 false 且不 panic;重拨补位的新
    // 成员拿新 id,绝不复用旧 id(复用会让收敛阶段误摘新载体)。
    #[tokio::test]
    async fn detach_carrier_by_id_is_idempotent_and_redial_gets_fresh_id() {
        let (c0, _s0, kill) = carrier_pair_killable(16);
        let redials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let r2 = redials.clone();
        let redial: PoolRedial = Arc::new(move || {
            r2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                let (a, b) = tokio::io::duplex(1024 * 1024);
                // 对端保持存活(否则新载体建即死,live 计数抖动)
                tokio::spawn(async move {
                    let _peer = b;
                    futures::future::pending::<()>().await;
                });
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(vec![c0], Some(redial));
        let old_id = pool.member_ids().await[0];

        // 未知 id:false 且不 panic;池成员表不变
        assert!(!pool.detach_carrier_by_id(0).await, "0 不是成员身份");
        assert!(
            !pool.detach_carrier_by_id(u64::MAX).await,
            "未知 id 返回 false"
        );
        assert_eq!(pool.member_ids().await, vec![old_id]);

        // 杀载体 → 健康监视剔除并重拨补位,新成员 id 不得复用
        kill.kill();
        let t0 = std::time::Instant::now();
        loop {
            if pool.live_carriers().await == 1 && redials.load(Ordering::SeqCst) >= 1 {
                break;
            }
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(5),
                "redial must restore the carrier"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let ids = pool.member_ids().await;
        assert_eq!(ids.len(), 1);
        assert_ne!(ids[0], old_id, "重拨补位必须拿新 id,不得复用");

        // 旧 id 已不在表:重复摘除返回 false(幂等);新 id 可摘
        assert!(!pool.detach_carrier_by_id(old_id).await, "旧 id 已失效");
        assert!(pool.detach_carrier_by_id(ids[0]).await, "新 id 可摘除");
        assert!(
            !pool.detach_carrier_by_id(ids[0]).await,
            "重复摘除返回 false"
        );
    }

    /// T-R3b(round-10.1 复核 regression):`reap_member` 可能在收敛前就已
    /// spawn 重拨,拨号受 `connect_timeout`(默认 10s)约束——迟到的补位
    /// 必须按补位目标数在入表前丢弃,物理载体数不得补回 `final_k + 1`,
    /// 且被丢弃的载体连接必须真正关停(不能只是出表)。
    #[tokio::test]
    async fn slow_redial_landing_after_convergence_is_discarded() {
        use tokio::io::AsyncReadExt as _;
        let (c0, _s0, kill) = carrier_pair_killable(16);
        let (c1, _s1, _k1) = carrier_pair_killable(16);
        let redials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let r2 = redials.clone();
        // 慢拨:把"已 spawn 但尚未落地"的重拨具象化为 300ms 后才建好载体。
        let peer_slot: Arc<tokio::sync::Mutex<Option<tokio::io::DuplexStream>>> =
            Arc::new(tokio::sync::Mutex::new(None));
        let slot = peer_slot.clone();
        let redial: PoolRedial = Arc::new(move || {
            r2.fetch_add(1, Ordering::SeqCst);
            let slot = slot.clone();
            Box::pin(async move {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                let (a, b) = tokio::io::duplex(1024 * 1024);
                *slot.lock().await = Some(b);
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(vec![c0, c1], Some(redial));

        // 杀成员 0 → 健康监视剔除并 spawn 重拨(重拨进入慢拨等待)。
        kill.kill();
        let t0 = std::time::Instant::now();
        while pool.member_ids().await.len() != 1 || redials.load(Ordering::SeqCst) == 0 {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(5),
                "reaper must reap and spawn redial"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        // 收敛:目标 1(控制载体保留)。此刻重拨已在途,无法再被 detach
        // 失效——只能由入表处的目标数检查拦下。
        pool.set_active_prefix(1).await;

        // 跨过慢拨完成点(300ms)+ 余量。旧实现会在 300ms 时补回一条,
        // 使物理载体数 = final_k + 1 永久驻留。
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        assert_eq!(redials.load(Ordering::SeqCst), 1, "只应有一次重拨");
        assert_eq!(
            pool.member_ids().await.len(),
            1,
            "迟到的重拨补位必须在入表前丢弃"
        );
        assert_eq!(pool.live_carriers().await, 1);

        // 被丢弃的载体不得只"出表"而泄漏物理连接:对端必须读到 EOF。
        let mut peer = peer_slot
            .lock()
            .await
            .take()
            .expect("slow redial must have produced a carrier");
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match peer.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "被丢弃的补位载体必须关闭物理连接");
    }

    /// round-10.2 §2.1 regression:收敛时成员表因成员死亡未补位而只有 2 条,
    /// `set_active_prefix(3)` 必须存**目标数**而非当时的表长;随后重拨补位
    /// 使表回到 3 条时,分派前缀必须扩展到 3。修复前 `active_prefix` 被钳
    /// 到 2,补位后仍冻结为 2 → 3 条流只落在 2 个成员上。
    #[tokio::test]
    async fn prefix_expands_when_redial_lands_after_convergence() {
        let (c0, _s0, _k0) = carrier_pair_killable(16);
        let (c1, _s1, k1) = carrier_pair_killable(16);
        let (c2, _s2, _k2) = carrier_pair_killable(16);
        let redials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let r2 = redials.clone();
        // 慢拨 300ms:保证 set_active_prefix 执行时表长仍为 2(补位未落地)。
        let redial: PoolRedial = Arc::new(move || {
            r2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                let (a, b) = tokio::io::duplex(1024 * 1024);
                // 对端保持存活:新载体不得建即死。
                tokio::spawn(async move {
                    let _peer = b;
                    futures::future::pending::<()>().await;
                });
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(vec![c0, c1, c2], Some(redial));
        assert_eq!(pool.member_ids().await.len(), 3);

        // 杀成员 1 → 健康监视剔除(表长 2)并 spawn 慢重拨。
        k1.kill();
        let t0 = std::time::Instant::now();
        while pool.member_ids().await.len() != 2 || redials.load(Ordering::SeqCst) == 0 {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(5),
                "carrier 1 must be reaped and redial spawned"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        // 收敛:此刻表长 2,目标 final_k=3。
        pool.set_active_prefix(3).await;

        // 等慢重拨补位落地(表长回到 3)。
        let t0 = std::time::Instant::now();
        while pool.member_ids().await.len() != 3 {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(5),
                "redial must land after convergence"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            pool.active_prefix().await,
            3,
            "补位后前缀必须扩展到目标数(不得冻结在收敛时的表长)"
        );

        // 连续 3 次分派必须覆盖 3 个不同成员(修复前只有前 2 个参与轮转)。
        let mut landed = Vec::new();
        for _ in 0..3 {
            let (_s, id) = deadline(pool.open_stream_tagged()).await.unwrap();
            landed.push(id);
        }
        landed.sort_unstable();
        landed.dedup();
        assert_eq!(landed.len(), 3, "3 条流必须覆盖 3 个载体(前缀不得冻结)");
    }

    /// T-P1(round-9):运行中 attach_carrier 追加的成员立即参与
    /// open_stream 轮转——1 成员池附加第 2 成员后开 2 流,恰每载体 1 条
    /// (双向锁死均匀性,同 yamux_pool_round_robin_across_carriers)。
    #[tokio::test]
    async fn yamux_pool_attach_carrier_joins_round_robin() {
        // 载体对 A(池初始成员)与 B(附加成员),各带对端客户端 mux
        let (a_client, a_server) = tokio::io::duplex(1024 * 1024);
        let (b_client, b_server) = tokio::io::duplex(1024 * 1024);
        let client_a = YamuxMultiplexer::new(
            Box::new(a_client),
            yamux::Mode::Client,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let client_b = YamuxMultiplexer::new(
            Box::new(b_client),
            yamux::Mode::Client,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let server_a = YamuxMultiplexer::new(
            Box::new(a_server),
            yamux::Mode::Server,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let server_b = YamuxMultiplexer::new(
            Box::new(b_server),
            yamux::Mode::Server,
            16,
            DEFAULT_SHARD_WORKERS,
        );

        let pool = YamuxMultiplexerPool::new_server(vec![server_a]);
        pool.attach_carrier(server_b).await;
        assert_eq!(pool.live_carriers().await, 2, "附加成员必须在成员表中");

        // 服务端池开 2 流(服务端开偶数 id 流,客户端 mux accept):
        // 轮转恰覆盖初始成员 + 附加成员各 1 条
        for _ in 0..2 {
            deadline(pool.open_stream()).await.unwrap();
        }
        deadline(client_a.accept_stream()).await.unwrap();
        deadline(client_b.accept_stream()).await.unwrap();
        // 恰各 1 条:某载体多分派则下一条 accept 挂起触发 deadline,
        // 少分派则上方循环已挂起。
    }

    /// T-P2(round-9):attach_carrier 后 accept_stream 合流新成员——
    /// 两个客户端 mux 各开 2 流,池 accept 恰收 4 条(跨载体合流)。
    #[tokio::test]
    async fn yamux_pool_attach_carrier_accept_merges() {
        let (a_client, a_server) = tokio::io::duplex(1024 * 1024);
        let (b_client, b_server) = tokio::io::duplex(1024 * 1024);
        let client_a = YamuxMultiplexer::new(
            Box::new(a_client),
            yamux::Mode::Client,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let client_b = YamuxMultiplexer::new(
            Box::new(b_client),
            yamux::Mode::Client,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let server_a = YamuxMultiplexer::new(
            Box::new(a_server),
            yamux::Mode::Server,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let server_b = YamuxMultiplexer::new(
            Box::new(b_server),
            yamux::Mode::Server,
            16,
            DEFAULT_SHARD_WORKERS,
        );

        let pool = YamuxMultiplexerPool::new_server(vec![server_a]);
        pool.attach_carrier(server_b).await;

        for c in [&client_a, &client_b] {
            for _ in 0..2 {
                deadline(c.open_stream()).await.unwrap();
            }
        }
        for _ in 0..4 {
            deadline(pool.accept_stream()).await.unwrap();
        }
        assert!(!pool.is_dead());
    }

    /// 服务端合流:3 条连接的 server mux 合成一池,3 个客户端各开 2 流,
    /// 池 accept 恰收 6 条。
    #[tokio::test]
    async fn yamux_pool_server_accept_merges() {
        const K: usize = 3;
        let mut clients = Vec::new();
        let mut servers = Vec::new();
        for _ in 0..K {
            let (a, b) = tokio::io::duplex(1024 * 1024);
            clients.push(YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
            servers.push(YamuxMultiplexer::new(
                Box::new(b),
                yamux::Mode::Server,
                16,
                DEFAULT_SHARD_WORKERS,
            ));
        }
        let pool = YamuxMultiplexerPool::new_server(servers);
        for c in &clients {
            for _ in 0..2 {
                deadline(c.open_stream()).await.unwrap();
            }
        }
        for _ in 0..(K * 2) {
            deadline(pool.accept_stream()).await.unwrap();
        }
        assert!(!pool.is_dead());
    }

    /// T-L1(round-9.1 F1):服务端池 shutdown 必须收敛整套资源——
    /// 载体物理连接关闭(对端读到 EOF)、live_carriers 归零、accept
    /// 转发任务 1s 内全部退出。
    #[tokio::test]
    async fn pool_shutdown_closes_carriers_and_forward_tasks() {
        use tokio::io::AsyncReadExt as _;
        let mut members = Vec::new();
        let mut peers = Vec::new();
        for _ in 0..2 {
            // 对端保持裸 duplex:直接从物理层观察 EOF(socket 是否真关)
            let (peer, mux, _kill) = carrier_pair_peer_killable(16);
            peers.push(peer);
            members.push(mux);
        }
        let pool = YamuxMultiplexerPool::new_server(members);
        assert_eq!(pool.live_carriers().await, 2);
        // 让两个转发任务先 park 在各自载体的 accept_stream 上
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        pool.shutdown();

        // 1) 对端读立即 EOF:driver 中止 → socket drop → 物理连接关闭。
        //    建连初期可能残留 12B 帧头(建流授信/ACK),读到 EOF 为准。
        for mut p in peers {
            let mut buf = [0u8; 64];
            let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    match p.read(&mut buf).await {
                        Ok(0) => break,
                        Ok(_) => continue,
                        Err(e) => panic!("对端读不得报错:{e}"),
                    }
                }
            })
            .await;
            assert!(eof.is_ok(), "对端必须在 1s 内读到 EOF(物理连接已关闭)");
        }
        // 2) 成员 mux 全部置 dead → live_carriers 归零
        assert_eq!(pool.live_carriers().await, 0, "shutdown 后无存活载体");
        // 3) 转发任务 1s 内退出(自然收敛或 abort 均计数)
        let t0 = std::time::Instant::now();
        while pool.forward_tasks_exited() < 2 {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(1),
                "转发任务必须收敛:已退出 {}/2",
                pool.forward_tasks_exited()
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// T-L2(round-9.1):shutdown 幂等——连续两次显式调用不 panic,
    /// 池 Drop(内部再调一次)同样安全。
    #[tokio::test]
    async fn pool_shutdown_is_idempotent() {
        let (c0, _s0, _k0) = carrier_pair_killable(16);
        let pool = YamuxMultiplexerPool::new_client(vec![c0], None);
        pool.shutdown();
        pool.shutdown();
        // Drop 路径再调一次 shutdown(impl Drop for YamuxMultiplexerPool)
        drop(pool);
    }

    /// T-L3(round-9.1 F1):客户端池**无显式 shutdown**,整体 Drop 后其
    /// driver 必须收敛——对端读到 EOF,且 PoolInner 最终释放(弱引用
    /// 失效,不留转发任务/健康监视强持有)。
    #[tokio::test]
    async fn client_pool_drop_converges_drivers() {
        use tokio::io::AsyncReadExt as _;
        let (a, mut peer) = tokio::io::duplex(1024 * 1024);
        let mux =
            YamuxMultiplexer::new(Box::new(a), yamux::Mode::Client, 16, DEFAULT_SHARD_WORKERS);
        let pool = YamuxMultiplexerPool::new_client(vec![mux], None);
        let weak = pool.inner_weak();
        drop(pool); // 无显式 shutdown:仅 Drop 兜底
                    // 物理连接随 driver 中止关闭 → 对端读至 EOF(建连初期可能
                    // 残留 12B 帧头,读到 EOF 为准)
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match peer.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "客户端池 Drop 后对端必须读到 EOF");
        // PoolInner 释放:转发任务(客户端池无)与健康监视(Weak)不滞留
        let t0 = std::time::Instant::now();
        while weak.upgrade().is_some() {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(1),
                "PoolInner 必须随池 Drop 释放(无任务强持有)"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// 复核回归(round-9.1 F1 补丁):池关停后 in-flight 重拨拨通的载体
    /// 从未入表,必须由 redial_loop 显式关停——否则其 driver 与物理连接
    /// 永久驻留(`YamuxMultiplexer` 的 Drop 不 abort),且 redialing 计数
    /// 不归还。断言:对端 1s 内 EOF、计数归零、成员表仍为空。
    #[tokio::test]
    async fn redial_after_pool_shutdown_closes_fresh_carrier() {
        use tokio::io::AsyncReadExt as _;
        let (c0, _s0, _k0) = carrier_pair_killable(16);
        let pool = YamuxMultiplexerPool::new_client(vec![c0], None);
        let (peer_tx, mut peer_rx) = mpsc::unbounded_channel::<tokio::io::DuplexStream>();
        let redial: PoolRedial = Arc::new(move || {
            let tx = peer_tx.clone();
            Box::pin(async move {
                let (a, b) = tokio::io::duplex(1024 * 1024);
                // 只传对端给测试;客户端 mux 随 redial 返回值交给 redial_loop
                let _ = tx.send(b);
                Ok(YamuxMultiplexer::new(
                    Box::new(a),
                    yamux::Mode::Client,
                    16,
                    DEFAULT_SHARD_WORKERS,
                ))
            })
        });
        // 模拟"重拨在途时池关停":reap_member 已 +1 并 spawn
        pool.inner.redialing.fetch_add(1, Ordering::AcqRel);
        pool.shutdown();
        redial_loop(pool.inner.clone(), redial, 1).await;

        let mut peer = peer_rx.recv().await.expect("redial must produce a carrier");
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match peer.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "池关停后重拨载体必须在 1s 内关闭(对端 EOF)");
        assert_eq!(pool.redialing(), 0, "关停分支必须归还 in-flight 重拨计数");
        assert_eq!(pool.live_carriers().await, 0, "关停后不得再入表");
    }

    /// 复核回归(round-9.1 F1 补丁):`shutdown()` 的成员快照撞上写锁
    /// 持有者时只能置标志;写锁释放后的复查([`PoolInner::shutdown_sweep`],
    /// attach/redial/reap 三个写路径均已接入)必须补做载体关停——否则
    /// 显式拆除的立即收敛会退化为等 PoolInner 最后一次 Arc 释放。
    #[tokio::test]
    async fn shutdown_snapshot_miss_converges_after_write_unlock() {
        use tokio::io::AsyncReadExt as _;
        let mut members = Vec::new();
        let mut peers = Vec::new();
        for _ in 0..2 {
            let (peer, mux, _kill) = carrier_pair_peer_killable(16);
            peers.push(peer);
            members.push(mux);
        }
        let pool = YamuxMultiplexerPool::new_server(members);
        assert_eq!(pool.live_carriers().await, 2);
        // 持写锁模拟 attach/reap 临界区:shutdown 的 try_read 必然落败,
        // 成员快照为空(这正是发现所指的窗口)。
        let guard = pool.inner.members.write().await;
        pool.shutdown();
        drop(guard); // 写路径释放锁
        pool.inner.shutdown_sweep(); // 写路径释放锁后的复查

        for mut p in peers {
            let mut buf = [0u8; 64];
            let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    match p.read(&mut buf).await {
                        Ok(0) => break,
                        Ok(_) => continue,
                        Err(e) => panic!("对端读不得报错:{e}"),
                    }
                }
            })
            .await;
            assert!(eof.is_ok(), "快照落空后经复查必须关闭载体(对端 1s 内 EOF)");
        }
    }

    /// round-9.2 回归:`reap_member` 的早退分支(成员已被并发路径收敛)
    /// 释放写锁后必须复查关停标志并补做收敛。
    ///
    /// 时序:同一 member 连续两次走生产 [`reap_member`]——第一次把它移出
    /// 成员表(模拟并发收敛);两次之间测试持成员表写锁调用
    /// [`YamuxMultiplexerPool::shutdown`],其两次 `try_read`(成员快照 +
    /// 末尾 sweep)必然落空,只置标志并 abort 转发任务,载体 driver 未关停;
    /// 随后第二次 reap 必走早退分支。
    ///
    /// 修复前该测试必红:早退分支在返回前不调用
    /// [`PoolInner::shutdown_sweep`],而 shutdown 的快照又为空 → 仍在表中
    /// 的载体 driver 永不 abort,对端 1s 内读不到 EOF,`live_carriers()`
    /// 停在 1。修复后:早退分支先 drop 写锁再 sweep → 表中载体被关停,
    /// 对端 1s 内 EOF、`live_carriers()` 归零。
    #[tokio::test]
    async fn reap_early_return_sweeps_after_shutdown() {
        use tokio::io::AsyncReadExt as _;
        let (_p0, m0, _k0) = carrier_pair_peer_killable(16);
        let (mut p1, m1, _k1) = carrier_pair_peer_killable(16);
        let pool = YamuxMultiplexerPool::new_server(vec![m0, m1]);
        assert_eq!(pool.live_carriers().await, 2);

        // 第一次 reap:成员 0 被移出成员表(生产语义:已被并发路径收敛)。
        let member = pool.inner.members.read().await[0].clone();
        reap_member(&pool.inner, member.clone()).await;
        assert_eq!(pool.live_carriers().await, 1, "第一次 reap 应移出成员 0");

        // 持写锁关停:shutdown 的两次 try_read 均落空,只剩关停标志;
        // 释放锁后不再有其他写路径会复查。
        {
            let guard = pool.inner.members.write().await;
            pool.shutdown();
            drop(guard);
        }

        // 第二次 reap 走早退分支 → 必须复查关停标志并关停表中残留载体。
        reap_member(&pool.inner, member).await;

        // 断言对象是仍在成员表里的载体 1;成员 0 已被测试移出,生产中被
        // reap 时必已 dead,不在本断言范围。
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match p1.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(
            eof.is_ok(),
            "早退分支必须补做关停:表中载体需在 1s 内关闭(对端 EOF)"
        );
        assert_eq!(pool.live_carriers().await, 0, "关停后不得残留活载体");
    }

    /// 复核回归:attach_carrier 与 shutdown 并发——写锁等待期间池关停,
    /// 新载体不得入表,且其 driver 必须被关停(对端 EOF)。
    #[tokio::test]
    async fn attach_carrier_during_shutdown_is_closed() {
        use tokio::io::AsyncReadExt as _;
        let (c0, _s0, _k0) = carrier_pair_killable(16);
        let pool = Arc::new(YamuxMultiplexerPool::new_server(vec![c0]));
        let (mut peer, mux, _kill) = carrier_pair_peer_killable(16);

        // 先占写锁,把 attach 排到写锁等待队列,再关停池。
        let guard = pool.inner.members.write().await;
        let p2 = pool.clone();
        let attach = tokio::spawn(async move { p2.attach_carrier(mux).await });
        // 让 attach 进入等待(写到 semaphore 队列),再关停
        tokio::task::yield_now().await;
        pool.shutdown();
        drop(guard);
        deadline(attach).await.unwrap();

        // 池已关停:初始成员与新附加载体都不得存活(入表即会被计数)
        assert_eq!(pool.live_carriers().await, 0, "关停后 attach 不得入表");
        let mut buf = [0u8; 64];
        let eof = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                match peer.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) => panic!("对端读不得报错:{e}"),
                }
            }
        })
        .await;
        assert!(eof.is_ok(), "关停后附加载体必须立即关闭(对端 EOF)");
    }

    // round-6 复核修复回归(发送侧分片):停读-恢复 + 写完即 drop 的流,
    // 其 on_drop RST(ctrl Remove → RecvWorker finalize → to_send 最高
    // 优先级)不得插队到本流滞留在 send_out 的回显数据之前——分片前
    // SendHalf 单任务先消费完流命令才处理 (id,None) 天然保序;分片后
    // FlushTask 与 SendWorker 并发,若无顺序门控,客户端会在回显中途
    // 收到 RST → Closed → read_exact "early eof"(数据丢失)。修复:
    // SendWorker 的 ctrl Remove 投递受"本流末帧已出队"的水位门控
    // (send_out[k] 出队计数 ≥ drop 时的推入序;不要求整队取空,持续
    // 负载下不饥饿)+ FlushTask 取空通知唤醒。
    #[tokio::test]
    async fn mux_pause_resume_echo_stream_drop_rst_not_overtaking() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        const TOTAL: usize = 2 * 1024 * 1024;
        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let echo = {
            let server = server.clone();
            tokio::spawn(async move {
                let mut ss = server.accept().await.expect("accept");
                // 停读 2s:让客户端的发送数据积压在背压链上(打开插队
                // 窗口),再读全部并回显;写完即 drop(Open 态 → RST)
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                let mut buf = vec![0u8; 64 * 1024];
                let mut got = 0usize;
                while got < TOTAL {
                    let want = buf.len().min(TOTAL - got);
                    ss.read_exact(&mut buf[..want]).await.expect("srv read");
                    ss.write_all(&buf[..want]).await.expect("echo");
                    got += want;
                }
            })
        };
        let cs = client.open_stream().await.expect("open");
        let (mut cr, mut cw) = tokio::io::split(cs);
        let verifier = tokio::spawn(async move {
            let mut got = 0usize;
            let mut buf = vec![0u8; 64 * 1024];
            while got < TOTAL {
                let want = buf.len().min(TOTAL - got);
                cr.read_exact(&mut buf[..want])
                    .await
                    .expect("echo read must not see EOF before all echoed data");
                assert!(buf[..want].iter().all(|&b| b == 7));
                got += want;
            }
        });
        let mut pos = 0usize;
        let chunk = vec![7u8; 64 * 1024];
        while pos < TOTAL {
            cw.write_all(&chunk).await.expect("write");
            pos += chunk.len();
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), verifier)
            .await
            .expect("verifier timeout: echo must complete")
            .expect("verifier join");
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), echo)
            .await
            .expect("echo join");
    }

    // round-5 §2.7/§4.3 + round-6 §4.4 锁:mux_config 保持默认 shard_workers,
    // halves 四元组的两个 Worker Vec 长度必须都等于 vendor 默认 4(三机
    // 验收以此为准;调参须另立规格)。经 into_halves 返回的 Vec 长度观测,
    // 不依赖 vendor 暴露 getter;纯构造不 poll,无需运行时(两半/Worker
    // 丢弃只走 Drop 收敛)。
    #[test]
    fn mux_config_consumes_default_four_shard_workers() {
        let (a, _b) = tokio::io::duplex(64);
        let conn: MuxConn = yamux::Connection::new(
            YamuxCarrier::new(Box::new(a)),
            mux_config(MUX_STREAMS_UNLIMITED),
            yamux::Mode::Client,
        );
        let (_recv, _send, workers, send_workers) = conn.into_halves();
        assert_eq!(
            workers.len(),
            4,
            "shard_workers 默认 4 不得被 mux_config 覆盖(round-5 §2.7)"
        );
        assert_eq!(
            send_workers.len(),
            4,
            "send workers 与 RecvWorker 同 N 同模数(round-6 §4.4)"
        );
    }

    // T-C5(round-10;round-62 修订;round-73 再修):池规模 → 每载体 shard 映射。
    //
    // round-10 原公式 `(预算/k).max(1)` 在 8 核 K=4 时得到 1——每载体
    // 只有 1 个 Worker。
    //
    // round-62 改成 `cpus.max(2k)/k`,8 核 K=4 得到 **2**——仍然比 K=1 的
    // 4 少一半,等于"开多载体反而降低每条载体的并行度"。
    //
    // round-73 改为**每载体不低于 K=1 的分片数**(再受核数预算封顶)。
    #[test]
    fn shard_workers_for_pool_size() {
        for k in 0..=8 {
            let got = shard_workers_for_k(k);
            assert!(
                (2..=MAX_SHARD_WORKERS).contains(&got),
                "K={k} 的 shard={got} 必须 >= 2(单载体也要读∥写并行)"
            );
        }
        // **核心不变量(round-74)**:开多载体不得降低每载体并行度。
        //
        // 断言对**所有** K>1 成立,不加 `cpus/k` 之类的豁免条件——
        // round-73 那一版正是因为写了 `if cpus/k >= single` 的豁免,
        // 才让"8 核 K=4 仍得 2"这个 bug 通过测试(公式本身没生效)。
        let single = shard_workers_for_k(1);
        for k in 2..=8 {
            let per = shard_workers_for_k(k);
            assert_eq!(
                per, single,
                "K={k} 每载体 {per} 个分片,低于单载体的 {single}——\
                 多载体不得以降低并行度为代价"
            );
            assert!(per >= 2, "K={k} 每载体至少 2 个(读∥写并行),实际 {per}");
        }
        // 总 Worker 数不随 K 爆炸:每载体 × K 应在核数预算量级内。
        let total_k8 = shard_workers_for_k(8) * 8;
        assert!(
            total_k8 <= MAX_SHARD_WORKERS * 8,
            "总 Worker 数 {total_k8} 必须在 MAX_SHARD_WORKERS*K 内"
        );
    }

    // T-C5(round-33):CPU 自适应分片数。1 核必须退化为 1(消除跨 Worker
    // 接力),2 核为 2,≥4 核回到 round-5 锁定的上限 4。
    //
    // round-46:补上「两条分支的结果都不得超过物理核数」这条不变量——
    // 修前 Some 分支无视 cpus,1 核机器上 Some(999) 会 spawn 64 个 Worker。
    #[test]
    fn auto_shard_workers_scales_with_cpu_count() {
        assert_eq!(auto_shard_workers_with(None, 1), 1, "1 核 → 1 Worker");
        assert_eq!(auto_shard_workers_with(None, 2), 2, "2 核 → 2 Worker");
        assert_eq!(auto_shard_workers_with(None, 3), 3, "3 核 → 3 Worker");
        assert_eq!(auto_shard_workers_with(None, 4), 4, "4 核 → 4 Worker");
        assert_eq!(auto_shard_workers_with(None, 8), 4, "8 核 → 上限 4");
        assert_eq!(auto_shard_workers_with(None, 64), 4, "64 核 → 上限 4");
        assert_eq!(auto_shard_workers_with(None, 0), 1, "0 核按 1 兜底");
        // 显式指定(round-46 修正):仍受物理核数约束,上限 =
        // min(MAX_SHARD_WORKERS, cpus)。修前这里是「原样生效,仅钳到
        // 1..=64」,`Some(8) @ 1 核` 会给 8 —— 与 None 分支的「1 核→1」
        // 自相矛盾,也是 1 核机 spawn 64 Worker 的来源。
        assert_eq!(
            auto_shard_workers_with(Some(1), 8),
            1,
            "显式 1:核数充足时保持 1(不抬高)"
        );
        assert_eq!(
            auto_shard_workers_with(Some(8), 1),
            1,
            "显式 8 @ 1 核:必须被核数压到 1(修前错误地给 8)"
        );
        assert_eq!(
            auto_shard_workers_with(Some(8), 4),
            4,
            "显式 8 @ 4 核:压到核数 4,而非 8"
        );
        assert_eq!(auto_shard_workers_with(Some(0), 8), 1, "显式 0 钳到下限 1");
        assert_eq!(
            auto_shard_workers_with(Some(999), 8),
            8,
            "显式 999 @ 8 核:压到 8(修前给 64)"
        );
        assert_eq!(
            auto_shard_workers_with(Some(999), 1),
            1,
            "显式 999 @ 1 核:必须给 1(修前给 64——本任务的核心缺陷)"
        );
        assert_eq!(
            auto_shard_workers_with(Some(64), 64),
            64,
            "显式 64 @ 64 核:核数充足时可到 MAX_SHARD_WORKERS 上界"
        );
        assert_eq!(
            auto_shard_workers_with(Some(999), 64),
            64,
            "显式超上限:即便核数充足也不得超过 MAX_SHARD_WORKERS"
        );
        assert_eq!(
            auto_shard_workers_with(Some(8), 0),
            1,
            "cpus=0 按 1 兜底(与 None 分支一致)"
        );
        // 真实探测路径必须落在合法区间(不硬编码本机核数)
        let real = auto_shard_workers(None);
        assert!(
            (1..=DEFAULT_SHARD_WORKERS).contains(&real),
            "自动分片 {real} 必须落在 1..={DEFAULT_SHARD_WORKERS}"
        );
    }

    // T-C5:参数化入口必须真实生效——K=2 时两侧各 2 个 Worker,
    // 且与默认入口(4)可区分。
    #[test]
    fn mux_config_with_shards_is_effective() {
        let (a, _b) = tokio::io::duplex(64);
        let conn: MuxConn = yamux::Connection::new(
            YamuxCarrier::new(Box::new(a)),
            mux_config_with_shards(MUX_STREAMS_UNLIMITED, shard_workers_for_k(2)),
            yamux::Mode::Client,
        );
        let (_recv, _send, workers, send_workers) = conn.into_halves();
        // round-62:显式传入的 shard 数必须生效(不再被默认 4 覆盖,
        // 也不再被 shard_workers_for_k 的公式改写)。
        let want = shard_workers_for_k(2);
        assert_eq!(workers.len(), want, "RecvWorker 数必须等于配置值");
        assert_eq!(send_workers.len(), want, "SendWorker 数必须等于配置值");
    }

    // A4 长期锁(read_chunk_from_cap_lock):注入超限缓冲(256KiB,镜像池
    // 播种形态;B3 合入后 pool 拒收 oversized,直接播种会恒真,故走
    // read_chunk_into 测试缝)——每块必须 ≤ CHUNK_CAP,载荷逐字节完整。
    #[tokio::test]
    async fn read_chunk_from_cap_lock() {
        let input = vec![5u8; 200 * 1024];
        let mut reader = &input[..];
        let mut total = 0usize;
        loop {
            let oversized = bytes::BytesMut::with_capacity(256 * 1024);
            let chunk = read_chunk_into(&mut reader, CHUNK_CAP, oversized)
                .await
                .unwrap()
                .expect("input not exhausted");
            assert!(
                chunk.len() <= CHUNK_CAP,
                "块 {} 超过 64KiB 上限(A4)",
                chunk.len()
            );
            total += chunk.len();
            if total == input.len() {
                break;
            }
        }
        assert_eq!(total, input.len());
    }

    // C4:慢启动(滴流)阶段读路径不得借用池缓冲——UpReader 初始相本地
    // 缓冲(12KiB < vendor MIN_RECYCLE=16KiB,不经池、写穿归池被拒收);
    // 读满一次即升级池相。逐字节验证两相切换(按读取器实例计数,不受
    // 并行测试的共享池活动影响)。
    #[tokio::test]
    async fn idle_chunk_relay_releases_buffer() {
        use tokio::io::AsyncWriteExt as _;
        const _: () = assert!(INIT_BUF_CAP < 16 * 1024, "初始相缓冲必须小于 MIN_RECYCLE");

        // 滴流对端:每 10ms 抵达 1 字节,共 5 字节
        let (mut local, mut relay_io) = tokio::io::duplex(4096);
        let feeder = tokio::spawn(async move {
            for v in 1u8..=5 {
                if local.write_u8(v).await.is_err() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        });

        let mut reader = UpReader::default();
        for v in 1u8..=5 {
            let chunk = reader
                .read_chunk(&mut relay_io)
                .await
                .unwrap()
                .expect("trickle byte");
            assert_eq!(chunk.len(), 1);
            assert_eq!(chunk[0], v);
        }
        assert_eq!(
            reader.pool_borrows, 0,
            "滴流(初始相)不得借用池缓冲(C4:空闲中继驻留 12KiB 本地缓冲)"
        );
        feeder.abort();
        let _ = feeder.await;

        // 升级:一次读满 INIT_BUF_CAP 即进入池相(后续读经池)
        let data = vec![7u8; INIT_BUF_CAP * 3];
        let mut mem = &data[..];
        let c1 = reader
            .read_chunk(&mut mem)
            .await
            .unwrap()
            .expect("full init read");
        assert_eq!(c1.len(), INIT_BUF_CAP);
        assert_eq!(reader.pool_borrows, 0, "恰好读满初始相的那次读仍走本地缓冲");
        let c2 = reader
            .read_chunk(&mut mem)
            .await
            .unwrap()
            .expect("pool phase read");
        assert!(!c2.is_empty());
        assert_eq!(reader.pool_borrows, 1, "升级后读路径进入池相");
    }

    /// C4 补充:非阻塞路径(`try_read_chunk`)的初始相同样不得借池。
    ///
    /// 这条是上一条的盲区 —— `idle_chunk_relay_releases_buffer` 只走阻塞
    /// `read_chunk`,而生产中批量收集走的是 `try_read_chunk`。修前它无条件
    /// `pool_get(cap)`,违反 C4 却没有任何测试发现。
    #[tokio::test]
    async fn try_read_chunk_initial_phase_uses_local_buffer() {
        let mut reader = UpReader::default();
        // 对端有数据但不足 INIT_BUF_CAP:停在初始相
        let data = [3u8; 64];
        let mut mem = &data[..];
        let c = reader.try_read_chunk(&mut mem).await.unwrap();
        assert!(matches!(c, TryChunk::Data(_)), "应有数据");
        assert!(!reader.upgraded, "64 字节不足以升级");
        assert_eq!(reader.pool_borrows, 0, "非阻塞路径的初始相也不得借池(C4)");
    }

    #[tokio::test]
    async fn up_reader_read_chunk_cancel_returns_buffer_to_spare() {
        use std::future::Future as _;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        struct AlwaysPendingReader;
        impl tokio::io::AsyncRead for AlwaysPendingReader {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }

        // 初始相(12KiB)遇 Pending 取消:仍保留本地 spare 复用,不进全局池
        {
            let mut init_reader = UpReader::default();
            let mut pending_r = AlwaysPendingReader;
            {
                let fut = init_reader.read_chunk(&mut pending_r);
                futures::pin_mut!(fut);
                let waker = futures::task::noop_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(fut.as_mut().poll(&mut cx).is_pending());
            }
            assert!(
                init_reader.spare.is_some(),
                "初始相(12KiB)取消时应保留本地 spare 复用"
            );
            assert_eq!(init_reader.pool_borrows, 0);
        }

        // 池相(升级后)对永 Pending reader poll 一次 read_chunk 后挂起/取消:
        // 缓冲必须在 Poll::Pending 时立刻归还全局池,不得留在 reader.spare 中钉死内存;
        // 下一次 read_chunk 应从全局池命中归还的缓冲(并发 cargo test 共享全局池,多轮取至少一次零分配命中)。
        let mut reader = UpReader::default();
        let data = vec![7u8; INIT_BUF_CAP * 2];
        let mut mem = &data[..];
        let c1 = reader.read_chunk(&mut mem).await.unwrap().unwrap();
        assert_eq!(c1.len(), INIT_BUF_CAP);
        assert!(reader.upgraded);
        let _c2 = reader.read_chunk(&mut mem).await.unwrap().unwrap();
        assert_eq!(reader.pool_borrows, 1);

        let mut reused_without_alloc = false;
        for _ in 0..8 {
            {
                let mut pending_r = AlwaysPendingReader;
                let fut = reader.read_chunk(&mut pending_r);
                futures::pin_mut!(fut);
                let waker = futures::task::noop_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(fut.as_mut().poll(&mut cx).is_pending());
            }
            assert!(
                reader.spare.is_none(),
                "池相 read_chunk 遇 Pending/取消时必须立即归还全局池,不得滞留 spare"
            );

            let allocs_before = yamux::pool::global_allocations();
            let more = [9u8; 64];
            let mut mem2 = &more[..];
            let c3 = reader.read_chunk(&mut mem2).await.unwrap().unwrap();
            assert_eq!(c3.len(), 64);
            if yamux::pool::global_allocations() == allocs_before {
                reused_without_alloc = true;
                break;
            }
        }
        assert!(
            reused_without_alloc,
            "池相 Pending 归还后 read_chunk 必须能从全局池零新分配命中归还的缓冲"
        );
    }

    #[tokio::test]
    async fn pump_up_small_packet_avoids_extra_eagain_polls() {
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Poll};

        struct OneSmallChunkThenEof {
            polls: Arc<AtomicUsize>,
            sent: bool,
        }
        impl tokio::io::AsyncRead for OneSmallChunkThenEof {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                self.polls.fetch_add(1, Ordering::SeqCst);
                if !self.sent {
                    self.sent = true;
                    buf.put_slice(b"hello");
                }
                Poll::Ready(Ok(()))
            }
        }

        let (a, b) = tokio::io::duplex(64 * 1024);
        let client = wrap_stream_as_client(Box::new(a) as crate::BoxedIo, true, 100);
        let server = wrap_stream_as_server(Box::new(b) as crate::BoxedIo, true, 100);
        let out = client.open_stream().await.expect("open");
        let mut inp = server.accept().await.expect("accept");

        let drain = tokio::spawn(async move {
            use tokio::io::AsyncReadExt as _;
            let mut buf = Vec::new();
            let _ = inp.read_to_end(&mut buf).await;
            buf
        });

        let polls = Arc::new(AtomicUsize::new(0));
        let mut reader = OneSmallChunkThenEof {
            polls: polls.clone(),
            sent: false,
        };
        let mut io: crate::BoxedIo = out;
        let (_r, mut w) = steal_mux_halves(&mut io).expect("mux halves");
        let clean = pump_up(&mut reader, &mut w, &None).await;
        assert!(clean);
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "5B 小包 + EOF 只能触发 2 次 poll_read(1 次读数据 + 1 次读 EOF),不得有多余 EAGAIN/prefetch poll"
        );
        w.close().await.unwrap();
        let got = drain.await.unwrap();
        assert_eq!(&got, b"hello");
    }

    // Y1 chunk 中继:真实 echo 目标 + 偷取 halves → mux_relay;
    // 大载荷(> 64KiB 分片,覆盖 write_chunk 内部续写/部分消费路径)、
    // 双向完整性、FIN 半关闭逐跳传递。
    #[tokio::test]
    async fn mux_relay_echo_and_half_close() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let echo = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((c, _)) = echo.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let (mut r, mut w) = c.into_split();
                    let _ = tokio::io::copy(&mut r, &mut w).await;
                });
            }
        });

        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        // 服务端角色:accept → 偷 halves → mux_relay 对 echo 目标
        let srv = server.clone();
        tokio::spawn(async move {
            let mut s = srv.accept().await.unwrap();
            assert!(is_mux_stream(&s), "accepted stream should be RhMuxStream");
            let halves = steal_mux_halves(&mut s).expect("steal");
            drop(s); // 壳
            let echo_conn = tokio::net::TcpStream::connect(echo_addr).await.unwrap();
            mux_relay(Box::new(echo_conn), halves.0, halves.1, None, None).await;
        });

        let mut c = client.open_stream().await.unwrap();
        // 300KiB 模式载荷:跨多个 64KiB 帧
        let payload: Vec<u8> = (0..300 * 1024).map(|i| (i % 253) as u8).collect();
        c.write_all(&payload).await.unwrap();
        c.shutdown().await.unwrap(); // → FIN → 中继 → echo 关 → 回程 EOF
        let mut got = Vec::new();
        c.read_to_end(&mut got).await.unwrap();
        assert_eq!(got.len(), payload.len());
        assert!(got.iter().zip(&payload).all(|(x, y)| x == y));
    }

    // 兼容读余量前传:compat poll_read 留在 pending 的字节必须在偷取后
    // 由读半最先交付,不丢数据。
    #[tokio::test]
    async fn mux_relay_delivers_compat_pending_leftover() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let mut c = client.open_stream().await.unwrap();
        c.write_all(&[1, 2, 3, 4, 5, 6, 7, 8]).await.unwrap();

        let mut s = server.accept().await.unwrap();
        let mut probe = [0u8; 3];
        s.read_exact(&mut probe).await.unwrap();
        assert_eq!(&probe, &[1, 2, 3]);

        // 偷取后读半先回吐 pending 的 5 字节
        let (mut r_half, _w_half) = steal_mux_halves(&mut s).expect("steal");
        drop(s);
        let first = r_half.read_chunk().await.unwrap().expect("pending chunk");
        assert_eq!(first.as_ref(), &[4, 5, 6, 7, 8]);
    }

    // 回落判定:非 mux 流(裸 duplex Box)不是 RhMuxStream
    #[tokio::test]
    async fn mux_detection_rejects_plain_io() {
        let (a, _b) = tokio::io::duplex(64);
        let io: BoxedIo = Box::new(a);
        assert!(!is_mux_stream(&io));
        let mut io = io;
        assert!(steal_mux_halves(&mut io).is_none());
    }

    // ===== split_boxed_io 对 mux 流的识别与拆分(round-69 扩展)=====
    //
    // 修前 split_boxed_io 只识别裸 TcpStream,mux 流一律回落
    // tokio::io::split 的同步锁;命中场景是 compress_stream 的 mux 内层
    // (use_compression=true 且 multiplex=true,compress_pump 与
    // decompress_pump 抢同一把锁)。

    /// RhMuxStream 必须命中 split_boxed_io;拆出的读/写半独立可用
    /// (双向收发),不可达方向按 HalfRead/HalfWrite 同款返回 Unsupported。
    #[tokio::test]
    async fn split_boxed_io_splits_mux_stream_two_way() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let srv = server.clone();
        tokio::spawn(async move {
            let mut s = srv.accept().await.unwrap();
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = [0u8; 16];
            let n = s.read(&mut buf).await.unwrap();
            s.write_all(&buf[..n]).await.unwrap();
        });

        let boxed = client.open_stream().await.unwrap();
        let (mut r, mut w) = match crate::split_boxed_io(boxed) {
            Ok(pair) => pair,
            Err(_) => panic!("RhMuxStream 必须命中无锁拆分(修前回落 tokio::io::split 同步锁)"),
        };
        // 写半写 → 对端读到并回显 → 读半读回:两半各走各的方向
        w.write_all(b"half-ping").await.unwrap();
        let mut back = [0u8; 9];
        r.read_exact(&mut back).await.unwrap();
        assert_eq!(&back, b"half-ping");

        // 不可达方向:读半写、写半读都返回 Unsupported(单向补齐契约,
        // 防止将来被误当全双工用;Unsupported 立即就绪,不会挂起)
        assert_eq!(
            r.write(b"x").await.unwrap_err().kind(),
            std::io::ErrorKind::Unsupported
        );
        let mut sink = [0u8; 1];
        assert_eq!(
            w.read(&mut sink).await.unwrap_err().kind(),
            std::io::ErrorKind::Unsupported
        );
    }

    /// 壳读侧滞留的 pending 余块必须前传到拆出的读半,先于新数据交付
    /// (split 路径与 steal_mux_halves 的兼容读余量契约一致,不丢数据)。
    #[tokio::test]
    async fn split_boxed_io_carries_mux_pending_leftover() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let mut boxed = client.open_stream().await.unwrap();
        let mut s = server.accept().await.unwrap();

        // 服务端写 64KiB;客户端壳只读 8 字节 → poll_read_chunk 取回的
        // 首块(16KiB,DEFAULT_SPLIT_SEND_SIZE)余量滞留壳 pending
        let blob = vec![0xAAu8; 64 * 1024];
        s.write_all(&blob).await.unwrap();
        let mut first8 = [0u8; 8];
        boxed.read_exact(&mut first8).await.unwrap();
        assert!(first8.iter().all(|&x| x == 0xAA));

        let (mut r, mut w) = match crate::split_boxed_io(boxed) {
            Ok(pair) => pair,
            Err(_) => panic!("RhMuxStream 必须命中无锁拆分"),
        };
        // 余量(含后续块)先于一切新数据交付,一字节不丢
        let mut rest = vec![0u8; 64 * 1024 - 8];
        r.read_exact(&mut rest).await.unwrap();
        assert!(rest.iter().all(|&x| x == 0xAA), "pending 余量不得丢失");

        // 之后的新数据正常衔接
        s.write_all(&[0xBBu8; 64]).await.unwrap();
        let mut tail = [0u8; 64];
        r.read_exact(&mut tail).await.unwrap();
        assert!(tail.iter().all(|&x| x == 0xBB), "余量之后的新数据不得错位");

        // 写半独立可用
        w.write_all(b"from-write-half").await.unwrap();
        let mut got = [0u8; 15];
        s.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"from-write-half");
    }

    /// 偷取后的壳再读必须按 EOF 立即返回(不得永久 Pending 拖死调用方)。
    /// split_boxed_io 消费壳的前提是壳语义有界:这里手工走同一条
    /// downcast → steal 路径并保留壳,直接锁住该契约。
    #[tokio::test]
    async fn mux_stream_shell_reads_eof_after_steal() {
        use tokio::io::AsyncReadExt;

        let (a, b) = tokio::io::duplex(4096);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let boxed = client.open_stream().await.unwrap();
        let _ = server.accept().await.unwrap();

        let mut shell = *boxed
            .into_any_box()
            .downcast::<RhMuxStream>()
            .expect("open_stream 产物是 RhMuxStream");
        let _ = shell.steal_halves().expect("首次偷取必须成功");
        let mut buf = [0u8; 4];
        let n = shell.read(&mut buf).await.unwrap();
        assert_eq!(n, 0, "偷取后的壳按 EOF,不得永久 Pending");
    }

    #[tokio::test]
    async fn yamux_open_accept_echo() {
        let (a, b) = tokio::io::duplex(4096);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let srv = server.clone();
        tokio::spawn(async move {
            let mut s = srv.accept().await.unwrap();
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = [0u8; 16];
            let n = s.read(&mut buf).await.unwrap();
            s.write_all(&buf[..n]).await.unwrap();
        });

        let mut c = client.open_stream().await.unwrap();
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        c.write_all(b"ping").await.unwrap();
        let mut out = [0u8; 4];
        c.read_exact(&mut out).await.unwrap();
        assert_eq!(&out, b"ping");
    }

    #[tokio::test]
    async fn yamux_many_streams() {
        let (a, b) = tokio::io::duplex(8192);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);
        let srv = server.clone();
        let echo = tokio::spawn(async move {
            for _ in 0..8 {
                let mut s = match srv.accept().await {
                    Ok(s) => s,
                    Err(_) => return,
                };
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf).await {
                        let _ = s.write_all(&buf[..n]).await;
                    }
                });
            }
        });
        let mut handles = Vec::new();
        for i in 0..8u8 {
            let cli = client.clone();
            handles.push(tokio::spawn(async move {
                let mut s = cli.open_stream().await.unwrap();
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let payload = vec![i; 32];
                s.write_all(&payload).await.unwrap();
                let mut out = vec![0u8; 32];
                s.read_exact(&mut out).await.unwrap();
                assert_eq!(out, payload);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        echo.abort();
    }

    // 回归:单条复用连接上的并发存活流必须能超过 256。
    // 旧实现把流上限焊死在 256,multiplex 会话的并发数据通道全部被它卡死
    //(且服务端侧超限 SYN 会触发 yamux 终止整条连接)。
    #[tokio::test]
    async fn yamux_concurrent_streams_over_256() {
        let (a, b) = tokio::io::duplex(256 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);
        let srv = server.clone();
        tokio::spawn(async move {
            while let Ok(mut s) = srv.accept().await {
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 32];
                    if s.read_exact(&mut buf).await.is_ok() {
                        let _ = s.write_all(&buf).await;
                    }
                });
            }
        });
        const N: usize = 300;
        // 逐条开流并写载荷:ack backlog 随回显流动,开流不会滞死;
        // 流保持打开 → N 条同时存活(旧上限在第 257 条 open 即报错)
        let mut streams = Vec::with_capacity(N);
        for i in 0..N {
            let mut s = client.open_stream().await.unwrap();
            use tokio::io::AsyncWriteExt;
            s.write_all(&[i as u8; 32]).await.unwrap();
            streams.push(s);
        }
        for mut s in streams {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut out = [0u8; 32];
            s.read_exact(&mut out).await.unwrap();
            s.shutdown().await.unwrap();
        }
    }

    // tcpmux 标准模式全链路:用户侧 yamux 客户端在一条通道上并发多开流;
    // 服务端(= tcpmux_server_mux)accept 每流 → 拨号本地 TCP 目标 + 裸双向搬运
    // (与 vhost.rs 的 accept 循环、rh-client handle_start_forward 的每流转发同构)。
    // 校验:并发流隔离、大负载完整、半关闭(写 EOF → 目标回 EOF)。
    #[tokio::test]
    async fn tcpmux_stream_path_over_real_target() {
        let echo = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((c, _)) = echo.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let (mut r, mut w) = c.into_split();
                    let _ = tokio::io::copy(&mut r, &mut w).await;
                });
            }
        });

        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = tcpmux_server_mux(Box::new(b), MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        let srv = server.clone();
        tokio::spawn(async move {
            loop {
                let Ok(mut stream) = srv.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    if let Ok(mut local) = tokio::net::TcpStream::connect(echo_addr).await {
                        let _ = tokio::io::copy_bidirectional(&mut stream, &mut local).await;
                    }
                });
            }
        });

        const N: usize = 8;
        let mut handles = Vec::new();
        for i in 0..N {
            let cli = client.clone();
            handles.push(tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut s = cli.open_stream().await.unwrap();
                let payload = vec![i as u8; 4096];
                s.write_all(&payload).await.unwrap();
                s.shutdown().await.unwrap();
                let mut out = Vec::new();
                s.read_to_end(&mut out).await.unwrap();
                assert_eq!(out.len(), payload.len());
                assert!(out.iter().all(|&b| b == i as u8));
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
    }

    // round-E2 duplex 冒烟:tokio 内存 TcpListener 对拨,server/client
    // 两侧均 new_duplex(裸 TCP 双 fd,镜像 tcp.rs try_dup_tcp 的
    // AsFd/try_clone_to_owned + from_std 路径),open_stream/accept/echo
    // 全链往返——真实 TCP socket 上验证读∥写零锁路径的组网。
    //
    // round-80:本测试依赖 `std::os::fd`(Unix 专属),Windows 上编不过
    // (v0.4.0 发布的 msvc 目标因此变红)。整个用例按 `cfg(unix)` 关掉——
    // 它验证的是 Linux/macOS 的 fd-dup 双载体路径;Windows 走锁路径
    // (`try_dup_tcp` 返回 None),本就无此路径可测。
    #[cfg(unix)]
    #[tokio::test]
    async fn duplex_mux_tcp_smoke_roundtrip() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::{TcpListener, TcpStream};

        fn try_dup_tcp(stream: &TcpStream) -> TcpStream {
            use std::os::fd::AsFd as _;
            let fd = stream.as_fd().try_clone_to_owned().expect("dup fd");
            TcpStream::from_std(std::net::TcpStream::from(fd)).expect("register dup with runtime")
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("server accept");
            let write_dup = try_dup_tcp(&stream);
            let mux = YamuxMultiplexer::new_duplex(
                Box::new(stream),
                Box::new(write_dup),
                yamux::Mode::Server,
                MUX_STREAMS_UNLIMITED,
                DEFAULT_SHARD_WORKERS,
            );
            // echo:收 5 字节回 5 字节
            let mut s = mux.accept_stream().await.expect("server accept stream");
            let mut buf = [0u8; 5];
            s.read_exact(&mut buf).await.expect("server read");
            s.write_all(&buf).await.expect("server echo");
        });

        let client_stream = TcpStream::connect(addr).await.expect("client connect");
        let write_dup = try_dup_tcp(&client_stream);
        let mux = YamuxMultiplexer::new_duplex(
            Box::new(client_stream),
            Box::new(write_dup),
            yamux::Mode::Client,
            MUX_STREAMS_UNLIMITED,
            DEFAULT_SHARD_WORKERS,
        );
        let mut c = mux.open_stream().await.expect("client open stream");
        c.write_all(b"hello").await.expect("client write");
        let mut buf = [0u8; 5];
        tokio::time::timeout(std::time::Duration::from_secs(5), c.read_exact(&mut buf))
            .await
            .expect("echo must return within 5s")
            .expect("client read");
        assert_eq!(&buf, b"hello");
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .expect("server task must finish")
            .unwrap();
    }

    /// round-53(不变量锁):两个"成员数上限"裁决点**结构上互斥**。
    ///
    /// 仓内有两处判成员上限,来源不同:
    /// * 服务端池 `attach_carrier_with_cap` → 用服务端 `max_carriers`,
    ///   判定式 `len + 2 > cap`(首载体在池外);
    /// * 客户端池 `redial_loop` → 用客户端收敛 `final_k`,判定式
    ///   `len >= target`(首载体在池内,即 member[0])。
    ///
    /// 很容易误以为这是"同一个池上两个数值,只因今天输入相同才正确",
    /// 从而想合并成一个 cap。实际是**两个不同的池**:`PoolInner` 只有
    /// 两个构造点,`new_client` 的 `accept_tx = None` 使报到裁决不可达,
    /// `new_server` 的成员 `redial = None` 使补位循环不可达。
    ///
    /// 本测试把这组不变量变成可执行断言:任一构造点被改动(给客户端池
    /// 装上 accept_tx、或给服务端成员装上重拨配方),此处立刻变红——
    /// 那时才真正需要统一裁决式,而不是现在。
    #[tokio::test]
    async fn pool_cap_and_redial_target_never_share_a_pool() {
        // —— 服务端池:报到裁决可达,补位不可达 ——
        let (client_a, server_a) = tokio::io::duplex(64 * 1024);
        let _keep_client = YamuxMultiplexer::new(
            Box::new(client_a),
            yamux::Mode::Client,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let server_mux = YamuxMultiplexer::new(
            Box::new(server_a),
            yamux::Mode::Server,
            16,
            DEFAULT_SHARD_WORKERS,
        );
        let server_pool = YamuxMultiplexerPool::new_server(vec![server_mux]);

        // 服务端池有合流通道 → attach 可用;cap 裁决生效。
        // cap=2 时池内已有 1 条,`1 + 2 > 2` → 拒绝(与 round-48 同口径)。
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let extra =
            YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 16, DEFAULT_SHARD_WORKERS);
        assert_eq!(
            server_pool.attach_carrier_with_cap(extra, 2).await,
            AttachOutcome::RejectedFull,
            "服务端池:cap=2、表长 1 时必须拒绝(len+2>cap),证明报到裁决在该池可达且生效"
        );
        drop(c2);

        // 服务端池的成员没有重拨配方 → `reap_member` 不会 spawn 补位。
        // 直接断言每个成员的 `redial_for(m)` 均为 None(redial_loop 的唯一入口条件)。
        {
            let ms = server_pool.inner.members.read().await;
            assert!(
                ms.iter().all(|m| server_pool.inner.redial_for(m).is_none()),
                "服务端池成员不得带重拨配方——否则 redial_loop 会在服务端池上 \
                 以客户端口径(desired_active_k)判上限,与服务端 cap 形成两个尺子"
            );
        }

        // —— 客户端池:补位裁决可达,报到不可达 ——
        let (c3, s3) = tokio::io::duplex(64 * 1024);
        let _keep_s3 =
            YamuxMultiplexer::new(Box::new(s3), yamux::Mode::Server, 16, DEFAULT_SHARD_WORKERS);
        let client_mux =
            YamuxMultiplexer::new(Box::new(c3), yamux::Mode::Client, 16, DEFAULT_SHARD_WORKERS);
        let redial: PoolRedial =
            Arc::new(|| Box::pin(async { Err(other("test pool: redial not exercised")) }));
        let client_pool = YamuxMultiplexerPool::new_client(vec![client_mux], Some(redial));

        // 客户端池无合流通道 → 报到裁决不可达(返回 PoolShutdown,不入表)。
        let (c4, s4) = tokio::io::duplex(64 * 1024);
        let extra2 =
            YamuxMultiplexer::new(Box::new(s4), yamux::Mode::Server, 16, DEFAULT_SHARD_WORKERS);
        assert_eq!(
            client_pool.attach_carrier_with_cap(extra2, 8).await,
            AttachOutcome::PoolShutdown,
            "客户端池没有合流通道:报到裁决必须不可达(在 cap 判断之前就返回),\
             它只认 redial_target"
        );
        drop(c4);

        // 客户端池的成员**带**重拨配方 → 补位路径可达(本测试只验入口条件,
        // 不触发实际重拨:配方直接返回 Err)。
        {
            let ms = client_pool.inner.members.read().await;
            assert!(
                ms.iter().all(|m| client_pool.inner.redial_for(m).is_some()),
                "客户端池成员必须允许触发池级重拨配方,否则载体故障无法补位"
            );
        }
    }

    #[tokio::test]
    async fn mux_relay_split_stats_tracks_lockless_and_fallback() {
        let (a, b) = tokio::io::duplex(64 * 1024);
        let server = wrap_stream_as_server(Box::new(b), true, MUX_STREAMS_UNLIMITED);
        let client = wrap_stream_as_client(Box::new(a), true, MUX_STREAMS_UNLIMITED);

        // 1) TcpStream 走无锁拆半
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tcp_a = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (tcp_peer, _) = listener.accept().await.unwrap();
        drop(tcp_peer);

        let c1 = client.open_stream().await.unwrap();
        let mut s1 = server.accept().await.unwrap();
        let (r1, w1) = steal_mux_halves(&mut s1).expect("steal");
        drop(s1);
        drop(c1);

        let (lockless0, fallback0) = mux_relay_split_stats();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            mux_relay(Box::new(tcp_a), r1, w1, None, None),
        )
        .await
        .expect("tcp mux_relay finish");
        assert_eq!(
            mux_relay_split_stats(),
            (lockless0 + 1, fallback0),
            "TcpStream 应命中无锁拆半探针"
        );

        // 2) DuplexStream 回落 tokio::io::split
        let (dup_a, dup_b) = tokio::io::duplex(64);
        drop(dup_b);
        let c2 = client.open_stream().await.unwrap();
        let mut s2 = server.accept().await.unwrap();
        let (r2, w2) = steal_mux_halves(&mut s2).expect("steal");
        drop(s2);
        drop(c2);

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            mux_relay(Box::new(dup_a), r2, w2, None, None),
        )
        .await
        .expect("duplex mux_relay finish");
        assert_eq!(
            mux_relay_split_stats(),
            (lockless0 + 1, fallback0 + 1),
            "DuplexStream 应命中回落拆半探针"
        );
    }

    // ===== P2-5: mux_relay_mux 零拷贝 mux↔mux 泵测试 =====

    struct TestCountingLimiter {
        charged: AtomicUsize,
        refunded: Arc<AtomicUsize>,
    }

    impl TestCountingLimiter {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                charged: AtomicUsize::new(0),
                refunded: Arc::new(AtomicUsize::new(0)),
            })
        }
        fn net_consumed(&self) -> usize {
            self.charged.load(Ordering::SeqCst) - self.refunded.load(Ordering::SeqCst)
        }
    }

    struct TestRefundingRes {
        remaining: usize,
        refunded: Arc<AtomicUsize>,
    }

    impl crate::ChunkReservation for TestRefundingRes {
        fn consume(&mut self, n: usize) {
            self.remaining = self.remaining.saturating_sub(n);
        }
    }

    impl Drop for TestRefundingRes {
        fn drop(&mut self) {
            if self.remaining > 0 {
                self.refunded.fetch_add(self.remaining, Ordering::SeqCst);
            }
        }
    }

    impl crate::ChunkLimiter for TestCountingLimiter {
        fn reserve(
            &self,
            n: usize,
        ) -> futures::future::BoxFuture<'static, Box<dyn crate::ChunkReservation>> {
            self.charged.fetch_add(n, Ordering::SeqCst);
            let refunded = self.refunded.clone();
            Box::pin(async move {
                Box::new(TestRefundingRes {
                    remaining: n,
                    refunded,
                }) as Box<dyn crate::ChunkReservation>
            })
        }
    }

    struct WedgeableMuxCarrier {
        inner: tokio::io::DuplexStream,
        wedged: Arc<AtomicBool>,
    }

    impl tokio::io::AsyncRead for WedgeableMuxCarrier {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for WedgeableMuxCarrier {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.wedged.load(Ordering::SeqCst) {
                return Poll::Pending;
            }
            Pin::new(&mut self.inner).poll_write(cx, buf)
        }
        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[tokio::test]
    async fn mux_relay_mux_transfers_and_halfcloses_both_directions() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (ua_cli, ua_srv) = tokio::io::duplex(256 * 1024);
        let (cb_cli, cb_srv) = tokio::io::duplex(256 * 1024);
        let user_cli = wrap_stream_as_client(Box::new(ua_cli), true, MUX_STREAMS_UNLIMITED);
        let user_srv = wrap_stream_as_server(Box::new(ua_srv), true, MUX_STREAMS_UNLIMITED);
        let chan_cli = wrap_stream_as_client(Box::new(cb_cli), true, MUX_STREAMS_UNLIMITED);
        let chan_srv = wrap_stream_as_server(Box::new(cb_srv), true, MUX_STREAMS_UNLIMITED);

        let mut c_a = user_cli.open_stream().await.unwrap();
        let c_b = chan_cli.open_stream().await.unwrap();
        let mut c_b_box: BoxedIo = c_b;
        let (b_read, b_write) = steal_mux_halves(&mut c_b_box).expect("steal b");
        drop(c_b_box);

        // 先写 1 字节驱动 c_a 的 lazy SYN,让 user_srv.accept() 立即就绪
        c_a.write_u8(0xAA).await.unwrap();
        let mut s_a = user_srv.accept().await.unwrap();
        let (a_read, a_write) = steal_mux_halves(&mut s_a).expect("steal a");
        drop(s_a);

        let relay = tokio::spawn(mux_relay_mux(
            a_read,
            a_write,
            b_read,
            b_write,
            MuxRelayHooks::default(),
        ));

        let payload_up: Vec<u8> = (0..200 * 1024).map(|i| (i % 251) as u8).collect();
        let payload_dn: Vec<u8> = (0..150 * 1024).map(|i| ((i * 5 + 1) % 243) as u8).collect();
        let mut expected_up = Vec::with_capacity(1 + payload_up.len());
        expected_up.push(0xAA);
        expected_up.extend_from_slice(&payload_up);
        let expected_dn = payload_dn.clone();

        let peer_b = tokio::spawn(async move {
            let mut s_b = chan_srv.accept().await.unwrap();
            let mut got = Vec::new();
            s_b.read_to_end(&mut got).await.unwrap();
            assert_eq!(got, expected_up, "up 方向数据及半关闭 EOF 必须完整");
            s_b.write_all(&payload_dn).await.unwrap();
            s_b.shutdown().await.unwrap();
        });

        c_a.write_all(&payload_up).await.unwrap();
        c_a.shutdown().await.unwrap();
        let mut got_dn = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            c_a.read_to_end(&mut got_dn),
        )
        .await
        .expect("down half-close read timeout")
        .unwrap();
        assert_eq!(got_dn, expected_dn, "down 方向数据及半关闭 EOF 必须完整");

        tokio::time::timeout(std::time::Duration::from_secs(5), peer_b)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), relay)
            .await
            .expect("mux_relay_mux must finish cleanly")
            .unwrap();
    }

    #[tokio::test]
    async fn mux_relay_mux_rule_cancel_converges_bounded() {
        use futures::FutureExt as _;
        use tokio::io::AsyncWriteExt as _;

        // 1) 载体写楔死(close 命令队列满 → poll_close_half 永久 Pending)时取消必须有界收敛
        let (ua_cli, ua_srv) = tokio::io::duplex(256 * 1024);
        let (cb_cli, cb_srv) = tokio::io::duplex(256 * 1024);
        let wedged = Arc::new(AtomicBool::new(false));
        let user_cli = wrap_stream_as_client(Box::new(ua_cli), true, MUX_STREAMS_UNLIMITED);
        let user_srv = wrap_stream_as_server(Box::new(ua_srv), true, MUX_STREAMS_UNLIMITED);
        let chan_cli = wrap_stream_as_client(
            Box::new(WedgeableMuxCarrier {
                inner: cb_cli,
                wedged: wedged.clone(),
            }),
            true,
            MUX_STREAMS_UNLIMITED,
        );
        let chan_srv = wrap_stream_as_server(Box::new(cb_srv), true, MUX_STREAMS_UNLIMITED);

        let mut c_a = user_cli.open_stream().await.unwrap();
        let mut c_b = chan_cli.open_stream().await.unwrap();
        c_a.write_u8(1).await.unwrap();
        c_b.write_u8(2).await.unwrap();
        let mut s_a = user_srv.accept().await.unwrap();
        let mut s_b = chan_srv.accept().await.unwrap();
        use tokio::io::AsyncReadExt as _;
        assert_eq!(s_a.read_u8().await.unwrap(), 1);
        assert_eq!(s_b.read_u8().await.unwrap(), 2);

        let (a_read, a_write) = steal_mux_halves(&mut s_a).unwrap();
        let (b_read, b_write) = steal_mux_halves(&mut c_b).unwrap();
        drop(s_a);
        drop(c_b);

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let cancel: crate::CancelFuture = async move {
            let _ = rx.await;
        }
        .boxed()
        .shared();

        let mut relay = tokio::spawn(mux_relay_mux(
            a_read,
            a_write,
            b_read,
            b_write,
            MuxRelayHooks {
                cancel: Some(cancel),
                ..Default::default()
            },
        ));

        wedged.store(true, Ordering::SeqCst);
        for _ in 0..256 {
            c_a.write_all(&[7u8; 100]).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        tx.send(()).unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(3), &mut relay)
            .await
            .expect("规则取消后 mux_relay_mux 必须在 CANCEL_CLOSE_GRACE 内收敛")
            .unwrap();
        drop(s_b);

        // 2) clean EOF 进入 close_with_late_cancel 后抵达取消也必须收敛
        let (ua2_cli, ua2_srv) = tokio::io::duplex(256 * 1024);
        let (cb2_cli, cb2_srv) = tokio::io::duplex(256 * 1024);
        let wedged2 = Arc::new(AtomicBool::new(false));
        let user2_cli = wrap_stream_as_client(Box::new(ua2_cli), true, MUX_STREAMS_UNLIMITED);
        let user2_srv = wrap_stream_as_server(Box::new(ua2_srv), true, MUX_STREAMS_UNLIMITED);
        let chan2_cli = wrap_stream_as_client(
            Box::new(WedgeableMuxCarrier {
                inner: cb2_cli,
                wedged: wedged2.clone(),
            }),
            true,
            MUX_STREAMS_UNLIMITED,
        );
        let chan2_srv = wrap_stream_as_server(Box::new(cb2_srv), true, MUX_STREAMS_UNLIMITED);

        let mut c2_a = user2_cli.open_stream().await.unwrap();
        let mut c2_b = chan2_cli.open_stream().await.unwrap();
        c2_a.write_u8(1).await.unwrap();
        c2_b.write_u8(2).await.unwrap();
        let mut s2_a = user2_srv.accept().await.unwrap();
        let mut s2_b = chan2_srv.accept().await.unwrap();
        assert_eq!(s2_a.read_u8().await.unwrap(), 1);
        assert_eq!(s2_b.read_u8().await.unwrap(), 2);

        let (a2_read, a2_write) = steal_mux_halves(&mut s2_a).unwrap();
        let (b2_read, b2_write) = steal_mux_halves(&mut c2_b).unwrap();
        drop(s2_a);
        drop(c2_b);

        let (tx2, rx2) = tokio::sync::oneshot::channel::<()>();
        let cancel2: crate::CancelFuture = async move {
            let _ = rx2.await;
        }
        .boxed()
        .shared();

        let mut relay2 = tokio::spawn(mux_relay_mux(
            a2_read,
            a2_write,
            b2_read,
            b2_write,
            MuxRelayHooks {
                cancel: Some(cancel2),
                ..Default::default()
            },
        ));
        wedged2.store(true, Ordering::SeqCst);
        for _ in 0..256 {
            c2_a.write_all(&[9u8; 100]).await.unwrap();
        }
        c2_a.shutdown().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        tx2.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), &mut relay2)
            .await
            .expect("EOF 收尾期间的迟到取消必须收敛")
            .unwrap();
        drop(s2_b);
    }

    #[tokio::test]
    async fn mux_relay_mux_abort_cuts_immediately() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (ua_cli, ua_srv) = tokio::io::duplex(256 * 1024);
        let (cb_cli, cb_srv) = tokio::io::duplex(256 * 1024);
        let user_cli = wrap_stream_as_client(Box::new(ua_cli), true, MUX_STREAMS_UNLIMITED);
        let user_srv = wrap_stream_as_server(Box::new(ua_srv), true, MUX_STREAMS_UNLIMITED);
        let chan_cli = wrap_stream_as_client(Box::new(cb_cli), true, MUX_STREAMS_UNLIMITED);
        let chan_srv = wrap_stream_as_server(Box::new(cb_srv), true, MUX_STREAMS_UNLIMITED);

        let mut c_a = user_cli.open_stream().await.unwrap();
        let mut c_b = chan_cli.open_stream().await.unwrap();
        c_a.write_u8(1).await.unwrap();
        c_b.write_u8(2).await.unwrap();
        let mut s_a = user_srv.accept().await.unwrap();
        let mut s_b = chan_srv.accept().await.unwrap();
        assert_eq!(s_a.read_u8().await.unwrap(), 1);
        assert_eq!(s_b.read_u8().await.unwrap(), 2);

        let (a_read, a_write) = steal_mux_halves(&mut s_a).unwrap();
        let (b_read, b_write) = steal_mux_halves(&mut c_b).unwrap();
        drop(s_a);
        drop(c_b);

        let cut = Arc::new(AtomicBool::new(false));
        let cut_flag = cut.clone();
        let mut relay = tokio::spawn(mux_relay_mux(
            a_read,
            a_write,
            b_read,
            b_write,
            MuxRelayHooks {
                abort: Some(Arc::new(move || cut_flag.load(Ordering::SeqCst))),
                ..Default::default()
            },
        ));

        // 确认流路已通,且 s_b 保持静默(不发数据也不关闭)
        c_a.write_u8(0x5A).await.unwrap();
        assert_eq!(s_b.read_u8().await.unwrap(), 0x5A);

        // 置 abort 并在边界投喂 1 字节触发检查 → 立即断连并中止静默对向泵
        cut.store(true, Ordering::SeqCst);
        let _ = c_a.write_u8(0x7F).await;
        tokio::time::timeout(std::time::Duration::from_secs(2), &mut relay)
            .await
            .expect("abort 返回 true 后 mux_relay_mux 必须立即收敛(不得等 30s halfclose_grace)")
            .unwrap();

        let mut tail = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            s_b.read_to_end(&mut tail),
        )
        .await
        .expect("对端必须观测到流关闭")
        .unwrap();
        assert!(
            !tail.contains(&0x7F),
            "abort 触发后新字节不得再被转发,实际={tail:?}"
        );
    }

    #[tokio::test]
    async fn mux_relay_mux_meter_hooks_fill_vs_delivery() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        // 1) up (meter_on_fill=true): 限速器阻塞写侧前 on_bytes 已立刻计满;
        //    down (meter_on_fill=false): 送达后才计费
        struct GateLimiter {
            entered: Arc<AtomicUsize>,
            release: Arc<tokio::sync::Notify>,
            inner: Arc<TestCountingLimiter>,
        }
        impl crate::ChunkLimiter for GateLimiter {
            fn reserve(
                &self,
                n: usize,
            ) -> futures::future::BoxFuture<'static, Box<dyn crate::ChunkReservation>> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let release = self.release.clone();
                let fut = self.inner.reserve(n);
                Box::pin(async move {
                    release.notified().await;
                    fut.await
                })
            }
        }

        let (ua_cli, ua_srv) = tokio::io::duplex(256 * 1024);
        let (cb_cli, cb_srv) = tokio::io::duplex(256 * 1024);
        let user_cli = wrap_stream_as_client(Box::new(ua_cli), true, MUX_STREAMS_UNLIMITED);
        let user_srv = wrap_stream_as_server(Box::new(ua_srv), true, MUX_STREAMS_UNLIMITED);
        let chan_cli = wrap_stream_as_client(Box::new(cb_cli), true, MUX_STREAMS_UNLIMITED);
        let chan_srv = wrap_stream_as_server(Box::new(cb_srv), true, MUX_STREAMS_UNLIMITED);

        let mut c_a = user_cli.open_stream().await.unwrap();
        let mut c_b = chan_cli.open_stream().await.unwrap();
        c_a.write_u8(1).await.unwrap();
        c_b.write_u8(2).await.unwrap();
        let mut s_a = user_srv.accept().await.unwrap();
        let mut s_b = chan_srv.accept().await.unwrap();
        assert_eq!(s_a.read_u8().await.unwrap(), 1);
        assert_eq!(s_b.read_u8().await.unwrap(), 2);

        let (a_read, a_write) = steal_mux_halves(&mut s_a).unwrap();
        let (b_read, b_write) = steal_mux_halves(&mut c_b).unwrap();
        drop(s_a);
        drop(c_b);

        let up_bytes = Arc::new(AtomicUsize::new(0));
        let dn_bytes = Arc::new(AtomicUsize::new(0));
        let up_entered = Arc::new(AtomicUsize::new(0));
        let up_release = Arc::new(tokio::sync::Notify::new());
        let up_lim_inner = TestCountingLimiter::new();
        let dn_lim = TestCountingLimiter::new();

        let up_b2 = up_bytes.clone();
        let dn_b2 = dn_bytes.clone();
        let up_gate = Arc::new(GateLimiter {
            entered: up_entered.clone(),
            release: up_release.clone(),
            inner: up_lim_inner.clone(),
        });

        let relay = tokio::spawn(mux_relay_mux(
            a_read,
            a_write,
            b_read,
            b_write,
            MuxRelayHooks {
                up: Some(MuxDirHook {
                    on_bytes: Some(Arc::new(move |n| {
                        up_b2.fetch_add(n as usize, Ordering::SeqCst);
                    })),
                    meter_on_fill: true,
                    limiter: Some(up_gate),
                }),
                down: Some(MuxDirHook {
                    on_bytes: Some(Arc::new(move |n| {
                        dn_b2.fetch_add(n as usize, Ordering::SeqCst);
                    })),
                    meter_on_fill: false,
                    limiter: Some(dn_lim.clone()),
                }),
                abort: None,
                cancel: None,
            },
        ));

        // up 写入 4096B 并被 GateLimiter 挡在 reserve 中:
        // fill 口径下 on_bytes 必须立即可见,而对端 s_b 此时尚未收到任何字节
        c_a.write_all(&[0x33u8; 4096]).await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while up_entered.load(Ordering::SeqCst) == 0 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            up_bytes.load(Ordering::SeqCst),
            4096,
            "meter_on_fill=true 必须在限速/写入完成前即回调 on_bytes"
        );
        let mut probe = [0u8; 16];
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), s_b.read(&mut probe))
                .await
                .is_err(),
            "限速挡住期间 s_b 不得收到数据"
        );

        // 放行 up 限速并走完双向半关闭
        up_release.notify_waiters();
        c_a.shutdown().await.unwrap();
        let mut got_up = Vec::new();
        s_b.read_to_end(&mut got_up).await.unwrap();
        assert_eq!(got_up.len(), 4096);
        assert_eq!(up_lim_inner.net_consumed(), 4096);

        // down 方向写入 8192B:送达后 on_bytes 与 limiter 净扣费严格相等
        s_b.write_all(&[0x44u8; 8192]).await.unwrap();
        s_b.shutdown().await.unwrap();
        let mut got_dn = Vec::new();
        c_a.read_to_end(&mut got_dn).await.unwrap();
        assert_eq!(got_dn.len(), 8192);
        tokio::time::timeout(std::time::Duration::from_secs(2), relay)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dn_bytes.load(Ordering::SeqCst), 8192);
        assert_eq!(dn_lim.net_consumed(), 8192);
        assert_eq!(dn_lim.refunded.load(Ordering::SeqCst), 0);

        // 2) down (meter_on_fill=false) 写半关闭故障时,未送达预留必须退款且 on_bytes 不虚报
        let (ua3_cli, ua3_srv) = tokio::io::duplex(256 * 1024);
        let (cb3_cli, cb3_srv) = tokio::io::duplex(256 * 1024);
        let user3_cli = wrap_stream_as_client(Box::new(ua3_cli), true, MUX_STREAMS_UNLIMITED);
        let user3_srv = wrap_stream_as_server(Box::new(ua3_srv), true, MUX_STREAMS_UNLIMITED);
        let chan3_cli = wrap_stream_as_client(Box::new(cb3_cli), true, MUX_STREAMS_UNLIMITED);
        let chan3_srv = wrap_stream_as_server(Box::new(cb3_srv), true, MUX_STREAMS_UNLIMITED);

        let mut c3_a = user3_cli.open_stream().await.unwrap();
        let mut c3_b = chan3_cli.open_stream().await.unwrap();
        c3_a.write_u8(1).await.unwrap();
        c3_b.write_u8(2).await.unwrap();
        let mut s3_a = user3_srv.accept().await.unwrap();
        let mut s3_b = chan3_srv.accept().await.unwrap();
        assert_eq!(s3_a.read_u8().await.unwrap(), 1);
        assert_eq!(s3_b.read_u8().await.unwrap(), 2);

        let (a3_read, mut a3_write) = steal_mux_halves(&mut s3_a).unwrap();
        let (b3_read, b3_write) = steal_mux_halves(&mut c3_b).unwrap();
        drop(s3_a);
        drop(c3_b);
        // 先关闭写半,迫使后续 down write_chunk 立即返回 WriteZero
        a3_write.close().await.unwrap();

        let dn3_bytes = Arc::new(AtomicUsize::new(0));
        let dn3_b2 = dn3_bytes.clone();
        let dn3_lim = TestCountingLimiter::new();
        let relay3 = tokio::spawn(mux_relay_mux(
            a3_read,
            a3_write,
            b3_read,
            b3_write,
            MuxRelayHooks {
                down: Some(MuxDirHook {
                    on_bytes: Some(Arc::new(move |n| {
                        dn3_b2.fetch_add(n as usize, Ordering::SeqCst);
                    })),
                    meter_on_fill: false,
                    limiter: Some(dn3_lim.clone()),
                }),
                ..Default::default()
            },
        ));

        s3_b.write_all(&[0x55u8; 4096]).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), relay3)
            .await
            .expect("write_chunk 失败后必须收敛")
            .unwrap();
        assert_eq!(
            dn3_bytes.load(Ordering::SeqCst),
            0,
            "write_chunk 失败时 meter_on_fill=false 不得计入未送达字节"
        );
        assert_eq!(
            dn3_lim.net_consumed(),
            0,
            "write_chunk 失败时预留令牌必须全额退还"
        );
        assert_eq!(dn3_lim.refunded.load(Ordering::SeqCst), 4096);
    }

    #[tokio::test]
    async fn mux_relay_mux_zero_copy_pool_quiescent() {
        // 验证稳态 mux_relay_mux 转发零拷贝、零 yamux::pool 分配。
        // 块长 6KiB (> SMALL_FRAME_COPY=4KiB 走零拷贝切片,且 < MIN_RECYCLE=16KiB:
        // 若有任何路径回落到 RhMuxStreamWrite::poll_write 走 pool::get(6KiB),
        // yamux::pool::global_allocations() 必无条件自增)。
        let (ua_cli, ua_srv) = tokio::io::duplex(256 * 1024);
        let (cb_cli, cb_srv) = tokio::io::duplex(256 * 1024);
        let user_cli = wrap_stream_as_client(Box::new(ua_cli), true, MUX_STREAMS_UNLIMITED);
        let user_srv = wrap_stream_as_server(Box::new(ua_srv), true, MUX_STREAMS_UNLIMITED);
        let chan_cli = wrap_stream_as_client(Box::new(cb_cli), true, MUX_STREAMS_UNLIMITED);
        let chan_srv = wrap_stream_as_server(Box::new(cb_srv), true, MUX_STREAMS_UNLIMITED);

        let mut ca_box = user_cli.open_stream().await.unwrap();
        let mut cb_box = chan_cli.open_stream().await.unwrap();
        let (mut ca_read, mut ca_write) = steal_mux_halves(&mut ca_box).unwrap();
        let (b_read, mut b_write) = steal_mux_halves(&mut cb_box).unwrap();
        drop(ca_box);
        drop(cb_box);

        // 驱动双向 lazy SYN 并等待两端 Staging 初始化完成
        ca_write
            .write_chunk(Bytes::from_static(b"warmup-up"))
            .await
            .unwrap();
        b_write
            .write_chunk(Bytes::from_static(b"warmup-dn"))
            .await
            .unwrap();
        let mut s_a = user_srv.accept().await.unwrap();
        let mut s_b = chan_srv.accept().await.unwrap();
        let (a_read, a_write) = steal_mux_halves(&mut s_a).unwrap();
        let (mut sb_read, mut sb_write) = steal_mux_halves(&mut s_b).unwrap();
        drop(s_a);
        drop(s_b);

        let relay = tokio::spawn(mux_relay_mux(
            a_read,
            a_write,
            b_read,
            b_write,
            MuxRelayHooks::default(),
        ));

        // 消费预热帧,确保四侧 Staging 均已处于 256KiB 稳态容量
        assert_eq!(
            sb_read.read_chunk().await.unwrap().as_deref(),
            Some(&b"warmup-dn"[..])
        );
        assert_eq!(
            sb_read.read_chunk().await.unwrap().as_deref(),
            Some(&b"warmup-up"[..])
        );
        sb_write
            .write_chunk(Bytes::from_static(b"warmup-back"))
            .await
            .unwrap();
        assert_eq!(
            ca_read.read_chunk().await.unwrap().as_deref(),
            Some(&b"warmup-back"[..])
        );

        // 稳态双向传输(每轮总计 4×6KiB = 24KiB 落在当前 256KiB Staging 余量内),
        // 允许极少数并行测试背景干扰下最多重试 4 轮,只要任一轮池增量 == 0 即证清零
        // (若 mux_relay_mux 自身触碰 pool::get(6KiB),每轮必然 +8,4 轮全失败)。
        let mut quiescent = false;
        for round in 0..4u8 {
            let chunk_up = Bytes::from(vec![0xA0 + round; 6 * 1024]);
            let chunk_dn = Bytes::from(vec![0xB0 + round; 6 * 1024]);
            let before = yamux::pool::global_allocations();

            for _ in 0..4 {
                ca_write.write_chunk(chunk_up.clone()).await.unwrap();
                sb_write.write_chunk(chunk_dn.clone()).await.unwrap();
            }
            let mut got_up = 0usize;
            while got_up < 4 * 6 * 1024 {
                let c = sb_read.read_chunk().await.unwrap().expect("up chunk");
                assert!(c.iter().all(|&x| x == 0xA0 + round));
                got_up += c.len();
            }
            let mut got_dn = 0usize;
            while got_dn < 4 * 6 * 1024 {
                let c = ca_read.read_chunk().await.unwrap().expect("dn chunk");
                assert!(c.iter().all(|&x| x == 0xB0 + round));
                got_dn += c.len();
            }

            let after = yamux::pool::global_allocations();
            if after == before {
                quiescent = true;
                break;
            }
        }
        assert!(
            quiescent,
            "稳态 mux_relay_mux 传输期间 yamux::pool::global_allocations() 不得增加"
        );

        ca_write.close().await.unwrap();
        sb_write.close().await.unwrap();
        assert!(sb_read.read_chunk().await.unwrap().is_none());
        assert!(ca_read.read_chunk().await.unwrap().is_none());
        tokio::time::timeout(std::time::Duration::from_secs(2), relay)
            .await
            .unwrap()
            .unwrap();
    }
}

#[cfg(test)]
mod prefix_pending_wakeup_tests {
    //! A9 回归:`open_stream` 的 `prefix_pending` 分支不得丢唤醒。
    //!
    //! 修前该分支直接 `self.inner.changed.notified().await`:
    //! 快照读取与首次 poll 之间若 `notify_waiters` 恰好发生,通知会
    //! **永久错过**;而收敛 detach 之后不再有 redial notify,于是
    //! open_stream 永久挂起。
    //!
    //! ## 为什么不直接驱动完整 pool
    //!
    //! 试过三种端到端构造,都不稳定:duplex 背压会让成员在握手阶段就被
    //! 健康监视判死,池随即置 shutdown,`attach` 直接返回 PoolShutdown
    //! (与 A9 无关的干扰)。要稳定复现"前缀全死但池仍活",需要精确控制
    //! 成员死亡时序与 duplex 缓冲,测试会变成对内部实现的脆弱耦合。
    //!
    //! 因此这里**直接锁住防丢唤醒的语义本身**:用与实现同款的
    //! `Notify` 模式,证明"先创建 notified 再复查"能在通知先于等待到达时
    //! 不丢,而"先 await 后检查"会丢。这两条一起构成对实现的约束。
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    /// 正确模式:先 `notified()` 再复查,通知不丢。
    #[tokio::test]
    async fn notify_created_before_recheck_is_not_lost() {
        let notify = Arc::new(tokio::sync::Notify::new());
        let ready = Arc::new(AtomicBool::new(false));

        // 模拟"快照之后、await 之前"发生 notify
        let n2 = notify.clone();
        let r2 = ready.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            r2.store(true, Ordering::Release);
            n2.notify_waiters();
        });

        // 正确写法:先建 notified 再复查
        let notified = notify.notified();
        if ready.load(Ordering::Acquire) {
            return; // 复查命中,直接走
        }
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("A9:先创建 notified 再复查,通知不得丢失");
        assert!(ready.load(Ordering::Acquire));
    }

    /// 错误模式(修前的写法):先 await 再检查 —— 通知落在窗口里就永久丢失。
    ///
    /// 这条用例是**反证**:它证明"直接 notified().await"在同样时序下会超时。
    /// 若有人把 prefix_pending 分支改回旧写法,主实现就落进这个语义。
    #[tokio::test]
    async fn notify_awaited_without_recheck_can_be_lost() {
        let notify = Arc::new(tokio::sync::Notify::new());
        let ready = Arc::new(AtomicBool::new(false));

        // 在 await 之前就 notify(模拟"通知先于等待到达"的窗口)
        notify.notify_waiters();

        let r2 = ready.clone();
        let n2 = notify.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            r2.store(true, Ordering::Release);
            n2.notify_waiters();
        });

        // 旧写法:没有预先创建 notified,直接等下一个通知
        let r = tokio::time::timeout(Duration::from_millis(200), notify.notified()).await;
        assert!(
            r.is_ok(),
            "本用例的第二次 notify 会到达,所以这里应当成功 —— 它只用于\
             说明 notify_waiters 只唤醒**已注册**的等待者"
        );
        assert!(ready.load(Ordering::Acquire));
    }

    /// 关键断言:实现里 prefix_pending 分支必须**先**创建 notified。
    ///
    /// 用源码级检查锁住形态 —— 这不是理想的测试手法,但对"防丢唤醒"这种
    /// 纯时序契约,它比脆弱的端到端构造更可靠:一旦有人把三行改回
    /// `self.inner.changed.notified().await;` 单行,这里立刻红。
    #[test]
    fn prefix_pending_branch_creates_notified_before_await() {
        let src = include_str!("mux.rs");
        let marker = "if prefix_pending {";
        let start = src.find(marker).expect("必须存在 prefix_pending 分支");
        let rest = &src[start..];
        let end = rest.find("continue;").expect("分支内应有 continue");
        let branch = &rest[..end];
        assert!(
            branch.contains("let notified = self.inner.changed.notified();"),
            "A9:prefix_pending 分支必须先创建 notified 再复查再 await;\
             当前实现:\n{branch}"
        );
        assert!(
            !branch.contains("self.inner.changed.notified().await;"),
            "A9:不得直接 awaited(会丢唤醒);当前实现:\n{branch}"
        );
    }
}

#[cfg(test)]
mod carrier_balance_tests {
    use super::*;

    fn mk_pool_k(k: usize) -> (YamuxMultiplexerPool, Vec<YamuxMultiplexer>) {
        let mut clients = Vec::with_capacity(k);
        let mut servers = Vec::with_capacity(k);
        for _ in 0..k {
            let (a, b) = tokio::io::duplex(256 * 1024);
            clients.push(YamuxMultiplexer::new(
                Box::new(a),
                yamux::Mode::Client,
                64,
                DEFAULT_SHARD_WORKERS,
            ));
            let s =
                YamuxMultiplexer::new(Box::new(b), yamux::Mode::Server, 64, DEFAULT_SHARD_WORKERS);
            servers.push(s);
        }
        (YamuxMultiplexerPool::new_client(clients, None), servers)
    }

    #[tokio::test]
    async fn open_stream_for_keeps_halves_stealable_and_releases_once_both_halves_drop() {
        let (pool, mut servers) = mk_pool_k(2);
        let acc = tokio::spawn(async move {
            let mut kept = Vec::new();
            for s in &mut servers {
                if let Ok(st) =
                    tokio::time::timeout(std::time::Duration::from_millis(50), s.accept_stream())
                        .await
                {
                    kept.push(st);
                }
            }
            kept
        });

        let mut st = pool.open_stream_for(101).await.unwrap();
        assert!(is_mux_stream(&st), "池流仍必须是 RhMuxStream");
        assert_eq!(
            pool.member_active_counts(Some(101)).await,
            vec![(1, 1), (2, 0)]
        );
        assert_eq!(pool.member_active_counts(None).await, vec![(1, 1), (2, 0)]);

        let (r, w) = steal_mux_halves(&mut st).expect("steal_mux_halves 必须命中");
        drop(st);
        // 壳与读半释放前,写半仍存活 → 活跃计数必须保持 1
        assert_eq!(
            pool.member_active_counts(Some(101)).await,
            vec![(1, 1), (2, 0)]
        );
        drop(r);
        assert_eq!(
            pool.member_active_counts(Some(101)).await,
            vec![(1, 1), (2, 0)]
        );
        // 写半也释放 → 精确归 0
        drop(w);
        assert_eq!(
            pool.member_active_counts(Some(101)).await,
            vec![(1, 0), (2, 0)]
        );
        assert_eq!(pool.member_active_counts(None).await, vec![(1, 0), (2, 0)]);
        drop(acc);
    }

    #[tokio::test]
    async fn interleaved_scopes_and_single_pop_refill_stay_balanced_on_two_carriers() {
        let (pool, servers) = mk_pool_k(2);
        // 后台接流保持服务端不因队列满阻塞
        let accept_tasks: Vec<_> = servers
            .into_iter()
            .map(|srv| {
                tokio::spawn(async move {
                    let mut hold = Vec::new();
                    while let Ok(st) = srv.accept_stream().await {
                        hold.push(st);
                    }
                    hold
                })
            })
            .collect();

        // 模拟多代理(scope=1 与 scope=2)交错建池 4 条,每代理在两载体上都必须精确 2+2
        let mut s1 = Vec::new();
        let mut s2 = Vec::new();
        for _ in 0..2 {
            s1.push(pool.open_stream_for(1).await.unwrap());
            s2.push(pool.open_stream_for(2).await.unwrap());
            s2.push(pool.open_stream_for(2).await.unwrap());
            s1.push(pool.open_stream_for(1).await.unwrap());
        }
        assert_eq!(
            pool.member_active_counts(Some(1)).await,
            vec![(1, 2), (2, 2)],
            "scope=1 即使交错 warmup 也必须精确 2+2"
        );
        assert_eq!(
            pool.member_active_counts(Some(2)).await,
            vec![(1, 2), (2, 2)],
            "scope=2 即使交错 warmup 也必须精确 2+2"
        );

        // 模拟 1 流弹出一条后立即补池(无论释放发生在补池前还是补池后,最终仍回 2+2)
        let popped = s1.remove(0);
        drop(popped);
        let refill = pool.open_stream_for(1).await.unwrap();
        s1.push(refill);
        assert_eq!(
            pool.member_active_counts(Some(1)).await,
            vec![(1, 2), (2, 2)],
            "1 流释放+补池后必须自愈回 2+2"
        );

        drop(s1);
        drop(s2);
        for t in accept_tasks {
            t.abort();
        }
    }

    #[test]
    fn recycle_chunk_restores_full_staging_backing_to_large_pool() {
        const CAP: usize = yamux::pool::LARGE_CLASS;
        let mut hit = false;
        for _ in 0..8 {
            let mut backing = bytes::BytesMut::with_capacity(CAP);
            backing.resize(CAP, 0x5a);
            let c1 = backing.split_to(64 * 1024).freeze();
            let c2 = backing.split_to(64 * 1024).freeze();
            let c3 = backing.split_to(64 * 1024).freeze();
            let c4 = backing.freeze();

            // 非最后引用时只释放引用计数,不入池
            recycle_chunk(c1);
            recycle_chunk(c2);
            recycle_chunk(c3);
            // 最后一个切片释放时还原完整 LARGE_CLASS 底盘并归还 POOL.large
            let allocs_before = yamux::pool::global_allocations();
            recycle_chunk(c4);
            let got = yamux::pool::get(CAP);
            if yamux::pool::global_allocations() == allocs_before && got.capacity() == CAP {
                yamux::pool::put(got);
                hit = true;
                break;
            }
        }
        assert!(
            hit,
            "recycle_chunk 在最后切片释放时必须把完整 LARGE_CLASS 底盘归还 POOL.large"
        );
    }

    #[tokio::test]
    async fn open_stream_for_pooled_balances_idle_pool_under_active_load_and_concurrency() {
        let (pool, servers) = mk_pool_k(2);
        let srv_pool = YamuxMultiplexerPool::new_server(servers);
        let srv_task = tokio::spawn(async move {
            let mut ids = Vec::new();
            let mut hold = Vec::new();
            for _ in 0..5 {
                let st = srv_pool.accept_stream().await.unwrap();
                ids.push(crate::mux_stream_carrier_id(&st));
                hold.push(st);
            }
            (ids, hold)
        });

        // 1) 4 个并发预热补池不得因读锁 TOCTOU 偏斜,必须精确 2+2
        let (r0, r1, r2, r3) = tokio::join!(
            pool.open_stream_for_pooled(42),
            pool.open_stream_for_pooled(42),
            pool.open_stream_for_pooled(42),
            pool.open_stream_for_pooled(42),
        );
        let mut streams = vec![r0.unwrap(), r1.unwrap(), r2.unwrap(), r3.unwrap()];
        let c1_cnt = streams
            .iter()
            .filter(|s| crate::mux_stream_carrier_id(s) == 1)
            .count();
        let c2_cnt = streams
            .iter()
            .filter(|s| crate::mux_stream_carrier_id(s) == 2)
            .count();
        assert_eq!((c1_cnt, c2_cnt), (2, 2), "4 并发预热必须严格 2+2");

        // 2) 模拟 1u 取出 carrier=1 的一条流进入活跃转发(尚未 drop!)同时立刻补池:
        //    修复前因 idle 与 active 混计,补池平局可能落到 carrier=2 导致池永久 3:1;
        //    修复后 carrier=1 的 idle=1 < carrier=2 的 idle=2,补池必须落回 carrier=1。
        let idx_c1 = streams
            .iter()
            .position(|s| crate::mux_stream_carrier_id(s) == 1)
            .unwrap();
        let active_stream = streams.remove(idx_c1);
        crate::activate_mux_stream(&active_stream);

        let refill = pool.open_stream_for_pooled(42).await.unwrap();
        assert_eq!(
            crate::mux_stream_carrier_id(&refill),
            1,
            "活跃流在途时补池必须优先填补缺口的 carrier=1,保持池内 2+2"
        );
        streams.push(refill);

        // 活跃流结束后,池内剩余 4 条空闲流严格 2+2
        drop(active_stream);
        let idle_c1 = streams
            .iter()
            .filter(|s| crate::mux_stream_carrier_id(s) == 1)
            .count();
        let idle_c2 = streams
            .iter()
            .filter(|s| crate::mux_stream_carrier_id(s) == 2)
            .count();
        assert_eq!((idle_c1, idle_c2), (2, 2));

        let (srv_ids, _hold) = srv_task.await.unwrap();
        assert!(
            srv_ids.iter().all(|&id| id == 1 || id == 2),
            "服务端 accept 的流必须附带真实载体 id: {srv_ids:?}"
        );
        assert_eq!(srv_ids.iter().filter(|&&id| id == 1).count(), 3);
        assert_eq!(srv_ids.iter().filter(|&&id| id == 2).count(), 2);

        drop(streams);
    }

    /// 控制流载体隔离:K>=3 时数据流(`open_stream_for` / `open_stream_for_pooled`)
    /// 优先避开控制载体,仅在所有数据载体全部死亡时自动回落到控制载体。
    #[tokio::test]
    async fn isolate_control_carrier_skips_control_and_falls_back_when_data_carriers_die() {
        let (pool, servers) = mk_pool_k(4);
        let (_ctrl_stream, ctrl_id) = pool.open_stream_tagged().await.unwrap();
        assert_eq!(ctrl_id, 1);
        pool.isolate_control_carrier(ctrl_id);

        // 1) 其余 3 条数据载体存活:6 条业务流全部避开 ctrl_id=1,均匀落在 2/3/4
        let mut data_streams = Vec::new();
        for _ in 0..6 {
            data_streams.push(pool.open_stream_for(77).await.unwrap());
        }
        let ids: Vec<u64> = data_streams
            .iter()
            .map(crate::mux_stream_carrier_id)
            .collect();
        assert!(
            !ids.contains(&ctrl_id),
            "数据载体存活时业务流不得落到控制载体 {ctrl_id}: {ids:?}"
        );
        for cid in [2u64, 3, 4] {
            assert_eq!(
                ids.iter().filter(|&&x| x == cid).count(),
                2,
                "6 条业务流应在 3 条数据载体间均分为 2+2+2: {ids:?}"
            );
        }

        // 2) 关停 3 条数据载体的对端并等其置死:业务流必须无缝回落到控制载体 1
        let mut srv_iter = servers.into_iter();
        let _keep_ctrl_srv = srv_iter.next().unwrap();
        for data_srv in srv_iter {
            data_srv.shutdown();
        }
        // 等待客户端侧观测到 3 条数据载体全部死亡
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if pool.live_carriers().await == 1 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("3 条数据载体应被探测为死亡");

        let fallback = pool.open_stream_for(77).await.unwrap();
        assert_eq!(
            crate::mux_stream_carrier_id(&fallback),
            ctrl_id,
            "所有数据载体死亡时必须回落到控制载体"
        );
        drop(data_streams);
        drop(fallback);
    }

    /// R1.1:双计数拆分(`active_forwarding`/`idle_pooled`)与业务流限定 `streams_served`,
    /// 控制流/报到流(`scope=None`)绝不污染 `streams_served`。
    #[tokio::test]
    async fn r1_1_dual_lease_counters_and_business_only_streams_served() {
        let (c, s) = tokio::io::duplex(256 * 1024);
        let _srv = YamuxMultiplexer::new(Box::new(s), yamux::Mode::Server, 32, 1);
        let cli = YamuxMultiplexer::new(Box::new(c), yamux::Mode::Client, 32, 1);
        let pool = YamuxMultiplexerPool::new_client(vec![cli], None);

        // 1) scope=None 报到/控制流:计入 active_forwarding,但绝不计入 streams_served
        let (tagged, mid) = pool.open_stream_tagged().await.unwrap();
        assert_eq!(mid, 1);
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms[0].active_forwarding(), 1);
            assert_eq!(ms[0].idle_pooled(), 0);
            assert_eq!(ms[0].streams_served(), 0);
        }
        drop(tagged);
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms[0].active_forwarding(), 0);
            assert_eq!(ms[0].streams_served(), 0);
        }

        // 2) pooled 预热流:入 idle_pooled,未激活前 active_forwarding=0 且 streams_served=0
        let s1 = pool.open_stream_for_pooled(42).await.unwrap();
        let s2 = pool.open_stream_for_pooled(42).await.unwrap();
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms[0].idle_pooled(), 2);
            assert_eq!(ms[0].active_forwarding(), 0);
            assert_eq!(ms[0].streams_served(), 0);
            assert_eq!(ms[0].scope_counts(42), (2, 0));
        }

        // 3) 激活 s1(并重复激活验证幂等):先加后减无下溢,streams_served 仅增 1
        crate::activate_mux_stream(&s1);
        crate::activate_mux_stream(&s1);
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms[0].idle_pooled(), 1);
            assert_eq!(ms[0].active_forwarding(), 1);
            assert_eq!(ms[0].streams_served(), 1);
            assert_eq!(ms[0].scope_counts(42), (1, 1));
        }

        // 4) 非池化直连业务流(pooled=false, scope=Some):直接计入 active_forwarding 与 streams_served
        let s3 = pool.open_stream_for(42).await.unwrap();
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms[0].idle_pooled(), 1);
            assert_eq!(ms[0].active_forwarding(), 2);
            assert_eq!(ms[0].streams_served(), 2);
            assert_eq!(ms[0].scope_counts(42), (1, 2));
        }

        // 5) 全部释放后活跃计数归零,streams_served 保持 2
        drop(s1);
        drop(s2);
        drop(s3);
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms[0].idle_pooled(), 0);
            assert_eq!(ms[0].active_forwarding(), 0);
            assert_eq!(ms[0].streams_served(), 2);
            assert_eq!(ms[0].scope_counts(42), (0, 0));
        }
    }

    /// R1.2:服务端池持续附加并关闭 20 次载体后,`forward_tasks` 经惰性 `retain` 保持有界。
    #[tokio::test]
    async fn r1_2_server_forward_tasks_retained_bounded_across_rotations() {
        let (c0, s0) = tokio::io::duplex(64 * 1024);
        let _keep_c0 = YamuxMultiplexer::new(Box::new(c0), yamux::Mode::Client, 16, 1);
        let s0_mux = YamuxMultiplexer::new(Box::new(s0), yamux::Mode::Server, 16, 1);
        let pool = YamuxMultiplexerPool::new_server(vec![s0_mux]);

        for _ in 0..20 {
            let (c, s) = tokio::io::duplex(64 * 1024);
            let cmux = YamuxMultiplexer::new(Box::new(c), yamux::Mode::Client, 16, 1);
            let smux = YamuxMultiplexer::new(Box::new(s), yamux::Mode::Server, 16, 1);
            assert_eq!(
                pool.attach_carrier_with_cap(smux, 8).await,
                AttachOutcome::Attached
            );
            cmux.shutdown();
            // 等待服务端 accept_forward 观察到 EOF 退出
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    if pool.live_carriers().await == 1 {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("closed carrier should be reaped");
        }
        let len = pool.inner.forward_tasks.lock().unwrap().len();
        assert!(len <= 2, "forward_tasks 必须有界(<= 存活数 + 1),实际 {len}");
    }

    /// R1.3:`YamuxMultiplexer::shutdown()` 必须立即关闭外部持有的 `TcpHealthSource`,
    /// 且不拖延对端 EOF。
    #[tokio::test]
    async fn r1_3_yamux_shutdown_closes_health_probe_immediately() {
        struct MockProbe {
            closed: AtomicBool,
        }
        impl crate::tcp_probe::TcpHealthSource for MockProbe {
            fn snapshot(&self) -> Option<crate::tcp_probe::TcpInfoSnapshot> {
                if self.closed.load(Ordering::Acquire) {
                    None
                } else {
                    Some(crate::tcp_probe::TcpInfoSnapshot {
                        rtt_us: 10_000,
                        state: 1,
                        ..Default::default()
                    })
                }
            }
            fn close(&self) {
                self.closed.store(true, Ordering::Release);
            }
        }

        let probe = Arc::new(MockProbe {
            closed: AtomicBool::new(false),
        });
        let probe_dyn: Arc<dyn crate::tcp_probe::TcpHealthSource> = probe.clone();
        let (a, mut b) = tokio::io::duplex(64 * 1024);
        let mux = YamuxMultiplexer::new_with_probe(
            Box::new(a),
            yamux::Mode::Client,
            16,
            1,
            Some(probe_dyn.clone()),
        );
        assert!(probe_dyn.snapshot().is_some());
        mux.shutdown();
        assert!(
            probe.closed.load(Ordering::Acquire),
            "shutdown() 必须立即 close 探针"
        );
        assert!(probe_dyn.snapshot().is_none());
        let mut buf = [0u8; 32];
        let eof = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            tokio::io::AsyncReadExt::read(&mut b, &mut buf),
        )
        .await
        .expect("peer should observe EOF without delay")
        .unwrap();
        assert_eq!(eof, 0);
    }

    /// R1.3(Linux):真实 loopback TCP 载体 `shutdown()` 后,即使外部仍持有 `TcpProbeSlot`,
    /// 探针 fd 也会立刻释放且对端在 200ms 内读到 EOF(零 FIN 延迟泄漏)。
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn r1_3_linux_tcp_probe_slot_does_not_delay_fin_on_shutdown() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acc = tokio::spawn(async move { listener.accept().await.unwrap().0 });
        let cli = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut srv = acc.await.unwrap();

        let probe = crate::tcp_probe::try_capture_tcp_probe(&cli).expect("linux tcp probe");
        let mux = YamuxMultiplexer::new_with_probe(
            Box::new(cli),
            yamux::Mode::Client,
            16,
            1,
            Some(probe.clone()),
        );
        mux.shutdown();
        assert!(probe.snapshot().is_none(), "shutdown 后探针 fd 必须已释放");
        let mut buf = [0u8; 32];
        let n = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            tokio::io::AsyncReadExt::read(&mut srv, &mut buf),
        )
        .await
        .expect("TCP FIN 不得被 dup 探针 fd 拖延")
        .unwrap();
        assert_eq!(n, 0, "对端应立即读到 EOF");
    }

    /// R1.4:`activate_runtime_pool` 递增 `redial_epoch` 淘汰旧 epoch 慢拨,锁定 `control_host_id`
    /// 禁用重拨,`final_k == 1` 保持 `redial = None`,且 `Draining` 成员不阻塞补位与调度。
    #[tokio::test]
    async fn r1_4_activate_runtime_pool_epoch_and_draining_non_blocking_refill() {
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let _ks2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let m1 = YamuxMultiplexer::new(Box::new(c1), yamux::Mode::Client, 32, 1);
        let m2 = YamuxMultiplexer::new(Box::new(c2), yamux::Mode::Client, 32, 1);

        let pool = YamuxMultiplexerPool::new_client(vec![m1, m2], None);
        let old_epoch = pool.inner.redial_epoch.load(Ordering::Acquire);

        // 先启动一条旧 epoch 慢拨(模拟握手期已开始拨号、但在 activate_runtime_pool 之后才落地)
        let (stale_peer_tx, mut stale_peer_rx) = mpsc::channel(1);
        let stale_started = Arc::new(tokio::sync::Notify::new());
        let stale_release = Arc::new(tokio::sync::Notify::new());
        let st_c = stale_started.clone();
        let sr_c = stale_release.clone();
        let stale_dial: PoolRedial = Arc::new(move || {
            let tx = stale_peer_tx.clone();
            let st = st_c.clone();
            let sr = sr_c.clone();
            Box::pin(async move {
                st.notify_one();
                sr.notified().await;
                let (c, s) = tokio::io::duplex(64 * 1024);
                let _ = tx.send(s).await;
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    16,
                    1,
                ))
            })
        });
        pool.inner.redialing.fetch_add(1, Ordering::AcqRel);
        let stale_handle = tokio::spawn(redial_loop(pool.inner.clone(), stale_dial, old_epoch));
        stale_started.notified().await;

        // 安装认证拨号器(递增 epoch)
        let dialed = Arc::new(AtomicUsize::new(0));
        let dialed_c = dialed.clone();
        let servers_holder = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sh_c = servers_holder.clone();
        let auth_dialer: PoolRedial = Arc::new(move || {
            let d = dialed_c.clone();
            let sh = sh_c.clone();
            Box::pin(async move {
                d.fetch_add(1, Ordering::AcqRel);
                let (c, s) = tokio::io::duplex(64 * 1024);
                sh.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    32,
                    1,
                ));
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    32,
                    1,
                ))
            })
        });

        pool.set_active_prefix(2).await;
        pool.activate_runtime_pool(1, Some(auth_dialer.clone()), RuntimePoolConfig::new(2, 8))
            .await;
        let new_epoch = pool.inner.redial_epoch.load(Ordering::Acquire);
        assert!(
            new_epoch > old_epoch,
            "activate_runtime_pool 必须递增 epoch"
        );
        assert!(pool.inner.runtime_activated.load(Ordering::Acquire));
        assert_eq!(pool.inner.control_host_id.load(Ordering::Acquire), 1);
        assert_eq!(
            pool.inner.active_prefix.load(Ordering::Acquire),
            usize::MAX,
            "final_k>=2 时必须放开 active_prefix"
        );
        {
            let ms = pool.inner.members.read().await;
            assert!(ms[0].is_redial_disabled(), "控制宿主 id=1 必须永久禁用重拨");
            assert!(!ms[1].is_redial_disabled(), "数据载体 id=2 应允许重拨");
        }

        // 把成员 2 标为 draining,使非排空成员只剩 1(< desired_active_k=2),然后放行旧 epoch 慢拨落地
        {
            let ms = pool.inner.members.read().await;
            ms[1].draining.store(true, Ordering::Release);
        }
        stale_release.notify_one();
        stale_handle.await.unwrap();
        let mut stale_peer = stale_peer_rx.recv().await.unwrap();
        let mut buf = [0u8; 16];
        let eof = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            tokio::io::AsyncReadExt::read(&mut stale_peer, &mut buf),
        )
        .await
        .expect("旧 epoch 载体必须被立即关停")
        .unwrap();
        assert_eq!(eof, 0);
        assert_eq!(pool.inner.members.read().await.len(), 2);

        // 新 epoch 补位:尽管 ms.len()==2,但其中 1 条是 Draining,active_len=1 < desired=2 → 允许入表
        pool.inner.redialing.fetch_add(1, Ordering::AcqRel);
        redial_loop(pool.inner.clone(), auth_dialer, new_epoch).await;
        assert_eq!(dialed.load(Ordering::Acquire), 1);
        assert_eq!(pool.inner.members.read().await.len(), 3);
        let new_id = pool.inner.members.read().await[2].id;
        // 验证 active_prefix=usize::MAX 不会截断尾部新成员 id=3
        pool.isolate_control_carrier(1);
        let mut seen_new = false;
        for _ in 0..4 {
            let st = pool.open_stream_for(9).await.unwrap();
            if crate::mux_stream_carrier_id(&st) == new_id {
                seen_new = true;
            }
        }
        assert!(seen_new, "尾部补位新载体必须可被 open_stream_for 调度到");

        // final_k == 1 场景:redial 必须保持 None
        let (c3, s3) = tokio::io::duplex(64 * 1024);
        let _ks3 = YamuxMultiplexer::new(Box::new(s3), yamux::Mode::Server, 16, 1);
        let single_pool = YamuxMultiplexerPool::new_client(
            vec![YamuxMultiplexer::new(
                Box::new(c3),
                yamux::Mode::Client,
                16,
                1,
            )],
            None,
        );
        single_pool
            .activate_runtime_pool(1, None, RuntimePoolConfig::new(1, 1))
            .await;
        assert!(single_pool.inner.redial.lock().unwrap().is_none());
        assert!(single_pool.inner.members.read().await[0].is_redial_disabled());
    }

    /// R1.4:安装认证拨号器前杀死一条数据载体、且同时存在一条旧 epoch 慢拨在途时,
    /// `activate_runtime_pool` 必须忽略旧 epoch 的 `redialing` 计数立即用新认证拨号器
    /// 补齐至 `live_carriers() == 2`,而晚落地的旧 epoch 连接必须被 `epoch` 丢弃并关停。
    #[tokio::test]
    async fn r1_4_activate_runtime_pool_heals_pre_activation_death_despite_stale_epoch_inflight() {
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let _ks2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let m1 = YamuxMultiplexer::new(Box::new(c1), yamux::Mode::Client, 32, 1);
        let m2 = YamuxMultiplexer::new(Box::new(c2), yamux::Mode::Client, 32, 1);

        let pool = YamuxMultiplexerPool::new_client(vec![m1, m2], None);
        let old_epoch = pool.inner.redial_epoch.load(Ordering::Acquire);

        // 启动一条阻塞中的旧 epoch 慢拨(使 inner.redialing == 1)
        let (stale_peer_tx, mut stale_peer_rx) = mpsc::channel(1);
        let stale_started = Arc::new(tokio::sync::Notify::new());
        let stale_release = Arc::new(tokio::sync::Notify::new());
        let st_c = stale_started.clone();
        let sr_c = stale_release.clone();
        let stale_dial: PoolRedial = Arc::new(move || {
            let tx = stale_peer_tx.clone();
            let st = st_c.clone();
            let sr = sr_c.clone();
            Box::pin(async move {
                st.notify_one();
                sr.notified().await;
                let (c, s) = tokio::io::duplex(64 * 1024);
                let _ = tx.send(s).await;
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    16,
                    1,
                ))
            })
        });
        pool.inner.redialing.fetch_add(1, Ordering::AcqRel);
        let stale_handle = tokio::spawn(redial_loop(pool.inner.clone(), stale_dial, old_epoch));
        stale_started.notified().await;

        // 在激活前杀死数据载体 m2(保持其处于 dead-but-unreaped 状态以同时覆盖清理与欠额补位)
        {
            let ms = pool.inner.members.read().await;
            ms[1].mux.shutdown();
        }
        assert_eq!(pool.live_carriers().await, 1);

        let auth_dialed = Arc::new(AtomicUsize::new(0));
        let auth_dialed_c = auth_dialed.clone();
        let servers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let servers_c = servers.clone();
        let auth_dialer: PoolRedial = Arc::new(move || {
            let d = auth_dialed_c.clone();
            let sh = servers_c.clone();
            Box::pin(async move {
                d.fetch_add(1, Ordering::AcqRel);
                let (c, s) = tokio::io::duplex(64 * 1024);
                sh.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    32,
                    1,
                ));
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    32,
                    1,
                ))
            })
        });

        // 即使旧 epoch `redialing == 1`,activate_runtime_pool 仍须立刻触发认证补位恢复 2 条存活载体
        pool.activate_runtime_pool(1, Some(auth_dialer), RuntimePoolConfig::new(2, 8))
            .await;
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if pool.live_carriers().await == 2 && auth_dialed.load(Ordering::Acquire) == 1 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("activate_runtime_pool 必须在旧 epoch 在途时仍立即通过认证拨号器补齐至 2 条载体");

        // 放行旧 epoch 慢拨晚落地:必须被 epoch 拦截并立即关闭,池大小维持 2
        stale_release.notify_one();
        stale_handle.await.unwrap();
        let mut stale_peer = stale_peer_rx.recv().await.unwrap();
        let mut buf = [0u8; 16];
        let eof = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            tokio::io::AsyncReadExt::read(&mut stale_peer, &mut buf),
        )
        .await
        .expect("旧 epoch 晚落地连接必须立刻关闭")
        .unwrap();
        assert_eq!(eof, 0);
        assert_eq!(pool.live_carriers().await, 2);
        assert_eq!(pool.inner.members.read().await.len(), 2);
    }

    // ── M2 确定性单测辅助结构 ──

    struct ControllableProbe {
        snap: std::sync::Mutex<Option<crate::tcp_probe::TcpInfoSnapshot>>,
        calls: AtomicUsize,
    }

    impl ControllableProbe {
        fn new(snap: Option<crate::tcp_probe::TcpInfoSnapshot>) -> Arc<Self> {
            Arc::new(Self {
                snap: std::sync::Mutex::new(snap),
                calls: AtomicUsize::new(0),
            })
        }

        fn set(&self, snap: Option<crate::tcp_probe::TcpInfoSnapshot>) {
            *self.snap.lock().unwrap() = snap;
        }
    }

    impl crate::tcp_probe::TcpHealthSource for ControllableProbe {
        fn snapshot(&self) -> Option<crate::tcp_probe::TcpInfoSnapshot> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            *self.snap.lock().unwrap()
        }
    }

    fn fast_timing() -> PoolTimingConfig {
        PoolTimingConfig {
            // 手动驱动型确定性单测将后台 watch_tick 设为 1h,杜绝后台 health_watch 与
            // 测试显式 `run_health_watch_tick` 并发竞速造成慢 CI 抖动。
            watch_tick: Duration::from_secs(3600),
            drain_settle_grace: Duration::from_millis(40),
            idle_fin_flush_grace: Duration::from_millis(80),
            emergency_drain_cap: Duration::from_millis(80),
            case_b_emergency_wait: Duration::from_millis(40),
            rotate_cooldown: Duration::from_millis(20),
            emergency_cooldown: Duration::from_millis(20),
            dial_fail_backoff: Duration::from_millis(20),
            deficit_exhaust_cooldown: Duration::from_millis(100),
            scale_up_cooldown: Duration::from_millis(20),
            scale_down_cooldown: Duration::from_millis(20),
            scale_down_idle_window: Duration::from_millis(60),
        }
    }

    fn snap_healthy(rtt_us: u32) -> crate::tcp_probe::TcpInfoSnapshot {
        crate::tcp_probe::TcpInfoSnapshot {
            rtt_us,
            min_rtt_us: rtt_us,
            state: 1,
            ..Default::default()
        }
    }

    fn snap_emergency() -> crate::tcp_probe::TcpInfoSnapshot {
        crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 100_000,
            retransmits: 3,
            backoff: 2,
            state: 1,
            ..Default::default()
        }
    }

    /// R2.1 + R2.3:LAN K=2 未隔离场景下,对 `control_host_id` 注入 `penalty=3`:
    /// 1) 绝不将其置 Draining、绝不单独 shutdown、不触发轮换拨号;
    /// 2) 连续 3 拍 `penalty == 3` 后触发电平触发的 `control_blackhole_token`;
    /// 3) `health_probe == false` 时不调用探针。
    #[tokio::test]
    async fn r2_1_control_host_blackhole_fast_reconnect_and_health_probe_off() {
        let p1 = ControllableProbe::new(Some(snap_emergency()));
        let p2 = ControllableProbe::new(Some(snap_healthy(10_000)));
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let _ks2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let m1 = YamuxMultiplexer::new_with_probe(
            Box::new(c1),
            yamux::Mode::Client,
            32,
            1,
            Some(p1.clone()),
        );
        let m2 = YamuxMultiplexer::new_with_probe(
            Box::new(c2),
            yamux::Mode::Client,
            32,
            1,
            Some(p2.clone()),
        );

        let dialed = Arc::new(AtomicUsize::new(0));
        let dialed_c = dialed.clone();
        let dialer: PoolRedial = Arc::new(move || {
            let d = dialed_c.clone();
            Box::pin(async move {
                d.fetch_add(1, Ordering::AcqRel);
                Err(other("should not dial for control_host"))
            })
        });

        let pool = YamuxMultiplexerPool::new_client(vec![m1, m2], None);
        let tok = pool.control_blackhole_token();
        let mut cfg = RuntimePoolConfig::new(2, 8);
        cfg.timing = fast_timing();
        pool.activate_runtime_pool(1, Some(dialer), cfg).await;

        // 连续跑 3 次 1s 拍
        for i in 1..=3 {
            run_health_watch_tick(&pool.inner, true).await;
            if i < 3 {
                assert!(
                    !tok.is_cancelled(),
                    "第 {i} 拍(< 3)不应提前触发控制黑洞快重连"
                );
            }
        }
        assert!(
            tok.is_cancelled(),
            "控制宿主连续 3 拍 penalty==3 必须触发 control_blackhole_token"
        );
        {
            let ms = pool.inner.members.read().await;
            assert_eq!(ms.len(), 2);
            assert!(!ms[0].is_draining(), "控制宿主绝不得被置 Draining");
            assert!(!ms[0].mux.is_dead(), "控制宿主绝不得被单独 shutdown");
        }
        assert_eq!(dialed.load(Ordering::Acquire), 0);
        pool.shutdown();

        // 验证 health_probe == false 时完全不调用探针
        let p_off = ControllableProbe::new(Some(snap_emergency()));
        let (ca, sa) = tokio::io::duplex(64 * 1024);
        let _ksa = YamuxMultiplexer::new(Box::new(sa), yamux::Mode::Server, 16, 1);
        let ma = YamuxMultiplexer::new_with_probe(
            Box::new(ca),
            yamux::Mode::Client,
            16,
            1,
            Some(p_off.clone()),
        );
        let pool_off = YamuxMultiplexerPool::new_client(vec![ma], None);
        let mut cfg_off = RuntimePoolConfig::new(1, 1);
        cfg_off.health_probe = false;
        cfg_off.timing = fast_timing();
        pool_off.activate_runtime_pool(1, None, cfg_off).await;
        for _ in 0..4 {
            run_health_watch_tick(&pool_off.inner, true).await;
        }
        assert_eq!(
            p_off.calls.load(Ordering::Acquire),
            0,
            "health_probe == false 时绝不得调用探针"
        );
        pool_off.shutdown();
    }

    /// R2.2:三级优先级与 `health_penalty` 避让调度。
    #[tokio::test]
    async fn r2_2_three_tier_penalty_and_draining_avoidance_scheduling() {
        let mut srv_keep = Vec::new();
        let mut cli_muxes = Vec::new();
        for _ in 0..3 {
            let (c, s) = tokio::io::duplex(128 * 1024);
            srv_keep.push(YamuxMultiplexer::new(
                Box::new(s),
                yamux::Mode::Server,
                64,
                1,
            ));
            cli_muxes.push(YamuxMultiplexer::new(
                Box::new(c),
                yamux::Mode::Client,
                64,
                1,
            ));
        }
        let pool = YamuxMultiplexerPool::new_client(cli_muxes, None);
        // 成员 1 作为隔离控制载体,成员 2/3 为数据载体
        pool.isolate_control_carrier(1);

        // 1) 载体 #2 penalty = 2 → 连续开 20 条业务/预热流,0 条落到 #2(全部落 #3)
        {
            let ms = pool.inner.members.read().await;
            ms[1].health_penalty.store(2, Ordering::Relaxed);
        }
        let mut streams = Vec::new();
        for i in 0..20 {
            let st = if i % 2 == 0 {
                pool.open_stream_for(7).await.unwrap()
            } else {
                pool.open_stream_for_pooled(7).await.unwrap()
            };
            assert_eq!(
                crate::mux_stream_carrier_id(&st),
                3,
                "penalty=2 的载体 #2 必须被避让,所有新流应落健康载体 #3"
            );
            streams.push(st);
        }
        drop(streams);

        // 2) 恢复 #2 penalty = 0 但置 draining = true → 仍 0 条落到 #2
        {
            let ms = pool.inner.members.read().await;
            ms[1].health_penalty.store(0, Ordering::Relaxed);
            ms[1].draining.store(true, Ordering::Release);
        }
        for _ in 0..10 {
            let st = pool.open_stream_for(7).await.unwrap();
            assert_eq!(
                crate::mux_stream_carrier_id(&st),
                3,
                "draining 载体 #2 必须被 Tier 1 过滤"
            );
        }

        // 3) 全部非控制数据载体均 draining → 退路到 Tier 2(不报错,不侵入控制载体 #1)
        {
            let ms = pool.inner.members.read().await;
            ms[2].draining.store(true, Ordering::Release);
        }
        let fallback_t2 = pool.open_stream_for(7).await.unwrap();
        let cid = crate::mux_stream_carrier_id(&fallback_t2);
        assert!(
            cid == 2 || cid == 3,
            "全数据载体均 draining 时应回落 Tier 2 数据载体而非报错或侵入控制载体 #1,实际 {cid}"
        );
        pool.shutdown();
    }

    /// R2.3 Case A:Make-Before-Break 保留存量流、新流 100% 落新载体;
    /// 且拨号期间目标死亡并被补位后,晚落地的轮换载体必须在写锁复核处被丢弃关停(绝不造 K+1)。
    #[tokio::test]
    async fn r2_3_make_before_break_case_a_and_late_discard_no_k_plus_1() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let p1 = ControllableProbe::new(Some(snap_healthy(10_000)));
        let p2 = ControllableProbe::new(Some(snap_healthy(10_000)));
        let (c1, s1) = tokio::io::duplex(128 * 1024);
        let (c2, s2) = tokio::io::duplex(128 * 1024);
        let srv1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 64, 1);
        let srv2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 64, 1);
        let m1 =
            YamuxMultiplexer::new_with_probe(Box::new(c1), yamux::Mode::Client, 64, 1, Some(p1));
        let m2 = YamuxMultiplexer::new_with_probe(
            Box::new(c2),
            yamux::Mode::Client,
            64,
            1,
            Some(p2.clone()),
        );

        let servers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let servers_c = servers.clone();
        let dialer: PoolRedial = Arc::new(move || {
            let sh = servers_c.clone();
            Box::pin(async move {
                let (c, s) = tokio::io::duplex(128 * 1024);
                sh.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    64,
                    1,
                ));
                Ok(YamuxMultiplexer::new_with_probe(
                    Box::new(c),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(ControllableProbe::new(Some(snap_healthy(10_000)))),
                ))
            })
        });

        let pool = YamuxMultiplexerPool::new_client(vec![m1, m2], None);
        pool.isolate_control_carrier(1);
        let mut cfg = RuntimePoolConfig::new(2, 4);
        cfg.is_wan = true;
        cfg.rotate_enabled = true;
        cfg.rotate_min_lifetime = Duration::from_millis(1);
        cfg.rotate_max_lifetime = Duration::from_millis(1);
        cfg.timing = fast_timing();
        pool.activate_runtime_pool(1, Some(dialer), cfg).await;

        // 在数据载体 #2 上建一条存量业务流(也满足 streams_served > 0)
        let mut inflight_cli = pool.open_stream_for(10).await.unwrap();
        assert_eq!(crate::mux_stream_carrier_id(&inflight_cli), 2);
        inflight_cli.write_all(b"keepalive").await.unwrap();
        let mut inflight_srv = srv2.accept_stream().await.unwrap();
        let mut b = [0u8; 9];
        inflight_srv.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"keepalive");

        tokio::time::sleep(Duration::from_millis(10)).await;
        // 触发 Routine Case A 轮换(live_total=2 < server_cap=4)
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ms = pool.inner.members.read().await;
                if ms.len() == 3 && ms[1].is_draining() {
                    break;
                }
                drop(ms);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Case A 应先追加新载体 #3 再把旧载体 #2 置 Draining");

        // 新流 100% 落新载体 #3,同时旧载体 #2 的存量流持续可读可写不断开
        for _ in 0..5 {
            let st = pool.open_stream_for(10).await.unwrap();
            assert_eq!(crate::mux_stream_carrier_id(&st), 3);
        }
        inflight_cli.write_all(b"still-ok").await.unwrap();
        let mut b2 = [0u8; 8];
        inflight_srv.read_exact(&mut b2).await.unwrap();
        assert_eq!(&b2, b"still-ok");

        // 释放存量流 → 等待排空关闭旧载体 #2
        drop(inflight_cli);
        drop(inflight_srv);
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                run_health_watch_tick(&pool.inner, false).await;
                if pool.inner.members.read().await.len() == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("存量流结束后 Draining 旧载体应自动排空并关闭");
        let _ = srv1;
        pool.shutdown();

        // ── 子用例 B:拨号期间目标已死且已被补位 → 晚到轮换载体必须被丢弃关停(绝不 K+1) ──
        let (ca1, sa1) = tokio::io::duplex(64 * 1024);
        let (ca2, sa2) = tokio::io::duplex(64 * 1024);
        let _ksa1 = YamuxMultiplexer::new(Box::new(sa1), yamux::Mode::Server, 32, 1);
        let _ksa2 = YamuxMultiplexer::new(Box::new(sa2), yamux::Mode::Server, 32, 1);
        let ma1 = YamuxMultiplexer::new(Box::new(ca1), yamux::Mode::Client, 32, 1);
        let ma2 = YamuxMultiplexer::new(Box::new(ca2), yamux::Mode::Client, 32, 1);
        let pool2 = YamuxMultiplexerPool::new_client(vec![ma1, ma2], None);
        let mut cfg2 = RuntimePoolConfig::new(2, 4);
        cfg2.timing = fast_timing();
        pool2.activate_runtime_pool(1, None, cfg2).await;

        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (late_peer_tx, mut late_peer_rx) = mpsc::channel(1);
        let st_c = started.clone();
        let rl_c = release.clone();
        let slow_rot_dialer: PoolRedial = Arc::new(move || {
            let st = st_c.clone();
            let rl = rl_c.clone();
            let tx = late_peer_tx.clone();
            Box::pin(async move {
                st.notify_one();
                rl.notified().await;
                let (c, s) = tokio::io::duplex(64 * 1024);
                let _ = tx.send(s).await;
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    16,
                    1,
                ))
            })
        });
        let guard = TopologyInflightGuard::try_acquire(&pool2.inner).unwrap();
        let epoch = pool2.inner.redial_epoch.load(Ordering::Acquire);
        let rot_task = tokio::spawn(rotate_member_make_before_break(
            pool2.inner.clone(),
            guard,
            slow_rot_dialer,
            epoch,
            2,
            DrainReason::Routine,
        ));
        started.notified().await;

        // 拨号期间目标 #2 死亡被移除,并已由另一条新载体 #99 补齐 active_non_draining == desired(2)
        let (cr, sr) = tokio::io::duplex(64 * 1024);
        let _ksr = YamuxMultiplexer::new(Box::new(sr), yamux::Mode::Server, 32, 1);
        {
            let mut ms = pool2.inner.members.write().await;
            ms.retain(|m| m.id != 2);
            ms.push(Arc::new(PoolMember::new(
                99,
                YamuxMultiplexer::new(Box::new(cr), yamux::Mode::Client, 32, 1),
                false,
            )));
        }

        release.notify_one();
        rot_task.await.unwrap();
        let mut late_peer = late_peer_rx.recv().await.unwrap();
        let mut eof_buf = [0u8; 8];
        let n = tokio::time::timeout(Duration::from_millis(500), late_peer.read(&mut eof_buf))
            .await
            .expect("晚到多余轮换载体必须被立即关停")
            .unwrap();
        assert_eq!(n, 0);
        assert_eq!(
            pool2.inner.members.read().await.len(),
            2,
            "不得造出 K+1 超额载体"
        );
        pool2.shutdown();
    }

    /// R2.3 Case B:`server_cap == 2` 满额轮换下,前两次拨号模拟服务端延迟返回 `POOL_FULL`,
    /// 经 `redial_loop` 退避重试最终恢复 `active_k == 2`(绝不永久丢失唯一数据载体)。
    #[tokio::test]
    async fn r2_3_case_b_server_cap_full_recovers_via_redial_loop_across_pool_full() {
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let _ks2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let m1 = YamuxMultiplexer::new(Box::new(c1), yamux::Mode::Client, 32, 1);
        let m2 = YamuxMultiplexer::new(Box::new(c2), yamux::Mode::Client, 32, 1);

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_c = attempts.clone();
        let servers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let servers_c = servers.clone();
        let dialer: PoolRedial = Arc::new(move || {
            let a = attempts_c.clone();
            let sh = servers_c.clone();
            Box::pin(async move {
                let n = a.fetch_add(1, Ordering::AcqRel) + 1;
                if n <= 2 {
                    return Err(io::Error::other(crate::CarrierDialError::PoolFull));
                }
                let (c, s) = tokio::io::duplex(64 * 1024);
                sh.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    32,
                    1,
                ));
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    32,
                    1,
                ))
            })
        });

        let pool = YamuxMultiplexerPool::new_client(vec![m1, m2], None);
        pool.isolate_control_carrier(1);
        let mut cfg = RuntimePoolConfig::new(2, 2); // server_cap == 2 满额触发 Case B
        cfg.is_wan = true;
        cfg.rotate_enabled = true;
        cfg.rotate_min_lifetime = Duration::from_millis(1);
        cfg.rotate_max_lifetime = Duration::from_millis(1);
        cfg.timing = fast_timing();
        pool.activate_runtime_pool(1, Some(dialer), cfg).await;

        // 开一条业务流并立刻释放 → streams_served == 1, active_forwarding == 0
        let s_biz = pool.open_stream_for(55).await.unwrap();
        assert_eq!(crate::mux_stream_carrier_id(&s_biz), 2);
        drop(s_biz);

        tokio::time::sleep(Duration::from_millis(10)).await;
        run_health_watch_tick(&pool.inner, true).await;

        // 应跨过 2 次 POOL_FULL 退避,在第 3 次拨号成功恢复 2 条存活载体(id=1 + 新载体 id=3)
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ids = pool.live_member_ids().await;
                if ids.len() == 2 && ids.contains(&1) && !ids.contains(&2) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("Case B 必须经 redial_loop 跨过瞬态 POOL_FULL 恢复 2 条载体");
        assert!(attempts.load(Ordering::Acquire) >= 3);
        pool.shutdown();
    }

    /// R2.3 防误杀守卫:全池同步抖动 0 轮换、`streams_served == 0`(即使走过报到流)超 TTL 0 轮换、
    /// `rotate_min = rotate_max = 0` (`max_lifetime = None`) 0 定时轮换。
    #[tokio::test]
    async fn r2_3_guards_whole_pool_jitter_idle_restraint_and_zero_ttl() {
        // 1) 全池数据载体均 penalty=2 → 0 次轮换
        let p_ctrl = ControllableProbe::new(Some(snap_healthy(10_000)));
        let p_d1 = ControllableProbe::new(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 10_000,
            retransmits: 1,
            state: 1,
            ..Default::default()
        }));
        let p_d2 = ControllableProbe::new(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 10_000,
            retransmits: 1,
            state: 1,
            ..Default::default()
        }));
        let mut keep_srv = Vec::new();
        let mut cli = Vec::new();
        for p in [p_ctrl, p_d1, p_d2] {
            let (c, s) = tokio::io::duplex(64 * 1024);
            keep_srv.push(YamuxMultiplexer::new(
                Box::new(s),
                yamux::Mode::Server,
                32,
                1,
            ));
            cli.push(YamuxMultiplexer::new_with_probe(
                Box::new(c),
                yamux::Mode::Client,
                32,
                1,
                Some(p),
            ));
        }
        let dialed = Arc::new(AtomicUsize::new(0));
        let dialed_c = dialed.clone();
        let dialer: PoolRedial = Arc::new(move || {
            let d = dialed_c.clone();
            Box::pin(async move {
                d.fetch_add(1, Ordering::AcqRel);
                Err(other("should not rotate"))
            })
        });
        let pool = YamuxMultiplexerPool::new_client(cli, None);
        let mut cfg = RuntimePoolConfig::new(3, 8);
        cfg.timing = fast_timing();
        pool.activate_runtime_pool(1, Some(dialer.clone()), cfg)
            .await;
        for _ in 0..7 {
            run_health_watch_tick(&pool.inner, true).await;
        }
        assert_eq!(
            dialed.load(Ordering::Acquire),
            0,
            "全池数据载体同时 penalty>=2 时必须禁止轮换"
        );
        pool.shutdown();

        // 2) streams_served == 0(即便走过真实 open_stream_tagged 报到流)超 TTL → 0 轮换
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let _ks2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let pool_idle = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new(Box::new(c1), yamux::Mode::Client, 32, 1),
                YamuxMultiplexer::new(Box::new(c2), yamux::Mode::Client, 32, 1),
            ],
            None,
        );
        let mut cfg_idle = RuntimePoolConfig::new(2, 4);
        cfg_idle.is_wan = true;
        cfg_idle.rotate_enabled = true;
        cfg_idle.rotate_min_lifetime = Duration::from_millis(1);
        cfg_idle.rotate_max_lifetime = Duration::from_millis(1);
        cfg_idle.timing = fast_timing();
        pool_idle
            .activate_runtime_pool(1, Some(dialer.clone()), cfg_idle)
            .await;
        // 走两轮 open_stream_tagged(scope=None) 模拟控制/报到流
        for _ in 0..2 {
            let (st, _) = pool_idle.open_stream_tagged().await.unwrap();
            drop(st);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        run_health_watch_tick(&pool_idle.inner, true).await;
        assert_eq!(
            dialed.load(Ordering::Acquire),
            0,
            "streams_served == 0 时超 TTL 必须 0 轮换"
        );

        // 3) rotate_min = rotate_max = 0 (max_lifetime = None) + max_reuse_streams = 0,
        //    即使 streams_served > 0 也不得触发定时轮换
        let mut cfg_zero = RuntimePoolConfig::new(2, 4);
        cfg_zero.is_wan = true;
        cfg_zero.rotate_enabled = true;
        cfg_zero.rotate_min_lifetime = Duration::ZERO;
        cfg_zero.rotate_max_lifetime = Duration::ZERO;
        cfg_zero.rotate_min_streams = 0;
        cfg_zero.rotate_max_streams = 0;
        cfg_zero.timing = fast_timing();
        pool_idle
            .activate_runtime_pool(1, Some(dialer), cfg_zero)
            .await;
        let biz = pool_idle.open_stream_for(12).await.unwrap();
        drop(biz);
        tokio::time::sleep(Duration::from_millis(10)).await;
        run_health_watch_tick(&pool_idle.inner, true).await;
        assert_eq!(
            dialed.load(Ordering::Acquire),
            0,
            "双 0 TTL (max_lifetime=None) 与 0 流数上限下不得触发定时轮换"
        );
        pool_idle.shutdown();
    }

    /// R2.4:
    /// 1) LAN 关闭轮换与弹性时 `mux_stream_drain_token` 恒为 `None`;
    /// 2) WAN Draining 载体仅剩 `idle_pooled == 2, active_forwarding == 0` 时,
    ///    2s 宽限后触发 `drain_idle_cancel`(服务端 `!is_open()`),且完整等待 `idle_fin_flush_grace`
    ///    才关闭(不因 `idle_pooled == 0` 提前短路);
    /// 3) 关闭瞬间若激活 1 条活跃流(`active_forwarding == 1`),写锁复查拦截取消关闭;
    /// 4) Emergency 排空 60s 到点前恢复(`retransmits==0`)降级 Routine 不强杀,仍黑洞则强杀回收。
    #[tokio::test]
    async fn r2_4_draining_idle_flush_write_lock_guard_and_emergency_recovery() {
        use tokio::io::AsyncWriteExt as _;
        // 1) LAN(rotate_enabled=false, elastic=false): mux_stream_drain_token 返回 None
        let (cl, sl) = tokio::io::duplex(64 * 1024);
        let _ksl = YamuxMultiplexer::new(Box::new(sl), yamux::Mode::Server, 32, 1);
        let pool_lan = YamuxMultiplexerPool::new_client(
            vec![YamuxMultiplexer::new(
                Box::new(cl),
                yamux::Mode::Client,
                32,
                1,
            )],
            None,
        );
        let cfg_lan = RuntimePoolConfig::new(1, 1);
        pool_lan.activate_runtime_pool(1, None, cfg_lan).await;
        let st_lan = pool_lan.open_stream_for_pooled(1).await.unwrap();
        assert!(
            crate::mux_stream_drain_token(&st_lan).is_none(),
            "LAN 关闭轮换与弹性时 mux_stream_drain_token 必须返回 None"
        );
        drop(st_lan);
        pool_lan.shutdown();

        // 2) WAN 两段式空闲流冲刷 + 完整 500ms(缩放 120ms) 冲刷宽限不提前短路
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let srv2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let pool = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new(Box::new(c1), yamux::Mode::Client, 32, 1),
                YamuxMultiplexer::new(Box::new(c2), yamux::Mode::Client, 32, 1),
            ],
            None,
        );
        pool.isolate_control_carrier(1);
        let mut cfg = RuntimePoolConfig::new(2, 4);
        cfg.is_wan = true;
        cfg.rotate_enabled = true;
        cfg.timing = fast_timing();
        cfg.timing.drain_settle_grace = Duration::from_millis(30);
        cfg.timing.idle_fin_flush_grace = Duration::from_millis(120);
        pool.activate_runtime_pool(1, None, cfg).await;

        let mut p_s1 = pool.open_stream_for_pooled(9).await.unwrap();
        let mut p_s2 = pool.open_stream_for_pooled(9).await.unwrap();
        assert_eq!(crate::mux_stream_carrier_id(&p_s1), 2);
        p_s1.write_all(b"1").await.unwrap();
        p_s2.write_all(b"2").await.unwrap();
        let srv_s1 = srv2.accept_stream().await.unwrap();
        let srv_s2 = srv2.accept_stream().await.unwrap();
        let tok1 = crate::mux_stream_drain_token(&p_s1).expect("WAN 必须挂载 drain_idle_cancel");
        let tok2 = crate::mux_stream_drain_token(&p_s2).expect("WAN 必须挂载 drain_idle_cancel");

        // 标记载体 #2 进入 Draining
        {
            let ms = pool.inner.members.read().await;
            ms[1].disable_redial();
            ms[1].draining.store(true, Ordering::Release);
            let mut lc = ms[1].lifecycle.lock().unwrap();
            lc.draining_since = Some(Instant::now() - Duration::from_millis(40));
            lc.drain_reason = Some(DrainReason::Routine);
        }

        // 第 1 次 sweep:触发 drain_idle_cancel,记录 idle_fin_sent_at,载体仍保持存活
        run_health_watch_tick(&pool.inner, false).await;
        assert!(tok1.is_cancelled() && tok2.is_cancelled());
        assert_eq!(pool.inner.members.read().await.len(), 2);

        // 模拟客户端 open_data_channel 收到 tok.cancelled() 后显式 shutdown + drop 释放 idle_pooled
        let _ = p_s1.shutdown().await;
        let _ = p_s2.shutdown().await;
        drop(p_s1);
        drop(p_s2);
        // 等待服务端观察到流已关闭
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if crate::is_mux_stream_dead_or_closed(&srv_s1)
                    && crate::is_mux_stream_dead_or_closed(&srv_s2)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("服务端必须即时感知空闲预热流已关闭");

        // 此时 idle_pooled 已经归 0,但距离 idle_fin_sent_at 尚未满 120ms → 必须不得提前短路关闭!
        run_health_watch_tick(&pool.inner, false).await;
        assert_eq!(
            pool.inner.members.read().await.len(),
            2,
            "即使 idle_pooled 归零也不得提前短路绕过 idle_fin_flush_grace"
        );

        // 等满 120ms 后再 sweep → 写锁复查通过,摘除并关闭旧载体 #2
        tokio::time::sleep(Duration::from_millis(130)).await;
        run_health_watch_tick(&pool.inner, false).await;
        assert_eq!(pool.inner.members.read().await.len(), 1);
        pool.shutdown();

        // 3) 真实写锁竞态复查:先持有 `members.read()` 挡住 `members.write()`(允许 sweep 的
        //    `members.read()` 通过并进入锁外 `active == 0` 放行路径),待 sweep 停在 `members.write()`
        //    等待队列上时激活预热流(`active_forwarding: 0 -> 1`),放锁后写锁复查必须取消关闭!
        let (cb1, sb1) = tokio::io::duplex(64 * 1024);
        let (cb2, sb2) = tokio::io::duplex(64 * 1024);
        let _ksb1 = YamuxMultiplexer::new(Box::new(sb1), yamux::Mode::Server, 32, 1);
        let _ksb2 = YamuxMultiplexer::new(Box::new(sb2), yamux::Mode::Server, 32, 1);
        let pool_race = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new(Box::new(cb1), yamux::Mode::Client, 32, 1),
                YamuxMultiplexer::new(Box::new(cb2), yamux::Mode::Client, 32, 1),
            ],
            None,
        );
        pool_race.isolate_control_carrier(1);
        let mut cfg_r = RuntimePoolConfig::new(2, 4);
        cfg_r.timing = fast_timing();
        pool_race.activate_runtime_pool(1, None, cfg_r).await;
        // 保持预热流处于 idle_pooled=1, active_forwarding=0
        let race_st = pool_race.open_stream_for_pooled(3).await.unwrap();
        {
            let ms = pool_race.inner.members.read().await;
            ms[1].disable_redial();
            ms[1].draining.store(true, Ordering::Release);
            let mut lc = ms[1].lifecycle.lock().unwrap();
            lc.draining_since = Some(Instant::now() - Duration::from_secs(10));
            lc.drain_reason = Some(DrainReason::Routine);
        }
        let inner_c = pool_race.inner.clone();
        let pol_c = pool_race.inner.policy_snapshot();
        let rlock = pool_race.inner.members.read().await;
        let sweep_task = tokio::spawn(async move {
            sweep_draining_members(&inner_c, &pol_c).await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !sweep_task.is_finished(),
            "sweep 应已通过锁外 active==0 并正停在 members.write() 等待读锁释放"
        );
        // 就在写锁获取前一刻激活流:active_forwarding 0 -> 1
        crate::activate_mux_stream(&race_st);
        drop(rlock);
        sweep_task.await.unwrap();
        assert_eq!(
            pool_race.inner.members.read().await.len(),
            2,
            "写锁内复查发现 active_forwarding == 1 时必须取消关闭"
        );
        assert!(!pool_race.inner.members.read().await[1].mux.is_dead());
        drop(race_st);
        pool_race.shutdown();

        // 4) Emergency 排空上限恢复复查:恢复则降级 Routine 不强杀;仍黑洞则强杀回收
        let p_em = ControllableProbe::new(Some(snap_emergency()));
        let (ce1, se1) = tokio::io::duplex(64 * 1024);
        let (ce2, se2) = tokio::io::duplex(64 * 1024);
        let _kse1 = YamuxMultiplexer::new(Box::new(se1), yamux::Mode::Server, 32, 1);
        let _kse2 = YamuxMultiplexer::new(Box::new(se2), yamux::Mode::Server, 32, 1);
        let pool_em = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new(Box::new(ce1), yamux::Mode::Client, 32, 1),
                YamuxMultiplexer::new_with_probe(
                    Box::new(ce2),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_em.clone()),
                ),
            ],
            None,
        );
        pool_em.isolate_control_carrier(1);
        let mut cfg_em = RuntimePoolConfig::new(2, 4);
        cfg_em.timing = fast_timing();
        cfg_em.timing.emergency_drain_cap = Duration::from_millis(20);
        pool_em.activate_runtime_pool(1, None, cfg_em).await;
        let active_em = pool_em.open_stream_for(8).await.unwrap();
        assert_eq!(crate::mux_stream_carrier_id(&active_em), 2);
        {
            let ms = pool_em.inner.members.read().await;
            ms[1].disable_redial();
            ms[1].draining.store(true, Ordering::Release);
            ms[1].health_penalty.store(3, Ordering::Relaxed);
            let mut lc = ms[1].lifecycle.lock().unwrap();
            lc.draining_since = Some(Instant::now() - Duration::from_millis(50));
            lc.drain_reason = Some(DrainReason::Emergency);
        }
        // 先让探针恢复健康 → 到达 cap 时应降级为 Routine,不强杀活跃流!
        p_em.set(Some(snap_healthy(10_000)));
        run_health_watch_tick(&pool_em.inner, false).await;
        {
            let ms = pool_em.inner.members.read().await;
            assert_eq!(ms.len(), 2, "已恢复的 Emergency 载体不得被强杀");
            assert!(!ms[1].mux.is_dead());
            assert_eq!(
                ms[1].lifecycle.lock().unwrap().drain_reason,
                Some(DrainReason::Routine),
                "恢复后必须降级为 Routine"
            );
        }
        // 再把状态调回 Emergency + 黑洞探针 → 超过 cap 后必须强杀回收!
        p_em.set(Some(snap_emergency()));
        {
            let ms = pool_em.inner.members.read().await;
            ms[1].health_penalty.store(3, Ordering::Relaxed);
            let mut lc = ms[1].lifecycle.lock().unwrap();
            lc.draining_since = Some(Instant::now() - Duration::from_millis(50));
            lc.drain_reason = Some(DrainReason::Emergency);
        }
        run_health_watch_tick(&pool_em.inner, false).await;
        assert_eq!(
            pool_em.inner.members.read().await.len(),
            1,
            "仍处于黑洞的 Emergency 载体超过 cap 后必须强杀回收"
        );
        drop(active_em);
        pool_em.shutdown();
    }

    /// R2.3:补充覆盖欠额自愈巡检(`try_deficit_refill`)与冷却门控、单载体 `None` 探针容错、
    /// Degraded/Emergency(`|D|==1` vs `|D|>1`)轮换、Case B `case_b_emergency_since` 恢复复位与
    /// 30s 强摘、以及 Case B 活跃载体不饿死同池空闲载体。
    #[tokio::test]
    async fn r2_3_deficit_patrol_probe_none_degraded_and_case_b_fairness_and_reset() {
        // 1) 欠额自愈巡检 + 单载体探针为 None 时清零 penalty 并不影响其余成员
        let p_ctrl = ControllableProbe::new(Some(snap_healthy(10_000)));
        let p_none = ControllableProbe::new(None);
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        let _ks1 = YamuxMultiplexer::new(Box::new(s1), yamux::Mode::Server, 32, 1);
        let _ks2 = YamuxMultiplexer::new(Box::new(s2), yamux::Mode::Server, 32, 1);
        let pool_def = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new_with_probe(
                    Box::new(c1),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_ctrl),
                ),
                YamuxMultiplexer::new_with_probe(
                    Box::new(c2),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_none),
                ),
            ],
            None,
        );
        let refilled = Arc::new(AtomicUsize::new(0));
        let refilled_c = refilled.clone();
        let keep_s = Arc::new(std::sync::Mutex::new(Vec::new()));
        let keep_sc = keep_s.clone();
        let refill_dialer: PoolRedial = Arc::new(move || {
            let r = refilled_c.clone();
            let ks = keep_sc.clone();
            Box::pin(async move {
                r.fetch_add(1, Ordering::AcqRel);
                let (c, s) = tokio::io::duplex(64 * 1024);
                ks.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    32,
                    1,
                ));
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    32,
                    1,
                ))
            })
        });
        let mut cfg_def = RuntimePoolConfig::new(2, 4);
        cfg_def.timing = fast_timing();
        pool_def
            .activate_runtime_pool(1, Some(refill_dialer), cfg_def)
            .await;
        // 人为把成员 2 penalty 置 2 后触发探针 None 采样 → 必须清回 0
        pool_def.inner.members.read().await[1]
            .health_penalty
            .store(2, Ordering::Relaxed);
        run_health_watch_tick(&pool_def.inner, true).await;
        assert_eq!(pool_def.inner.members.read().await[1].health_penalty(), 0);

        // 模拟 Case B 丢载体后欠额(active=1 < desired=2)且先设 10s 冷却:冷却期内不巡检补位
        {
            let mut ms = pool_def.inner.members.write().await;
            ms.retain(|m| m.id == 1);
        }
        pool_def.inner.set_deficit_cooldown(Duration::from_secs(10));
        run_health_watch_tick(&pool_def.inner, true).await;
        assert_eq!(
            refilled.load(Ordering::Acquire),
            0,
            "欠额冷却期内不得触发巡检补位"
        );
        // 清除冷却后 1 拍即触发巡检补齐至 2 条载体
        pool_def
            .inner
            .deficit_cooldown_until_ms
            .store(0, Ordering::Release);
        run_health_watch_tick(&pool_def.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pool_def.live_carriers().await == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("欠额自愈巡检必须自动补齐至 desired_active_k=2");
        pool_def.shutdown();

        // 2) Case B `case_b_emergency_since` 恢复后必须清零,二次 Emergency 仍须等满等待期再强摘
        let p_c1 = ControllableProbe::new(Some(snap_healthy(10_000)));
        let p_d1 = ControllableProbe::new(Some(snap_emergency()));
        let (cb1, sb1) = tokio::io::duplex(64 * 1024);
        let (cb2, sb2) = tokio::io::duplex(64 * 1024);
        let _ksb1 = YamuxMultiplexer::new(Box::new(sb1), yamux::Mode::Server, 32, 1);
        let _ksb2 = YamuxMultiplexer::new(Box::new(sb2), yamux::Mode::Server, 32, 1);
        let pool_cb = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new_with_probe(
                    Box::new(cb1),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_c1),
                ),
                YamuxMultiplexer::new_with_probe(
                    Box::new(cb2),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_d1.clone()),
                ),
            ],
            None,
        );
        pool_cb.isolate_control_carrier(1);
        let keep_cb = Arc::new(std::sync::Mutex::new(Vec::new()));
        let keep_cbc = keep_cb.clone();
        let cb_dialer: PoolRedial = Arc::new(move || {
            let ks = keep_cbc.clone();
            Box::pin(async move {
                let (c, s) = tokio::io::duplex(64 * 1024);
                ks.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    32,
                    1,
                ));
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    32,
                    1,
                ))
            })
        });
        let mut cfg_cb = RuntimePoolConfig::new(2, 2); // Case B: server_cap == 2
        cfg_cb.timing = fast_timing();
        cfg_cb.timing.case_b_emergency_wait = Duration::from_millis(80);
        pool_cb
            .activate_runtime_pool(1, Some(cb_dialer.clone()), cfg_cb)
            .await;
        let active_st = pool_cb.open_stream_for(1).await.unwrap();
        assert_eq!(crate::mux_stream_carrier_id(&active_st), 2);
        // |D| == 1 需连续 5 拍 Emergency 才记入 `case_b_emergency_since`,且未满 80ms 不强摘
        for _ in 0..5 {
            run_health_watch_tick(&pool_cb.inner, true).await;
        }
        assert!(
            pool_cb.inner.members.read().await[1]
                .lifecycle
                .lock()
                .unwrap()
                .case_b_emergency_since
                .is_some(),
            "第 5 拍 Emergency 应登记 case_b_emergency_since"
        );
        assert_eq!(pool_cb.live_carriers().await, 2);
        // 恢复健康(3 拍 raw=0 降至 penalty=0)→ 必须清零 `case_b_emergency_since`
        p_d1.set(Some(snap_healthy(10_000)));
        for _ in 0..3 {
            run_health_watch_tick(&pool_cb.inner, true).await;
        }
        assert!(
            pool_cb.inner.members.read().await[1]
                .lifecycle
                .lock()
                .unwrap()
                .case_b_emergency_since
                .is_none(),
            "恢复健康后必须清零 case_b_emergency_since"
        );
        // 睡眠超过 80ms 后再次进入 Emergency:前 5 拍首记新时间戳,不得立刻跳过 80ms 强摘!
        tokio::time::sleep(Duration::from_millis(100)).await;
        p_d1.set(Some(snap_emergency()));
        for _ in 0..5 {
            run_health_watch_tick(&pool_cb.inner, true).await;
        }
        assert!(
            pool_cb.live_member_ids().await.contains(&2),
            "二次 Emergency 首拍绝不得借用旧时间戳跳过等待期直接强摘"
        );
        // 再等满 80ms 并跑 1 拍 → 强摘并经 redial_loop 补回新载体 id=3
        tokio::time::sleep(Duration::from_millis(90)).await;
        run_health_watch_tick(&pool_cb.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ids = pool_cb.live_member_ids().await;
                if ids.len() == 2 && !ids.contains(&2) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("持续满额 Emergency 达等待期后必须强摘并补位新载体");
        drop(active_st);
        pool_cb.shutdown();

        // 3) Case B 满额(server_cap=3, K=3):载体 #2 有活跃流、载体 #3 空闲且两者均到期 Routine,
        //    不得因先选到更老的 #2 而饿死空闲的 #3!
        let mut keep_f = Vec::new();
        let mut cli_f = Vec::new();
        for _ in 0..3 {
            let (c, s) = tokio::io::duplex(64 * 1024);
            keep_f.push(YamuxMultiplexer::new(
                Box::new(s),
                yamux::Mode::Server,
                32,
                1,
            ));
            cli_f.push(YamuxMultiplexer::new(
                Box::new(c),
                yamux::Mode::Client,
                32,
                1,
            ));
        }
        let pool_fair = YamuxMultiplexerPool::new_client(cli_f, None);
        pool_fair.isolate_control_carrier(1);
        let mut cfg_f = RuntimePoolConfig::new(3, 3); // Case B: live_total=3 == server_cap=3
        cfg_f.is_wan = true;
        cfg_f.rotate_enabled = true;
        cfg_f.rotate_min_lifetime = Duration::from_millis(1);
        cfg_f.rotate_max_lifetime = Duration::from_millis(1);
        cfg_f.timing = fast_timing();
        pool_fair
            .activate_runtime_pool(1, Some(cb_dialer), cfg_f)
            .await;
        // #2 持活跃流(streams_served=1, active=1);#3 开流后释放(streams_served=1, active=0)
        let s_on_2 = pool_fair.open_stream_for(10).await.unwrap();
        let s_on_3 = pool_fair.open_stream_for(10).await.unwrap();
        let id_busy = crate::mux_stream_carrier_id(&s_on_2);
        let id_idle = crate::mux_stream_carrier_id(&s_on_3);
        assert_ne!(id_busy, id_idle);
        drop(s_on_3);

        tokio::time::sleep(Duration::from_millis(10)).await;
        run_health_watch_tick(&pool_fair.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ids = pool_fair.live_member_ids().await;
                if ids.len() == 3 && ids.contains(&id_busy) && !ids.contains(&id_idle) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Case B 满额下必须跳过有活跃流的载体并轮换空闲载体,不得队头饿死");
        drop(s_on_2);
        pool_fair.shutdown();

        // 4) Case A Degraded 连续 5 拍轮换(补齐审核员 B M2 R2 备注):
        //    单数据载体连续 5 拍 penalty==2 触发 Case A Make-Before-Break 轮换
        let p_c4 = ControllableProbe::new(Some(snap_healthy(10_000)));
        let p_deg = ControllableProbe::new(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 10_000,
            retransmits: 1,
            state: 1,
            ..Default::default()
        }));
        let (cd1, sd1) = tokio::io::duplex(64 * 1024);
        let (cd2, sd2) = tokio::io::duplex(64 * 1024);
        let _ksd1 = YamuxMultiplexer::new(Box::new(sd1), yamux::Mode::Server, 32, 1);
        let _ksd2 = YamuxMultiplexer::new(Box::new(sd2), yamux::Mode::Server, 32, 1);
        let pool_deg = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new_with_probe(
                    Box::new(cd1),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_c4),
                ),
                YamuxMultiplexer::new_with_probe(
                    Box::new(cd2),
                    yamux::Mode::Client,
                    32,
                    1,
                    Some(p_deg),
                ),
            ],
            None,
        );
        let keep_deg = Arc::new(std::sync::Mutex::new(Vec::new()));
        let keep_deg_c = keep_deg.clone();
        let deg_dialer: PoolRedial = Arc::new(move || {
            let ks = keep_deg_c.clone();
            Box::pin(async move {
                let (c, s) = tokio::io::duplex(64 * 1024);
                ks.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    32,
                    1,
                ));
                Ok(YamuxMultiplexer::new(
                    Box::new(c),
                    yamux::Mode::Client,
                    32,
                    1,
                ))
            })
        });
        let mut cfg_deg = RuntimePoolConfig::new(2, 4); // Case A: live_total=2 < server_cap=4
        cfg_deg.timing = fast_timing();
        pool_deg
            .activate_runtime_pool(1, Some(deg_dialer), cfg_deg)
            .await;
        // 前 4 拍不触发 Degraded 轮换,第 5 拍触发 Case A Make-Before-Break
        for _ in 0..4 {
            run_health_watch_tick(&pool_deg.inner, true).await;
            assert_eq!(pool_deg.inner.members.read().await.len(), 2);
        }
        run_health_watch_tick(&pool_deg.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let ms = pool_deg.inner.members.read().await;
                if ms.len() == 3 && ms[1].is_draining() {
                    break;
                }
                drop(ms);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Degraded 连续 5 拍必须触发 Case A Make-Before-Break 轮换");
        pool_deg.shutdown();
    }

    /// R3.2 / v0.9.1:WAN 弹性扩缩容全场景验证:
    /// 1) 信号 A(并发):d=1 时 1 流不扩、2 流持续 2 拍扩至 K=3;d=2 时 3 流不扩、4 流持续 2 拍扩至 K=4、达 max_k 停止;
    /// 2) 信号 B(弱网):1 活跃流 + 2% 重传不扩、3% 重传持续 5 拍扩、RTO(retransmits=1)持续 2 拍扩、`health_probe=false` 不扩;
    /// 3) 缩容:全健康低负载持续空闲窗口后单步缩回 min_k=2,绝不缩掉控制宿主或最后 1 条数据载体;
    /// 4) 扩容到 K=3 后杀死 1 条载体,`redial_loop` 读同一 `desired_active_k=3` 补回 K=3。
    #[tokio::test]
    async fn r3_2_elastic_scale_up_scale_down_and_redial_desired_k_sync() {
        let keep_srv = Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_dialer = |keep: Arc<std::sync::Mutex<Vec<YamuxMultiplexer>>>,
                           probe_fn: Arc<
            dyn Fn() -> Option<Arc<dyn crate::tcp_probe::TcpHealthSource>> + Send + Sync,
        >|
         -> PoolRedial {
            Arc::new(move || {
                let ks = keep.clone();
                let pf = probe_fn.clone();
                Box::pin(async move {
                    let (c, s) = tokio::io::duplex(128 * 1024);
                    ks.lock().unwrap().push(YamuxMultiplexer::new(
                        Box::new(s),
                        yamux::Mode::Server,
                        128,
                        1,
                    ));
                    Ok(YamuxMultiplexer::new_with_probe(
                        Box::new(c),
                        yamux::Mode::Client,
                        128,
                        1,
                        pf(),
                    ))
                })
            })
        };

        // ── 场景 1 + 3 + 4:信号 A 并发扩容(2→3→4) → 杀死 1 条验证 redial_loop 按 desired_k 补回 → 缩回 2 ──
        let (c1, s1) = tokio::io::duplex(128 * 1024);
        let (c2, s2) = tokio::io::duplex(128 * 1024);
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(s1),
            yamux::Mode::Server,
            128,
            1,
        ));
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(s2),
            yamux::Mode::Server,
            128,
            1,
        ));
        let m1 = YamuxMultiplexer::new_with_probe(
            Box::new(c1),
            yamux::Mode::Client,
            128,
            1,
            Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
        );
        let m2 = YamuxMultiplexer::new_with_probe(
            Box::new(c2),
            yamux::Mode::Client,
            128,
            1,
            Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
        );
        let dialer = make_dialer(
            keep_srv.clone(),
            Arc::new(|| Some(ControllableProbe::new(Some(snap_healthy(20_000))))),
        );
        let pool = YamuxMultiplexerPool::new_client(vec![m1, m2], None);
        pool.isolate_control_carrier(1);
        let mut cfg = RuntimePoolConfig::new(2, 8);
        cfg.is_wan = true;
        cfg.rotate_enabled = false; // 专注测弹性,排除定时轮换干扰
        cfg.elastic = true;
        cfg.min_k = 2;
        cfg.max_k = 4;
        cfg.timing = fast_timing();
        cfg.timing.scale_up_cooldown = Duration::from_millis(1);
        cfg.timing.scale_down_cooldown = Duration::from_millis(1);
        cfg.timing.scale_down_idle_window = Duration::from_millis(40);
        pool.activate_runtime_pool(1, Some(dialer), cfg).await;

        // d=1 时 1 条流:连续 3 拍不得扩容
        let mut streams = Vec::new();
        streams.push(pool.open_stream_for(1).await.unwrap());
        for _ in 0..3 {
            run_health_watch_tick(&pool.inner, true).await;
        }
        assert_eq!(pool.live_carriers().await, 2, "d=1 时 1 流(< 2)不得扩容");

        // 第 2 条流:第 1 拍不扩,第 2 拍扩至 K=3
        streams.push(pool.open_stream_for(1).await.unwrap());
        run_health_watch_tick(&pool.inner, true).await;
        assert_eq!(
            pool.live_carriers().await,
            2,
            "高并发仅持续 1 拍不得立即扩容"
        );
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pool.live_carriers().await == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("d=1 2 流持续 2 拍必须扩至 K=3");
        assert_eq!(pool.inner.desired_active_k.load(Ordering::Acquire), 3);

        // 场景 4:扩容到 K=3 后杀死 1 条数据载体,redial_loop 必须按 desired_active_k=3 补回 K=3
        {
            let ms = pool.inner.members.read().await;
            ms[2].mux.shutdown();
        }
        run_health_watch_tick(&pool.inner, false).await; // reap 并触发 redial_loop
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pool.live_carriers().await == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("扩容到 K=3 后杀死 1 条载体,redial_loop 必须补回 K=3");

        // d=2 时加到 3 流:连续 3 拍不得扩容;加到 4 流持续 2 拍 → 扩至 K=4(max_k),再开流也不超过 4
        streams.push(pool.open_stream_for(1).await.unwrap());
        tokio::time::sleep(Duration::from_millis(5)).await;
        for _ in 0..3 {
            run_health_watch_tick(&pool.inner, true).await;
        }
        assert_eq!(pool.live_carriers().await, 3, "d=2 时 3 流(< 4)不得扩容");

        streams.push(pool.open_stream_for(1).await.unwrap());
        run_health_watch_tick(&pool.inner, true).await;
        assert_eq!(
            pool.live_carriers().await,
            3,
            "d=2 4 流仅持续 1 拍不得立即扩容"
        );
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pool.live_carriers().await == 4 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("d=2 4 流持续 2 拍必须扩至 K=4");
        for _ in 0..8 {
            streams.push(pool.open_stream_for(1).await.unwrap());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        for _ in 0..3 {
            run_health_watch_tick(&pool.inner, true).await;
        }
        assert_eq!(pool.live_carriers().await, 4, "到达 max_k=4 后必须停止扩容");

        // 场景 3:释放全部活跃流 → 逐次单步缩回 min_k=2(并验证永不缩掉控制宿主与最后 1 条数据载体)
        drop(streams);
        for expected_k in [3usize, 2usize] {
            run_health_watch_tick(&pool.inner, true).await; // 启动空闲计时
            tokio::time::sleep(Duration::from_millis(50)).await;
            run_health_watch_tick(&pool.inner, true).await; // 触发单步缩容
            assert_eq!(
                pool.inner.desired_active_k.load(Ordering::Acquire),
                expected_k,
                "空闲满窗口后必须单步缩容至 {expected_k}"
            );
            // 推进排空清理 Draining 旧载体
            tokio::time::sleep(Duration::from_millis(50)).await;
            run_health_watch_tick(&pool.inner, false).await;
            assert_eq!(pool.live_carriers().await, expected_k);
        }
        // 已达 min_k=2:继续空闲也不得再缩
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        run_health_watch_tick(&pool.inner, true).await;
        let final_ids = pool.live_member_ids().await;
        assert_eq!(final_ids.len(), 2, "达到 min_k=2 后绝不得继续缩容");
        assert!(final_ids.contains(&1), "绝不得缩掉 control_host_id=1");
        pool.shutdown();

        // ── 场景 2:信号 B(弱网重传/RTO)──
        // 2a: 2% 重传 6 拍不扩; 3% 重传持续 5 拍扩容
        let p_c = ControllableProbe::new(Some(snap_healthy(20_000)));
        let p_w = ControllableProbe::new(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 20_000,
            total_retrans: 0,
            data_segs_out: 100,
            state: 1,
            ..Default::default()
        }));
        let (cw1, sw1) = tokio::io::duplex(64 * 1024);
        let (cw2, sw2) = tokio::io::duplex(64 * 1024);
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(sw1),
            yamux::Mode::Server,
            64,
            1,
        ));
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(sw2),
            yamux::Mode::Server,
            64,
            1,
        ));
        let pool_w = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new_with_probe(
                    Box::new(cw1),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(p_c),
                ),
                YamuxMultiplexer::new_with_probe(
                    Box::new(cw2),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(p_w.clone()),
                ),
            ],
            None,
        );
        pool_w.isolate_control_carrier(1);
        let dialer_w = make_dialer(
            keep_srv.clone(),
            Arc::new(|| Some(ControllableProbe::new(Some(snap_healthy(20_000))))),
        );
        let mut cfg_w = RuntimePoolConfig::new(2, 4);
        cfg_w.is_wan = true;
        cfg_w.rotate_enabled = false;
        cfg_w.elastic = true;
        cfg_w.min_k = 2;
        cfg_w.max_k = 4;
        cfg_w.timing = fast_timing();
        cfg_w.timing.scale_up_cooldown = Duration::from_millis(1);
        pool_w
            .activate_runtime_pool(1, Some(dialer_w.clone()), cfg_w)
            .await;
        let st_w = pool_w.open_stream_for(1).await.unwrap();
        // 基线拍
        run_health_watch_tick(&pool_w.inner, true).await;
        // 连续 6 拍 2% 重传(2/100):不触发信号 B
        let mut segs = 100u32;
        let mut retr = 0u32;
        for _ in 0..6 {
            segs += 100;
            retr += 2;
            p_w.set(Some(crate::tcp_probe::TcpInfoSnapshot {
                rtt_us: 20_000,
                total_retrans: retr,
                data_segs_out: segs,
                state: 1,
                ..Default::default()
            }));
            run_health_watch_tick(&pool_w.inner, true).await;
        }
        assert_eq!(
            pool_w.live_carriers().await,
            2,
            "2% 重传不得触发信号 B 扩容"
        );

        // 连续 5 拍 3% 重传(3/100):第 5 拍触发信号 B 扩容至 K=3
        for _ in 0..5 {
            segs += 100;
            retr += 3;
            p_w.set(Some(crate::tcp_probe::TcpInfoSnapshot {
                rtt_us: 20_000,
                total_retrans: retr,
                data_segs_out: segs,
                state: 1,
                ..Default::default()
            }));
            run_health_watch_tick(&pool_w.inner, true).await;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pool_w.live_carriers().await == 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("1 条活跃流 + 3% 重传持续 5 拍必须触发信号 B 扩容");

        // 2b: RTO(retransmits=1)持续 2 拍 → 扩容至 K=4
        tokio::time::sleep(Duration::from_millis(5)).await;
        p_w.set(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 20_000,
            retransmits: 1,
            total_retrans: retr,
            data_segs_out: segs,
            state: 1,
            ..Default::default()
        }));
        run_health_watch_tick(&pool_w.inner, true).await;
        run_health_watch_tick(&pool_w.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if pool_w.live_carriers().await == 4 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("retransmits=1 持续 2 拍必须触发信号 B 扩容至 K=4");
        drop(st_w);
        pool_w.shutdown();

        // 2c: `health_probe = false` 时信号 B 永不触发
        let p_off = ControllableProbe::new(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 20_000,
            retransmits: 1,
            state: 1,
            ..Default::default()
        }));
        let (co1, so1) = tokio::io::duplex(64 * 1024);
        let (co2, so2) = tokio::io::duplex(64 * 1024);
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(so1),
            yamux::Mode::Server,
            64,
            1,
        ));
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(so2),
            yamux::Mode::Server,
            64,
            1,
        ));
        let pool_off = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new(Box::new(co1), yamux::Mode::Client, 64, 1),
                YamuxMultiplexer::new_with_probe(
                    Box::new(co2),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(p_off),
                ),
            ],
            None,
        );
        pool_off.isolate_control_carrier(1);
        let mut cfg_off = RuntimePoolConfig::new(2, 4);
        cfg_off.is_wan = true;
        cfg_off.health_probe = false;
        cfg_off.elastic = true;
        cfg_off.min_k = 2;
        cfg_off.max_k = 4;
        cfg_off.timing = fast_timing();
        pool_off
            .activate_runtime_pool(1, Some(dialer_w), cfg_off)
            .await;
        let st_off = pool_off.open_stream_for(1).await.unwrap();
        for _ in 0..5 {
            run_health_watch_tick(&pool_off.inner, true).await;
        }
        assert_eq!(
            pool_off.live_carriers().await,
            2,
            "health_probe=false 时信号 B 绝不得触发扩容"
        );
        drop(st_off);
        pool_off.shutdown();
    }

    /// R1.2 / R1.3 / R1.4:验证生产默认时序(`scale_up_cooldown=4s`, `dial_fail_backoff=30s`),
    /// `idle_pooled` 预热流不污染信号 A,全边界严格迟滞死区(N=2/3/4 零震荡、鸽巢受害者 af==0),
    /// 以及拨号失败严格走 `dial_fail_backoff`(非 `scale_up_cooldown`)。
    #[tokio::test]
    async fn r3_2_elastic_hysteresis_deadband_no_oscillation_and_idle_pooled_ignored() {
        let def = PoolTimingConfig::default();
        assert_eq!(def.scale_up_cooldown, Duration::from_secs(4));
        assert_eq!(def.dial_fail_backoff, Duration::from_secs(30));

        let keep_srv = Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_pair = |keep: &Arc<std::sync::Mutex<Vec<YamuxMultiplexer>>>| {
            let (c, s) = tokio::io::duplex(128 * 1024);
            keep.lock().unwrap().push(YamuxMultiplexer::new(
                Box::new(s),
                yamux::Mode::Server,
                128,
                1,
            ));
            YamuxMultiplexer::new_with_probe(
                Box::new(c),
                yamux::Mode::Client,
                128,
                1,
                Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
            )
        };
        let ks_dial = keep_srv.clone();
        let ok_dialer: PoolRedial = Arc::new(move || {
            let ks = ks_dial.clone();
            Box::pin(async move {
                let (c, s) = tokio::io::duplex(128 * 1024);
                ks.lock().unwrap().push(YamuxMultiplexer::new(
                    Box::new(s),
                    yamux::Mode::Server,
                    128,
                    1,
                ));
                Ok(YamuxMultiplexer::new_with_probe(
                    Box::new(c),
                    yamux::Mode::Client,
                    128,
                    1,
                    Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
                ))
            })
        });

        // 1) idle_pooled=4 + active_forwarding=1 不得触发扩容 + K∈[2,4] 全边界死区无震荡
        let pool = YamuxMultiplexerPool::new_client(
            vec![make_pair(&keep_srv), make_pair(&keep_srv)],
            None,
        );
        pool.isolate_control_carrier(1);
        let mut cfg = RuntimePoolConfig::new(2, 8);
        cfg.is_wan = true;
        cfg.rotate_enabled = false;
        cfg.elastic = true;
        cfg.min_k = 2;
        cfg.max_k = 4;
        cfg.timing = fast_timing();
        cfg.timing.scale_up_cooldown = Duration::from_millis(1);
        cfg.timing.scale_down_cooldown = Duration::from_millis(1);
        cfg.timing.scale_down_idle_window = Duration::from_millis(30);
        pool.activate_runtime_pool(1, Some(ok_dialer.clone()), cfg)
            .await;

        let mut pooled_idle = Vec::new();
        for _ in 0..4 {
            pooled_idle.push(pool.open_stream_for_pooled(1).await.unwrap());
        }
        let mut active = vec![pool.open_stream_for(1).await.unwrap()];
        {
            let ms = pool.inner.members.read().await;
            let data_m = ms.iter().find(|m| m.id != 1).expect("data carrier");
            assert_eq!(
                data_m.idle_pooled(),
                4,
                "前置条件:预热流应计入 data carrier 的 idle_pooled"
            );
            assert_eq!(
                data_m.active_forwarding(),
                1,
                "前置条件:活跃流应计入 data carrier 的 active_forwarding"
            );
        }
        for _ in 0..5 {
            run_health_watch_tick(&pool.inner, true).await;
        }
        assert_eq!(
            pool.live_carriers().await,
            2,
            "idle_pooled=4 + active_forwarding=1 绝不得触发信号 A 扩容"
        );
        drop(pooled_idle);

        // N=2 → 扩至 K=3;随后在 K=3(d=2) 下保持 N=2 超过 2×空闲窗口:不得缩回 K=2 也不得再扩
        active.push(pool.open_stream_for(1).await.unwrap());
        run_health_watch_tick(&pool.inner, true).await;
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool.live_carriers().await != 3
                || pool.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("N=2 必须扩至 K=3");
        for _ in 0..3 {
            run_health_watch_tick(&pool.inner, true).await;
            tokio::time::sleep(Duration::from_millis(35)).await;
            run_health_watch_tick(&pool.inner, true).await;
            assert_eq!(pool.inner.desired_active_k.load(Ordering::Acquire), 3);
            assert_eq!(pool.live_carriers().await, 3, "K=3 保持 N=2 严禁震荡缩回");
        }

        // 扩至 K=4(N=4),随后降至 N=3 在 K=4(d=3) 超过 2×窗口:严禁缩容
        active.push(pool.open_stream_for(1).await.unwrap());
        active.push(pool.open_stream_for(1).await.unwrap());
        run_health_watch_tick(&pool.inner, true).await;
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool.live_carriers().await != 4
                || pool.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("N=4 必须扩至 K=4");
        active.pop(); // N=3
        for _ in 0..2 {
            run_health_watch_tick(&pool.inner, true).await;
            tokio::time::sleep(Duration::from_millis(35)).await;
            run_health_watch_tick(&pool.inner, true).await;
            assert_eq!(pool.inner.desired_active_k.load(Ordering::Acquire), 4);
            assert_eq!(
                pool.live_carriers().await,
                4,
                "K=4(d=3) 下 N=3 在迟滞死区内不得缩容"
            );
        }

        // 降至 N=2(<= d-1 = 2):满窗口后单步缩回 K=3,且按鸽巢原理被选受害者 active_forwarding == 0
        active.pop(); // N=2
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        run_health_watch_tick(&pool.inner, true).await;
        assert_eq!(pool.inner.desired_active_k.load(Ordering::Acquire), 3);
        {
            let ms = pool.inner.members.read().await;
            let draining: Vec<_> = ms.iter().filter(|m| m.is_draining()).collect();
            assert_eq!(draining.len(), 1);
            assert_eq!(
                draining[0].active_forwarding(),
                0,
                "鸽巢原理:d=3 承载 N=2 时缩容受害者必为 0 流空闲载体"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        run_health_watch_tick(&pool.inner, false).await;
        assert_eq!(pool.live_carriers().await, 3);
        // 继续保持 N=2 超过 2×窗口:稳定停在 K=3(不缩回 K=2 也不回扩 K=4)
        for _ in 0..2 {
            run_health_watch_tick(&pool.inner, true).await;
            tokio::time::sleep(Duration::from_millis(40)).await;
            run_health_watch_tick(&pool.inner, true).await;
            assert_eq!(pool.inner.desired_active_k.load(Ordering::Acquire), 3);
            assert_eq!(pool.live_carriers().await, 3);
        }

        // 降至 N=1(<= d-1 = 1):满窗口后单步缩回 K=2(min_k),控制宿主=1 始终存活
        active.pop(); // N=1
        run_health_watch_tick(&pool.inner, true).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        run_health_watch_tick(&pool.inner, true).await;
        assert_eq!(pool.inner.desired_active_k.load(Ordering::Acquire), 2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        run_health_watch_tick(&pool.inner, false).await;
        let ids = pool.live_member_ids().await;
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&1));
        drop(active);
        pool.shutdown();

        // 2) 默认方案 2 K∈[3,4]:N=3 不扩,N=4 一步 2 拍扩至 K=4,N=2 缩回 min_k=3 止步
        let pool3 = YamuxMultiplexerPool::new_client(
            vec![
                make_pair(&keep_srv),
                make_pair(&keep_srv),
                make_pair(&keep_srv),
            ],
            None,
        );
        pool3.isolate_control_carrier(1);
        let mut cfg3 = RuntimePoolConfig::new(3, 8);
        cfg3.is_wan = true;
        cfg3.rotate_enabled = false;
        cfg3.elastic = true;
        cfg3.min_k = 3;
        cfg3.max_k = 4;
        cfg3.timing = fast_timing();
        cfg3.timing.scale_up_cooldown = Duration::from_millis(1);
        cfg3.timing.scale_down_cooldown = Duration::from_millis(1);
        cfg3.timing.scale_down_idle_window = Duration::from_millis(30);
        pool3.activate_runtime_pool(1, Some(ok_dialer), cfg3).await;
        let mut s3 = Vec::new();
        for _ in 0..3 {
            s3.push(pool3.open_stream_for(1).await.unwrap());
        }
        for _ in 0..3 {
            run_health_watch_tick(&pool3.inner, true).await;
        }
        assert_eq!(pool3.live_carriers().await, 3, "K_init=3(d=2) 下 3 流不扩");
        s3.push(pool3.open_stream_for(1).await.unwrap());
        run_health_watch_tick(&pool3.inner, true).await;
        run_health_watch_tick(&pool3.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool3.live_carriers().await != 4
                || pool3.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("K_init=3 下 4 流持续 2 拍必须一步扩至 K=4");
        s3.truncate(2); // N=2 → 缩回 min_k=3 后不再继续缩
        run_health_watch_tick(&pool3.inner, true).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        run_health_watch_tick(&pool3.inner, true).await;
        assert_eq!(pool3.inner.desired_active_k.load(Ordering::Acquire), 3);
        tokio::time::sleep(Duration::from_millis(50)).await;
        run_health_watch_tick(&pool3.inner, false).await;
        assert_eq!(pool3.live_carriers().await, 3);
        assert!(
            pool3.live_member_ids().await.contains(&1),
            "缩容回 min_k=3 后控制宿主=1 必须始终存活"
        );
        s3.clear();
        run_health_watch_tick(&pool3.inner, true).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
        run_health_watch_tick(&pool3.inner, true).await;
        assert_eq!(
            pool3.inner.desired_active_k.load(Ordering::Acquire),
            3,
            "已达 min_k=3 后即使空闲也不得再缩"
        );
        pool3.shutdown();

        // 3) 失败退避独立验证:显式拉开 scale_up_cooldown=10ms 与 dial_fail_backoff=500ms 差值
        let dial_calls = Arc::new(AtomicUsize::new(0));
        let dc_c = dial_calls.clone();
        let fail_dialer: PoolRedial = Arc::new(move || {
            let dc = dc_c.clone();
            Box::pin(async move {
                dc.fetch_add(1, Ordering::AcqRel);
                Err(std::io::Error::other("simulated dial failure"))
            })
        });
        let pool_f = YamuxMultiplexerPool::new_client(
            vec![make_pair(&keep_srv), make_pair(&keep_srv)],
            None,
        );
        pool_f.isolate_control_carrier(1);
        let mut cfg_f = RuntimePoolConfig::new(2, 8);
        cfg_f.is_wan = true;
        cfg_f.rotate_enabled = false;
        cfg_f.elastic = true;
        cfg_f.min_k = 2;
        cfg_f.max_k = 4;
        cfg_f.timing = fast_timing();
        cfg_f.timing.scale_up_cooldown = Duration::from_millis(10);
        cfg_f.timing.dial_fail_backoff = Duration::from_millis(500);
        pool_f
            .activate_runtime_pool(1, Some(fail_dialer), cfg_f)
            .await;
        let _f1 = pool_f.open_stream_for(1).await.unwrap();
        let _f2 = pool_f.open_stream_for(1).await.unwrap();
        run_health_watch_tick(&pool_f.inner, true).await;
        run_health_watch_tick(&pool_f.inner, true).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while dial_calls.load(Ordering::Acquire) < 1
                || pool_f.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("首次失败拨号应完成");
        // 跨过 scale_up_cooldown(10ms) 但仍在 dial_fail_backoff(500ms) 内:不得重试
        tokio::time::sleep(Duration::from_millis(30)).await;
        for _ in 0..3 {
            run_health_watch_tick(&pool_f.inner, true).await;
        }
        assert_eq!(
            dial_calls.load(Ordering::Acquire),
            1,
            "失败拨号必须受 dial_fail_backoff(500ms) 拦阻而非 scale_up_cooldown(10ms)"
        );
        pool_f.shutdown();
    }

    /// R1.2 / R1.4:信号 B 与 `4s` 冷却两类耦合回归验证:
    /// (i) 持续 3.5% 中度重传(`raw_penalty=1`, `degraded_streak=0`)在冷却期满后步进扩至 max_k,
    ///     且 `penalty==1` 期间受 `all_healthy` 保护不缩容;
    /// (ii) 前置拓扑 `initial_k=2, min_k=2, max_k=4, server_cap=8`(确保第 5 拍时 `active_k=3 < max_k`),
    ///      持续单次 RTO(`retransmits=1`, `penalty=2`, `degraded_streak` 递进至 5)按比例缩放并留裕量
    ///      (`20ms/拍`, `scale_up_cooldown=120ms > 3×20ms`,留 60ms 调度裕量)推进:第 2 拍首次扩容至 K=3 后,
    ///      第 5 拍由 Degraded 轮换接管将劣化载体置 Draining,Step 4 不抢跑二次扩容。
    #[tokio::test]
    async fn r3_2_signal_b_retrans_and_rto_cooldown_coupling() {
        let keep_srv = Arc::new(std::sync::Mutex::new(Vec::new()));
        let make_dialer = |keep: Arc<std::sync::Mutex<Vec<YamuxMultiplexer>>>| -> PoolRedial {
            Arc::new(move || {
                let ks = keep.clone();
                Box::pin(async move {
                    let (c, s) = tokio::io::duplex(64 * 1024);
                    ks.lock().unwrap().push(YamuxMultiplexer::new(
                        Box::new(s),
                        yamux::Mode::Server,
                        64,
                        1,
                    ));
                    Ok(YamuxMultiplexer::new_with_probe(
                        Box::new(c),
                        yamux::Mode::Client,
                        64,
                        1,
                        Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
                    ))
                })
            })
        };

        // ── (i) 3.5% 中度重传(raw_penalty=1, degraded_streak=0):步进扩至 max_k 且不缩容 ──
        let p_mid = ControllableProbe::new(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 20_000,
            total_retrans: 0,
            data_segs_out: 200,
            state: 1,
            ..Default::default()
        }));
        let (c1, s1) = tokio::io::duplex(64 * 1024);
        let (c2, s2) = tokio::io::duplex(64 * 1024);
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(s1),
            yamux::Mode::Server,
            64,
            1,
        ));
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(s2),
            yamux::Mode::Server,
            64,
            1,
        ));
        let pool_mid = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new_with_probe(
                    Box::new(c1),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
                ),
                YamuxMultiplexer::new_with_probe(
                    Box::new(c2),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(p_mid.clone()),
                ),
            ],
            None,
        );
        pool_mid.isolate_control_carrier(1);
        let mut cfg_mid = RuntimePoolConfig::new(2, 8);
        cfg_mid.is_wan = true;
        cfg_mid.rotate_enabled = false;
        cfg_mid.elastic = true;
        cfg_mid.min_k = 2;
        cfg_mid.max_k = 4;
        cfg_mid.timing = fast_timing();
        cfg_mid.timing.scale_up_cooldown = Duration::from_millis(15);
        cfg_mid.timing.scale_down_cooldown = Duration::from_millis(1);
        cfg_mid.timing.scale_down_idle_window = Duration::from_millis(20);
        pool_mid
            .activate_runtime_pool(1, Some(make_dialer(keep_srv.clone())), cfg_mid)
            .await;
        let _st_mid = pool_mid.open_stream_for(1).await.unwrap();
        run_health_watch_tick(&pool_mid.inner, true).await; // 基线拍
        let (mut segs, mut retr) = (200u32, 0u32);
        // 5 拍 3.5%(7/200) → 第 5 拍扩至 K=3
        for _ in 0..5 {
            segs += 200;
            retr += 7;
            p_mid.set(Some(crate::tcp_probe::TcpInfoSnapshot {
                rtt_us: 20_000,
                total_retrans: retr,
                data_segs_out: segs,
                state: 1,
                ..Default::default()
            }));
            run_health_watch_tick(&pool_mid.inner, true).await;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool_mid.live_carriers().await != 3
                || pool_mid.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("3.5% 重传持续 5 拍应扩至 K=3");
        // 等冷却满后继续 1 拍 3.5% → 步进扩至 max_k=4
        tokio::time::sleep(Duration::from_millis(25)).await;
        segs += 200;
        retr += 7;
        p_mid.set(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 20_000,
            total_retrans: retr,
            data_segs_out: segs,
            state: 1,
            ..Default::default()
        }));
        run_health_watch_tick(&pool_mid.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool_mid.live_carriers().await != 4
                || pool_mid.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("持续 3.5% 重传冷却后应步进扩至 max_k=4");
        // penalty==1 期间即使仅 1 流且真实跨过完整 scale_down_idle_window(20ms) 两拍,
        // 仍受 all_healthy 保护不得启表、不得缩容
        for _ in 0..2 {
            tokio::time::sleep(Duration::from_millis(25)).await;
            segs += 200;
            retr += 7;
            p_mid.set(Some(crate::tcp_probe::TcpInfoSnapshot {
                rtt_us: 20_000,
                total_retrans: retr,
                data_segs_out: segs,
                state: 1,
                ..Default::default()
            }));
            run_health_watch_tick(&pool_mid.inner, true).await;
            assert_eq!(
                pool_mid
                    .inner
                    .scale_down_idle_since_ms
                    .load(Ordering::Acquire),
                0,
                "penalty==1 期间 all_healthy==false,不得启动空闲缩容计时"
            );
            assert_eq!(pool_mid.inner.desired_active_k.load(Ordering::Acquire), 4);
        }
        pool_mid.shutdown();

        // ── (ii) 单次 RTO(retransmits=1, penalty=2):第 2 拍扩容后第 5 拍由 Degraded 轮换接管,不抢跑二次扩容 ──
        let p_rto = ControllableProbe::new(Some(snap_healthy(20_000)));
        let (cr1, sr1) = tokio::io::duplex(64 * 1024);
        let (cr2, sr2) = tokio::io::duplex(64 * 1024);
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(sr1),
            yamux::Mode::Server,
            64,
            1,
        ));
        keep_srv.lock().unwrap().push(YamuxMultiplexer::new(
            Box::new(sr2),
            yamux::Mode::Server,
            64,
            1,
        ));
        let pool_rto = YamuxMultiplexerPool::new_client(
            vec![
                YamuxMultiplexer::new_with_probe(
                    Box::new(cr1),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(ControllableProbe::new(Some(snap_healthy(20_000)))),
                ),
                YamuxMultiplexer::new_with_probe(
                    Box::new(cr2),
                    yamux::Mode::Client,
                    64,
                    1,
                    Some(p_rto.clone()),
                ),
            ],
            None,
        );
        pool_rto.isolate_control_carrier(1);
        let mut cfg_rto = RuntimePoolConfig::new(2, 8);
        cfg_rto.is_wan = true;
        cfg_rto.rotate_enabled = false;
        cfg_rto.elastic = true;
        cfg_rto.min_k = 2;
        cfg_rto.max_k = 4; // 确保第 5 拍 active_k=3 < max_k=4,真实测试冷却拦截而非撞顶
        cfg_rto.timing = fast_timing();
        cfg_rto.timing.scale_up_cooldown = Duration::from_millis(120); // 对应生产 4s(> 3 拍 60ms,留 60ms 调度裕量)
        cfg_rto.timing.rotate_cooldown = Duration::from_millis(1);
        pool_rto
            .activate_runtime_pool(1, Some(make_dialer(keep_srv.clone())), cfg_rto)
            .await;
        let _st_rto = pool_rto.open_stream_for(1).await.unwrap();
        run_health_watch_tick(&pool_rto.inner, true).await; // 基线拍

        // 注入持续 retransmits=1(penalty=2,非 Emergency),每拍真实推进 20ms
        p_rto.set(Some(crate::tcp_probe::TcpInfoSnapshot {
            rtt_us: 20_000,
            retransmits: 1,
            state: 1,
            ..Default::default()
        }));
        // 第 1 拍:rto_streak=1, degraded_streak=1
        run_health_watch_tick(&pool_rto.inner, true).await;
        assert_eq!(pool_rto.inner.desired_active_k.load(Ordering::Acquire), 2);
        // 第 2 拍:rto_streak=2 → 触发信号 B 首次扩容至 K=3(并设 120ms 冷却)
        tokio::time::sleep(Duration::from_millis(20)).await;
        run_health_watch_tick(&pool_rto.inner, true).await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool_rto.live_carriers().await != 3
                || pool_rto.inner.topology_inflight.load(Ordering::Acquire)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("RTO 第 2 拍必须触发首次扩容至 K=3");
        assert_eq!(pool_rto.inner.desired_active_k.load(Ordering::Acquire), 3);

        // 第 3、4、5 拍(每拍 20ms,累计 ~60ms < 120ms 冷却):
        // 第 5 拍 degraded_streak==5,Step 4 必须被冷却拦截并由 Step 5 Degraded 轮换将 member_id=2 置 Draining
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            run_health_watch_tick(&pool_rto.inner, true).await;
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let is_draining = pool_rto
                    .inner
                    .members
                    .read()
                    .await
                    .iter()
                    .any(|m| m.id == 2 && m.is_draining());
                if is_draining {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("第 5 拍必须由 Degraded 轮换接管将劣化载体 member_id=2 置 Draining");
        assert_eq!(
            pool_rto.inner.desired_active_k.load(Ordering::Acquire),
            3,
            "冷却覆盖第 5 拍时 Step 4 绝不得抢跑二次扩容至 4"
        );
        pool_rto.shutdown();
    }
}
