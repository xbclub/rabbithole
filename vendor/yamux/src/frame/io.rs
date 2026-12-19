// Copyright (c) 2019 Parity Technologies (UK) Ltd.
//
// Licensed under the Apache License, Version 2.0 or MIT license, at your option.
//
// A copy of the Apache License, Version 2.0 is included in the software as
// LICENSE-APACHE and a copy of the MIT license is included as
// LICENSE-MIT. You may also obtain a copy of the Apache License, Version 2.0, at
// https://www.apache.org/licenses/LICENSE-2.0, or the MIT license, at
// https://opensource.org/licenses/MIT, at your option.

//! 零拷贝改造说明(rabbithole vendor):
//!
//! * 写侧:帧头(12B)+帧体通过 [`Writev2::poll_write2`] 合并下发
//!   (载体实现可用 `writev` 单 syscall);帧体来自 `crate::pool` 池化缓冲,
//!   写穿后归还。round-5 §3 起 Sink 持批队列([`WriteState::Batch`]):
//!   多帧聚合为一次 [`Writev2::poll_writev`] 多段写出,把"每帧一次
//!   writev"降为"每批一次 syscall"。
//! * 读侧:staging `BytesMut` 批量接收,一次 read 可含多帧;帧体以
//!   `BytesMut::split_to(...).freeze()` 零拷贝切片交付,消除逐帧
//!   `vec![0; body_len]` 的分配+清零。

use super::{
    header::{self, HeaderDecodeError},
    Frame,
};
use crate::connection::Id;
use bytes::{Buf, BufMut, BytesMut};
use futures::{prelude::*, ready};
use std::{
    collections::VecDeque,
    fmt,
    io::{self, IoSlice},
    pin::Pin,
    task::{Context, Poll},
};

/// Maximum Yamux frame body length
///
/// Limits the amount of bytes a remote can cause the local node to allocate at once when reading.
///
/// Chosen based on intuition in past iterations.
pub(crate) const MAX_FRAME_BODY_LEN: usize = crate::MIB;

/// staging 一次读入的最小预留(批量接收窗口;一次 read 可解出多帧)。
///
/// round-8 三机消融实测(2026-10-17,benchmark/runs/tcp-multiflow-frp-20261015/
/// ab/REPORT-round8.md):提升至 256KiB 在 ×16 上行(臂间噪声 ±0.1% 的
/// 稳定方向)造成 -4.0% 确凿回退——单轮 poll 的读窗口拉长 4 倍,每流
/// WU 窗口更新回程被推迟,流控信用回路时延增大(Round-7 批时序回退同类
/// 机制)。READ_RESERVE 保持 64KiB;接收侧 syscall 削减的探索须另寻
/// 不阻塞 WU 回程节奏的形态。
const READ_RESERVE: usize = 64 * 1024;

/// Staging 批量接收池化初始容量(68 KiB = 64 KiB + 4 KiB 帧头/页对齐余量,
/// 与 `crate::pool::SMALL_CLASS` 一致,单帧 64 KiB 独占底盘且与 `UpReader(64 KiB)`
/// 100% 互通,杜绝 260 KiB 大底盘被多流切分后乱序释放无法回池导致的 mimalloc 膨胀)。
const STAGING_POOL_CAP: usize = crate::pool::SMALL_CLASS;

/// 小帧 copy-out 阈值(≤ READ_RESERVE)。goal-repair C1:帧体不完整时
/// staging 按 `missing.max(READ_RESERVE)` 预留,交错大帧会驱动 backing
/// 扩容迁移;若小帧仍以零拷贝切片交付,未消费的小切片会把整段
/// (不断增长的)staging backing 钉在驻留里。阈值内帧体改为精确小分配,
/// 大帧保留零拷贝切片(转发主力路径不受影响)。
const SMALL_FRAME_COPY: usize = 4 * 1024;

/// 跨帧批量写的聚合上限——帧数(round-5 §3.2;round-7 扩至 64)。一次
/// `poll_writev` 最多聚合队列中的 [`MAX_BATCH_FRAMES`] 帧;发送半按同一
/// 上限连续取帧入队(§3.3)。64 = 1MiB/64KiB 的 16 满帧留足余量:64KiB
/// 主力帧由字节上限先封顶,小帧(4KiB 控制交错)场景才由本上限封顶,
/// 得以更深聚合。
pub(crate) const MAX_BATCH_FRAMES: usize = 64;

/// 跨帧批量写的聚合上限——字节(round-5 §3.2;round-7 扩至 1MiB)。只约束
/// 聚合:队列为空时单帧无条件入队,单帧可超此值。1MiB 在 64KiB 帧
/// (应用层 CHUNK_CAP 步进,转发主力形态)下完整容纳 16 满帧——单批覆盖
/// 16 流;256KiB 上限下同形态 4 帧即止(帧数利用率 25%),16 流需 4 次
/// writev。
/// round-24:`RH_MAX_BATCH_BYTES` 可覆盖单批字节上限(默认 1MiB)。
///
/// 实测(§42.28):载体 `tb`(发送缓冲)仅 87KB,而单次 writev 写 65KiB
/// 后缓冲只剩 22KB,下一次写必然 EAGAIN。strace 显示约 50% 的 writev
/// 直接返回 EAGAIN —— 一半的写调用被浪费。
///
/// 用 env 验证较小上限(如 32KiB)能否降低 EAGAIN 率;默认保持 1MiB
/// 以维持既有批量语义(测试断言 16×64KiB 合批)。
pub(crate) fn max_batch_bytes() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("RH_MAX_BATCH_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| (4 * 1024..=1024 * 1024).contains(n))
            .unwrap_or(MAX_BATCH_BYTES)
    })
}

pub(crate) const MAX_BATCH_BYTES: usize = 1024 * 1024;

/// 一次 `poll_writev` 的段数上限(§3.2;round-7 随帧数上限扩至 129)。
/// 半写中的 current 至多贡献 2 段(帧头余段 + 帧体),队列后续每帧 ≤2 段
/// (帧头 + 非空帧体):current 1 段 + 64 帧 × 2 = 129;current 2 段时只
/// 容得下 63 帧。栈上 IoSlice 数组 129 × 16B ≈ 2KB,远低于 Linux
/// IOV_MAX=1024。
const MAX_WRITEV_SEGMENTS: usize = 129;

/// 两段缓冲合并写出。
///
/// 由载体侧实现:支持向量写出的 IO 用 `writev` 一次下发(a 为帧头、b 为帧体),
/// 不支持时退化为顺序写。返回值语义与 `poll_write` 一致:针对 a+b 拼接视图
/// 本次写出的字节数;a 为空时只写 b,b 为空时只写 a。
pub trait Writev2: AsyncWrite {
    fn poll_write2(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        a: &[u8],
        b: &[u8],
    ) -> Poll<io::Result<usize>>;

    /// 多段批量写出(round-5 §3.1):返回针对 `bufs` 拼接视图本次写出的
    /// 字节数,部分写出由调用方按返回值推进偏移后重拼剩余段。
    ///
    /// 默认实现:顺序退化——每次只写出前两个非空段,经 [`Self::poll_write2`]
    /// 下发(a/b 契约是纯字节拼接视图,不假定帧边界,跨帧两段同样合法)。
    /// 只实现了 `poll_write2` 的旧载体由此零改动即可编译,且保持原
    /// "每帧一次两段写"的 syscall 形态不回退;真正的多段向量写由载体
    /// 覆盖(`YamuxCarrier` → `poll_write_vectored`、`SplitSocket` 取锁后
    /// 委托内层)。全空段 → `Ok(0)`,本模块 Sink 保证不以全空段调用。
    fn poll_writev(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let mut it = bufs.iter().filter(|b| !b.is_empty());
        match (it.next(), it.next()) {
            (Some(a), Some(b)) => self.poll_write2(cx, &a[..], &b[..]),
            (Some(a), None) => self.poll_write2(cx, &a[..], &[]),
            (None, _) => Poll::Ready(Ok(0)),
        }
    }

    /// P2-2: 载体是否支持直接读入未初始化缓冲(免去 Staging 零填 memset)。
    fn supports_read_uninit(&self) -> bool {
        false
    }

    /// P2-2: 直接读入未初始化缓冲。仅在 `supports_read_uninit() == true` 时被调用。
    /// 实现者必须保证返回 `Poll::Ready(Ok(n))` 时 `buf[..n]` 已全部初始化。
    fn poll_read_uninit(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut [std::mem::MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        unreachable!("poll_read_uninit called when supports_read_uninit() == false")
    }
}

/// 顺序写出适配器:把 [`Writev2`] 实现为「先 a 后 b」的两段顺序写。
/// yamux 内部测试与不支持向量写的载体使用。
/// (上游 parity 导出,rabbithole crates/ 内零使用;C8/D5 口径保留。)
pub struct Sequential<T>(pub T);

impl<T: AsyncRead + Unpin> AsyncRead for Sequential<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Sequential<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }
    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_close(cx)
    }
}

impl<T: AsyncWrite + Unpin> Writev2 for Sequential<T> {
    fn poll_write2(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        a: &[u8],
        b: &[u8],
    ) -> Poll<io::Result<usize>> {
        let inner = &mut self.get_mut().0;
        if !a.is_empty() {
            Pin::new(inner).poll_write(cx, a)
        } else {
            Pin::new(inner).poll_write(cx, b)
        }
    }
}

/// A [`Stream`] and writer of [`Frame`] values.
pub(crate) struct Io<T> {
    id: Id,
    io: T,
    read: Staging,
    write_state: WriteState,
    /// 发送批队列——**常驻**,跨批复用容量。
    ///
    /// round-30:原实现把队列内嵌在 `WriteState::Batch` 里,批写穿后
    /// `write_state = Init` 使整个 `VecDeque` 被 drop,下一批首帧再
    /// `VecDeque::with_capacity(MAX_BATCH_FRAMES)` 重建。批频率约
    /// 100~200 次/s(§42),即每秒 100~200 次分配+释放。
    ///
    /// 提升为常驻字段后:批写穿只清空元素、保留容量,下批直接 push。
    queue: VecDeque<PendingFrame>,
    /// 半写中的帧(`offset < wire_len`);`None` 时下一轮自队首取。
    current: Option<PendingFrame>,
    /// `current` 的已写偏移(跨帧头/帧体边界计)。
    offset: usize,
}

/// 接收 staging:批量读入 + 零拷贝帧体切片。
///
/// 初始化不变量:`[0, zeroed)` 相对当前 buf 起点已初始化,且恒有
/// `zeroed >= buf.len()`;自管扩容后更强:`zeroed == buf.capacity()`
/// (advance/split_to 同步递减两者,bytes 源码 `advance_unchecked` 亦
/// 同步 `cap -= k`)。向底层 IO 暴露空闲区前,先把将写区间零填,
/// 使「未初始化内存 → `&mut [u8]`」的转换满足 futures `AsyncRead`
/// 的缓冲契约(调用方传入的切片必须已初始化)。
struct Staging {
    buf: BytesMut,
    zeroed: usize,
    /// R2 测试缝:本实例累计零填字节数(仅 cfg(test) 读写;全局静态
    /// 会被并行测试互踩,实例字段无此问题)。
    #[cfg(test)]
    fill_bytes: std::sync::atomic::AtomicUsize,
}

impl Staging {
    fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            zeroed: 0,
            #[cfg(test)]
            fill_bytes: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn len(&self) -> usize {
        self.buf.len()
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// 容量不足时**自管扩容**:不用 `BytesMut::reserve`。
    ///
    /// bytes 1.12.1 的 reserve 内部有三种搬移形态:同分配指针复位
    /// (reclaim)、同指针原地扩容、换新分配。前两种保留空闲区原有
    /// 零填,第三种只保留 [0, len)——但三者对外都表现为 capacity 变
    /// 化,无法凭 ptr/cap 区分(realloc 可原地同指针,fresh alloc 可
    /// 落在更低地址),水位只能重置回 len,稳态回到「每读 1 字节补
    /// 1 字节 memset、写脏的 cacheline 随即被内核拷贝覆盖」。
    ///
    /// 自管扩容把不确定性消除(见上:C-1 的 reclaim 可见性理由)。
    ///
    /// R2(2026-10):预零填改**懒填**。修前每次重建整段 memset 新容量
    /// —— 对 64KiB 零拷贝主力帧,split_to 每帧携走容量 → 每帧重建,
    /// 整段预填退化成每帧一次全容量 memset,「零填 ≈2× 峰值容量有界」
    /// 的主张只在容量保留形态(小帧 copy-out)下成立。懒填后不变量
    /// 放宽为 `len ≤ zeroed ≤ capacity`:搬迁前缀本就初始化(是真实
    /// 数据),新空闲区由 zeroed_spare 在**实际读入时**按需填 ——
    /// 零填总量只随实际读入字节数增长,不再随预留容量增长。底层是
    /// futures 的 AsyncRead(签名要求已初始化切片),每读入字节至少
    /// 初始化一次是 API 地板;懒填消除的是「预留了但没读」的整段。
    fn reserve(&mut self, additional: usize) {
        let cap = self.buf.capacity();
        let len = self.buf.len();
        if cap - len >= additional {
            // 容量足够:BytesMut::reserve 短路返回,无任何搬移,水位保持。
            return;
        }
        let required = len.saturating_add(additional);
        // 若此前切出的帧体切片均已释放(独占底层缓冲),先尝试原地 try_reclaim
        // 复卷到缓冲起点并保留原 260KiB 底盘,免去出池/归池及 mimalloc 大页
        // 跨线程反复 purge + 4KiB 缺页;若底盘曾因超大帧扩到 > STAGING_POOL_CAP
        // 而当前只需常规容量,则不继续钉住超大块,回落到常规 STAGING_POOL_CAP 分配。
        if self.buf.try_reclaim(additional)
            && (self.buf.capacity() <= STAGING_POOL_CAP || required > STAGING_POOL_CAP)
        {
            self.zeroed = len;
            return;
        }
        let new_cap = if required <= STAGING_POOL_CAP && additional >= READ_RESERVE {
            // 请求本身装得进标准 STAGING_POOL_CAP(260KiB):直接取标准档,
            // 避免旧 cap*2 把正常切分尾或超大底盘回落误顶至 520KiB。
            STAGING_POOL_CAP
        } else {
            let raw_cap = if additional >= READ_RESERVE {
                required.max(cap.saturating_mul(2)).max(STAGING_POOL_CAP)
            } else {
                required.max(cap.saturating_mul(2))
            };
            if raw_cap <= STAGING_POOL_CAP {
                raw_cap
            } else if raw_cap <= STAGING_POOL_CAP * 2 {
                STAGING_POOL_CAP * 2
            } else {
                // 向上对齐至 4 KiB 页边界(无溢出),避免被 split_to 截断的 cap*2 制造碎片容量
                raw_cap.checked_next_multiple_of(4096).unwrap_or(raw_cap)
            }
        };
        let mut nb = if new_cap >= 16 * 1024 {
            crate::pool::get(new_cap)
        } else {
            BytesMut::with_capacity(new_cap)
        };
        nb.extend_from_slice(&self.buf);
        self.buf = nb;
        self.zeroed = len;
    }

    /// P2-2: 返回空闲区前至多 `want` 字节的未初始化切片,供 `poll_read_uninit`
    /// 直接写入(免去零填 memset)。
    fn uninit_spare(&mut self, want: usize) -> &mut [std::mem::MaybeUninit<u8>] {
        let spare = self.buf.spare_capacity_mut();
        let take = want.min(spare.len());
        &mut spare[..take]
    }

    /// 确保空闲区前 `want` 字节已初始化,返回该可写切片
    /// (实际长度受当前空闲容量截断,≥0)。
    fn zeroed_spare(&mut self, want: usize) -> &mut [u8] {
        let len = self.buf.len();
        let fill_from = self.zeroed;
        let spare = self.buf.spare_capacity_mut();
        let take = want.min(spare.len());
        let ptr = spare.as_mut_ptr();
        if fill_from < len + take {
            for b in &mut spare[fill_from - len..take] {
                *b = std::mem::MaybeUninit::new(0);
            }
            #[cfg(test)]
            {
                self.fill_bytes
                    .fetch_add(len + take - fill_from, std::sync::atomic::Ordering::Relaxed);
            }
            self.zeroed = len + take;
        }
        // SAFETY: [len, len+take) ⊆ [0, zeroed) 已初始化(上面刚保证),
        // 构造 &mut [u8] 不违反初始化契约。
        #[allow(unsafe_code)]
        unsafe {
            std::slice::from_raw_parts_mut(ptr.cast::<u8>(), take)
        }
    }

    /// 消费前缀 k 字节(帧头/帧体边界推进)。
    fn advance(&mut self, k: usize) {
        self.buf.advance(k);
        self.zeroed -= k;
    }

    /// 取出前缀 k 字节为帧体。
    /// 小帧(≤ SMALL_FRAME_COPY)copy-out 为精确独立分配,避免未消费的
    /// 小切片钉住 staging backing(C1);大帧保持零拷贝切片。
    fn take_body(&mut self, k: usize) -> bytes::Bytes {
        if k <= SMALL_FRAME_COPY {
            let mut b = BytesMut::with_capacity(k);
            b.extend_from_slice(&self.buf[..k]);
            self.advance(k);
            b.freeze()
        } else {
            self.split_to(k)
        }
    }

    /// 取出前缀 k 字节为零拷贝帧体。
    fn split_to(&mut self, k: usize) -> bytes::Bytes {
        let body = self.buf.split_to(k).freeze();
        self.zeroed -= k;
        body
    }

    /// 读入 n 字节后推进长度(bytes 官方 IO 扩展模式;n ≤ 已初始化区间)。
    fn appended(&mut self, n: usize) {
        #[allow(unsafe_code)]
        unsafe {
            self.buf.advance_mut(n);
        }
    }

    /// P2-2: 通过未初始化空闲切片读入 n 字节后推进长度并同步已初始化水位
    /// (载体已按 `Writev2::poll_read_uninit` 契约初始化前 n 字节)。
    fn appended_uninit(&mut self, n: usize) {
        #[allow(unsafe_code)]
        unsafe {
            self.buf.advance_mut(n);
        }
        if self.zeroed < self.buf.len() {
            self.zeroed = self.buf.len();
        }
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> Io<T> {
    pub(crate) fn new(id: Id, io: T) -> Self {
        Io {
            id,
            io,
            read: Staging::new(),
            write_state: WriteState::Init,
            queue: VecDeque::with_capacity(MAX_BATCH_FRAMES),
            current: None,
            offset: 0,
        }
    }
    /// 批量写出队列 + current,直至全部写穿(`Ready(Ok)`)/ 载体 Pending
    /// (半写状态原地保留)/ 写错误(调用方置 Poisoned)。
    ///
    /// 每轮聚合:current 自 `offset` 起的余段 + 队列中后续 ≤
    /// [`MAX_BATCH_FRAMES`] 帧,总段数 ≤ [`MAX_WRITEV_SEGMENTS`],一次
    /// `poll_writev`;写出 n 字节后先烧穿 current 余段、再逐帧核销队列,
    /// 落在帧中间的位置成为新的 current/offset。帧不会跨 writev 拆分
    /// 核销——单帧(含超 [`MAX_BATCH_BYTES`] 的)整帧归属一个 current。
    fn poll_write_batch(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>
    where
        T: Writev2 + Unpin,
    {
        if !matches!(self.write_state, WriteState::Batch) {
            // Init / Poisoned 由调用方处理,不该到达这里
            return Poll::Ready(Ok(()));
        }
        let Self {
            io,
            queue,
            current,
            offset,
            ..
        } = self;
        loop {
            if current.is_none() {
                match queue.pop_front() {
                    Some(f) => {
                        *current = Some(f);
                        *offset = 0;
                    }
                    None => return Poll::Ready(Ok(())),
                }
            }
            let cur = current.as_ref().expect("current set above");
            let cur_total = cur.wire_len();
            debug_assert!(*offset < cur_total, "current must have unwritten bytes");

            // 拼段:current 余段(帧头余段 + 帧体 / 仅帧体余段)+ 队列后续帧
            let mut slices = [IoSlice::new(&[]); MAX_WRITEV_SEGMENTS];
            let mut nsegs = 0usize;
            let mut total = 0usize;
            {
                let (a, b) = if *offset < header::HEADER_SIZE {
                    (&cur.header[*offset..], &cur.body[..])
                } else {
                    (&cur.header[..0], &cur.body[*offset - header::HEADER_SIZE..])
                };
                for s in [a, b] {
                    if !s.is_empty() {
                        slices[nsegs] = IoSlice::new(s);
                        nsegs += 1;
                        total += s.len();
                    }
                }
            }
            for (appended, f) in queue.iter().enumerate() {
                if appended >= MAX_BATCH_FRAMES {
                    break;
                }
                let need = 1 + usize::from(!f.body.is_empty());
                if nsegs + need > MAX_WRITEV_SEGMENTS {
                    break;
                }
                slices[nsegs] = IoSlice::new(&f.header);
                nsegs += 1;
                if !f.body.is_empty() {
                    slices[nsegs] = IoSlice::new(&f.body);
                    nsegs += 1;
                }
                total += f.wire_len();
            }

            let n = match Pin::new(&mut *io).poll_writev(cx, &slices[..nsegs]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                }
                Poll::Ready(Ok(n)) => n,
            };
            if n > total {
                let err = io::Error::other(format!(
                    "Writer returned invalid write count n={n}: exceeds offered {total}"
                ));
                return Poll::Ready(Err(err));
            }

            // 跨帧推进:先 current 余段,再逐帧核销队列
            let cur_left = cur_total - *offset;
            if n < cur_left {
                *offset += n;
                continue;
            }
            let mut rem = n - cur_left;
            recycle_body(current.take().expect("current set above").body);
            *offset = 0;
            while rem > 0 {
                let ft = queue
                    .front()
                    .expect("writev count is bounded by offered bytes")
                    .wire_len();
                if rem >= ft {
                    recycle_body(queue.pop_front().expect("front checked").body);
                    rem -= ft;
                } else {
                    *current = queue.pop_front();
                    *offset = rem;
                    rem = 0;
                }
            }
            // 就绪状态下继续写剩余批(队列空且无半写时下一轮返回 Ok)
        }
    }
}

/// 已编码待写帧:12B 帧头 + 帧体(所有权自 [`Frame`] 转入,写穿后归池)。
struct PendingFrame {
    header: [u8; header::HEADER_SIZE],
    body: bytes::Bytes,
}

impl PendingFrame {
    /// 线上总字节(帧头 + 帧体)。
    fn wire_len(&self) -> usize {
        header::HEADER_SIZE + self.body.len()
    }
}

/// The stages of writing `Frame`s.
///
/// round-5 §3.2 批队列:`start_send` 只入队;`poll_ready` 把半写中的
/// `current` 余段与队列后续帧拼成 IoSlice 数组一次 [`Writev2::poll_writev`]
/// 写出,按返回字节跨帧推进 `offset`,写穿的帧体归池。`Ready(Ok)` 仅当
/// 队列 + current 全部写穿(→ `Init`);载体 Pending 时半写状态原地保留;
/// 写错误 → `Poisoned`(B4:此后拒绝新帧,原始 IO 错误向上传播)。
enum WriteState {
    /// 队列空且无半写。
    Init,
    /// 有批在途(队列与半写状态在 `Io` 的常驻字段里)。
    Batch,
    Poisoned,
}

impl fmt::Debug for WriteState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            WriteState::Init => f.write_str("(WriteState::Init)"),
            WriteState::Batch => f.write_str("(WriteState::Batch)"),
            WriteState::Poisoned => f.write_str("(WriteState::Poisoned)"),
        }
    }
}

/// 帧写穿:池化帧体按值取回归还(引用计数不为 1 时自然释放)。
fn recycle_body(body: bytes::Bytes) {
    if let Ok(mut bm) = body.try_into_mut() {
        bm.clear();
        crate::pool::put(bm);
    }
}

fn poisoned_error() -> io::Error {
    io::Error::other("Sink is in poisoned state due to previous write error")
}

impl<T> Sink<Frame<()>> for Io<T>
where
    T: AsyncRead + AsyncWrite + Unpin + Writev2,
{
    type Error = io::Error;

    /// `Ready(Ok)` 仅当队列 + current 全部写穿(§3.2 Sink 契约):批量
    /// 入队的调用方由此得到背压——载体阻塞时半写状态保留并返回
    /// Pending(载体写 waker 已武装),不会再接受新帧。
    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = Pin::into_inner(self);
        log::trace!("{}: write: {:?}", this.id, this.write_state);
        match this.write_state {
            WriteState::Init => Poll::Ready(Ok(())),
            WriteState::Batch => match this.poll_write_batch(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(e)) => {
                    this.write_state = WriteState::Poisoned;
                    Poll::Ready(Err(e))
                }
                Poll::Ready(Ok(())) => {
                    // round-30:批写穿后只清空元素、**保留容量**。
                    // 下批首帧直接 push_back,不再 with_capacity 重建。
                    debug_assert!(this.queue.is_empty(), "batch drained but queue non-empty");
                    this.current = None;
                    this.offset = 0;
                    this.write_state = WriteState::Init;
                    Poll::Ready(Ok(()))
                }
            },
            WriteState::Poisoned => Poll::Ready(Err(poisoned_error())),
        }
    }

    /// 入队(编码 12B 帧头,帧体所有权转入);聚合上限由调用方按
    /// [`MAX_BATCH_FRAMES`] / [`MAX_BATCH_BYTES`] 控制入队节奏,本方法
    /// 不拒绝超限入队(Sink 契约下调用方每 `poll_ready` Ready 后的入队
    /// 批自然有界)。
    fn start_send(self: Pin<&mut Self>, f: Frame<()>) -> Result<(), Self::Error> {
        let this = Pin::into_inner(self);
        // B4:写错误已置 Poisoned 后必须拒绝新帧——无条件接受会覆盖
        // 半写状态,使帧边界错乱(前帧残段 + 新帧拼接破坏线协议)。
        if matches!(this.write_state, WriteState::Poisoned) {
            return Err(poisoned_error());
        }
        let frame = PendingFrame {
            header: header::encode(&f.header),
            body: f.body,
        };
        // round-30:队列常驻,不再每批重建。
        this.queue.push_back(frame);
        if !matches!(this.write_state, WriteState::Batch) {
            // 首批:重置半写状态(队列已在上一批排空时 clear 过)
            this.current = None;
            this.offset = 0;
            this.write_state = WriteState::Batch;
        }
        Ok(())
    }

    /// 整队写穿后才 flush 载体(未排空前 Pending)。
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = Pin::into_inner(self);
        ready!(this.poll_ready_unpin(cx))?;
        Pin::new(&mut this.io).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = Pin::into_inner(self);
        ready!(this.poll_ready_unpin(cx))?;
        Pin::new(&mut this.io).poll_close(cx)
    }
}

fn spare_empty_pending<E>(cx: &mut Context<'_>) -> Poll<Option<Result<Frame<()>, E>>> {
    // reserve 后仍无空闲(理论不可达):自唤醒让出,避免
    // 无 waker 的 Pending 挂死,也不自旋
    if crate::sched_diag::enabled() {
        crate::sched_diag::on_spare_empty();
    }
    cx.waker().wake_by_ref();
    Poll::Pending
}

impl<T: AsyncRead + AsyncWrite + Unpin + Writev2> Stream for Io<T> {
    type Item = Result<Frame<()>, FrameDecodeError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        loop {
            // 1) staging 中已有完整帧则直接交付(零拷贝切片)
            let read_limit = if this.read.len() >= header::HEADER_SIZE {
                let hdr = {
                    let bytes: &[u8; header::HEADER_SIZE] = this.read.buf[..header::HEADER_SIZE]
                        .try_into()
                        .expect("length checked above");
                    match header::decode(bytes) {
                        Ok(hd) => hd,
                        Err(e) => return Poll::Ready(Some(Err(e.into()))),
                    }
                };
                log::trace!("{}: read: {}", this.id, hdr);

                if hdr.tag() != header::Tag::Data {
                    this.read.advance(header::HEADER_SIZE);
                    return Poll::Ready(Some(Ok(Frame::new(hdr))));
                }

                let body_len = hdr.len().val() as usize;
                if body_len > MAX_FRAME_BODY_LEN {
                    return Poll::Ready(Some(Err(FrameDecodeError::FrameTooLarge(body_len))));
                }

                if this.read.len() - header::HEADER_SIZE >= body_len {
                    this.read.advance(header::HEADER_SIZE);
                    let body = this.read.take_body(body_len);
                    return Poll::Ready(Some(Ok(Frame { header: hdr, body })));
                }
                // 帧体不完整:优先完整预留 `need = missing.max(READ_RESERVE)` 保证每次
                // `poll_read` 至少有 64KiB 批量读取窗口;仅当 `reserve(need)` 会撑破
                // `STAGING_POOL_CAP`(例如 256KiB 大帧尾段)且当前底盘剩余空间 `spare >= missing`
                // 时原地读完当前帧,避免触发 520KiB 扩容与整帧 memcpy。
                let missing = body_len - (this.read.len() - header::HEADER_SIZE);
                let need = missing.max(READ_RESERVE);
                let spare = this.read.buf.capacity() - this.read.len();
                if spare >= need {
                    need
                } else if spare >= missing
                    && this.read.len().saturating_add(need) > STAGING_POOL_CAP
                {
                    spare
                } else {
                    this.read.reserve(need);
                    need
                }
            } else {
                // 帧头不完整(或 staging 空):批量预留
                this.read.reserve(READ_RESERVE);
                READ_RESERVE
            };

            // 2) 从底层读入 staging 空闲区:支持 uninit 时直读未初始化内存,
            // 否则按需零填后走 AsyncRead::poll_read。单次读上限严格钳制在
            // read_limit(稳态 64KiB),守住 round-8 WU 信用回路节奏。
            let n = if this.io.supports_read_uninit() {
                let spare = this.read.uninit_spare(read_limit);
                if spare.is_empty() {
                    return spare_empty_pending(cx);
                }
                match ready!(Pin::new(&mut this.io).poll_read_uninit(cx, spare)) {
                    Ok(0) => 0,
                    Ok(n) => {
                        this.read.appended_uninit(n);
                        n
                    }
                    Err(e) => return Poll::Ready(Some(Err(FrameDecodeError::Io(e)))),
                }
            } else {
                let spare = this.read.zeroed_spare(read_limit);
                if spare.is_empty() {
                    return spare_empty_pending(cx);
                }
                match ready!(Pin::new(&mut this.io).poll_read(cx, spare)) {
                    Ok(0) => 0,
                    Ok(n) => {
                        this.read.appended(n);
                        n
                    }
                    Err(e) => return Poll::Ready(Some(Err(FrameDecodeError::Io(e)))),
                }
            };
            if n == 0 {
                // EOF:staging 干净(帧边界)= 正常关闭;残留半帧 = 协议错
                if this.read.is_empty() {
                    return Poll::Ready(None);
                }
                let e = FrameDecodeError::Io(io::ErrorKind::UnexpectedEof.into());
                return Poll::Ready(Some(Err(e)));
            }
        }
    }
}

/// Possible errors while decoding a message frame.
#[non_exhaustive]
#[derive(Debug)]
pub enum FrameDecodeError {
    /// An I/O error.
    Io(io::Error),
    /// Decoding the frame header failed.
    Header(HeaderDecodeError),
    /// A data frame body length is larger than the configured maximum.
    FrameTooLarge(usize),
}

impl std::fmt::Display for FrameDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            FrameDecodeError::Io(e) => write!(f, "i/o error: {e}"),
            FrameDecodeError::Header(e) => write!(f, "decode error: {e}"),
            FrameDecodeError::FrameTooLarge(n) => write!(f, "frame body is too large ({n})"),
        }
    }
}

impl std::error::Error for FrameDecodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FrameDecodeError::Io(e) => Some(e),
            FrameDecodeError::Header(e) => Some(e),
            FrameDecodeError::FrameTooLarge(_) => None,
        }
    }
}

impl From<std::io::Error> for FrameDecodeError {
    fn from(e: std::io::Error) -> Self {
        FrameDecodeError::Io(e)
    }
}

impl From<HeaderDecodeError> for FrameDecodeError {
    fn from(e: HeaderDecodeError) -> Self {
        FrameDecodeError::Header(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::header::StreamId;
    use quickcheck::{Arbitrary, Gen, QuickCheck};
    use rand::RngCore;

    impl Arbitrary for Frame<()> {
        fn arbitrary(g: &mut Gen) -> Self {
            let mut header: header::Header<()> = Arbitrary::arbitrary(g);
            let body = if header.tag() == header::Tag::Data {
                header.set_len(header.len().val() % 4096);
                let mut b = vec![0; header.len().val() as usize];
                rand::thread_rng().fill_bytes(&mut b);
                b.into()
            } else {
                bytes::Bytes::new()
            };
            Frame { header, body }
        }
    }

    #[test]
    fn encode_decode_identity() {
        fn property(f: Frame<()>) -> bool {
            futures::executor::block_on(async move {
                let id = crate::connection::Id::next();
                let cursor = futures::io::Cursor::new(Vec::new());
                let mut io = Io::new(id, Sequential(cursor));
                if io.send(f.clone()).await.is_err() {
                    return false;
                }
                if io.flush().await.is_err() {
                    return false;
                }
                io.io.0.set_position(0);
                if let Ok(Some(x)) = io.try_next().await {
                    x == f
                } else {
                    false
                }
            })
        }

        QuickCheck::new()
            .tests(10_000)
            .quickcheck(property as fn(Frame<()>) -> bool)
    }

    /// 写侧恒定失败的载体。
    struct FailingWriter;

    impl AsyncRead for FailingWriter {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for FailingWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::other("mock-io-write-failure")))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// B4(红→绿):写错误之后 sink 必须 Poisoned——poll_ready 持续 Err,
    /// start_send 拒绝新帧,不得覆盖半写状态后继续接受帧。
    #[test]
    fn write_error_poisons_sink() {
        let mut io = Io::new(crate::connection::Id::next(), Sequential(FailingWriter));

        let frame: Frame<()> = Frame::data(StreamId::new(1), bytes::Bytes::from_static(b"x"))
            .unwrap()
            .into();
        // 先排入一帧(start_send 在无前一帧时合法)
        Sink::start_send(Pin::new(&mut io), frame).expect("start_send with idle sink");

        let w = futures::task::noop_waker();
        let mut cx = Context::from_waker(&w);
        // 写穿尝试 → 载体写失败 → poll_ready 返回 Err
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Err(e)) => {
                assert!(
                    e.to_string().contains("mock-io-write-failure"),
                    "original io error must propagate, got: {e}"
                );
            }
            other => panic!("poll_ready after write error must be Ready(Err), got {other:?}"),
        }
        // Poisoned 持续:再次 poll_ready 仍 Err
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Err(_)) => {}
            other => panic!("poisoned sink must stay Err, got {other:?}"),
        }
        // start_send 必须拒绝(B4 修复点:修复前无条件接受并覆盖 Poisoned)
        let frame2: Frame<()> = Frame::data(StreamId::new(3), bytes::Bytes::from_static(b"y"))
            .unwrap()
            .into();
        assert!(
            Sink::start_send(Pin::new(&mut io), frame2).is_err(),
            "start_send must reject frames after a write error (B4)"
        );
    }

    /// 读侧按脚本逐块返回(支持部分读)、写侧收集的载体。
    struct ScriptedIo {
        blocks: std::collections::VecDeque<Vec<u8>>,
        cur: Vec<u8>,
        off: usize,
        written: Vec<u8>,
    }

    impl AsyncRead for ScriptedIo {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            if this.off >= this.cur.len() {
                this.cur = this.blocks.pop_front().unwrap_or_default();
                this.off = 0;
            }
            if this.off < this.cur.len() {
                let n = (this.cur.len() - this.off).min(buf.len());
                buf[..n].copy_from_slice(&this.cur[this.off..this.off + n]);
                this.off += n;
                return Poll::Ready(Ok(n));
            }
            Poll::Ready(Ok(0))
        }
    }

    impl AsyncWrite for ScriptedIo {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.get_mut().written.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl Writev2 for ScriptedIo {
        fn poll_write2(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            a: &[u8],
            b: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            this.written.extend_from_slice(a);
            this.written.extend_from_slice(b);
            let _ = cx;
            Poll::Ready(Ok(a.len() + b.len()))
        }
    }

    /// C1(红→绿):小帧帧体必须 copy-out 交付——未消费的小帧切片
    /// 不得钉住整个 staging backing(交错大帧扩容下驻留无界放大)。
    /// 判据:小帧 body 独占分配(try_into_mut 成功);
    /// 大帧 body 保持零拷贝切片(try_into_mut 失败,与 staging 共享)。
    #[test]
    fn staging_small_frame_bounded() {
        const M: usize = 32;
        let big = vec![7u8; 256 * 1024];
        let mut blocks = std::collections::VecDeque::new();
        let mut small_payloads = Vec::new();
        for i in 0..M {
            // 小帧:1B 数据
            let mut h = header::Header::data(StreamId::new((i + 1) as u32), 1);
            h.syn();
            small_payloads.push(i as u8 + 0xA0);
            let mut blk = header::encode(&h).to_vec();
            blk.push(i as u8 + 0xA0);
            blocks.push_back(blk);
            // 大帧:触发 staging reserve 扩容,使 backing 迁移
            let mut h = header::Header::data(StreamId::new((i + 1) as u32), big.len() as u32);
            h.syn();
            let mut blk = header::encode(&h).to_vec();
            blk.extend_from_slice(&big);
            blocks.push_back(blk);
        }

        let mut io = Io::new(
            crate::connection::Id::next(),
            ScriptedIo {
                blocks,
                cur: Vec::new(),
                off: 0,
                written: Vec::new(),
            },
        );

        let mut small_bodies = Vec::new();
        let mut saw_big = false;
        while let Some(mut frame) = futures::executor::block_on(io.try_next()).unwrap() {
            if frame.header().tag() == header::Tag::Data && frame.body.len() == 1 {
                small_bodies.push(std::mem::take(&mut frame.body));
            } else if frame.body.len() == big.len() {
                let body = std::mem::take(&mut frame.body);
                // 大帧保持零拷贝:与 staging backing 共享,不可 try_into_mut
                assert!(
                    body.try_into_mut().is_err(),
                    "large frames must stay zero-copy slices of the staging buffer"
                );
                saw_big = true;
            }
        }
        assert_eq!(small_bodies.len(), M, "all small frames must be delivered");
        assert!(saw_big, "large frames must be delivered");
        // C1 判据(容量口径):小帧交付后的可变缓冲容量必须处于
        // 精确小分配量级——不得是 staging backing(64KiB 量级)。
        // 交错大帧驱动 reserve 扩容后,零拷贝小切片要么与 staging
        // 共享 backing(try_into_mut Err),要么独占旧 backing
        // (try_into_mut Ok 但 capacity ~READ_RESERVE 量级)——两者都把
        // 1B 载荷钉在 64KiB+ 驻留上;M 个未消费小帧的总驻留无界放大。
        let mut max_small_cap = 0usize;
        for (i, b) in small_bodies.iter_mut().enumerate() {
            assert_eq!(&b[..], &[small_payloads[i]], "payload must round-trip");
            let bm = match std::mem::take(b).try_into_mut() {
                Ok(bm) => bm,
                Err(_) => panic!(
                    "small frame body still shares the staging backing (C1): copy-out expected"
                ),
            };
            assert!(
                bm.capacity() <= SMALL_FRAME_COPY * 2,
                "small frame body pins a {}-byte backing (C1 unbounded residency)",
                bm.capacity()
            );
            max_small_cap = max_small_cap.max(bm.capacity());
        }
        assert!(
            max_small_cap > 0,
            "small bodies must be independently owned"
        );
    }

    /// C-1/R2(任务书):水位不变量 + 扩容保真。
    ///
    /// R2 后不变量放宽为 `len ≤ zeroed ≤ capacity`(懒填:新空闲区
    /// 按需初始化);判据:任意操作序列后水位落在区间内,且已初始化
    /// 前缀在消费/扩容交错下数据保真。修前(C-1)的 bug 是水位被
    /// reclaim 误重置回 len → 已零填区被反复重填。
    #[test]
    fn staging_watermark_invariant_and_growth_fidelity() {
        let mut st = Staging::new();
        st.reserve(64);
        assert!(st.zeroed >= st.buf.len() && st.zeroed <= st.buf.capacity());

        // 模拟一轮读+消费:读入 40 字节,消费 12(帧头+小帧体)
        let s = st.zeroed_spare(40);
        s.copy_from_slice(&[0xA5u8; 40]);
        st.appended(40);
        st.take_body(12);
        assert!(st.zeroed >= st.buf.len() && st.zeroed <= st.buf.capacity());

        // 消费到接近清空后再扩容(触发自管重建):数据保真
        st.take_body(st.len() - 1); // 只留 1 字节
        st.reserve(1024); // 容量不足 → 重建
        assert_eq!(&st.buf[..1], &[0xA5], "扩容搬迁必须保真");
        assert!(st.zeroed >= st.buf.len() && st.zeroed <= st.buf.capacity());
        // 懒填:重建后空闲区尚未初始化,水位 == len;按需取用时才填
        assert_eq!(st.zeroed, st.buf.len(), "懒填:重建后水位应停在 len");
        let spare = st.zeroed_spare(8);
        assert_eq!(spare.len(), 8);
        assert_eq!(st.zeroed, st.buf.len() + 8, "按需推进");
    }

    /// R2(任务书):零填总量只随**实际读入字节数**增长,不随预留容量
    /// 增长。修前(reserve 整段预填):预留 1MiB 即使只读 100 字节,
    /// 零填也是 1MiB;且 64KiB 零拷贝主力帧每帧重建 → 每帧一次全容量
    /// memset。懒填后:读多少填多少。计数经 cfg(test) 缝观测。
    #[test]
    fn r2_zero_fill_tracks_bytes_read_not_reserved_capacity() {
        use std::sync::atomic::Ordering::Relaxed;
        // 预留远大于实际读入(1MiB vs 100B):零填必须只计读入量
        let mut st = Staging::new();
        st.reserve(1024 * 1024);
        let s = st.zeroed_spare(100);
        s.copy_from_slice(&[1u8; 100]);
        st.appended(100);
        assert_eq!(
            st.fill_bytes.load(Relaxed),
            100,
            "零填量必须等于实际读入量,不得预填预留区"
        );

        // 64KiB 主力帧连续流:零填 ≤ 帧数据总量(修前每帧 ≥ 全容量,
        // 且任何一次大预留都会整段 memset)
        let mut st2 = Staging::new();
        let mut delivered = 0usize;
        for i in 1..=16u8 {
            let p = vec![i; 64 * 1024];
            st2.reserve(p.len().saturating_sub(st2.buf.capacity() - st2.buf.len()) + 1);
            // 经真实读入形态写入(zeroed_spare → copy → appended,
            // 与 poll_read 路径一致;不得用 extend_from_slice 绕过水位)
            let mut off = 0;
            while off < p.len() {
                // 精确请求剩余量:零填量必须恰等于本次读入(生产读路径
                // 以 usize::MAX 提供整个空闲区,未读部分留待下次复用、
                // 不重复填 —— 摊销后同样只随读入量增长)
                let want = p.len() - off;
                let s = st2.zeroed_spare(want);
                let n = s.len();
                assert!(n > 0 && n <= want, "reserve 后必须能提供剩余量");
                s[..n].copy_from_slice(&p[off..off + n]);
                st2.appended(n);
                off += n;
            }
            let body = st2.take_body(p.len());
            assert_eq!(&body[..], &p[..], "帧 {i} 逐字节保真");
            delivered += p.len();
        }
        let delta2 = st2.fill_bytes.load(Relaxed);
        // 上界断言:零填总量不得超过实际读入总量(修前每帧重建都
        // 整段预填新容量,含未读 slack,稳态 ≥ 容量总量)。
        assert!(
            delta2 <= delivered,
            "零填总量 {delta2} 不得超过实际读入 {delivered}"
        );
    }

    // ===== round-5 §5.4 跨帧批量写(Sink 级:WriteState::Batch 契约)=====

    /// 批量写测试载体:`blocked` → 恒 Pending(载体阻塞);`chunk` → 每次
    /// writev 至多写出 chunk 字节(0 = 不限);`pend_after_write` → 每次
    /// 成功写后下一次调用 Pending 一次(半写状态跨 Pending 保留的驱动);
    /// `fail_after = Some(k)` → 第 k 次成功写之后恒 Err。计 writev 成功
    /// 次数与载体 flush 次数。读侧恒 Pending。
    #[derive(Default)]
    struct BatchState {
        written: Vec<u8>,
        blocked: bool,
        chunk: usize,
        pend_after_write: bool,
        pend_next: bool,
        fail_after: Option<usize>,
        writev_calls: usize,
        flush_calls: usize,
    }

    struct BatchIo(std::rc::Rc<std::cell::RefCell<BatchState>>);

    impl BatchIo {
        fn new(st: BatchState) -> (Self, std::rc::Rc<std::cell::RefCell<BatchState>>) {
            let st = std::rc::Rc::new(std::cell::RefCell::new(st));
            (BatchIo(st.clone()), st)
        }
    }

    impl AsyncRead for BatchIo {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for BatchIo {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Writev2::poll_writev(self, cx, &[IoSlice::new(buf)])
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.0.borrow_mut().flush_calls += 1;
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl Writev2 for BatchIo {
        fn poll_write2(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            a: &[u8],
            b: &[u8],
        ) -> Poll<io::Result<usize>> {
            Writev2::poll_writev(self, cx, &[IoSlice::new(a), IoSlice::new(b)])
        }

        fn poll_writev(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let mut st = self.0.borrow_mut();
            if st.blocked {
                return Poll::Pending; // noop waker 驱动:测试手动复 poll
            }
            if let Some(k) = st.fail_after {
                if st.writev_calls >= k {
                    return Poll::Ready(Err(io::Error::other("mock-batch-write-failure")));
                }
            }
            if st.pend_next {
                st.pend_next = false;
                return Poll::Pending;
            }
            st.writev_calls += 1;
            let mut budget = if st.chunk == 0 { usize::MAX } else { st.chunk };
            let mut n = 0;
            for b in bufs {
                let take = b.len().min(budget);
                st.written.extend_from_slice(&b[..take]);
                n += take;
                budget -= take;
                if budget == 0 {
                    break;
                }
            }
            if st.pend_after_write {
                st.pend_next = true;
            }
            Poll::Ready(Ok(n))
        }
    }

    fn data_frame(id: u32, body: Vec<u8>) -> Frame<()> {
        Frame::data(StreamId::new(id), body.into()).unwrap().into()
    }

    /// 帧的线上编码(12B 帧头 + 帧体)。
    fn encode_frame(f: &Frame<()>) -> Vec<u8> {
        let mut v = header::encode(&f.header).to_vec();
        v.extend_from_slice(&f.body);
        v
    }

    fn batch_cx() -> Context<'static> {
        Context::from_waker(Box::leak(Box::new(futures::task::noop_waker())))
    }

    /// T-B2:部分写推进——载体每次只收 10B 且每次成功后 Pending 一次,
    /// 跨帧头/帧体边界与帧边界多轮推进后全帧写穿、字节零错(含空帧体
    /// Data、非 Data 控制帧、4KiB 帧的混合批)。Pending 轮数 = 成功写
    /// 次数 − 1:每轮 Pending 前恰有进展,半写状态跨 Pending 原地保留。
    #[test]
    fn batch_partial_write_advances_across_frames() {
        let (carrier, st) = BatchIo::new(BatchState {
            chunk: 10,
            pend_after_write: true,
            ..Default::default()
        });
        let mut io = Io::new(crate::connection::Id::next(), carrier);
        let mut cx = batch_cx();

        let frames: Vec<Frame<()>> = vec![
            data_frame(1, Vec::new()),
            data_frame(3, vec![0xA1; 100]),
            Frame::window_update(StreamId::new(5), 7).into(),
            data_frame(7, vec![0xB2; 4096]),
        ];
        let expected: Vec<u8> = frames.iter().flat_map(encode_frame).collect();

        assert!(
            Sink::poll_ready(Pin::new(&mut io), &mut cx).is_ready(),
            "idle sink must be ready"
        );
        for f in frames {
            Sink::start_send(Pin::new(&mut io), f).expect("enqueue");
        }
        let mut pending_rounds = 0usize;
        loop {
            match Sink::poll_flush(Pin::new(&mut io), &mut cx) {
                Poll::Ready(Ok(())) => break,
                Poll::Pending => {
                    pending_rounds += 1;
                    assert!(pending_rounds < 10_000, "flush must converge");
                }
                Poll::Ready(Err(e)) => panic!("unexpected write error: {e}"),
            }
        }
        let st = st.borrow();
        assert_eq!(
            st.written, expected,
            "bytes on the wire must equal frame order"
        );
        let calls = expected.len().div_ceil(10);
        assert_eq!(
            st.writev_calls, calls,
            "every successful writev must take exactly the 10B chunk"
        );
        assert_eq!(
            pending_rounds,
            calls - 1,
            "each Pending must be preceded by progress (state kept across Pending)"
        );
    }

    /// T-B3:背压——16 帧入队后载体阻塞 → poll_ready Pending(不接受
    /// 新帧);写穿后 Ready。写穿时 16 帧聚合为**一次** writev(帧数、段数
    /// 均在 [`MAX_BATCH_FRAMES`] / `MAX_WRITEV_SEGMENTS` 内);第二阶段
    /// `MAX_BATCH_FRAMES + 1` 帧 → 恰 2 次 writev:段数上限 = 1 + 2 ×
    /// MAX_BATCH_FRAMES,current 占 2 段时一次只容 MAX_BATCH_FRAMES 帧,
    /// 末帧落到下一次。
    #[test]
    fn batch_backpressure_pending_until_drained() {
        let (carrier, st) = BatchIo::new(BatchState {
            blocked: true,
            ..Default::default()
        });
        let mut io = Io::new(crate::connection::Id::next(), carrier);
        let mut cx = batch_cx();

        let frames: Vec<Frame<()>> = (0..16u8).map(|i| data_frame(1, vec![i; 4096])).collect();
        let expected: Vec<u8> = frames.iter().flat_map(encode_frame).collect();
        assert!(Sink::poll_ready(Pin::new(&mut io), &mut cx).is_ready());
        for f in frames {
            Sink::start_send(Pin::new(&mut io), f).expect("enqueue");
        }
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Pending => {}
            other => panic!("full queue on a blocked carrier must be Pending, got {other:?}"),
        }
        assert!(
            st.borrow().written.is_empty(),
            "nothing leaves a blocked carrier"
        );

        st.borrow_mut().blocked = false;
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Ok(())) => {}
            other => panic!("drained queue must be Ready, got {other:?}"),
        }
        assert_eq!(
            st.borrow().written,
            expected,
            "all 16 frames written in order"
        );
        assert_eq!(
            st.borrow().writev_calls,
            1,
            "16 queued frames must coalesce into a single writev"
        );

        // 第二阶段:MAX_BATCH_FRAMES + 1 帧 → 2 次 writev(帧数/段数上限
        // 把前 MAX_BATCH_FRAMES 帧封进第一次,末帧独立成批)
        st.borrow_mut().written.clear();
        st.borrow_mut().writev_calls = 0;
        let frames: Vec<Frame<()>> = (0..MAX_BATCH_FRAMES + 1)
            .map(|i| data_frame(3, vec![(i & 0xFF) as u8; 1024]))
            .collect();
        let expected: Vec<u8> = frames.iter().flat_map(encode_frame).collect();
        for f in frames {
            Sink::start_send(Pin::new(&mut io), f).expect("enqueue");
        }
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Ok(())) => {}
            other => panic!("drained queue must be Ready, got {other:?}"),
        }
        assert_eq!(st.borrow().written, expected);
        assert_eq!(
            st.borrow().writev_calls,
            2,
            "{} frames exceed the per-writev frame bound of {MAX_BATCH_FRAMES}: exactly two writevs",
            MAX_BATCH_FRAMES + 1
        );
    }

    /// T-B5:半批写失败——2 帧入队、载体写穿第一帧帧头(12B)后 Err →
    /// poll_ready 以**原始 IO 错误**返回、sink Poisoned 持续 Err、
    /// start_send 拒绝新帧(现行 B4 等价,半写不得被新帧覆盖)。
    #[test]
    fn batch_half_write_error_poisons_sink() {
        let (carrier, st) = BatchIo::new(BatchState {
            chunk: 12,
            fail_after: Some(1),
            ..Default::default()
        });
        let mut io = Io::new(crate::connection::Id::next(), carrier);
        let mut cx = batch_cx();

        assert!(Sink::poll_ready(Pin::new(&mut io), &mut cx).is_ready());
        Sink::start_send(Pin::new(&mut io), data_frame(1, vec![1; 100])).expect("enqueue");
        Sink::start_send(Pin::new(&mut io), data_frame(3, vec![2; 100])).expect("enqueue");
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Err(e)) => assert!(
                e.to_string().contains("mock-batch-write-failure"),
                "original io error must propagate, got: {e}"
            ),
            other => panic!("write failure must surface as Ready(Err), got {other:?}"),
        }
        assert_eq!(
            st.borrow().written.len(),
            12,
            "exactly the first header was written before the failure"
        );
        match Sink::poll_ready(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Err(_)) => {}
            other => panic!("poisoned sink must stay Err, got {other:?}"),
        }
        assert!(
            Sink::start_send(Pin::new(&mut io), data_frame(5, vec![3; 8])).is_err(),
            "start_send must reject frames after a write error (B4)"
        );
        match Sink::poll_flush(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Err(_)) => {}
            other => panic!("poisoned flush must be Err, got {other:?}"),
        }
    }

    /// T-B6:flush 语义——未排空前 poll_flush Pending 且**不得**触碰载体
    /// flush;排空(一次 writev)+ 载体 flush 后才 Ready。
    #[test]
    fn batch_flush_pending_until_drained_then_carrier_flush() {
        let (carrier, st) = BatchIo::new(BatchState {
            blocked: true,
            ..Default::default()
        });
        let mut io = Io::new(crate::connection::Id::next(), carrier);
        let mut cx = batch_cx();

        let frames: Vec<Frame<()>> = (0..3u8).map(|i| data_frame(1, vec![i; 256])).collect();
        let expected: Vec<u8> = frames.iter().flat_map(encode_frame).collect();
        assert!(Sink::poll_ready(Pin::new(&mut io), &mut cx).is_ready());
        for f in frames {
            Sink::start_send(Pin::new(&mut io), f).expect("enqueue");
        }
        match Sink::poll_flush(Pin::new(&mut io), &mut cx) {
            Poll::Pending => {}
            other => panic!("flush before drain must be Pending, got {other:?}"),
        }
        assert_eq!(
            st.borrow().flush_calls,
            0,
            "carrier flush must not run before the queue is drained"
        );

        st.borrow_mut().blocked = false;
        match Sink::poll_flush(Pin::new(&mut io), &mut cx) {
            Poll::Ready(Ok(())) => {}
            other => panic!("flush after drain must be Ready, got {other:?}"),
        }
        let st = st.borrow();
        assert_eq!(st.written, expected, "all frames written in order");
        assert_eq!(st.writev_calls, 1, "3 frames coalesce into one writev");
        assert_eq!(
            st.flush_calls, 1,
            "carrier flush runs exactly once after drain"
        );
    }

    /// P2-2 测试载体:支持 `Writev2::poll_read_uninit`,记录单次提供给
    /// 载体的切片长度与是否发生 `AsyncRead::poll_read` 回退。
    struct UninitMockIo {
        data: Vec<u8>,
        off: usize,
        max_read_buf_seen: usize,
        read_buf_lens: Vec<usize>,
        poll_read_calls: usize,
    }

    impl UninitMockIo {
        fn new(data: Vec<u8>) -> Self {
            Self {
                data,
                off: 0,
                max_read_buf_seen: 0,
                read_buf_lens: Vec::new(),
                poll_read_calls: 0,
            }
        }
    }

    impl AsyncRead for UninitMockIo {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut [u8],
        ) -> Poll<io::Result<usize>> {
            self.get_mut().poll_read_calls += 1;
            Poll::Ready(Err(io::Error::other("unexpected zeroed poll_read")))
        }
    }

    impl AsyncWrite for UninitMockIo {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl Writev2 for UninitMockIo {
        fn poll_write2(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            a: &[u8],
            b: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Ok(a.len() + b.len()))
        }

        fn supports_read_uninit(&self) -> bool {
            true
        }

        fn poll_read_uninit(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut [std::mem::MaybeUninit<u8>],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            this.max_read_buf_seen = this.max_read_buf_seen.max(buf.len());
            this.read_buf_lens.push(buf.len());
            let n = (this.data.len() - this.off).min(buf.len());
            for (dst, &src) in buf[..n].iter_mut().zip(&this.data[this.off..this.off + n]) {
                dst.write(src);
            }
            this.off += n;
            Poll::Ready(Ok(n))
        }
    }

    fn build_64k_frames_wire(count: usize) -> (Vec<u8>, Vec<Vec<u8>>) {
        let mut wire = Vec::with_capacity(count * (header::HEADER_SIZE + 64 * 1024));
        let mut bodies = Vec::with_capacity(count);
        for i in 0..count {
            let body: Vec<u8> = (0..(64 * 1024))
                .map(|j| ((i * 37 + j * 13 + 7) & 0xFF) as u8)
                .collect();
            let f = data_frame((i * 2 + 1) as u32, body.clone());
            wire.extend_from_slice(&encode_frame(&f));
            bodies.push(body);
        }
        (wire, bodies)
    }

    /// P2-2:支持 `supports_read_uninit` 的载体读取多帧 64KiB 数据时,
    /// `Staging` 零填字节数必须恒为 0,且受 round-8 守卫约束单次传给
    /// 载体的可读切片长度不得超过 `READ_RESERVE`(64KiB)。
    #[test]
    fn p2_uninit_carrier_zero_fill_is_zero() {
        use std::sync::atomic::Ordering::Relaxed;

        let (wire, expected) = build_64k_frames_wire(4);
        let mut io = Io::new(crate::connection::Id::next(), UninitMockIo::new(wire));

        let mut got = Vec::new();
        while let Some(frame) = futures::executor::block_on(io.try_next()).unwrap() {
            got.push(frame.body);
        }

        assert_eq!(got.len(), expected.len(), "all 4 64KiB frames decoded");
        for (i, (actual, want)) in got.iter().zip(&expected).enumerate() {
            assert_eq!(&actual[..], &want[..], "frame {i} payload mismatch");
        }
        assert_eq!(
            io.read.fill_bytes.load(Relaxed),
            0,
            "P2-2: uninit carrier must cause zero memset fill bytes"
        );
        assert_eq!(
            io.io.poll_read_calls, 0,
            "uninit carrier must never fall back to AsyncRead::poll_read"
        );
        assert!(
            !io.io.read_buf_lens.is_empty(),
            "poll_read_uninit must be called"
        );
        assert!(
            io.io.max_read_buf_seen <= READ_RESERVE,
            "round-8 guard: single uninit read slice {} exceeded READ_RESERVE ({READ_RESERVE})",
            io.io.max_read_buf_seen
        );
        assert_eq!(
            io.io.max_read_buf_seen, READ_RESERVE,
            "64KiB frames should read up to READ_RESERVE per poll"
        );
        assert!(
            io.read.zeroed >= io.read.len() && io.read.zeroed <= io.read.buf.capacity(),
            "staging watermark invariant must hold after uninit reads"
        );
    }

    /// P2-1:多个 16KiB 帧共享同一个 68KiB 池化 staging backing
    /// (前 3 帧连续切分在同一块内、零重分配),跨过 68KiB 边界时平滑
    /// 从池中借入下一块并保持载荷完整。
    #[test]
    fn p2_staging_reuses_pool_across_frames() {
        // 先验证 Staging::reserve(READ_RESERVE) 直接向池借入 ≥ STAGING_POOL_CAP
        let mut st = Staging::new();
        st.reserve(READ_RESERVE);
        assert!(
            st.buf.capacity() >= STAGING_POOL_CAP,
            "Staging::reserve(READ_RESERVE) must allocate at least STAGING_POOL_CAP ({STAGING_POOL_CAP}), got {}",
            st.buf.capacity()
        );
        drop(st);

        // 预先向池归还一块 STAGING_POOL_CAP 缓冲,验证从池借取路径干净可用
        crate::pool::put(BytesMut::with_capacity(STAGING_POOL_CAP));
        let _allocs = crate::pool::global_allocations();

        const BODY: usize = 16 * 1024;
        let mut wire = Vec::new();
        let mut expected = Vec::new();
        for i in 0..5u8 {
            let body = vec![i.wrapping_mul(37).wrapping_add(11); BODY];
            let hdr = header::Header::data(crate::StreamId::new(1), BODY as u32);
            wire.extend_from_slice(&header::encode(&hdr));
            wire.extend_from_slice(&body);
            expected.push(body);
        }
        let mut io = Io::new(crate::connection::Id::next(), UninitMockIo::new(wire));

        // 前 3 帧合计 3 × (12 + 16384) = 49,188B ≤ 68KiB,必须共享同一块 staging backing
        let f1 = futures::executor::block_on(io.try_next())
            .unwrap()
            .expect("frame 1");
        let f2 = futures::executor::block_on(io.try_next())
            .unwrap()
            .expect("frame 2");
        let f3 = futures::executor::block_on(io.try_next())
            .unwrap()
            .expect("frame 3");

        let p1 = f1.body.as_ptr() as usize;
        let p2 = f2.body.as_ptr() as usize;
        let p3 = f3.body.as_ptr() as usize;
        let stride = header::HEADER_SIZE + BODY;
        assert_eq!(
            p2,
            p1 + stride,
            "frame 2 must share frame 1's staging backing"
        );
        assert_eq!(
            p3,
            p2 + stride,
            "frame 3 must share frame 1/2's staging backing"
        );
        assert_eq!(
            io.read.buf.as_ptr() as usize,
            p3 + BODY,
            "staging cursor must advance contiguously within the same backing"
        );
        assert_eq!(&f1.body[..], &expected[0][..]);
        assert_eq!(&f2.body[..], &expected[1][..]);
        assert_eq!(&f3.body[..], &expected[2][..]);

        // 释放前 3 帧后继续读取跨越 68KiB 边界的第 4、5 帧:平滑借入新块且载荷保真
        drop((f1, f2, f3));
        let f4 = futures::executor::block_on(io.try_next())
            .unwrap()
            .expect("frame 4");
        let f5 = futures::executor::block_on(io.try_next())
            .unwrap()
            .expect("frame 5");
        assert!(
            futures::executor::block_on(io.try_next())
                .unwrap()
                .is_none(),
            "stream should reach clean EOF"
        );
        assert_eq!(&f4.body[..], &expected[3][..]);
        assert_eq!(&f5.body[..], &expected[4][..]);
        assert!(
            io.read.buf.capacity() >= STAGING_POOL_CAP - 2 * stride,
            "rollover buffer must be sized to STAGING_POOL_CAP"
        );
    }

    #[test]
    fn staging_reserve_reclaims_in_place_and_drops_oversized() {
        // 1. 常规 68KiB 底盘:已切分切片全部释放后,reserve 原地复卷到同一地址,零重分配
        let mut st = Staging::new();
        st.reserve(READ_RESERVE);
        let base_ptr = st.buf.as_ptr();
        let orig_cap = st.buf.capacity();
        assert_eq!(orig_cap, STAGING_POOL_CAP);

        st.buf.resize(50 * 1024, 0x11);
        st.zeroed = st.buf.len();
        let f1 = st.split_to(16 * 1024);
        let f2 = st.split_to(16 * 1024);
        let f3 = st.split_to(16 * 1024);
        // 剩余 2KiB 留在 st.buf 中:当前剩余容量 < READ_RESERVE,
        // 但复卷至底盘起点后 2KiB + 64KiB = 66KiB ≤ 68KiB(STAGING_POOL_CAP) 可原地回收。
        assert_eq!(st.len(), 2 * 1024);
        assert!(st.buf.capacity() - st.len() < READ_RESERVE);
        drop((f1, f2, f3));

        st.reserve(READ_RESERVE);
        assert_eq!(
            st.buf.as_ptr(),
            base_ptr,
            "独占底盘时 reserve 必须原地 try_reclaim 复用原 68KiB 内存"
        );
        assert_eq!(st.buf.capacity(), STAGING_POOL_CAP);
        assert_eq!(st.len(), 2 * 1024);
        assert_eq!(st.zeroed, 2 * 1024);

        // 2. 超大帧(> STAGING_POOL_CAP)后回归常规读:不得永久钉住超大底盘
        let mut big = Staging::new();
        big.reserve(STAGING_POOL_CAP * 2);
        assert!(big.buf.capacity() >= STAGING_POOL_CAP * 2);
        let big_cap = big.buf.capacity();
        big.buf.resize(big_cap - 1024, 0x22);
        big.zeroed = big.buf.len();
        let _ = big.split_to(big_cap - 1024);
        assert!(big.buf.capacity() < READ_RESERVE);

        big.reserve(READ_RESERVE);
        assert_eq!(
            big.buf.capacity(),
            STAGING_POOL_CAP,
            "超大底盘在常规 READ_RESERVE 时必须回落到 STAGING_POOL_CAP,避免长期钉死大块内存"
        );
    }

    /// 回归:连续接收 64KiB 主力帧(12B 帧头 + 64KiB 载荷 = 65,548B)时,
    /// Staging 底盘(68KiB)必须一次完整容纳整帧,绝不因差 12B 扩容至 136KiB。
    #[test]
    fn staging_64k_frame_fits_without_realloc() {
        const FRAME_BODY: usize = 64 * 1024;
        let mut wire = Vec::new();
        let mut expected = Vec::new();
        for i in 0..4u8 {
            let body = vec![i.wrapping_mul(37).wrapping_add(11); FRAME_BODY];
            let hdr = header::Header::data(crate::StreamId::new(1), FRAME_BODY as u32);
            wire.extend_from_slice(&header::encode(&hdr));
            wire.extend_from_slice(&body);
            expected.push(body);
        }
        let mut io = Io::new(crate::connection::Id::next(), UninitMockIo::new(wire));
        for (idx, exp) in expected.iter().enumerate() {
            let f = futures::executor::block_on(io.try_next())
                .unwrap()
                .unwrap_or_else(|| panic!("missing frame {idx}"));
            assert_eq!(&f.body[..], &exp[..]);
            assert!(
                io.read.buf.capacity() <= STAGING_POOL_CAP,
                "frame {idx}: staging expanded to {} > STAGING_POOL_CAP ({STAGING_POOL_CAP})",
                io.read.buf.capacity()
            );
            drop(f);
        }

        // 模拟 TLS 16KiB record / TCP 64KiB 分块部分读:即使读到帧尾仅剩
        // 12B~49KiB (< READ_RESERVE),只要 spare >= missing 就必须原地读完,
        // 绝不得触发 520KiB 扩容。
        struct ChunkedMockIo {
            data: Vec<u8>,
            pos: usize,
            max_chunk: usize,
        }
        impl AsyncRead for ChunkedMockIo {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &mut [u8],
            ) -> Poll<io::Result<usize>> {
                let rem = self.data.len() - self.pos;
                if rem == 0 {
                    return Poll::Ready(Ok(0));
                }
                let n = rem.min(buf.len()).min(self.max_chunk);
                buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
                self.pos += n;
                Poll::Ready(Ok(n))
            }
        }
        impl AsyncWrite for ChunkedMockIo {
            fn poll_write(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        impl Writev2 for ChunkedMockIo {
            fn poll_write2(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                a: &[u8],
                b: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Ok(a.len() + b.len()))
            }
        }

        for chunk_sz in [16 * 1024, 64 * 1024] {
            let mut wire2 = Vec::new();
            for exp in &expected {
                let hdr = header::Header::data(crate::StreamId::new(1), FRAME_BODY as u32);
                wire2.extend_from_slice(&header::encode(&hdr));
                wire2.extend_from_slice(exp);
            }
            let mut io2 = Io::new(
                crate::connection::Id::next(),
                ChunkedMockIo {
                    data: wire2,
                    pos: 0,
                    max_chunk: chunk_sz,
                },
            );
            for (idx, exp) in expected.iter().enumerate() {
                let f = futures::executor::block_on(io2.try_next())
                    .unwrap()
                    .unwrap_or_else(|| panic!("chunk={chunk_sz} missing frame {idx}"));
                assert_eq!(&f.body[..], &exp[..]);
                assert!(
                    io2.read.buf.capacity() <= STAGING_POOL_CAP,
                    "chunk={chunk_sz} frame {idx}: staging expanded to {} > STAGING_POOL_CAP ({STAGING_POOL_CAP})",
                    io2.read.buf.capacity()
                );
                drop(f);
            }
        }
    }
}
