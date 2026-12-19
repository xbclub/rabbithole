//! 发送/接收聚合缓冲池。
//!
//! 高吞吐场景每秒可产生数万个数据帧,逐帧 `Vec` 分配/释放(含 64KiB 段的
//! memset 清零)带来显著 CPU 与内存抖动。池以 `BytesMut` 为单位复用:
//! 发送侧(`Stream::poll_write` / chunk 路径)取出作帧体,
//! `frame::io` 写穿后 `try_into_mut` 归还;接收聚合侧(mux down 合并写)
//! 同池取还。引用计数不为 1(帧被共享)时自然走正常释放,不影响正确性。
//!
//! Y2 分片:全转发任务共用本池,单锁在高并发(多流多任务)下是争用点;
//! 按轮转指针分 8 片独立锁,片空闲条目上限 = MAX_IDLE/SHARDS。
//!
//! goal-repair B2/B3 修复:
//! * B2(取还失配):`get` 与 `put` 各自推进轮转指针,串行 get→use→put
//!   落在不同片,旧实现 `get` 只查起始片 → 池有存货也持续新分配。
//!   现以「起始片 miss 时扫描其余片」兜底,put 落哪片不再影响命中;
//!   容量匹配仍由逐条 `capacity() >= min` 判定完成(非键哈希)。
//! * B3(字节口径上界):归还容量纳入 [MIN_RECYCLE, CLASS_MAX] 才收纳,
//!   超限(含外部播种的超大缓冲)一律拒收;池内总驻留字节因此有静态
//!   上界 MAX_IDLE × CLASS_MAX ≈ 18MiB(单条 ≤ 64KiB+8KiB 对齐余量、
//!   条目数 ≤ 256),杜绝超限条目经 `get` 外溢(A4 池侧合同)。
//!
//! 实例化(补修):池逻辑收敛为 [`Pool`] 实例,进程内全局共享一个
//! `static POOL`(`get`/`put` 薄委托,公共签名不变);测试以私有实例
//! 断言语义,与全局池及并行测试完全隔离,默认并行 `cargo test` 可靠通过。

use bytes::BytesMut;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// 池内小类目标容量(64 KiB,对齐主力 64 KiB 读块 `up_chunk_cap`)。
const CLASS: usize = 64 * 1024;
/// 小类接收纳管的最大容量(标准类上界 = 64 KiB + 8 KiB 对齐余量)。
const CLASS_MAX: usize = CLASS + 8 * 1024;
/// 空闲缓冲条目上限(小类,全部分片合计;也是栈上 `skipped` 数组的静态上界)。
/// 128 × 64 KiB = 8 MiB,覆盖 16 流满载主力工作集且处于 mimalloc medium 页级(≤128 KiB)。
const MAX_IDLE: usize = 128;
/// 归还的最小容量(过小缓冲不值得复用)。
pub const MIN_RECYCLE: usize = 16 * 1024;

// ---- C4:大缓冲类 ----
//
// 上行中继读块默认 256KiB(`mux.rs::up_chunk_cap`),超出小类 CLASS_MAX,
// 于是 `get(256KiB)` 必然 miss、每块新分配,池在主力上行路径上零命中。
// 这里加一个大类:容量落在 (CLASS_MAX, LARGE_MAX] 的缓冲单独归集。
//
// 标准大类档位 = 256KiB + 4KiB(260KiB, 4KiB 页对齐):
// - 单帧 256KiB 上行主力帧线长 = 12B 帧头 + 262,144B = 262,156B;
// - 4 帧 64KiB 下行主力帧线长 = 4 × (12B + 65,536B) = 262,192B;
// 此前精确 256KiB(262,144B)恰好差 12B/48B 装不下,导致接收侧 Staging 每帧
// 触发 64KiB memcpy 并扩容至 512KiB 污染大类池。对齐至 260KiB 后,
// UpReader(256KiB) 与 Staging(260KiB) 在大类池中 100% 互通且零扩容。
/// 接收侧 Staging 标准档(128 KiB):
/// - 处于 mimalloc medium 页级上界(≤ 128 KiB),不触发 260 KiB 大块 segment 钉住;
/// - 相对 `READ_RESERVE=64 KiB` 留足整整 64 KiB 余量,连续小/中帧(如 4×6 KiB)稳态零换盘;
/// - 对主力 64 KiB 帧(线长 65,548 B),余量 65,524 B < READ_RESERVE,单帧即换盘不跨 4 流共享。
pub const STAGING_CLASS: usize = 128 * 1024;
pub const LARGE_CLASS: usize = 256 * 1024 + 4 * 1024;
//
// 大类池主要承接 128 KiB Staging 缓冲(64 × 128 KiB = 8 MiB)及显式大帧覆盖。
const LARGE_MAX: usize = 1024 * 1024 + 8 * 1024;
const LARGE_BUDGET: usize = 8 * 1024 * 1024;
const MAX_IDLE_LARGE: usize = 64;
/// 分片数(2 的幂,轮转指针位与即可)。
const SHARDS: usize = 8;

const MAX_SMALL_PER_SHARD: usize = MAX_IDLE / SHARDS;
const MAX_LARGE_PER_SHARD: usize = MAX_IDLE_LARGE / SHARDS;

// B3 字节上界静态锁:小类条目 capacity ≤ CLASS_MAX、条目数 ≤ MAX_IDLE,
// 总驻留 ≤ 256 × 72KiB = 18MiB(与模块文档口径一致)。
const _: () = assert!(MAX_IDLE * CLASS_MAX <= 20 * 1024 * 1024);
// C4 大类的静态上界同样锁死。
const _: () = assert!(MAX_IDLE_LARGE * LARGE_MAX <= 72 * 1024 * 1024);

/// 池运行时水位上限(严格不超过静态 `MAX_SMALL_PER_SHARD` / `MAX_LARGE_PER_SHARD` / `LARGE_BUDGET`)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PoolLimits {
    small_per_shard: usize,
    large_per_shard: usize,
    large_budget: usize,
}

impl PoolLimits {
    const fn default_full() -> Self {
        Self {
            small_per_shard: MAX_SMALL_PER_SHARD,
            large_per_shard: MAX_LARGE_PER_SHARD,
            large_budget: LARGE_BUDGET,
        }
    }
}

/// 根据可用物理/容器内存与环境变量计算全局池水位。
///
/// - `>= 4 GiB` 或未知内存:满档(small=8MiB/128槽, large=8MiB/64槽);
/// - `2..4 GiB`:居中档(small=4MiB/64槽, large=4MiB/32槽);
/// - `< 2 GiB`(如 1GB VPS / 低配容器):紧凑档(small=2MiB/32槽, large=2MiB/16槽)。
/// - `RH_POOL_LARGE_MB` / `RH_POOL_SMALL_MB` 显式覆盖优先,严格钳制在静态上界内。
fn resolve_limits(
    mem_bytes: Option<u64>,
    large_mb_env: Option<&str>,
    small_mb_env: Option<&str>,
) -> PoolLimits {
    const GIB: u64 = 1024 * 1024 * 1024;
    let mut lim = match mem_bytes {
        Some(m) if m < 2 * GIB => PoolLimits {
            small_per_shard: 4, // 32 × 64KiB = 2 MiB
            large_per_shard: 2, // 16 × 128KiB = 2 MiB
            large_budget: 2 * 1024 * 1024,
        },
        Some(m) if m < 4 * GIB => PoolLimits {
            small_per_shard: 8, // 64 × 64KiB = 4 MiB
            large_per_shard: 4, // 32 × 128KiB = 4 MiB
            large_budget: 4 * 1024 * 1024,
        },
        _ => PoolLimits::default_full(),
    };

    if let Some(mb) = large_mb_env.and_then(|s| s.trim().parse::<usize>().ok()) {
        let mb = mb.min(LARGE_BUDGET / (1024 * 1024));
        lim.large_budget = mb * 1024 * 1024;
        lim.large_per_shard = if mb == 0 {
            0
        } else {
            // 按主力 128KiB Staging 块折算每片槽数(每 MiB 8 块),且不超过栈数组上界
            (mb * 8).div_ceil(SHARDS).clamp(1, MAX_LARGE_PER_SHARD)
        };
    }

    if let Some(mb) = small_mb_env.and_then(|s| s.trim().parse::<usize>().ok()) {
        let mb = mb.min((MAX_IDLE * CLASS) / (1024 * 1024));
        lim.small_per_shard = if mb == 0 {
            0
        } else {
            (mb * 16).div_ceil(SHARDS).clamp(1, MAX_SMALL_PER_SHARD)
        };
    }

    lim
}

#[cfg(target_os = "linux")]
fn detect_available_memory_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok().and_then(|s| {
        s.lines().find_map(|line| {
            let rest = line.strip_prefix("MemTotal:")?;
            let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            kb.checked_mul(1024)
        })
    });
    // 容器环境取 min(MemTotal, cgroup 内存上限),避免 512MB 容器误按宿主机内存定档。
    let cgroup_v2 = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let cgroup_v1 = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        // cgroup v1 无限制时常为 ~9EiB,过滤掉 >= 1PiB 的哨兵值
        .filter(|&v| v < (1u64 << 50));
    let cgroup = match (cgroup_v2, cgroup_v1) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    match (meminfo, cgroup) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

#[cfg(not(target_os = "linux"))]
fn detect_available_memory_bytes() -> Option<u64> {
    None
}

fn global_limits() -> PoolLimits {
    static LIMITS: OnceLock<PoolLimits> = OnceLock::new();
    *LIMITS.get_or_init(|| {
        resolve_limits(
            detect_available_memory_bytes(),
            std::env::var("RH_POOL_LARGE_MB").ok().as_deref(),
            std::env::var("RH_POOL_SMALL_MB").ok().as_deref(),
        )
    })
}

/// 归还前零拷贝回收 `BytesMut` 的前缀偏移并校验底层容量已完整复位。
///
/// **调用方契约**：调用方必须仅归还**唯一拥有**的 `BytesMut`（例如新分配/池借出
/// 且未切分的缓冲，或经 `Bytes::try_into_mut()` 校验唯一性后得到的缓冲）。切勿直接
/// 归还仍有存活兄弟切片的 `KIND_ARC` `BytesMut`（其 `try_reclaim` 亦返回 `false`）。
///
/// 根因：`Staging::split_to` 切出的末尾切片经 `try_into_mut()` 归还时，
/// `BytesMut::clear()` 仅把 `len` 置 0、不复位 `ptr` 前缀偏移，`capacity()`
/// 仅报告剩余尾巴长度（如 56 KiB），导致底层实占 256 KiB 的缓冲伪装成
/// `<= CLASS_MAX` 塞满 `shards` 小类池（256 × 256 KiB = 64 MiB 永久死占）。
///
/// 原理（bytes 1.x）：
/// - 唯一引用且无偏移时，首次 `try_reclaim(cap + 1)` 直接返回 `false`（快速路径）；
/// - 经 `try_into_mut()` / `KIND_VEC::advance()` 产生的唯一引用切片恒满足
///   `self.cap == v_capacity - offset`，首次 `try_reclaim(cap + 1)` 一步将
///   `ptr` 归零并将 `cap` 还原为完整 `v_capacity`，随后第二次 `try_reclaim(cap + 1)`
///   必返回 `false`；
/// - 若第二次仍返回 `true`（如 `split_off` 中间切片 `cap < v_capacity - offset`），
///   返回 `false` 拒收入池并直接释放，杜绝伪装容量污染池子。
#[inline]
fn reclaim_full(b: &mut BytesMut) -> bool {
    b.clear();
    if !b.try_reclaim(b.capacity().saturating_add(1)) {
        return true;
    }
    !b.try_reclaim(b.capacity().saturating_add(1))
}

/// 分片聚合缓冲池实例(小类 + 大类)。
pub(crate) struct Pool {
    shards: [Mutex<Vec<BytesMut>>; SHARDS],
    large: [Mutex<Vec<BytesMut>>; SHARDS],
    /// 大类驻留字节(粗粒度,仅用于预算判定;Relaxed 足够)。
    large_bytes: AtomicUsize,
    rotor: AtomicUsize,
    /// 是否启用全局自适应上限(仅 `static POOL` 为 true;私有测试实例用满档)。
    use_global_limits: bool,
    /// 本收缩周期内是否有过 `get` 活动(热路径仅只读 load,零缓存行脏化)。
    active: AtomicBool,
    /// 新分配计数(诊断缝:命中率回归断言用)。
    /// L-C c:cfg(any(test, feature = "test-probes")) 门控 —— 生产热路径零开销。
    #[cfg(any(test, feature = "test-probes"))]
    allocations: AtomicUsize,
}

impl Pool {
    #[cfg(test)]
    pub(crate) const fn new() -> Self {
        Self::new_inner(false)
    }

    const fn new_global() -> Self {
        Self::new_inner(true)
    }

    const fn new_inner(use_global_limits: bool) -> Self {
        Pool {
            shards: [
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
            ],
            large: [
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
                Mutex::new(Vec::new()),
            ],
            large_bytes: AtomicUsize::new(0),
            rotor: AtomicUsize::new(0),
            use_global_limits,
            active: AtomicBool::new(false),
            #[cfg(any(test, feature = "test-probes"))]
            allocations: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn limits(&self) -> PoolLimits {
        if self.use_global_limits {
            global_limits()
        } else {
            PoolLimits::default_full()
        }
    }

    fn lock_shard(&self, idx: usize) -> std::sync::MutexGuard<'_, Vec<BytesMut>> {
        match self.shards[idx].lock() {
            Ok(g) => g,
            // 中毒池:继续用,无副作用
            Err(e) => e.into_inner(),
        }
    }

    /// 取一个容量 ≥ min 的缓冲(空内容)。
    ///
    /// B2:先试轮转起始片,miss 时扫描其余片(容量 ≥ min 逐条判定),
    /// 全部 miss 才新分配;put 落哪片不再影响后续 get 命中。
    pub(crate) fn get(&self, min: usize) -> BytesMut {
        // C-8:小请求精确分配、不经池 —— 控制面小帧(窗口更新/短写,如
        // stream.rs 的 get(k) k=窗口余量)修前每帧弹出池内 64KiB 类条目
        // 或按 64KiB 新分配(miss 尾部的 min.max(CLASS)),内存放大
        // 10-20× 且挤占主力路径的池存量;小缓冲本就被 put 拒收
        // (< MIN_RECYCLE),精确分配即正常释放,闭环一致。
        if min < MIN_RECYCLE {
            #[cfg(any(test, feature = "test-probes"))]
            self.allocations.fetch_add(1, Ordering::Relaxed);
            return BytesMut::with_capacity(min);
        }
        if !self.active.load(Ordering::Relaxed) {
            self.active.store(true, Ordering::Relaxed);
        }
        if min > CLASS_MAX && min <= LARGE_MAX {
            // C4:大缓冲类 —— 上行 256KiB 读块走这里命中,不再每块新分配。
            // L-C a:与小类同款容量过滤 —— 大类池内条目 ∈ (CLASS_MAX,
            // LARGE_MAX],修前弹出不过滤容量,get(中间尺寸,如
            // split_send_size 档)可拿到 < min 的条目,违反「容量 ≥ min」
            // 合同;跳过不足条目放回原片,全 miss 才新分配。
            let start = self.rotor.fetch_add(1, Ordering::Relaxed) & (SHARDS - 1);
            for i in 0..SHARDS {
                let idx = (start + i) & (SHARDS - 1);
                let mut g = match self.large[idx].lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                const SLOTS: usize = MAX_IDLE_LARGE / SHARDS;
                let mut skipped: [Option<BytesMut>; SLOTS] = [const { None }; SLOTS];
                let mut n_skipped = 0usize;
                let mut found = None;
                while let Some(mut b) = g.pop() {
                    // 弹出即减预算(put 侧按 cap 累加,这里按实际 capacity
                    // 扣回;放回的条目再加回,保持对称)。
                    self.large_bytes.fetch_sub(b.capacity(), Ordering::Relaxed);
                    b.clear();
                    if b.capacity() >= min {
                        found = Some(b);
                        break;
                    }
                    if n_skipped < SLOTS {
                        skipped[n_skipped] = Some(b);
                        n_skipped += 1;
                    } else {
                        // 理论不可达(片内条目 ≤ SLOTS);防御性放回,不丢缓冲
                        self.large_bytes.fetch_add(b.capacity(), Ordering::Relaxed);
                        g.push(b);
                    }
                }
                for slot in skipped.iter_mut().take(n_skipped) {
                    if let Some(b) = slot.take() {
                        self.large_bytes.fetch_add(b.capacity(), Ordering::Relaxed);
                        g.push(b);
                    }
                }
                drop(g);
                if let Some(b) = found {
                    return b;
                }
            }
            #[cfg(any(test, feature = "test-probes"))]
            self.allocations.fetch_add(1, Ordering::Relaxed);
            let alloc_cap = if min <= STAGING_CLASS {
                STAGING_CLASS
            } else {
                min.max(LARGE_CLASS)
            };
            return BytesMut::with_capacity(alloc_cap);
        }
        if min > CLASS_MAX {
            // 池内条目容量恒 ≤ CLASS_MAX,必然 miss:跳过扫描,避免
            // 途中误淘汰较小条目。
            #[cfg(any(test, feature = "test-probes"))]
            self.allocations.fetch_add(1, Ordering::Relaxed);
            return BytesMut::with_capacity(min);
        }
        let start = self.rotor.fetch_add(1, Ordering::Relaxed) & (SHARDS - 1);
        for i in 0..SHARDS {
            let idx = (start + i) & (SHARDS - 1);
            let mut g = self.lock_shard(idx);
            // round-30:用栈上固定数组替代 Vec,避免每次 get 一次堆分配。
            // 片上限 MAX_IDLE/SHARDS = 32,故 32 槽足够容纳全部跳过项。
            const SLOTS: usize = MAX_IDLE / SHARDS;
            let mut skipped: [Option<BytesMut>; SLOTS] = [const { None }; SLOTS];
            let mut n_skipped = 0usize;
            let mut found = None;
            while let Some(mut b) = g.pop() {
                b.clear();
                if b.capacity() >= min {
                    found = Some(b);
                    break;
                }
                if n_skipped < SLOTS {
                    skipped[n_skipped] = Some(b);
                    n_skipped += 1;
                } else {
                    // 理论不可达(片内条目 ≤ SLOTS);防御性放回,不丢缓冲
                    g.push(b);
                }
            }
            // 容量不足的条目放回原片(数量不变,不超片上限)
            for slot in skipped.iter_mut().take(n_skipped) {
                if let Some(b) = slot.take() {
                    g.push(b);
                }
            }
            drop(g);
            if let Some(b) = found {
                return b;
            }
        }
        #[cfg(any(test, feature = "test-probes"))]
        self.allocations.fetch_add(1, Ordering::Relaxed);
        BytesMut::with_capacity(min.max(CLASS))
    }

    /// 归还缓冲;先回收切片前缀偏移拿到真实底层容量,容量过小/超限(B3)/未完整复位、
    /// 或池满则丢弃(正常释放)。
    pub(crate) fn put(&self, mut b: BytesMut) {
        if !reclaim_full(&mut b) {
            return;
        }
        let lim = self.limits();
        let cap = b.capacity();
        if cap > CLASS_MAX {
            if cap > LARGE_MAX || lim.large_per_shard == 0 || lim.large_budget == 0 {
                return;
            }
            // C4:大类归还,按总字节预算封顶。L-C b:修前 CAS 失败(并发
            // 归还竞争)无条件丢缓冲 —— 预算可能本有空间,败者被无辜
            // 丢弃;改乐观 fetch_add,超预算才回退,条目按真实余量收纳。
            let prev = self.large_bytes.fetch_add(cap, Ordering::Relaxed);
            if prev + cap > lim.large_budget {
                self.large_bytes.fetch_sub(cap, Ordering::Relaxed);
                return;
            }
            let start = self.rotor.fetch_add(1, Ordering::Relaxed) & (SHARDS - 1);
            for i in 0..SHARDS {
                let idx = (start + i) & (SHARDS - 1);
                let mut g = match self.large[idx].lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                if g.len() < lim.large_per_shard {
                    g.push(b);
                    return;
                }
            }
            self.large_bytes.fetch_sub(cap, Ordering::Relaxed);
            return;
        }
        if !(MIN_RECYCLE..=CLASS_MAX).contains(&cap) || lim.small_per_shard == 0 {
            return;
        }
        let start = self.rotor.fetch_add(1, Ordering::Relaxed) & (SHARDS - 1);
        for i in 0..SHARDS {
            let idx = (start + i) & (SHARDS - 1);
            let mut g = self.lock_shard(idx);
            if g.len() < lim.small_per_shard {
                g.push(b);
                return;
            }
        }
    }

    /// 周期空闲收缩:仅在上次调用以来**完全无 `get` 活动**时排空所有空闲条目,
    /// 将缓冲移到锁外释放,并严格对称扣减 `large_bytes` 避免预算泄漏。
    /// 返回 `(本次释放条目数, 上周期是否存在活动)`。
    pub(crate) fn shrink_idle_with_activity(&self) -> (usize, bool) {
        if self.active.swap(false, Ordering::Relaxed) {
            return (0, true);
        }
        let mut dropped = Vec::new();
        for idx in 0..SHARDS {
            {
                let mut g = self.lock_shard(idx);
                dropped.append(&mut *g);
            }
            {
                let mut g = match self.large[idx].lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                while let Some(b) = g.pop() {
                    self.large_bytes.fetch_sub(b.capacity(), Ordering::Relaxed);
                    dropped.push(b);
                }
            }
        }
        let n = dropped.len();
        drop(dropped);
        (n, false)
    }

    pub(crate) fn shrink_idle(&self) -> usize {
        self.shrink_idle_with_activity().0
    }

    /// 新分配计数(测试诊断缝)。
    #[cfg(test)]
    pub(crate) fn allocations(&self) -> usize {
        self.allocations.load(Ordering::Relaxed)
    }
}

static POOL: Pool = Pool::new_global();

/// 取一个容量 ≥ min 的缓冲(空内容)。见 [`Pool::get`]。
pub fn get(min: usize) -> BytesMut {
    POOL.get(min)
}

/// 归还缓冲;容量过小或超限、或池满则丢弃(正常释放)。见 [`Pool::put`]。
///
/// 调用方必须仅传入**唯一拥有**的 `BytesMut`(如新分配/池借出且未切分,或经
/// `Bytes::try_into_mut()` 获得),勿传入仍有存活兄弟切片的 `BytesMut`。
pub fn put(b: BytesMut) {
    POOL.put(b)
}

/// 周期空闲收缩全局缓冲池(若自上次调用以来无活跃 `get`,释放空闲缓冲给分配器)。
pub fn shrink_idle() -> usize {
    POOL.shrink_idle()
}

/// 同 [`shrink_idle`],同时回报上一周期是否发生过活跃 `get`(供上层识别 active→idle 跃迁)。
pub fn shrink_idle_with_activity() -> (usize, bool) {
    POOL.shrink_idle_with_activity()
}

/// 全局池新分配次数(仅 `test` / `test-probes` 探针用)。
#[cfg(any(test, feature = "test-probes"))]
pub fn global_allocations() -> usize {
    POOL.allocations.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// C-8:小请求精确分配 —— 容量即请求值(不得按 64KiB 类放大),
    /// 且不得弹出池内存量(条目留给 ≥ MIN_RECYCLE 的主力请求)。
    #[test]
    fn pool_small_request_exact_alloc() {
        let pool = Pool::new();
        let b = pool.get(200);
        assert_eq!(b.capacity(), 200);
        pool.put(BytesMut::with_capacity(CLASS));
        let small = pool.get(100);
        assert_eq!(
            small.capacity(),
            100,
            "小请求必须精确分配,不得弹出池内 64KiB 条目"
        );
        let big = pool.get(CLASS);
        assert!(big.capacity() >= CLASS, "存量仍可服务大请求");
    }

    /// L-C a:大类 get 的容量过滤 —— 播种 256KiB 条目后 get(512KiB)
    /// 不得返回容量不足的条目(修前弹出无过滤,split_send_size 类中间
    /// 尺寸请求可拿到 < min 条目,违反「容量 ≥ min」合同);被跳过的
    /// 条目必须留在池内继续服务 256KiB 请求(不误淘汰)。
    #[test]
    fn pool_large_class_capacity_filter() {
        let pool = Pool::new();
        for _ in 0..SHARDS {
            pool.put(BytesMut::with_capacity(256 * 1024));
        }
        let b = pool.get(512 * 1024);
        assert!(
            b.capacity() >= 512 * 1024,
            "大类 get 不得返回容量不足条目(capacity={})",
            b.capacity()
        );
        drop(b);
        // 存量未被中间尺寸请求消耗:256KiB 请求零新分配命中
        let before = pool.allocations();
        let hit = pool.get(256 * 1024);
        assert!(hit.capacity() >= 256 * 1024);
        assert_eq!(
            pool.allocations() - before,
            0,
            "播种的 256KiB 条目必须仍在池内(过滤不得误淘汰)"
        );
    }

    /// B2(红→绿):串行 get→use→put 之后,下一次 get 必须命中刚归还的缓冲。
    /// 修复前 get/put 各自推进 ROTOR,连续 get→put 落在不同片,
    /// get 只查自己那片 → 池有存货也持续新分配(指针必不相等)。
    /// 私有实例:与全局池及并行测试完全隔离(默认 cargo test 可靠通过)。
    #[test]
    fn pool_roundtrip_reuse() {
        let pool = Pool::new();
        for round in 0..16u8 {
            let mut b = pool.get(CLASS);
            let marker = b.as_ptr();
            b.extend_from_slice(&[round; 1024]);
            assert_eq!(b.len(), 1024);
            b.clear();
            pool.put(b);
            let b2 = pool.get(CLASS);
            assert_eq!(
                b2.as_ptr(),
                marker,
                "get must reuse the buffer just put back (B2 rotor parity mismatch)"
            );
            assert!(b2.is_empty());
        }
    }

    /// B3(红→绿):put 拒收超限缓冲。播种 SHARDS 条 256KiB(修复前
    /// 覆盖全部分片)后,任何 get 都不得返回超限容量——池内不得
    /// 存在字节口径超限的条目(A4 池侧合同)。
    #[test]
    fn put_oversized_rejected() {
        let pool = Pool::new();
        for _ in 0..SHARDS {
            pool.put(BytesMut::with_capacity(256 * 1024));
        }
        for _ in 0..MAX_IDLE {
            let b = pool.get(CLASS);
            assert!(
                b.capacity() <= CLASS_MAX,
                "pool returned oversized buffer capacity {} (B3 byte-cap violated)",
                b.capacity()
            );
        }
    }

    /// B3 字节上界:混入一批超限与正常缓冲后,get 返回的容量恒有界,
    /// 且池可回收条目的容量不超过标准类上界(总驻留 ≤ MAX_IDLE×CLASS_MAX)。
    #[test]
    fn pool_byte_cap() {
        let pool = Pool::new();
        // 混合播种:超限条目(应被拒收)+ 标准条目
        for i in 0..(MAX_IDLE + SHARDS) {
            let cap = if i % 2 == 0 { 256 * 1024 } else { CLASS };
            pool.put(BytesMut::with_capacity(cap));
        }
        let mut max_seen = 0usize;
        for _ in 0..MAX_IDLE {
            let b = pool.get(CLASS);
            max_seen = max_seen.max(b.capacity());
            assert!(
                b.capacity() <= CLASS_MAX,
                "capacity {} exceeds standard class bound",
                b.capacity()
            );
            pool.put(b); // 正常归还,稳态复用
        }
        assert!(
            max_seen >= MIN_RECYCLE,
            "standard entries must be recyclable"
        );
    }

    /// C4(红→绿):大类稳态复用。修前 `get` 弹出大缓冲不减 `large_bytes`,
    /// 每次 get→put 净增一块容量,约 128 块后预算恒满、put 永远拒收,
    /// 之后每次 get 都是新分配。串行 get(256KiB)→put 交叉多轮,
    /// 新分配数必须远小于操作数(与 pool_hit_rate_microbench 同型,
    /// 但用大类容量 —— 修前该测试因计数器泄漏恒红)。
    #[test]
    fn pool_large_class_steady_reuse() {
        let pool = Pool::new();
        const LARGE: usize = 256 * 1024;
        const M: usize = 1000;
        let before = pool.allocations();
        for _ in 0..M {
            let mut b = pool.get(LARGE);
            debug_assert!(b.capacity() >= LARGE);
            b.extend_from_slice(&[1u8; 64]);
            b.clear();
            pool.put(b);
        }
        let delta = pool.allocations() - before;
        assert!(
            delta * 20 < M,
            "large-class steady-state allocations {delta} for {M} ops — budget leak killed reuse (C4)"
        );
    }

    /// B2 性能中性(命中率锁,诊断缝类):**并发** get/put 循环下,
    /// 稳态必须以复用为主,新分配次数远小于操作数。多线程压力保留
    /// (4 线程 × 2000 次,共享同一池实例);实例级 allocations 计数
    /// 不受全局池及其它测试干扰。
    /// 红取证由同根缺陷的 pool_roundtrip_reuse 承担
    /// (计数缝随修复引入,修前无法编译)。
    #[test]
    fn pool_hit_rate_microbench() {
        let pool = std::sync::Arc::new(Pool::new());
        const THREADS: usize = 4;
        const M: usize = 2000;
        let before = pool.allocations();
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let pool = pool.clone();
                scope.spawn(move || {
                    for _ in 0..M {
                        let mut b = pool.get(CLASS);
                        b.extend_from_slice(&[1u8; 64]);
                        b.clear();
                        pool.put(b);
                    }
                });
            }
        });
        let delta = pool.allocations() - before;
        let total = THREADS * M;
        assert!(
            delta * 20 < total,
            "steady-state allocations {delta} for {total} ops — pool reuse broken (B2)"
        );
    }

    /// P0-1 回归:Staging 256KiB 经 split_to 切出 56KiB 末尾切片、经 try_into_mut()
    /// 归还时,必须零拷贝回收前缀偏移还原为完整 256KiB 并进入 large 池,绝不得
    /// 伪装成 <= CLASS_MAX 混入 shards 小类池(线上 256×256KiB=64MiB 死占根因)。
    #[test]
    fn put_reclaims_split_staging_buffer_to_large_class() {
        let pool = Pool::new();
        let mut bm = BytesMut::with_capacity(256 * 1024);
        bm.resize(256 * 1024, 0xAB);
        // 模拟 Staging 连续 split_to:前 200KiB 先释放,最后 56KiB 经 try_into_mut 归还
        let head = bm.split_to(200 * 1024).freeze();
        let tail = bm.freeze();
        drop(head);
        let tail_mut = tail.try_into_mut().expect("tail is now unique");
        // 修复前此处 tail_mut.capacity() == 56KiB,直接误入 shards 小类
        assert_eq!(tail_mut.capacity(), 56 * 1024);
        pool.put(tail_mut);

        let small_count: usize = pool.shards.iter().map(|s| s.lock().unwrap().len()).sum();
        assert_eq!(small_count, 0, "256KiB 切片尾巴绝不得进入 shards 小类池");
        let large_count: usize = pool.large.iter().map(|s| s.lock().unwrap().len()).sum();
        assert_eq!(large_count, 1, "回收复位后必须进入 large 大类池");

        // 大类 get(256KiB) 必须零新分配直接命中刚还原的缓冲
        let before = pool.allocations();
        let reused = pool.get(256 * 1024);
        assert_eq!(pool.allocations(), before);
        assert!(reused.capacity() >= 256 * 1024);
    }

    /// P0-1 回归:超大缓冲(> LARGE_MAX)切出的小尾巴归还时,复位后识别为超限直接丢弃,
    /// 既不得进入 shards 也不得进入 large。
    #[test]
    fn put_drops_oversized_split_tail() {
        let pool = Pool::new();
        let mut bm = BytesMut::with_capacity(2 * 1024 * 1024);
        bm.resize(2 * 1024 * 1024, 1);
        let head = bm.split_to(2 * 1024 * 1024 - 48 * 1024).freeze();
        let tail = bm.freeze();
        drop(head);
        let tail_mut = tail.try_into_mut().expect("tail is unique");
        assert_eq!(tail_mut.capacity(), 48 * 1024);
        pool.put(tail_mut);

        let small_count: usize = pool.shards.iter().map(|s| s.lock().unwrap().len()).sum();
        let large_count: usize = pool.large.iter().map(|s| s.lock().unwrap().len()).sum();
        assert_eq!(small_count, 0, "超限缓冲切片尾巴不得入 shards");
        assert_eq!(large_count, 0, "超限缓冲切片尾巴不得入 large");
        assert_eq!(pool.large_bytes.load(Ordering::Relaxed), 0);
    }

    /// P0-1 回归:split_off 产生的中间切片(cap < v_cap - offset)无法一步复位时直接丢弃,
    /// 绝不以伪装容量入池。
    #[test]
    fn put_drops_unreclaimable_middle_split_slice() {
        let pool = Pool::new();
        let mut bm = BytesMut::with_capacity(256 * 1024);
        bm.resize(256 * 1024, 2);
        let _tail = bm.split_off(128 * 1024);
        let _head = bm.split_to(64 * 1024);
        drop(_tail);
        drop(_head);
        // 此时 bm 唯一引用,offset=64KiB, cap=64KiB < 256KiB-64KiB
        assert_eq!(bm.capacity(), 64 * 1024);
        pool.put(bm);

        let small_count: usize = pool.shards.iter().map(|s| s.lock().unwrap().len()).sum();
        assert_eq!(small_count, 0, "中间切片不得伪装进 shards 小类池");
    }

    /// P2 回归:自适应档位与环境变量覆盖严格钳制在静态 SLOTS 上界内。
    #[test]
    fn resolve_limits_tiers_and_env_clamping() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let small_vps = resolve_limits(Some(GIB), None, None);
        assert_eq!(small_vps.large_budget, 2 * 1024 * 1024);
        assert_eq!(small_vps.large_per_shard, 2);
        assert_eq!(small_vps.small_per_shard, 4);

        let mid = resolve_limits(Some(3 * GIB), None, None);
        assert_eq!(mid.large_budget, 4 * 1024 * 1024);
        assert_eq!(mid.large_per_shard, 4);
        assert_eq!(mid.small_per_shard, 8);

        let big = resolve_limits(Some(16 * GIB), None, None);
        assert_eq!(big, PoolLimits::default_full());

        let unknown = resolve_limits(None, None, None);
        assert_eq!(unknown, PoolLimits::default_full());

        // 环境变量过大时必须钳制在静态上界(绝不溢出栈数组 SLOTS)
        let clamped = resolve_limits(Some(GIB), Some("999"), Some("999"));
        assert_eq!(clamped, PoolLimits::default_full());

        // 环境变量设 0 表示禁用对应池
        let zero = resolve_limits(Some(16 * GIB), Some("0"), Some("0"));
        assert_eq!(zero.large_budget, 0);
        assert_eq!(zero.large_per_shard, 0);
        assert_eq!(zero.small_per_shard, 0);
    }

    /// P2 回归:shrink_idle 在活跃周期不打扰池子,在空闲周期清空并把 large_bytes 精确归零。
    #[test]
    fn shrink_idle_clears_when_inactive_and_preserves_budget() {
        let pool = Pool::new();
        for _ in 0..8 {
            pool.put(BytesMut::with_capacity(CLASS));
            pool.put(BytesMut::with_capacity(256 * 1024));
        }
        // 触发一次 get 表示周期内活跃
        let b = pool.get(256 * 1024);
        pool.put(b);
        assert_eq!(pool.shrink_idle(), 0, "活跃周期不得误清热池");

        // 下一周期无任何 get:真空闲,应全部清空且 large_bytes 精确归零
        let freed = pool.shrink_idle();
        assert_eq!(freed, 16);
        assert_eq!(
            pool.large_bytes.load(Ordering::Relaxed),
            0,
            "shrink_idle 必须对称扣减 large_bytes(防 C4 预算泄漏)"
        );

        // 清空后重新 put/get 必须正常收纳复用
        pool.put(BytesMut::with_capacity(256 * 1024));
        let before = pool.allocations();
        let hit = pool.get(256 * 1024);
        assert_eq!(pool.allocations(), before);
        assert!(hit.capacity() >= 256 * 1024);
    }

    /// UpReader(256KiB) 首次 miss 分配按 LARGE_CLASS(260KiB) 对齐,
    /// 归还后 Staging(260KiB) 必须零分配命中,杜绝两类大缓冲互相错配。
    #[test]
    fn large_class_256k_interops_with_staging_cap() {
        let pool = Pool::new();
        let up = pool.get(256 * 1024);
        assert_eq!(up.capacity(), LARGE_CLASS);
        pool.put(up);

        let before = pool.allocations();
        let st = pool.get(LARGE_CLASS);
        assert_eq!(
            pool.allocations(),
            before,
            "Staging 必须命中 UpReader 归还的 LARGE_CLASS 块"
        );
        assert_eq!(st.capacity(), LARGE_CLASS);
    }
}
