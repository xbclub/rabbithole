//! 地址与端口工具:端口范围、绑定地址校验、IP 解析(IPv4/IPv6)。

use std::net::IpAddr;

/// 端口范围段(含两端),支持单端口 "8080"、区间 "6000-6100"、"6000-6000"。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortsRange {
    pub start: u16,
    pub end: u16,
}

impl PortsRange {
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        if let Some((a, b)) = s.split_once('-') {
            let start: u16 = a.trim().parse().ok()?;
            let end: u16 = b.trim().parse().ok()?;
            if start <= end {
                Some(Self { start, end })
            } else {
                None
            }
        } else {
            let p: u16 = s.parse().ok()?;
            Some(Self { start: p, end: p })
        }
    }

    pub fn contains(&self, port: u16) -> bool {
        port >= self.start && port <= self.end
    }
}

/// 端口白名单。
#[derive(Debug, Clone, Default)]
pub struct PortAllowList {
    pub ranges: Vec<PortsRange>,
}

impl PortAllowList {
    /// 空 = 允许全部。
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn allows(&self, port: u16) -> bool {
        self.is_empty() || self.ranges.iter().any(|r| r.contains(port))
    }
}

/// 校验 bind 地址字符串:必须是合法 IP 字面量(空 = 0.0.0.0)。
pub fn parse_bind_ip(s: &str) -> Option<IpAddr> {
    let s = s.trim();
    if s.is_empty() {
        return Some(IpAddr::from([0, 0, 0, 0]));
    }
    s.parse().ok()
}

/// 地址冲突判定:两个 (proto, ip, port) 是否会争抢同一监听。
/// 通配 0.0.0.0/:: 与任何同协议同端口冲突;IPv4 与 IPv6 双栈视为不同命名空间
/// (bind 语义由 OS IPV6_V6ONLY 决定,这里保守处理同族即可)。
pub fn bind_conflicts(
    a_proto: &str,
    a_ip: IpAddr,
    a_port: u16,
    b_proto: &str,
    b_ip: IpAddr,
    b_port: u16,
) -> bool {
    if a_proto != b_proto {
        return false; // TCP/UDP 独立命名空间
    }
    if a_port != b_port {
        return false;
    }
    let unspecified = |ip: IpAddr| {
        matches!(ip, IpAddr::V4(v) if v.is_unspecified())
            || matches!(ip, IpAddr::V6(v) if v.is_unspecified())
    };
    if unspecified(a_ip) || unspecified(b_ip) {
        return true;
    }
    a_ip == b_ip
}

/// 自动分配端口时，若节点未配置 `port_range`，使用的默认安全区间。
pub const DEFAULT_AUTO_PORT_START: u16 = 10000;
pub const DEFAULT_AUTO_PORT_END: u16 = 60000;

/// 规范化的多段端口范围集合（严格要求 `1..=65535`，拒绝端口 `0`）。
///
/// 显式区分两种零区间状态：
/// - `unrestricted == true`：未配置限制（手工允许全段 `1..=65535`，自动分配回落 `10000-60000`）；
/// - `unrestricted == false && ranges.is_empty()`：空集 `∅`（如多节点区间无交集，0 个可用端口）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortRangeSet {
    /// 升序、互不相交且已合并相邻段的闭区间列表。
    ranges: Vec<PortsRange>,
    /// true 表示未配置范围限制；false 表示受 `ranges` 精确约束（可为空集）。
    unrestricted: bool,
}

impl Default for PortRangeSet {
    fn default() -> Self {
        Self {
            ranges: Vec::new(),
            unrestricted: true,
        }
    }
}

impl PortRangeSet {
    /// 解析逗号分隔的端口范围字符串，如 `"10000-20000,30000-35000"` 或 `"8080"`。
    ///
    /// - 空串 / 纯空白返回 `unrestricted = true`（未限制范围）；
    /// - 任一段格式非法或含端口 `0` 返回 `None`。
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Some(Self {
                ranges: Vec::new(),
                unrestricted: true,
            });
        }
        let mut parsed = Vec::new();
        for part in trimmed.split(',') {
            let part = part.trim();
            if part.is_empty() {
                return None;
            }
            let r = PortsRange::parse(part)?;
            if r.start == 0 {
                return None;
            }
            parsed.push(r);
        }
        Some(Self::from_ranges(parsed))
    }

    /// 构造默认自动分配区间 `10000-60000`。
    pub fn default_auto_range() -> Self {
        Self {
            ranges: vec![PortsRange {
                start: DEFAULT_AUTO_PORT_START,
                end: DEFAULT_AUTO_PORT_END,
            }],
            unrestricted: false,
        }
    }

    /// 规范化任意区间列表：排序并合并重叠或相邻区间，过滤掉 start==0 的非法下界。
    /// 产出恒为受限集合（`unrestricted = false`，空输入即为严格空集 `∅`）。
    pub fn from_ranges(mut ranges: Vec<PortsRange>) -> Self {
        ranges.retain(|r| r.start >= 1 && r.start <= r.end);
        ranges.sort_by_key(|r| (r.start, r.end));
        let mut merged: Vec<PortsRange> = Vec::with_capacity(ranges.len());
        for r in ranges {
            if let Some(last) = merged.last_mut() {
                if r.start <= last.end.saturating_add(1) {
                    if r.end > last.end {
                        last.end = r.end;
                    }
                    continue;
                }
            }
            merged.push(r);
        }
        Self {
            ranges: merged,
            unrestricted: false,
        }
    }

    /// 是否未配置范围限制（全集）。
    pub fn is_unrestricted(&self) -> bool {
        self.unrestricted
    }

    /// 是否为严格空集 `∅`（0 个可用端口）。
    pub fn is_empty(&self) -> bool {
        !self.unrestricted && self.ranges.is_empty()
    }

    /// 区间列表只读视图。
    pub fn ranges(&self) -> &[PortsRange] {
        &self.ranges
    }

    /// 判断手工指定端口是否被该集合允许（`unrestricted` 允许 `1..=65535`，空集一律拒绝）。
    pub fn allows_manual(&self, port: u16) -> bool {
        if port == 0 {
            return false;
        }
        self.unrestricted || self.ranges.iter().any(|r| r.contains(port))
    }

    /// 自动分配的有效区间：`unrestricted` 时退回默认 `10000-60000`，受限空集仍返回空集。
    pub fn effective_for_auto(&self) -> Self {
        if self.unrestricted {
            Self::default_auto_range()
        } else {
            self.clone()
        }
    }

    /// 计算两个区间集合的交集（结果恒为 `unrestricted = false`；若双方均未限制则先展开为自动默认段）。
    pub fn intersect(&self, other: &Self) -> Self {
        if self.unrestricted && other.unrestricted {
            return Self::default_auto_range();
        }
        if self.unrestricted {
            return other.clone();
        }
        if other.unrestricted {
            return self.clone();
        }
        let mut out = Vec::new();
        let (mut i, mut j) = (0usize, 0usize);
        while i < self.ranges.len() && j < other.ranges.len() {
            let a = &self.ranges[i];
            let b = &other.ranges[j];
            let start = a.start.max(b.start);
            let end = a.end.min(b.end);
            if start <= end {
                out.push(PortsRange { start, end });
            }
            if a.end < b.end {
                i += 1;
            } else {
                j += 1;
            }
        }
        Self {
            ranges: out,
            unrestricted: false,
        }
    }

    /// 计算多个节点自动分配范围的交集（每个节点先做 `effective_for_auto()`）。
    pub fn intersect_for_auto(sets: &[Self]) -> Self {
        let Some((first, rest)) = sets.split_first() else {
            return Self::default_auto_range();
        };
        let mut acc = first.effective_for_auto();
        for s in rest {
            acc = acc.intersect(&s.effective_for_auto());
            if acc.ranges.is_empty() {
                break;
            }
        }
        acc
    }

    /// 集合内包含的端口总数。
    pub fn total_ports(&self) -> usize {
        self.ranges
            .iter()
            .map(|r| (r.end as usize - r.start as usize) + 1)
            .sum()
    }

    /// 按索引 `idx`（`0..total_ports()`）定位对应端口号。
    pub fn port_at(&self, mut idx: usize) -> Option<u16> {
        for r in &self.ranges {
            let len = (r.end as usize - r.start as usize) + 1;
            if idx < len {
                return Some(r.start + idx as u16);
            }
            idx -= len;
        }
        None
    }

    /// 顺序分配：返回区间内满足 `is_free(port)` 的最小端口号。
    pub fn allocate_sequential<F>(&self, mut is_free: F) -> Option<u16>
    where
        F: FnMut(u16) -> bool,
    {
        for r in &self.ranges {
            for p in r.start..=r.end {
                if is_free(p) {
                    return Some(p);
                }
            }
        }
        None
    }

    /// 随机分配：优先做最多 64 次均匀随机探针（避免大区间全量展开），
    /// 若高负载下均未命中则回退为紧凑扫描全部空闲端口后随机抽取。
    pub fn allocate_random<F>(&self, seed: u64, mut is_free: F) -> Option<u16>
    where
        F: FnMut(u16) -> bool,
    {
        let total = self.total_ports();
        if total == 0 {
            return None;
        }
        // SplitMix64 轻量确定性/伪随机步进（零额外 crate 依赖，便于单测复现）
        let mut state = if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        };
        let mut next_u64 = || {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };
        let probes = total.min(64);
        for _ in 0..probes {
            let idx = (next_u64() as usize) % total;
            if let Some(p) = self.port_at(idx) {
                if is_free(p) {
                    return Some(p);
                }
            }
        }
        let mut free_ports = Vec::new();
        for r in &self.ranges {
            for p in r.start..=r.end {
                if is_free(p) {
                    free_ports.push(p);
                }
            }
        }
        if free_ports.is_empty() {
            None
        } else {
            Some(free_ports[(next_u64() as usize) % free_ports.len()])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ports_range_parse() {
        assert_eq!(
            PortsRange::parse("8080").unwrap(),
            PortsRange {
                start: 8080,
                end: 8080
            }
        );
        assert_eq!(
            PortsRange::parse("6000-6100").unwrap(),
            PortsRange {
                start: 6000,
                end: 6100
            }
        );
        assert!(PortsRange::parse("6100-6000").is_none());
        assert!(PortsRange::parse("abc").is_none());
    }

    #[test]
    fn allow_list() {
        let mut l = PortAllowList::default();
        assert!(l.allows(1));
        l.ranges.push(PortsRange::parse("6000-6100").unwrap());
        l.ranges.push(PortsRange::parse("8080").unwrap());
        assert!(l.allows(6000));
        assert!(l.allows(6100));
        assert!(l.allows(8080));
        assert!(!l.allows(8081));
        assert!(!l.allows(5999));
    }

    #[test]
    fn bind_ip_parse() {
        assert_eq!(
            parse_bind_ip("0.0.0.0").unwrap(),
            IpAddr::from([0, 0, 0, 0])
        );
        assert_eq!(parse_bind_ip("").unwrap(), IpAddr::from([0, 0, 0, 0]));
        assert_eq!(parse_bind_ip("::").unwrap(), IpAddr::from([0u16; 8]));
        assert!(parse_bind_ip("localhost").is_none());
    }

    #[test]
    fn conflict_detection() {
        use std::net::Ipv4Addr;
        let any = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        assert!(bind_conflicts("tcp", any, 80, "tcp", lo, 80));
        assert!(bind_conflicts("tcp", lo, 80, "tcp", any, 80));
        assert!(bind_conflicts("tcp", lo, 80, "tcp", lo, 80));
        assert!(!bind_conflicts("tcp", lo, 80, "tcp", lo, 81));
        assert!(!bind_conflicts(
            "tcp",
            lo,
            80,
            "tcp",
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            80
        ));
        // TCP 与 UDP 端口命名空间独立
        assert!(!bind_conflicts("tcp", lo, 80, "udp", lo, 80));
    }

    #[test]
    fn port_range_set_parse_and_validate() {
        assert!(PortRangeSet::parse("").unwrap().is_unrestricted());
        assert!(PortRangeSet::parse("   ").unwrap().is_unrestricted());
        // 拒绝端口 0 与空段/逆序段
        assert!(PortRangeSet::parse("0").is_none());
        assert!(PortRangeSet::parse("0-100").is_none());
        assert!(PortRangeSet::parse("10000-20000,").is_none());
        assert!(PortRangeSet::parse("20000-10000").is_none());

        let s = PortRangeSet::parse("20000-20010, 10000-10005, 10006-10010").unwrap();
        assert_eq!(
            s.ranges(),
            &[
                PortsRange {
                    start: 10000,
                    end: 10010
                },
                PortsRange {
                    start: 20000,
                    end: 20010
                },
            ]
        );
        assert_eq!(s.total_ports(), 22);
        assert!(s.allows_manual(10000));
        assert!(s.allows_manual(20005));
        assert!(!s.allows_manual(15000));
        assert!(!s.allows_manual(0));
    }

    #[test]
    fn port_range_set_intersect_and_allocate() {
        let a = PortRangeSet::parse("10000-10010,20000-20005").unwrap();
        let b = PortRangeSet::parse("10005-10020,20003-20010").unwrap();
        let common = PortRangeSet::intersect_for_auto(&[a, b]);
        assert_eq!(
            common.ranges(),
            &[
                PortsRange {
                    start: 10005,
                    end: 10010
                },
                PortsRange {
                    start: 20003,
                    end: 20005
                },
            ]
        );
        // 顺序分配跳过已占用端口
        assert_eq!(
            common.allocate_sequential(|p| p != 10005 && p != 10006),
            Some(10007)
        );
        // 随机分配在仅剩一个空闲端口时走回退扫描准确命中
        assert_eq!(common.allocate_random(42, |p| p == 20004), Some(20004));
        // 全部占满返回 None
        assert_eq!(common.allocate_sequential(|_| false), None);
        assert_eq!(common.allocate_random(42, |_| false), None);
    }

    #[test]
    fn port_range_set_unrestricted_auto_fallback() {
        let unrestricted = PortRangeSet::parse("").unwrap();
        assert!(unrestricted.allows_manual(80));
        assert!(!unrestricted.is_empty());
        let eff = unrestricted.effective_for_auto();
        assert_eq!(
            eff.ranges(),
            &[PortsRange {
                start: DEFAULT_AUTO_PORT_START,
                end: DEFAULT_AUTO_PORT_END
            }]
        );
    }

    #[test]
    fn port_range_set_disjoint_intersection_is_strictly_empty() {
        let a = PortRangeSet::parse("10000-10010").unwrap();
        let b = PortRangeSet::parse("20000-20010").unwrap();
        let common = PortRangeSet::intersect_for_auto(&[a, b]);
        assert!(common.is_empty());
        assert!(!common.is_unrestricted());
        assert!(!common.allows_manual(80));
        assert!(!common.allows_manual(10005));
        assert!(common.effective_for_auto().is_empty());
        assert_eq!(common.total_ports(), 0);
        assert_eq!(common.allocate_sequential(|_| true), None);

        let filtered_empty = PortRangeSet::from_ranges(vec![PortsRange { start: 0, end: 0 }]);
        assert!(filtered_empty.is_empty());
        assert!(!filtered_empty.is_unrestricted());
        assert!(!filtered_empty.allows_manual(80));
    }
}
