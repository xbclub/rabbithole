//! PROXY protocol v1/v2 编解码(HAProxy 规格)。
//!
//! v1:文本 `PROXY TCP4|TCP6|UNKNOWN src dst sport dport\r\n`
//! v2:二进制 12 字节签名 + 长 16 字节头,支持 TCP4/TCP6/UNIX/UNSPEC。

use std::fmt::Write as _;
use std::net::SocketAddr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyProtoInfo {
    pub src: SocketAddr,
    pub dst: SocketAddr,
}

const V2_SIG: &[u8; 12] = b"\r\n\r\n\x00\r\nQUIT\n";

/// L-F b:dst 按源同族合成。生产调用方的 dst 是 v4 占位(127.0.0.1:0),
/// 用户经 v6 接入时 src 为 v6 —— 修前 v1 产出「TCP6 行 + v4 dst」的
/// 非法头(对端解析必败),v2 静默 UNSPEC 连源地址一起丢。
/// v4→v6 用 ipv4-mapped 合成(信息无损);v6 dst 无法映回 v4 的组合
/// 返回 None(调用方 UNSPEC 兜底,已无法两全)。
fn unify_family(info: &ProxyProtoInfo) -> Option<ProxyProtoInfo> {
    use std::net::IpAddr;
    match (info.src.ip(), info.dst.ip()) {
        (IpAddr::V6(_), IpAddr::V4(d4)) => Some(ProxyProtoInfo {
            src: info.src,
            dst: std::net::SocketAddr::new(IpAddr::V6(d4.to_ipv6_mapped()), info.dst.port()),
        }),
        (IpAddr::V4(_), IpAddr::V6(d6)) => d6.to_ipv4_mapped().map(|v4| ProxyProtoInfo {
            src: info.src,
            dst: std::net::SocketAddr::new(std::net::IpAddr::V4(v4), info.dst.port()),
        }),
        _ => Some(info.clone()),
    }
}

/// 栈上格式化缓冲(fmt::Write 落栈,零堆分配)。
struct StackBuf {
    b: [u8; 128],
    len: usize,
}

impl std::fmt::Write for StackBuf {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        if self.len + s.len() > self.b.len() {
            return Err(std::fmt::Error);
        }
        self.b[self.len..][..s.len()].copy_from_slice(s.as_bytes());
        self.len += s.len();
        Ok(())
    }
}

/// 编码 v1 头。
///
/// L-H d(coreProtocol-2,首轮漏收):修前 format! 一次 String 分配 +
/// into_bytes 二次分配;现栈上格式化,仅最终一次分配出 Vec(接口不变)。
pub fn encode_v1(info: &ProxyProtoInfo) -> Vec<u8> {
    let info = match unify_family(info) {
        Some(i) => i,
        None => {
            tracing::debug!(?info, "proxy proto v1: 无法统一地址族,降级 TCP4 占位");
            // v1 无 UNSPEC;保住源地址的前提下选 src 的族
            let dst = if info.src.is_ipv4() {
                "127.0.0.1:0".parse().unwrap()
            } else {
                "[::1]:0".parse().unwrap()
            };
            ProxyProtoInfo { src: info.src, dst }
        }
    };
    let family = if info.src.is_ipv4() { "TCP4" } else { "TCP6" };
    let mut buf = StackBuf {
        b: [0; 128],
        len: 0,
    };
    let _ = write!(
        buf,
        "PROXY {family} {} {} {} {}\r\n",
        info.src.ip(),
        info.dst.ip(),
        info.src.port(),
        info.dst.port()
    );
    buf.b[..buf.len].to_vec()
}

/// 编码 v2 头(PROXY 指令,即包含客户端地址)。
///
/// L-H d:修前中间 `addrs` Vec(chain+collect)再整段拷入 out —— 现
/// 直接分段 extend,无中间分配;混族经 unify_family 合成(L-F b)。
pub fn encode_v2(info: &ProxyProtoInfo) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + 36);
    out.extend_from_slice(V2_SIG);
    // ver/cmd + fam + len 占位,写完地址段后回填(fam 决定长度)
    out.extend_from_slice(&[0x21, 0x00, 0x00, 0x00]);
    let unified = unify_family(info);
    let fam: u8 = match unified.as_ref() {
        Some(u) => match (&u.src.ip(), &u.dst.ip()) {
            (std::net::IpAddr::V4(s), std::net::IpAddr::V4(d)) => {
                out.extend_from_slice(&s.octets());
                out.extend_from_slice(&d.octets());
                out.extend_from_slice(&u.src.port().to_be_bytes());
                out.extend_from_slice(&u.dst.port().to_be_bytes());
                0x11
            }
            (std::net::IpAddr::V6(s), std::net::IpAddr::V6(d)) => {
                out.extend_from_slice(&s.octets());
                out.extend_from_slice(&d.octets());
                out.extend_from_slice(&u.src.port().to_be_bytes());
                out.extend_from_slice(&u.dst.port().to_be_bytes());
                0x21
            }
            // unify 后理论不可达
            _ => 0x00,
        },
        None => {
            // 真混族且无法映射:仍 UNSPEC,但显式留痕(修前静默)
            tracing::warn!(
                ?info,
                "proxy proto v2: 混族地址无法统一,UNSPEC 降级(源地址丢失)"
            );
            0x00
        }
    };
    out[13] = fam;
    let total = (out.len() - 16) as u16;
    out[14..16].copy_from_slice(&total.to_be_bytes());
    out
}

/// 尝试从缓冲解析 PROXY protocol 头(v1 或 v2)。
/// `Ok(None)` = 数据不足(需要更多字节);
/// `Ok(Some((info, consumed)))` = 解析成功。
/// 不以 PROXY 协议开头时返回 `Err(NotProxyProtocol)`(调用方按普通流量处理)。
#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("not a proxy protocol header")]
    NotProxyProtocol,
    #[error("malformed proxy protocol header: {0}")]
    Malformed(String),
    #[error("proxy protocol header too large")]
    TooLarge,
}

/// 解析入站 PROXY protocol v1/v2 头。
///
/// 返回 `Ok(None)` 表示当前字节不足以判断完整头部，调用方应继续读；
/// 返回 `Ok(Some((info, consumed)))` 表示成功消费 `consumed` 字节；
/// v1 `PROXY UNKNOWN\r\n` 与 v2 `LOCAL` 命令返回全零占位地址 `0.0.0.0:0`；
/// 非 PROXY 前缀返回 `Err(ParseError::NotProxyProtocol)`。
pub fn parse_header(buf: &[u8]) -> Result<Option<(ProxyProtoInfo, usize)>, ParseError> {
    if buf.is_empty() {
        return Ok(None);
    }
    // 两条线的部分前缀都可能是"尚不完整"
    if buf.len() < 12 && V2_SIG[..buf.len()] == buf[..] {
        return Ok(None);
    }
    if buf.len() < 6 && b"PROXY "[..buf.len()] == buf[..] {
        return Ok(None);
    }
    if buf.len() >= 12 && &buf[..12] == V2_SIG {
        return parse_v2(buf);
    }
    if buf.len() >= 6 && &buf[..6] == b"PROXY " {
        return parse_v1(buf);
    }
    Err(ParseError::NotProxyProtocol)
}

/// 零堆分配解析 PROXY protocol v1 文本头（HAProxy §2.1 上限 107 字节含 CRLF）。
fn parse_v1(buf: &[u8]) -> Result<Option<(ProxyProtoInfo, usize)>, ParseError> {
    const MAX_V1_LEN: usize = 107;
    let scan_len = buf.len().min(MAX_V1_LEN);
    let end = match buf[..scan_len].windows(2).position(|w| w == b"\r\n") {
        Some(p) => p + 2,
        None => {
            if buf.len() >= MAX_V1_LEN {
                return Err(ParseError::TooLarge);
            }
            return Ok(None);
        }
    };
    let line = std::str::from_utf8(&buf[..end - 2])
        .map_err(|_| ParseError::Malformed("invalid utf8".into()))?;
    let mut it = line.split(' ');
    let magic = it
        .next()
        .ok_or_else(|| ParseError::Malformed("missing magic".into()))?;
    if magic != "PROXY" {
        return Err(ParseError::NotProxyProtocol);
    }
    let proto = it
        .next()
        .ok_or_else(|| ParseError::Malformed("missing protocol".into()))?;
    if proto == "UNKNOWN" {
        let zero = SocketAddr::from((std::net::Ipv4Addr::UNSPECIFIED, 0));
        return Ok(Some((
            ProxyProtoInfo {
                src: zero,
                dst: zero,
            },
            end,
        )));
    }
    let src_ip_s = it
        .next()
        .ok_or_else(|| ParseError::Malformed("missing src ip".into()))?;
    let dst_ip_s = it
        .next()
        .ok_or_else(|| ParseError::Malformed("missing dst ip".into()))?;
    let src_port_s = it
        .next()
        .ok_or_else(|| ParseError::Malformed("missing src port".into()))?;
    let dst_port_s = it
        .next()
        .ok_or_else(|| ParseError::Malformed("missing dst port".into()))?;
    if it.next().is_some() {
        return Err(ParseError::Malformed("unexpected trailing field".into()));
    }
    let parse_strict_port = |s: &str, label: &str| -> Result<u16, ParseError> {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ParseError::Malformed(label.into()));
        }
        s.parse().map_err(|_| ParseError::Malformed(label.into()))
    };
    let src_port = parse_strict_port(src_port_s, "bad src port")?;
    let dst_port = parse_strict_port(dst_port_s, "bad dst port")?;
    let (src, dst) = match proto {
        "TCP4" => {
            let s: std::net::Ipv4Addr = src_ip_s
                .parse()
                .map_err(|_| ParseError::Malformed("bad v4 src ip".into()))?;
            let d: std::net::Ipv4Addr = dst_ip_s
                .parse()
                .map_err(|_| ParseError::Malformed("bad v4 dst ip".into()))?;
            (
                SocketAddr::from((s, src_port)),
                SocketAddr::from((d, dst_port)),
            )
        }
        "TCP6" => {
            let s: std::net::Ipv6Addr = src_ip_s
                .parse()
                .map_err(|_| ParseError::Malformed("bad v6 src ip".into()))?;
            let d: std::net::Ipv6Addr = dst_ip_s
                .parse()
                .map_err(|_| ParseError::Malformed("bad v6 dst ip".into()))?;
            (
                SocketAddr::from((s, src_port)),
                SocketAddr::from((d, dst_port)),
            )
        }
        _ => return Err(ParseError::Malformed("unsupported protocol".into())),
    };
    Ok(Some((ProxyProtoInfo { src, dst }, end)))
}

fn parse_v2(buf: &[u8]) -> Result<Option<(ProxyProtoInfo, usize)>, ParseError> {
    if buf.len() < 16 {
        return Ok(None);
    }
    let ver_cmd = buf[12];
    if ver_cmd >> 4 != 2 {
        return Err(ParseError::Malformed("bad version".into()));
    }
    let cmd = ver_cmd & 0x0f;
    if cmd > 1 {
        return Err(ParseError::Malformed("bad command".into()));
    }
    let fam = buf[13];
    let len = u16::from_be_bytes([buf[14], buf[15]]) as usize;
    if len > 65535 - 16 {
        return Err(ParseError::TooLarge);
    }
    if buf.len() < 16 + len {
        return Ok(None);
    }
    // LOCAL (0x20)：健康检查/本机直连，保留消费长度并返回全零占位地址
    if cmd == 0 {
        let zero = SocketAddr::from((std::net::Ipv4Addr::UNSPECIFIED, 0));
        return Ok(Some((
            ProxyProtoInfo {
                src: zero,
                dst: zero,
            },
            16 + len,
        )));
    }
    let body = &buf[16..16 + len];
    let (src, dst) = match fam {
        0x11 | 0x12 => {
            if body.len() < 12 {
                return Err(ParseError::Malformed("short v4 body".into()));
            }
            let mut s4 = [0u8; 4];
            let mut d4 = [0u8; 4];
            s4.copy_from_slice(&body[0..4]);
            d4.copy_from_slice(&body[4..8]);
            let sport = u16::from_be_bytes([body[8], body[9]]);
            let dport = u16::from_be_bytes([body[10], body[11]]);
            (
                SocketAddr::from((std::net::Ipv4Addr::from(s4), sport)),
                SocketAddr::from((std::net::Ipv4Addr::from(d4), dport)),
            )
        }
        0x21 | 0x22 => {
            if body.len() < 36 {
                return Err(ParseError::Malformed("short v6 body".into()));
            }
            let mut s6 = [0u8; 16];
            let mut d6 = [0u8; 16];
            s6.copy_from_slice(&body[0..16]);
            d6.copy_from_slice(&body[16..32]);
            let sport = u16::from_be_bytes([body[32], body[33]]);
            let dport = u16::from_be_bytes([body[34], body[35]]);
            (
                SocketAddr::from((std::net::Ipv6Addr::from(s6), sport)),
                SocketAddr::from((std::net::Ipv6Addr::from(d6), dport)),
            )
        }
        0x00 => {
            // UNSPEC:0.0.0.0:0
            ("0.0.0.0:0".parse().unwrap(), "0.0.0.0:0".parse().unwrap())
        }
        _ => return Err(ParseError::Malformed("unsupported family".into())),
    };
    Ok(Some((ProxyProtoInfo { src, dst }, 16 + len)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v1_roundtrip() {
        let info = ProxyProtoInfo {
            src: "1.2.3.4:5678".parse().unwrap(),
            dst: "10.0.0.1:80".parse().unwrap(),
        };
        let hdr = encode_v1(&info);
        let (parsed, n) = parse_header(&hdr).unwrap().unwrap();
        assert_eq!(parsed, info);
        assert_eq!(n, hdr.len());
    }

    #[test]
    fn v2_roundtrip_v4_v6() {
        for (s, d) in [
            ("1.2.3.4:5678", "10.0.0.1:80"),
            ("[2001:db8::1]:443", "[::ffff:10.0.0.1]:80"),
        ] {
            let info = ProxyProtoInfo {
                src: s.parse().unwrap(),
                dst: d.parse().unwrap(),
            };
            let hdr = encode_v2(&info);
            let (parsed, n) = parse_header(&hdr).unwrap().unwrap();
            assert_eq!(parsed, info);
            assert_eq!(n, hdr.len());
        }
    }

    #[test]
    fn partial_header_needs_more() {
        let info = ProxyProtoInfo {
            src: "1.2.3.4:5678".parse().unwrap(),
            dst: "10.0.0.1:80".parse().unwrap(),
        };
        let hdr = encode_v2(&info);
        assert!(parse_header(&hdr[..8]).unwrap().is_none());
        assert!(parse_header(&hdr[..20]).unwrap().is_none());
    }

    /// L-F b:混族(src v6 + v4 占位 dst)—— v1 必须产出合法 TCP6 行、
    /// v2 保留 v6 源(修前 v1 行非法、v2 UNSPEC 丢源)。
    #[test]
    fn lh_mixed_family_synthesizes_dst() {
        let info = ProxyProtoInfo {
            src: "[2001:db8::9]:443".parse().unwrap(),
            dst: "127.0.0.1:0".parse().unwrap(),
        };
        let h1 = encode_v1(&info);
        let (p1, _) = parse_header(&h1).unwrap().unwrap();
        assert_eq!(p1.src, info.src, "v1 混族不得丢源");
        assert!(p1.dst.is_ipv6(), "v1 dst 须与源同族");
        let h2 = encode_v2(&info);
        let (p2, _) = parse_header(&h2).unwrap().unwrap();
        assert_eq!(p2.src, info.src, "v2 混族不得 UNSPEC 丢源");
    }

    #[test]
    fn non_proxy_rejected() {
        assert!(matches!(
            parse_header(b"GET / HTTP/1.1\r\n"),
            Err(ParseError::NotProxyProtocol)
        ));
        // v1 前缀但未结束
        assert!(parse_header(b"PROXY TCP4 1.2.3").unwrap().is_none());
    }

    #[test]
    fn v1_unknown_and_v2_local_and_bad_cmd() {
        let (u, n) = parse_header(b"PROXY UNKNOWN\r\nhello").unwrap().unwrap();
        assert_eq!(n, 15);
        assert_eq!(u.src.port(), 0);

        // v2 LOCAL (0x20) + 0 字节体
        let mut local = Vec::from(V2_SIG);
        local.extend_from_slice(&[0x20, 0x00, 0x00, 0x00]);
        let (l, n) = parse_header(&local).unwrap().unwrap();
        assert_eq!(n, 16);
        assert_eq!(l.src.port(), 0);

        // v2 非法命令 (0x22) 必须报错
        let mut bad = Vec::from(V2_SIG);
        bad.extend_from_slice(&[0x22, 0x11, 0x00, 0x00]);
        assert!(matches!(parse_header(&bad), Err(ParseError::Malformed(_))));

        // v1 超过 107 字节无 CRLF → TooLarge
        let long = vec![b'a'; 120];
        let mut hdr = b"PROXY ".to_vec();
        hdr.extend_from_slice(&long);
        assert!(matches!(parse_header(&hdr), Err(ParseError::TooLarge)));

        // 前 5 字节是 PROXY 但第 6 字节非空格 → 立即快败，不阻塞等待 CRLF
        assert!(matches!(
            parse_header(b"PROXYX"),
            Err(ParseError::NotProxyProtocol)
        ));
        // 带 '+' 的非纯数字端口拒绝
        assert!(matches!(
            parse_header(b"PROXY TCP4 1.2.3.4 5.6.7.8 +80 443\r\n"),
            Err(ParseError::Malformed(_))
        ));
    }
}
