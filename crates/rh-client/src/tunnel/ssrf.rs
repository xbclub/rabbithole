//! 出口 SSRF 与 DNS Rebinding 防护。
//!
//! 当 `allow_private_targets == false` 时：
//! 1. 强制拒绝端口 `0` 与空主机名；
//! 2. 解析目标地址（IP 字面量零 DNS 直接解析，域名经 `lookup_host` 解析）；
//! 3. 对每个解析出的 `SocketAddr` 先调用 `ip.to_canonical()`（防止 `::ffff:127.0.0.1`
//!    等 IPv4-mapped IPv6 绕过），再逐网段拦截回环、私网、CGNAT、链路本地、云元数据、
//!    NAT64、IPv4-translated、6to4、Teredo、多播与保留网段；
//! 4. 仅返回通过校验的 `SocketAddr` 列表，调用方直接连接解析后的 `SocketAddr`，
//!    彻底阻断 DNS Rebinding。

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// 判断 IP 是否属于禁止转发的非公网/特殊用途地址段。
pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => is_forbidden_v6(v6),
    }
}

fn is_forbidden_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    // 0.0.0.0/8 (本网/未指定)
    if o[0] == 0 {
        return true;
    }
    // 10.0.0.0/8 (RFC 1918 私网)
    if o[0] == 10 {
        return true;
    }
    // 100.64.0.0/10 (RFC 6598 CGNAT)
    if o[0] == 100 && (o[1] & 0b1100_0000) == 64 {
        return true;
    }
    // 127.0.0.0/8 (回环)
    if o[0] == 127 {
        return true;
    }
    // 169.254.0.0/16 (链路本地 / 云元数据 169.254.169.254)
    if o[0] == 169 && o[1] == 254 {
        return true;
    }
    // 172.16.0.0/12 (RFC 1918 私网)
    if o[0] == 172 && (16..=31).contains(&o[1]) {
        return true;
    }
    // 192.0.0.0/24 (IETF 协议保留)
    if o[0] == 192 && o[1] == 0 && o[2] == 0 {
        return true;
    }
    // 192.168.0.0/16 (RFC 1918 私网)
    if o[0] == 192 && o[1] == 168 {
        return true;
    }
    // 198.18.0.0/15 (RFC 2544 基准测试)
    if o[0] == 198 && (o[1] == 18 || o[1] == 19) {
        return true;
    }
    // 224.0.0.0/4 (多播) + 240.0.0.0/4 (保留与广播 255.255.255.255)
    if o[0] >= 224 {
        return true;
    }
    false
}

fn is_forbidden_v6(ip: Ipv6Addr) -> bool {
    let seg = ip.segments();
    // ::/96 (RFC 4291 已废弃 IPv4-compatible IPv6，含 ::、::1 与 ::127.0.0.1，to_canonical 不解映射)
    if seg[0] == 0 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 && seg[4] == 0 && seg[5] == 0 {
        return true;
    }
    // ff00::/8 (多播)
    if ip.is_multicast() {
        return true;
    }
    // fc00::/7 (ULA 唯一本地地址)
    if (seg[0] & 0xfe00) == 0xfc00 {
        return true;
    }
    // fe80::/10 (链路本地) & fec0::/10 (RFC 3879 已废弃站点本地地址)
    if (seg[0] & 0xffc0) == 0xfe80 || (seg[0] & 0xffc0) == 0xfec0 {
        return true;
    }
    // 100::/64 (RFC 6666 丢弃前缀)
    if seg[0] == 0x0100 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 {
        return true;
    }
    // 64:ff9b::/96 (RFC 6052 Well-Known NAT64) & 64:ff9b:1::/48 (RFC 8215 Local-Use NAT64)
    if seg[0] == 0x0064 && seg[1] == 0xff9b {
        if seg[2] == 0 && seg[3] == 0 && seg[4] == 0 && seg[5] == 0 {
            return true;
        }
        if seg[2] == 0x0001 {
            return true;
        }
    }
    // ::ffff:0:0:0/96 (RFC 2765 IPv4-translated，to_canonical 不解映射此段)
    if seg[0] == 0 && seg[1] == 0 && seg[2] == 0 && seg[3] == 0 && seg[4] == 0xffff && seg[5] == 0 {
        return true;
    }
    // 2002::/16 (6to4 隧道前缀，可嵌入任意 IPv4 私网地址)
    if seg[0] == 0x2002 {
        return true;
    }
    // 2001::/32 (Teredo 隧道前缀)
    if seg[0] == 0x2001 && seg[1] == 0x0000 {
        return true;
    }
    false
}

/// 拆分并校验 `host:port`（支持 `[ipv6]:port`、`ipv4:port`、`domain:port`），拒绝端口 `0`。
pub fn split_host_port(target_addr: &str) -> io::Result<(&str, u16)> {
    let s = target_addr.trim();
    if s.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty target_addr",
        ));
    }
    let (host, port_s) = if let Some(rest) = s.strip_prefix('[') {
        let (h, p) = rest.split_once("]:").ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid bracketed target_addr")
        })?;
        (h, p)
    } else {
        s.rsplit_once(':').ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "missing port in target_addr")
        })?
    };
    if host.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty host in target_addr",
        ));
    }
    let port: u16 = port_s
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid port"))?;
    if port == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "target port 0 is forbidden",
        ));
    }
    Ok((host, port))
}

/// 解析 `target_addr` 并执行 SSRF 策略校验，返回可直接拨号的合法 `SocketAddr` 列表。
pub async fn resolve_and_check_target(
    target_addr: &str,
    allow_private: bool,
) -> io::Result<Vec<SocketAddr>> {
    let (host, port) = split_host_port(target_addr)?;
    // IP 字面量零 DNS 直接解析
    if let Ok(ip) = host.parse::<IpAddr>() {
        if !allow_private && is_forbidden_ip(ip) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("ssrf blocked private/special target ip: {ip}"),
            ));
        }
        return Ok(vec![SocketAddr::new(ip, port)]);
    }

    let resolved: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
    if resolved.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("dns resolved 0 addresses for {host}"),
        ));
    }
    if allow_private {
        return Ok(resolved);
    }
    let mut allowed = Vec::with_capacity(resolved.len());
    for addr in resolved {
        if !is_forbidden_ip(addr.ip()) {
            allowed.push(addr);
        }
    }
    if allowed.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("ssrf blocked all resolved addresses for {host}"),
        ));
    }
    Ok(allowed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_all_private_and_special_ranges() {
        let blocked = [
            "0.0.0.1",
            "10.0.0.1",
            "100.64.0.1",
            "100.127.255.254",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.254",
            "192.0.0.1",
            "192.168.1.1",
            "198.18.0.1",
            "198.19.255.254",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::127.0.0.1",
            "::169.254.169.254",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "::ffff:0:127.0.0.1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "100::1",
            "64:ff9b::169.254.169.254",
            "64:ff9b:1::127.0.0.1",
            "2002:7f00:0001::1",
            "2001::1",
        ];
        for s in blocked {
            let ip: IpAddr = s.parse().unwrap();
            assert!(is_forbidden_ip(ip), "expected {s} to be blocked");
        }

        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "100.63.255.255",
            "100.128.0.1",
            "172.32.0.1",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
        ];
        for s in allowed {
            let ip: IpAddr = s.parse().unwrap();
            assert!(!is_forbidden_ip(ip), "expected {s} to be allowed");
        }
    }

    #[tokio::test]
    async fn resolve_checks_port_zero_and_private_policy() {
        assert!(resolve_and_check_target("1.1.1.1:0", true).await.is_err());
        assert!(resolve_and_check_target("127.0.0.1:80", false)
            .await
            .is_err());
        assert!(resolve_and_check_target("[::ffff:127.0.0.1]:80", false)
            .await
            .is_err());
        assert!(resolve_and_check_target("127.0.0.1:80", true).await.is_ok());
        assert_eq!(
            resolve_and_check_target("1.1.1.1:443", false)
                .await
                .unwrap(),
            vec!["1.1.1.1:443".parse::<SocketAddr>().unwrap()]
        );
    }
}
