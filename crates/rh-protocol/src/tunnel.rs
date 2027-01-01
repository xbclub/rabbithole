//! 客户端直连中转隧道（Direct Tunnel）控制面与直连面协议类型。
//!
//! - 控制面同步实体：`RelayListenerSpec`、`TunnelRouteSpec`、`TunnelForwardSpec`；
//! - 控制面上报/诊断消息：`TunnelTrafficReport`、`TunnelProbeReport`、`TunnelDiagnose`；
//! - 直连面（`Upstream rh-client ↔ Downstream rh-client`）帧载荷：`PeerHello`..`PeerOpenStream`。

use crate::message::ProxyProto;
use serde::{Deserialize, Serialize};

/// 客户端在 `Hello.capabilities` 中声明支持直连隧道的能力标识。
pub const CAPABILITY_DIRECT_TUNNEL: &str = "direct_tunnel";

/// 客户端在 `Hello.capabilities` 中声明支持按跳反向建链与节点级共享中继口（1B + 2B）的能力标识。
pub const CAPABILITY_REVERSE_SHARED_RELAY: &str = "reverse_shared_relay";

/// 五类直连隧道同步实体在 `SyncEntity` / `ServiceRemove.entity_type` / `ApplyResult.entity`
/// 三处完全统一的字面量常量。
pub const ENTITY_RELAY_LISTENER: &str = "relay_listener";
pub const ENTITY_TUNNEL_ROUTE: &str = "tunnel_route";
pub const ENTITY_TUNNEL_FORWARD: &str = "tunnel_forward";
pub const ENTITY_NODE_RELAY: &str = "node_relay";
pub const ENTITY_REVERSE_DIAL: &str = "reverse_dial";

/// 节点级共享中继监听器的固定单实例实体 ID（每客户端至多 1 个）。
pub const NODE_RELAY_ENTITY_ID: u64 = 1;

/// 多跳转发最大跳数（亦为 `PeerOpenStream.hop_ttl` 默认初值与入站钳制上限）。
pub const DEFAULT_HOP_TTL: u8 = 8;

/// 直连面协议版本。
pub const PEER_PROTOCOL_VERSION: u8 = 1;

/// 直连隧道传输载体（默认 `Tls`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TunnelTransport {
    #[default]
    Tls,
    Quic,
    Kcp,
    Ws,
    Wss,
    Tcp,
}

impl TunnelTransport {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "tls" => Some(Self::Tls),
            "quic" => Some(Self::Quic),
            "kcp" => Some(Self::Kcp),
            "ws" => Some(Self::Ws),
            "wss" => Some(Self::Wss),
            "tcp" => Some(Self::Tcp),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Tls => "tls",
            Self::Quic => "quic",
            Self::Kcp => "kcp",
            Self::Ws => "ws",
            Self::Wss => "wss",
            Self::Tcp => "tcp",
        }
    }

    /// 传输层是否提供加密（加密载体必须校验 `PEER_CERT`）。
    pub fn is_encrypted(&self) -> bool {
        matches!(self, Self::Tls | Self::Wss | Self::Quic)
    }

    /// L4 端口命名空间（`"tcp"` 或 `"udp"`），用于端口冲突判定。
    pub fn l4_proto(&self) -> &'static str {
        match self {
            Self::Tls | Self::Ws | Self::Wss | Self::Tcp => "tcp",
            Self::Quic | Self::Kcp => "udp",
        }
    }
}

/// 中继监听器角色（出口或中间跳）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TunnelNodeRole {
    Middle,
    Exit,
}

/// 路由/目标选路策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteStrategy {
    #[default]
    Fifo,
    Round,
    Rand,
    BestRtt,
}

impl RouteStrategy {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "fifo" => Some(Self::Fifo),
            "round" => Some(Self::Round),
            "rand" => Some(Self::Rand),
            "best_rtt" => Some(Self::BestRtt),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::Round => "round",
            Self::Rand => "rand",
            Self::BestRtt => "best_rtt",
        }
    }
}

/// 入口转发监听协议。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ForwardProto {
    Tcp,
    Udp,
    #[default]
    #[serde(rename = "tcp+udp")]
    TcpUdp,
}

impl ForwardProto {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "tcp" => Some(Self::Tcp),
            "udp" => Some(Self::Udp),
            "tcp+udp" => Some(Self::TcpUdp),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Udp => "udp",
            Self::TcpUdp => "tcp+udp",
        }
    }

    pub fn has_tcp(&self) -> bool {
        matches!(self, Self::Tcp | Self::TcpUdp)
    }

    pub fn has_udp(&self) -> bool {
        matches!(self, Self::Udp | Self::TcpUdp)
    }
}

/// 业务流 L4 类型（写入 `PeerOpenStream`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamProto {
    Tcp,
    Udp,
}

/// 直连隧道单跳建链方向（`Forward` = 上游主动拨下游；`Reverse` = 下游主动反向拨上游）。
/// 默认 `Forward`，保证与 `v0.10.x` 老客户端线格式完全兼容。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerLinkMode {
    #[default]
    Forward,
    Reverse,
}

// ============ 控制面下发实体（S → C） ============

/// 节点级共享中继口配置（每客户端至多 1 个，固定 `id = NODE_RELAY_ENTITY_ID`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRelaySpec {
    #[serde(default = "default_node_relay_id")]
    pub id: u64,
    pub enabled: bool,
    pub listen_addr: String,
    pub listen_port: u16,
    #[serde(default)]
    pub transport: TunnelTransport,
}

fn default_node_relay_id() -> u64 {
    NODE_RELAY_ENTITY_ID
}

/// 出口 / 中转客户端：监听上游加密多路复用载体（或向本机共享中继口注册绑定）。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayListenerSpec {
    pub id: u64,
    pub tunnel_id: u64,
    pub role: TunnelNodeRole,
    pub enabled: bool,
    pub listen_addr: String,
    pub listen_port: u16,
    #[serde(default)]
    pub transport: TunnelTransport,
    pub auth_secret: String,
    #[serde(default)]
    pub auth_secret_old: String,
    #[serde(default)]
    pub allow_private_targets: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_route_id: Option<u64>,
    /// 是否复用本节点共享中继口（true 时不单独 bind 端口，仅在 `RelayIngressHub` 注册绑定）。
    #[serde(default)]
    pub use_shared_relay: bool,
}

impl std::fmt::Debug for RelayListenerSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayListenerSpec")
            .field("id", &self.id)
            .field("tunnel_id", &self.tunnel_id)
            .field("role", &self.role)
            .field("enabled", &self.enabled)
            .field("listen_addr", &self.listen_addr)
            .field("listen_port", &self.listen_port)
            .field("transport", &self.transport)
            .field(
                "auth_secret",
                &if self.auth_secret.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field(
                "auth_secret_old",
                &if self.auth_secret_old.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("allow_private_targets", &self.allow_private_targets)
            .field("next_route_id", &self.next_route_id)
            .field("use_shared_relay", &self.use_shared_relay)
            .finish()
    }
}

/// 上游出向路由在存在反向下一跳时的接收监听端点配置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReverseListenConfig {
    #[serde(default)]
    pub use_shared_relay: bool,
    #[serde(default)]
    pub listen_addr: String,
    #[serde(default)]
    pub listen_port: u16,
    #[serde(default)]
    pub transport: TunnelTransport,
}

/// 入口 / 中转客户端：指向下一跳的候选端点池与隧道级限速。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TunnelRouteSpec {
    pub id: u64,
    pub tunnel_id: u64,
    pub enabled: bool,
    #[serde(default)]
    pub strategy: RouteStrategy,
    #[serde(default = "default_fail_timeout_s")]
    pub fail_timeout_s: u64,
    #[serde(default = "default_max_fails")]
    pub max_fails: u32,
    #[serde(default)]
    pub retries: u32,
    #[serde(default)]
    pub use_compression: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<String>,
    pub peers: Vec<PeerTarget>,
    /// 当 `peers` 包含至少一个 `Reverse` 候选时，描述本端接收反向载体的监听端点配置。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverse_listen: Option<ReverseListenConfig>,
}

fn default_fail_timeout_s() -> u64 {
    60
}

fn default_max_fails() -> u32 {
    1
}

/// 下一跳候选端点（正向拨号目标或反向注册槽位）。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerTarget {
    pub node_id: u64,
    /// 正向模式为对端拨号地址 `"host:port"`；反向模式在 `TunnelRouteSpec.peers` 中为空串 `""`。
    pub addr: String,
    #[serde(default)]
    pub transport: TunnelTransport,
    pub auth_secret: String,
    /// 并发物理载体数（客户端按 `clamp(1, 4)` 归一化；TCP 系默认 2、QUIC/KCP 默认 1）。
    #[serde(default)]
    pub pool_carriers: u16,
    /// 本候选的建链方向（默认 `Forward`）。
    #[serde(default)]
    pub connect_mode: PeerLinkMode,
    /// 反向模式下上游监听方在 60s 密钥轮换宽限期内接受的旧密钥。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub auth_secret_old: String,
    /// 反向模式下允许注册到该槽位的下游 `client_id`（用于常量时间身份校验与诊断标识）。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub peer_client_id: String,
}

impl std::fmt::Debug for PeerTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerTarget")
            .field("node_id", &self.node_id)
            .field("addr", &self.addr)
            .field("transport", &self.transport)
            .field(
                "auth_secret",
                &if self.auth_secret.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field(
                "auth_secret_old",
                &if self.auth_secret_old.is_empty() {
                    ""
                } else {
                    "[REDACTED]"
                },
            )
            .field("pool_carriers", &self.pool_carriers)
            .field("connect_mode", &self.connect_mode)
            .field("peer_client_id", &self.peer_client_id)
            .finish()
    }
}

/// NAT 出口 / 中转客户端：主动反向拨号上一跳监听端点并承接上游发起的业务流。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReverseDialSpec {
    /// 对应 `direct_tunnel_nodes.id`（亦为反向握手 `PeerHello.node_id` 唯一身份值）。
    pub id: u64,
    pub tunnel_id: u64,
    pub role: TunnelNodeRole,
    pub enabled: bool,
    #[serde(default)]
    pub allow_private_targets: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_route_id: Option<u64>,
    /// 上一跳（`hop - 1`）的全部可达监听端点（支持多入口 / 多上游中转）。
    pub upstreams: Vec<PeerTarget>,
}

/// 入口客户端：业务端口监听 + 规则级限速与并发上限。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TunnelForwardSpec {
    pub id: u64,
    pub tunnel_id: u64,
    pub route_id: u64,
    pub name: String,
    pub enabled: bool,
    #[serde(default)]
    pub protocol: ForwardProto,
    pub bind_addr: String,
    pub bind_port: u16,
    pub remote_addrs: Vec<String>,
    #[serde(default)]
    pub target_strategy: RouteStrategy,
    #[serde(default)]
    pub proxy_proto_in: ProxyProto,
    #[serde(default)]
    pub proxy_proto_out: ProxyProto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<String>,
    #[serde(default)]
    pub max_conns: u32,
    /// 规则级有序优先出口节点 ID 列表（为空时沿用隧道默认选路策略；非空时出口跳按序优选，全不可用自动故障转移）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preferred_exit_node_ids: Vec<u64>,
}

// ============ 控制面上报与诊断消息 ============

/// 入口客户端周期上报的转发规则流量增量（C → S）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TunnelTrafficReport {
    pub seq: u64,
    pub items: Vec<ForwardTrafficDelta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardTrafficDelta {
    pub forward_id: u64,
    pub delta_in: u64,
    pub delta_out: u64,
    pub active_conns: u32,
}

/// 服务端下发的分段诊断指令（S → C）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TunnelDiagnose {
    pub request_id: u64,
    pub tunnel_id: u64,
    #[serde(default)]
    pub target_addr: String,
    /// 多目标并发探测列表（转发规则级诊断时携带全部 `remote_addrs`；老客户端自动回落读 `target_addr`）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_addrs: Vec<String>,
    #[serde(default = "default_diagnose_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_diagnose_timeout_ms() -> u64 {
    5000
}

/// 客户端回报的分段诊断结果（C → S）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TunnelProbeReport {
    pub request_id: u64,
    pub tunnel_id: u64,
    pub results: Vec<ProbeHopResult>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeHopResult {
    pub node_id: u64,
    pub addr: String,
    pub ok: bool,
    /// 单跳真实 1-RTT 延迟（中继跳经 PEER_PING/PEER_PONG 实测；出口跳为目标 TCP 建连 1-RTT）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rtt_ms: Option<u64>,
    /// 可选：冷启动完整建连 + TLS/PEER_AUTH/PEER_CERT 安全握手总耗时（毫秒）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handshake_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// ============ 直连面握手与流首帧（Upstream ↔ Downstream） ============

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerHello {
    pub tunnel_id: u64,
    pub version: u8,
    pub client_id: String,
    #[serde(default)]
    pub carrier_index: u16,
    /// 建链模式（`Forward` = 上游拨下游；`Reverse` = 下游反向拨上游）。缺省 `Forward` 兼容 `v0.10.x`。
    #[serde(default)]
    pub mode: PeerLinkMode,
    /// 目标绑定节点 ID：`Forward` 为下游监听节点 `id`（老客户端缺省 `0`）；
    /// `Reverse` 恒为发起拨号的下游节点 `id`（`ReverseDialSpec.id`，严禁填上游 `node_id`）。
    #[serde(default)]
    pub node_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerChallenge {
    pub nonce: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerAuth {
    pub auth: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerAuthAck {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default = "default_peer_heartbeat_s")]
    pub heartbeat_interval_s: u32,
}

fn default_peer_heartbeat_s() -> u32 {
    15
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerCert {
    pub nonce_b64: String,
    pub cert_der_b64: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerPing {
    pub ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerPong {
    pub ts_ms: i64,
}

/// 每条业务流首帧：随后 TCP 退化为裸流、UDP 收发 `UDP_PACKET` 帧。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerOpenStream {
    pub tunnel_id: u64,
    pub forward_id: u64,
    pub proto: StreamProto,
    pub target_addr: String,
    #[serde(default)]
    pub src_addr: String,
    #[serde(default)]
    pub flags: u8,
    #[serde(default)]
    pub proxy_proto_out: ProxyProto,
    #[serde(default = "default_hop_ttl")]
    pub hop_ttl: u8,
    /// 规则级有序优先出口节点 ID 列表（沿多跳链路透传至出口跳选路）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preferred_exit_node_ids: Vec<u64>,
}

fn default_hop_ttl() -> u8 {
    DEFAULT_HOP_TTL
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tunnel_transport_defaults_to_tls() {
        assert_eq!(TunnelTransport::default(), TunnelTransport::Tls);
        assert!(TunnelTransport::Tls.is_encrypted());
        assert!(TunnelTransport::Wss.is_encrypted());
        assert!(TunnelTransport::Quic.is_encrypted());
        assert!(!TunnelTransport::Tcp.is_encrypted());
        assert!(!TunnelTransport::Ws.is_encrypted());
        assert!(!TunnelTransport::Kcp.is_encrypted());
        assert_eq!(TunnelTransport::Tls.l4_proto(), "tcp");
        assert_eq!(TunnelTransport::Quic.l4_proto(), "udp");
        assert_eq!(TunnelTransport::Kcp.l4_proto(), "udp");
    }

    #[test]
    fn peer_open_stream_roundtrip() {
        let open = PeerOpenStream {
            tunnel_id: 7,
            forward_id: 12,
            proto: StreamProto::Tcp,
            target_addr: "example.com:443".into(),
            src_addr: "1.2.3.4:5678".into(),
            flags: crate::forward_flags::COMPRESSED,
            proxy_proto_out: ProxyProto::V2,
            hop_ttl: DEFAULT_HOP_TTL,
            preferred_exit_node_ids: Vec::new(),
        };
        let raw = serde_json::to_string(&open).unwrap();
        assert!(
            !raw.contains("preferred_exit_node_ids"),
            "empty preferred_exit_node_ids must be omitted on wire: {raw}"
        );
        let back: PeerOpenStream = serde_json::from_str(&raw).unwrap();
        assert_eq!(open, back);

        // 非空 preferred_exit_node_ids 往返与老 JSON 缺省反序列化兼容
        let open_pref = PeerOpenStream {
            preferred_exit_node_ids: vec![201, 202],
            ..open.clone()
        };
        let raw_pref = serde_json::to_string(&open_pref).unwrap();
        assert!(raw_pref.contains("\"preferred_exit_node_ids\":[201,202]"));
        let back_pref: PeerOpenStream = serde_json::from_str(&raw_pref).unwrap();
        assert_eq!(open_pref, back_pref);

        let legacy_open =
            r#"{"tunnel_id":7,"forward_id":12,"proto":"tcp","target_addr":"example.com:443"}"#;
        let parsed_open: PeerOpenStream = serde_json::from_str(legacy_open).unwrap();
        assert!(parsed_open.preferred_exit_node_ids.is_empty());

        let legacy_fwd = r#"{"id":1,"tunnel_id":2,"route_id":3,"name":"f","enabled":true,"bind_addr":"0.0.0.0","bind_port":8080,"remote_addrs":["1.1.1.1:80"]}"#;
        let parsed_fwd: TunnelForwardSpec = serde_json::from_str(legacy_fwd).unwrap();
        assert!(parsed_fwd.preferred_exit_node_ids.is_empty());
        let raw_fwd_empty = serde_json::to_string(&parsed_fwd).unwrap();
        assert!(!raw_fwd_empty.contains("preferred_exit_node_ids"));
        let mut fwd_pref = parsed_fwd;
        fwd_pref.preferred_exit_node_ids = vec![11, 12];
        let raw_fwd_pref = serde_json::to_string(&fwd_pref).unwrap();
        let back_fwd: TunnelForwardSpec = serde_json::from_str(&raw_fwd_pref).unwrap();
        assert_eq!(back_fwd.preferred_exit_node_ids, vec![11, 12]);
    }

    #[test]
    fn debug_redacts_auth_secrets() {
        let secret = "deadbeef_secret_never_log_1234567890";
        let old_secret = "cafebabe_old_secret_never_log_987654";
        let rl = RelayListenerSpec {
            id: 1,
            tunnel_id: 2,
            role: TunnelNodeRole::Exit,
            enabled: true,
            listen_addr: "0.0.0.0".into(),
            listen_port: 20000,
            transport: TunnelTransport::Tls,
            auth_secret: secret.into(),
            auth_secret_old: old_secret.into(),
            allow_private_targets: false,
            next_route_id: None,
            use_shared_relay: false,
        };
        let dbg = format!("{rl:?}");
        assert!(!dbg.contains(secret));
        assert!(!dbg.contains(old_secret));
        assert!(dbg.contains("[REDACTED]"));

        let pt = PeerTarget {
            node_id: 1,
            addr: "1.2.3.4:20000".into(),
            transport: TunnelTransport::Tls,
            auth_secret: secret.into(),
            pool_carriers: 2,
            connect_mode: PeerLinkMode::Reverse,
            auth_secret_old: old_secret.into(),
            peer_client_id: "exit-nat".into(),
        };
        let pt_dbg = format!("{pt:?}");
        assert!(!pt_dbg.contains(secret));
        assert!(!pt_dbg.contains(old_secret));
        assert!(pt_dbg.contains("[REDACTED]"));

        let rd = ReverseDialSpec {
            id: 9,
            tunnel_id: 2,
            role: TunnelNodeRole::Exit,
            enabled: true,
            allow_private_targets: true,
            next_route_id: None,
            upstreams: vec![pt],
        };
        let rd_dbg = format!("{rd:?}");
        assert!(!rd_dbg.contains(secret));
        assert!(!rd_dbg.contains(old_secret));
        assert!(rd_dbg.contains("[REDACTED]"));

        // 老版本 PeerHello 缺省 mode / node_id 反序列化兼容
        let legacy = r#"{"tunnel_id":9,"version":1,"client_id":"c1","carrier_index":0}"#;
        let parsed: PeerHello = serde_json::from_str(legacy).unwrap();
        assert_eq!(parsed.mode, PeerLinkMode::Forward);
        assert_eq!(parsed.node_id, 0);
    }
}
