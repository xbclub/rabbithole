// 请求体结构:仅定义「结构化请求」的那些命令(§3.1「请求形状」列)。
// 字段以服务端 api.rs 的 Deserialize 结构为准(§1.3);spec 透传类
// (services/visitors/config)不在此定义 —— 权威在 rh-protocol,CLI 不复制。
package api

// CreateClientReq 对齐 api.rs CreateClientReq:name 必填;
// 可选项 omitempty —— 缺省与「不传」在服务端语义一致(serde default)。
type CreateClientReq struct {
	Name               string  `json:"name"`
	Remark             string  `json:"remark,omitempty"`
	RateLimit          *string `json:"rate_limit,omitempty"`
	MaxConns           *int64  `json:"max_conns,omitempty"`
	MaxServices        *int64  `json:"max_services,omitempty"`
	FlowLimit          *int64  `json:"flow_limit,omitempty"`
	PublicIPv4         *string `json:"public_ipv4,omitempty"`
	PublicIPv6         *string `json:"public_ipv6,omitempty"`
	IntranetIP         *string `json:"intranet_ip,omitempty"`
	ListenIP           *string `json:"listen_ip,omitempty"`
	PortRange          *string `json:"port_range,omitempty"`
	PortAllocMode      *string `json:"port_alloc_mode,omitempty"`
	AllowPrivateEgress *bool   `json:"allow_private_egress,omitempty"`
	RelayEnabled       *bool   `json:"relay_enabled,omitempty"`
	RelayListenIP      *string `json:"relay_listen_ip,omitempty"`
	RelayPort          *uint16 `json:"relay_port,omitempty"`
	RelayProtocol      *string `json:"relay_protocol,omitempty"`
	RelayExternalAddr  *string `json:"relay_external_addr,omitempty"`
}

// UpdateClientReq 对齐 api.rs UpdateClientReq:全部可选,nil = 不修改。
// 指针 + omitempty 使「显式传 0 / 空串」与「不传」可区分
// (如 remark:"" 清空备注、max_conns:0 恢复不限)。
type UpdateClientReq struct {
	Enabled            *bool   `json:"enabled,omitempty"`
	Name               *string `json:"name,omitempty"`
	Remark             *string `json:"remark,omitempty"`
	RateLimit          *string `json:"rate_limit,omitempty"`
	MaxConns           *int64  `json:"max_conns,omitempty"`
	MaxServices        *int64  `json:"max_services,omitempty"`
	FlowLimit          *int64  `json:"flow_limit,omitempty"`
	PublicIPv4         *string `json:"public_ipv4,omitempty"`
	PublicIPv6         *string `json:"public_ipv6,omitempty"`
	IntranetIP         *string `json:"intranet_ip,omitempty"`
	ListenIP           *string `json:"listen_ip,omitempty"`
	PortRange          *string `json:"port_range,omitempty"`
	PortAllocMode      *string `json:"port_alloc_mode,omitempty"`
	AllowPrivateEgress *bool   `json:"allow_private_egress,omitempty"`
	RelayEnabled       *bool   `json:"relay_enabled,omitempty"`
	RelayListenIP      *string `json:"relay_listen_ip,omitempty"`
	RelayPort          *uint16 `json:"relay_port,omitempty"`
	RelayProtocol      *string `json:"relay_protocol,omitempty"`
	RelayExternalAddr  *string `json:"relay_external_addr,omitempty"`
}

// TunnelNodeInput 对齐 api.rs direct_tunnel::TunnelNodeInput。
type TunnelNodeInput struct {
	ClientID    string `json:"client_id"`
	Role        string `json:"role"`
	HopIndex    int64  `json:"hop_index"`
	ListenPort  uint16 `json:"listen_port,omitempty"`
	ConnectIP   string `json:"connect_ip,omitempty"`
	Protocol    string `json:"protocol,omitempty"`
	Strategy    string `json:"strategy,omitempty"`
	Priority    int64  `json:"priority,omitempty"`
	ConnectMode string `json:"connect_mode,omitempty"`
}

// UpsertDirectTunnelReq 对齐 api.rs direct_tunnel::UpsertTunnelReq。
type UpsertDirectTunnelReq struct {
	Name                string            `json:"name"`
	Enabled             bool              `json:"enabled"`
	Protocol            string            `json:"protocol"`
	IPPreference        string            `json:"ip_preference,omitempty"`
	UseCompression      bool              `json:"use_compression,omitempty"`
	AllowPrivateTargets bool              `json:"allow_private_targets,omitempty"`
	BandwidthLimit      string            `json:"bandwidth_limit,omitempty"`
	Remark              string            `json:"remark,omitempty"`
	Nodes               []TunnelNodeInput `json:"nodes"`
}

// UpsertDirectForwardReq 对齐 api.rs direct_tunnel::UpsertForwardReq。
type UpsertDirectForwardReq struct {
	TunnelID               int64    `json:"tunnel_id"`
	Name                   string   `json:"name"`
	Enabled                bool     `json:"enabled"`
	Protocol               string   `json:"protocol"`
	ListenIP               string   `json:"listen_ip,omitempty"`
	ListenPort             uint16   `json:"listen_port"`
	RemoteAddrs            []string `json:"remote_addrs"`
	TargetStrategy         string   `json:"target_strategy,omitempty"`
	ProxyProtoIn           string   `json:"proxy_proto_in,omitempty"`
	ProxyProtoOut          string   `json:"proxy_proto_out,omitempty"`
	BandwidthLimit         string   `json:"bandwidth_limit,omitempty"`
	MaxConns               uint32   `json:"max_conns,omitempty"`
	Remark                 string   `json:"remark,omitempty"`
	PreferredExitClientIDs []string `json:"preferred_exit_client_ids,omitempty"`
}

// ServicesBatchReq 对齐 api.rs batch_services:{ids, action}。
// action 取值 enable|disable|delete(枚举在 CLI 侧本地校验,任务书包 D)。
type ServicesBatchReq struct {
	IDs    []int64 `json:"ids"`
	Action string  `json:"action"`
}

// CertReq 对齐 api.rs CertReq:PEM 全文内嵌;domains 缺省时服务端取证书 SAN。
type CertReq struct {
	Name    string   `json:"name"`
	CertPEM string   `json:"cert_pem"`
	KeyPEM  string   `json:"key_pem"`
	Domains []string `json:"domains,omitempty"`
}
