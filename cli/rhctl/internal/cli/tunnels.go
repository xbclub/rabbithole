// tunnels 命令组:直连中转隧道(Direct Tunnel)管理。
package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/xbclub/rabbithole/cli/rhctl/internal/api"
)

func init() {
	registerGroup(newTunnelsCmd)
}

func newTunnelsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "tunnels",
		Aliases: []string{"tunnel"},
		Short:   "直连中转隧道管理 (Direct Tunnel)",
	}
	cmd.AddCommand(
		newTunnelsListCmd(),
		newTunnelsGetCmd(),
		newTunnelsCreateCmd(),
		newTunnelsUpdateCmd(),
		newTunnelsEnableCmd(),
		newTunnelsDisableCmd(),
		newTunnelsRotateSecretsCmd(),
		newTunnelsDiagnoseCmd(),
		newTunnelsDeleteCmd(),
	)
	return cmd
}

func newTunnelsListCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "列出全部直连隧道",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				if err := c.Do(cmd.Context(), http.MethodGet, "/api/direct-tunnels", nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var rows []struct {
						ID            int64  `json:"id"`
						Name          string `json:"name"`
						Enabled       bool   `json:"enabled"`
						Protocol      string `json:"protocol"`
						RuntimeStatus string `json:"runtime_status"`
						ForwardCount  int    `json:"forward_count"`
						Nodes         []struct {
							Role string `json:"role"`
						} `json:"nodes"`
					}
					if err := json.Unmarshal(raw, &rows); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					out := make([][]string, 0, len(rows))
					for _, r := range rows {
						out = append(out, []string{
							strconv.FormatInt(r.ID, 10),
							r.Name,
							r.Protocol,
							boolStr(r.Enabled),
							r.RuntimeStatus,
							strconv.Itoa(len(r.Nodes)),
							strconv.Itoa(r.ForwardCount),
						})
					}
					return WriteTable(os.Stdout,
						[]string{"id", "name", "protocol", "enabled", "status", "nodes", "forwards"}, out)
				})
			})
		},
	}
}

func newTunnelsGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <id>",
		Short: "查看单个直连隧道详情",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0])
				if err := c.Do(cmd.Context(), http.MethodGet, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var t struct {
						ID            int64  `json:"id"`
						Name          string `json:"name"`
						Protocol      string `json:"protocol"`
						Enabled       bool   `json:"enabled"`
						RuntimeStatus string `json:"runtime_status"`
						Nodes         []struct {
							ID                    int64  `json:"id"`
							ClientName            string `json:"client_name"`
							Role                  string `json:"role"`
							HopIndex              int64  `json:"hop_index"`
							ListenPort            uint16 `json:"listen_port"`
							SharedRelayPort       uint16 `json:"shared_relay_port"`
							EffectiveRelayPort    uint16 `json:"effective_relay_port"`
							ConnectIP             string `json:"connect_ip"`
							ConnectMode           string `json:"connect_mode"`
							ResolvedConnectMode   string `json:"resolved_connect_mode"`
							UseSharedRelay        bool   `json:"use_shared_relay"`
							ReverseUseSharedRelay bool   `json:"reverse_use_shared_relay"`
							Online                bool   `json:"client_online"`
						} `json:"nodes"`
					}
					if err := json.Unmarshal(raw, &t); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					rows := make([][]string, 0, len(t.Nodes))
					for _, n := range t.Nodes {
						conn := n.ConnectIP
						if conn == "" {
							conn = "-"
						}
						mode := n.ResolvedConnectMode
						if mode == "" {
							mode = n.ConnectMode
						}
						if n.Role == "entry" || mode == "" {
							mode = "-"
						}
						shared := "-"
						if n.UseSharedRelay || n.ReverseUseSharedRelay {
							port := n.SharedRelayPort
							if port == 0 && (n.UseSharedRelay || n.Role == "entry") {
								port = n.EffectiveRelayPort
							}
							if port > 0 {
								shared = fmt.Sprintf("yes(:%d)", port)
							} else {
								shared = "yes"
							}
						}
						rows = append(rows, []string{
							strconv.FormatInt(n.ID, 10),
							n.Role,
							strconv.FormatInt(n.HopIndex, 10),
							n.ClientName,
							mode,
							shared,
							strconv.Itoa(int(n.ListenPort)),
							conn,
							boolStr(n.Online),
						})
					}
					return WriteTable(os.Stdout,
						[]string{"node_id", "role", "hop", "client", "mode", "shared", "listen_port", "connect_ip", "online"}, rows)
				})
			})
		},
	}
}

func readJSONPayload(file string) (json.RawMessage, error) {
	if strings.TrimSpace(file) == "" {
		return nil, fmt.Errorf("必须指定 --file <path> 或 '-' 从标准输入读取 JSON")
	}
	var data []byte
	var err error
	if file == "-" {
		data, err = readAllStdin()
	} else {
		data, err = os.ReadFile(file)
	}
	if err != nil {
		return nil, fmt.Errorf("读取文件失败: %w", err)
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("输入内容不是合法 JSON")
	}
	return json.RawMessage(data), nil
}

func readAllStdin() ([]byte, error) {
	return io.ReadAll(os.Stdin)
}

func newTunnelsCreateCmd() *cobra.Command {
	var file string
	var name, proto, ipPref, bw, remark string
	var entryIDs []string
	var entryConnectIP string
	var entryPort uint16
	var exitID, exitConnectIP, connectMode string
	var exitPort uint16
	var compress, allowPriv, disabled bool
	cmd := &cobra.Command{
		Use:   "create",
		Short: "创建直连隧道(支持 --file JSON 或快捷 --entry/--exit 参数，--entry 支持多入口)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var body any
			if file != "" {
				raw, err := readJSONPayload(file)
				if err != nil {
					return err
				}
				body = raw
			} else {
				cleanEntries := make([]string, 0, len(entryIDs))
				seenEntries := make(map[string]struct{}, len(entryIDs))
				for _, rawID := range entryIDs {
					id := strings.TrimSpace(rawID)
					if id == "" {
						continue
					}
					if _, dup := seenEntries[id]; dup {
						continue
					}
					seenEntries[id] = struct{}{}
					cleanEntries = append(cleanEntries, id)
				}
				if strings.TrimSpace(name) == "" || len(cleanEntries) == 0 || strings.TrimSpace(exitID) == "" {
					return fmt.Errorf("未指定 --file 时必须提供 --name、--entry 与 --exit")
				}
				cm := strings.ToLower(strings.TrimSpace(connectMode))
				if cm != "" && cm != "forward" && cm != "reverse" && cm != "auto" {
					return fmt.Errorf("--connect-mode 须为 forward、reverse 或 auto")
				}
				hasEntryEndpoint := cmd.Flags().Changed("entry-port") || cmd.Flags().Changed("entry-connect-ip") || entryPort > 0 || strings.TrimSpace(entryConnectIP) != ""
				if len(cleanEntries) > 1 && hasEntryEndpoint {
					return fmt.Errorf("多个 --entry 时不支持使用 --entry-port 或 --entry-connect-ip，请改用 --file JSON 为各入口分别配置")
				}
				nodes := make([]api.TunnelNodeInput, 0, len(cleanEntries)+1)
				for _, eid := range cleanEntries {
					n := api.TunnelNodeInput{
						ClientID: eid,
						Role:     "entry",
						HopIndex: 0,
					}
					if len(cleanEntries) == 1 {
						n.ListenPort = entryPort
						n.ConnectIP = strings.TrimSpace(entryConnectIP)
					}
					nodes = append(nodes, n)
				}
				nodes = append(nodes, api.TunnelNodeInput{
					ClientID:    strings.TrimSpace(exitID),
					Role:        "exit",
					HopIndex:    1,
					ListenPort:  exitPort,
					ConnectIP:   strings.TrimSpace(exitConnectIP),
					ConnectMode: cm,
				})
				body = api.UpsertDirectTunnelReq{
					Name:                name,
					Enabled:             !disabled,
					Protocol:            proto,
					IPPreference:        ipPref,
					UseCompression:      compress,
					AllowPrivateTargets: allowPriv,
					BandwidthLimit:      bw,
					Remark:              remark,
					Nodes:               nodes,
				}
			}
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				if err := c.Do(cmd.Context(), http.MethodPost, "/api/direct-tunnels", body, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						ID            int64  `json:"id"`
						Name          string `json:"name"`
						Protocol      string `json:"protocol"`
						RuntimeStatus string `json:"runtime_status"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					return WriteTable(os.Stdout,
						[]string{"id", "name", "protocol", "status"},
						[][]string{{strconv.FormatInt(resp.ID, 10), resp.Name, resp.Protocol, resp.RuntimeStatus}})
				})
			})
		},
	}
	f := cmd.Flags()
	f.StringVarP(&file, "file", "f", "", "完整 JSON 定义文件(多跳/多出口推荐)")
	f.StringVar(&name, "name", "", "隧道名称")
	f.StringVar(&proto, "protocol", "tls", "载体协议 tls|quic|kcp|ws|wss|tcp")
	f.StringVar(&ipPref, "ip-preference", "auto", "拨号地址偏好 auto|v4|v6")
	f.StringSliceVar(&entryIDs, "entry", nil, "快捷入口客户端 ID(可重复传参或逗号分隔，支持多入口)")
	f.Uint16Var(&entryPort, "entry-port", 0, "快捷单入口反向独享监听端口(仅单 --entry 可用，0=复用共享口或自动分配)")
	f.StringVar(&entryConnectIP, "entry-connect-ip", "", "快捷单入口外部接入地址(反向模式用，仅单 --entry 可用)")
	f.StringVar(&exitID, "exit", "", "快捷单跳出口客户端 ID")
	f.StringVar(&connectMode, "connect-mode", "", "快捷出口建链方向 forward|reverse|auto(留空由服务端默认)")
	f.Uint16Var(&exitPort, "exit-port", 0, "快捷单跳出口本机监听端口(0=自动分配)")
	f.StringVar(&exitConnectIP, "exit-connect-ip", "", "快捷单跳出口外部接入地址(可选，支持 IP / 域名 / IP:port / [IPv6]:port)")
	f.StringVar(&bw, "bandwidth-limit", "", "隧道级带宽限速(如 10MB)")
	f.BoolVar(&compress, "compression", false, "启用隧道压缩")
	f.BoolVar(&allowPriv, "allow-private-targets", false, "允许访问私网目标(需与出口节点设置取交集)")
	f.BoolVar(&disabled, "disabled", false, "创建为停用状态")
	f.StringVar(&remark, "remark", "", "备注")
	return cmd
}

func newTunnelsUpdateCmd() *cobra.Command {
	var file string
	cmd := &cobra.Command{
		Use:   "update <id>",
		Short: "按 JSON 文件更新直连隧道",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, err := readJSONPayload(file)
			if err != nil {
				return err
			}
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0])
				if err := c.Do(cmd.Context(), http.MethodPut, path, body, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						ID            int64  `json:"id"`
						Name          string `json:"name"`
						RuntimeStatus string `json:"runtime_status"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					return WriteTable(os.Stdout,
						[]string{"id", "name", "status"},
						[][]string{{strconv.FormatInt(resp.ID, 10), resp.Name, resp.RuntimeStatus}})
				})
			})
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "完整 JSON 定义文件(必填)")
	return cmd
}

func newTunnelsEnableCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "enable <id>",
		Short: "启用直连隧道",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0]) + "/enable"
				if err := c.Do(cmd.Context(), http.MethodPost, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					return WriteTable(os.Stdout, []string{"id", "enabled"}, [][]string{{args[0], "true"}})
				})
			})
		},
	}
}

func newTunnelsDisableCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "disable <id>",
		Short: "停用直连隧道",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0]) + "/disable"
				if err := c.Do(cmd.Context(), http.MethodPost, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					return WriteTable(os.Stdout, []string{"id", "enabled"}, [][]string{{args[0], "false"}})
				})
			})
		},
	}
}

func newTunnelsRotateSecretsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "rotate-secrets <id>",
		Aliases: []string{"rotate"},
		Short:   "零中断轮换直连隧道全部中继节点密钥",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0]) + "/rotate-secrets"
				if err := c.Do(cmd.Context(), http.MethodPost, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					return WriteTable(os.Stdout, []string{"id", "rotated"}, [][]string{{args[0], "true"}})
				})
			})
		},
	}
}

func newTunnelsDiagnoseCmd() *cobra.Command {
	var targetAddr string
	cmd := &cobra.Command{
		Use:   "diagnose <id>",
		Short: "触发直连隧道分段连通性与延迟诊断",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				body := map[string]string{}
				if strings.TrimSpace(targetAddr) != "" {
					body["target_addr"] = strings.TrimSpace(targetAddr)
				}
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0]) + "/diagnose"
				if err := c.Do(cmd.Context(), http.MethodPost, path, body, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						Nodes []struct {
							ClientName string `json:"client_name"`
							Role       string `json:"role"`
							Status     string `json:"status"`
							Message    string `json:"message"`
						} `json:"nodes"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					rows := make([][]string, 0, len(resp.Nodes))
					for _, n := range resp.Nodes {
						rows = append(rows, []string{n.Role, n.ClientName, n.Status, n.Message})
					}
					return WriteTable(os.Stdout, []string{"role", "client", "status", "message"}, rows)
				})
			})
		},
	}
	cmd.Flags().StringVar(&targetAddr, "target", "", "可选：出口顺带探测的目标 host:port")
	return cmd
}

func newTunnelsDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "delete <id>",
		Aliases: []string{"rm"},
		Short:   "删除直连隧道(级联删除其转发规则)",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-tunnels/" + url.PathEscape(args[0])
				if err := c.Do(cmd.Context(), http.MethodDelete, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					return WriteTable(os.Stdout, []string{"id", "deleted"}, [][]string{{args[0], "true"}})
				})
			})
		},
	}
}
