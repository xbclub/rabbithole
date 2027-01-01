// forwards 命令组:直连隧道业务转发规则管理。
package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/xbclub/rabbithole/cli/rhctl/internal/api"
)

func init() {
	registerGroup(newForwardsCmd)
}

func newForwardsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "forwards",
		Aliases: []string{"forward"},
		Short:   "直连隧道转发规则管理 (Direct Forwards)",
	}
	cmd.AddCommand(
		newForwardsListCmd(),
		newForwardsCreateCmd(),
		newForwardsUpdateCmd(),
		newForwardsEnableCmd(),
		newForwardsDisableCmd(),
		newForwardsReallocatePortCmd(),
		newForwardsResetTrafficCmd(),
		newForwardsDiagnoseCmd(),
		newForwardsDeleteCmd(),
	)
	return cmd
}

func newForwardsListCmd() *cobra.Command {
	var tunnelID int64
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: []string{"ls"},
		Short:   "列出直连转发规则",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withClient(func(c *api.Client) error {
				path := "/api/direct-forwards"
				if tunnelID > 0 {
					path += "?tunnel_id=" + strconv.FormatInt(tunnelID, 10)
				}
				var raw json.RawMessage
				if err := c.Do(cmd.Context(), http.MethodGet, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var rows []struct {
						ID                     int64    `json:"id"`
						TunnelID               int64    `json:"tunnel_id"`
						Name                   string   `json:"name"`
						Protocol               string   `json:"protocol"`
						ListenPort             uint16   `json:"listen_port"`
						RemoteAddrs            []string `json:"remote_addrs"`
						PreferredExitClientIDs []string `json:"preferred_exit_client_ids"`
						Enabled                bool     `json:"enabled"`
						RuntimeStatus          string   `json:"runtime_status"`
						BytesIn                uint64   `json:"bytes_in"`
						BytesOut               uint64   `json:"bytes_out"`
					}
					if err := json.Unmarshal(raw, &rows); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					out := make([][]string, 0, len(rows))
					for _, r := range rows {
						exits := "-"
						if len(r.PreferredExitClientIDs) > 0 {
							exits = strings.Join(r.PreferredExitClientIDs, ",")
						}
						out = append(out, []string{
							strconv.FormatInt(r.ID, 10),
							strconv.FormatInt(r.TunnelID, 10),
							r.Name,
							r.Protocol,
							strconv.Itoa(int(r.ListenPort)),
							strings.Join(r.RemoteAddrs, ","),
							exits,
							boolStr(r.Enabled),
							r.RuntimeStatus,
							fmt.Sprintf("%d/%d", r.BytesIn, r.BytesOut),
						})
					}
					return WriteTable(os.Stdout,
						[]string{"id", "tunnel", "name", "proto", "port", "targets", "preferred_exits", "enabled", "status", "in/out"}, out)
				})
			})
		},
	}
	cmd.Flags().Int64Var(&tunnelID, "tunnel", 0, "按隧道 ID 筛选")
	return cmd
}

func normalizePreferredExits(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, s := range raw {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func newForwardsCreateCmd() *cobra.Command {
	var tunnelID int64
	var name, proto, listenIP, strategy, ppIn, ppOut, bw, remark string
	var listenPort uint16
	var maxConns uint32
	var remoteAddrs []string
	var preferredExits []string
	var disabled bool
	cmd := &cobra.Command{
		Use:   "create",
		Short: "创建直连转发规则(listen-port 留 0 则按入口端口池自动分配)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if tunnelID <= 0 || strings.TrimSpace(name) == "" || len(remoteAddrs) == 0 {
				return fmt.Errorf("必须提供 --tunnel、--name 与至少一个 --target")
			}
			req := api.UpsertDirectForwardReq{
				TunnelID:               tunnelID,
				Name:                   name,
				Enabled:                !disabled,
				Protocol:               proto,
				ListenIP:               listenIP,
				ListenPort:             listenPort,
				RemoteAddrs:            remoteAddrs,
				TargetStrategy:         strategy,
				ProxyProtoIn:           ppIn,
				ProxyProtoOut:          ppOut,
				BandwidthLimit:         bw,
				MaxConns:               maxConns,
				Remark:                 remark,
				PreferredExitClientIDs: normalizePreferredExits(preferredExits),
			}
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				if err := c.Do(cmd.Context(), http.MethodPost, "/api/direct-forwards", req, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						ID         int64  `json:"id"`
						Name       string `json:"name"`
						ListenPort uint16 `json:"listen_port"`
						PortAuto   bool   `json:"port_auto"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					return WriteTable(os.Stdout,
						[]string{"id", "name", "listen_port", "port_auto"},
						[][]string{{strconv.FormatInt(resp.ID, 10), resp.Name, strconv.Itoa(int(resp.ListenPort)), boolStr(resp.PortAuto)}})
				})
			})
		},
	}
	f := cmd.Flags()
	f.Int64Var(&tunnelID, "tunnel", 0, "所属直连隧道 ID(必填)")
	f.StringVar(&name, "name", "", "规则名称(必填)")
	f.StringVar(&proto, "protocol", "tcp+udp", "转发协议 tcp|udp|tcp+udp")
	f.StringVar(&listenIP, "listen-ip", "", "入口监听 IP(留空继承节点默认)")
	f.Uint16Var(&listenPort, "listen-port", 0, "入口监听端口(0=自动分配)")
	f.StringSliceVar(&remoteAddrs, "target", nil, "出口目标 host:port(可重复或逗号分隔)")
	f.StringVar(&strategy, "target-strategy", "fifo", "多目标选路 fifo|round|rand")
	f.StringVar(&ppIn, "proxy-proto-in", "none", "入站 PROXY protocol none|v1|v2")
	f.StringVar(&ppOut, "proxy-proto-out", "none", "出站 PROXY protocol none|v1|v2")
	f.StringVar(&bw, "bandwidth-limit", "", "规则级限速(如 5MB)")
	f.Uint32Var(&maxConns, "max-conns", 0, "最大并发连接数(0=不限)")
	f.BoolVar(&disabled, "disabled", false, "创建为停用状态")
	f.StringVar(&remark, "remark", "", "备注")
	f.StringSliceVar(&preferredExits, "preferred-exits", nil, "优先出口节点 client_id 有序列表(可重复或逗号分隔)")
	return cmd
}

func newForwardsUpdateCmd() *cobra.Command {
	var file string
	cmd := &cobra.Command{
		Use:   "update <id>",
		Short: "按 JSON 文件更新直连转发规则",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			body, err := readJSONPayload(file)
			if err != nil {
				return err
			}
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0])
				if err := c.Do(cmd.Context(), http.MethodPut, path, body, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						ID         int64  `json:"id"`
						Name       string `json:"name"`
						ListenPort uint16 `json:"listen_port"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					return WriteTable(os.Stdout,
						[]string{"id", "name", "listen_port"},
						[][]string{{strconv.FormatInt(resp.ID, 10), resp.Name, strconv.Itoa(int(resp.ListenPort))}})
				})
			})
		},
	}
	cmd.Flags().StringVarP(&file, "file", "f", "", "完整 JSON 定义文件(必填)")
	return cmd
}

func newForwardsEnableCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "enable <id>",
		Short: "启用直连转发规则",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0]) + "/enable"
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

func newForwardsDisableCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "disable <id>",
		Short: "停用直连转发规则",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0]) + "/disable"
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

func newForwardsReallocatePortCmd() *cobra.Command {
	var mode string
	cmd := &cobra.Command{
		Use:   "reallocate-port <id>",
		Short: "为直连转发规则重新自动分配入口端口",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				body := map[string]string{}
				if strings.TrimSpace(mode) != "" {
					body["mode"] = strings.TrimSpace(mode)
				}
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0]) + "/reallocate-port"
				if err := c.Do(cmd.Context(), http.MethodPost, path, body, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						ID         int64  `json:"id"`
						ListenPort uint16 `json:"listen_port"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					return WriteTable(os.Stdout,
						[]string{"id", "listen_port"},
						[][]string{{strconv.FormatInt(resp.ID, 10), strconv.Itoa(int(resp.ListenPort))}})
				})
			})
		},
	}
	cmd.Flags().StringVar(&mode, "mode", "", "可选覆盖分配模式 sequential|random")
	return cmd
}

func newForwardsResetTrafficCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "reset-traffic <id>",
		Short: "清零直连转发规则累计流量",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0]) + "/reset-traffic"
				if err := c.Do(cmd.Context(), http.MethodPost, path, nil, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					return WriteTable(os.Stdout, []string{"id", "reset"}, [][]string{{args[0], "true"}})
				})
			})
		},
	}
}

func newForwardsDiagnoseCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "diagnose <id>",
		Short: "按转发规则触发全链路分段连通性与延迟诊断(自动探测规则目标)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0]) + "/diagnose"
				if err := c.Do(cmd.Context(), http.MethodPost, path, map[string]any{}, &raw); err != nil {
					return err
				}
				return output(raw, func() error {
					var resp struct {
						Nodes []struct {
							ClientName string `json:"client_name"`
							Role       string `json:"role"`
							Status     string `json:"status"`
							Message    string `json:"message"`
							Results    []struct {
								Addr  string `json:"addr"`
								OK    bool   `json:"ok"`
								RTTMs *int64 `json:"rtt_ms"`
								Error string `json:"error"`
							} `json:"results"`
						} `json:"nodes"`
					}
					if err := json.Unmarshal(raw, &resp); err != nil {
						return fmt.Errorf("响应解码失败: %w", err)
					}
					var rows [][]string
					for _, n := range resp.Nodes {
						if len(n.Results) == 0 {
							rows = append(rows, []string{n.Role, n.ClientName, n.Status, "-", "-", n.Message})
							continue
						}
						for _, r := range n.Results {
							rtt := "-"
							if r.RTTMs != nil {
								rtt = fmt.Sprintf("%dms", *r.RTTMs)
							}
							detail := n.Message
							if !r.OK && r.Error != "" {
								detail = r.Error
							}
							rows = append(rows, []string{n.Role, n.ClientName, boolStr(r.OK), r.Addr, rtt, detail})
						}
					}
					return WriteTable(os.Stdout, []string{"role", "client", "ok", "addr", "rtt", "message"}, rows)
				})
			})
		},
	}
}

func newForwardsDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "delete <id>",
		Aliases: []string{"rm"},
		Short:   "删除直连转发规则",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return withClient(func(c *api.Client) error {
				var raw json.RawMessage
				path := "/api/direct-forwards/" + url.PathEscape(args[0])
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
