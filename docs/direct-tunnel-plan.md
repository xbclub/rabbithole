# Direct Tunnel 原子化实施计划（Plan · R2 修订版）

> **唯一真相源**：本文件为「客户端直连中转隧道（Direct Tunnel）」全栈落地、三机实测与发版的唯一施工与验收计划，配套架构设计见 [direct-tunnel-design.md](file:///Users/yii/Documents/mycode/rabbithole/docs/direct-tunnel-design.md)。  
> **R1 双模型审签修订**：已全盘核实并吸收审核员 A（`A-1`~`A-12`）与审核员 B（`B-1`~`B-14`）全部 26 项意见，无驳回项。

---

## 0. 开工基线快照与全局约束

| 项目 | 值 |
|---|---|
| **Plan 绝对路径** | `/Users/yii/Documents/mycode/rabbithole/docs/direct-tunnel-plan.md` |
| **BASE_SHA** | `b89d2efda93b2484132f11871ac782b06c0f38b6` |
| **目标分支** | `main`（单人维护唯一长期分支，非 detached HEAD） |
| **core.hooksPath** | `<default>` |
| **开工工作区基线** | `?? docs/direct-tunnel-design.md`（前置设计文档，随本次功能提交纳入） |
| **基线版本 / Tag** | `Cargo.toml` = `0.9.1`，`console/package.json` = `0.9.1`，远端最新 Tag = `v0.9.1` |
| **计划发布版本 / Tag** | 遵循 `AGENTS.md` 语义化版本规则（`feat` 走 minor）：`v0.10.0`（单独 `chore: release v0.10.0` 提交，同步更新根 `Cargo.toml` + `console/package.json` + `Cargo.lock`） |
| **全仓门禁映射** | 本仓无 `Makefile`，全仓 `make gate` 对应 `AGENTS.md` 官方门禁：Rust 三道门（`fmt`/`clippy`/`test`）+ Windows Unix-fd 门控 + Go 三道门（`cli/rhctl` 含 3 平台交叉编译）+ Console 前端（`typecheck`/`lint`/`test`/`build`）+ 本机 E2E + 三机 10GbE 实测 |

### 目标与非目标

- **目标（In Scope）**：
  1. 实现完整的 FLVX 式 **Direct Tunnel（客户端直连中转隧道）**：业务数据面完全不经过 `rh-server`，支持单跳 `Entry → Exit` 与多跳 `Entry → Middle(1..N) → Exit`，单隧道复用 N 条动态 `remote_addrs` TCP/UDP 转发规则；控制面瞬断不中断存量直连数据面；
  2. **默认载体 `tls`**（内存生成自签证书 + `PEER_CERT` 零配置防 MITM，禁用 0-RTT），开放 `quic`/`kcp`/`ws`/`wss`/`tcp` 可选；
  3. **手工指定 + `port_range` 内自动分配**（`sequential` 顺序 / `random` 随机），同时覆盖转发规则入口端口与中继监听端口，跨表双向统一冲突校验（`direct_tunnel_forwards` / `direct_tunnel_nodes` / `visitors`）；
  4. **流量统计 + 双桶带宽限速 + 最大连接数限制**（隧道级桶 + 规则级桶复用 `rh-core::TokenBucket`，每 10s 上报 `TUNNEL_TRAFFIC_REPORT` 并批量落库与暴露 `rabbithole_direct_forward_*` Prometheus 指标）；
  5. 多出口高可用与选路（`fifo` / `round` / `rand` / `best_rtt` + 单请求内故障转移 `max_fails`/`fail_timeout`/`retries`）、全网段出口 SSRF + DNS Rebinding 防护、零中断双密钥轮换、`TUNNEL_DIAGNOSE` 分段诊断；
  6. 完整管理面：REST API（独立 `scope::TUNNELS_R`/`TUNNELS_W`，同步更新前端 `scope.ts`/`settings`）、Console 前端双布局导航与管理页面、`cli/rhctl`（`clients` 网络参数 + `tunnel`/`forward` 子命令）；
  7. 顺链路清零已确认的邻近老代码存量缺陷：`rh-client/src/session.rs::remove_entity` 兜底误删 visitor、`rh-server/src/api.rs` visitor 创建/更新缺少 `parse_bind_ip` 与跨表端口冲突校验、`rh-server/src/control.rs` `leaf_der_of` 隐式顺序依赖、`rh-transport/src/lib.rs::Multiplexer::shutdown_all` 漏关 QUIC、`rh-core/src/net.rs::bind_conflicts` 死代码；
  8. **严格遵守 `AGENTS.md` 时序的发版前三机 10GbE 实测与完整发版闭环**：代码冻结 + 全仓门禁通过 → 先推功能提交并确认 CI 全绿 → 三机通过有界 `git fetch` 拉取该确切 SHA 编译实测（标注「非 Release 产物」，核验 `loadgen` `vcs.modified=false`）→ 实测通过后单独升版提交 `0.10.0`、打 `v0.10.0` Tag 原子推送、跟进 Release 流水线并补写 Release 说明。
- **非目标（Out of Scope）**：
  - 不做用户/隧道级总流量配额、计费倍率（`traffic_ratio` / `billing_mode`）及超限自动暂停；
  - `PeerTarget.pool_carriers > 1`（多物理载体直连池）在 `v0.10.0` 仅保留协议字段（默认 `0/1` 单载体），多载体直连池留作后续迭代；
  - 不越界重构无关远端模块（`vhost`、`sshgateway`、`nathole` 等）。

---

## 1. 全局原子化需求矩阵（`R1.1` ~ `R4.4`）

| 需求 ID | 需求描述 | 端到端落点（文件/模块） | 验证方式 |
|---|---|---|---|
| **R1.1** | SQLite 迁移 `0006_direct_tunnels.sql`：扩展 `clients`（`public_ipv4`/`public_ipv6`/`intranet_ip`/`listen_ip`/`port_range`/`port_alloc_mode`/`allow_private_egress`），新增 `direct_tunnels`、`direct_tunnel_nodes`（`client_id` 采用 `ON DELETE RESTRICT`；含 `port_auto`、无跨协议阻塞唯一索引）、`direct_tunnel_forwards`（含 `port_auto`、`CHECK(max_conns>=0)`、`CHECK(bytes_in>=0 AND bytes_out>=0)`）；全库统一使用 `db::now_ms()` 毫秒时间戳；接入 `db.rs` 硬编码 `MIGRATIONS` 与完整 CRUD / `clients` 显式列集 | `migrations/0006_direct_tunnels.sql`、`crates/rh-server/src/db.rs` | `cargo test -p rh-server db::` |
| **R1.2** | `rh-core` 共享原语：① `net.rs` 新增 `PortRangeSet`（解析逗号分隔多段、强制 `1..=65535` 拒绝 `0`、多节点区间交集、`sequential`/`random` 分配），顺手清理 `bind_conflicts` 死代码分支；② `proxyproto.rs` 移除 `parse_header`/`parse_v1`/`parse_v2` 的 `#[cfg(test)]` 门控、消除 `parse_v1` 逐连接堆分配、补全 `PROXY UNKNOWN\r\n` 与 v2 `LOCAL(0x20)`/`PROXY(0x21)` 区分 | `crates/rh-core/src/net.rs`、`crates/rh-core/src/proxyproto.rs` | `cargo test -p rh-core` |
| **R1.3** | `rh-protocol` 控制面协议扩展：新增 `tunnel.rs`（`RelayListenerSpec`、`TunnelRouteSpec`、`TunnelForwardSpec`、`TunnelTransport` 默认 `Tls`、`RouteStrategy`、`ForwardProto`、`TunnelTrafficReport`、`TunnelProbeReport`、`TunnelDiagnose`）；`SyncEntity` 3 新变体显式使用 `#[serde(rename = "relay_listener" \| "tunnel_route" \| "tunnel_forward")]` 与 `ServiceRemove`/`ApplyResult` 三处完全统一；`ApplyResult` 追加向后兼容可选字段 `entity: Option<String>`；`Hello` 追加可选 `reported_ips` 并由客户端声明 `"direct_tunnel"` capability；将新控制消息加入 `ClientMessage`/`ServerMessage` 与 `FrameType`（`0x0014`/`0x0015`/`0x0115`） | `crates/rh-protocol/src/{tunnel.rs, frame.rs, message.rs, lib.rs}` | `cargo test -p rh-protocol` |
| **R1.4** | `rh-protocol` 直连面帧与零配置防 MITM 原语：新增 `PEER_HELLO(0x0201)`、`PEER_CHALLENGE(0x0202)`、`PEER_AUTH(0x0203)`、`PEER_AUTH_ACK(0x0204)`、`PEER_CERT(0x0205)`、`PEER_PING(0x0206)`、`PEER_PONG(0x0207)`、`PEER_OPEN_STREAM(0x0210)`；`certprov.rs` 抽出内部参数化函数并新增 `seal_peer_cert` / `open_peer_cert`（独立域标签 `PEER_CERT_INFO = b"rabbithole/peer-tls-cert-provisioning/v1"`，AEAD AAD 绑定 `PEER_CERT_INFO + tunnel_id(be64) + challenge_nonce`）；`rh-transport` 补齐 `Multiplexer::shutdown_all()` 关闭 `Quic` 变体，并公开 `tls::generate_self_signed()` 供内存自签 | `crates/rh-protocol/src/{certprov.rs, tunnel.rs, frame.rs}`、`crates/rh-transport/src/{lib.rs, tls.rs}` | `cargo test -p rh-protocol && cargo test -p rh-transport` |
| **R2.1** | 进程级 `TunnelRuntime` 与生命周期解耦：在 `rh-client/src/main.rs` 构造进程级 `Arc<TunnelRuntime>` 传入 `session::connect_and_run`（持有可原子替换的当前控制面 `send_tx`）；控制面瞬态断线**不关闭**直连监听与连接池，重连后由 `ServiceSync` 幂等 diff 收敛（未变更监听/载体零重启）；收到 `FatalKind::Rejected("CLIENT_DISABLED" \| "AUTH_FAILED")` 时立即销毁全部直连资源；进程退出时先 flush 末次流量上报再优雅关闭；修复 `session.rs::remove_entity` 为显式 `match`（绝不误删 `visitor`）；`RelayListener`/`TunnelForward` 绑定完成后再回发携带 `entity` 与 `service_id` 的 `ApplyResult` | `crates/rh-client/src/tunnel/mod.rs`、`crates/rh-client/src/session.rs`、`crates/rh-client/src/main.rs` | `cargo test -p rh-client tunnel::` |
| **R2.2** | 直连载体双向认证与零配置防 MITM：支持 `tls`（默认）/`quic`/`kcp`/`ws`/`wss`/`tcp`；中继端在内存中用 `tls::generate_self_signed()` 生成 `(cert_pem, key_pem)` 并提取 `leaf_der_pem` 显式填入 `TlsServerOptions`（不写盘，兼容只读容器）；`PEER_AUTH` 支持 `auth_secret` 与 `auth_secret_old` 常量时间校验并用命中的 `matched_secret` 加密 `PEER_CERT`；0 号控制流每方向严格单一写者（防 yamux 撕帧）并持续 `PEER_PING`/`PEER_PONG` 保活与 EWMA RTT 采样；RAII `MuxShutdownGuard` 保证任何早退/失败/退役必调 `mux.shutdown_all()`；加密载体（含 1-RTT PSK 恢复重连）强制校验 `PEER_CERT` | `crates/rh-client/src/tunnel/auth.rs` | `cargo test -p rh-client tunnel::auth` |
| **R2.3** | 出口与中转中继器（`RelayListenerSpec`）：握手总超时 10s + 每 IP 未认证并发上限 64；密钥/策略热更新（监听地址/端口/传输不变）不重启监听端口；`Exit` 模式执行完整 `ssrf.rs`（`port != 0`、DNS 解析 + `to_canonical()` 阻断回环/私网/CGNAT/链路本地/元数据/NAT64 `64:ff9b::/96` & `64:ff9b:1::/48`/IPv4-translated `::ffff:0:0:0/96`/6to4 `2002::/16`/Teredo `2001::/32`/`100::/64`/`192.0.0.0/24`/`198.18.0.0/15`/多播/保留 + 直拨解析后 `SocketAddr` 防 DNS Rebinding）并转发 TCP/UDP（出口 UDP 活跃 socket 硬上限默认 4096）；`Middle` 模式校验 `open.tunnel_id == listener.tunnel_id`、将入站 `hop_ttl` 钳制 `min(8)` 且 `> 0` 递减后透传下一跳 `PeerPool`，双端 `RhMuxStream` 直接复用 `rh_transport::mux::mux_relay_mux` 零拷贝直通 | `crates/rh-client/src/tunnel/{listener.rs, ssrf.rs}` | `cargo test -p rh-client tunnel::ssrf && cargo test -p rh-client tunnel::listener` |
| **R2.4** | 上游 `PeerPool`：常驻多路复用载体池、`fifo`/`round`/`rand`/`best_rtt` 选路、`max_fails` + `fail_timeout_s` 熔断、单连接内排除失败候选 `retries` 故障转移、严格模式（绝不静默直连目标）、热更新复用未变更 peer、仅密钥变更后台平滑替换并排空后调 `mux.shutdown_all()` | `crates/rh-client/src/tunnel/pool.rs` | `cargo test -p rh-client tunnel::pool` |
| **R2.5** | 入口转发器（`TunnelForwardSpec`）：TCP 通过 `TcpStream::into_split()` + 轻量无锁 `CountedReadHalf`/`CountedWriteHalf` + `mux_relay_split`（支持规则级+隧道级双 `TokenBucket` 限速、`CancellationToken` 及时退出与实时上下行 `AtomicU64` 计数，无限速时保持零拷贝无锁快路径）；UDP 按 `(forward_id, user_src_addr)` 隔离会话（30s 空闲回收、`max_conns == 0` 时默认封顶 4096、`UDP_PACKET` 仅传合法 `SocketAddr` 字符串）；`max_conns` 信号量；入站 PROXY protocol 解析（5s 超时 + 长度上限）与出站透传；bind 失败经 `ApplyResult` 显式上报 `bind_error` | `crates/rh-client/src/tunnel/forward.rs` | `cargo test -p rh-client tunnel::forward` |
| **R2.6** | 客户端流量采集与诊断：每 10s（及停用/退出前 flush）打包增量发送 `TUNNEL_TRAFFIC_REPORT`；响应 `TUNNEL_DIAGNOSE` 执行分段连通性与 RTT 探测并返回 `TUNNEL_PROBE_REPORT` | `crates/rh-client/src/tunnel/stats.rs`、`crates/rh-client/src/session.rs` | `cargo test -p rh-client tunnel::stats` |
| **R3.1** | 服务端会话能力与编排内核：`crates/rh-server/src/session.rs` 持久化 `Hello.capabilities` 与 `reported_ips`；所有直连实体下发（`ServiceSync`/`ServiceUpdate`/`ServiceRemove`/`TUNNEL_DIAGNOSE`）严格门控 `sess.has_capability("direct_tunnel")`（绝不向旧客户端下发，防崩溃死循环与误删 visitor）；确立全局唯一锁序 `tunnel_locks(升序) → port_alloc_lock → client serial_locks(字典升序) → db_tx`；校验 DAG 无环、跳数 ≤ 8、`resolve_dial_addr`、私网出站双保险交集、`BandwidthQuantity`；`delete_client` 拒绝删除仍被隧道引用的客户端，`update_client(enabled=false)` 联动下发移除并更新隧道状态；顺手修复 `control.rs::bind_transport` 中 `leaf_der_of` 顺序依赖 | `crates/rh-server/src/{direct_tunnel.rs, session.rs, state.rs, control.rs}` | `cargo test -p rh-server direct_tunnel::` |
| **R3.2** | 服务端双向跨表端口分配与冲突校验：在锁序内支持手工指定与 `port_range` 自动分配（`sequential`/`random`），统一校验 `direct_tunnel_forwards` + `direct_tunnel_nodes` + `visitors`；同时补齐 `api.rs::create_visitor`/`update_visitor` 的 `parse_bind_ip` 与跨表端口冲突校验；隧道新增入口时复核既有规则端口；提供 `POST /api/direct-forwards/{id}/reallocate-port` | `crates/rh-server/src/{direct_tunnel.rs, api.rs, db.rs}` | `cargo test -p rh-server direct_tunnel::port` |
| **R3.3** | 两阶段下游优先下发、多节点状态聚合、零中断轮换与流量落库：① `runtime.rs::on_apply_result` 先按 `entity` 分流，隧道错误/成功转交 `direct_tunnel::on_apply_result`（不触碰 `state.proxies`、不因 `bind_error` 触发全量 `ServiceSync` 风暴），按 `(entity_type, entity_id, client_id)` 记录每节点状态并按 `bind_error > error > pending > running` 最差优先级聚合写库；② 60s 轮换清理任务携带 `target_auth_version` 以 `WHERE id=?1 AND auth_version=?2` 条件清空 `auth_secret_old`；③ `TUNNEL_TRAFFIC_REPORT` 校验属主 + `items.len() <= 1024` + `i64` 饱和截断 + 15s 批量落库，`reset-traffic` 同步清空内存增量缓冲与递增 `reset_epoch`；④ Prometheus 暴露 `rabbithole_direct_forward_bytes_total` 与 `rabbithole_direct_forward_active_conns` | `crates/rh-server/src/{direct_tunnel.rs, runtime.rs, control.rs, state.rs}` | `cargo test -p rh-server direct_tunnel` |
| **R3.4** | REST API 与独立 API Key Scope：`scope::TUNNELS_R = 1 << 14`、`scope::TUNNELS_W = 1 << 15`（`READ_MASK = 0x5555`、`WRITE_MASK = 0xAAAA`、`OPS = 0xD57F`、`FULL = 0xFFFF`，同步更新 `scope_bits_align_with_masks` 与 `create_api_key_accepts_presets`）；统一使用 `api::ok`/`api::err` `{code, data, message}` 信封；`POST /api/direct-tunnels/{id}/diagnose` 要求 `TUNNELS_W`（受 SSRF 规则约束与限频）；扩展 `GET /api/clients`、`POST /api/clients`、`PUT /api/clients/{id}`（保持 `ClientListRow` 兼容并更新相关单测）；新增 `/api/direct-tunnels*` 与 `/api/direct-forwards*` 全套端点（`auth_secret` 永不回显） | `crates/rh-server/src/api.rs` | `cargo test -p rh-server api::tests` |
| **R3.5** | Console 前端全套管理面与权限同步：① 同步更新 `features/api-keys/scope.ts`、`__tests__/scope.test.ts`（含旧版预设徽标兼容显示）与 `pages/settings/index.tsx` 勾选组；② 扩展 `api/rabbithole.ts`、`lib/query-keys.ts` 与 `pages/clients/` 节点网络/端口池配置；③ 新增 `pages/tunnels/` 与 `pages/forwards/` 页面，完整接入 `router/paths.ts`、`router/index.tsx`、`components/layout/console-layout.tsx`（顶部悬浮坞 `TopCommandDock`/隧道中枢子导航 + 侧栏 `SidebarShell.sections`）与 `components/command-palette.tsx` 图标映射 + Vitest 单测 | `console/src/{api/, lib/, router/, components/, features/api-keys/, pages/}` | `cd console && pnpm typecheck && pnpm lint && pnpm test` |
| **R3.6** | `cli/rhctl` Go CLI 扩展：扩展 `internal/api/types.go` 与 `internal/cli/clients.go`（新增 7 个节点网络/端口池 flag）；新增 `internal/cli/tunnels.go`、`forwards.go` 及 `*_test.go`，更新 `root.go` 注册与帮助文案 | `cli/rhctl/internal/{api/types.go, cli/clients.go, cli/tunnels.go, cli/forwards.go, cli/root.go, cli/*_test.go}` | `cd cli/rhctl && test -z "$(gofmt -l .)" && go vet ./... && go test ./...` |
| **R4.1** | 本机多进程 E2E `tests/e2e-direct-tunnel.sh`：验证零 server 数据转发（杀掉/停掉 `rh-server` 后存量直连数据流持续传输）、默认 TLS `PEER_CERT`、单隧道复用多条 TCP/UDP 规则、手工与自动端口分配、主备出口故障转移、双桶限速与流量统计落库、双密钥轮换无断流、多跳 `A → B → C` | `tests/e2e-direct-tunnel.sh` | `bash tests/e2e-direct-tunnel.sh target/release` |
| **R4.2** | 全仓代码冻结门禁 + 功能提交推送并追绿 CI：Rust 三道门 + Windows Unix-fd 门控 + Go 三道门（含 3 平台交叉编译）+ Console 前端（`typecheck`/`lint`/`test`/`build`）+ 内嵌前端编译验证 → 精准提交功能代码（保持 `0.9.1` 不打 Tag）并推送 `origin main`，追踪 CI（Linux + Windows + Go）全绿 | 全仓 | 全仓门禁 + `gh run view` CI 全绿 |
| **R4.3** | **发版前三机 10GbE 实测**（`test1`=172.16.1.6、`test2`=172.16.1.17、`test3`=172.16.1.18）：三机通过有界 `git fetch origin main && git reset --hard <feature-sha>` 同步源码并在 `test1` 编译（显式标注「非 Release 产物」），核验 `/tmp/rh-bin/loadgen` `vcs.modified=false`，完成：① Direct Tunnel 默认 `tls` 与 `tcp` 跨机 10GbE 吞吐/并发/故障转移/零 server 数据转发实测；② 基于 `benchmark/peer.sh` 跑既有代理短窗回归验证确认无性能回退；③ 完整清理远端进程并核对端口释放 | 远端 `/tmp/rh-bench`（零污染代码仓，实测数据汇总入交付报告） | 三机实测日志 + 端口/进程清理核验 |
| **R4.4** | 发版升版、Tag 原子推送与 Release 闭环（遵循 `AGENTS.md` 发版流程）：同步升版 `Cargo.toml`（`0.10.0`）+ `console/package.json`（`0.10.0`）+ `cargo update --workspace`，精准提交 `chore: release v0.10.0`，确认远端无重名 Tag 后打注释 Tag `v0.10.0` 并原子执行 `git push origin main v0.10.0`，跟进 `.github/workflows/release.yml` 流水线并在 Release 创建后执行 `gh release edit v0.10.0 --notes-file ...` 补写实质 Release 说明（含老 API Key 需重新签发与老 `rh-client` 兼容提示） | `Cargo.toml`、`console/package.json`、`Cargo.lock` | `git push` + `gh run view` + `gh release view v0.10.0` |

---

## 2. 高内聚串行施工计划（4 个 Milestone）

> 本任务包含 4 个 Milestone 且涉及 DB 迁移与权限位扩展：每个 Milestone 完成后均走「R1 双模型审签 → 核实清零必修项 → 复审至 `PASS`」再进入下一个 Milestone；全部完成后进入阶段三终审全量对照与代码冻结门禁。

### M1 · 数据库迁移、共享原语与协议层（覆盖 `R1.1` ~ `R1.4`）
- **改动文件**：
  - `migrations/0006_direct_tunnels.sql`
  - `crates/rh-core/src/{net.rs, proxyproto.rs}`
  - `crates/rh-protocol/src/{tunnel.rs, frame.rs, message.rs, certprov.rs, lib.rs}`
  - `crates/rh-transport/src/{lib.rs, tls.rs}`
  - `crates/rh-server/src/db.rs`
- **快测命令**（`< 60s`）：
  ```bash
  cargo test -p rh-core && cargo test -p rh-protocol && cargo test -p rh-transport tls:: && cargo test -p rh-server db::
  ```

### M2 · 客户端直连数据面全栈（覆盖 `R2.1` ~ `R2.6`）
- **改动文件**：
  - `crates/rh-client/src/tunnel/{mod.rs, auth.rs, listener.rs, pool.rs, forward.rs, ssrf.rs, stats.rs}`
  - `crates/rh-client/src/{main.rs, session.rs}`
- **快测命令**（`< 60s`）：
  ```bash
  cargo test -p rh-client tunnel:: && cargo clippy -p rh-client --all-targets -- -D warnings
  ```

### M3 · 服务端控制面编排、REST API、Console UI 与 `rhctl` CLI（覆盖 `R3.1` ~ `R3.6`）
- **改动文件**：
  - `crates/rh-server/src/{direct_tunnel.rs, main.rs, session.rs, state.rs, control.rs, runtime.rs, api.rs}`
  - `console/src/features/api-keys/{scope.ts, __tests__/scope.test.ts}`
  - `console/src/pages/settings/index.tsx`
  - `console/src/{api/rabbithole.ts, lib/query-keys.ts, router/paths.ts, router/index.tsx, components/layout/console-layout.tsx, components/command-palette.tsx}`
  - `console/src/pages/{clients/*, tunnels/*, forwards/*}` 及对应 Vitest 单测
  - `cli/rhctl/internal/{api/types.go, cli/clients.go, cli/clients_test.go, cli/tunnels.go, cli/tunnels_test.go, cli/forwards.go, cli/forwards_test.go, cli/root.go}`
- **快测命令**（`< 60s`）：
  ```bash
  cargo test -p rh-server direct_tunnel && cargo test -p rh-server api::tests::scope && cargo test -p rh-server api::tests::create_api_key
  (cd console && pnpm typecheck && pnpm test && pnpm exec eslint src/features/api-keys/ src/api/rabbithole.ts src/router/ src/components/layout/console-layout.tsx src/components/command-palette.tsx src/pages/tunnels/ src/pages/forwards/ src/pages/clients/ src/pages/settings/index.tsx)
  (cd cli/rhctl && test -z "$(gofmt -l .)" && go vet ./... && go test ./...)
  ```

### M4 · 本机 E2E → 终审/冻结门禁/功能推送 → 三机 10GbE 实测 → 正式发版（覆盖 `R4.1` ~ `R4.4`）
- **改动文件**：
  - `tests/e2e-direct-tunnel.sh`
  - 终审与三机实测通过后的发版提交：`Cargo.toml`、`console/package.json`、`Cargo.lock`
- **严格时序**：
  1. 编写并跑通 `tests/e2e-direct-tunnel.sh target/release`（M4 里程碑审签）；
  2. 执行**阶段三终审**（全量 Plan 对照 + R1 双模型红队审计 + 100% 清零 + 复审 `PASS` + 代码冻结后全仓门禁全绿）；
  3. **精准提交功能代码并推送 `origin main`（不升版、不打 Tag）**，追绿 GitHub Actions CI（Linux + Windows + Go）；
  4. **三机 10GbE 实测（`R4.3`）**：通过 `termark` 在 `test1`/`test2`/`test3` 拉取该精确功能提交 SHA（严禁传源码 tar）编译实测 Direct Tunnel + 代理回归烟测，核验并清理全部远端进程；
  5. **正式发版（`R4.4`）**：若三机实测有修复则先回阶段三复审并重推；实测全通过后升版至 `0.10.0`（`Cargo.toml` + `console/package.json` + `cargo update --workspace`），提交 `chore: release v0.10.0`，打 `v0.10.0` Tag，原子执行 `git push origin main v0.10.0`，追踪 Release 流水线并在 Release 建好后补写 Release 说明。

---

## 3. 安全、并发与兼容性硬不变式

1. **安全不变式**：
   - `auth_secret` / `auth_secret_old` 在 API 响应、日志、事件中**绝不回显**；
   - `PEER_CERT` 使用独立 HKDF 域标签 `PEER_CERT_INFO` 且 AEAD AAD 绑定 `PEER_CERT_INFO || tunnel_id(be64) || challenge_nonce`；加密载体（`tls`/`wss`/`quic`）含 1-RTT PSK 恢复重连一律强制校验 `PEER_CERT`，超时/解密失败/不匹配即断连并调用 `mux.shutdown_all()`；
   - 轮换窗口下游按命中的 `matched_secret` 封装 `PEER_CERT`；60s 清理任务以 `WHERE id=?1 AND auth_version=?2` 条件清空 `auth_secret_old`；
   - `ssrf.rs` 在 `allow_private_targets=false` 时拒绝 `port==0`，DNS 解析后先 `to_canonical()` 再封禁全部私网/回环/CGNAT/链路本地/元数据/NAT64/IPv4-translated/6to4/Teredo/多播/保留网段，并直拨校验通过的 `SocketAddr`；
   - `RelayListener` 具备 10s 握手超时与每 IP 64 未认证并发上限；UDP 会话与出口 UDP socket 在 `max_conns==0` 时默认封顶 4096；
   - `TUNNEL_TRAFFIC_REPORT` 校验上报 `client_id` 属主、单帧 `items.len() <= 1024`、`i64` 饱和截断；`POST .../diagnose` 归属 `TUNNELS_W` 并受 SSRF 与限频约束。
2. **并发与生命周期不变式**：
   - 全局唯一锁序：`tunnel_locks(按 tunnel_id 升序) → port_alloc_lock → client serial_locks(按 client_id 字典序升序) → db_tx`；
   - `TunnelRuntime` 为进程级生命周期，控制面瞬断不拆毁直连，仅致命拒绝（`CLIENT_DISABLED`/`AUTH_FAILED`）或进程退出时销毁；
   - 0 号控制流每方向严格唯一写者；`MuxShutdownGuard` 守住全部早退与退役路径（含 QUIC）；
   - `on_apply_result` 按 `entity` 严格分流，零跨表 ID 碰撞、零 `bind_error` 重发风暴。
3. **兼容与跨平台不变式**：
   - 老 `rh-client`（无 `"direct_tunnel"` capability）永不接收直连实体与 `ServiceRemove`；
   - 老 API Key（不含 bit 14/15）保持 fail-closed 不静默提权，前端兼容标识旧版预设，Release Notes 显式说明；
   - `crates/` 与 `vendor/` 严守 `#[cfg(unix)]` 门控（含测试代码）。
