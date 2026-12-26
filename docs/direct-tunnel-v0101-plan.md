# Direct Tunnel v0.10.1 实施方案（UI 重设计 · 外部异端口映射 · 多载体池与快路径加固）

> **唯一真相源**：本文件为 `v0.10.1` 迭代的实施、审签与验收计划（**R2 修订版**，已吸收 Stage 1 R1 双模型审签全部 `A-1`~`A-9`、`B-1`~`B-7` 意见），严格承接已发布的 `v0.10.0`（[direct-tunnel-plan.md](file:///Users/yii/Documents/mycode/rabbithole/docs/direct-tunnel-plan.md)），**零 SQLite 数据库迁移、100% 兼容 `v0.10.0` 线协议与既有数据**。

---

## 0. 开工基线与全局约束

| 项目 | 值 |
|---|---|
| **Plan 绝对路径** | `/Users/yii/Documents/mycode/rabbithole/docs/direct-tunnel-v0101-plan.md` |
| **BASE_SHA** | `0348f4542145727c943cec02dbf6e60404d1e8b2`（`v0.10.0`） |
| **目标分支 / hooks** | `main`（非 detached HEAD） / `core.hooksPath = <default>` |
| **开工工作区基线** | `M console/src/pages/{clients,forwards,tunnels}/index.tsx`（前置 UI 草稿，将在 M2 按本 Plan 完整覆盖）+ `?? docs/direct-tunnel-v0101-plan.md` |
| **目标版本** | `v0.10.1`（patch 迭代：修复、体验升级与多载体性能加固） |
| **不越界约束** | 不改动无关远端模块（`vhost`、`sshgateway`、`nathole`、`certs` 等）；若沿调用链发现存量缺陷（如 `direct_tunnel.rs::validate_remote_addr` 裸 IPv6 误判与 `pool.rs::extract_sni_host` 非法 SNI）则纳入本轮一并清零 |
| **兼容性硬约束** | ① 不新增 SQLite 迁移（复用 `direct_tunnel_nodes.connect_ip` 文本列）；② 协议零破坏（复用已预留的 `PeerTarget.pool_carriers` 与 `PeerHello.carrier_index`，且 `pool_carriers = 0` 归一化为 `1`）；③ 旧前端路由 `/rabbithole/forwards`（`ROUTES.forwards`）与 `?tunnel=<id>` 筛选参数保持 100% 兼容 |
| **文案与 UI 红线** | 全站使用中性运维术语（如 `edge-to-core`、`node-a`/`node-b`、`经端口映射 / 自定义地址接入`），**彻底清零地域/代理暗示词汇**（含清掉 `tunnels/index.tsx` 残留 `"例如 hk-to-jp"`）；直连隧道/转发/客户端页面 **零原生 `<select>`**，100% 对齐 shadcn 组件与 [proxy-form-modal.tsx](file:///Users/yii/Documents/mycode/rabbithole/console/src/components/proxy-form-modal.tsx) |
| **跨平台红线** | `crates/`、`vendor/` 零无门控 `std::os::fd`/`std::os::unix`；`cli/rhctl` 通过 Windows/Linux 3 平台交叉编译 |

---

## 1. 原子化需求矩阵（`V1.1` ~ `V3.3`）

| ID | 需求描述 | 落点文件 | 验收方式 |
|---|---|---|---|
| **V1.1** | **出口/中继异端口外部映射 + `rhctl` 补齐 + 邻近存量校验加固**：<br>1. `direct_tunnel.rs` 新增 `parse_connect_endpoint(raw) -> Result<(String, Option<u16>), String>` 与 `resolve_dial_addr(to_client, connect_ip, listen_port, ip_preference, state)`：<br>   - 解析顺序：① 先尝试 `raw.parse::<IpAddr>()`（保证裸 IPv6 如 `2001:db8::8080` 永不被误切分）；② `[ipv6]` 归一化为裸 IPv6、`[ipv6]:port` 校验内部为合法 `Ipv6Addr`（拒绝 `[domain]:443`）；③ `host:port` 严格拒绝 `host.contains(':')`、空主机（`:28888`）、空端口（`1.2.3.4:`），端口要求纯 ASCII 数字 `1..=65535`（拒绝 `+80`/`0`/`65536`）；④ 主机部分须为合法 `IpAddr` 或 RFC-1123 域名（ASCII `[a-zA-Z0-9.-]`、每段 `1..=63`、总长 `<= 253`、无空段或首尾 `-`）。<br>   - `entry` 节点的 `connect_ip` 在 `validate_and_prepare_tunnel` 中规范化清零为 `""`；`middle`/`exit` 节点若带外部端口，则 `compile_tunnel_specs` 按外部 `host:ext_port` 生成 `PeerTarget.addr`（本机 `RelayListenerSpec.listen_port` 仍为节点监听端口），否则沿用节点 `listen_port`；同步覆盖 `validate_client_network_compatibility`。<br>2. 顺带修复邻近存量 `validate_remote_addr`（`direct_tunnel.rs:669-701`）：在非方括号分支拒绝 `host.contains(':')` 并要求纯 ASCII 数字端口，防止裸 IPv6 被误判为合法 `host:port`。<br>3. 客户端 `pool.rs::extract_sni_host` 补严格 RFC-1123 域名校验（含 IP 判定），非法或 IP 均兜底回退 `"localhost"`，避免 `tcp.rs:830` `ServerName::try_from` 握手失败。<br>4. `cli/rhctl`：`tunnels create` 新增 `--exit-connect-ip` 参数（帮助文案注明支持 `IP / 域名 / IP:port / [IPv6]:port`）；`tunnels get` 节点表格新增 `connect_ip` 列；补齐 `tunnels_test.go` 契约单测。 | `crates/rh-server/src/direct_tunnel.rs`、`crates/rh-client/src/tunnel/pool.rs`、`cli/rhctl/internal/cli/{tunnels.go, tunnels_test.go}` | `cargo test -p rh-server direct_tunnel` + `cargo test -p rh-client tunnel::pool` + `(cd cli/rhctl && go test ./...)` |
| **V1.2** | **出口/中继非压缩首包 `prefix` 直写优化（四分支正确性全覆盖）**：<br>说明：`v0.10.0` 的 `try_split_rh_mux` / `steal_mux_halves` 已能剥壳 `PrependedIo` 走 `mux_relay_split`/`mux_relay_mux`，不存在快路径击穿；本项对齐经典代理 `rh-client/src/forward.rs:191-204`，在非压缩路径免去 `PrependedIo` 额外包装并保留 `try_split_rh_mux` 兜底：<br>1. `handle_business_stream` 不再无条件包装 `PrependedIo`，将 `prefix: Vec<u8>`（`buf.to_vec()`）显式透传给 `handle_middle_hop` 与 `handle_exit_hop`。<br>2. `handle_exit_hop` 严格区分压缩与协议：<br>   - **`compressed == true`**（TCP 或 UDP）：先将非空 `prefix` 经 `PrependedIo::wrap(stream, prefix)` 包入再调用 `rh_transport::compress_stream(stream).await`，并将后续 `prefix` 置空（避免破坏 Snappy 流头与帧边界）。<br>   - **`compressed == false` + `StreamProto::Tcp`**：在可选出站 PROXY protocol 头之后，若 `!prefix.is_empty()`，在 `tokio::select! { biased; _ = cancel.cancelled() => return Ok(()), res = tokio::time::timeout(EXIT_DIAL_TIMEOUT, tcp.write_all(&prefix)) => res?? }` 保护下直写目标 TCP，再进入 `bridge_tcp_and_tunnel`。<br>   - **`compressed == false` + `StreamProto::Udp`**：将 `prefix` 透传进 `handle_exit_udp` / `run_exit_udp_loop` 并预填入 `fbuf.extend_from_slice(&prefix)`，确保同包抵达的首个 `UDP_PACKET` 帧零丢失、不失步。<br>3. `handle_middle_hop`：向下一跳 `open_stream_with_retry` 拿到 `downstream` 后，若 `!prefix.is_empty()`，在 `tokio::select! { biased; _ = cancel.cancelled() => return Ok(()), res = tokio::time::timeout(OPEN_STREAM_TIMEOUT, async { downstream.write_all(&prefix).await?; downstream.flush().await }) => res?? }` 保护下写入下游流，再进入 `bridge_two_streams`。<br>4. 补齐 4 条首包捎带数据回归单测：**非压缩 TCP**、**压缩 TCP**、**UDP**、**Middle 跳**。 | `crates/rh-client/src/tunnel/listener.rs` | `cargo test -p rh-client tunnel::listener` |
| **V1.3** | **Direct Tunnel 多物理载体池（`pool_carriers`）与严格并发/容错规约**：<br>1. **服务端**：`compile_tunnel_specs` 对 TCP 系载体（`tls`/`tcp`/`ws`/`wss`）默认下发 `pool_carriers = 2`（`quic`/`kcp` 保持 `1`）。<br>2. **客户端 `PeerSlot` 通道化架构**：<br>   - 归一化：`let k = target.pool_carriers.clamp(1, 4) as usize;`（兼容历史 `0 -> 1`）。<br>   - 独立令牌：`PeerSlot` 持有 `route_shutdown: CancellationToken` 与独立子令牌 `slot_cancel = route_shutdown.child_token()`。<br>   - 每条通道 `CarrierLane`（`carrier_index = 0..k`）拥有独立：`active: std::sync::RwLock<Option<Arc<ActiveCarrier>>>`（热路径亚微秒读锁、绝不跨 `.await` 持锁）、`dial_lock: tokio::sync::Mutex<()>`（单通道单航班拨号，通道 1 拨号绝不阻塞通道 0）、`last_dial_fail: std::sync::Mutex<Option<Instant>>`（单通道 500ms 冷却）、`warming: AtomicBool`（防重复异步扩容拨号）。<br>   - 每条载体拨号均独立创建 `Arc<OnceLock<Vec<u8>>>` `cert_sink` 并传入对应 `lane.carrier_index` 完成 `PEER_AUTH` + `PEER_CERT` + 0 号控制流保活与 EWMA RTT 采样。<br>3. **热路径选路与无阻塞扩容**：<br>   - 先扫全通道 `active` 读锁收集健康载体（`!is_dead()`）：若存在健康载体，按 `(active_streams, (lane_idx + k - rr_offset) % k)` 最小选择（`rr_carrier.fetch_add(1, Relaxed)` 打破平局，均匀分散负载）；同时若 `healthy.len() < k` 且 `!slot_cancel.is_cancelled()`，择一空闲且未冷却且 `warming.compare_exchange(false, true)` 成功的通道在后台 `tokio::spawn` 异步补拨——**不阻塞当前流、后台补拨失败绝不触发 `record_failure`**。<br>   - 若无健康载体（冷启动或全断）：按轮转偏移选首个未冷却通道获取其 `dial_lock` 同步建连；冷启动首条建连成功后若 `k > 1` 异步触发其余空通道预热。<br>4. **全陈旧载体重试与精准熔断**：<br>   - `try_open_on_slot` 上限 `k + 1` 次尝试，记录 `dialed_fresh: bool`：若复用缓存载体开流/写头失败则仅淘汰该通道载体继续下一轮（可完整淘汰 `k` 条陈旧载体并再发起 1 次全新拨号自愈）；若某次全新拨号本身失败则立即终止返回 `Err`，避免重复撞死节点。<br>   - 仅当 `try_open_on_slot` 最终失败（全通道不可用且全新拨号失败）时才调用 `slot.record_failure(max_fails, fail_timeout_s)`；单条载体失效时若有其他健康载体绝不误熔断。<br>5. **零泄漏退役与热更新**：<br>   - `RouteHandle::update()` 槽位复用键纳入 `pool_carriers.clamp(1, 4)`；<br>   - `PeerSlot::retire()` 立即 `slot_cancel.cancel()` 中止全部在途拨号（不等待 `dial_lock`，绝不阻塞 FIFO 配置 worker），同步取出所有通道 `active` 并以 `route_shutdown` 执行 60s `CARRIER_DRAIN_GRACE` 优雅排空；`dial_lane` 在 `select!(slot_cancel)` 下拨号并在写入 `lane.active` 写锁内二次检查 `slot_cancel.is_cancelled()`，已取消则立即 `shutdown_immediately()`，杜绝孤儿载体泄漏。<br>6. 补齐单测：**双载体负载分布**、**全陈旧双载体淘汰 + 首次新拨自愈**、**单载体失效不中断/不误熔断**、**退役取消在途拨号零泄漏**。 | `crates/rh-client/src/tunnel/pool.rs`、`crates/rh-server/src/direct_tunnel.rs` | `cargo test -p rh-client tunnel::pool` + `cargo test -p rh-server direct_tunnel` |
| **V1.4** | **小包 `p99` 尾延迟条件优化（仅三机 A/B 实测有效才合入）**：排查 `rh-transport/src/mux.rs` `pump_down` 在小包（`< 1024 B`）立即写完场景的并发预取/唤醒开销；在三机上与基线同窗 A/B 对比，**仅当实测 `p99` 稳定降低且 1/4/16 流大流量吞吐零回退时才合入**，否则保持 `mux.rs` 不动 | `crates/rh-transport/src/mux.rs`（条件修改） | 三机同窗 A/B 实测数据判定 |
| **V2.1** | **导航收敛与隧道/转发一体化主页（兼容 `ROUTES.forwards`）**：<br>1. `console/src/router/paths.ts`：保持 `ROUTES.forwards = '/rabbithole/forwards'` 留在 `TUNNEL_HUB_PATHS`（保证顶栏「隧道中枢」高亮及面包屑正常），更新 `NAV_GROUPS` 对齐一体化入口；`console/src/router/index.tsx` 保持 `forwards` 路由加载兼容页（并保留 `?tunnel=<id>` 查询参数透传）。<br>2. 侧栏（`console-layout.tsx`）与隧道中枢协议透镜栏（`proxy-list-page.tsx`）收敛为唯一「直连隧道」入口，点击跳转 `ROUTES.tunnels`，且高亮判定同时匹配 `ROUTES.tunnels` 与 `ROUTES.forwards`；移除 `console-layout.tsx` 中因合并导航不再使用的 `directForwardsQ` 冗余 15s 轮询。<br>3. `tunnels/index.tsx` 页内提供「按隧道管理 / 全部转发端口」标签切换；隧道卡片内嵌端到端流向条（含外部映射地址提示，如 `203.0.113.10:28888 → node-b :31000`）与名下全部转发规则行（含实时流量/活跃连接/启停/换口/清零/编辑/删除），卡片右上角提供原地 **`+ 添加转发端口`**。<br>4. `forwards/index.tsx` 直接复用一体化视图默认切至「全部转发端口」标签，完整保留 `?tunnel=<id>` 筛选参数与旧书签体验。 | `console/src/router/paths.ts`、`console/src/components/{layout/console-layout.tsx, proxy-list-page.tsx, command-palette.tsx}`、`console/src/pages/tunnels/index.tsx`、`console/src/pages/forwards/index.tsx` | `cd console && pnpm typecheck && pnpm test && pnpm build` |
| **V2.2** | **步骤化隧道抽屉 + 共用转发抽屉 + 客户端页对齐**：<br>1. 顶部实时流向预览条 + 步骤 1 入口节点（多出口或多中继时显示选路策略）→ 可选「`+ 插入中转节点`」→ 步骤 2 出口节点（支持 `+ 添加备用出口`）。<br>2. **同层多中继保序兼容**：表单内部为中转节点维护 `hopGroup`（加载既有隧道时同 `hop_index` 的 `middle` 节点共享同一 `hopGroup`，新点「`+ 插入中转节点`」分配新 `hopGroup`，达到 7 层中继上限 `DEFAULT_HOP_TTL - 1` 时禁用继续插入），`normalizeChain` 按唯一 `hopGroup` 顺序紧凑重编 `1..=L`（如 `{1,1,3} -> {1,1,2}`）、出口统一落 `L + 1`，界面清晰标注同层主备（如 `中继 1 · 备`），彻底杜绝编辑既有同层双中继隧道时被静默拍扁成串行跳导致密钥重建与断流。<br>3. **全非入口节点统一外部映射切换**：**所有 `middle` 与 `exit` 节点**均提供「直连节点自身 IP / 经端口映射 / 自定义地址接入」分段切换（拆出「外部接入 IP/域名」与「外部接入端口」两框 + 实时核对文案；`listen_port === 0` 时展示 `:自动分配` 而非 `:0`）及折叠单节点设置（节点协议覆盖/优先级）。<br>4. **`splitConnectEndpoint` / `joinConnectEndpoint` 边界**：`joinConnectEndpoint` 自动剥离已输入 IPv6 首尾方括号再重包避免 `[[::1]]:28888`；提交前校验「外部接入端口非空时外部接入地址必填」（绝不静默丢端口或拼出 `:28888`）；切回「直连节点自身 IP」时提交清空 `connect_ip = ""`。<br>5. 底部 `<Collapsible>` 隧道高级配置（限速/压缩/私网目标/拨号偏好/备注）；抽离共用 `DirectForwardSheet` 供隧道页与全量转发视图共用；清零全部原生 `<select>` 与敏感占位符（含 `"例如 hk-to-jp"` → `"例如 edge-to-core"`）；在 `direct-tunnel.test.ts` 补齐 `splitConnectEndpoint`、`joinConnectEndpoint`、`normalizeChain`（含同层多中继 + 7 层上限）、`NAV_GROUPS`/`TUNNEL_HUB_PATHS` 单测。 | `console/src/features/direct-tunnel/{helpers.ts, forward-sheet.tsx}`、`console/src/pages/{tunnels/index.tsx, tunnels/__tests__/direct-tunnel.test.ts, forwards/index.tsx, clients/index.tsx}` | `pnpm typecheck && pnpm test && pnpm build` + 改动文件 `eslint` 0 错 0 警 |
| **V3.1** | **本机 E2E 增补（异端口映射 + 多载体实证防假绿）**：在 `tests/e2e-direct-tunnel.sh` 新增 **T9**：<br>- `port_free_tcp` 预检并启动本地 Python TCP 端口映射代理（`127.0.0.1:<ext_port> -> 127.0.0.1:<exit_listen_port>`），代理 PID 纳入 `PIDS` 统一清理，且将 `accepted_conns` 与 `bytes_relayed` 实时落盘至统计文件；<br>- 创建 `connect_ip = "127.0.0.1:<ext_port>"` 的 TLS 直连隧道并跑通并发转发（至少 8 路并发 TCP echo）；<br>- 硬断言：① `bytes_relayed > 0`（防回退直拨 `listen_port` 假绿）；② `accepted_conns >= 2`（实证 `pool_carriers = 2` 建立 `>= 2` 条物理载体）；③ `POST /api/direct-tunnels/:id/diagnose` 返回的探测 `addr` 精确等于 `127.0.0.1:<ext_port>` 且 `ok == true`。 | `tests/e2e-direct-tunnel.sh` | `bash tests/e2e-direct-tunnel.sh target/release` 全绿（T1~T9） |
| **V3.2** | **全仓门禁 + 推送追绿 CI + 三机 10GbE 实测**：双模型红队审签清零 → 代码冻结全仓门禁（Rust 三道门 + Windows Unix-fd + Go 三道门含 3 平台交叉编译 + Console 全套 + 本机 E2E）→ 推送功能提交到 `origin main` 并追绿 GitHub Actions CI → 三机拉取精确 SHA 编译实测（对照 `v0.10.0` 单载体 vs `v0.10.1` 双载体 `TLS`/`TCP` 吞吐、`p99` 延迟 + `V1.4` 判定、`1024c` 并发、跨主机异端口映射实通与 `peer.sh` 回归烟测，并清理远端进程与端口） | 全仓 + 三机 `/tmp/rh-bench` | 全仓门禁 + CI 全绿 + 三机实测数据 |
| **V3.3** | **正式发版 `v0.10.1`**：同步升版 `Cargo.toml`（`0.10.1`）+ `console/package.json`（`0.10.1`）+ `cargo update --workspace`，提交 `chore: release v0.10.1`，确认远端无同名 Tag 后打注释 Tag `v0.10.1` 并原子执行 `git push origin main v0.10.1`，跟进 Release 流水线并在 Release 建好后补写实质中文 Release Notes | `Cargo.toml`、`console/package.json`、`Cargo.lock` | `gh run view` + `gh release view v0.10.1` |

---

## 2. 串行施工里程碑（2 个高内聚 Milestone）

> 本次迭代共 **2 个 Milestone**，**无 SQLite DB 迁移、无核心权限中间件重构**：按阶段二自适应规则，完成 M1 → M2 串行施工与精准快测后，直接进入阶段三全量双模型红队终审与代码冻结门禁。

### M1 · 后端异端口映射、客户端首包快路径与多载体池、`rhctl` 及 E2E T9（覆盖 `V1.1` ~ `V1.3`, `V3.1`）
- **改动文件**：
  - `crates/rh-server/src/direct_tunnel.rs`（`parse_connect_endpoint`、`resolve_dial_addr`、`validate_remote_addr` 裸 IPv6 修复、`entry` 清空 `connect_ip`、`compile_tunnel_specs` 默认 TCP 系 `pool_carriers = 2` / QUIC&KCP `1`、校验与兼容性检查适配）
  - `crates/rh-client/src/tunnel/listener.rs`（四分支首包 `prefix` 处理：非压缩 TCP/Middle 取消保护直写、压缩流先 `PrependedIo` 再 `compress_stream`、非压缩 UDP 预填 `fbuf`；保留 `try_split_rh_mux` 兜底；补 4 分支单测）
  - `crates/rh-client/src/tunnel/pool.rs`（通道化 `CarrierLane` 多载体池、`pool_carriers.clamp(1, 4)`、热路径无锁读选路 + 异步无阻塞扩容、`k+1` 淘汰陈旧载体自愈、单载体失效不误熔断、`slot_cancel` 零泄漏退役、`RouteHandle::update` 复用键含 `pool_carriers`、`extract_sni_host` 加固与 4 项并发回归单测）
  - `cli/rhctl/internal/cli/{tunnels.go, tunnels_test.go}`（`create --exit-connect-ip`、`get` `connect_ip` 列、帮助文案与单测）
  - `tests/e2e-direct-tunnel.sh`（新增防假绿 T9：异端口代理计数 `bytes_relayed > 0`、`accepted_conns >= 2`、`diagnose` `addr == 127.0.0.1:<ext_port>`）
- **快测命令**（`< 60s`）：
  ```bash
  cargo clippy -p rh-client -p rh-server --all-targets -- -D warnings
  cargo test -p rh-client tunnel:: && cargo test -p rh-server direct_tunnel
  (cd cli/rhctl && test -z "$(gofmt -l .)" && go vet ./... && go test ./...)
  ```

### M2 · 控制台一体化 UI 重构与导航收敛（覆盖 `V2.1` ~ `V2.2`）
- **改动文件**：
  - `console/src/router/paths.ts`（保留 `ROUTES.forwards` 在 `TUNNEL_HUB_PATHS`、更新 `NAV_GROUPS`）
  - `console/src/features/direct-tunnel/{helpers.ts, forward-sheet.tsx}`（`splitConnectEndpoint` / `joinConnectEndpoint` / `normalizeChain` 含 `hopGroup` 同层保序与 7 层上限、共用 `DirectForwardSheet`）
  - `console/src/pages/tunnels/{index.tsx, __tests__/direct-tunnel.test.ts}`（页内「按隧道管理 / 全部转发端口」双视图、隧道卡片内嵌流向条与转发规则及原地 `+ 添加转发端口`、步骤化抽屉 + 全非入口节点外部映射切换 + 实时核对提示、清零原生 `<select>` 与敏感词、补全单测）
  - `console/src/pages/{forwards/index.tsx, clients/index.tsx}`（`/rabbithole/forwards` 兼容入口指向「全部转发端口」视图并透传 `?tunnel=`；零原生 `<select>`）
  - `console/src/components/{layout/console-layout.tsx, proxy-list-page.tsx, command-palette.tsx}`（主导航收敛为唯一「直连隧道」入口并同时匹配高亮 `ROUTES.tunnels` 与 `ROUTES.forwards`；移除 `console-layout.tsx` 冗余 `directForwardsQ` 轮询）
- **快测命令**（`< 60s`）：
  ```bash
  cd console && pnpm typecheck && pnpm test && pnpm exec eslint src/router/paths.ts src/features/direct-tunnel/ src/pages/tunnels/ src/pages/forwards/ src/pages/clients/ src/components/layout/console-layout.tsx src/components/proxy-list-page.tsx src/components/command-palette.tsx
  ```

### 阶段三与阶段四 · 终审闭环 → 代码冻结门禁 → 推送追绿 CI → 三机 10GbE 实测（含 `V1.4` 判定）→ 发版 `v0.10.1`（覆盖 `V1.4`, `V3.2` ~ `V3.3`）
1. 跑通 `tests/e2e-direct-tunnel.sh target/release`（T1~T9）及阶段三预检；
2. 双模型红队全量对照 Plan 终审 → 100% 清零核实问题 → Patch/Delta 复审 `PASS`；
3. 代码冻结全仓门禁（Rust 三道门 + Windows Unix-fd + Go 三道门含 3 平台交叉编译 + Console `typecheck`/`test`/`build`/`eslint` + 本机 E2E）；
4. 精准提交功能代码（不升版、不打 Tag）并推送 `origin main` 追绿 CI；
5. 三机 10GbE 实测（拉取精确 SHA 编译「非 Release 产物」，核验 `loadgen` `vcs.modified=false`，测试双载体 `TLS`/`TCP` 吞吐、`p99` 尾延迟 + `V1.4` A/B 判定、`1024c` 并发、跨主机异端口映射实通与 `peer.sh` 回归并清理进程端口）；若 `V1.4` 实测有效需要改动 `mux.rs` 则先回阶段三复审并重推；
6. 升版 `v0.10.1`（`Cargo.toml` + `console/package.json` + `Cargo.lock`），提交 `chore: release v0.10.1`，打注释 Tag `v0.10.1`，原子执行 `git push origin main v0.10.1`，跟进 Release 流水线并补写实质中文 Release Notes。

---

## 3. 风险与防呆约束
- **多载体池并发与防泄漏**：热路径只读 `std::sync::RwLock` 不跨 `.await`；每条通道独立 `dial_lock` 与 500ms 冷却；`retire()` 立即取消 `slot_cancel` 中止在途拨号且入槽二次检视，存量活跃载体按 `route_shutdown` 走 60s 优雅排空；
- **首包 `prefix` 正确性**：压缩流必先 `PrependedIo::wrap` 再 `compress_stream`；UDP 非压缩流预填 `fbuf`；TCP/Middle 直写均带 `cancel.cancelled()` + 超时保护；
- **异端口映射校验与 SNI 安全**：`parse_connect_endpoint` 先判 `IpAddr` 再判 `[ipv6]:port` / `host:port`，严格限制 ASCII 数字端口 `1..=65535` 与 RFC-1123 主机名；客户端 `extract_sni_host` 兜底回退 `"localhost"`；
- **前端保序与旧书签兼容**：同层多中继 `hopGroup` 绝不拍扁；主导航收敛为唯一「直连隧道」入口，`/rabbithole/forwards` 与 `?tunnel=<id>` 100% 兼容且导航高亮正常。
