# 弹性自愈多载体池工程落地方案（Plan · Rev 3 / 终稿）

> **文档角色**：后续施工的唯一真相源（Single Source of Truth）
> **基线提交**：`main` @ `14d9297`（`v0.8.16`）
> **审签状态**：双异构模型独立红队审签（Pi · GLM-5.4 · max & Gemini Neon · high）R2 均签发 **`VERDICT: PASS`**，且 R1/R2 全部经源码核实成立的 `Blocker / High / Medium / Low` 项已 100% 清零合入本终稿。
> **适用范围**：`vendor/yamux`（仅 1 处只读状态查询方法）、`crates/rh-transport`、`crates/rh-client`、`crates/rh-server`、`deploy/client.example.toml`、`docs/`
> **前置背景**：基于 `v0.8.15` 生产排障（`beijing3 ↔ relay ↔ 野草云-hk` STCP 链路 3–5% 重传 + 14.85s RTO 卡死）与 `v0.8.16` 静态控制隔离修复后的下一代自愈弹性池设计。

---

## 一、目标、非目标与硬性约束

### 1.1 目标
1. **消除“半死/劣化”TCP 载体长尾卡顿**：在不等待 TCP Keepalive / Yamux Ping 超时断连的前提下，基于 Linux 内核 `TCP_INFO`（直连 TCP 系协议 `tcp/tls/ws/wss` 通用，代理转发见 §1.2 已知限制）快速识别本端发送方向的高重传/RTO 停滞载体：热路径零 syscall 自动避让，WAN 弹性模式下 2–5s 内经弱网扩容（信号 B）拉出新载体分流，单条劣化载体在 5s（Degraded）或 2–5s 连续严重 RTO 退避后（Emergency）执行 **Make-Before-Break** 无损平滑替换；控制宿主自身遭遇持续黑洞时 3s 触发会话级快速重连而非苦等 90s 看门狗。
2. **对抗运营商长连接静默限速（QoS Aging）**：在 WAN 自动模式下引入带随机抖动的定时/流数轮换（`[30m, 60m]` + `[8000, 12000]` 真实业务流），并严格执行“纯空闲（`streams_served == 0`，不含控制流与报到流）不轮换”的克制原则。
3. **WAN 按需弹性扩缩容**：将 WAN 自动模式从 `v0.8.16` 的静态 `K=4` 演进为 `K_init=2`（`1 控制 + 1 数据` 强制隔离）起步，按并发流（`≥ 8 流/载体 持续 2s`）或弱网重传/RTO 压力（`≥ 3% 持续 5s` 或 `RTO 持续 2s`，哪怕仅 1 条 STCP 流）弹性扩至 `K_max=4`，全数据载体健康且空闲 5 分钟后平滑缩回 `K_min=2`。
   > **v0.9.1 方案 2 修订**：详见 [`wan-elastic-threshold-tuning-plan.md`](wan-elastic-threshold-tuning-plan.md)——WAN ≥2 核默认起步调整为 `K_init = 3`（1 控制 + 2 数据，1 核维持 `2`，`min_carriers = 2` 仍可显式下探），并发扩容门槛下调为 `d * 2`（成功冷却 `4s`），缩容门槛收紧为 `d - 1` 严格迟滞死区。
4. **修补三处前置结构性隐患**：
   - 服务端 `TcpPool`（`crates/rh-server/src/state.rs:908`）在弹出与入池两处执行载体级 + 流级双探活过滤，客户端排空前主动对剩余空闲预热流发 yamux FIN 冲刷，服务端全部 5 处转发入口（TCP 代理 `data.rs:213` + `vhost.rs` 4 处）统一 `START_FORWARD` 写失败限时（≤2s）单次重试，将载体轮换/缩容/掉线导致的死流竞态窗口收窄至极限（仅剩分布式物理不可消除的 ½RTT 瞬态）；
   - 服务端 `YamuxMultiplexerPool::forward_tasks`（`crates/rh-transport/src/mux.rs:2790`）在追加新句柄前惰性回收已退出的 `JoinHandle`，防止长期定时轮换与扩缩容引发无界内存增长；
   - 客户端建池不再预挂裸重拨器，证书全量校验前移至发送 `HELLO{attach_auth}` 之前，运行期重拨/轮换/扩容统一改走池级单槽 `SessionCarrierDialer`（带 `attach_auth` 报到与 `secret_verified` 逐载体证书复核）。

### 1.2 非目标与已知限制（明确边界）
- **不改线协议帧格式**：不新增 `FrameType`，不改 `Hello` / `HelloAck` / `CarrierAttachAck` / `DataChannelHello` / `StartForward` 结构（`crates/rh-protocol/src/message.rs:50-285`）。
- **单向 `TCP_INFO` 观测边界（已知限制）**：本阶段仅在客户端读取底层 socket 的 `TCP_INFO`，其中的重传/RTO 计数反映 **Client → Server 发送方向**（如代理侧回传响应/下载流量）；纯 **Server → Client 方向**（如用户大文件上传到目标）的发送侧 RTO 发生在服务端 socket，客户端 `TCP_INFO` 无法直接观测，当前依赖 WAN 定时轮换与既有心跳看门狗兜底（后续如需双向感知，再评估经协议帧由服务端上报）。
- **经代理拨号（`proxy_url`）限制**：`crates/rh-transport/src/proxy_dial.rs:120-128` 返回的是连接到本地/中转代理的 `TcpStream`，其 `TCP_INFO` 只反映 client→proxy 段（本地代理时为 loopback 零丢包），会扭曲 `pool_min_rtt_us`。因此 `cfg.proxy_url.is_some()` 时自动跳过 `TcpProbeSlot` 捕获、输出一次 `tracing::warn!`，并记入 `docs/not-supported.md`。
- **不涉及 QUIC / KCP / 非 multiplex（裸模式）**：`crates/rh-client/src/session.rs:564` 已门控仅 `protocol.is_tcp_based() && cfg.multiplex` 建池，QUIC/KCP/裸模式行为零变更。
- **不涉及 DB Schema / SQLite 迁移**：全部策略与状态为进程内瞬态，不修改 `crates/rh-server/src/db.rs`。
- **不改服务端 HTTP API JSON 契约与 Web 控制台 UI**：保持 `ClientListRow`（`crates/rh-server/src/api.rs:923-946`）与回归锁 `d1_rows_match_legacy_json`（`crates/rh-server/src/api.rs:3784`）逐字段不变；`console/` 与 `cli/rhctl/` 不新增页面或命令。
- **不新增跨端/移动端 UI**：本仓库无移动端应用。

### 1.3 硬性约束
1. **10GbE LAN 零回退**：`RTT < 15ms` 保持 `K = proto_baseline.min(lan_cap)`（≥3 核机器 `K=2`，不隔离控制载体，保持 `shard_workers_for_k` round-74 不变量不变：`auto_shard_workers(None).clamp(2, 4)`，`mux.rs:2183-2225`），关闭定时轮换与弹性扩缩容；`open_stream_inner`（`mux.rs:3167`）热路径**零 syscall、零堆分配、零新增锁**，仅做 `AtomicBool`/`AtomicU8` Relaxed 读。
2. **Windows / macOS 跨平台编译门禁**（`AGENTS.md` 红线）：所有 `std::os::fd`、`std::os::unix`、`libc::TCP_INFO`、`libc::tcp_info` 及其单元测试**必须严格置于 `#[cfg(target_os = "linux")]` 内**，确保 CI `编译检查 (windows)` 全绿。
3. **零 FIN 延迟泄漏**：用于 Linux `TCP_INFO` 的 `dup` fd（`TcpProbeSlot`）必须在 `YamuxMultiplexer::shutdown()`、`shutdown_after_flush()`、`take_drivers()` 以及 `send_driver`/`recv_driver` 的 RAII 退出守卫中立即关闭，绝不推迟内核 TCP FIN。
4. **并发与关停红线（round-9.1）**：所有新增/修改的 `members.write()` 临界区均须在写锁内复查 `inner.shutdown`、并在**释放写锁后**立即调用 `inner.shutdown_sweep()`（`mux.rs:2820-2838`），严禁出现“标志已置而新载体连接滞留”。
5. **存量配置与跨版本兼容**：
   - 旧 `client.toml` 无 `[carrier_pool]` 段时，经 `#[serde(default)]` 自动启用最优默认值（零配置受益）；
   - **回滚须知**：`ClientConfig` 顶层带 `#[serde(deny_unknown_fields)]`（`crates/rh-client/src/config.rs:20-21`），若在 `client.toml` 中显式写入了 `[carrier_pool]`，回滚至 `<= v0.8.16` 二进制前需删除该段，否则旧版启动报未知字段错误；
   - 新客户端连旧 `v0.8.x` 服务端：完全复用 `HELLO { session_id, attach_auth }` → `CARRIER_ATTACH_ACK`（`crates/rh-server/src/control.rs:463-707`，自 v0.5.0 起支持）；遇更老服务端不回 ACK 时保守收敛为单载体 `K=1`，自动禁用轮换与弹性扩容；
   - 旧客户端连新服务端：服务端仅增强 `TcpPool` 死流跳过、`forward_tasks` 清理与 `START_FORWARD` 重试，完全向后兼容。
6. **既有测试契约保护**：`tests/e2e.sh:1500-1600`（显式 `mux_pool_size=3` 与环回默认 `initial_k=final_k=2`）与 `tests/e2e-transports.sh:325`（`pool sizing` 日志字段）保持全绿；`shard_workers_for_k` 不改动。

---

## 二、全局模块落点与非适用项说明

| 层次 | 落点 / 状态 | 真实源码依据与说明 |
|---|---|---|
| **DB / 迁移** | `N/A` | 载体健康/轮换/弹性状态为进程内瞬态，不落库（`crates/rh-server/src/db.rs` 无变更）。 |
| **Repo / 数据访问** | `N/A` | `attach_additional_carrier` 复用既有 `state.db.get_client(&hello.client_id)` 校验 `enabled` 与 `secret`（`crates/rh-server/src/control.rs:502-549`）。 |
| **底层复用 (`vendor/yamux`)** | **极小只读扩展** | `vendor/yamux/src/connection/stream.rs:233-242` 增加 3 行只读方法 `Stream::is_open(&self) -> bool`（检查 `State::Open { .. }`），用于服务端检测单流 `FIN`/`RST`。 |
| **传输层 (`rh-transport`)** | **核心改动** | `crates/rh-transport/src/lib.rs`, `mux.rs`, `tcp.rs`, 新建 `tcp_probe.rs`（跨平台 trait + Linux `TCP_INFO` 实现）。 |
| **服务端数据面 (`rh-server`)** | **精准加固** | `crates/rh-server/src/control.rs`（`QuotaIo` 死流探测）、`state.rs`（`TcpPool` 弹出与入池双过滤 + `recent_carriers` 清理）、`data.rs` + `vhost.rs`（共享 `acquire_assigned_channel` 覆盖全部 5 处转发入口 + 专用指标）。 |
| **客户端会话与配置 (`rh-client`)** | **核心改动** | `crates/rh-client/src/config.rs`, `main.rs`, `session.rs`, `deploy/client.example.toml`。 |
| **HTTP API / 鉴权与租户隔离** | **沿用既有强隔离** | HTTP API JSON 不变（`crates/rh-server/src/api.rs:923-1004`）；载体附着沿用既有信任模型：`client.enabled` + `sess.session_id` 归属 + 常量时间 `HMAC-SHA256(secret, "rh3:attach:" + session_id)`（`control.rs:483-549`，属会话期静态凭据，本次不改协议增加抗重放）+ `unauth_conns_per_ip` 守卫（`control.rs:265`）+ `attach_carrier_with_cap_gated` 写锁原子容量裁决（`mux.rs:3447-3495`）；客户端前移 `verify_all_carrier_certs` 并在 `SessionCarrierDialer` 逐次强制证书绑定，防止 MITM 截断附加载体窃取 `attach_auth`。注：`control.rs:1360-1445` 的 `handle_data_channel_hello` 惰性聚合路径为兼容旧客户端原样保留。 |
| **Web 控制台 UI (`console/`)** | `N/A` | 控制台仅管理服务端侧实体/配额（`console/src/pages/clients/index.tsx:1-60`、`console/src/pages/settings/index.tsx`），客户端传输池参数（如 `mux_pool_size`）均在 `rh-client.toml` / `RH_*` 侧配置，不涉及前端页面改动。 |
| **用户端 UI / 移动端 / CLI / i18n** | `N/A` | 本项目无独立用户端 GUI 或移动端；`cli/rhctl` 为服务端管理 CLI，不管理 `rh-client.toml`；日志与配置报错延续既有中英文风格，无前端 i18n 字典变更。 |
| **告警、日志与指标** | **结构化日志 + 专用指标** | `rh-client` 新增 `carrier health degraded/recovered`、`carrier rotated`、`carrier scaled up/down`、`carrier drained and closed`、`control carrier blackhole detected` 结构化日志；`pool sizing` 日志保持兼容并追加 `is_wan`/`min_k`/`max_k`/`elastic` 字段（`session.rs:1329-1342`）；`rh-server` 新增 `tcp_pool_dead_filtered` 与 `start_forward_retry`（`ok`/`failed`）专用指标。 |

---

## 三、原子化需求矩阵（`R1.1` ~ `R3.4`）

### 组 1：传输层与服务端无损底座（`R1.*`）

#### `R1.1` 载体租约双计数拆分（`active_forwarding` / `idle_pooled` / `streams_served`）与激活序守卫
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs:37-68`（`CarrierLeaseInner`）、`mux.rs:116-135`（`RhMuxStream::steal_halves`）、`mux.rs:2652-2735`（`PoolMember`）、`mux.rs:3218,3368`（`open_stream_inner` 与 `member_active_counts` 替换 `active_streams`）。
  - DB / Server / API / UI / CLI / i18n：`N/A`（客户端池内局部记账）。
- **精确行为契约**：
  1. 将 `PoolMember.active_streams`（`mux.rs:2664`）拆分为三枚原子计数器：`active_forwarding: Arc<AtomicUsize>`、`idle_pooled: Arc<AtomicUsize>`、`streams_served: Arc<AtomicU64>`，辅助方法 `total_active() = active_forwarding.load(Acquire) + idle_pooled.load(Acquire)`；`mux.rs:3218` 与 `mux.rs:3368` 统一改读 `m.total_active()`。
  2. `PoolMember::acquire_lease(scope, pooled)`（`mux.rs:2694`）：
     - `pooled == false`：`active_forwarding += 1`，`activated = true`；**仅当 `scope.is_some()` 时**（真实业务流：proxy `proxy_id` 或 visitor `visitor_id ^ (1<<63)`，`session.rs:2131-2142`）才递增 `streams_served += 1`——控制流（`session.rs:1009`）与附加载体报到流（`session.rs:1180` 及 `SessionCarrierDialer` 首流）均 `scope == None`，**绝不递增 `streams_served`**；同步按既有逻辑递增 `ScopeCounters.active`；
     - `pooled == true`（`TcpPool` 预热流）：`idle_pooled += 1`，**不递增 `streams_served`**，`activated = false`；同步递增 `ScopeCounters.idle`。
  3. `CarrierLeaseInner::activate()`（`mux.rs:44`）：`activated.swap(true, AcqRel)` 仅在 `false → true` 首次跃迁时执行，且严格遵循 **先加后减** 原子序（消除 `active_forwarding` 瞬态假零窗口，防 `Draining` 误回收）：
     1. `active_forwarding.fetch_add(1, AcqRel)` 与 `s.active.fetch_add(1, AcqRel)`；
     2. `idle_pooled.fetch_sub(1, AcqRel)` 与 `s.idle.fetch_sub(1, AcqRel)`；
     3. 若 `scope.is_some()`，`streams_served.fetch_add(1, Relaxed)`。
  4. `CarrierLeaseInner::drop()`（`mux.rs:56`）：按 `activated.load(Acquire)` 精确递减 `active_forwarding` + `s.active` 或 `idle_pooled` + `s.idle`（零下溢、零泄漏）。
  5. **“激活先于偷半”序守卫**：`RhMuxStream::steal_halves()`（`mux.rs:116`）增加 `debug_assert!(lease.activated.load(Acquire), "pooled stream must be activated before steal_halves")`（仅对带租约的池流检查），锁定 [session.rs:2185](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-client/src/session.rs#L2185) 必须先 `activate_mux_stream` 再转发偷半的不变量。
- **验收标准**：
  - 单测验证：`open_stream_tagged()`（`scope=None`）报到流打开并关闭后，`streams_served == 0`、`active_forwarding == 0`；
  - 单测验证：`open_stream_for_pooled(scope)` 开 2 条后 `idle_pooled == 2, active_forwarding == 0, streams_served == 0, scope_counts == (2, 0)`；激活 1 条后 `idle_pooled == 1, active_forwarding == 1, streams_served == 1, scope_counts == (1, 1)`；重复激活幂等；全部 drop 后全部活跃计数归零且 `streams_served == 1`。

#### `R1.2` 服务端流级+载体级 `TcpPool` 死流过滤、`forward_tasks` 回收与全 5 处转发入口限时重试
- **端到端落点**：
  - `vendor/yamux`：`vendor/yamux/src/connection/stream.rs:233-242`（新增只读方法 `pub fn is_open(&self) -> bool`）。
  - `rh-transport`：`crates/rh-transport/src/mux.rs:75-115,2508-2526`（`RhMuxStream` 持有 `carrier_dead: Option<Arc<AtomicBool>>` + `is_dead_or_closed()`）、`mux.rs:3009,3456,3514`（服务端 `forward_tasks` 入队前 `retain(|h| !h.is_finished())`）；`crates/rh-transport/src/lib.rs:176-195,486-545`（`PrependedIo::inner_ref()`、`is_mux_stream_dead_or_closed()`，同时让 `mux_stream_carrier_id()` 穿透 `PrependedIo` 保持一致）。
  - `rh-server`：`crates/rh-server/src/control.rs:1232-1275`（`QuotaIo::is_dead_channel_boxed()`）、`crates/rh-server/src/state.rs:1036-1202`（`TcpPool::pop_balanced_ready` 与 `deliver_or_push` 过滤死流 + 清理 `recent_carriers`）、`crates/rh-server/src/data.rs:140-260`（抽出共享 `acquire_assigned_channel` 覆盖 `assign_forward`）、`crates/rh-server/src/vhost.rs:542-550,1005-1012,1263-1295,1324-1332`（4 处 vhost 入口统一接入）、`crates/rh-server/src/state.rs` / 指标模块（新增 `tcp_pool_dead_filtered` 与 `start_forward_retry` 计数）。
  - DB / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. **流级 + 载体级双探活（O(1) 无 syscall）**：
     - `vendor/yamux` `Stream::is_open()` 检查 `matches!(self.shared().state(), State::Open { .. })`（任何 `SendClosed` / `RecvClosed` / `Closed` 即判死，覆盖对端发单流 `FIN` 与 `RST`！）；
     - `RhMuxStream::is_dead_or_closed()` 返回 `self.carrier_dead.as_ref().is_some_and(|d| d.load(Ordering::Relaxed)) || self.inner.as_ref().is_none_or(|s| !s.is_open())`；
     - `rh_transport::is_mux_stream_dead_or_closed(io)` 与 `mux_stream_carrier_id(io)` 均递归穿透 `PrependedIo`；`QuotaIo::is_dead_channel_boxed(io)` 穿透 `QuotaIo` 委托前者（裸 TCP / QUIC / KCP 返回 `false`）。
  2. **`TcpPool` 弹出与入池双拦截**：
     - `TcpPool::pop_balanced_ready`（`state.rs:1036`）：先单遍扫描 `g.ready`，将所有 `epoch != owner || QuotaIo::is_dead_channel_boxed(s)` 的条目移入 `stale`（锁外统一 drop 归还 `QuotaIo` 配额），并从 `g.recent_carriers` 中顺手移除已死条目的 `carrier_id`；计数递增 `tcp_pool_dead_filtered`；若清理后为空则返回 `None` 触发 `waiter` + 补池（并在 `get_channel` 的 `Err(waiter)` 分支中若 `pool.needs_refill()` 仍为真，异步补齐剩余 `pool.size - 1` 预热槽位，避免轮换后预热池逐条串行回填）；
     - `TcpPool::deliver_or_push`（`state.rs:1145-1202`）：锁内先校验 `QuotaIo::is_dead_channel_boxed(&stream)`，若已死则正常饱和递减 `inflight` 后放入 `overflow` 锁外 drop（**既不交付给存活 `waiter`，也不压入 `g.ready` 虚增 `ready_len`**），计入 `tcp_pool_dead_filtered`，由调用方 `tcp_on_channel` 随即 `needs_refill()` 补池。
  3. **全 5 处转发入口统一限时重试（`acquire_assigned_channel`）**：
     - 在 `data.rs` 抽取共享函数 `acquire_assigned_channel(state, rt, payload)`（先取一条通道写 `START_FORWARD`；若首次写失败，立即 `drop(channel)` 归还 `QuotaIo`，再用 `retry_budget = Duration::from_millis(state.pool_wait_timeout_ms.load(Relaxed).min(2000))` 限时调用 `get_channel` 重试 **至多 1 次**，杜绝客户端离线时把最坏等待翻倍到 20s；记录 `start_forward_retry{result=ok|failed}` 指标）；
     - 统一接入全部 **5 处** 调用点：
       1. `data.rs:213`（`assign_forward` — TCP 代理，接收首通道或内部走 `acquire_assigned_channel`）；
       2. `vhost.rs:542-550`（HTTP vhost）；
       3. `vhost.rs:1005-1012`（HTTPS SNI vhost）；
       4. `vhost.rs:1263-1295`（TCPMux passthrough —— **同时调整顺序**：必须先完成 `acquire_assigned_channel` 写 `START_FORWARD` 成功，再向用户写 `HTTP/1.1 200 Connection established\r\n\r\n`，失败则返回 `503 Service Unavailable`，消除发出 200 后才写 `START_FORWARD` 失败导致的半开损坏）；
       5. `vhost.rs:1324-1332`（TCPMux 标准模式）。
  4. **服务端 `forward_tasks` 惰性防泄漏**：在 `mux.rs:3009`（`attach_carrier`）、`mux.rs:3456`（`attach_carrier_with_cap`）、`mux.rs:3514`（`attach_carrier_with_cap_gated`）向 `self.inner.forward_tasks` 推入新句柄前，执行 `tasks.retain(|h| !h.is_finished())`。
- **验收标准**：
  - 单测验证：`TcpPool` 中含 1 条载体已死流、1 条单流已收对端 `FIN`（载体仍活）的流、1 条健康流，调用 `pop_ready_or_wait` 自动跳过前两条返回健康流，`ready_len` 与 `QuotaIo` 计数同步归还；
  - 单测验证：`deliver_or_push` 收到已死通道时不交付给 `waiter`、不入 `ready`、`inflight` 正确减 1；
  - 单测验证：`acquire_assigned_channel` 首次写 `START_FORWARD` 失败时 1 次重试成功，且客户端离线时重试等待受 `≤ 2s` 截断；TCPMux passthrough 首次通道全死时返回 `503` 而非先发 `200`；
  - 单测验证：服务端池循环附加并关闭 20 次载体后，`forward_tasks.len()` 有界（≤ 当前存活载体数 + 1），不随轮换线性增长。

#### `R1.3` 全直连 TCP 系协议 Linux `TcpProbeSlot`（零 FIN 延迟泄漏）与跨平台 `TcpHealthSource`
- **端到端落点**：
  - `rh-transport`：新建 `crates/rh-transport/src/tcp_probe.rs`（`lib.rs` 导出 `pub mod tcp_probe;`）；修改 `crates/rh-transport/src/tcp.rs:629,667,765-880`（`dial_io` 返回三元组 `(io, write_dup, probe)`，同步适配 `connect_stream` `tcp.rs:629`、`dial_stream` `tcp.rs:667`、`dial_client_mux` `tcp.rs:765`）；修改 `crates/rh-transport/src/mux.rs:2383-2615,3927-4053`（`YamuxMultiplexer` 绑定 `Option<Arc<dyn TcpHealthSource>>` 与全路径关停清理）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. 跨平台定义（全平台可编译，零 `std::os::fd` / `libc` 依赖）：
     ```rust
     #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
     pub struct TcpInfoSnapshot {
         pub rtt_us: u32,
         pub min_rtt_us: u32,
         pub retransmits: u8,
         pub backoff: u8,
         pub total_retrans: u32,
         /// 优先取 Linux 4.6+ tcpi_data_segs_out（避免下载纯 ACK 稀释重传率），
         /// 旧内核回退 tcpi_segs_out。
         pub data_segs_out: u32,
         pub unacked: u32,
         pub lost: u32,
         pub state: u8,
     }

     pub trait TcpHealthSource: Send + Sync {
         fn snapshot(&self) -> Option<TcpInfoSnapshot>;
         fn close(&self) {}
     }
     ```
  2. Linux 实现（严格 `#[cfg(target_os = "linux")]`，适配 glibc 与 musl `libc 0.2.190`）：
     - `TcpProbeSlot { fd: std::sync::Mutex<Option<std::os::fd::OwnedFd>> }`；
     - `TcpProbeSlot::from_tcp(stream: &tokio::net::TcpStream) -> Option<Arc<Self>>`：经 `AsFd::as_fd().try_clone_to_owned()`（内核 `F_DUPFD_CLOEXEC`）复制 fd；失败返回 `None`；
     - `snapshot()`：短锁内使用 **`std::mem::MaybeUninit::<libc::tcp_info>::zeroed()`** 零初始化后调 `libc::getsockopt(fd.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_INFO, raw.as_mut_ptr().cast(), &mut len)`，校验 `rc == 0` 且使用 **`core::mem::offset_of!(libc::tcp_info, <field>) + size_of::<T>() <= len as usize`** 判定每个扩展字段是否由当前内核写入（基础必须覆盖至 `tcpi_total_retrans`；`tcpi_data_segs_out` 优先，不足时回退 `tcpi_segs_out`；`tcpi_min_rtt` 按长度可选读）；
     - `close()`：`fd.lock().unwrap_or_else(|e| e.into_inner()).take()` 立即 close 内核 fd。
  3. **捕获时机与 `proxy_url` 跳过**：在 `crates/rh-transport/src/tcp.rs:795-800` `dial_io()` 拿到 `let tcp = dial_tcp(cfg).await?;`（`:799`）之后、进入 `Protocol::{Tcp, Tls, Ws, Wss}` 分支之前：
     - 若 `cfg.proxy_url.is_some()`：不捕获探针（返回 `None`），并由 `rh-client` 启动/建连期输出一次 `tracing::warn!("proxy_url enabled: TCP_INFO health probe disabled (socket terminates at proxy)")`；
     - 否则调用 `try_capture_tcp_probe(&tcp)`（非 Linux 编译为恒返回 `None`）；`connect_stream` / `dial_stream` 消费并忽略（或对单载体 `connect_stream` 丢弃 probe 避免无消费者持有 fd）。
  4. **零 FIN 延迟硬保证**：
     - `YamuxMultiplexer` 持有 `health_probe: Option<Arc<dyn TcpHealthSource>>`；
     - `YamuxMultiplexer::shutdown()`、`shutdown_after_flush()`、`take_drivers()`（`mux.rs:2548-2615`）均立刻调用 `probe.close()`；
     - `send_driver`（`mux.rs:3927-4024`）与 `recv_driver`（`mux.rs:4029-4053`，spawn 于 `mux.rs:2494-2495`）各持有一个 RAII `ProbeCloseOnDrop` 守卫，任一 driver 退出或被 `abort()` 析构 future 时自动调用 `probe.close()`。
- **验收标准**：
  - `#[cfg(target_os = "linux")]` 单测：真实 loopback `TcpStream` 先互发 1 KiB 数据再采样 `TcpProbeSlot`，断言 `state == 1 (TCP_ESTABLISHED)`、`rtt_us > 0`、`data_segs_out > 0`；
  - `#[cfg(target_os = "linux")]` FIN 零延迟单测：构造 `YamuxMultiplexer` 并保留外部 `Arc<dyn TcpHealthSource>` 引用，调 `mux.shutdown()` 后对端在 200ms 内读到 EOF，且 `probe.snapshot()` 返回 `None`；
  - `grep -rn "std::os::fd\|std::os::unix\|TCP_INFO\|tcp_info" crates/ vendor/` 确认 100% 均有 `#[cfg(unix)]` 或 `#[cfg(target_os = "linux")]` 门控。

#### `R1.4` 池级单槽认证拨号器 `SessionCarrierDialer`、证书前移校验与控制宿主锁定
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/tcp.rs:728-775`（`connect_stream_pool` 客户端初始建池传 `redial = None`，消除握手期未认证裸重拨逃逸；公开 `dial_client_mux` 供 `SessionCarrierDialer` 调用）；`crates/rh-transport/src/mux.rs:2652-2815,3375-3410,3555-3605,3760-3920`（重拨配方升格为池级单槽 `PoolInner.redial` + `redial_epoch: AtomicU64` + 成员级 `redial_disabled: AtomicBool`；统一 `desired_active_k` 取代 `redial_target`；新增 `control_host_id: AtomicU64` 与 `activate_runtime_pool()`）；`crates/rh-transport/src/lib.rs:1380-1420`（透传 `Multiplexer` 对应方法）。
  - `rh-client`：`crates/rh-client/src/session.rs:960-1345`（将 `verify_all_carrier_certs` 前移到并发报到循环之前；抽象 `SessionCarrierDialer`；收敛后调用 `mux.activate_runtime_pool(...)`）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. **证书前移校验（堵住 MITM 窃取 `attach_auth` 窗口）**：
     - 在 `crates/rh-client/src/session.rs:1115` 完成 `verify_server_cert` 拿到 `announced_cert` 后、进入 `session.rs:1147` 并发发送附加载体 `HELLO{session_id, attach_auth}` **之前**，立即执行 `verify_all_carrier_certs(expected, &seen_all)?`（`connect_pool` 阶段全部初始载体的 TLS 握手与 `peer_cert_all` 此时均已完成），若任一附加载体证书不匹配则直接中止会话，绝不向被截断载体发送 `attach_auth`。
  2. **消除握手期裸重拨逃逸**：
     - `connect_stream_pool`（`tcp.rs:755-760`）改为向 `Multiplexer::yamux_pool_client(members, None)` 传入 `None`（握手收敛完成前禁止未认证裸重拨；保留 `YamuxMultiplexerPool::new_client(members, redial)` 原签名以 100% 兼容既有 `mux.rs` 单元测试）；
     - 重拨配方改为 **池级单槽** `PoolInner.redial: std::sync::Mutex<Option<PoolRedial>>` + `redial_epoch: AtomicU64`，成员仅保留 `redial_disabled: AtomicBool`（`detach_inner` / `Draining` / `control_host_id` 置 `true`）。`reap_member` 仅在 `!member.redial_disabled` 时读取池级 `redial` 与当前 `epoch` 并 spawn `redial_loop(inner, redial, epoch)`；`redial_loop` 写锁入表前必检 `inner.redial_epoch == epoch`，从结构上杜绝任何旧配方晚落地回潮！
  3. **`SessionCarrierDialer` 行为**：
     - 持有：`base_tcfg: ClientTransportConfig`（`peer_cert_sink = None, peer_cert_sink_all = None`）、`shards: usize`、`client_id`、`session_id`、`attach_auth`、`announced_cert: Option<Vec<u8>>`。
     - 每次 `dial_and_attach()`：
       - 克隆 `base_tcfg`，若 `announced_cert.is_some()`，为本次拨号新建局部 `OnceLock<Vec<u8>>` 挂到 `tcfg.peer_cert_sink`（绝不复用初始握手的 `peer_cert_all`，零内存增长）；
       - 调用 `rh_transport::dial_client_mux(&tcfg, shards)` 建连（自动捕获 Linux `TcpProbeSlot`）；
       - 若 `announced_cert` 为 `Some(expected)`：比对 `peer_cert_sink.get()` 与 `expected` 逐字节一致，缺失或不等立刻 `mux.shutdown()` 返回 `Err`；
       - 打开首流（底层 `YamuxMultiplexer::open_stream`，不经过 `PoolMember::acquire_lease`，故 `streams_served` 天然为 0！），写 `HELLO{session_id, attach_auth}`，2s 超时读 `CARRIER_ATTACH_ACK`：
         - `AckPayload::Ok(_cap)` → 关闭报到流，返回 `Ok(mux)`；
         - `Rejected("POOL_FULL")` / 其他拒绝 / 超时 / EOF → 关闭报到流并调用 `mux.shutdown()`，返回带分类错误（区分 `PoolFull` 与 `Transient`）。
  4. **`activate_runtime_pool(control_member_id, dialer, runtime_policy)` 原子交接**（在 `session.rs:1315` `terminal_convergence` 之后调用）：
     - 在 `members.write()` 内：
       1. 检查 `inner.shutdown`（已关停则解锁 + `shutdown_sweep()` 直接返回）；
       2. 无条件登记 `control_host_id = control_member_id`，并对 `m.id == control_member_id` 显式置 `redial_disabled = true`（**控制载体绝不安装重拨器，也绝不参与轮换/排空/缩容**；当 `final_k == 1` 时池级 `redial` 保持 `None`，严格守住 `mux.rs:3580-3582` 的单载体不变量！）；
       3. 当 `final_k >= 2` 时，将认证 `dialer` 写入 `PoolInner.redial`，递增 `redial_epoch`，并将 `active_prefix` 放开为 `usize::MAX`（避免尾部新加入载体被前缀截断）；
       4. 将 `desired_active_k`（取代原 `redial_target` 的唯一目标原子量）设为 `final_k`，登记 `server_cap` 与 `runtime_policy`，并将 `runtime_activated: AtomicBool` 置为 `true`（作为 `health_watch` 欠额自愈巡检与弹性拓扑调度的总门控，确保既有 `mux.rs:4999` 等直接调用 `new_client(members, Some(redial))` 且 `desired_active_k == usize::MAX` 的单测不受影响）；
       5. 若握手窗口内恰有初始数据载体死亡导致当前 `active_non_draining < desired_active_k` 且 `final_k >= 2`，解锁后立即按认证 `dialer` 触发一次补位；
     - 释放写锁后立即调用 `inner.shutdown_sweep()`。
  5. **`redial_loop` 写锁落地四项复核**（`mux.rs:3813-3920`）：
     - 拨通后取 `members.write()`，依次复核：① `!inner.shutdown`；② `inner.redial_epoch == my_epoch`；③ 非排空活跃数 `active_len < inner.desired_active_k.load(Acquire)`；④ 入表构造新 `PoolMember`（分配随机 TTL/流数上限，挂载 `health_probe`），解锁后调用 `inner.shutdown_sweep()`。任一不满足则解锁并立即 `mux.shutdown()` + `redialing -= 1` + `shutdown_sweep()`。
- **验收标准**：
  - 单测验证：初始握手时附加载体证书被篡改，客户端在发送任何 `HELLO{attach_auth}` 之前即拒绝连接（服务端未收到附加载体 `attach_auth`）；
  - 单测验证：安装认证拨号器前杀死一条载体、同时模拟旧 epoch 慢拨 300ms 晚落地，断言旧拨号被 `epoch` 丢弃且新载体由认证拨号器补齐；
  - 单测验证：`control_host_id` 上 `redial_disabled == true`，且 `final_k == 1` 时 `PoolInner.redial` 为 `None`；
  - 单测验证：`1 Active + 1 Draining` 且 `desired_active_k = 2` 时，补位新载体成功入表且立刻被 `open_stream_for` 调度到。

---

### 组 2：健康评分、避让调度与 Make-Before-Break 平滑轮换（`R2.*`）

#### `R2.1` Linux `TCP_INFO` 1s 健康采样、`health_penalty`（0..=3）确定性转移表与控制黑洞快重连
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/tcp_probe.rs`（纯函数评分内核 `evaluate_carrier_health()`，全平台编译与单测）；`crates/rh-transport/src/mux.rs:3785-3825`（升级 `spawn_health_watch` 为 500ms tick：每拍扫死载体与 Draining 排空，每 2 拍即 1s 执行健康采样与拓扑决策）。
  - `rh-client`：`crates/rh-client/src/session.rs:1430-1470`（`run_loop` 监听 `control_blackhole` 通知触发会话级快速重连）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. 当 `runtime_policy.health_probe == false`（配置关闭或 `proxy_url.is_some()` 或非 Linux 无探针）时，跳过 `TCP_INFO` 采样，所有成员保持 `health_penalty = 0`，自动禁用劣化/紧急轮换、控制黑洞快重连与信号 B 重传扩容。
  2. 当 `health_probe == true` 时，每 1s 对所有非 `dead`、非 `draining` 成员（含 `control_host_id`）调用 `health_probe.snapshot()`（若单个成员的 `health_probe` 为 `None`——例如该连接 `try_clone_to_owned` 失败——则仅该成员跳过采样并保持 `health_penalty = 0`，不影响其余成员）：
     - `pool_min_rtt_us = min(cur.rtt_us)`（仅取 `rtt_us > 0` 的活跃成员）；
     - `delta_retrans = cur.total_retrans.wrapping_sub(prev.total_retrans)`，`delta_segs = cur.data_segs_out.wrapping_sub(prev.data_segs_out)`；
     - `retrans_rate = if delta_segs >= 20 { delta_retrans as f64 / delta_segs as f64 } else { 0.0 }`；
     - **原始等级 `raw_penalty`**（取最高命中档）：
       - **`3`（严重停滞）**：`cur.retransmits >= 3` || `cur.backoff >= 2` || `(cur.state != 0 && cur.state != 1 /* TCP_ESTABLISHED */)`；
       - **`2`（显著劣化）**：`retrans_rate >= 0.05` || `cur.retransmits >= 1` || `(cur.lost >= 4 && delta_retrans >= 4)`；
       - **`1`（轻度波动）**：`retrans_rate >= 0.02` || `(pool_min_rtt_us > 0 && cur.rtt_us > (pool_min_rtt_us * 5 / 2).max(pool_min_rtt_us + 40_000))`；
       - **`0`（健康）**：其余情况。
     - **确定性平滑转移表**（消除歧义，唯一维护 `cur: u8` 与 `cool_streak: u8`）：
       | 条件 | 新 `cur` | 新 `cool_streak` |
       |---|---|---|
       | `raw > cur` | `raw`（立即升档） | `0` |
       | `raw == cur` | `cur` | `0` |
       | `raw == 0 && cur > 0` | 若 `cool_streak + 1 >= 3` 则降为 `0`，否则保持 `cur` | 降档后置 `0`，否则 `+1` |
       | `raw == 1 && cur >= 2` | 若 `cool_streak + 1 >= 2` 则降为 `1`，否则保持 `cur` | 降档后置 `0`，否则 `+1` |
       | `raw == 2 && cur == 3` | 若 `cool_streak + 1 >= 2` 则降为 `2`，否则保持 `3` | 降档后置 `0`，否则 `+1` |
     - 同步写入 `m.health_penalty.store(cur, Ordering::Relaxed)`，并维护连续计数：`degraded_streak`（`cur >= 2`）、`emergency_streak`（`cur >= 3`）、`retrans3_streak`（`retrans_rate >= 0.03`）、`rto_streak`（`cur.retransmits >= 1`）。
  3. **控制宿主黑洞快重连**：若 `m.id == control_host_id` 且 `emergency_streak >= 3`（连续 3s 处于 `penalty == 3`），**绝不将其置 `Draining` 或单独关停**，而是触发电平触发的 `control_blackhole_cancel: CancellationToken`（`cancel()` 幂等且绝不丢唤醒，即使发生在 `activate_runtime_pool` 返回至 `run_loop` 进入 `select!` 之间的极短窗口内也能立即被感知；`run_loop` 收到后记录 `tracing::warn!("control carrier blackhole detected, fast reconnecting")` 并跳出主循环交外层退避重连，避免在控制流黑洞时干等 90s 看门狗 `session.rs:1435`）。
  4. **日志降噪**：仅在 `cur` 跃升至 `>= 2` 或从 `>= 2` 恢复至 `0` 时输出 1 条 `tracing::warn!` / `info!`。
- **验收标准**：
  - 确定性纯函数单测覆盖全部 5 行转移表、`< 20 segs` 抗噪声、`retrans_rate` 2%/3%/5%、相对 RTT 与全池集体涨延迟区分、`tcpi_data_segs_out` 分母不被纯 ACK 稀释；
  - 单测验证：`control_host_id` 连续 3 拍 `penalty == 3` 时触发 `control_blackhole` 通知且该载体未被 drain/shutdown；`health_probe == false` 时不调用探针。

#### `R2.2` 热路径零 syscall 避让调度（`open_stream_inner`）
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs:3167-3270`（`open_stream_inner`）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. 在 `open_stream_inner` 既有 `members.read()` + `pick_lock` 短临界区内实行**三级优先级过滤**（零分配、无 syscall，仅多读 2 个 Relaxed 原子字段）：
     - **Tier 1（首选）**：`!m.mux.is_dead() && !m.is_draining()` 且（`scope.is_some()` 时避开 `control_carrier_id`，注意仅当开启控制隔离时 `control_carrier_id != u64::MAX`）；
     - **Tier 2（退路 A，极端瞬态全数据载体均在 Draining）**：`!m.mux.is_dead()` 且避开 `control_carrier_id`；
     - **Tier 3（退路 B，全部数据载体均死）**：`!m.mux.is_dead()`（含控制载体，保持 `v0.8.16` 兜底语义）。
  2. 在选定 Tier 内，将 `p = m.health_penalty.load(Ordering::Relaxed) as usize` 作为排序键最高位：
     - `scope = Some(sc), pooled = true`：`(p, scope_idle, scope_active, total_active)`；
     - `scope = Some(sc), pooled = false`：`(p, scope_active, scope_idle, total_active)`；
     - `scope = None`：`(p, total_active, 0, 0)`；
     - 保留 `start = rr % tier_count` 平局轮转，早停条件为 `load == (0, 0, 0, 0)`。
- **验收标准**：
  - 单测验证：3 条载体中载体 #2 `penalty = 2` 时，连续开 20 条业务/预热流 0 条落到 #2；载体 #2 `draining = true` 时 0 条落到 #2；全部非控制载体均 `draining` 时仍能回落不报错；
  - 既有 `isolate_control_carrier_skips_control_and_falls_back_when_data_carriers_die`（`mux.rs:7820`）全绿。

#### `R2.3` 确定性拓扑调度、Make-Before-Break 平滑轮换、Case B 欠额自愈与防风暴守卫
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs`（`PoolMember` 生命周期字段、`PoolInner` 单一 `topology_inflight` RAII 守卫、`health_watch` 1s 拍确定性调度链、`try_rotate_member` 异步 spawn 任务与欠额自愈巡检）。
  - `rh-client`：`crates/rh-client/src/session.rs`（注入 `RuntimePoolPolicy`）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. **`health_watch` 1s 拍确定性执行顺序（单拍至多 spawn 1 个异步拓扑动作，绝不在 `health_watch` 内联 await 拨号！）**：
     1. 清理死亡成员（`reap_member`）与排空到期回收（`R2.4`）；
     2. 健康采样（`R2.1`）与控制宿主黑洞快重连检测；
     3. **欠额自愈巡检**（堵住 Case B `POOL_FULL` 丢载体死锁）：仅当 `runtime_activated.load(Acquire)` 且 `!shutdown && has_redialer && desired_active_k >= 2 && active_non_draining + redialing + usize::from(topology_inflight.load(Acquire)) < desired_active_k` 且距上次巡检补位满足冷却（正常立即触发；若 `redial_loop` 连续 16 次耗尽退避则冷却 `60s`），自动 spawn `redial_loop` 补齐缺失载体；
     4. **扩容判定**（`R3.2`：`elastic && active_k < max_k && live_total_members < server_cap`）；
     5. **轮换判定**（优先级 `Emergency > Degraded > Routine`）；
     6. **缩容判定**（`R3.2`：`elastic && active_k > min_k`）。
  2. **控制宿主绝对豁免**：所有轮换、排空、缩容候选集均严格按 `m.id != control_host_id` 过滤——**即使 LAN `K=2` 或显式 `mux_pool_size=2` 未开启控制隔离（`control_carrier_id == u64::MAX`），承载控制流的宿主载体也绝不被轮换、排空或强杀**！
  3. **三类轮换触发条件**（对象为非 `control_host_id`、非 `draining`、非 `dead` 的活跃数据载体）：
     - **Emergency**（需 `health_probe == true`）：`emergency_streak >= 2`（当池内仅剩 1 条数据载体 `|D| == 1` 时提高到 `emergency_streak >= 5` 且要求 `ctrl_penalty < 2`，区分本地断网与单条数据 TCP 黑洞）；
     - **Degraded**（需 `health_probe == true`）：`degraded_streak >= 5`（当 `|D| == 1` 时仅在 `live_total_members < server_cap` 允许试探 Make-Before-Break，优先已由第 4 步扩容先行拉出第 2 条数据载体）；
     - **Routine**（仅 `is_wan && rotate_enabled && active_data_count >= 1`）：
       - **空闲克制**：必须满足 `m.streams_served() > 0`（仅统计真实业务流）；
       - 满足 `m.max_lifetime.is_some_and(|ttl| m.created_at.elapsed() >= ttl)`（`max_lifetime: Option<Duration>`，当配置双 0 时为 `None` 绝不误触发）**或** `(m.max_reuse_streams > 0 && m.streams_served() >= m.max_reuse_streams)`。
  4. **防误杀与防风暴硬护栏**：
     - **全池同步抖动保护**：当 `|D| >= 2` 且全部 `m ∈ D` 均 `penalty >= 2` 时，禁止触发 `Degraded` / `Emergency` 轮换；
     - **单一拓扑并发锁**：池级 `topology_inflight: AtomicBool` 配合 **RAII `TopologyInflightGuard`**（`Drop` 必复位），保证轮换与扩容严格互斥且永不泄漏；
     - **冷却期**：常规/劣化轮换成功后冷却 `15s`；Emergency 成功后冷却 `5s`；拨号失败退避 `30s`；冷却时间戳由后台任务经原子毫秒偏移写入；
     - **Draining 上限**：`draining_count < MAX_DRAINING`（默认 `2`）。
  5. **`server_cap` 满额双路径处理**（`live_total_members = ms.iter().filter(|m| !m.mux.is_dead()).count()`，因第 1 步已先 reap 死成员）：
     - **Case A（标准 Make-Before-Break，`live_total_members < server_cap`）**：
       1. `tokio::spawn` 异步执行 `dialer.dial_and_attach()`（持 `TopologyInflightGuard`）；
       2. 成功后取 `members.write()`，执行**四项落地复核**：① `!inner.shutdown`；② `draining_count < MAX_DRAINING`；③ 查找 `target_id`：
          - 若 `target` 仍在表且 `!dead && !draining`：推入新载体（`Active`），将 `target` 置 `draining = true`、`draining_since = now`、`draining_reason = reason`、`redial_disabled = true`；
          - 若 `target` 在拨号期间已死被摘除或已 draining：改为检查 `active_non_draining < desired_active_k`，满足则作为欠额补位直接入表，否则解锁并立即 `new_mux.shutdown()` 丢弃（绝不造出 `K+1` 超额！）；
       3. 解锁后通知 `changed` 并调用 `inner.shutdown_sweep()`。
     - **Case B（服务端名额已满，`live_total_members >= server_cap`，如 `max_carriers = 2`）**：
       - `Routine`：仅当目标载体 `active_forwarding == 0` 时，在 `members.write()` 内复查 `active_forwarding == 0` → 置 `redial_disabled = true` → 从 `ms` 摘除 → 解锁后 `target.mux.shutdown()` + `shutdown_sweep()` → **直接交由 `redial_loop`（200ms → 5s 退避重试）补入新载体**（天然跨过服务端 TCP FIN 摘除延迟与瞬态 `POOL_FULL`，绝不丢失唯一数据载体！）；若 `active_forwarding > 0` 则跳过等待空闲；
       - `Degraded / Emergency`：依靠 `R2.2` `health_penalty` 避让新流，一旦 `active_forwarding == 0`（或 `Emergency` 持续满额超时 30s 且复查仍 `penalty >= 3`）执行先摘除关停再交 `redial_loop` 补位。
- **验收标准**：
  - 单测验证（LAN `K=2` 未隔离）：对 `control_host_id` 注入 `penalty=3`，断言 **0 次 drain、0 次单独 shutdown**，且连续 3 拍后触发 `control_blackhole` 快重连；
  - 单测验证：Case A Make-Before-Break 期间旧载体存量流不断、新流 100% 落新载体；若拨号期间目标已死并已被补位，晚到的轮换载体在写锁复核处被 `shutdown()` 丢弃（不超额）；
  - 单测验证：Case B `server_cap = 2` 下首轮拨号模拟服务端延迟返回 `POOL_FULL`，断言经 `redial_loop` 退避重试最终恢复 `active_k == 2`（绝不永久丢失唯一数据载体）；
  - 单测验证：全部数据载体同时 `penalty=2` 时 0 次轮换；`streams_served == 0`（即使已走真实报到流）超 TTL 0 次轮换；`rotate_min_secs = rotate_max_secs = 0`（`max_lifetime = None`）0 次定时轮换。

#### `R2.4` `Draining` 载体先空闲流关闭冲刷再无损排空与 Emergency 恢复复查
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs`（`PoolMember.drain_idle_cancel: Option<CancellationToken>`——仅当运行期启用了轮换或弹性扩缩容策略时构造并挂载至 `RhMuxStream`，LAN `K=2` 关闭轮换与弹性时保持 `None`，维持 4096 并发零额外锁开销；`health_watch` 500ms 排空扫描）；`crates/rh-transport/src/lib.rs`（新增 `pub fn mux_stream_drain_token(io: &BoxedIo) -> Option<CancellationToken>`）。
  - `rh-client`：`crates/rh-client/src/session.rs:2168-2180`（`open_data_channel` 在进入 `tokio::select!` 前先经 `rh_transport::mux_stream_drain_token(&stream)` 克隆出独立的 `Option<CancellationToken>`，避免与 `frame::read_frame(&mut stream, &mut buf)` 的 `&mut stream` 借用冲突；`Some(tok)` 时执行 `tokio::select! { biased; r = frame::read_frame(&mut stream, &mut buf) => r?, _ = tok.cancelled() => { let _ = stream.shutdown().await; return Ok(()); } }`）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. `health_watch` 每 500ms 扫描所有 `m.is_draining()` 成员：
     - 若 `m.mux.is_dead()`：直接 `reap_member` 摘除（因 `redial_disabled == true`，不误补位）；
     - 若 `m.active_forwarding() == 0 && draining_elapsed >= DRAIN_SETTLE_GRACE (2s)`：
       - **两段式空闲流优雅冲刷**（进一步闭合服务端 `TcpPool` ½RTT 竞态窗口）：
         - 若 `m.idle_pooled() > 0` 且尚未触发过 `drain_idle_cancel`（且 `drain_idle_cancel` 为 `Some`）：先调用 `tok.cancel()`（仅唤醒该旧载体上仍在等待 `START_FORWARD` 的预热流，促使其显式 `stream.shutdown().await` 发 yamux `FIN` 或 drop 发 `RST`——两者均令服务端 `Stream::is_open()` 即时转为 `false`，**完全不触碰任何活跃转发流**），记录 `idle_fin_sent_at = Some(now)` 并继续保持载体存活完整 `IDLE_FIN_FLUSH_GRACE = 500ms` 让关闭帧写穿并抵达服务端；
         - 放行关闭条件：若从未需要发空闲流取消（进入 2s 宽限后 `m.idle_pooled() == 0` 且 `idle_fin_sent_at.is_none()`）则直接放行；若已触发过取消（`idle_fin_sent_at = Some(t)`）则**必须等待 `t.elapsed() >= IDLE_FIN_FLUSH_GRACE (500ms)` 才放行**（不因 `idle_pooled() == 0` 提前短路绕过 500ms 冲刷宽限）；
         - 放行后获取 `members.write()`，**在写锁内复查 `m.active_forwarding() == 0`**（将与 `open_stream_inner` Tier 2 / `activate()` 之间的竞态收窄至同步无 await 临界区）：若仍为 0，则先从 `ms` 中 `retain` 摘除 `m`，释放写锁后调用 `m.mux.shutdown()` 与 `inner.shutdown_sweep()`，记录 `tracing::info!(member_id, drain_ms, forced = false, "carrier drained and closed")`；若写锁内发现 `active_forwarding > 0`，放弃本次关闭继续等待。
     - 若 `m.active_forwarding() > 0`：
       - `Routine` / `ScaleDown` / `Degraded`：**绝不强杀存量长连接**，安静等待存量转发流自然结束；
       - `Emergency`：达到 `EMERGENCY_DRAIN_CAP = 60s` 时，**先复查当前健康状态**：直接对 `health_probe` 采一次新鲜快照（因第 2 步不采样 Draining 成员），若快照显示已恢复（`!is_snapshot_emergency(&snap) && snap.retransmits == 0`；无探针时回退检查 `health_penalty < 3`），则将 `health_penalty` 清零并降级为 `Routine` 语义（不强杀已恢复的长连接）；仅当仍处黑洞时，写锁摘除并强制 `m.mux.shutdown()` + `inner.shutdown_sweep()`，记 `forced = true`。
- **验收标准**：
  - 单测验证：Draining 载体仅剩 `idle_pooled == 2, active_forwarding == 0` 时，2s 后触发 `drain_idle_cancel`（服务端对应流 `!stream.is_open()`），并完整等待 500ms 冲刷宽限后在写锁复查通过即关闭摘除；
  - 单测验证：LAN 关闭轮换与弹性时 `mux_stream_drain_token(&stream)` 返回 `None`（热路径零 token 开销）；
  - 单测验证：Draining 载体在关闭瞬间若被激活 1 条活跃流（`active_forwarding == 1`），写锁复查拦截取消关闭，流不被斩断；
  - 单测验证：`Emergency` 排空载体在 60s 到点前恢复为 `penalty == 0` 时不强杀，仍 `penalty == 3` 时强杀回收。

---

### 组 3：WAN 弹性扩缩容、配置与运维文档（`R3.*`）

#### `R3.1` WAN `K_init = 2`（1 控制 + 1 数据隔离）定容策略（严守 `shard_workers_for_k` 不变量）
> **v0.9.1 方案 2 修订**：默认起步由 `2` 调整为 ≥2 核 `K_init = 3`（1 控制 + 2 数据，1 核维持 `2`，且 `min_carriers = None` 时受显式 `max_carriers` 钳制），详见 [`wan-elastic-threshold-tuning-plan.md`](wan-elastic-threshold-tuning-plan.md) `R1.1`。
- **端到端落点**：
  - `rh-client`：`crates/rh-client/src/session.rs:507-620,980-1015,1295-1345`（`PoolSizingPlan`、`resolve_auto_plan`、`connect_and_run_inner` 控制隔离门控与日志）。
  - `rh-transport`：无需修改 `shard_workers_for_k`（`mux.rs:2183-2225` 保持 round-74 不变量不变：`K > 1` 时每载体恒为 `auto_shard_workers(None).clamp(2, 4)`，不随 `K` 缩减）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. 将 `resolve_auto_k` 演进为结构化 `PoolSizingPlan { initial_k, min_k, max_k, hardware_cap, is_wan, elastic }`：
     - **非 TCP 系或 `!multiplex`**：`initial_k = min_k = max_k = 1, is_wan = false, elastic = false`；
     - **显式 `mux_pool_size = Some(n)`**：固定 `K = n.clamp(1, 8)`，`initial_k = min_k = max_k = K, is_wan = false, elastic = false`（严守 `session.rs:568` 显式配置不探测 RTT 红线；关闭弹性扩缩与 WAN 定时轮换，当 `final_k >= 2` 且 `health_probe = true` 时仍享有劣化避让与自愈轮换）；
     - **自动模式 + LAN（`rtt_k < 4`，即 `RTT < 15ms`）**：`K = rtt_k.max(proto_baseline).min(lan_cap).clamp(1, 8)`，`initial_k = min_k = max_k = K, is_wan = false, elastic = false`（≥3 核机器恒为 `K=2`，10GbE 零回退，且 `tests/e2e.sh:1585` 全绿）；
     - **自动模式 + WAN（`rtt_k >= 4`，即 `RTT >= 15ms`）**：
       - `effective_cap = wan_cap.max(lan_cap)`（1 核=2，2+ 核≥4）；
       - `auto_max = 4usize.min(effective_cap).clamp(1, 8)`；
       - 若 `cfg.carrier_pool.elastic` 为 `true`：
         - `min_k = cfg.carrier_pool.min_carriers.unwrap_or(2.min(effective_cap))`（已由 `cfg.validate()` 保证显式值在 `2..=8`）；
         - `max_k = cfg.carrier_pool.max_carriers.unwrap_or(auto_max.max(min_k)).max(min_k)`；
         - `initial_k = min_k`（默认 **`2`**，即 1 控制 + 1 数据）；
         - `elastic = max_k > min_k`；
       - 若 `cfg.carrier_pool.elastic` 为 `false`：退回静态 WAN 行为 `initial_k = min_k = max_k = auto_max`（一键回退对比）。
  2. **服务端收敛后的二次约束**：
     - `final_k = plan_convergence(plan.initial_k, &server_caps)`；
     - `effective_min_k = plan.min_k.min(server_cap).max(1)`；
     - `effective_max_k = plan.max_k.min(server_cap).max(effective_min_k)`；
     - `effective_elastic = plan.elastic && effective_max_k > effective_min_k`；
     - **控制载体隔离条件更新**（`session.rs:1322`）：
       - `control_isolated = final_k >= 3 || (plan.is_wan && final_k >= 2)`——**WAN 从 `K=2`（1 控制 + 1 数据）起立即隔离控制载体**，LAN `K=2` 与显式 `mux_pool_size=2` 仍不隔离（保 10GbE 双载体聚合吞吐）。
  3. **`pool sizing` 日志兼容**（`session.rs:1329-1342`）：保留原有全部字段名与顺序（`protocol`, `protocol_baseline`, `hardware_cap`, `server_cap`, `initial_k`, `final_k`, `shard_workers`, `pooled`, `control_isolated`），追加 `is_wan`, `min_k`, `max_k`, `elastic`。
- **验收标准**：
  - 更新并扩展 `crates/rh-client/src/session.rs:2418` 单测矩阵：覆盖 LAN 1/2/8 核、WAN 1/2/8 核、`elastic=true/false`、`server_cap=1/2/3/8`、显式 `mux_pool_size=3`，断言 `initial_k`/`min_k`/`max_k`/`is_wan`/`control_isolated` 全部精确符合矩阵；
  - `tests/e2e.sh` 与 `tests/e2e-transports.sh` 的 `pool sizing` 断言零回归。

#### `R3.2` WAN 按需弹性扩缩容状态机（并发 + 弱网重传/RTO 双驱动扩容 + 5min 迟滞缩容）
> **v0.9.1 方案 2 修订**：信号 A 并发扩容门槛由 `d * 8` 下调至 `d * 2`，成功冷却由 `10s` 调整为 `4s`（失败退避维持 `30s`），缩容门槛由 `(d - 1) * 2` 收紧至 `d - 1` 严格迟滞死区，详见 [`wan-elastic-threshold-tuning-plan.md`](wan-elastic-threshold-tuning-plan.md) `R1.2`/`R1.3`。
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs`（`ElasticPolicy`、`health_watch` 1s 拍扩缩判定、`try_scale_up` 异步 spawn 任务、`try_scale_down`）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. 仅在 `elastic_enabled == true` 且 `!shutdown` 且 `topology_inflight == false` 时评估；活跃数据载体集合 `D` 排除 `control_host_id`、`draining` 与 `dead` 成员（`d = |D|`, `active_k = 1(ctrl) + d`）。
  2. **扩容触发（Scale-Up：`active_k < max_k` 且 `live_total_members < server_cap` 且距上次扩容 ≥ `10s`）**：
     - **信号 A（并发流驱动）**：`d >= 1 && total_active_forwarding >= d * 8` 连续满足 **2 个 1s 周期（2s）**；
     - **信号 B（弱网重传/RTO 驱动，仅 `health_probe == true`）**：存在任意 `m ∈ D` 满足 `m.active_forwarding() >= 1` 且（`retrans3_streak >= 5`（重传 ≥ 3% 持续 5s）**或** `rto_streak >= 2`（`retransmits >= 1` 持续 2s））；
     - **动作**：持 `TopologyInflightGuard` **`tokio::spawn`** 异步调用 `dialer.dial_and_attach()`（绝不阻塞 `health_watch`！）；成功后取 `members.write()` 复核 `!inner.shutdown` 与 `active_non_draining < max_k`，入表（`Active`）并同步将唯一目标 `desired_active_k` 置为 `active_non_draining`（+1），解锁后通知 `changed` 并调 `inner.shutdown_sweep()`，记 `tracing::info!(from_k, to_k, reason, "carrier scaled up")`；不满足或失败则 `new_mux.shutdown()` + 退避 `30s`。
  3. **缩容触发（Scale-Down：`active_k > min_k` 且 `d > 1` 且距上次扩/缩 ≥ `60s` 且 `draining_count < MAX_DRAINING`）**：
     - **条件**：所有 `m ∈ D` 均健康（`health_penalty == 0`）**且** `total_active_forwarding <= (d - 1) * 2`（每剩余数据载体 ≤ 2 条流），连续满足 **`SCALE_DOWN_IDLE_WINDOW = 300s`（5 分钟）**；任意 1 秒不满足即清零计时器；
     - **动作**：在 `members.write()` 内复核 `!inner.shutdown`、`active_non_draining > min_k`、`draining_count < MAX_DRAINING`，从 `D` 中选 `active_forwarding` 最小（平局取最旧 `created_at`）的 1 条非控制数据载体，置 `draining = true`（原因 `ScaleDown`）、`redial_disabled = true`，将 `desired_active_k` 减 1，解锁后调 `inner.shutdown_sweep()`，交由 `R2.4` 自然排空关闭，记 `tracing::info!(from_k, to_k, member_id, "carrier scaled down")`。
  4. **单次单步原则**：每次扩/缩只变动 1 条载体。
- **验收标准**：
  - 单测验证（可注入缩放时间常数）：`d=1` 时 7 流不扩、8 流持续 2 拍扩至 `active_k=3`、16 流持续 2 拍扩至 `active_k=4`、达 `max_k` 停止；
  - 单测验证：仅 **1 条** 活跃流 + `3% 重传` 持续 5 拍 → 扩容；`retransmits=1` 持续 2 拍 → 扩容；`2% 重传` 不扩容；`health_probe=false` 时信号 B 不触发；
  - 单测验证：并发归零全健康持续空闲窗口 → 逐次缩回 `min_k=2`，永不缩掉 `control_host_id` 或最后 1 条数据载体；扩容到 `K=3` 后杀死 1 条载体，`redial_loop` 因读取同一 `desired_active_k = 3` 成功补回 `K=3` 而非误丢弃。

#### `R3.3` 可选配置项 `[carrier_pool]`、`RH_CARRIER_*` 环境变量与启动全路径校验（杜绝假开关）
- **端到端落点**：
  - `rh-client`：`crates/rh-client/src/config.rs:21-100,245-315`（`ClientConfig.carrier_pool: CarrierPoolConfig`、`apply_env()`、`ClientConfig::validate()`）；`crates/rh-client/src/main.rs:206`（在 `cfg.validate_server_addr()?` 后统一调用 `cfg.validate()?`，确保配置文件、纯环境变量、CLI 覆盖全部受检）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **精确行为契约**：
  1. `CarrierPoolConfig`（`#[derive(Clone, Debug, Deserialize)] #[serde(deny_unknown_fields, default)]`）：
     - `health_probe: bool`（默认 `true`）
     - `rotate_enabled: bool`（默认 `true`）
     - `rotate_min_secs: u64`（默认 `1800`）
     - `rotate_max_secs: u64`（默认 `3600`）
     - `rotate_min_streams: u64`（默认 `8000`）
     - `rotate_max_streams: u64`（默认 `12000`）
     - `elastic: bool`（默认 `true`）
     - `min_carriers: Option<usize>`（默认 `None` → 自动 WAN `2`）
     - `max_carriers: Option<usize>`（默认 `None` → 自动 WAN `min(4, effective_cap)`）
  2. **严格启动校验（`ClientConfig::validate(&self)`，在 `main.rs:206` 执行）**：
     - 时长区间：`(0, 0)` 合法（表示禁用时长轮换，`max_lifetime = None`）；单边为 0 或 `rotate_min_secs > rotate_max_secs` → 启动报错；
     - 流数区间：`(0, 0)` 合法（禁用流数轮换）；单边为 0 或 `rotate_min_streams > rotate_max_streams` → 启动报错；
     - 载体上下界：`min_carriers` 若为 `Some(v)` 必须在 **`2..=8`**（`0`/`1`/`>8` 立即报错并提示“固定单载体请设 `mux_pool_size = 1`”）；`max_carriers` 若为 `Some(v)` 必须在 **`2..=8`**；两者均 `Some` 且 `min > max` → 报错；
     - 冲突提示（防静默假开关）：① 当 `mux_pool_size.is_some()` 且（`carrier_pool.min_carriers.is_some()` || `carrier_pool.max_carriers.is_some()`）时，启动期打印 `tracing::warn!` 明确告知 `mux_pool_size` 固定载体数、跳过 RTT 探测并禁用弹性扩缩与 WAN 定时轮换；② 在 `session.rs` 探测为 LAN（`!is_wan`）且用户显式配置了 `carrier_pool.min_carriers`/`max_carriers` 时，同样打印一条 `tracing::warn!` 明确告知 LAN 模式下不启用弹性上下界。
  3. **环境变量优先级**：`RH_CARRIER_HEALTH_PROBE`、`RH_CARRIER_ROTATE`、`RH_CARRIER_ELASTIC`（复用 `parse_env_bool`）严格遵循 `apply_env()` 既有的 **“环境变量覆盖配置文件”** 语义（仅 `RH_MUX_POOL_SIZE` 保持历史“文件优先”不变）。
  4. **历史兼容**：无 `[carrier_pool]` 的旧版 `client.toml` 自动加载全部最优默认值；`ClientConfig::Debug`（`config.rs:73`）补打印 `carrier_pool`。
- **验收标准**：
  - 单测验证：旧版无 `[carrier_pool]` TOML 正常解析；非法值（`min_carriers = 0/1/9`、`rotate_min_secs = 0, rotate_max_secs = 10`、`rotate_min_secs > rotate_max_secs`、非法 `RH_CARRIER_ELASTIC=abc`）全部经 `validate()`/`apply_env()` 快速报错；
  - 单测验证：`RH_CARRIER_*` 覆盖文件配置并真实传递至 `RuntimePoolPolicy`（非假开关）。

#### `R3.4` 运维文档、示例配置同步与环回缩放时间端到端集成测试
- **端到端落点**：
  - `deploy/client.example.toml`（同步修正第 18 行陈旧的“显式 `mux_pool_size` 受硬件上限钳制”注释，更新 WAN 弹性 `2..4` 与控制隔离说明，补充 `[carrier_pool]` 示例段与回滚须知）；
  - `docs/multicarrier-autosizing.md`（同步最新 WAN 弹性自愈机制、明确 1 核 WAN 客户端 `final_k=2` 即隔离控制载体的行为变化、引用本 Plan）；
  - `docs/not-supported.md`（补记 `proxy_url` 下不采集 `TCP_INFO` 与单向 `TCP_INFO` 观测限制）；
  - `crates/rh-client/tests/` 或 `crates/rh-server` 集成测试（新增 `#[cfg(test)]` 缩放时间环回集成测试，真实拉起 `rh-server + rh-client` 跑通完整“Make-Before-Break 轮换 → 空闲流 yamux FIN → 排空关载体 → `TcpPool` 死流过滤 → 并发请求零失败”闭环）。
  - DB / Server / API / UI / CLI / i18n：`N/A`。
- **验收标准**：
  - 单测验证：`deploy/client.example.toml` 取消注释 `[carrier_pool]` 示例段后可通过 `ClientConfig::load` 与 `validate()`；
  - 环回集成测试（`50ms` tick / `200ms` TTL）在持续 HTTP/TCP 短连接流量下完成 ≥ 2 次真实 Make-Before-Break 轮换，期间并发请求 0 失败、旧载体 0 泄漏。

---

## 四、高内聚施工里程碑（共 3 个 Milestone）

### Milestone 1（M1）：传输层与服务端无损安全底座
- **覆盖需求**：`R1.1`, `R1.2`, `R1.3`, `R1.4`
- **涉及文件**：
  - `vendor/yamux/src/connection/stream.rs`（仅新增 `Stream::is_open`）
  - `crates/rh-transport/src/tcp_probe.rs`（新建）
  - `crates/rh-transport/src/lib.rs`, `mux.rs`, `tcp.rs`
  - `crates/rh-server/src/control.rs`, `state.rs`, `data.rs`, `vhost.rs`
  - `crates/rh-client/src/session.rs`
- **交付定义**：完成双租约计数（先加后减 + 业务 scope 精确计 `streams_served` + `steal_halves` 激活断言）、服务端流级+载体级 `TcpPool` 弹出/入池双过滤 + `forward_tasks` 回收 + 全 5 处转发入口共享限时重试（含 TCPMux passthrough 200 顺序修正）与专用指标、全直连 TCP 系 Linux `TcpProbeSlot`（`MaybeUninit::zeroed()` + `offset_of!` + `tcpi_data_segs_out` + 零 FIN 泄漏 + `proxy_url` 跳过），以及证书前移校验 + 池级单槽 `SessionCarrierDialer` + `control_host_id` 锁定。
- **聚焦验证命令**：
  ```bash
  cargo test -p rh-transport -p rh-server -p rh-client
  grep -rn "std::os::fd\|std::os::unix\|TCP_INFO\|tcp_info" --include="*.rs" crates/ vendor/
  ```

### Milestone 2（M2）：健康评分、热路径避让与 Make-Before-Break 平滑轮换
- **覆盖需求**：`R2.1`, `R2.2`, `R2.3`, `R2.4`
- **涉及文件**：
  - `crates/rh-transport/src/tcp_probe.rs`, `mux.rs`
  - `crates/rh-client/src/session.rs`
- **交付定义**：完成 1s 后台 `TCP_INFO` 确定性健康评分状态机 + 控制宿主黑洞 3s 快重连、`open_stream_inner` 零 syscall 三级过滤避让调度、`health_watch` 确定性优先级与单一 `topology_inflight` RAII 守卫、Make-Before-Break（Case A 四项写锁复核 + `shutdown_sweep()`）与 Case B 满额经 `redial_loop` 欠额自愈、Draining 先发 `idle_pooled` yamux FIN 冲刷再写锁复查关闭与 Emergency 60s 恢复复查，配全套确定性单测。
- **聚焦验证命令**：
  ```bash
  cargo test -p rh-transport -p rh-client
  cargo clippy --workspace --all-targets -- -D warnings
  ```

### Milestone 3（M3）：WAN 弹性扩缩容、配置全路径校验、文档与全量门禁
- **覆盖需求**：`R3.1`, `R3.2`, `R3.3`, `R3.4`
- **涉及文件**：
  - `crates/rh-transport/src/mux.rs`
  - `crates/rh-client/src/config.rs`, `main.rs`, `session.rs`
  - `deploy/client.example.toml`, `docs/multicarrier-autosizing.md`, `docs/not-supported.md`
- **交付定义**：完成 WAN `K_init=2`（1 控制 + 1 数据隔离，不动 `shard_workers_for_k`）起步、并发（`≥8 流/载体 2s`）与弱网（`≥3% 重传 5s / RTO 2s`）双驱动异步扩容至 `K_max=4`、5min 健康空闲迟滞缩回 `K_min=2`、`[carrier_pool]` 与 `RH_CARRIER_*` 全路径校验、环回缩放时间真实 `rh-client ↔ rh-server` 轮换闭环集成测试、示例配置与文档同步，并全绿通过本地质量门与 E2E。
- **聚焦验证命令**：
  ```bash
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets -- -D warnings
  ulimit -n 10240 && cargo test --workspace
  cargo build --release -p rh-server -p rh-client && bash tests/e2e.sh
  ```

---

## 五、施工后实网与性能验证计划（非本阶段执行）
> **v0.9.1 方案 2 实测基准与门控**：基于 `v0.9.0` 三机 WAN 30ms 实测发现的 4 流冷启动吞吐回退，`v0.9.1` 方案 2 的完整 WAN 30ms + LAN 10GbE 基准门控定义于 [`wan-elastic-threshold-tuning-plan.md`](wan-elastic-threshold-tuning-plan.md) §五。

1. **CI 全平台验证**：推送 `main` 后确认 `test + clippy (linux)`、`编译检查 (windows)`、`cli (go)` 全绿。
2. **Linux `tc netem` 弱网验证**：
   - 对单条数据载体注入 5% 丢包 / 单流黑洞，验证 2–5s 内信号 B 自动扩容分流、劣化载体平滑 Make-Before-Break 替换，存量长连接零断开、新连接延迟恢复基线；
   - 对 WAN 场景执行 A/B 对比（`RH_CARRIER_ELASTIC=1` 起步 `K=2` vs `RH_CARRIER_ELASTIC=0` 静态 `K=4`，覆盖 1–7 流 + 1–2.9% 丢包与高并发 16 流），量化验证弹性池收益与边界。
3. **三机 10GbE 零回退基准**：按 `docs/testing-guide.md` 跑 `benchmark/peer.sh`（LAN `tcp`/`tls`），验证吞吐与 CPU/RSS 与 `v0.8.16` 持平（±3% 内）。
