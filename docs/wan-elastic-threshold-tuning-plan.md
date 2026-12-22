# WAN 弹性多载体池方案 2 优化工程方案（Plan · `v0.9.1`）

> **状态**：方案 2 定稿（阶段一双异构模型独立审签全量 `PASS`；作为施工与终审唯一真相源）  
> **基线提交**：`main @ eaa7a3d`（`v0.9.0`）  
> **前置真相源**：[`docs/elastic-carrier-pool-plan.md`](elastic-carrier-pool-plan.md)（`v0.9.0` 弹性自愈多载体池基线方案）  
> **方案决策**：用户拍板采用 **方案 2（WAN ≥2 核默认 `K_init = 3`：1 控制 + 2 数据，叠加 `d * 2` 并发扩容 / `4s` 成功冷却 / `d - 1` 严格迟滞缩容死区）**，并要求**发版前强制执行三机基准测试**；若方案 2 基准不理想或存在性能回退，立即回退阶段一改做 **方案 1**（仅保留 `K_init = 2` 起步 + 同样 `d * 2` / `4s` / `d - 1` 扩缩门槛与迟滞死区），确保最终交付物零性能回退。

---

## 一、目标、非目标与硬性约束

### 1.1 目标
1. **消除冷启动首轮与中低并发（2–7 流）WAN 吞吐回退，并让热路径避让开局即生效**：
   - 将 WAN 自动弹性模式下 `≥ 2` 核客户端的默认起步载体数 `min_k`（`initial_k`）从 `2`（1 控 + 1 数）提升至 **`3`（1 控 + 2 数）**，1 核小 VPS（`wan_cap = 2`）继续维持 `2`（1 控 + 1 数）不膨胀；
   - 开局即拥有 2 条独立数据载体：
     - **冷启动首轮 4 条持久长流**立刻 `2/2` 分散到 2 条数据载体（从 `v0.9.0` 现场三机实测的 ~770 Mbps 跃升至 ~1400–1600+ Mbps，2s 后扩至 `K = 4`），热池/持续建连 4 流与 16 流跑满 3 条数据载体（~2000 Mbps，追平 `v0.8.15`）；
     - **热路径 `TCP_INFO` 劣化避让**（前置方案 [`elastic-carrier-pool-plan.md`](elastic-carrier-pool-plan.md) 的 `R2.2`，`mux.rs:3831`）从建连第 1 秒即真实可用——开局 1 条数据载体突发丢包时，新连接 `0ms` 立即避让到另一条健康数据载体，不再干等 3–5 秒拨新载体；
   - 保留用户显式下探能力：在 `[carrier_pool]` 设置 `min_carriers = 2` 仍可一键切回 `K_init = 2`（面向海量空闲节点极致省连接场景）。
2. **加速突发扩容至 `K = 4` 并消除中低并发永不扩容死锁**：
   - 信号 A 并发扩容门槛从 `d * 8` 下调至 **`d * 2`**（持续 `2s`）：
     - 在 `v0.9.0` 下，4 流在 `K = 2`（$d = 1$）因 `4 < 8` **永不扩容**，16 流从 `K = 2 → 3 → 4` 需 `~13–14s`；
     - 在方案 2 默认 `K_init = 3`（$d = 2$）下，4 流与 16 流均只需 **`2s` 一步直接扩满 `K = 4`**（完全不经冷却等待）；
     - 在显式 `min_carriers = 2`（$d = 1$）下，`2` 流 `2s` 扩 `K = 3`，`4` 流经 `4s` 冷却在 `~7s` 扩满 `K = 4`（仍快于 `v0.9.0` 的 `~13–14s`）；
   - 扩容成功冷却 `scale_up_cooldown` 从 `10s` 缩短至 **`4s`**（严格大于 `3 × 1s` 的第 2→5 拍 Degraded 轮换窗口，留出约 `1s` 调度漂移安全裕量，且默认 `K = 3 → 4` 零额外延迟；失败/丢弃退避 `dial_fail_backoff = 30s` 严格不变）。
3. **数学级消除扩缩周期震荡**：
   - 缩容门槛从 `(d - 1) * 2` 同步收紧至 **`d - 1`**，确保全范围 `min_k..=max_k ⊆ 2..=8` 恒满足严格死区 $\text{down}(d + 1) = d < 2d = \text{up}(d)$，零震荡且按鸽巢原理缩容受害者必为 `0` 流空闲载体。
4. **发版前强制三机零回退基准门控**：
   - 发版前必须在三机实测 **WAN 30ms 干净/弱网/单载体真数据丢包** + **清理 `tc` 后的完整 LAN 10GbE `peer.sh`** 对比官方 Release `v0.8.15` 与 `v0.9.0`；若未达 §五 量化门槛则回退阶段一改做方案 1，绝不带性能回退发版。

### 1.2 非目标与已知边界
1. **不改动 LAN 行为与热路径代码**：LAN（`RTT < 15ms`）保持静态 `K = 2`（1–2 核或单 RX 队列为 `K = 1`），`open_stream_inner`（`crates/rh-transport/src/mux.rs:3809-4035`）、`shard_workers_for_k`（`mux.rs:2238-2281`）与 `TcpProbeSlot`（`crates/rh-transport/src/tcp_probe.rs`）零改动。
2. **不新增配置字段或环境变量**：`ClientConfig` / `CarrierPoolConfig`（`crates/rh-client/src/config.rs:20-60`）结构与校验规则不变，不新增 `RH_CARRIER_*` 环境变量。
3. **不改变线协议、DB 结构、HTTP API 或控制台前端**：不涉及 `crates/rh-protocol`、`crates/rh-server/src/{db,api,control,data,state,vhost}.rs`、`console/` 与 `cli/rhctl`。
4. **不迁移已建立的活跃 yamux 流**：冷启动 `t = 0` 瞬间同时建完的 4 条持久长流首轮落在初始 2 条数据载体上（`2/2`，~1400–1600+ Mbps），`t = 2s` 扩出的第 3 条数据载体由后续新流或第 2 轮起全量利用。
5. **既有并发死亡轻竞态保持不变（已知良性边界）**：`try_schedule_scale_up`（`mux.rs:4647-4651`）与 `redial_loop` 并发死亡时受 `max_k`/`server_cap` 封顶并在 `4s` / `5m` 自愈，不破坏安全与容量不变量。
6. **初始并发拨号 fail-fast 边界（既有设计）**：`collect_pool_members`（`crates/rh-transport/src/tcp.rs:688-719`）对任一初始拨号失败 fail-fast 整单失败；`K_init = 3` 使单次建连拨号数从 `2` 增至 `3`（弱网下单次建连失败概率较 `v0.9.0` 略升，仍低于 `v0.8.15` 的 `4`，失败后按正常退避重连，§五 场景 3 同步观测建连成功率与耗时）。

### 1.3 硬性约束、兼容性与资源影响
1. **DB 迁移**：**禁止**。
2. **双向兼容与配置边界**：
   - 与 `v0.9.0` / `v0.8.x` 服务端、客户端及 `rhctl` 100% 线协议与配置兼容；
   - **显式 `max_carriers` 优先于默认 `min_k`**：若用户在 ≥2 核 WAN 机器上仅显式设置 `max_carriers = 2` 而未设置 `min_carriers`（`None`），默认起步数 `3` 必须被 `explicit_max` 钳制为 `2`（`min_k = 2, max_k = 2, elastic = false`），绝不得反向抬升至 `3`；
   - `server_cap = 2` 时 `effective_bounds(2)` 收敛为 `(2, 2, false)`，仍满足 `control_isolated(2) == true`；`server_cap = 3` 时收敛为 `(3, 3, false)`（1 控制 + 2 数据）。
3. **稳态资源影响与发版说明必写项（`AGENTS.md`）**：
   - ≥2 核 WAN 客户端空闲期默认物理连接数由 `v0.9.0` 的 `2` 条调整为 `3` 条（仍比 `v0.8.15` 静态 `K = 4` 少 25%）；1 核 WAN 客户端仍为 `2` 条；
   - **仅显式配置 `max_carriers`（未设 `min_carriers`）的升级行为变化**：≥2 核 WAN 客户端中仅设 `max_carriers = 3` 者，默认 `min_k` 从 `v0.9.0` 的 `2` 升为 `3`（变为固定 `K = 3, elastic = false`）；仅设 `max_carriers >= 4` 者默认 `min_k` 从 `2` 升为 `3`；仅设 `max_carriers = 2` 者保持 `K = 2, elastic = false`；如需保持 `K_init = 2` 起步弹性，显式配置 `min_carriers = 2` 即可；
   - 扩容与缩容时序：≥2 核 WAN 客户端出现 `≥ 4` 并发流持续 `2s` 即一步扩至 `K = 4`，后续完全空闲或 `≤ 2` 流持续 5 分钟后单步缩回 `K = 3`；显式配置 `min_carriers = 2` 时，从 `K = 4 → 3 → 2` 按每 5 分钟单步逐级缩回（约 10–11 分钟）；
   - **NAT 出口并发重连提示**：`K_init = 3` 使单客户端握手期占 3 条未认证连接（原 2 条），服务端默认 `unauth_conns_per_ip = 64`（`crates/rh-server/src/config.rs:215`）下单 NAT IP 约支持 ~21 台客户端同秒并发重连；
   - 以上行为变化须完整写入 `v0.9.1` Release Notes「兼容性与行为变化」章节。
4. **安全与防风暴约束**：
   - 拨号失败与写锁丢弃（`!kept`）必须继续走 `timing.dial_fail_backoff = 30s`（`mux.rs:4728,4739`）；
   - `scale_up_cooldown` 设为 **`4s`**（`mux.rs:2799` 注释明示须严格 `> 3s`、推荐 `>= 4s`，确保第 2 拍信号 B RTO 扩容后冷却覆盖至第 5 拍 Degraded 轮换，留足 `~1s` 调度漂移裕量不抢跑二次扩容）；
   - 严禁把 `TcpPool` 预热空闲流 `idle_pooled()`（服务端默认 `default_pool_size = 2`，`crates/rh-server/src/config.rs:213`）或 `control_host_id` 计入扩容。
5. **跨平台与提交粒度约束**：
   - 不新增任何 `std::os::fd` / `std::os::unix` / `libc` 用法，保持 Windows MSVC 编译检查全绿；
   - 提交时遵循 `AGENTS.md`：显式 `git add` 改动文件（严禁 `git add -A`），功能与文档改动清晰分组，不混入纯格式化噪声。

---

## 二、全局端到端落点与非适用项说明

| 层次 | 落点 / 状态 | 真实源码依据与说明 |
|---|---|---|
| **DB / 迁移** | `N/A` | 载体池定容与扩缩参数均为客户端进程内状态，不落库（`crates/rh-server/src/db.rs` 无变更）。 |
| **Repo / 数据访问** | `N/A` | 附加载体复用服务端既有鉴权链路（`crates/rh-server/src/control.rs:502-549`）。 |
| **客户端定容与配置 (`rh-client`)** | **核心改动** | `crates/rh-client/src/session.rs:505,634`（注释）、`session.rs:683-732`（`resolve_auto_plan`：WAN 默认 `min_k` 改为 `3.min(effective_cap)` 并受显式 `max_carriers` 钳制）、`session.rs:2802-3017`（`wan_rtt_bypasses_lan_hardware_cap_for_small_vps` 定容矩阵含 `:3000,3005,3014`）；`crates/rh-client/src/config.rs:37-42,74,467`（注释同步）与 `config.rs:1249`（`r3_4_client_example_toml_with_carrier_pool_uncommented_validates` 断言 `Some(3)`）。 |
| **传输层状态机 (`rh-transport`)** | **核心改动** | `crates/rh-transport/src/mux.rs:2799-2825`（`PoolTimingConfig::scale_up_cooldown` 注释与默认值 `4s`）、`mux.rs:3162`（`high_load_streak` 注释）、`mux.rs:4586-4636`（`try_schedule_scale_up` `d * 2`）、`mux.rs:4757-4902`（`try_schedule_scale_down` 读锁 `:4796` 与写锁 `:4864` 同步收紧为 `d - 1`）、`mux.rs:11150-11521`（`r3_2` 单测与零震荡/信号 B 耦合回归）。 |
| **服务端数据面 (`rh-server`)** | `N/A` | 服务端 `TcpPool`（`crates/rh-server/src/state.rs:945`）、`attach_carrier_with_cap_gated`（`mux.rs:4165-4209`）与 `max_carriers`（默认 `8`）天然支持 `K_init = 3` 及 `K = 4`，无需改动。 |
| **HTTP API / 鉴权与租户隔离** | `N/A` | 初始第 2/3 条附加载体均先经 `verify_all_carrier_certs`（`session.rs:1420-1428`）再发 `HELLO{attach_auth}`，运行期扩容经 `SessionCarrierDialer`（`session.rs:1058-1159`）+ 服务端 `unauth_conns_per_ip`（默认 64，`crates/rh-server/src/config.rs:215`）+ 写锁 `server_cap` 原子裁决，安全与租户隔离不变。 |
| **管理端 UI (`console/`)** | `N/A` | 控制台仅管理服务端侧客户端与转发规则（`console/src/pages/clients/index.tsx`），不涉及客户端传输池默认参数。 |
| **用户端 UI / 移动端 / CLI / i18n** | `N/A` | 无独立用户端 GUI/移动端；`cli/rhctl` 为服务端管理 CLI；无前端 i18n 变更。 |
| **告警与日志** | **沿用既有结构化日志** | `pool sizing`（`session.rs:1656-1672`）如实输出 `initial_k=3 min_k=3 max_k=4`；扩缩容沿用 `carrier scaled up`（`mux.rs:4722`）与 `carrier scaled down`（`mux.rs:4897`）。 |
| **E2E 测试与文档** | **精准同步** | `tests/e2e-carrier-rotation.sh:145-155,167`（锁定 `min_carriers=2, max_carriers=2` + 增加 `pool sizing` 字段硬断言）、`deploy/client.example.toml:10-16,58-60`、`docs/multicarrier-autosizing.md:1-41`、`docs/elastic-carrier-pool-plan.md:16,310-375,438,453`。 |

---

## 三、原子化需求矩阵（`R1.1` ~ `R2.2`）

### 组 1：WAN `K_init = 3` 定容、弹性门槛与迟滞防震荡核心（`R1.*`）

#### `R1.1` WAN ≥2 核默认 `K_init = 3`（1 控制 + 2 数据）定容与显式 `max_carriers` 钳制
- **端到端落点**：
  - `rh-client`：`crates/rh-client/src/session.rs:505,634`（注释）、`session.rs:683-732`（`resolve_auto_plan`）、`session.rs:2802-3017`（`wan_rtt_bypasses_lan_hardware_cap_for_small_vps` 单测矩阵，含 `:3000,3005,3014`）；`crates/rh-client/src/config.rs:37-42,74,467`（文档注释）。
  - DB / Repo / Server / API / 权限与租户隔离 / 管理端 UI / 用户端 UI / 移动端 / CLI / i18n：`N/A`（见第二节）。
  - 告警与日志：沿用 `session.rs:1656-1672` `pool sizing` 日志（`initial_k=3 min_k=3 max_k=4`）。
- **精确行为契约**：
  1. 在 `resolve_auto_plan`（`session.rs:703-721`）的 `if cp.elastic` 分支中修改为：
     ```rust
     let default_min = 3usize.min(effective_cap);
     let min_k = cp
         .min_carriers
         .unwrap_or_else(|| match cp.max_carriers {
             Some(explicit_max) => default_min.min(explicit_max),
             None => default_min,
         })
         .clamp(1, 8);
     ```
  2. **全组合真值矩阵**：
     - **LAN（`rtt_k < 4`）**：完全不变（1–2 核 `K = 1`，≥3 核且多队列 `K = 2`，`is_wan = false, elastic = false`）；
     - **WAN 1 核**（`lan_cap = 1, wan_cap = 2 → effective_cap = 2, auto_max = 2`）：`default_min = 2` → `(initial_k=2, min_k=2, max_k=2, is_wan=true, elastic=false)`，`control_isolated(2) == true`；
     - **WAN 2 核**（`lan_cap = 1, wan_cap = 4 → effective_cap = 4, auto_max = 4`）：`default_min = 3` → **`(initial_k=3, min_k=3, max_k=4, is_wan=true, elastic=true)`**，`control_isolated(3) == true`；
     - **WAN 8 核**（`lan_cap = 7, wan_cap = 4 → effective_cap = 7, auto_max = 4`）：`default_min = 3` → **`(initial_k=3, min_k=3, max_k=4, is_wan=true, elastic=true)`**；
       - `effective_bounds(server_cap)`：`server_cap = 1 → (1, 1, false)`；`server_cap = 2 → (2, 2, false)`；`server_cap = 3 → (3, 3, false)`；`server_cap = 4/8 → (3, 4, true)`；
     - **显式 `min_carriers = None, max_carriers = Some(2)`**（≥2 核 WAN）：`min_k = 2, max_k = 2, initial_k = 2, elastic = false`（尊重用户 `max_carriers = 2`）；
     - **显式 `min_carriers = None, max_carriers = Some(3)`**（≥2 核 WAN）：`min_k = 3, max_k = 3, initial_k = 3, elastic = false`；
     - **显式 `min_carriers = None, max_carriers = Some(4)`**（≥2 核 WAN）：`min_k = 3, max_k = 4, initial_k = 3, elastic = true`；
     - **显式 `min_carriers = None, max_carriers = Some(6)`**（≥2 核 WAN）：`min_k = 3, max_k = 6, initial_k = 3, elastic = true`；
     - **显式 `min_carriers = Some(2), max_carriers = None`**（≥2 核 WAN）：`min_k = 2, max_k = 4, initial_k = 2, elastic = true`（用户一键下探省连接）；
     - **显式 `min_carriers = Some(8), max_carriers = None`**：`min_k = 8, max_k = 8, initial_k = 8, elastic = false`；
     - **WAN + `elastic = false`**（`RH_CARRIER_ELASTIC=0`）：不变，仍为静态 `(auto_max, auto_max, auto_max, is_wan=true, elastic=false)`；
     - **显式 `mux_pool_size = Some(n)`**：不变，跳过 RTT、`is_wan = false, elastic = false`。
  3. 同步更新全部陈旧 `K_init = 2` 源码注释：`config.rs:37-42,74,467` 与 `session.rs:505,634`。
- **验收标准**：
  - 更新 `crates/rh-client/src/session.rs:2802-3017` 单测矩阵（含 `:3000,3005,3014` 的 `wan_8c` 贯通断言同步为 `final_k = 3` / `(3, 4)`，并新增 `max_carriers = Some(2/3/4/6)` 与 `min_carriers = Some(2)` 全组合断言），`cargo test -p rh-client wan_rtt_bypasses_lan_hardware_cap_for_small_vps` 全绿。

#### `R1.2` 信号 A 并发扩容门槛下调（`d * 2`）、成功冷却设为 `4s` 与信号 B 耦合护栏
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs:2799-2825`（`PoolTimingConfig::scale_up_cooldown` 注释与默认值）、`mux.rs:3162`（`PoolInner.high_load_streak` 注释）、`mux.rs:4586-4636`（`try_schedule_scale_up` 注释与信号 A 判定式）。
  - DB / Repo / Server / API / 权限与租户隔离 / 管理端 UI / 用户端 UI / 移动端 / CLI / i18n：`N/A`（见第二节）。
  - 告警与日志：沿用 `mux.rs:4722` `carrier scaled up` 与 `mux.rs:4740` `carrier scale-up dial failed, backing off`。
- **精确行为契约**：
  1. **信号 A 判定式**：`mux.rs:4629` 将 `d_len.saturating_mul(8)` 改为 **`d_len.saturating_mul(2)`**，保持持续 `high_streak >= 2`（2 个 1s 拍 = `2s`）、任意 1s 拍不满足归零、冷却期继续计数、仅计非控制数据载体 `active_forwarding()`（排除 `idle_pooled()`）。
     - 默认 `K_init = 3`（$d = 2$）下，`≥ 4` 流持续 `2s` **一步到位扩至 `K = 4`**（总耗时仅 **`~2s`**，不触及 `scale_up_cooldown`）；
     - 显式 `min_carriers = 2`（$d = 1$）下，`2` 流 `2s` 扩 `K = 3`，`4` 流经 `4s` 冷却在第 7 拍（`~6–7s`）扩至 `K = 4`（仍较 `v0.9.0` 的 `~13–14s` 提速 2 倍）。
  2. **冷却时序与安全不变量**：
     - `PoolTimingConfig::default().scale_up_cooldown`（`mux.rs:2819`，同步更新 `mux.rs:2799` 注释）由 `Duration::from_secs(10)` 改为 **`Duration::from_secs(4)`**；
     - `mux.rs:2799` 注释明示：**须严格 `> 3s`（推荐 `>= 4s`）**——因冷却自 `redial().await` 完成后起算，而 `spawn_health_watch` 第 2 拍到第 5 拍含 6 次 `sleep(500ms)` 调度漂移，设为 `4s` 比 3 拍窗口多留出约 `1s` 确定性安全裕量，彻底消除与第 5 拍 Degraded 轮换的边界竞态；
     - 拨号失败（`Err`）与写锁丢弃（`!kept`）继续走 `timing.dial_fail_backoff = 30s`（`mux.rs:4728,4739`）。
  3. **信号 B × `4s` 冷却耦合行为**：
     - 信号 B 判定式（`mux.rs:4620-4624`）不变；
     - (i) 持续 3%–5% 中度重传（无在飞 RTO：`raw_penalty=1`, `degraded_streak=0`）：每 `4s` 步进扩至 `max_k`（默认 `K=3` 只需 1 步即满 `K=4`），且 `penalty != 0` 期间受 `all_healthy` 保护不缩容；
     - (ii) 持续单次 RTO（`retransmits=1`, `penalty=2`, `degraded_streak` 递进至 5）：第 2 拍信号 B 扩容设 `4s` 冷却，第 5 拍时 `T5 - T2 ≈ 3s < 4s` 确定性被 Step 4 冷却拦截，由 Step 5 Degraded 轮换接管 `Draining`，绝不提前抢跑二次扩容。
- **验收标准**：
  - `PoolTimingConfig::default().scale_up_cooldown == Duration::from_secs(4)` 且 `dial_fail_backoff == Duration::from_secs(30)`；
  - 确定性单测覆盖 `d = 1`、`d = 2`、失败退避以及信号 B 两类耦合场景。

#### `R1.3` 缩容门槛同步收紧至严格迟滞死区（`total_active_fwd <= d - 1`）
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs:4753-4757`（注释）、`mux.rs:4796`（读锁预判 `idle_threshold`）、`mux.rs:4864`（写锁复查 `thresh_now`）。
  - DB / Repo / Server / API / 权限与租户隔离 / 管理端 UI / 用户端 UI / 移动端 / CLI / i18n：`N/A`（见第二节）。
  - 告警与日志：沿用 `mux.rs:4897` `carrier scaled down`。
- **精确行为契约**：
  1. 读锁预判（`mux.rs:4796`）与写锁复查（`mux.rs:4864`）两处同步修改为 `d_len.saturating_sub(1)` / `data_now.saturating_sub(1)`。
  2. **无震荡与鸽巢即时排空不变量**：
     - 对所有 $d \ge 1$，$\text{down}(d + 1) = d < 2d = \text{up}(d)$，死区宽度 $d \ge 1$：
       - 默认 `K ∈ [3, 4]`：`K=3`（$d=2$）下 $N \ge 4$ 扩 `K=4`；`K=4`（$d=3$）下 $N \ge 3$ 稳在 `K=4`（迟滞死区），$N \le 2$ 持续 300s 缩回 `K=3`（`min_k`）且不回扩；
       - 显式 `min_carriers = 2`（`K ∈ [2, 4]`）：$N = 2$ 稳在 `K=3`（不缩回 `K=2` 也不扩 `K=4`）；$N \in \{0, 1\}$ 逐级缩回 `K=2`；
     - 鸽巢性质：$d$ 条数据载体总活跃流 $\le d - 1$ 时，最小负载受害者必为 `active_forwarding == 0` 的空闲载体，可即时排空。
  3. 保留既有全部护栏：`active_k > policy.min_k`、`d_len > 1`、全健康 `penalty == 0`、`scale_down_idle_window = 300s`、`scale_down_cooldown = 60s`、`draining_count < max_draining`、写锁复查 + `shutdown_sweep()`。
- **验收标准**：
  - 确定性单测覆盖 `K ∈ [3, 4]`（默认）与 `K ∈ [2, 4]`（显式 `min_k=2`）全整数流数死区、受害者 `active_forwarding == 0` 断言与控制宿主保护。

#### `R1.4` 弹性状态机单测矩阵更新与零震荡 / 信号 B 耦合回归覆盖
- **端到端落点**：
  - `rh-transport`：`crates/rh-transport/src/mux.rs:11150-11521`（更新 `r3_2_elastic_scale_up_scale_down_and_redial_desired_k_sync` 含注释 `:11152` 及断言 `:11228-11295`；新增 `r3_2_elastic_hysteresis_deadband_no_oscillation_and_idle_pooled_ignored` 与 `r3_2_signal_b_retrans_and_rto_cooldown_coupling`）。
  - DB / Repo / Server / API / 权限与租户隔离 / UI / CLI / i18n / 告警与日志：`N/A`（测试代码）。
- **精确行为契约**：
  1. 更新 `r3_2_elastic_scale_up_scale_down_and_redial_desired_k_sync`：场景 1 断言更新为 `d=1: 1 流不扩、2 流 2 拍扩 K=3`；`d=2: 3 流不扩、4 流 2 拍扩 K=4`；保留场景 2（信号 B）、场景 3（缩回 `min_k`）与场景 4（杀 1 条 `redial_loop` 按 `desired_active_k` 补回）。
  2. 新增 `r3_2_elastic_hysteresis_deadband_no_oscillation_and_idle_pooled_ignored`：
     - 断言 `PoolTimingConfig::default().scale_up_cooldown == Duration::from_secs(4)` 与 `dial_fail_backoff == Duration::from_secs(30)`；
     - 验证 `idle_pooled = 4` + `active_forwarding = 1` 不触发扩容；
     - 验证 `K ∈ [2, 4]` 与 `K ∈ [3, 4]` 下 `N = 2 / 3 / 4` 无震荡及受害者 `active_forwarding == 0`；
     - 显式设 `scale_up_cooldown = 10ms`、`dial_fail_backoff = 500ms`（覆盖 `fast_timing()` 等值 20ms，`mux.rs:10015-10017`），验证拨号 `Err` 后 `sleep(30ms)` 仍受 `dial_fail_backoff` 拦截。
  3. 新增 `r3_2_signal_b_retrans_and_rto_cooldown_coupling`：
     - (i) `3.5%` 重传（`raw_penalty=1`, `degraded_streak=0`）冷却期满步进扩至 `max_k` 且 `penalty==1` 不缩容；
     - (ii) **前置拓扑显式配置 `initial_k = 2, min_k = 2, max_k = 4, server_cap = 8`**（确保第 5 拍时 `active_k = 3 < max_k = 4 && live_total < server_cap`，杜绝因撞 `max_k` 退化为空断言）：持续单次 RTO（`retransmits=1`, `penalty=2`, `degraded_streak` 递进至 5），按等比缩放时钟真实推进拍间时间（每拍 `sleep(25ms)`、`scale_up_cooldown = 120ms` 对应 `> 4` 拍裕量，且在 `120ms` 对应生产 `4s` 冷却大于 3 拍 `75ms`），验证第 2 拍首次扩容至 `K = 3` 后，第 5 拍时 Step 4 确定性被 `scale_up_cooldown` 拦截并由 Step 5 Degraded 轮换将劣化载体置 `Draining`（`desired_active_k` 保持 `3`，不抢跑扩至 `4`）。
- **验收标准**：
  - `cargo test -p rh-transport r3_2` 3/3 passed、0 failed、0 ignored。

---

### 组 2：轮换 E2E 防抖加固与文档同步（`R2.*`）

#### `R2.1` `tests/e2e-carrier-rotation.sh` 轮换专项防抖锁定（兼硬断言 `min_carriers=2` 显式下探）
- **端到端落点**：
  - 集成测试脚本：`tests/e2e-carrier-rotation.sh:145-155,167`。
  - DB / Repo / Server / API / 权限与租户隔离 / UI / CLI / i18n / 告警与日志：`N/A`。
- **精确行为契约**：
  1. 在 `tests/e2e-carrier-rotation.sh:146-153` 生成的 `$WORK/client.toml` 末尾追加：
     ```toml
     [carrier_pool]
     min_carriers = 2
     max_carriers = 2
     ```
     既验证显式 `min_carriers=2, max_carriers=2` 在真实双二进制下准确收敛为 `K = 2`（`is_wan=true, control_isolated=true, rotate_enabled=true, elastic=false, needs_drain_cancel=true`），又消除慢机 CPU 抖动意外扩容导致 `:280-283` OS 连接数断言片状失败的风险。
  2. 同步更新 `tests/e2e-carrier-rotation.sh:145` 注释与 `:167` 校验逻辑：在 `:167` 校验 `pool sizing` 日志不仅存在，且明确包含 `initial_k=2`、`min_k=2`、`max_k=2`、`elastic=false`（输出文案改为 `"真实 rh-client 完成 WAN 轮换多载体池激活（显式 min/max=2）"`），把显式下探生效落为硬断言。
- **验收标准**：
  - `cargo build -p rh-server -p rh-client && bash tests/e2e-carrier-rotation.sh` 连续 3 轮 3/3 全绿（每轮 `PASS=11 FAIL=0`）。

#### `R2.2` 示例配置、单测断言与架构文档同步
- **端到端落点**：
  - `deploy/client.example.toml:10-16,58-60`
  - `crates/rh-client/src/config.rs:1249`（`r3_4_client_example_toml_with_carrier_pool_uncommented_validates` 断言 `Some(3)`）
  - `docs/multicarrier-autosizing.md:1-41`（含第 13 行与第 39 行）
  - `docs/elastic-carrier-pool-plan.md:16,310-375,438,453`（补充 `v0.9.1` 方案 2 修订注记）
  - DB / Repo / Server / API / 权限与租户隔离 / UI / CLI / i18n / 告警与日志：`N/A`。
- **精确行为契约**：
  1. `deploy/client.example.toml`：
     - 第 12–15 行更新为：`≥2` 核 WAN 起步 `K_init = 3`（1 控制 + 2 数据，开局即具备热路径避让与 2 载体并发；1 核维持 `K = 2`）、并发 `>= 2 活跃流/数据载体持续 2s`（成功冷却 `4s`，默认 `K=3→4` 仅需 2s 一步到位）、缩容条件 `每剩余数据载体 <= 1 流持续 5 分钟`；
     - 第 58 行 `# elastic = true` 注释同步为 `>=2 核起步 3、1 核为 2`；
     - 第 59 行 `# min_carriers = 3`（注明 `2..=8`，缺省 `>=2 核默认 3 / 1 核为 2`，可显式设 `2` 极致省连接）；
     - 同步更新 `crates/rh-client/src/config.rs:1249`：`assert_eq!(parsed.carrier_pool.min_carriers, Some(3));`。
  2. `docs/multicarrier-autosizing.md`：同步全文 `K_init = 3`（1 核 `2`）、`≥ 2` 活跃流/数据载体（`4s` 冷却）、`≤ 1` 流/剩余载体缩容死区、第 39 行 `WAN 弹性 3..4（1 核 2）`、显式 `max_carriers = 2` 钳制规则及 `min_carriers = 2` 下探说明。
  3. `docs/elastic-carrier-pool-plan.md`：在 `R3.1`、`R3.2` 及 §五（`:453`）处加注 `v0.9.1` 方案 2 修订注记（引用本 Plan）。
- **验收标准**：
  - `cargo test -p rh-client r3_4_client_example_toml_with_carrier_pool_uncommented_validates` 通过；
  - 全面残留扫描命令（排除历史方案与本 Plan 的对照注记文件）退出码 `1`（**0 命中**）：
    ```bash
    grep -rn --exclude=wan-elastic-threshold-tuning-plan.md --exclude=elastic-carrier-pool-plan.md \
      "d \* 8\|d\*8\|>= 8 活跃流\|≥ 8.*活跃流\|8 流/载体\|(d-1)\*2\|(d - 1) \* 2\|≤ 2 流\|生产 10s\|7 流不扩\|7 流(< 8)\|8 流持续\|K_init\s*=\s*2\|起步 2\|起步 K_init=2\|默认 \`2\`\|默认 WAN 自动 \`2\`\|min_carriers(默认 2)\|弹性 2\.\.4" \
      crates/ deploy/ docs/
    ```

---

## 四、高内聚施工里程碑（共 2 个 Milestone）

### Milestone 1（M1）：WAN `K_init = 3` 定容、弹性门槛与迟滞防震荡核心
- **覆盖需求**：`R1.1`, `R1.2`, `R1.3`, `R1.4`
- **涉及文件**：
  - `crates/rh-client/src/session.rs`
  - `crates/rh-client/src/config.rs`（仅注释 `:37-42,74,467`）
  - `crates/rh-transport/src/mux.rs`
- **交付定义**：完成 `resolve_auto_plan` WAN ≥2 核默认 `min_k = 3`（含 `max_carriers = Some(2)` 钳制与 1 核保持 `2`）、信号 A `d * 2`、成功冷却 `4s`（失败退避 `30s` + `> 3s` 安全裕量注释）、缩容双锁 `d - 1` 严格死区，以及 `rh-client` 定容矩阵与 `rh-transport` `r3_2` 全部 3 组确定性单测。
- **聚焦验证命令**：
  ```bash
  cargo fmt --all -- --check
  cargo clippy -p rh-transport -p rh-client --all-targets -- -D warnings
  cargo test -p rh-client wan_rtt_bypasses_lan_hardware_cap_for_small_vps
  cargo test -p rh-transport r3_2
  ```

### Milestone 2（M2）：轮换 E2E 防抖加固、示例断言与文档同步及全量门禁
- **覆盖需求**：`R2.1`, `R2.2`
- **涉及文件**：
  - `tests/e2e-carrier-rotation.sh`
  - `deploy/client.example.toml`
  - `crates/rh-client/src/config.rs`（`:1249` 示例测试断言同步为 `Some(3)`）
  - `docs/multicarrier-autosizing.md`
  - `docs/elastic-carrier-pool-plan.md`
- **交付定义**：完成 `tests/e2e-carrier-rotation.sh` 锁定与 `pool sizing` 硬断言（3 连跑全绿）、示例配置与 `config.rs:1249` 断言及全部文档同步、残留 `grep` 零命中，通过全仓本地质量门（`fmt` / `clippy` / `cargo test --workspace` / `tests/e2e.sh` / Windows 门控 `grep`）。
- **聚焦验证命令**：
  ```bash
  cargo fmt --all -- --check
  cargo clippy --workspace --all-targets -- -D warnings
  ulimit -n 10240 && cargo test --workspace
  cargo build -p rh-server -p rh-client && bash tests/e2e-carrier-rotation.sh
  cargo build --release -p rh-server -p rh-client && bash tests/e2e.sh
  ! grep -rn --exclude=wan-elastic-threshold-tuning-plan.md --exclude=elastic-carrier-pool-plan.md \
    "d \* 8\|d\*8\|>= 8 活跃流\|≥ 8.*活跃流\|8 流/载体\|(d-1)\*2\|(d - 1) \* 2\|≤ 2 流\|生产 10s\|7 流不扩\|7 流(< 8)\|8 流持续\|K_init\s*=\s*2\|起步 2\|起步 K_init=2\|默认 \`2\`\|默认 WAN 自动 \`2\`\|min_carriers(默认 2)\|弹性 2\.\.4" \
    crates/ deploy/ docs/
  ```

---

## 五、发版前强制三机基准与方案 1 回退门控（硬性发布闸门）

> **铁律**：阶段三终审闭环 `PASS` 后、**阶段四提交与打 Tag 之前**，必须在 `test1`/`test2`/`test3` 执行以下三机实测对比官方 Release `v0.8.15` 与 `v0.9.0`。候选二进制于 `test1` 源码构建并在所有记录标注**「非 Release 产物」**（依 `AGENTS.md` 红线 #1）；三机 `loadgen` 核对一致且 `vcs.modified=false`。**若方案 2 未达任一量化通过门槛，立即中止发版并退回阶段一改做方案 1（`K_init = 2` + `d * 2` / `4s` / `d - 1`），直至实测零回退方可发版。**

### 5.1 WAN 30ms 定向背靠背对照（相邻同窗重测 `v0.8.15` / `v0.9.0` / 方案 2 候选，不依赖历史未归档数据）

| 场景 | 条件、负载形态与定位手顺 | 量化通过门槛 |
|---|---|---|
| **1. WAN 干净公网（冷/热/Churn 拆分）** | `test2` `ens160` 仅对 `dst 172.16.1.6 dport 17100` 注入 `tc netem delay 30ms`（SSH 零影响）；同会话不重启客户端：<br>① 1 流（验证保持 `K=3` 不误扩）；<br>② 4 流冷启动首轮（独立记录）；<br>③ 热池第 2–4 轮（4 流 & 16 流，3×8s 中位数）+ `newconn`；<br>④ 4 并发 Churn 持续建连流（每 2s 轮转建新流跑 20s）；同步采集双端 CPU/RSS | ① 冷启动首轮 4 流吞吐较同窗 `v0.9.0` 提升 **`≥ +60%`**（目标 ~1400–1600+ Mbps）；<br>② 热池 4 流与 16 流吞吐不低于同窗 `v0.8.15` 的 **`95%`**（即回退不超过 `-5%`），`newconn p99` 不劣于 `v0.8.15`；<br>③ 4 并发 Churn 稳态吞吐不低于 `v0.8.15` 的 **`95%`**，0 失败 |
| **2. WAN 单载体真数据丢包（`download -R`）** | `30ms` RTT，预热至多载体后经 `ss -tin '( dst 172.16.1.6 and dport = :17100 )'` 按 `bytes_sent` 锁定最忙 1 条数据载体源端口 `<SPORT>`，注入 `tc filter prio 10 u32 match ip dst 172.16.1.6/32 match ip protocol 6 0xff match ip sport <SPORT> 0xffff match ip dport 17100 0xffff flowid 1:3`（`30ms + 10% loss`），跑 `loadgen src -R`（真实数据包在 `test2→test1` 丢包，3×10s）与 `newconn` | 方案 2 触发劣化避让 + Make-Before-Break 轮换，轮换后第 2–3 轮稳态下行吞吐与 `newconn p99` 均优于同窗 `v0.8.15`，0 断流/0 失败 |
| **3. WAN 全池 2% 弱网** | `30ms` RTT + 全载体 `2%` 丢包，跑 4 流 & 16 流（3×8s）+ `newconn`，同步记录建连成功率/耗时与 CPU/RSS | 4 流与 16 流吞吐不低于同窗 `v0.8.15` 的 **`95%`**，建连成功率 100%，全池抖动保护不乱轮换 |

### 5.2 LAN 10GbE 零回退核验（`AGENTS.md` 硬性红线）
1. **强制清网门控**：在执行 LAN 基准前，必须在 `test2` 执行 `sudo tc qdisc del dev ens160 root` 并实测 `ping -c 5 172.16.1.6` 确认平均 RTT 回到 `~0.14ms`（`< 1ms`），杜绝残留 `netem` 污染 LAN 基线。
2. **正式 `peer.sh` 对照**：按 `AGENTS.md` 规范执行 `BENCH_BIN=... LOADGEN_BIN=/tmp/rh-bin/loadgen THP_TOOL=loadgen PROTO=tcp RELAY=splice MUX=1 PEER_REPEAT=5 PEER_DURATION=15 PEER_CONC_REPEAT=3`（官方 `v0.8.15` vs 方案 2 候选背靠背）：
   - 6 档 `direct` 中位数偏差落入 `±15%` 内；
   - 6 档隧道吞吐中位数、UDP、延迟、建连速率与 HTTP vhost QPS 相对 `v0.8.15` 无明显回退（允许波动 `±5%` 内，且保留率持平）；
   - 64/256/1024/4096 并发 3 轮全档 `verified == N`（0 校验失败）；
   - 双端 CPU/RSS 持平，0 无效样本；结束后按规范清理远端临时目录与进程。
