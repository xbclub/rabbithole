# 多载体池自动定容与弹性自愈（现役规格）

启用 `multiplex = true` 的 `tcp` / `tls` / `ws` / `wss` 客户端在建连时会决定物理载体池的初始规模与运行期弹性边界（详见工程方案 [`elastic-carrier-pool-plan.md`](elastic-carrier-pool-plan.md) 与 `v0.9.1` 方案 2 修订 [`wan-elastic-threshold-tuning-plan.md`](wan-elastic-threshold-tuning-plan.md)）。**`K` 按链路 RTT 区分 LAN 与 WAN**——LAN 保持静态双载体 `K=2`（10GbE 零回退），WAN 默认启用**弹性自愈载体池**（≥2 核 `K_init = 3` 起步、1 核维持 `K = 2`，按需扩至 `4`，全健康且每剩余数据载体 `≤ 1` 流持续 5 分钟后优雅缩回 `min_k`，配合 Linux `TCP_INFO` 健康避让与 Make-Before-Break 平滑轮换）。

## 1. 定容优先级与计算规则

期望值的来源优先级（见源码 `sizing_plan_for_with_caps` / `resolve_auto_plan`）：

1. **显式配置**：配置文件 `mux_pool_size = N` > 环境变量 `RH_MUX_POOL_SIZE` > 自动。显式配置时**不探测 RTT**，也不再被本地硬件上限钳死（仅受 `[1, 8]` 与服务端 `max_carriers` 约束）；同时关闭弹性扩缩容与 WAN 定时轮换（`K >= 2` 且 `health_probe = true` 时仍享有劣化避让与自愈轮换）。
2. **RTT 自适应（自动路径）**：`carriers_for_rtt()`
   - **LAN（`RTT < 15ms`，`rtt_k < 4`）**：`K = max(rtt_k, 协议基线 2).min(lan_cap).clamp(1, 8)`，保持静态（不开启弹性扩缩与定时轮换，≥3 核机器恒为 `K=2`，10GbE 零回退）。
   - **WAN（`RTT >= 15ms`，`rtt_k >= 4`）**：有效本地上限 `effective_cap = max(wan_cap, lan_cap)`（1 核 → `2`，2 核及以上 → `4`），`auto_max = min(4, effective_cap)`：
     - `carrier_pool.elastic = true`（默认）：
       - **起步与上下界**：≥2 核 `initial_k = min_k` 默认 **`3`**（1 控制 + 2 数据，开局即具备 2 载体并发与热路径避让），1 核维持 **`2`**（1 控制 + 1 数据），`max_k = auto_max` 默认 **`4`**。若仅显式设置 `max_carriers = 2` 而未设 `min_carriers`，默认下界会被 `max_carriers` 钳制为 `2`；如需极致省连接也可显式配置 `min_carriers = 2` 下探回双载体起步。
       - **按需扩容与迟滞缩容**：运行期按并发（`≥ 2` 活跃流/数据载体持续 2s，成功冷却 `4s`，默认 `K=3→4` 仅需 2s 一步到位）或弱网（重传 `≥ 3%` 持续 5s / RTO 持续 2s）异步扩容至 `max_k`；全健康且每剩余数据载体 `≤ 1` 流持续 5 分钟后单步缩回 `min_k`。注：已建立的活跃 yamux 流不做迁移，冷启动 `t=0` 同时建完的 4 条持久长流首轮分散在初始 2 条数据载体上，`t=2s` 扩出的第 3 条数据载体由后续新流全量利用。
     - `carrier_pool.elastic = false`（或 `RH_CARRIER_ELASTIC=0`）：一键回退为静态 WAN `initial_k = min_k = max_k = auto_max`。
3. **协议基线兜底**：`default_carriers()` 对所有 TCP 系协议返回 **`2`**（QUIC / KCP 恒为 `1`）。
4. **服务端上限二次约束**：报到应答回写 `max_carriers`（默认 `8`，钳制 `[1, 8]`），收敛后 `effective_min_k = min_k.min(server_cap).max(1)`、`effective_max_k = max_k.min(server_cap).max(effective_min_k)`、`effective_elastic = elastic && effective_max_k > effective_min_k`。

### 控制流载体隔离（`final_k >= 3 || (is_wan && final_k >= 2)`）

- **广域网（WAN）从 `final_k >= 2` 起立即隔离控制载体**（包括 **1 核 WAN 客户端** `final_k = 2`：1 条专职控制载体 + 1 条数据载体）：业务数据流优先只在数据载体上分派，避免弱网丢包/RTO 堵塞心跳、`USER_CONNECT` 与 `CreateDataChannel`；当全部数据载体均死时仍自动回落到控制载体兜底。
- **局域网（LAN）`final_k == 2` 与显式 `mux_pool_size = 2` 仍不隔离**，保持 10GbE 双载体聚合吞吐零回退；显式 `final_k >= 3` 继续隔离。
- 无论是否启用控制隔离，控制流宿主载体（`control_host_id`）均永久豁免轮换、排空、缩容与单载体补拨；若控制宿主自身在 Linux `TCP_INFO` 探针下连续 3s 处于 `penalty == 3` 黑洞，客户端立即触发会话级快重连，无需干等 90s 看门狗。

> **探测失败不阻断连接**：探针只打一条 TCP（走与真实拨号相同的路径，含 `proxy_url`），超时 `2s`；失败时退回协议基线。QUIC / KCP 与非 `multiplex` 场景**在探测之前**就 gate 成 `1`，不会白打这条 TCP。

## 2. 分片 Worker、运行期自愈轮换与收敛语义

- `mux_pool_size = 1` 表示强制单载体（严格等价旧路径）；`K=1` 时每条载体的 yamux 分片 Worker 仍为 `4`；`K > 1` 时 `shard_workers_for_k` 维持 round-74 不变量（`auto_shard_workers(None).clamp(2, 4)`），不随 `K` 缩减。
- 握手阶段先完成全量初始载体证书绑定校验，再并发发送 `HELLO{attach_auth}`，收敛后经 `activate_runtime_pool` 原子安装池级认证拨号器 `SessionCarrierDialer`（递增 `redial_epoch` 淘汰任何旧 epoch 慢拨）。
- 运行期 WAN 数据载体支持 **Make-Before-Break 平滑轮换**（定时随机 TTL `[30m, 60m]`、累计业务流数 `[8000, 12000]`、劣化/黑洞替换），旧载体进入 `Draining` 后先冲刷空闲预热流再安静等待存量长连接自然结束，绝不斩断健康存量流。
- 启动日志单行给出定容与弹性依据：`pool sizing protocol=… protocol_baseline=… hardware_cap=… server_cap=… initial_k=… final_k=… shard_workers=… pooled=… control_isolated=… is_wan=… min_k=… max_k=… elastic=…`。

## 3. 服务端上限控制与回滚须知

服务端侧在 `deploy/rh-server.toml` / `server.example.toml` 用顶层 `max_carriers = N` 控制上限（`0` 视为 `1`）。**该上限是强制的**：cap 含首载体，附加载体报到时若 `池内现有载体 + 首载体 + 本次 > cap`，服务端回 `CarrierAttachAck{ok:false, error_code:"POOL_FULL"}` 并**不聚合**。当客户端 `live_total >= server_cap` 触发满额轮换（Case B）时，客户端会等待数据载体空闲（或持续黑洞满 30s）后先摘除关停再交由 `redial_loop` 退避补位，自动跨过服务端 FIN 摘除窗口与瞬态 `POOL_FULL`。

### 兼容性与回滚须知

- **向前兼容**：不含 `[carrier_pool]` 段的旧版 `client.toml` 升级后自动加载最优默认参数（WAN 弹性 `3..4`（1 核 `2`） + 轮换 + Linux `TCP_INFO` 健康探针，LAN 保持静态 `K=2` 零回退）。
- **运行期回退**：新版二进制上只需设置 `carrier_pool.elastic = false` 或环境变量 `RH_CARRIER_ELASTIC=0` 即可一键退回静态 WAN `K=4`；设 `RH_CARRIER_HEALTH_PROBE=0` / `RH_CARRIER_ROTATE=0` 可独立关闭对应子功能。
- **二进制降级回滚（`<= v0.8.16`）**：因 `ClientConfig` 顶层启用了 `#[serde(deny_unknown_fields)]`，若已在 `client.toml` 中显式写入 `[carrier_pool]` 段且后续需要降级回滚到 `<= v0.8.16` 二进制，启动旧版二进制前**必须先删除或注释 `[carrier_pool]` 段**，否则旧版会在启动解析配置时报错退出。
