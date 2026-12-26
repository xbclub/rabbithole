# rabbithole 客户端直连中转隧道设计方案（Direct Tunnel）

> **状态**：已定稿（决策项全部确认，可直接按 Phase 1 → 2 → 3 实施）  
> **定位**：在 `rabbithole` 中新增独立的 **客户端直连中转隧道（Direct Tunnel）** 能力，对标 `Sagit-chu/flvx` 的隧道转发模式：**业务数据面完全不经过 `rh-server`**，由入口 `rh-client` 主动直连出口 `rh-client`（及可选中间跳 `rh-client`），单条加密多路复用隧道承载多条动态目标转发规则，支持多出口容灾、负载均衡、多跳串联、端口手动/自动分配、流量统计与带宽限速。

### 已确认的核心决策

| 决策项 | 确认结论 |
|---|---|
| **1. 默认传输载体** | 默认 **`tls`**（出口端自动自签证书 + `PEER_CERT` 零配置防 MITM，禁用 0-RTT），同时开放 `quic` / `kcp` / `ws` / `wss` / `tcp` 可选。 |
| **2. 端口分配方式** | **手工指定与自动分配同时支持**：转发规则入口端口与中继监听端口均支持手填或自动分配（在节点 `port_range` 内支持 `sequential` 顺序分配与 `random` 随机分配）。 |
| **3. 统计与限速边界** | **只做流量统计 + 带宽限速 + 最大连接数限制**；**不做**用户/隧道总流量配额、计费倍率及超限自动暂停。 |

---

## 1. 背景与设计原则

### 1.1 与现有能力的边界

`rabbithole` 现有两类客户端互通机制与本方案定位不同，**三者正交共存**，不破坏既有 `proxies` / `visitors` 协议、数据库表与运行时行为：

| 维度 | `STCP / SUDP` | `XTCP` | **Direct Tunnel（本方案）** |
|---|---|---|---|
| 数据面路径 | `Client A → rh-server → Client B` | `Client A ↔ Client B`（UDP KCP 打洞，失败回退 server） | `Client A → (可选中转) → Client B` **主动直连，永不经 server** |
| 前提条件 | 双方均可无公网 | 双方可在 NAT 后，受对称 NAT/UDP 限速影响 | 被连端对上游网络可达（公网 IP / 端口映射 / 专线内网 IP） |
| 载体与吞吐 | 吃 server 双倍带宽 | 仅限 UDP + KCP | 默认 `tls` + `RhMux` + `mux_relay` 零拷贝，可选 `quic`/`kcp`/`ws`/`wss`/`tcp` |
| 复用与拓扑 | 1 Visitor ↔ 1 Proxy | 1 Visitor ↔ 1 Proxy | **1 条隧道复用 N 条动态 `remote_addr` 规则**，支持多出口与多跳 |

### 1.2 核心设计约束

1. **控制面与数据面彻底解耦**：`rh-server` 只做配置编排、凭据签发、端口分配、状态对账与流量汇总，绝不触碰业务数据流。
2. **最大化复用既有底座**：
   - 传输与多路复用：[rh-transport](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-transport/src/lib.rs)（`tls`/`quic`/`kcp`/`ws`/`wss`/`tcp`、`YamuxMultiplexerPool`、`tls::generate_self_signed`、`ClientVerify::SecretVerified`）；
   - 防 MITM 密码学原语：[certprov.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-protocol/src/certprov.rs)（HKDF-SHA256 + AES-256-GCM，独立 domain separation）；
   - 零拷贝数据泵：[forward.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-client/src/forward.rs)（`relay_stream` / `mux_relay` 无锁拆半快路径）；
   - 通用工具：[rh-core/src/net.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-core/src/net.rs)（`PortsRange` / `PortAllowList` / `bind_conflicts`）、[bandwidth.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-core/src/bandwidth.rs)（`BandwidthQuantity`）、[ratelimit.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-core/src/ratelimit.rs)（`TokenBucket`）、[proxyproto.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-core/src/proxyproto.rs)。
3. **默认安全（Fail-Closed）**：每中继端点独立随机 256-bit 密钥；加密载体首连强制校验 `PEER_CERT`；出口默认阻断回环/私网/元数据地址（防 SSRF & DNS Rebinding）；入口严格走链（`strict`），隧道不可用时拒绝连接而不静默直连目标。
4. **跨平台与向后兼容**：新增 `SyncEntity` 与帧类型增量追加，老版本 `rh-client` 不受影响；客户端/服务端代码严守 `#[cfg(unix)]` 门控，保证 Windows CI 编过。

---

## 2. 总体架构与对象模型

### 2.1 控制面与数据面拓扑

```mermaid
flowchart LR
    subgraph Control["控制面 (rh-server)"]
        API["REST API / Console / rhctl"]
        DB[("SQLite<br/>clients (扩展)<br/>direct_tunnels<br/>direct_tunnel_nodes<br/>direct_tunnel_forwards")]
        Orch["direct_tunnel.rs 编排器<br/>端口分配 / 凭据签发 / Revision 同步"]
        API --> Orch --> DB
    end

    subgraph Data["数据面 (完全不经 rh-server)"]
        User["外部用户<br/>TCP / UDP"]
        Entry["入口 rh-client<br/>TunnelForward + TokenBucket + PeerPool"]
        Mid["中转 rh-client (可选)<br/>RelayListener + PeerPool"]
        Exit["出口 rh-client<br/>RelayListener + SSRF Guard"]
        Target["业务目标<br/>remote_addrs (1..N)"]

        User -->|"listen_port"| Entry
        Entry ==>|"TLS (默认) / QUIC / KCP / WS + RhMux"| Mid
        Mid ==>|"TLS (默认) / QUIC / KCP / WS + RhMux"| Exit
        Exit -->|"直拨解析后的 SocketAddr"| Target
    end

    Orch -. "ServiceSync / Update<br/>(TunnelRoute + TunnelForward)" .-> Entry
    Orch -. "ServiceSync / Update<br/>(RelayListener + TunnelRoute)" .-> Mid
    Orch -. "ServiceSync / Update<br/>(RelayListener)" .-> Exit
    Entry -. "TUNNEL_TRAFFIC_REPORT (10s)" .-> Control
```

### 2.2 四个核心对象

1. **Client 节点网络元数据（扩展 `clients` 表）**：
   - 描述每个 `rh-client` 作为直连隧道节点时的网络属性：公网 IPv4/IPv6、内网/专线 IP、默认监听 IP、允许分配的端口段 `port_range`、默认自动分配策略 `port_alloc_mode`、是否允许该节点作为出口访问私网目标 `allow_private_egress`。
2. **DirectTunnel（直连隧道）**：
   - 定义端到端中转通道：传输载体 `protocol`（默认 `tls`）、IP 偏好 `ip_preference`、是否开启压缩 `use_compression`、隧道级带宽上限 `bandwidth_limit`、私网目标策略 `allow_private_targets`、运行态摘要 `runtime_status`。
3. **DirectTunnelNode（隧道拓扑节点）**：
   - 定义每跳参与的 `client_id`、角色（`entry` / `middle` / `exit`）、跳序号 `hop_index`、中继监听端口 `listen_port`（支持手填或自动分配 `port_auto`）、显式拨号地址 `connect_ip`、到下一跳的选路策略 `strategy`（`fifo` / `round` / `rand` / `best_rtt`）、同层优先级 `priority` 以及每端点独立中继密钥 `auth_secret`。
4. **DirectTunnelForward（业务转发规则）**：
   - 挂载在指定 `DirectTunnel` 下：入口监听 IP 与 `listen_port`（支持手填或自动分配 `port_auto`）、监听协议（`tcp` / `udp` / `tcp+udp`）、动态目标列表 `remote_addrs` 与目标选路策略 `target_strategy`、PROXY protocol 进/出配置、单规则带宽上限 `bandwidth_limit`、最大并发连接数 `max_conns` 以及累计流量 `bytes_in` / `bytes_out`。

### 2.3 `TunnelRoute` 与 `TunnelForward` 解耦下发

服务端不把转发规则和出口拓扑揉成单个大对象，而是拆成三类独立实体下发给 `rh-client`：

- `RelayListenerSpec`：出口 / 中转节点的中继监听与认证；
- `TunnelRouteSpec`：入口 / 中转节点指向下一跳的候选端点池、传输参数、隧道级限速与选路策略；
- `TunnelForwardSpec`：入口节点的业务监听，**仅通过 `route_id` 引用 `TunnelRouteSpec`**。

收益：
- 调整出口节点、切换主备权重或轮换中继密钥时，只推送 `ServiceUpdate(TunnelRoute)`，入口监听端口**不重绑、存量连接不断流**；
- 同一隧道下的 N 条转发规则共享同一组 `PeerPool`（同一批 TLS + `RhMux` 物理载体），避免连接数膨胀；
- 增删改启停单条转发规则只下发 1 条 `TunnelForwardSpec` 到入口节点，**完全不触动中转与出口节点**。

---

## 3. 数据库 Schema 设计（`migrations/0006_direct_tunnels.sql`）

遵循 [0001_init.sql](file:///Users/yii/Documents/mycode/rabbithole/migrations/0001_init.sql) 与 [db.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-server/src/db.rs) 约定（`PRAGMA foreign_keys=ON`、`INTEGER` Unix **毫秒级**时间戳 `db::now_ms()`、`CHECK` 约束、外键约束）：

```sql
-- 1. 扩展 clients 表：节点作为直连隧道端点时的网络与端口池配置
ALTER TABLE clients ADD COLUMN public_ipv4 TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN public_ipv6 TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN intranet_ip TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN listen_ip TEXT NOT NULL DEFAULT '0.0.0.0';
-- 支持单段或多段逗号分隔（复用 rh_core::net::PortsRange），如 "10000-60000" 或 "20000-25000,30000-35000"
ALTER TABLE clients ADD COLUMN port_range TEXT NOT NULL DEFAULT '';
ALTER TABLE clients ADD COLUMN port_alloc_mode TEXT NOT NULL DEFAULT 'sequential'
  CHECK (port_alloc_mode IN ('sequential','random'));
ALTER TABLE clients ADD COLUMN allow_private_egress INTEGER NOT NULL DEFAULT 0
  CHECK (allow_private_egress IN (0,1));

-- 2. 直连隧道主表（无计费倍率、无配额超限自动暂停）
CREATE TABLE direct_tunnels (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  name                  TEXT NOT NULL UNIQUE,
  enabled               INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
  protocol              TEXT NOT NULL DEFAULT 'tls'
                        CHECK (protocol IN ('tls','quic','kcp','ws','wss','tcp')),
  ip_preference         TEXT NOT NULL DEFAULT 'auto'
                        CHECK (ip_preference IN ('auto','v4','v6')),
  use_compression       INTEGER NOT NULL DEFAULT 0 CHECK (use_compression IN (0,1)),
  allow_private_targets INTEGER NOT NULL DEFAULT 0 CHECK (allow_private_targets IN (0,1)),
  bandwidth_limit       TEXT NOT NULL DEFAULT '',            -- 隧道级限速（rh_core::BandwidthQuantity，如 "100MB"）
  runtime_status        TEXT NOT NULL DEFAULT 'pending'
                        CHECK (runtime_status IN ('running','pending','error','stopped')),
  runtime_message       TEXT NOT NULL DEFAULT '',
  remark                TEXT NOT NULL DEFAULT '',
  created_at            INTEGER NOT NULL,
  updated_at            INTEGER NOT NULL
);

-- 3. 隧道拓扑节点表（entry / middle / exit）
CREATE TABLE direct_tunnel_nodes (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  tunnel_id       INTEGER NOT NULL REFERENCES direct_tunnels(id) ON DELETE CASCADE,
  client_id       TEXT NOT NULL REFERENCES clients(id) ON DELETE RESTRICT,
  role            TEXT NOT NULL CHECK (role IN ('entry','middle','exit')),
  hop_index       INTEGER NOT NULL DEFAULT 0,   -- entry=0, middle=1..N, exit=999
  listen_port     INTEGER NOT NULL DEFAULT 0 CHECK (listen_port BETWEEN 0 AND 65535), -- middle/exit 生效
  port_auto       INTEGER NOT NULL DEFAULT 0 CHECK (port_auto IN (0,1)),
  connect_ip      TEXT NOT NULL DEFAULT '',     -- 显式覆盖上游拨号 IP（如专线/内网 IP）
  protocol        TEXT NOT NULL DEFAULT '',     -- 空则继承 direct_tunnels.protocol
  strategy        TEXT NOT NULL DEFAULT 'fifo'  -- 指向下一跳时的选路策略
                  CHECK (strategy IN ('fifo','round','rand','best_rtt')),
  auth_secret     TEXT NOT NULL DEFAULT '',     -- middle/exit 每端点独立 64 hex 密钥（API 永不回显）
  auth_secret_old TEXT NOT NULL DEFAULT '',     -- 密钥零中断轮换宽限期旧值
  auth_version    INTEGER NOT NULL DEFAULT 1,
  priority        INTEGER NOT NULL DEFAULT 0,   -- 同层排序权重（越小越优先，fifo 主备顺序）
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  UNIQUE (tunnel_id, client_id, role, hop_index)
);
CREATE INDEX idx_dt_nodes_tunnel ON direct_tunnel_nodes(tunnel_id);
CREATE INDEX idx_dt_nodes_client ON direct_tunnel_nodes(client_id);
-- 同节点上中继监听端口按 L4 协议（TCP vs UDP）与 bind_ip 细粒度判冲突（应用事务内统一调用 bind_conflicts），
-- 不加跨协议全局唯一索引，从而允许同节点上 tls(TCP) 与 quic(UDP) 复用同一端口号。

-- 4. 业务转发规则表（挂在隧道下）
CREATE TABLE direct_tunnel_forwards (
  id                  INTEGER PRIMARY KEY AUTOINCREMENT,
  tunnel_id           INTEGER NOT NULL REFERENCES direct_tunnels(id) ON DELETE CASCADE,
  name                TEXT NOT NULL,
  enabled             INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
  protocol            TEXT NOT NULL DEFAULT 'tcp+udp'
                      CHECK (protocol IN ('tcp','udp','tcp+udp')),
  listen_ip           TEXT NOT NULL DEFAULT '',      -- 空则使用节点默认 listen_ip
  listen_port         INTEGER NOT NULL CHECK (listen_port BETWEEN 1 AND 65535),
  port_auto           INTEGER NOT NULL DEFAULT 0 CHECK (port_auto IN (0,1)),
  remote_addrs        TEXT NOT NULL,                 -- JSON 数组: ["1.2.3.4:443", "example.com:443"]
  target_strategy     TEXT NOT NULL DEFAULT 'fifo'
                      CHECK (target_strategy IN ('fifo','round','rand')),
  proxy_proto_in      TEXT NOT NULL DEFAULT 'none' CHECK (proxy_proto_in IN ('none','v1','v2')),
  proxy_proto_out     TEXT NOT NULL DEFAULT 'none' CHECK (proxy_proto_out IN ('none','v1','v2')),
  bandwidth_limit     TEXT NOT NULL DEFAULT '',      -- 单规则限速，空则不另加规则桶
  max_conns           INTEGER NOT NULL DEFAULT 0 CHECK (max_conns >= 0),    -- 0 表示不限制（UDP 默认软封顶 4096）
  bytes_in            INTEGER NOT NULL DEFAULT 0 CHECK (bytes_in >= 0),     -- 累计入站字节（用户→目标）
  bytes_out           INTEGER NOT NULL DEFAULT 0 CHECK (bytes_out >= 0),    -- 累计出站字节（目标→用户）
  runtime_status      TEXT NOT NULL DEFAULT 'pending'
                      CHECK (runtime_status IN ('running','pending','bind_error','stopped')),
  runtime_message     TEXT NOT NULL DEFAULT '',
  remark              TEXT NOT NULL DEFAULT '',
  created_at          INTEGER NOT NULL,
  updated_at          INTEGER NOT NULL,
  UNIQUE (tunnel_id, name)
);
CREATE INDEX idx_dt_forwards_tunnel ON direct_tunnel_forwards(tunnel_id);
```

---

## 4. 端口分配与冲突校验机制

同时支持 **手工指定端口** 与 **在节点 `port_range` 内自动分配（顺序 / 随机）**，统一覆盖「入口转发端口」与「中继监听端口」。

### 4.1 端口范围解析

- 复用 [rh_core::net::PortsRange](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-core/src/net.rs) 解析 `clients.port_range`（逗号分隔多段，如 `"10000-20000,30000-35000"`），解析为升序去重后的区间列表。
- **范围约束语义**：
  - 节点配置了非空 `port_range`：手工指定与自动分配的端口**都必须**落在 `port_range` 内；
  - 节点 `port_range` 为空：手工指定允许 `1..=65535`；自动分配兜底使用默认安全段 `10000-60000`（避开特权端口与常见临时端口冲突区）。

### 4.2 跨实体统一冲突判定（同节点视角）

对任意目标节点 `client_id`，计算其当前已占用端口集合（按 L4 协议 `tcp` / `udp` 与 `bind_ip` 区分，调用 `rh_core::net::bind_conflicts`）：

1. **入口转发占用**：该节点作为 `entry` 参与的所有 `direct_tunnels` 下，全部 `direct_tunnel_forwards`（`tcp` 占 TCP、`udp` 占 UDP、`tcp+udp` 同时占 TCP+UDP）；
2. **中继监听占用**：该节点作为 `middle`/`exit` 的 `direct_tunnel_nodes.listen_port`（`tls`/`tcp`/`ws`/`wss` 占 TCP，`quic`/`kcp` 占 UDP）；
3. **Visitor 占用**：该节点上已有的 `visitors.bind_port`（`stcp`/`xtcp` 占 TCP，`sudp` 占 UDP）。

> **说明**：即使某条规则当前 `enabled = 0`，为了防止“暂停后再启用时被他人抢走端口”，已落库的规则端口默认仍视为已占用（与数据库唯一约束及运维预期一致）。

### 4.3 入口转发端口分配流程（手工 + 自动）

创建或修改 `DirectTunnelForward` 时，服务端在进程级端口分配锁 + SQLite 写事务内原子执行：

1. 查出目标 `tunnel_id` 的**全部入口节点** `E = [e_1, ..., e_k]`。
2. **手工模式**（请求指定 `listen_port > 0` 且 `port_auto = false`）：
   - 校验 `listen_port` 落在每个 `e_i` 的允许范围内；
   - 校验 `listen_port` 在每个 `e_i` 上与已占用集合无 `bind_conflicts` 冲突；任一入口冲突即返回 `409 Conflict` 并指明具体冲突节点与来源。
3. **自动分配模式**（请求未填 `listen_port` / `listen_port == 0` 或显式 `port_auto = true`）：
   - 确定分配策略 `mode`：优先取请求参数 `port_alloc`（`"sequential"` | `"random"`），未传则取首入口节点的 `clients.port_alloc_mode`（默认 `sequential`）；
   - 计算所有入口节点 `E` 的有效端口范围**交集** `R_common`（交集为空直接返回 `400`，提示调整入口节点 `port_range`）；
   - 合并所有入口节点在目标协议上的已占用端口并集 `U_busy`；
   - **`sequential`（顺序分配）**：在 `R_common \ U_busy` 中取**最小可用端口**；
   - **`random`（随机分配）**：计算 `R_common` 总容量，优先做最多 64 次均匀随机探针（避免大区间 O(N) 展开），命中空闲即返回；若区间高负载未命中，再回退为对 `R_common \ U_busy` 的紧凑扫描并随机抽取。
   - 若无任何空闲端口，返回 `409 Conflict`（`no available port in port_range`）。
4. **中继端口自动分配**（创建/编辑隧道的 `middle`/`exit` 节点）：
   - 请求中某 `middle`/`exit` 节点未填 `listen_port` 或填 `0` 时，按同样算法从该单节点的 `port_range` 自动分配并置 `port_auto = 1`。
5. **隧道拓扑变更时的端口复核**：
   - 往已有隧道**新增入口节点**时，事务内检查该隧道名下全部 `direct_tunnel_forwards` 的 `listen_port` 在新入口节点上是否满足范围和无冲突；若冲突则返回冲突规则列表拒绝变更，避免静默把已有规则打挂。
6. **远端客户端 `BindError` 处理原则**：
   - 若客户端主机上该端口被非 `rabbithole` 的外部进程占用，客户端通过 `ApplyResult` 回报 `bind_error`（带具体错误原因），服务端更新 `runtime_status = 'bind_error'` 并写入事件日志；
   - **不静默自动换端口**（避免已分发给外部用户的接入端口意外飘移）；对 `port_auto = 1` 的规则，提供显式 API `POST /api/direct-forwards/{id}/reallocate-port`（排除当前失败端口重新分配并下发）。

---

## 5. 协议设计（`rh-protocol`）

### 5.1 控制面扩展（`rh-server ↔ rh-client`）

#### (1) `Hello` 能力协商（[message.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-protocol/src/message.rs)）
- `Hello.capabilities` 新增 `"direct_tunnel"`。
- `Hello` 新增可选字段 `#[serde(default, skip_serializing_if = "Vec::is_empty")] pub reported_ips: Vec<String>`（仅作控制台展示/填表建议，不覆盖管理员显式配置）。

#### (2) `SyncEntity` 新增三个变体

新建 `crates/rh-protocol/src/tunnel.rs`，在 `SyncEntity` 追加：

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum SyncEntity {
    Proxy(Box<ProxySpec>),
    Visitor(VisitorSpec),
    #[serde(rename = "relay_listener")]
    RelayListener(Box<RelayListenerSpec>),
    #[serde(rename = "tunnel_route")]
    TunnelRoute(Box<TunnelRouteSpec>),
    #[serde(rename = "tunnel_forward")]
    TunnelForward(Box<TunnelForwardSpec>),
}
```

三个下发实体定义：

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TunnelTransport {
    Tls,  // 默认
    Quic,
    Kcp,
    Ws,
    Wss,
    Tcp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TunnelNodeRole {
    Middle,
    Exit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteStrategy {
    Fifo,
    Round,
    Rand,
    BestRtt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ForwardProto {
    Tcp,
    Udp,
    #[serde(rename = "tcp+udp")]
    TcpUdp,
}

/// 出口 / 中转客户端：监听上游直连载体
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RelayListenerSpec {
    pub id: u64,                     // direct_tunnel_nodes.id
    pub tunnel_id: u64,
    pub role: TunnelNodeRole,
    pub enabled: bool,
    pub listen_addr: String,         // "0.0.0.0" / "::" / 指定 IP
    pub listen_port: u16,
    pub transport: TunnelTransport,
    pub auth_secret: String,         // 64 hex，当前有效密钥
    #[serde(default)]
    pub auth_secret_old: String,     // 非空时接受旧密钥（零中断轮换窗）
    pub allow_private_targets: bool, // 仅 exit 生效，服务端已与 clients.allow_private_egress 取交集
    #[serde(default)]
    pub next_route_id: Option<u64>,  // Middle 指向本机 TunnelRouteSpec.id；Exit 为 None
}

/// 入口 / 中转客户端：指向下一跳的候选池与隧道级限速
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TunnelRouteSpec {
    pub id: u64,                     // = tunnel_id（每节点每隧道至多 1 条出向路由）
    pub tunnel_id: u64,
    pub enabled: bool,
    pub strategy: RouteStrategy,
    pub fail_timeout_s: u64,         // 默认 60
    pub max_fails: u32,              // 默认 1
    pub retries: u32,                // 默认 = (peers.len() - 1).min(3)
    pub use_compression: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<String>, // 隧道级限速（例如 "100MB"）
    pub peers: Vec<PeerTarget>,      // 按 priority 升序排列
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerTarget {
    pub node_id: u64,
    pub addr: String,                // 服务端已解析的 "ip:port"（IPv6 带方括号）
    pub transport: TunnelTransport,
    pub auth_secret: String,         // 与下游 RelayListenerSpec.auth_secret 配对
    #[serde(default)]
    pub pool_carriers: u16,          // 0/1 = 单载体；Phase 3 开放多载体池
}

/// 入口客户端：业务端口监听 + 规则级限速与并发上限
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TunnelForwardSpec {
    pub id: u64,                     // direct_tunnel_forwards.id
    pub tunnel_id: u64,
    pub route_id: u64,               // 关联本机 TunnelRouteSpec.id
    pub name: String,
    pub enabled: bool,
    pub protocol: ForwardProto,
    pub bind_addr: String,
    pub bind_port: u16,
    pub remote_addrs: Vec<String>,
    pub target_strategy: RouteStrategy, // 仅使用 Fifo / Round / Rand
    pub proxy_proto_in: ProxyProto,
    pub proxy_proto_out: ProxyProto,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bandwidth_limit: Option<String>, // 规则级限速
    pub max_conns: u32,              // 0 = 不限制
}
```

#### (3) 新增控制面帧类型（[frame.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-protocol/src/frame.rs)）

| 帧常量 | 值 | 方向 | 载荷 |
|---|---|---|---|
| `TUNNEL_TRAFFIC_REPORT` | `0x0014` | C→S | `TunnelTrafficReport { seq, items: Vec<ForwardTrafficDelta { forward_id, delta_in, delta_out, active_conns }> }` |
| `TUNNEL_PROBE_REPORT` | `0x0015` | C→S | `TunnelProbeReport { request_id, results: Vec<ProbeHopResult> }` |
| `TUNNEL_DIAGNOSE` | `0x0115` | S→C | `TunnelDiagnose { request_id, tunnel_id, target_addr, timeout_ms }` |

> `ApplyResult` 扩展：向后兼容追加可选字段 `#[serde(default, skip_serializing_if = "Option::is_none")] pub entity: Option<String>`（旧客户端缺省为 `None`，仍走既有 proxy 分支）；新实体（含成功与失败）统一填写 `entity: Some("relay_listener" | "tunnel_route" | "tunnel_forward")` 与 `service_id: Some(spec.id)`，服务端 `on_apply_result` 先按 `entity` 分流，杜绝与 `proxies.id` 碰撞及 `bind_error` 全量 `ServiceSync` 风暴。

---

### 5.2 客户端直连面协议（`Upstream rh-client ↔ Downstream rh-client`）

复用 RHTP 11B 帧头与 `read_frame`/`write_frame`，使用独立 `0x0200` 号段：

| 帧常量 | 值 | 方向 | 阶段 | 说明 |
|---|---|---|---|---|
| `PEER_HELLO` | `0x0201` | Up→Down | 0 号握手流 | `{ tunnel_id, version: 1, client_id, carrier_index }` |
| `PEER_CHALLENGE` | `0x0202` | Down→Up | 0 号握手流 | `{ nonce: String }`（32B CSPRNG hex） |
| `PEER_AUTH` | `0x0203` | Up→Down | 0 号握手流 | `{ auth: String }` = `HMAC-SHA256(auth_secret, "rh-peer-v1:" + tunnel_id + ":" + nonce)` |
| `PEER_AUTH_ACK` | `0x0204` | Down→Up | 0 号握手流 | `{ ok, error_code, heartbeat_interval_s }` |
| `PEER_CERT` | `0x0205` | Down→Up | 0 号握手流（仅 `tls`/`wss`/`quic`） | `{ nonce_b64, cert_der_b64 }`，AEAD 封装下游叶子证书 DER |
| `PEER_PING` / `PEER_PONG` | `0x0206` / `0x0207` | 双向 | 0 号握手流 | 载体保活与 RTT 采样（`{ ts_ms }`） |
| `PEER_OPEN_STREAM` | `0x0210` | Up→Down | 每条业务流首帧 | 打开一条 TCP 或 UDP 业务流，随后进入数据转发 |

#### 默认 TLS 载体建连与零配置防 MITM 握手时序

```mermaid
sequenceDiagram
    participant Up as 上游 rh-client (入口/中转)
    participant Down as 下游 rh-client (中转/出口)

    Note over Down: rh_transport::tls::generate_self_signed() 内存生成自签证书<br/>(零落盘，0-RTT 永久禁用: max_early_data_size = 0)
    Up->>Down: 1. TLS 建连 (ClientVerify::SecretVerified，记录对端实际叶子证书 DER)
    Note over Up,Down: 2. 升级为 RhMux（QUIC/KCP 直接用原生多流），开 0 号控制流
    Up->>Down: PEER_HELLO { tunnel_id, version: 1, client_id }
    Down->>Up: PEER_CHALLENGE { nonce (32B random hex) }
    Up->>Down: PEER_AUTH { hmac(auth_secret, "rh-peer-v1:" + tunnel_id + ":" + nonce) }
    Note over Down: 常量时间校验 HMAC：先验 auth_secret，不中且非空则验 auth_secret_old<br/>记录命中的 matched_secret；均不中立即关闭连接
    Down->>Up: PEER_AUTH_ACK { ok: true, heartbeat_interval_s: 15 }
    Down->>Up: PEER_CERT { sealed with HKDF(matched_secret, PEER_CERT_INFO) }
    Note over Up: 用本端 auth_secret 解密 PEER_CERT，与 TLS 握手实际叶子 DER 逐字节比对<br/>不一致立刻断连（首连即防 MITM，零证书配置）
    Note over Up,Down: 载体就绪入 PeerPool；0 号流持续运行 PEER_PING / PEER_PONG 保活与测 RTT
```

**密码学细节（扩展 [certprov.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-protocol/src/certprov.rs)）**：
- 提取内部参数化辅助函数 `seal_cert_with_info(info, aad, secret, nonce, cert_der)` 与 `open_cert_with_info(info, aad, secret, sealed)`；
- 既有 `seal_cert`/`open_cert` 继续使用 `INFO = b"rabbithole/tls-cert-provisioning/v1"`（零行为变化）；
- 新增 `seal_peer_cert`/`open_peer_cert`，使用独立域标签 `PEER_CERT_INFO = b"rabbithole/peer-tls-cert-provisioning/v1"`，且 AEAD AAD 同时绑定 `PEER_CERT_INFO || tunnel_id(be64) || challenge_nonce`，确保密文既无法跨控制面复用，也无法跨隧道或跨连接重放；
- **零落盘自签证书**：中继端在内存中调用 `rh_transport::tls::generate_self_signed()` 生成 `(cert_pem, key_pem)` 并用 `leaf_der_pem` 取出叶子 DER，显式构造 `TlsServerOptions { cert_pem: Some(..), key_pem: Some(..), persist_prefix: None }` 交给 `rh_transport::listen()`，避免只读容器 `EROFS`、并发 `create_new` 竞态与 `leaf_der_of` 返回 `None`；
- **轮换兼容关键点**：下游用校验 `PEER_AUTH` 时命中的 `matched_secret`（新密钥或宽限期旧密钥）来加密 `PEER_CERT`，保证轮换窗口内尚持有旧密钥的上游重连也能通过证书核验，不出现短暂断流；
- 明文载体（`tcp` / `ws` / `kcp`）仍强制执行 `PEER_HELLO → PEER_CHALLENGE → PEER_AUTH → PEER_AUTH_ACK`，跳过 `PEER_CERT`，并在控制台显式提示“明文载体仅鉴权不加密”。

#### 每条业务流首帧 `PEER_OPEN_STREAM`

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerOpenStream {
    pub tunnel_id: u64,
    pub forward_id: u64,
    pub proto: StreamProto,          // Tcp | Udp
    pub target_addr: String,         // 入口已按 target_strategy 选定的 "host:port"
    #[serde(default)]
    pub src_addr: String,            // 用户真实来源 "ip:port"（日志与 PROXY protocol）
    #[serde(default)]
    pub flags: u8,                   // bit0: COMPRESSED (复用 forward_flags::COMPRESSED)
    #[serde(default)]
    pub proxy_proto_out: ProxyProto,
    pub hop_ttl: u8,                 // 初始 8；每个 Middle 转发前减 1，== 0 立即拒连防环路
}
```

- **TCP 流**：入口在 mux stream 上写入 `PEER_OPEN_STREAM` 后**不等 ACK**，直接进入双向裸字节流转发（省 1 RTT）；若出口拨号失败或 SSRF 拦截，直接关闭/RST 该 stream。
- **UDP 流**：入口按 `(forward_id, user_src_addr)` 维护 UDP 会话表（默认空闲 TTL 30s），首包触发在 `PeerPool` 上开一条 `proto = Udp` 的 mux stream，写 `PEER_OPEN_STREAM` 后收发既有二进制 `UDP_PACKET` 帧（复用 `rh_protocol::message::udp_packet` 与 [udpchan.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-client/src/udpchan.rs) 的批写优化）；出口为每个流绑定独立本地 UDP socket 转发至解析后的目标地址，确保多用户源端口严格隔离不串包。

---

## 6. 客户端数据面设计（`rh-client`）

在 `crates/rh-client/src/` 新增 `tunnel/` 子模块，`Arc<TunnelRuntime>` 由 `rh-client/src/main.rs` 进程级持有并传入 `session::connect_and_run`（而非绑定在每次重连重建的 `ClientSession` 生命周期内）：控制面瞬态断线时不销毁存量直连监听与连接池，重连后由 `ServiceSync` 幂等收敛；仅在收到致命拒绝（`CLIENT_DISABLED` / `AUTH_FAILED`）或进程退出信号时优雅清理全部直连资源。

```text
crates/rh-client/src/tunnel/
├── mod.rs        # TunnelRuntime：统一管理 listener / route / forward 三表与按实体串行化启停
├── auth.rs       # PEER_HELLO / CHALLENGE / AUTH / CERT 双向握手与保活
├── listener.rs   # RelayListenerSpec：accept → 握手 → RhMux → accept_stream → SSRF 校验 → 拨目标 / 转下一跳
├── pool.rs       # PeerPool：下游多候选常驻连接池、故障熔断、选路策略、单请求内重试、热更新排空
├── forward.rs    # TunnelForwardSpec：入口 TCP/UDP 监听、双桶限速、并发信号量、PROXY protocol、字节计数
├── ssrf.rs       # 出口目标 DNS 解析 + 私网/回环/元数据/IPv4-mapped IPv6 拦截
└── stats.rs      # 每规则原子流量计数、10s 周期上报 TUNNEL_TRAFFIC_REPORT 与响应 TUNNEL_DIAGNOSE
```

### 6.1 `TunnelRuntime` 与配置同步并发安全

参考 [session.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-client/src/session.rs) 与 [visitor_run.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-client/src/visitor_run.rs) 的并发教训：

- `ServiceSync` 的全量同步与紧随其后的 `ServiceUpdate` / `ServiceRemove` 不能并发启停同一实体。
- `TunnelRuntime` 为三类实体分别维护 **按 ID 分片的串行化锁 / 代次号（generation）+ `CancellationToken` + 退出闩锁（`watch::channel`）**：
  - 同端口配置更新时，必须等旧 listener 任务通过退出闩锁确认已彻底释放端口后，再执行新 `bind`；
  - `TunnelForwardSpec` 仅从 `TunnelRuntime.routes` 动态读取最新 `Arc<RouteHandle>`，因此 `TunnelRouteSpec` 热更新时**零中断、不重启任何入口 listener**；
  - `RelayListenerSpec` 更新时，若 `listen_addr` / `listen_port` / `transport` 未变（例如仅轮换 `auth_secret` 或切换 `allow_private_targets`），直接原子替换运行中 listener 的共享配置（`ArcSwap` / `RwLock`），**不重启监听端口、不断开存量载体**。

### 6.2 `PeerPool` 选路、熔断与热更新

- **选路策略**：
  - `fifo`：按 `priority` 顺序选择首个未熔断候选；
  - `round`：原子游标在未熔断候选中轮询；
  - `rand`：在未熔断候选中随机选取；
  - `best_rtt`：按 0 号流 `PEER_PING`/`PEER_PONG` 持续维护的 EWMA RTT 选择最优候选（所有候选尚未完成首次采样时退化为 `fifo`）。
- **单次连接内故障转移（Failover）**：
  - `open_stream_with_retry()` 拿到候选后尝试开流（若该候选尚无活跃载体则先按有界超时 5s 拨号握手）；
  - 失败时递增该候选的连续失败计数，达到 `max_fails` 标记熔断 `fail_timeout_s` 秒，并在本次请求内**立刻排除已失败候选**、尝试下一个健康候选，最多重试 `retries` 次；
  - 若所有候选均不可用，**严格拒绝用户连接**（Strict Chain，绝不直连目标）。
- **热更新无损复用**：
  - 收到新的 `TunnelRouteSpec` 时按 `(node_id, addr, transport, auth_secret)` 比对新旧 `peers`：
    - 未变更的 peer 继续复用现有已建好的 `RhMux` 载体，零断流；
    - 仅 `auth_secret` 变更的 peer 在后台异步建立新密钥载体，就绪后原子替换并让旧载体随存量流自然排空关闭；
    - 被移除的 peer 停止分配新流，存量流结束后优雅退出。

### 6.3 流量统计与双桶带宽限速

- **不限速快路径零退化**：入口 TCP 转发将 `TcpStream::into_split()` 包装轻量无锁 `CountedReadHalf`/`CountedWriteHalf`（每读写执行 `AtomicU64::fetch_add(n, Ordering::Relaxed)`），直接调 `rh_transport::mux::mux_relay_split`（支持可选双桶限速与 `CancellationToken` 取消，无限速时保持零拷贝无锁拆半快路径）；中转节点（`Middle`）两端均为 `RhMuxStream` 时直接复用 `rh_transport::mux::mux_relay_mux` 零拷贝直通。
- **双桶限速协同**：
  - 隧道桶：`Arc<rh_core::TokenBucket>` 挂在 `RouteHandle` 上（所有引用该隧道的入口规则共享）；
  - 规则桶：`Arc<rh_core::TokenBucket>` 挂在 `ForwardHandle` 上（该规则所有 TCP/UDP 连接共享）；
  - 解析配置均调用 `rh_core::bandwidth::BandwidthQuantity::parse`；解析失败时记录告警并拒绝静默放行；
  - 启用任一桶时，每次泵出 `n` 字节前按「规则桶 → 隧道桶」顺序调用 `TokenBucket::acquire_reserved(n)`（支持取消退还，避免连接中途断开造成令牌黑洞）；
  - 限速统一按**上下行双向共享速率上限**（与现有 `proxies` 语义完全一致）。
- **并发连接数限制**：
  - `max_conns > 0` 时，为每条 `TunnelForwardSpec` 创建 `Arc<tokio::sync::Semaphore::new(max_conns)>`；TCP accept / 新 UDP 会话尝试 `try_acquire_owned()`，满额立即拒连并记录节流告警日志。
- **统计周期上报（`stats.rs`）**：
  - 后台定时器每 10s 扫描所有 `ForwardHandle`，对每条规则原子 `swap(0, AcqRel)` 取出自上次上报后的增量 `(delta_in, delta_out)` 与当前 `active_conns`，仅当有流量增量或活跃连接数变化时打包发送 `TUNNEL_TRAFFIC_REPORT`；
  - 规则被移除或客户端优雅退出前执行一次最终 flush，减少末尾几秒统计误差。

### 6.4 出口 SSRF 防护与 DNS Rebinding 防御（`ssrf.rs`）

当 `RelayListenerSpec.allow_private_targets == false`（默认）时：

1. 出口端先校验目标端口 `!= 0` 并解析 `target_addr`（支持 `ip:port` 与 `domain:port`）；
2. 对解析结果中的所有 `SocketAddr`，先调用 `ip.to_canonical()`（防止 `::ffff:127.0.0.1` 绕过 IPv4 检查），逐一拦截以下网段：
   - IPv4：`0.0.0.0/8`、`127.0.0.0/8`、`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`、`169.254.0.0/16`（含云元数据 `169.254.169.254`）、`100.64.0.0/10`（CGNAT）、`192.0.0.0/24`、`198.18.0.0/15`、多播 `224.0.0.0/4`、保留/广播 `240.0.0.0/4`；
   - IPv6：`::`、`::1`、`fc00::/7`（ULA）、`fe80::/10`（链路本地）、`ff00::/8`（多播）、`64:ff9b::/96` & `64:ff9b:1::/48`（NAT64）、`::ffff:0:0:0/96`（IPv4-translated）、`2002::/16`（6to4）、`2001::/32`（Teredo）、`100::/64`（丢弃前缀）；
3. 过滤出通过校验的 `SocketAddr` 后，**直接用该 `SocketAddr` 建连**（不再把域名二次交给 OS 解析），彻底阻断 DNS Rebinding；若无任何合法地址则立即拒连并记审计日志。

---

## 7. 服务端控制面编排（`rh-server`）

新增 `crates/rh-server/src/direct_tunnel.rs`，并在 `db.rs`、`control.rs`、`state.rs`、`api.rs` 中接入。

### 7.1 生命周期互斥与拓扑校验

- **隧道生命周期锁**：按 `tunnel_id` 升序加锁（防止并发修改/删除或转发规则跨隧道迁移时产生死锁与下发乱序）；端口分配加独立互斥锁并与 SQLite 事务协同。
- **保存前强校验**：
  1. 至少 1 个 `entry`、至少 1 个 `exit`；
  2. **DAG 无环校验**：同一 `client_id` 不可在同一隧道的不同角色/不同 `hop_index` 重复出现；总跳数 ≤ 8（与 `hop_ttl = 8` 对齐）；
  3. **客户端能力校验**：若所选节点当前在线且 `capabilities` 不含 `"direct_tunnel"`，直接拒绝并返回版本过旧提示；
  4. **地址可达性校验**：对相邻两跳的每对 `(from, to)` 调用 `resolve_dial_addr(from, to, ip_preference, connect_ip)`，无法算出合法目标 IP 时拒绝保存；
  5. **私网出口双保险**：仅当 `clients.allow_private_egress == 1` **且** `direct_tunnels.allow_private_targets == 1` 时，才向该出口下发 `allow_private_targets = true`；
  6. **限速语法校验**：非空 `bandwidth_limit` 必须通过 `BandwidthQuantity::parse` 且 `> 0`。

### 7.2 拨号地址选路规则（`resolve_dial_addr`）

优先级由高到低：
1. 节点拓扑记录显式填了 `connect_ip`（如跨机房专线/内网 IP）→ 直接使用；
2. 否则按隧道 `ip_preference`：
   - `v4`：目标 `public_ipv4` → `intranet_ip` → `public_ipv6`；
   - `v6`：目标 `public_ipv6` → `public_ipv4`；
   - `auto`（默认）：同栈优先（双方有 v4 选 v4，双方有 v6 选 v6），其次跨栈兜底，最后 `intranet_ip`。

### 7.3 两阶段下游优先下发与离线自愈

创建或修改隧道在 DB 事务提交（同事务生成每端点 64 hex `auth_secret` 并递增相关客户端 `config_revision`）后，按**下游优先**顺序推送增量消息：

1. **阶段 1（Exit 节点）**：推送 `ServiceUpdate(RelayListener)`，有界等待 `ApplyResult`（默认 5s）；
2. **阶段 2（Middle 节点，按 `hop_index` 从大到小倒推）**：推送 `ServiceUpdate(RelayListener)` + `ServiceUpdate(TunnelRoute)`；
3. **阶段 3（Entry 节点）**：推送 `ServiceUpdate(TunnelRoute)` + 该隧道下全部 `enabled = 1` 的 `ServiceUpdate(TunnelForward)`。

**离线 / 超时自愈**：
- 任一节点离线或 ACK 超时不回滚 DB，将隧道 `runtime_status` 置为 `pending` 并记录待同步节点名；
- 该节点重新上线认证后，在既有 `ServiceSync` 全量同步中一并下发其所有 enabled 的 `RelayListener` / `TunnelRoute` / `TunnelForward`（同样按 `RelayListener → TunnelRoute → TunnelForward` 顺序排列在 `entities` 列表中），客户端应用完成后回 `ApplyResult` 自动将状态收敛为 `running`。

### 7.4 零中断凭据轮换（双密钥过渡窗）

触发 `POST /api/direct-tunnels/{id}/rotate-secrets`：
1. 为该隧道所有 `middle`/`exit` 节点生成新 `auth_secret`，旧值移入 `auth_secret_old`，`auth_version += 1`；
2. 先推送 `ServiceUpdate(RelayListener)` 到下游（此时下游同时接受新旧密钥，并用命中的密钥封装 `PEER_CERT`）；
3. 再推送 `ServiceUpdate(TunnelRoute)` 到上游（上游异步用新密钥建新载体并自然排空旧载体）；
4. 60s 宽限期后后台任务携带 `target_auth_version` 以 `WHERE id = ?1 AND auth_version = ?2` 条件清空 `auth_secret_old` 并再同步一次下游 `RelayListener`（防止 60s 内再次轮换被提前清空过渡窗）。

### 7.5 流量汇总落库与指标

- 服务端收到 `TUNNEL_TRAFFIC_REPORT` 后：
  - 校验该 `forward_id` 所属隧道的 `entry` 节点确为当前 `client_id`（防跨客户端伪造上报）；
  - 更新内存态实时统计（`active_conns`、近 10s 速率 bps，供 UI 与 `/metrics` 暴露 `rabbithole_direct_forward_bytes_total` / `rabbithole_direct_forward_active_conns`）；
  - 写入内存增量缓冲队列（限制单帧 `items.len() <= 1024`，累加按 `i64::MAX` 饱和截断），由后台任务每 15s 批量 `UPDATE direct_tunnel_forwards SET bytes_in = MIN(bytes_in + ?, 9223372036854775807), bytes_out = MIN(bytes_out + ?, 9223372036854775807) WHERE id = ?` 合并落盘；`reset-traffic` 同步清空内存增量缓冲并递增 `reset_epoch`。

---

## 8. REST API、权限位、控制台与 CLI 设计

### 8.1 API Key 权限位扩展（[api.rs](file:///Users/yii/Documents/mycode/rabbithole/crates/rh-server/src/api.rs#L273-L305)）

遵循既有「偶读奇写」位模型（当前用到 `CERTS_W = 1 << 13`）：

```rust
pub const TUNNELS_R: u32 = 1 << 14; // 16384
pub const TUNNELS_W: u32 = 1 << 15; // 32768

pub const READ_MASK: u32 = 0x5555;  // 原 0x1555 | (1 << 14)
pub const WRITE_MASK: u32 = 0xAAAA; // 原 0x2AAA | (1 << 15)
pub const OPS: u32 = READONLY | CLIENTS_W | SERVICES_W | VISITORS_W | TUNNELS_W;
pub const FULL: u32 = READ_MASK | WRITE_MASK; // 0xFFFF
```

同步扩展 `scope_bits_align_with_masks` 单元测试钉死新位与掩码对齐。

### 8.2 REST API 路由表

| 方法与路径 | 所需 Scope | 说明 |
|---|---|---|
| `PUT /api/clients/{id}` | `CLIENTS_W` | 扩展编辑 `public_ipv4`/`public_ipv6`/`intranet_ip`/`listen_ip`/`port_range`/`port_alloc_mode`/`allow_private_egress` |
| `GET /api/direct-tunnels` | `TUNNELS_R` | 列出所有直连隧道（含节点拓扑、规则数、聚合流量、运行状态，**不含 `auth_secret`**） |
| `POST /api/direct-tunnels` | `TUNNELS_W` | 创建隧道（`middle`/`exit` 节点 `listen_port` 可手填或传 `0` 自动分配） |
| `GET / PUT / DELETE /api/direct-tunnels/{id}` | `TUNNELS_R` / `TUNNELS_W` | 查询 / 更新拓扑与参数 / 删除隧道（级联移除下属规则并通知各节点 `ServiceRemove`） |
| `POST /api/direct-tunnels/{id}/enable` \| `/disable` | `TUNNELS_W` | 启停整条隧道 |
| `POST /api/direct-tunnels/{id}/redeploy` | `TUNNELS_W` | 重新下发全部相关节点配置 |
| `POST /api/direct-tunnels/{id}/rotate-secrets` | `TUNNELS_W` | 零中断双密钥轮换 |
| `POST /api/direct-tunnels/{id}/diagnose` | `TUNNELS_W` | 分段链路诊断（入口→中转→出口→目标 RTT 与连通性，受 SSRF 与限频约束） |
| `GET /api/direct-forwards` | `TUNNELS_R` | 列出转发规则（支持 `?tunnel_id=` 过滤，附实时速率与活跃连接数） |
| `POST /api/direct-forwards` | `TUNNELS_W` | 创建规则（支持手工 `listen_port` 或 `port_auto: true` + `port_alloc: "sequential" \| "random"`） |
| `GET / PUT / DELETE /api/direct-forwards/{id}` | `TUNNELS_R` / `TUNNELS_W` | 查看 / 编辑（支持改端口、改限速、跨隧道迁移）/ 删除规则 |
| `POST /api/direct-forwards/{id}/enable` \| `/disable` | `TUNNELS_W` | 启停单条规则 |
| `POST /api/direct-forwards/{id}/reallocate-port` | `TUNNELS_W` | 为 `port_auto = 1` 规则重新分配端口（用于处理客户端 `bind_error`） |
| `POST /api/direct-forwards/{id}/reset-traffic` | `TUNNELS_W` | 清零单条规则累计流量 |

### 8.3 控制台 UI（`console/`）与 `rhctl` CLI

- **控制台**：
  - `pages/clients`：编辑节点抽屉新增「中转节点网络配置」折叠区（公网 v4/v6、内网 IP、端口范围 `port_range`、默认分配策略、私网出站开关）；
  - 侧边栏新增 **「直连隧道」**（`pages/tunnels`）：拓扑构建器（入口 / 可选中间跳 / 出口、默认 TLS 与载体选择、中继端口手工/自动切换、隧道限速、状态徽章、一键诊断、密钥轮换）；
  - 侧边栏新增 **「隧道转发」**（`pages/forwards`）：关联隧道、监听端口（手工 / 顺序自动 / 随机自动，遇 `bind_error` 提供一键重分配按钮）、多目标地址列表、单规则限速/最大连接数、实时速率与累计流量展示。
- **CLI（`cli/rhctl`）**：
  - `rhctl tunnel list|get|create|update|delete|enable|disable|rotate-secrets|diagnose`
  - `rhctl forward list|get|create|update|delete|enable|disable|reallocate-port|reset-traffic`

---

## 9. 分阶段实施路线与验收标准

### Phase 1：单跳 MVP 闭环（`Entry → Exit` + 默认 TLS + 端口手工/自动分配 + 多规则复用）

- **交付内容**：
  1. `migrations/0006_direct_tunnels.sql` 及 `crates/rh-server/src/db.rs` 对应 CRUD 与迁移测试；
  2. `crates/rh-protocol/src/tunnel.rs`、`frame.rs`、`message.rs`、`certprov.rs`（`PEER_CERT_INFO` 域分离）；
  3. `crates/rh-client/src/tunnel/`（`mod.rs`、`auth.rs`、`listener.rs`、`pool.rs`、`forward.rs`、`ssrf.rs`）：单跳直连（默认 `tls` + `quic`/`kcp`/`ws`/`wss`/`tcp`、`RhMux` + `mux_relay` 零拷贝、TCP + UDP、SSRF 防护、严格模式）；
  4. `crates/rh-server/src/direct_tunnel.rs`、`control.rs`、`api.rs`：单跳隧道与规则 CRUD、手工/顺序/随机端口分配与跨表冲突校验、两阶段下发、离线 `ServiceSync` 自愈、API Key `TUNNELS_R`/`TUNNELS_W`。
- **验收门禁**：
  - 单测：`PEER_CERT` 防 MITM 负向测试（篡改证书必断连）、SSRF 拦截（含 `::ffff:127.0.0.1` / 私网 / `169.254.169.254`）、端口分配（手工/顺序/随机/多入口交集/跨 `visitors` 冲突）、`scope_bits_align_with_masks`、防孤儿监听器启停；
  - 新增本机多进程 E2E `tests/e2e-direct-tunnel.sh`：验证 `rh-server` 零数据面转发（断开控制面后存量直连数据仍持续传输）、单条 TLS 隧道复用多条 TCP/UDP 规则、自动端口分配、出口重启自动重连、错密钥必拒连；
  - 质量门全绿：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`ulimit -n 10240 && cargo test --workspace`、Windows `std::os::fd|unix` 门控检查。

### Phase 2：高可用、流量统计、带宽限速与完整管理面

- **交付内容**：
  1. 多出口故障转移与负载均衡（`fifo` / `round` / `rand`、`max_fails` + `fail_timeout` + `retries` 单次连接内切备）；
  2. 双桶带宽限速（隧道桶 + 规则桶，复用 `TokenBucket`）、最大并发连接数 `max_conns`、PROXY protocol 进/出透传；
  3. `TUNNEL_TRAFFIC_REPORT` 10s 周期上报、服务端批量落库、Prometheus 指标与 `TUNNEL_DIAGNOSE` 分段诊断；
  4. 零中断双密钥轮换（`rotate-secrets`）；
  5. `console/` 节点网络配置 + 直连隧道 + 隧道转发完整页面；`cli/rhctl` 子命令。
- **验收门禁**：
  - E2E 覆盖：kill 主出口后自动无缝切备出口、限速精度验证、双密钥轮换窗口无断流、流量统计准确落库、`bind_error` 显式上报与 `reallocate-port` 恢复；
  - 前端 `console/`（`typecheck` / `lint` / `test` / `build`）与 `cli/rhctl` Go 三道门（含 `windows/amd64`、`linux/amd64`、`linux/arm64` 交叉编译）全绿。

### Phase 3：多跳链（`A → B → C`）、智能选路与性能基准

- **交付内容**：
  1. 激活 `role = middle` 多跳中继转发与 `hop_ttl` 防环路验证；
  2. `PEER_PING`/`PEER_PONG` 持续 RTT 采样驱动 `best_rtt` 自动优选出口；
  3. `PeerPool` 接入多载体弹性池（复用 `YamuxMultiplexerPool`）并在三机 10GbE 环境下补充直连吞吐/CPU/RSS 对比基准。
