<div align="center">

# 🐇 RabbitHole

**高性能、带现代 Web 控制台的自托管内网穿透平台**

用 Rust 构建 · 单二进制开箱即用 · 客户端零配置热更新 · 比 frp 更快的下一代端口转发方案

[![Release](https://img.shields.io/github/v/release/xbclub/rabbithole?style=flat-square&color=blue)](https://github.com/xbclub/rabbithole/releases)
[![CI](https://img.shields.io/github/actions/workflow/status/xbclub/rabbithole/ci.yml?style=flat-square&label=CI)](https://github.com/xbclub/rabbithole/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/xbclub/rabbithole?style=flat-square&color=green)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-stable-orange?style=flat-square&logo=rust)](Cargo.toml)
[![Docker](https://img.shields.io/badge/Docker-amd64%20%7C%20arm64-2496ED?style=flat-square&logo=docker)](https://github.com/xbclub/rabbithole/pkgs/container/rabbithole-server)

[快速开始](#-3-分钟快速开始) · [核心特性](#-核心特性) · [界面预览](#️-界面预览) · [性能实测](#-性能实测) · [高延迟优化](#-高延迟公网服务器优化建议) · [CLI 与 AI 集成](#️-cli-与-ai-agent-集成) · [文档索引](#-文档索引)

<br />

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/screenshots/console-shadcn/22-overview-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="docs/screenshots/console-shadcn/02-overview-light.png" />
  <img alt="RabbitHole Web Console Overview" src="docs/screenshots/console-shadcn/02-overview-light.png" width="92%" />
</picture>

</div>

---

## 💡 为什么选择 RabbitHole？

传统的内网穿透工具（如 frp）需要在每一台内网机器上手写并维护 `frpc.toml`——每新增一个端口映射或改一条域名规则，都要登录内网机器修改配置并重启服务。

**RabbitHole 把所有规则收口到服务端集中管理**：

1. **客户端零配置文件**：在内网机器上粘贴一条命令接入后，再也不需要碰客户端配置；
2. **规则可视化热更新**：在 Web 控制台或 `rhctl` CLI 中随时增删改转发规则，秒级推送生效，无需重启客户端；
3. **单二进制开箱即用**：内置 React 19 + shadcn/ui 控制台与 SQLite，无数据库、无 Redis 等外部依赖；
4. **Rust 极致性能**：基于 Linux `splice` 零拷贝与多载体自适应复用，单流吞吐领先 frp **+35.9%**，建连速率达 **2.07×**，往返延迟开销降低 **43%**。

### RabbitHole vs frp

| 对比维度 | 🐇 RabbitHole | frp |
| :--- | :--- | :--- |
| **规则管理方式** | Web 控制台 / CLI 集中管理，**实时热更新** | 需登录各内网节点修改 `frpc.toml` |
| **客户端部署** | **零配置文件**，单行脚本 / Docker / 环境变量接入 | 每台机器维护独立配置文件 |
| **内置管理面板** | 单二进制内嵌现代控制台（亮/暗主题、⌘K、移动端适配） | 简易仪表盘（偏只读展示） |
| **转发与建连性能** | Rust + `splice` 零拷贝 + 多载体池；建连快 **2.07×** | Go 实现，生态成熟 |
| **安全与多节点治理** | HMAC 挑战应答、一键轮换密钥、客户端配额、事件审计 | 静态 Token 为主 |
| **自动化与 AI 生态** | 官方 `rhctl` CLI（API Key 鉴权）+ 内置 Agent `SKILL.md` | 需自行封装 API / 脚本 |
| **协议兼容性** | 自有 RHTP 协议（功能对齐 frp，**不兼容** frpc/frps） | frp 协议 |

---

## ✨ 核心特性

- **🌐 8 种代理类型全覆盖**
  - `TCP` / `UDP` 端口映射
  - `HTTP`（域名 / 子域名路由、头改写、Basic 鉴权、自定义 404）与 `HTTPS`（SNI 透传 + 多证书服务端终结）
  - `STCP` / `SUDP`（点对点密钥访问，不暴露公网端口）
  - `XTCP`（P2P NAT 打洞，支持 KCP 直连与失败自动回退）
  - `TCPMux`（HTTP CONNECT 多路复用）
- **🔒 多传输协议与内网增强**
  - 支持 `tcp` / `tls`（自动生成自签证书）/ `ws` / `wss` / `quic` / `kcp` 与 yamux 多路复用
  - 客户端支持经 HTTP CONNECT / SOCKS5 代理出网与自定义 DNS
  - 内置 **9 种客户端插件**：`http_proxy`、`socks5`、`static_file`、`unix_domain_socket`、`http2http`、`http2https`、`https2http`、`https2https`、`tls2raw`
  - 内置 **SSH Tunnel Gateway**：支持免装客户端直接 `ssh -R` 建立临时转发
- **🛡️ 生产级治理与可观测性**
  - 连接预热池、TCP / HTTP 健康检查、Group 负载均衡、双向带宽限速、Snappy 压缩、PROXY protocol v1/v2
  - 端口白名单与自动分配、IPv4/IPv6、客户端级配额（并发 / 规则数 / 限速 / 流量上限）
  - 一次性密钥分发与在线轮换、操作事件审计、Prometheus 指标导出、服务端重启自动恢复
- **📦 跨平台零依赖交付**
  - Linux（musl 静态链接）/ macOS / Windows（`amd64` + `arm64`）单二进制
  - 多架构官方 Docker 镜像（`linux/amd64` + `linux/arm64`）

---

## 🏗️ 工作原理

```text
  公网访问者                    公网服务器 (rh-server)                       内网机器 (rh-client)
 ┌──────────┐     TCP/UDP/     ┌─────────────────────────┐    RHTP 加密     ┌─────────────────────┐
 │ 浏览器 / │ ─── HTTP/HTTPS ─►│  Web 控制台 (:8080)      │◄═══ 多路复用 ═══►│  零配置自动重连      │
 │ SSH /App │                  │  控制面 (:7100) + SQLite │     隧道池       │  实时接收服务端规则  │
 └──────────┘                  │  转发端口 / vhost 路由   │                  └──────────┬──────────┘
                               └─────────────────────────┘                             │
                                                                                       ▼
                                                                             内网 Web / SSH / NAS / DB
```

---

## 🚀 3 分钟快速开始

### 第一步：在公网服务器部署服务端

<details open>
<summary><b>方式 A：Linux 一键安装脚本（推荐，自动注册 systemd 服务）</b></summary>

```bash
# 下载对应架构静态二进制（含 sha256 校验）、写入默认配置并启动服务
curl -fsSL https://raw.githubusercontent.com/xbclub/rabbithole/main/deploy/install-server.sh | sudo bash

# 查看首次启动生成的随机管理员密码（仅首次展示一次）
journalctl -u rabbithole-server | grep -A3 'password:'
```

> 配置、SQLite 数据库与自动生成的 TLS 证书统一保存在 `/etc/rabbithole/`。重复执行该命令即可平滑升级，不会覆盖现有配置与数据。

</details>

<details>
<summary><b>方式 B：Docker 部署（多架构 amd64 / arm64）</b></summary>

```bash
docker run -d --name rabbithole --restart unless-stopped \
  -p 7100:7100 -p 8080:8080 -p 8081:8081 -p 8082:8082 -p 8443:8443 \
  -p 20000-20050:20000-20050 \
  -v rabbithole-data:/var/lib/rabbithole \
  ghcr.io/xbclub/rabbithole-server:latest

# 查看初始 admin 随机密码
docker logs rabbithole
```

> 转发端口映射（`-p 20000-20050:20000-20050`）可按需调整；生产环境建议将 `:8080` 置于反向代理 + HTTPS 之后。

</details>

打开浏览器访问 **`http://<服务器IP>:8080`**，使用账号 `admin` 和上方日志中的随机密码登录（首登后请在「设置」页修改密码）。

---

### 第二步：在控制台创建客户端

进入控制台 **「客户端 → 新建客户端」**，填入名称后系统会签发一次性密钥，并直接生成 **一键脚本 / Docker / 配置文件** 三种接入命令，点击复制即可。

---

### 第三步：在内网机器接入客户端

<details open>
<summary><b>方式 A：Linux 一键安装脚本（systemd，零配置文件）</b></summary>

```bash
curl -fsSL https://raw.githubusercontent.com/xbclub/rabbithole/main/deploy/install-client.sh \
  | sudo bash -s -- \
  --server <服务端地址:7100> \
  --protocol tls \
  --id <客户端ID> \
  --secret <密钥>
```

> 若服务端使用自动生成的自签证书且未配置 CA 信任，测试阶段可追加 `--insecure`。凭据以 `0600` 权限保存在 `/etc/rabbithole/client.env`，轮换密钥后重跑命令即可。

</details>

<details>
<summary><b>方式 B：Docker 运行客户端</b></summary>

```bash
docker run -d --name rh-client --restart unless-stopped \
  -e RH_SERVER=<服务端地址:7100> \
  -e RH_CLIENT_ID=<客户端ID> \
  -e RH_SECRET=<密钥> \
  ghcr.io/xbclub/rabbithole-client:latest
```

> 常用可选环境变量：`RH_PROTOCOL`（默认 `tls`）、`RH_TLS_INSECURE`、`RH_TLS_PIN_SHA256`、`RH_TRUSTED_CA_FILE`、`RH_SERVER_NAME`、`RH_LOG_LEVEL`。如需代理拨号、自定义 DNS 或 STUN，可挂载 `client.toml`（模板见 [`deploy/client.example.toml`](deploy/client.example.toml)）至 `/etc/rabbithole/client.toml:ro`。

</details>

<details>
<summary><b>方式 C：裸二进制直接运行（Linux / macOS / Windows）</b></summary>

从 [GitHub Releases](https://github.com/xbclub/rabbithole/releases) 下载对应平台包，解压后直接通过环境变量启动：

```bash
RH_SERVER=<服务端地址:7100> RH_CLIENT_ID=<客户端ID> RH_SECRET=<密钥> ./rh-client
```

</details>

客户端上线后，在控制台 **「TCP / UDP / 域名服务」** 中添加转发规则即可**立即生效**，全程无需重启客户端！

> **免装客户端小技巧（SSH Tunnel Gateway）**：在控制台「设置」页启用 `[ssh_gateway]` 后，任意支持 SSH 的机器都可以直接临时穿透：
> ```bash
> ssh -R 0:127.0.0.1:3000 <client-id>@<服务端地址> -p 2222   # 密码为客户端密钥，也支持公钥认证
> ```

---

## 🖥️ 界面预览

| 客户端一键接入引导 | 可视化转发规则与插件配置 |
| :---: | :---: |
| ![Client Onboarding](docs/screenshots/console-shadcn/12-clients-secret-modal.png) | ![Rule Form](docs/screenshots/console-shadcn/16-rule-form-basic.png) |
| **`⌘K` 全局命令面板** | **暗色模式 · 隧道管理** |
| ![Command Palette](docs/screenshots/console-shadcn/21-command-palette.png) | ![Dark Mode TCP](docs/screenshots/console-shadcn/24-tcp-dark.png) |

更多亮/暗色与移动端适配截图见 [`docs/screenshots/console-shadcn/`](docs/screenshots/console-shadcn/)。

---

## 📊 性能实测

基于三机 10GbE 物理环境背靠背实测：**RabbitHole `v0.8.9`（官方 musl Release）** vs **frp `v0.72.0`（官方 Release）**，使用纯 Go 压测器 [`benchmark/loadgen`](benchmark/loadgen) 每档配对跑 `15s × 5` 轮取中位数：

| 测试项 | 🐇 RabbitHole `v0.8.9` | frp `v0.72.0` | 对比结果 |
| :--- | :---: | :---: | :---: |
| **单流吞吐（上行 / 下行）** | **2391 / 2098 Mbps** | 1760 / 1887 Mbps | **+35.9% / +11.2%** |
| **4 流吞吐（上行 / 下行）** | **3104** / 3141 Mbps | 2701 / 3098 Mbps | **+14.9%** / 持平 |
| **16 流吞吐（上行 / 下行）** | **3289 / 3280 Mbps** | 2682 / 3042 Mbps | **+22.6% / +7.8%** |
| **RTT 延迟开销（p50 / p99）** | **+0.68 / +1.15 ms** | +1.20 / +2.04 ms | **开销低 43%** |
| **新建连接延迟（p50 / p99）** | **2.21 / 3.65 ms** | 3.03 / 4.86 ms | **快 27% / 25%** |
| **建连速率（64 并发）** | **5122.6 /s** | 2471.7 /s | **2.07×** |
| **HTTP vhost QPS（keep-alive）** | **8747.0 QPS** | 5998.5 QPS | **1.46×** |
| **UDP 吞吐（1200B，0% 丢包）** | **113.77 Mbps** | 88.76 Mbps | **+28.2%** |
| **4096 并发端到端校验 p99** | **285.7 ms** | 923.9 ms | **快 3.23×** |

<details>
<summary><b>查看测试环境、透明说明与原始报告链接</b></summary>

- **配置条件**：控制面 `tcp` / `relay=splice` / `mux=1`，三机拓扑 `test3(loadgen) → test1(server) → test2(client + target)`。
- **完整原始数据集与分析**：[`benchmark/results/v0.8.9-vs-frp-v0.72.0/REPORT.md`](benchmark/results/v0.8.9-vs-frp-v0.72.0/REPORT.md)、HTTP/HTTPS vhost 专项见 [`docs/vhost-benchmark-rh-vs-frp.md`](docs/vhost-benchmark-rh-vs-frp.md)。
- **已知短板与透明披露**：
  1. `4096` 并发突发下，RabbitHole 的端到端校验 p99 为 frp 的 `1/3.23`，但 TCP 建连 p99（`356.8 ms`）高于 frp（`225.6 ms`）；同时在极高并发突发下存在约 `0.009%` 概率触发 `bad magic` 断连的已知问题（待定位，详见报告 §5）。
  2. `quic` / `kcp` 控制面协议吞吐目前明显低于 TCP 系（历史扫描约为 TCP 系的 1/4），详见 [`benchmark/README.md`](benchmark/README.md)。

</details>

---

## 🌍 高延迟公网服务器优化建议

如果你的服务端和客户端之间延迟较高（例如跨省、跨境服务器，ping 延迟在 **30ms ~ 200ms**），可以参考下面这份简明指南。

### 先看：你需要做这个优化吗？

- **不需要**：日常 SSH、远程桌面、打开网页，或者服务器本身带宽在 200 Mbps 以内——**直接用默认配置就行，不用改任何东西**。RabbitHole 检测到公网延迟后已经会自动建立多条底层连接分摊流量，并会在单条线路丢包卡顿时自动切走。
- **建议做**：你的跨境/长距离服务器带宽很大（例如 **500 Mbps / 1 Gbps 以上**），但发现**单个大文件下载或单个测速连接跑不满带宽**（例如 30ms 延迟下单连接卡在 ~750 Mbps）。

> **为什么会这样？** 延迟变高后，数据在路上飞的时间变长，系统默认的“发送/接收缓存”太小，发完一圈就要原地干等回执，网卡和 CPU 其实都还闲着。把系统和 RabbitHole 两头的缓存一起调大，就能让单条连接一次在路上多跑一倍的数据。

### 两步提速（服务端 + 客户端都要做）

> ⚠️ **注意：下面两步必须同时做才有效。** 只调系统不调 RabbitHole，程序缓存装不下；只调 RabbitHole 不调系统，系统缓存照样会卡住。

#### 第一步：放开 Linux 系统的 TCP 缓存上限（并开启 BBR）

在**公网服务端**和**内网 Linux 客户端**分别执行：

```bash
cat <<'EOF' | sudo tee /etc/sysctl.d/99-rabbithole-wan.conf
# 开启 BBR 拥塞控制，高延迟/轻微丢包下提速明显
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr

# 将单条 TCP 连接的最大收发缓存提升到 16MB（默认通常只有 4~6MB）
net.ipv4.tcp_rmem = 4096 131072 16777216
net.ipv4.tcp_wmem = 4096 16384 16777216
EOF

sudo sysctl --system
```

#### 第二步：同步放开 RabbitHole 的流接收缓存到 16MB

给**服务端**和**客户端**都加上环境变量 `RH_MUX_RECV_WINDOW=16777216`（默认是 6MB）：

- **一键脚本安装（systemd）**：

  ```bash
  # 服务端执行（客户端把 rabbithole-server 换成 rabbithole-client）
  sudo mkdir -p /etc/systemd/system/rabbithole-server.service.d
  cat <<'EOF' | sudo tee /etc/systemd/system/rabbithole-server.service.d/wan.conf
  [Service]
  Environment="RH_MUX_RECV_WINDOW=16777216"
  EOF
  sudo systemctl daemon-reload && sudo systemctl restart rabbithole-server
  ```

- **Docker 部署**：在 `docker run` 或 `docker-compose.yml` 的服务端和客户端都加上一行 `-e RH_MUX_RECV_WINDOW=16777216` 后重启容器即可。

### 实测效果参考（30ms 延迟环境）

| 配置方式 | 单连接速度（上行 / 下行） | 16 并发连接（上行 / 下行） |
| :--- | :---: | :---: |
| 默认配置（不改任何参数） | 754 / 727 Mbps | 2095 / 1969 Mbps |
| 只改 `RH_MUX_RECV_WINDOW=16M`（不改系统） | 736 / 738 Mbps（无变化） | 2182 / 1877 Mbps |
| **系统 16M + `RH_MUX_RECV_WINDOW=16M`** | **1490 / 1492 Mbps（直接翻倍）** | **2712 / 2176 Mbps** |

### 小贴士：低内存机器（≤ 1GB 内存）

- 小内存 VPS **不要**调大 `RH_MUX_RECV_WINDOW`（保持默认 6MB 即可，避免高并发时占用过多内存）。
- 如果你在海量空闲节点上想进一步减少常驻连接数，可以在客户端配置文件的 `[carrier_pool]` 下加上 `min_carriers = 2`（更多细节见 [`docs/multicarrier-autosizing.md`](docs/multicarrier-autosizing.md)）。

---

## ⌨️ CLI 与 AI Agent 集成

除了 Web 控制台，RabbitHole 还提供官方命令行工具 **`rhctl`**（Go 单二进制，零外部依赖）。在控制台「设置 → API 密钥」签发一把 API Key 后，即可用脚本或 CI 管理全部 28 项操作：

```bash
# 配置多服务端 Profile（支持别名切换）
rhctl profile add prod --server http://your-server:8080 --key-stdin --alias p

# 常用管理命令（均支持 -o json 接 jq）
rhctl clients list
rhctl services list --client-id <cid>
rhctl stats overview
```

### 🤖 让你的 AI Agent 一键安装并接管运维

把下面这句话直接发给 Claude Code / Cursor / Codex 等 AI Agent，它会自动下载校验 `rhctl` 并装好内置的 [`cli/rhctl/SKILL.md`](cli/rhctl/SKILL.md)，之后你就可以直接用自然语言让 AI 帮你查流量、开端口、建域名转发：

> 从 `https://github.com/xbclub/rabbithole/releases/latest` 下载当前平台的 `rhctl` 归档、校验 `.sha256` 后把二进制解压到 PATH，再把仓库里的 `cli/rhctl/SKILL.md` 复制到你的技能目录 `rhctl/SKILL.md`，最后运行 `rhctl --version` 验证。

完整用法见 [`cli/rhctl/README.md`](cli/rhctl/README.md)。

---

## 🔌 默认端口速查

部署在云服务器时，可按需在防火墙 / 安全组中放行以下端口（均可在 `server.toml` 自定义）：

| 端口 | 用途 | 建议策略 |
| :---: | :--- | :--- |
| `7100` | 客户端控制面与隧道入口（默认 TLS） | 对客户端来源开放 |
| `8080` | Web 管理控制台与 API | **建议经反代 + HTTPS 访问**或限制来源 IP |
| `8081` | HTTP 域名转发（vhost） | 使用 HTTP 域名穿透时开放 |
| `8443` | HTTPS 域名转发（SNI / 证书终结） | 使用 HTTPS 域名穿透时开放 |
| `8082` | TCPMux（HTTP CONNECT 复用） | 按需开放 |
| `20000-21000` | TCP / UDP 默认自动分配端口段 | 按需开放对应端口段 |
| `2222` | SSH Tunnel Gateway（默认关闭） | 启用 `ssh_gateway` 时按需开放 |
| `9100` | Prometheus 指标端口（默认关闭） | 仅对监控内网开放 |

---

## 🛠️ 源码构建与开发

<details>
<summary><b>展开查看从源码构建（含内嵌前端）与仓库结构</b></summary>

### 构建单二进制（内嵌 Web 控制台）

需要 **Rust stable** 与 **Node.js 20+ / pnpm**：

```bash
# 1. 构建前端产物（build.rs 会自动检测 console/dist 并经 rust-embed 内嵌进 rh-server）
cd console && pnpm install && pnpm build

# 2. 编译服务端与客户端
cd .. && cargo build --release

# 3. 启动服务端（首次启动在 stdout 横幅打印初始 admin 随机密码）
./target/release/rh-server --config deploy/server.example.toml
```

> 仅调试后端时可跳过步骤 1 直接 `cargo build`（API 正常，不含前端界面）；开发前端时在 `console/` 执行 `pnpm dev` 即可代理至 `127.0.0.1:8080`。

### 仓库结构

```text
crates/
├── rh-protocol      # RHTP 帧协议、控制消息、代理/访问器规格
├── rh-transport     # tcp/tls/ws/quic/kcp、yamux 多路复用、压缩、代理拨号
├── rh-core          # 限速、PROXY protocol、STUN、网络工具
├── rh-server        # 控制面/数据面、管理 API、vhost、SSH 网关、SQLite
└── rh-client        # 会话与重连、转发、9 种插件、健康检查、visitor、打洞
console/             # Web 管理控制台（React 19 + Vite + Tailwind v4 + shadcn/ui）
cli/rhctl/           # Go 管理端 CLI 与 AI Agent SKILL.md
deploy/              # 一键安装脚本、Dockerfile、systemd 单元、配置模板
benchmark/           # 三机 10GbE 性能基准套件与历史报告
tests/               # 多进程 E2E 与压力测试脚本
docs/                # 设计文档、需求矩阵、性能分析与验收记录
```

</details>

---

## 📚 文档索引

| 文档 | 说明 |
| :--- | :--- |
| [`docs/design.md`](docs/design.md) | 系统架构、RHTP 协议与数据面状态机设计 |
| [`docs/requirements-matrix.md`](docs/requirements-matrix.md) | 对标 frp 能力的完整实现矩阵 |
| [`docs/multicarrier-autosizing.md`](docs/multicarrier-autosizing.md) | 多载体池按 RTT 自动定容原理与调优参数 |
| [`cli/rhctl/README.md`](cli/rhctl/README.md) | `rhctl` 命令行管理工具完整文档 |
| [`benchmark/README.md`](benchmark/README.md) | 性能基准套件说明与多协议对比 |
| [`docs/not-supported.md`](docs/not-supported.md) | 设计边界与明确不计划实现的功能说明 |

---

## 📄 开源许可与致谢

本项目基于 **[Apache-2.0](LICENSE)** 协议开源。

- **[frp](https://github.com/fatedier/frp)**（Apache-2.0）— 优秀的开源内网穿透项目，RabbitHole 的代理语义与多项功能设计深受其启发；
- **[shadcn/ui](https://ui.shadcn.com/)** & **[ant-design-admin-v6](https://github.com/arvinaij/ant-design-admin-v6)**（MIT）— 为现代控制台设计与交互提供了重要参考。
