//! rh-client 入口:配置加载 + 会话主循环(断线退避重连)。

mod config;
mod dnsquery;
mod forward;
mod health;
mod nathole_cli;
mod plugins;
mod session;
mod tunnel;
mod udpchan;
mod visitor_run;

use clap::Parser;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Parser)]
#[command(name = "rh-client", version)]
struct Cli {
    /// 配置文件(TOML);缺省时依次回退:当前目录 rh-client.toml → 纯环境变量模式。
    #[arg(short, long)]
    config: Option<std::path::PathBuf>,
    /// 覆盖服务器地址(host:port)。
    #[arg(long)]
    server: Option<String>,
    /// 覆盖客户端 ID。
    #[arg(long)]
    id: Option<String>,
    /// 覆盖共享密钥。
    #[arg(long)]
    secret: Option<String>,
    /// 测试/诊断专用(隐藏):打印硬件上限探测结果后退出。
    ///
    /// 存在理由:`tests/e2e.sh` 需要「客户端实际会用的 hardware_cap」作为
    /// 期望值。脚本早先用 Python 独立推算(读 sched_getaffinity + cgroup
    /// 配额 + sysfs 队列),与 Rust 侧的 `available_parallelism()` 在嵌套
    /// cgroup 下可能不一致(REPORT-round10.md「## 6. 遗留」第 1 条)。
    ///
    /// 现在脚本直接消费**这个二进制自己算出的值**,口径不可能再漂移。
    /// 隐藏(`hide = true`)以免进入 `--help` 的公开接口面。
    #[arg(long, hide = true)]
    print_hardware_cap: bool,
}

/// 全局内存分配器(round-35):mimalloc(理由见 rh-server/src/main.rs 同处)。
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

extern "C" {
    fn mi_collect(force: bool);
}

/// 空闲全线程 mimalloc 回收纪元(说明见 rh-server/src/main.rs 同处)。
static MI_COLLECT_EPOCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    static LAST_MI_COLLECT_EPOCH: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn mi_collect_if_stale() -> bool {
    let epoch = MI_COLLECT_EPOCH.load(std::sync::atomic::Ordering::Acquire);
    LAST_MI_COLLECT_EPOCH.with(|last| {
        if last.get() != epoch {
            last.set(epoch);
            // SAFETY: 全局分配器为 mimalloc,mi_collect(true) 仅强制回收当前线程堆的空闲页。
            unsafe {
                mi_collect(true);
            }
            true
        } else {
            false
        }
    })
}

/// 递增回收纪元并确保全部 Tokio worker 线程真正被唤醒执行 `mi_collect(true)`(说明见 rh-server)。
fn trigger_all_worker_mi_collect() {
    let handle = tokio::runtime::Handle::current();
    let workers = handle.metrics().num_workers().max(1);
    tokio::task::spawn_blocking(move || {
        for _pass in 0..2 {
            MI_COLLECT_EPOCH.fetch_add(1, std::sync::atomic::Ordering::Release);
            let remaining = Arc::new(std::sync::atomic::AtomicUsize::new(workers));
            let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut joins = Vec::with_capacity(workers);
            for _ in 0..workers {
                let rem = remaining.clone();
                let dn = done.clone();
                joins.push(handle.spawn(async move {
                    if mi_collect_if_stale() {
                        if rem.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1 {
                            dn.store(true, std::sync::atomic::Ordering::Release);
                            return;
                        }
                        let start = std::time::Instant::now();
                        while !dn.load(std::sync::atomic::Ordering::Acquire)
                            && start.elapsed() < std::time::Duration::from_millis(5)
                        {
                            std::thread::yield_now();
                        }
                    }
                }));
            }
            std::thread::sleep(std::time::Duration::from_millis(8));
            done.store(true, std::sync::atomic::Ordering::Release);
            drop(joins);
        }
    });
}

/// 轻量随机数(仅用于重连抖动;不需要密码学强度)。
///
/// 用 `RandomState` 的哈希器播种:标准库已带、不引入新依赖,
/// 且每次进程启动的种子不同(足以打散雷群)。
fn rand_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0),
    );
    h.finish()
}

fn main() -> anyhow::Result<()> {
    // 必须在单线程、创建 Tokio Runtime 之前禁用 THP(避免宿主机 THP=always 合并 2MiB 大页)。
    rh_transport::disable_thp_if_needed();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .on_thread_park(|| {
            mi_collect_if_stale();
        })
        .build()?;
    // 将 async_main 托管到 Tokio worker 池而非在 block_on 主线程上直跑:
    // 控制面 run_loop 会高频 tokio::spawn(open_data_channel),若跑在主线程上,
    // 所有任务对象会落在主线程 mimalloc 堆并在 worker 线程释放(xthread_free),
    // 而主线程不经过 on_thread_park 也不接 handle.spawn,4096 并发后会导致 ~85 MiB 永久滞留。
    rt.block_on(async { tokio::spawn(async_main()).await? })
}

async fn async_main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    // 测试/诊断专用出口:打印硬件上限后立即退出。
    //
    // 必须在读配置之前——`tests/e2e.sh` 只想要这个数,不该被迫提供
    // 一份完整配置(client_id/secret 等)。
    if cli.print_hardware_cap {
        println!("{}", config::detect_hardware_cap());
        return Ok(());
    }
    // 配置来源优先级:CLI 覆盖 > 环境变量(RH_*)> 配置文件 > 内置默认。
    // 文件承载全部字段;env 是薄覆盖层(Docker 等场景 3 个字符串接入,见 config.rs)。
    let default_path = std::path::PathBuf::from("rh-client.toml");
    let explicit_config = cli
        .config
        .clone()
        .or_else(|| default_path.exists().then_some(default_path));
    let (mut cfg, from_file) = match &explicit_config {
        Some(p) => (config::ClientConfig::load(p)?, true),
        None => (config::ClientConfig::default(), false),
    };
    let cli_server = cli.server.clone();
    cfg.apply_env()?;
    if let Some(s) = cli_server.as_deref() {
        cfg.server_addr = s.to_string();
    }
    if let Some(i) = cli.id {
        cfg.client_id = i;
    }
    if let Some(s) = cli.secret {
        cfg.secret = s;
    }
    // 纯 env/CLI 模式(无文件)必须显式给服务器地址,避免静默连默认地址
    if !from_file
        && cli_server.is_none()
        && std::env::var("RH_SERVER").unwrap_or_default().is_empty()
    {
        anyhow::bail!(
            "未提供连接信息:请用 --config 指定配置文件,或设置环境变量 \
             RH_SERVER / RH_CLIENT_ID / RH_SECRET(Docker 用法见 README)"
        );
    }
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&cfg.log_level));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    // 三方 crate(yamux/tungstenite/kcp)走 log facade,桥接到 tracing
    let _ = tracing_log::LogTracer::init();
    // 启动即确认实际生效的全局分配器(round-35)。
    tracing::info!(allocator = "mimalloc", "global allocator");
    anyhow::ensure!(
        !cfg.client_id.is_empty(),
        "client_id 为空(配置文件 / RH_CLIENT_ID / --id)"
    );
    anyhow::ensure!(
        !cfg.secret.is_empty(),
        "secret 为空(配置文件 / RH_SECRET / --secret)"
    );
    // 形状校验快速失败(issue #2):缺端口/端口非数字属于**永久**配置错误,
    // 与 DNS 故障(瞬态,靠重连自愈)不同——进重连循环只会 1,2,4,...,60s
    // 无限退避且每轮报同一条看不出原因的错。这里只查形状不做 DNS:
    // 域名解析失败仍走 session error 重连(服务端域名/IP 随时可能恢复)。
    cfg.validate_server_addr()?;
    cfg.validate()?;

    let cfg = Arc::new(cfg);
    dnsquery::set_server(cfg.dns_server.clone());
    let shutdown = CancellationToken::new();
    {
        let sd = shutdown.clone();
        tokio::spawn(async move {
            let ctrl_c = tokio::signal::ctrl_c();
            #[cfg(unix)]
            {
                let mut term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("SIGTERM handler");
                tokio::select! {
                    _ = ctrl_c => {}
                    _ = term.recv() => {}
                }
            }
            #[cfg(not(unix))]
            {
                let _ = ctrl_c.await;
            }
            info!("shutting down");
            sd.cancel();
        });
    }
    // 传输层缓冲池周期空闲收缩:每 10s 检视一次,连续空闲即排空池并触发全 worker mimalloc purge。
    {
        let sd = shutdown.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await; // 跳过启动即刻 tick
            let mut armed = false;
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let (pool_freed, active) = rh_transport::shrink_idle_pools_with_activity();
                        let udp_freed = udpchan::shrink_idle_udp_recv_pool();
                        let freed = pool_freed + udp_freed;
                        if active {
                            armed = true;
                        } else if freed > 0 || armed {
                            armed = false;
                            trigger_all_worker_mi_collect();
                            tracing::debug!(freed, "idle transport/udp buffer pool shrunk and all workers mimalloc collected");
                        }
                    }
                    _ = sd.cancelled() => break,
                }
            }
        });
    }

    // 进程级直连隧道运行时：控制面瞬断不销毁存量直连监听与连接池；
    // 仅在收到致命拒绝（CLIENT_DISABLED / AUTH_FAILED）或进程退出时优雅清理。
    let tunnel_rt = tunnel::TunnelRuntime::new(cfg.client_id.clone(), shutdown.clone());

    let mut backoff_secs = 1u64;
    loop {
        if shutdown.is_cancelled() {
            tunnel_rt.teardown_all("process shutdown").await;
            return Ok(());
        }
        let started = std::time::Instant::now();
        let mut fatal = false;
        match session::connect_and_run_with_tunnel(
            cfg.clone(),
            shutdown.clone(),
            Some(tunnel_rt.clone()),
        )
        .await
        {
            Ok(()) => {
                info!("session ended");
            }
            Err(e) => {
                // ★致命错误(服务端拒绝 / 版本不兼容)重连再多次也不会有不同结果的失败。
                //
                // 修前一律按"网络抖动"处理:1,2,4,...,60s 无限重试,永久
                // 冲击服务端(每次都走完整 TLS + 挑战应答,而服务端还要为
                // 每次失败写一条 events)。
                //
                // 这里**不退出进程**:容器里退出会触发 restart 风暴,
                // 运维反而更难看清原因。改为退避到上限 + 每个周期一条
                // 醒目 error,提示"需人工修正"。
                //
                // ★判定必须走**类型**,不能匹配文案。
                //
                // 修前这里是 `msg.contains("session rejected")`,而那个串
                // 只在 `dispatch_frame` 里产生、且被 `run_loop` 的 `()` 吞掉;
                // 握手阶段的真实措辞是 `server rejected:` / `hello rejected:`,
                // 都不含它。于是凭据错误照旧无限重试,提示永不打印 ——
                // 一段从未生效的死代码。
                match e.fatal_kind() {
                    Some(kind) => {
                        fatal = true;
                        if let session::FatalKind::Rejected(code) = kind {
                            if code == "CLIENT_DISABLED" || code == "AUTH_FAILED" {
                                tunnel_rt.teardown_all(code).await;
                            }
                        }
                        error!(
                            error = %e,
                            kind = %kind,
                            "会话被服务端拒绝({}):客户端不会自行恢复,{}",
                            kind,
                            kind.advice()
                        );
                    }
                    None => warn!(error = %e, "session error"),
                }
            }
        }
        // 会话存活超过 30s 视为健康周期:退避重置,避免长期运行后
        // 任意一次断线都要等满 60s 才重连
        if started.elapsed() >= std::time::Duration::from_secs(30) {
            backoff_secs = 1;
        }
        // 凭据类错误:直接顶到最大退避(不累积到 60s 之前每轮都重锤服务端),
        // 但仍保留周期性重试 —— 运维修好凭据后无需重启客户端。
        if fatal {
            backoff_secs = 60;
        }
        if shutdown.is_cancelled() {
            tunnel_rt.teardown_all("process shutdown").await;
            return Ok(());
        }
        // ★加抖动,避免"雷群":服务端重启时,所有客户端按同一确定性序列
        // (1,2,4,...,60s)重连,会在同一秒形成尖峰把刚起来的服务端再压垮。
        // 抖动取 ±25% 的均匀分布(整数秒,最小 1s)。
        let base = backoff_secs.max(1);
        let lo = base.saturating_sub(base / 4).max(1);
        let hi = (base + base / 4).max(lo);
        let wait_secs = lo + (rand_u64() % (hi - lo + 1));
        let wait = std::time::Duration::from_secs(wait_secs);
        info!(retry_in = wait_secs, backoff = base, "reconnecting");
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = shutdown.cancelled() => {
                tunnel_rt.teardown_all("process shutdown").await;
                return Ok(());
            }
        }
        backoff_secs = (backoff_secs * 2).min(60);
    }
}
