//! 客户端直连隧道流量周期上报 (`TUNNEL_TRAFFIC_REPORT`) 与分段诊断 (`TUNNEL_DIAGNOSE`)。

use crate::tunnel::ssrf;
use crate::tunnel::TunnelRuntime;
use rh_protocol::message::ClientMessage;
use rh_protocol::{
    ForwardTrafficDelta, FrameType, ProbeHopResult, TunnelDiagnose, TunnelProbeReport,
    TunnelTrafficReport,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;

/// 周期流量上报间隔（10s）。
pub const TRAFFIC_REPORT_INTERVAL: Duration = Duration::from_secs(10);
/// 单帧最大上报条目数（与服务端 R3.3 `items.len() <= 1024` 约束对齐）。
pub const MAX_TRAFFIC_ITEMS_PER_REPORT: usize = 1024;

static REPORT_SEQ: AtomicU64 = AtomicU64::new(1);

/// 启动后台周期上报任务（进程级生命周期，随 `shutdown` 退出）。
pub fn spawn_traffic_reporter(runtime: Arc<TunnelRuntime>, shutdown: CancellationToken) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(TRAFFIC_REPORT_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    // 进程退出末帧冲刷由 session::run_loop 在关闭 control 前独占执行（受 flush_lock 串行保护），
                    // 此处仅退出循环，避免与 run_loop 并发竞争。
                    break;
                }
                _ = tick.tick() => {
                    runtime.flush_traffic_report().await;
                }
            }
        }
    });
}

/// 将流量增量按 `<= MAX_TRAFFIC_ITEMS_PER_REPORT` 切批并附单调 `seq`。
pub fn build_traffic_reports(items: Vec<ForwardTrafficDelta>) -> Vec<TunnelTrafficReport> {
    if items.is_empty() {
        return Vec::new();
    }
    items
        .chunks(MAX_TRAFFIC_ITEMS_PER_REPORT)
        .map(|chunk| TunnelTrafficReport {
            seq: REPORT_SEQ.fetch_add(1, Ordering::Relaxed),
            items: chunk.to_vec(),
        })
        .collect()
}

/// 响应服务端下发的 `TUNNEL_DIAGNOSE`：
/// - 若本机存在该 `tunnel_id` 对应的出向 `RouteHandle`（入口/中转），并发探测全部下游候选；
/// - 若 `diag.target_addr` 非空且本机存在该 `tunnel_id` 的 `Exit` `RelayListener`，按其
///   `allow_private_targets` 策略执行 SSRF 校验并做有界 TCP 建连测 RTT。
pub async fn handle_diagnose(runtime: Arc<TunnelRuntime>, diag: TunnelDiagnose) {
    let timeout = Duration::from_millis(diag.timeout_ms.clamp(500, 30_000));
    let mut results: Vec<ProbeHopResult> = Vec::new();

    if let Some(route) = runtime.lookup_route_by_tunnel(diag.tunnel_id).await {
        results.extend(route.probe_peers(timeout).await);
    }

    if let Some((listener_id, allow_private)) =
        runtime.lookup_exit_listener_by_tunnel(diag.tunnel_id).await
    {
        let targets: Vec<String> = if !diag.target_addrs.is_empty() {
            diag.target_addrs
                .iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        } else if !diag.target_addr.trim().is_empty() {
            vec![diag.target_addr.trim().to_string()]
        } else {
            Vec::new()
        };

        if targets.is_empty() {
            // 未指定出口目标时，仅做出口监听器在位健康自检，避免健康出口误报 failed
            results.push(ProbeHopResult {
                node_id: listener_id,
                addr: "exit-listener".into(),
                ok: true,
                rtt_ms: Some(0),
                handshake_ms: None,
                error: None,
            });
        } else {
            let futs = targets.into_iter().map(|target_addr| async move {
                let started = Instant::now();
                let probe = tokio::time::timeout(timeout, async {
                    let addrs = ssrf::resolve_and_check_target(&target_addr, allow_private).await?;
                    let mut last_err = None;
                    for addr in addrs {
                        match TcpStream::connect(addr).await {
                            Ok(_) => return Ok::<(), std::io::Error>(()),
                            Err(e) => last_err = Some(e),
                        }
                    }
                    Err(last_err.unwrap_or_else(|| {
                        std::io::Error::new(std::io::ErrorKind::NotConnected, "dial failed")
                    }))
                })
                .await;
                match probe {
                    Ok(Ok(())) => ProbeHopResult {
                        node_id: listener_id,
                        addr: target_addr,
                        ok: true,
                        rtt_ms: Some(started.elapsed().as_millis() as u64),
                        handshake_ms: None,
                        error: None,
                    },
                    Ok(Err(e)) => ProbeHopResult {
                        node_id: listener_id,
                        addr: target_addr,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some(e.to_string()),
                    },
                    Err(_) => ProbeHopResult {
                        node_id: listener_id,
                        addr: target_addr,
                        ok: false,
                        rtt_ms: None,
                        handshake_ms: None,
                        error: Some("target probe timeout".into()),
                    },
                }
            });
            results.extend(futures::future::join_all(futs).await);
        }
    }

    if results.is_empty() {
        results.push(ProbeHopResult {
            node_id: 0,
            addr: String::new(),
            ok: false,
            rtt_ms: None,
            handshake_ms: None,
            error: Some(format!(
                "no route or exit listener found for tunnel {} on client",
                diag.tunnel_id
            )),
        });
    }

    let report = TunnelProbeReport {
        request_id: diag.request_id,
        tunnel_id: diag.tunnel_id,
        results,
    };
    let _ = runtime
        .send_control_msg(
            FrameType::TUNNEL_PROBE_REPORT,
            &ClientMessage::TunnelProbeReport(report),
        )
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_traffic_reports_chunks_and_increments_seq() {
        assert!(build_traffic_reports(vec![]).is_empty());
        let batch: Vec<ForwardTrafficDelta> = (1..=1030)
            .map(|i| ForwardTrafficDelta {
                forward_id: i,
                delta_in: 10,
                delta_out: 20,
                active_conns: 1,
            })
            .collect();
        let reports = build_traffic_reports(batch);
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].items.len(), MAX_TRAFFIC_ITEMS_PER_REPORT);
        assert_eq!(reports[1].items.len(), 6);
        assert!(reports[1].seq > reports[0].seq);
    }
}
