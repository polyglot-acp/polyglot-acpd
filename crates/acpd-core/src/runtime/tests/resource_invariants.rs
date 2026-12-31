//! Deterministic Diagnostic Backstop Idle Reaper & Shutdown Pairing Suite (`ADR 0006`).
//!
//! Reuses `ChaosTransportFactory`, `send_cmd`, and `shutdown_and_assert_paired` from sibling
//! `liveness_invariants.rs` to verify paused-clock (`tokio::time::pause()`) backstop reaping:
//! 1. Active, approval-blocked, and active-goal sessions are NEVER reaped regardless of elapsed time.
//! 2. Missed-disconnect `Idle` and stale `Error` sessions ARE disconnected at `idle_disconnect_ttl`
//!    (recording `host_missed_disconnect` / `stale_error_session`) and evicted at `idle_evict_ttl`
//!    with outbound `session.evicted` + `node.inventory` notifications so embedded hosts never wedge.
//! 3. Disconnected sessions remain seamlessly resumable on follow-up turns, and `shutdown()`
//!    clears all live transports, pending approvals, and pending hooks cleanly.

use std::collections::HashSet;
use std::time::Duration;

use serde_json::json;
use tokio::sync::broadcast;

use super::liveness_invariants::{
    send_cmd, shutdown_and_assert_paired, ChaosBehavior, ChaosTransportFactory,
};
use super::*;
use crate::config::{IdleReaperConfig, RuntimeConfig, TimeoutBudget};
use crate::hub::*;
use crate::provider::load_provider_manifest_str;

async fn wait_for_status(
    rx: &mut broadcast::Receiver<Envelope>,
    session_id: &str,
    want: SessionStatus,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let env = rx.recv().await.expect("event stream closed");
            if env.message_type == "session.delta" {
                if let Ok(delta) = serde_json::from_value::<SessionDelta>(env.payload) {
                    if delta.session_id == session_id
                        && delta.ops.iter().any(|op| {
                            matches!(op, TranscriptDeltaOp::StatusUpdate { status, .. } if *status == want)
                        })
                    {
                        return;
                    }
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {session_id} status {want:?}"));
}

#[tokio::test(start_paused = true)]
async fn backstop_reaper_reaps_idle_and_error_sessions_and_shutdown_clears_approvals() {
    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load antigravity manifest");
    let (factory, op_started) = ChaosTransportFactory::new(
        vec![
            ChaosBehavior::Healthy {
                advertise_compact_rpc: false,
            }, // s-idle
            ChaosBehavior::ErrorOnPrompt, // s-err (live Error)
            ChaosBehavior::HangOnPromptTurn {
                ignore_cancel: true,
                emit_tool: false,
            }, // s-busy (running -> protected)
            ChaosBehavior::HangOnPermissionRequest, // s-perm (pending approval -> protected)
            ChaosBehavior::HealthyWithActiveGoal, // s-goal (active goal -> protected)
            ChaosBehavior::Healthy {
                advertise_compact_rpc: false,
            }, // s-sub (idle + subscribed)
            ChaosBehavior::Healthy {
                advertise_compact_rpc: false,
            }, // s-sub Tier-1 resume
        ],
        false,
    );
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-reaper".to_string(),
            node_name: "ReaperNode".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            manifests: vec![manifest],
            coalesce_window_ms: 4,
            runtime: RuntimeConfig {
                timeouts: TimeoutBudget::default(),
                idle_reaper: IdleReaperConfig {
                    enabled: false, // Drive sweeps deterministically via `reap_idle_once()`.
                    sweep_interval: Duration::from_secs(60),
                    idle_disconnect_ttl: Duration::from_secs(30 * 60),
                    idle_evict_ttl: Duration::from_secs(60 * 60),
                    max_recent_interventions: 4,
                },
                ..RuntimeConfig::default()
            },
            ..EngineConfig::default()
        },
        factory.clone(),
    )
    .await
    .unwrap();
    let mut rx = engine.subscribe_events();

    for (cid, pid, sid, prompt) in [
        ("c1", "p1", "s-idle", "hello"),
        ("c2", "p2", "s-err", "fail"),
        ("c3", "p3", "s-busy", "long task"),
        ("c4", "p4", "s-perm", "needs perm"),
        ("c5", "p5", "s-goal", "start autonomous goal"),
        ("c6", "p6", "s-sub", "subscribed"),
    ] {
        send_cmd(
            &engine,
            cid,
            "session.create",
            json!({ "sessionId": sid, "agentId": "agy", "workspacePath": "/workspace/demo-app" }),
        )
        .await;
        if sid == "s-sub" {
            send_cmd(
                &engine,
                "sub6",
                "session.subscribe",
                json!({ "sessionId": sid }),
            )
            .await;
        }
        send_cmd(
            &engine,
            pid,
            "prompt.send",
            json!({ "sessionId": sid, "prompt": prompt }),
        )
        .await;
        match sid {
            "s-idle" | "s-goal" | "s-sub" => {
                wait_for_status(&mut rx, sid, SessionStatus::Idle).await
            }
            "s-err" => wait_for_status(&mut rx, sid, SessionStatus::Error).await,
            _ => op_started.notified().await,
        }
    }

    // Before TTL (29 min): zero interventions; all 6 transports live.
    tokio::time::advance(Duration::from_secs(29 * 60)).await;
    assert_eq!(engine.reap_idle_once().await.total_interventions(), 0);
    assert_eq!(factory.live(), 6);
    assert_eq!(engine.resource_telemetry().await.pending_approval_count, 1);

    // At 31 min (> idle_disconnect_ttl, < idle_evict_ttl):
    // s-idle, s-err, and s-sub disconnect; s-busy, s-perm, and s-goal remain untouched.
    tokio::time::advance(Duration::from_secs(2 * 60)).await;
    let r1 = engine.reap_idle_once().await;
    assert_eq!(r1.disconnected_mainline, 3);
    assert_eq!(r1.evicted_sessions, 0);

    let tel1 = engine.resource_telemetry().await;
    assert_eq!(tel1.live_mainline_count, 3);
    assert_eq!(tel1.disconnect_interventions, 3);
    assert!(tel1
        .recent_interventions
        .iter()
        .any(|rec| rec.reason == "host_missed_disconnect"));
    assert!(tel1
        .recent_interventions
        .iter()
        .any(|rec| rec.reason == "stale_error_session"));

    // At 61 min (> idle_evict_ttl): s-idle and s-err (subscribers == 0) evict and emit
    // `session.evicted` (with node_id) + `node.inventory`; s-sub, s-busy, s-perm, s-goal stay.
    tokio::time::advance(Duration::from_secs(30 * 60)).await;
    let r2 = engine.reap_idle_once().await;
    assert_eq!(r2.disconnected_mainline, 0);
    assert_eq!(r2.evicted_sessions, 2);

    let mut evicted_notified = HashSet::new();
    let mut saw_inventory = false;
    while let Ok(env) = rx.try_recv() {
        if env.message_type == "session.evicted" {
            assert_eq!(env.node_id.as_deref(), Some("node-reaper"));
            if let Some(sid) = env.payload.get("sessionId").and_then(|v| v.as_str()) {
                evicted_notified.insert(sid.to_string());
            }
        } else if env.message_type == "node.inventory" {
            saw_inventory = true;
        }
    }
    assert!(evicted_notified.contains("s-idle"));
    assert!(evicted_notified.contains("s-err"));
    assert!(saw_inventory);

    let tel2 = engine.resource_telemetry().await;
    assert_eq!(tel2.session_count, 4);
    assert_eq!(tel2.evict_interventions, 2);
    assert_eq!(tel2.live_mainline_count, 3);
    assert!(tel2.recent_interventions.len() <= 4);

    // Follow-up on disconnected s-sub seamlessly resumes via Tier-1.
    send_cmd(
        &engine,
        "p6b",
        "prompt.send",
        json!({ "sessionId": "s-sub", "prompt": "resume after backstop disconnect" }),
    )
    .await;
    wait_for_status(&mut rx, "s-sub", SessionStatus::Idle).await;

    // Clean shutdown tears down remaining live sessions AND clears pending approvals/hooks.
    shutdown_and_assert_paired(&engine, &factory, "backstop_reaper_shutdown").await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_joins_in_flight_teardowns_and_respects_join_budget() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load antigravity manifest");

    // 1. Shutdown blocks until an in-flight teardown guard drops, then completes immediately.
    let (factory, _) = ChaosTransportFactory::new(vec![], true);
    let engine = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-teardown-join".to_string(),
            node_name: "TeardownJoinNode".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            manifests: vec![manifest.clone()],
            coalesce_window_ms: 4,
            runtime: RuntimeConfig {
                timeouts: TimeoutBudget {
                    shutdown_teardown_join: Duration::from_secs(5),
                    ..TimeoutBudget::default()
                },
                idle_reaper: IdleReaperConfig {
                    enabled: false,
                    ..IdleReaperConfig::default()
                },
                ..RuntimeConfig::default()
            },
            ..EngineConfig::default()
        },
        factory,
    )
    .await
    .unwrap();

    let guard = engine.begin_in_flight_teardown();
    let done = Arc::new(AtomicBool::new(false));
    let done_task = Arc::clone(&done);
    let engine_task = engine.clone();
    let shutdown_handle = tokio::spawn(async move {
        engine_task.shutdown().await;
        done_task.store(true, Ordering::Release);
    });

    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(
        !done.load(Ordering::Acquire),
        "shutdown() must wait while an in-flight teardown guard is still active"
    );

    drop(guard);
    tokio::time::timeout(Duration::from_millis(50), shutdown_handle)
        .await
        .expect("shutdown should finish immediately once teardown guard drops")
        .expect("shutdown task panicked");
    assert!(done.load(Ordering::Acquire));

    // 2. Shutdown never hangs forever if an in-flight teardown exceeds `shutdown_teardown_join`.
    let (factory2, _) = ChaosTransportFactory::new(vec![], true);
    let engine2 = AcpdEngine::with_transport_factory(
        EngineConfig {
            node_id: "node-teardown-timeout".to_string(),
            node_name: "TeardownTimeoutNode".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            manifests: vec![manifest],
            coalesce_window_ms: 4,
            runtime: RuntimeConfig {
                timeouts: TimeoutBudget {
                    shutdown_teardown_join: Duration::from_millis(200),
                    ..TimeoutBudget::default()
                },
                idle_reaper: IdleReaperConfig {
                    enabled: false,
                    ..IdleReaperConfig::default()
                },
                ..RuntimeConfig::default()
            },
            ..EngineConfig::default()
        },
        factory2,
    )
    .await
    .unwrap();

    let _leaked_guard = engine2.begin_in_flight_teardown();
    let start = tokio::time::Instant::now();
    engine2.shutdown().await;
    assert!(
        start.elapsed() >= Duration::from_millis(200),
        "shutdown should wait up to the bounded join budget"
    );
}

struct GrandchildProcessTransportFactory {
    inner: Arc<ChaosTransportFactory>,
}

impl AgentTransportFactory for GrandchildProcessTransportFactory {
    fn connect<'a>(
        &'a self,
        manifest: &'a ProviderManifest,
        working_dir: &'a str,
        env_overrides: &'a BTreeMap<String, String>,
    ) -> Pin<Box<dyn Future<Output = crate::error::Result<ConnectedTransport>> + Send + 'a>> {
        let inner = Arc::clone(&self.inner);
        let dir = PathBuf::from(working_dir);
        Box::pin(async move {
            let mut connected = inner.connect(manifest, working_dir, env_overrides).await?;
            let child = crate::process::spawn_test_grandchild(&dir).await?;
            connected.child = Some(child);
            Ok(connected)
        })
    }
}

#[tokio::test]
async fn concurrent_disconnect_and_shutdown_releases_grandchild_cwd_30_of_30() {
    let manifest = load_provider_manifest_str(
        include_str!("../../../../../spec/providers/antigravity.yaml"),
        "antigravity.yaml",
    )
    .expect("load antigravity manifest");

    for round in 0..30 {
        let tmp = std::env::temp_dir().join(format!(
            "acpd_concurrent_teardown_round_{round}_{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&tmp).expect("create temp dir");

        let (chaos, _) = ChaosTransportFactory::new(
            vec![ChaosBehavior::Healthy {
                advertise_compact_rpc: false,
            }],
            true,
        );
        let factory = Arc::new(GrandchildProcessTransportFactory { inner: chaos });
        let engine = AcpdEngine::with_transport_factory(
            EngineConfig {
                node_id: format!("node-concurrent-{round}"),
                node_name: "ConcurrentTeardownNode".to_string(),
                node_kind: NodeKind::Desktop,
                manifests: vec![manifest.clone()],
                coalesce_window_ms: 4,
                runtime: RuntimeConfig {
                    idle_reaper: IdleReaperConfig {
                        enabled: false,
                        ..IdleReaperConfig::default()
                    },
                    ..RuntimeConfig::default()
                },
                ..EngineConfig::default()
            },
            factory,
        )
        .await
        .expect("create engine");
        let mut rx = engine.subscribe_events();

        let sid = format!("sess-teardown-{round}");
        send_cmd(
            &engine,
            &format!("create-{round}"),
            "session.create",
            json!({
                "sessionId": sid,
                "agentId": "agy",
                "workspacePath": tmp.to_string_lossy(),
            }),
        )
        .await;
        send_cmd(
            &engine,
            &format!("prompt-{round}"),
            "prompt.send",
            json!({
                "sessionId": sid,
                "prompt": "spawn grandchild",
            }),
        )
        .await;
        wait_for_status(&mut rx, &sid, SessionStatus::Idle).await;

        // Race `session.disconnect(evict: true)` directly against `engine.shutdown()`.
        let disc_engine = engine.clone();
        let disc_sid = sid.clone();
        let disc_id = format!("disc-{round}");
        let disc_task = tokio::spawn(async move {
            send_cmd(
                &disc_engine,
                &disc_id,
                "session.disconnect",
                json!({ "sessionId": disc_sid, "evict": true }),
            )
            .await;
        });
        if round % 2 == 0 {
            // Yield once so disconnect has a strong chance to remove the session from `sessions`
            // and enter lock-free `kill_tree()` right as `shutdown()` starts.
            tokio::task::yield_now().await;
        }
        engine.shutdown().await;
        // Verify Layer 2 directly BEFORE awaiting `disc_task`: `engine.shutdown()` itself must
        // have waited for all in-flight teardowns to release the grandchild CWD.
        assert_eq!(
            engine
                .inner
                .in_flight_teardowns
                .load(std::sync::atomic::Ordering::Acquire),
            0,
            "round {round}: shutdown returned with in_flight_teardowns > 0"
        );
        // Immediate directory deletion with zero retries and zero sleeps.
        std::fs::remove_dir_all(&tmp).unwrap_or_else(|err| {
            panic!(
                "round {round}: immediate remove_dir_all failed after concurrent disconnect+shutdown: {err} (raw_os_error={:?})",
                err.raw_os_error()
            )
        });
        disc_task.await.expect("disconnect task panicked");
    }
}
