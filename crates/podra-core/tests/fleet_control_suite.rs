use std::collections::HashSet;
use std::os::unix::net::UnixListener as StdUnixListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use podra_core::daemon::protocol::{
    DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, MAX_FRAME_BYTES, read_frame,
    write_frame,
};
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    AcquireRequest, AgentIdentity, DaemonClient, DaemonHandle, DaemonServer, DeviceId, DeviceKind,
    DeviceOp, DeviceOpResult, DeviceSpec, DeviceState, Fleet, FleetConfig, FleetControl,
    FleetEvent, FleetEventKind, LeaseId, MemoryProbe, PodraError, SnapshotOp, Target,
};
use tempfile::TempDir;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::{broadcast, watch};

const GIB: u64 = 1024 * 1024 * 1024;

struct InProcessHarness {
    fleet: Arc<Fleet<FakeDeviceBackend>>,
    backend: Arc<FakeDeviceBackend>,
    memory_probe: FakeMemoryProbe,
}

impl InProcessHarness {
    fn new(available_ram_bytes: u64) -> Self {
        let config = FleetConfig {
            host_ram_floor_bytes: 4 * GIB,
            clone_ram_estimate_bytes: 2 * GIB,
            default_lease_ttl: Duration::from_secs(60),
            takeover_wait_timeout: Duration::from_millis(250),
            ..Default::default()
        };
        Self::with_config(available_ram_bytes, config)
    }

    fn with_config(available_ram_bytes: u64, config: FleetConfig) -> Self {
        let backend = Arc::new(FakeDeviceBackend::new());
        let memory_probe = FakeMemoryProbe::new(available_ram_bytes);
        backend.link_memory_probe(memory_probe.clone(), config.clone_ram_estimate_bytes);
        let fleet = Arc::new(Fleet::with_memory_probe(
            Arc::clone(&backend),
            config,
            Arc::new(memory_probe.clone()),
        ));
        Self {
            fleet,
            backend,
            memory_probe,
        }
    }

    fn control(&self) -> Arc<dyn FleetControl> {
        Arc::clone(&self.fleet) as Arc<dyn FleetControl>
    }
}

struct DaemonHarness {
    _temp_dir: TempDir,
    socket_path: PathBuf,
    fleet: Arc<Fleet<FakeDeviceBackend>>,
    backend: Arc<FakeDeviceBackend>,
    memory_probe: FakeMemoryProbe,
    server: Option<DaemonHandle>,
}

impl DaemonHarness {
    fn new(available_ram_bytes: u64) -> Self {
        let config = FleetConfig {
            host_ram_floor_bytes: 4 * GIB,
            clone_ram_estimate_bytes: 2 * GIB,
            default_lease_ttl: Duration::from_secs(60),
            takeover_wait_timeout: Duration::from_millis(250),
            ..Default::default()
        };
        Self::with_config(available_ram_bytes, config)
    }

    fn with_config(available_ram_bytes: u64, mut config: FleetConfig) -> Self {
        let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
        let socket_path = temp_dir.path().join("daemon.sock");
        config.socket_path = socket_path.clone();

        let backend = Arc::new(FakeDeviceBackend::new());
        let memory_probe = FakeMemoryProbe::new(available_ram_bytes);
        backend.link_memory_probe(memory_probe.clone(), config.clone_ram_estimate_bytes);
        let fleet = Arc::new(Fleet::with_memory_probe(
            Arc::clone(&backend),
            config,
            Arc::new(memory_probe.clone()),
        ));

        let server = DaemonServer::bind(
            socket_path.clone(),
            Arc::clone(&fleet) as Arc<dyn FleetControl>,
        )
        .expect("DaemonServer::bind failed")
        .spawn();

        Self {
            _temp_dir: temp_dir,
            socket_path,
            fleet,
            backend,
            memory_probe,
            server: Some(server),
        }
    }

    fn client(&self) -> Arc<dyn FleetControl> {
        Arc::new(DaemonClient::new(self.socket_path.clone()))
    }

    async fn shutdown(mut self) {
        if let Some(handle) = self.server.take() {
            handle.shutdown().await.expect("daemon shutdown failed");
        }
    }
}

async fn collect_events_until<F>(
    rx: &mut broadcast::Receiver<FleetEvent>,
    timeout: Duration,
    mut done: F,
) -> Vec<FleetEvent>
where
    F: FnMut(&[FleetEvent]) -> bool,
{
    let mut collected = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while !done(&collected) {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            panic!("timed out waiting for expected FleetEvents; collected so far: {collected:?}");
        }
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Ok(ev)) => collected.push(ev),
            Ok(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                panic!("event receiver lagged by {skipped} events");
            }
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                panic!("event channel closed early; collected so far: {collected:?}");
            }
            Err(_) => {
                panic!(
                    "timed out waiting for expected FleetEvents; collected so far: {collected:?}"
                );
            }
        }
    }
    collected
}

fn assert_strictly_increasing_seq(events: &[FleetEvent]) {
    assert!(!events.is_empty(), "expected at least one FleetEvent");
    for pair in events.windows(2) {
        assert!(
            pair[1].seq > pair[0].seq,
            "event seq must strictly increase: {} -> {}",
            pair[0].seq,
            pair[1].seq
        );
    }
}

// ============================================================================
// Shared Behavioral Scenarios (run identically in-process and over Unix socket)
// ============================================================================

async fn scenario_parallel_acquire_disjoint_and_ram_floor(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
    memory_probe: FakeMemoryProbe,
) {
    // 10 GiB available, floor=4 GiB, clone_estimate=2 GiB =>
    // exactly 3 clones fit (10 -> 8 -> 6 -> 4), and a 4th must be rejected with InsufficientHostMemory.
    backend.set_spawn_delay(Some(Duration::from_millis(20)));

    let tasks: Vec<_> = (1..=4)
        .map(|i| {
            let ctrl = Arc::clone(&control);
            tokio::spawn(async move {
                ctrl.acquire(AcquireRequest::ephemeral(
                    AgentIdentity::new(format!("claude-{i}")).with_worktree(format!("wt-{i}")),
                ))
                .await
            })
        })
        .collect();

    let mut leases = Vec::new();
    let mut oom_errors = Vec::new();
    for handle in tasks {
        match handle.await.expect("task panicked") {
            Ok(lease) => leases.push(lease),
            Err(err) => oom_errors.push(err),
        }
    }

    assert_eq!(
        leases.len(),
        3,
        "expected exactly 3 clones admitted above 4 GiB floor, got leases={leases:?}, errs={oom_errors:?}"
    );
    assert_eq!(oom_errors.len(), 1);
    assert!(
        matches!(
            oom_errors[0],
            PodraError::InsufficientHostMemory {
                required_bytes,
                ..
            } if required_bytes == 6 * GIB
        ),
        "expected InsufficientHostMemory, got {:?}",
        oom_errors[0]
    );

    let device_ids: HashSet<_> = leases.iter().map(|l| l.device_id.clone()).collect();
    let lease_ids: HashSet<_> = leases.iter().map(|l| l.id.clone()).collect();
    let serials: HashSet<_> = leases.iter().map(|l| l.serial.clone()).collect();
    assert_eq!(device_ids.len(), 3);
    assert_eq!(lease_ids.len(), 3);
    assert_eq!(serials.len(), 3);
    assert!(serials.contains("emulator-5554"));
    assert!(serials.contains("emulator-5556"));
    assert!(serials.contains("emulator-5558"));

    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), 3);
    for snap in &listed {
        assert_eq!(snap.kind, DeviceKind::AndroidEmulator);
        assert!(snap.ephemeral);
        assert!(matches!(snap.state, DeviceState::AgentBound { .. }));
    }

    assert_eq!(memory_probe.available_bytes(), 4 * GIB);
    let err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("late-agent")))
        .await
        .expect_err("expected RAM floor rejection");
    assert!(matches!(err, PodraError::InsufficientHostMemory { .. }));
}

async fn scenario_single_owner_lease_and_usb_binding(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let usb_id = DeviceId::new("usb-pixel-8-pro");
    backend.add_usb_device(usb_id.clone(), "Pixel 8 Pro", "41171FDH20001A", Some(35));

    let mut events = control.subscribe().await.expect("subscribe failed");

    let devices = control.list_devices().await.expect("list_devices failed");
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].id, usb_id);
    assert_eq!(devices[0].kind, DeviceKind::AndroidUsb);
    assert!(!devices[0].ephemeral);
    assert_eq!(devices[0].state, DeviceState::Idle);

    // Bind agent A to the idle USB device.
    let agent_a = AgentIdentity::new("claude").with_worktree("fix-auth");
    let lease_a = control
        .bind_agent(agent_a.clone(), &usb_id)
        .await
        .expect("bind_agent failed");
    assert_eq!(lease_a.device_id, usb_id);
    assert!(!lease_a.ephemeral);

    // Second agent cannot steal an already-bound device.
    let agent_b = AgentIdentity::new("codex").with_worktree("refactor-nav");
    let err = control
        .bind_agent(agent_b.clone(), &usb_id)
        .await
        .expect_err("expected DeviceAlreadyLeased");
    assert_eq!(
        err,
        PodraError::DeviceAlreadyLeased {
            device_id: usb_id.clone()
        }
    );

    // Invalid/foreign lease is rejected.
    let bogus_lease = LeaseId::new("lease-does-not-exist");
    let err = control
        .exec(Target::Lease(bogus_lease.clone()), DeviceOp::Screenshot)
        .await
        .expect_err("expected InvalidLease");
    assert_eq!(
        err,
        PodraError::InvalidLease {
            lease_id: bogus_lease
        }
    );

    // Valid lease executes DeviceOp and emits audit events.
    let op_res = control
        .exec(
            Target::Lease(lease_a.id.clone()),
            DeviceOp::OpenDeepLink {
                uri: "myapp://checkout".to_owned(),
            },
        )
        .await
        .expect("exec failed");
    assert!(matches!(op_res, DeviceOpResult::Ok { .. }));

    // Snapshot on physical USB device surfaces UnsupportedOnPhysicalDevice.
    let snap_err = control
        .snapshot(
            Target::Lease(lease_a.id.clone()),
            SnapshotOp::Save {
                name: "cannot-save".to_owned(),
            },
        )
        .await
        .expect_err("expected UnsupportedOnPhysicalDevice");
    assert!(matches!(
        snap_err,
        PodraError::UnsupportedOnPhysicalDevice { .. }
    ));

    // Releasing a USB device transitions it back to Idle without terminating it.
    control.release(&lease_a.id).await.expect("release failed");
    assert!(backend.terminated_devices().is_empty());

    let devices = control.list_devices().await.expect("list_devices failed");
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].state, DeviceState::Idle);

    // Old lease is now rejected.
    let stale_err = control
        .exec(Target::Lease(lease_a.id.clone()), DeviceOp::Screenshot)
        .await
        .expect_err("expected InvalidLease after release");
    assert_eq!(
        stale_err,
        PodraError::InvalidLease {
            lease_id: lease_a.id
        }
    );

    // Agent B can now bind the idle USB device.
    let lease_b = control
        .bind_agent(agent_b, &usb_id)
        .await
        .expect("second bind_agent failed");
    assert_eq!(lease_b.device_id, usb_id);

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::LeaseChanged {
                    state: DeviceState::AgentBound { lease_id, .. },
                    ..
                } if lease_id == &lease_b.id
            )
        })
    })
    .await;

    assert_strictly_increasing_seq(&collected);
    assert!(collected.iter().any(|e| matches!(
        &e.kind,
        FleetEventKind::AgentActionFinished {
            action,
            succeeded: true,
            ..
        } if action == "open_deep_link"
    )));
    assert!(collected.iter().any(|e| matches!(
        &e.kind,
        FleetEventKind::AgentActionFinished {
            action,
            succeeded: false,
            error: Some(_),
            ..
        } if action == "snapshot_save"
    )));
}

async fn scenario_human_takeover_parks_agent_allows_human_snapshot_and_resumes(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(
            AgentIdentity::new("claude").with_worktree("fix-auth"),
        ))
        .await
        .expect("acquire failed");

    let mut events = control.subscribe().await.expect("subscribe failed");

    let ticket = control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");
    assert_eq!(ticket.device_id, lease.device_id);
    assert_eq!(ticket.paused_lease_id, lease.id);

    // Double pause fails cleanly.
    let double_pause = control
        .pause_for_human(&lease.device_id)
        .await
        .expect_err("expected AlreadyInHumanTakeover");
    assert_eq!(
        double_pause,
        PodraError::AlreadyInHumanTakeover {
            device_id: lease.device_id.clone()
        }
    );

    // Launch an agent AppInstall while paused; it must park rather than execute.
    let ctrl_for_agent = Arc::clone(&control);
    let lease_id_for_agent = lease.id.clone();
    let mut agent_task = tokio::spawn(async move {
        ctrl_for_agent
            .exec(
                Target::Lease(lease_id_for_agent),
                DeviceOp::AppInstall {
                    apk_path: "/tmp/debug.apk".to_owned(),
                },
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !agent_task.is_finished(),
        "agent exec should remain parked while device is in HumanTakeover"
    );
    assert!(
        backend.executed_ops().is_empty(),
        "backend must not execute parked agent op during HumanTakeover"
    );

    // Human snapshot(Save) bypasses the barrier immediately.
    let snap_info = control
        .snapshot(
            Target::Human(lease.device_id.clone()),
            SnapshotOp::Save {
                name: "logged_in".to_owned(),
            },
        )
        .await
        .expect("human snapshot save should succeed during takeover");
    assert!(snap_info.snapshots.contains(&"logged_in".to_owned()));
    assert_eq!(snap_info.active_snapshot.as_deref(), Some("logged_in"));

    assert!(!agent_task.is_finished());

    // Hand back to agent -> parked call unblocks and completes.
    control
        .resume_agent(&lease.device_id)
        .await
        .expect("resume_agent failed");

    let agent_res = tokio::time::timeout(Duration::from_secs(2), &mut agent_task)
        .await
        .expect("parked agent call did not unblock after resume_agent")
        .expect("agent task panicked")
        .expect("unblocked agent exec failed");
    assert!(matches!(agent_res, DeviceOpResult::Ok { .. }));
    assert_eq!(backend.executed_ops().len(), 1);

    let resume_again = control
        .resume_agent(&lease.device_id)
        .await
        .expect_err("expected NotInHumanTakeover");
    assert_eq!(
        resume_again,
        PodraError::NotInHumanTakeover {
            device_id: lease.device_id.clone()
        }
    );

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionFinished {
                    action,
                    succeeded: true,
                    ..
                } if action == "app_install"
            )
        })
    })
    .await;

    assert_strictly_increasing_seq(&collected);
    let takeover_states: Vec<bool> = collected
        .iter()
        .filter_map(|e| match &e.kind {
            FleetEventKind::TakeoverChanged { active, .. } => Some(*active),
            _ => None,
        })
        .collect();
    assert_eq!(takeover_states, vec![true, false]);
}

async fn scenario_human_takeover_timeout_returns_paused_by_human(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("cursor")))
        .await
        .expect("acquire failed");

    let ticket = control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");

    let err = control
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::AppInstall {
                apk_path: "/tmp/app.apk".to_owned(),
            },
        )
        .await
        .expect_err("expected PausedByHuman timeout");
    assert_eq!(
        err,
        PodraError::PausedByHuman {
            device_id: lease.device_id.clone(),
            since_ms: ticket.since_ms,
        }
    );
    assert!(backend.executed_ops().is_empty());

    let listed = control.list_devices().await.expect("list_devices failed");
    assert!(matches!(listed[0].state, DeviceState::HumanTakeover { .. }));

    control
        .resume_agent(&lease.device_id)
        .await
        .expect("resume_agent failed");

    let res = control
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::AppClearData {
                package: "com.example.app".to_owned(),
            },
        )
        .await
        .expect("exec after resume should succeed");
    assert!(matches!(res, DeviceOpResult::Ok { .. }));
}

async fn scenario_ephemeral_cleanup_on_release_and_ttl_expiry(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let mut events = control.subscribe().await.expect("subscribe failed");

    let lease_release = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude-release"),
            spec: Default::default(),
            ephemeral: true,
            ttl_ms: Some(30_000),
        })
        .await
        .expect("acquire 1 failed");

    let lease_expire = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude-expire"),
            spec: Default::default(),
            ephemeral: true,
            ttl_ms: Some(60),
        })
        .await
        .expect("acquire 2 failed");

    // Clone 3 enters HumanTakeover with a short TTL — it must NOT be killed while human controls it.
    let lease_human_protected = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude-human"),
            spec: Default::default(),
            ephemeral: true,
            ttl_ms: Some(60),
        })
        .await
        .expect("acquire 3 failed");
    control
        .pause_for_human(&lease_human_protected.device_id)
        .await
        .expect("pause_for_human failed");

    // 1. Explicit release terminates ephemeral clone #1 immediately.
    control
        .release(&lease_release.id)
        .await
        .expect("release failed");
    assert!(
        backend
            .terminated_devices()
            .contains(&lease_release.device_id)
    );

    // 2. Wait for background TTL reaper to terminate expired clone #2.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if backend
            .terminated_devices()
            .contains(&lease_expire.device_id)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for TTL reaper to terminate expired ephemeral clone"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Clone #3 under HumanTakeover must still be alive.
    let remaining = control.list_devices().await.expect("list_devices failed");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, lease_human_protected.device_id);
    assert!(matches!(
        remaining[0].state,
        DeviceState::HumanTakeover { .. }
    ));

    // Releasing clone #3 even while paused cleans it up cleanly.
    control
        .release(&lease_human_protected.id)
        .await
        .expect("release while paused failed");
    assert_eq!(
        control
            .list_devices()
            .await
            .expect("list_devices failed")
            .len(),
        0
    );

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        let removed: HashSet<&DeviceId> = evs
            .iter()
            .filter_map(|e| match &e.kind {
                FleetEventKind::DeviceRemoved { device_id, .. } => Some(device_id),
                _ => None,
            })
            .collect();
        removed.contains(&lease_release.device_id)
            && removed.contains(&lease_expire.device_id)
            && removed.contains(&lease_human_protected.device_id)
    })
    .await;

    assert_strictly_increasing_seq(&collected);

    for dev_id in [&lease_release.device_id, &lease_expire.device_id] {
        let lease_idle_pos = collected.iter().position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::LeaseChanged {
                    device_id,
                    state: DeviceState::Idle,
                } if device_id == dev_id
            )
        });
        let removed_pos = collected.iter().position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, .. } if device_id == dev_id
            )
        });
        let (Some(idle_idx), Some(rem_idx)) = (lease_idle_pos, removed_pos) else {
            panic!("missing LeaseChanged(Idle) or DeviceRemoved event for {dev_id}: {collected:?}");
        };
        assert!(
            idle_idx < rem_idx,
            "LeaseChanged(Idle) must precede DeviceRemoved for {dev_id}"
        );
    }
}

// ============================================================================
// Mode A: In-Process Fleet<FakeDeviceBackend>
// ============================================================================

#[tokio::test]
async fn in_process_parallel_acquire_disjoint_and_ram_floor() {
    let harness = InProcessHarness::new(10 * GIB);
    scenario_parallel_acquire_disjoint_and_ram_floor(
        harness.control(),
        harness.backend,
        harness.memory_probe,
    )
    .await;
}

#[tokio::test]
async fn in_process_single_owner_lease_and_usb_binding() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_single_owner_lease_and_usb_binding(harness.control(), harness.backend).await;
}

#[tokio::test]
async fn in_process_human_takeover_parks_agent_allows_human_snapshot_and_resumes() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        takeover_wait_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_human_takeover_parks_agent_allows_human_snapshot_and_resumes(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_human_takeover_timeout_returns_paused_by_human() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        takeover_wait_timeout: Duration::from_millis(80),
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_human_takeover_timeout_returns_paused_by_human(harness.control(), harness.backend)
        .await;
}

#[tokio::test]
async fn in_process_ephemeral_cleanup_on_release_and_ttl_expiry() {
    let harness = InProcessHarness::new(20 * GIB);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reaper = harness
        .fleet
        .spawn_ttl_reaper(Duration::from_millis(20), shutdown_rx);

    scenario_ephemeral_cleanup_on_release_and_ttl_expiry(harness.control(), harness.backend).await;

    let _ = shutdown_tx.send(true);
    let _ = reaper.await;
}

#[tokio::test]
async fn in_process_reap_expired_leases_explicit_call() {
    let harness = InProcessHarness::new(16 * GIB);
    let lease = harness
        .fleet
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("short-ttl"),
            spec: Default::default(),
            ephemeral: true,
            ttl_ms: Some(30),
        })
        .await
        .expect("acquire failed");

    tokio::time::sleep(Duration::from_millis(50)).await;

    let reaped = harness
        .fleet
        .reap_expired_leases()
        .await
        .expect("reap_expired_leases failed");
    assert_eq!(reaped, vec![lease.device_id.clone()]);
    assert!(
        harness
            .backend
            .terminated_devices()
            .contains(&lease.device_id)
    );
}

// ============================================================================
// Mode B: End-to-End DaemonServer <-> DaemonClient over TempDir Unix Socket
// ============================================================================

#[tokio::test]
async fn daemon_parallel_acquire_disjoint_and_ram_floor() {
    let harness = DaemonHarness::new(10 * GIB);
    scenario_parallel_acquire_disjoint_and_ram_floor(
        harness.client(),
        Arc::clone(&harness.backend),
        harness.memory_probe.clone(),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_single_owner_lease_and_usb_binding() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_single_owner_lease_and_usb_binding(harness.client(), Arc::clone(&harness.backend))
        .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_human_takeover_parks_agent_allows_human_snapshot_and_resumes() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        takeover_wait_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_human_takeover_parks_agent_allows_human_snapshot_and_resumes(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_human_takeover_timeout_returns_paused_by_human() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        takeover_wait_timeout: Duration::from_millis(80),
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_human_takeover_timeout_returns_paused_by_human(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_ephemeral_cleanup_on_release_and_ttl_expiry() {
    let harness = DaemonHarness::new(20 * GIB);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reaper = harness
        .fleet
        .spawn_ttl_reaper(Duration::from_millis(20), shutdown_rx);

    scenario_ephemeral_cleanup_on_release_and_ttl_expiry(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;

    let _ = shutdown_tx.send(true);
    let _ = reaper.await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_event_subscription_receives_realtime_events() {
    let harness = DaemonHarness::new(16 * GIB);
    let subscriber = DaemonClient::new(harness.socket_path.clone());
    let actor = DaemonClient::new(harness.socket_path.clone());

    let mut rx = subscriber.subscribe().await.expect("subscribe failed");

    let lease = actor
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("gemini-cli")))
        .await
        .expect("acquire failed");

    // Verify real-time arrival before release is even called.
    let added = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("timed out waiting for DeviceAdded")
        .expect("recv failed");
    assert!(matches!(
        added.kind,
        FleetEventKind::DeviceAdded { ref device } if device.id == lease.device_id
    ));

    actor
        .exec(Target::Lease(lease.id.clone()), DeviceOp::UiTree)
        .await
        .expect("exec failed");
    actor.release(&lease.id).await.expect("release failed");

    let rest = collect_events_until(&mut rx, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, .. } if device_id == &lease.device_id
            )
        })
    })
    .await;

    let mut all = vec![added];
    all.extend(rest);
    assert_strictly_increasing_seq(&all);
    assert!(all.iter().any(|e| matches!(
        &e.kind,
        FleetEventKind::AgentActionStarted { action, .. } if action == "ui_tree"
    )));
    assert!(all.iter().any(|e| matches!(
        &e.kind,
        FleetEventKind::AgentActionFinished { action, succeeded: true, .. } if action == "ui_tree"
    )));

    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_cleans_up_stale_socket_and_removes_on_shutdown() {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("nested").join("daemon.sock");
    std::fs::create_dir_all(socket_path.parent().expect("parent")).expect("mkdir failed");
    // Simulate a real leftover stale Unix domain socket from a crashed daemon.
    {
        let _stale_listener =
            StdUnixListener::bind(&socket_path).expect("bind stale listener failed");
    }
    assert!(socket_path.exists());

    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    let handle = DaemonServer::bind(socket_path.clone(), fleet)
        .expect("DaemonServer::bind should replace stale socket")
        .spawn();

    let client = DaemonClient::new(socket_path.clone());
    let devices = client.list_devices().await.expect("list_devices failed");
    assert!(devices.is_empty());

    handle.shutdown().await.expect("shutdown failed");
    assert!(
        !socket_path.exists(),
        "socket file should be removed on graceful shutdown"
    );
}

#[tokio::test]
async fn daemon_refuses_to_overwrite_non_socket_file() {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let regular_file = temp_dir.path().join("important.txt");
    std::fs::write(&regular_file, b"do not delete").expect("write failed");

    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    let err = DaemonServer::bind(regular_file.clone(), fleet)
        .err()
        .expect("bind must refuse to overwrite a regular file");
    assert!(matches!(err, PodraError::Transport { .. }));
    assert_eq!(
        std::fs::read(&regular_file).expect("regular file should still exist"),
        b"do not delete"
    );
}

#[tokio::test]
async fn daemon_drop_without_serve_removes_socket() {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("unserved.sock");

    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    {
        let _server = DaemonServer::bind(socket_path.clone(), fleet).expect("bind failed");
        assert!(socket_path.exists());
    }
    assert!(
        !socket_path.exists(),
        "dropping DaemonServer without serve() should still remove the socket file"
    );
}

// ============================================================================
// Edge Cases & Error-Path Tests
// ============================================================================

#[tokio::test]
async fn spawn_failure_rolls_back_port_and_memory_reservation() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(6 * GIB, config);

    harness.backend.fail_next_spawn(PodraError::Backend {
        message: "simulated qemu boot crash".to_owned(),
    });

    let err = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect_err("expected backend spawn error");
    assert!(matches!(err, PodraError::Backend { .. }));

    // Port slot 0 (emulator-5554) and in-flight RAM reservation must have been rolled back.
    let lease = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("retry acquire after failed spawn should succeed");
    assert_eq!(lease.serial, "emulator-5554");

    // With max_emulator_slots = 1 and 1 active clone, a second acquire fails with NoAvailablePorts
    // once RAM allows it.
    harness.memory_probe.set_available_bytes(16 * GIB);
    let port_err = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("codex")))
        .await
        .expect_err("expected NoAvailablePorts");
    assert_eq!(port_err, PodraError::NoAvailablePorts);

    // Releasing frees the slot immediately.
    harness
        .fleet
        .release(&lease.id)
        .await
        .expect("release failed");
    let reused = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("codex")))
        .await
        .expect("acquire after slot release should succeed");
    assert_eq!(reused.serial, "emulator-5554");
}

#[tokio::test]
async fn release_during_human_takeover_unblocks_parked_agent_with_invalid_lease() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    let client = harness.client();

    let lease = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");
    client
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");

    let client_for_exec = Arc::clone(&client);
    let lease_id = lease.id.clone();
    let parked = tokio::spawn(async move {
        client_for_exec
            .exec(Target::Lease(lease_id), DeviceOp::Screenshot)
            .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!parked.is_finished());

    client.release(&lease.id).await.expect("release failed");

    let err = tokio::time::timeout(Duration::from_secs(2), parked)
        .await
        .expect("parked call should wake immediately on release")
        .expect("task panicked")
        .expect_err("expected InvalidLease after release");
    assert_eq!(err, PodraError::InvalidLease { lease_id: lease.id });

    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_refuses_to_clobber_active_live_socket() {
    let harness = DaemonHarness::new(16 * GIB);
    let second_bind = DaemonServer::bind(
        harness.socket_path.clone(),
        Arc::clone(&harness.fleet) as Arc<dyn FleetControl>,
    );
    assert!(
        matches!(second_bind, Err(PodraError::Transport { .. })),
        "binding over an active daemon socket must fail with Transport error"
    );

    // Original daemon still serves requests cleanly.
    let devices = harness
        .client()
        .list_devices()
        .await
        .expect("original daemon must remain healthy");
    assert!(devices.is_empty());

    harness.shutdown().await;
}

#[tokio::test]
async fn non_ephemeral_acquire_matches_spec_and_all_ops_roundtrip_over_daemon() {
    let harness = DaemonHarness::new(16 * GIB);
    let emu_id = DeviceId::new("persisted-emu-35");
    harness
        .backend
        .add_discovered_device(podra_core::DiscoveredDevice {
            handle: podra_core::DeviceHandle {
                id: emu_id.clone(),
                kind: DeviceKind::AndroidEmulator,
                serial: "emulator-5554".to_owned(),
                console_port: Some(5554),
                grpc_port: Some(8554),
            },
            name: "Pixel_9_API_35".to_owned(),
            api_level: Some(35),
            snapshots: vec!["golden".to_owned()],
        });

    let client = harness.client();

    // Spec mismatch returns NoAvailableDevice.
    let miss = client
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("   "), // whitespace normalizes cleanly
            spec: podra_core::DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                avd_name: None,
                api_level: Some(34),
                snapshot_name: None,
            },
            ephemeral: false,
            ttl_ms: None,
        })
        .await
        .expect_err("expected NoAvailableDevice");
    assert_eq!(miss, PodraError::NoAvailableDevice);

    // Matching non-ephemeral acquire binds existing idle emulator and normalizes empty agent name.
    let lease = client
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("   "),
            spec: podra_core::DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                avd_name: Some("Pixel_9_API_35".to_owned()),
                api_level: Some(35),
                snapshot_name: None,
            },
            ephemeral: false,
            ttl_ms: None,
        })
        .await
        .expect("non-ephemeral acquire failed");
    assert_eq!(lease.device_id, emu_id);
    assert!(!lease.ephemeral);
    assert_eq!(lease.agent.name, "unknown-agent");

    // Round-trip every DeviceOp & SnapshotOp variant over Unix socket JSON-RPC.
    let env_res = client
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::SetEnv {
                dark_mode: Some(true),
                font_scale: Some(1.25),
                locale: Some("ar".to_owned()),
                gps: Some((37.7749, -122.4194)),
                network: Some("lte".to_owned()),
                permissions: vec!["android.permission.CAMERA".to_owned()],
            },
        )
        .await
        .expect("SetEnv failed");
    assert!(matches!(env_res, DeviceOpResult::Ok { .. }));

    let logs_res = client
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::LogsErrors {
                since_ms: Some(1_700_000_000_000),
                package: Some("com.example.app".to_owned()),
            },
        )
        .await
        .expect("LogsErrors failed");
    assert!(matches!(logs_res, DeviceOpResult::Logs { ref entries } if !entries.is_empty()));

    let shot_res = client
        .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
        .await
        .expect("Screenshot failed");
    assert!(matches!(shot_res, DeviceOpResult::Screenshot { .. }));

    let listed_snaps = client
        .snapshot(Target::Lease(lease.id.clone()), SnapshotOp::List)
        .await
        .expect("SnapshotOp::List failed");
    assert_eq!(listed_snaps.snapshots, vec!["golden".to_owned()]);

    let restored = client
        .snapshot(
            Target::Lease(lease.id.clone()),
            SnapshotOp::Restore {
                name: "golden".to_owned(),
            },
        )
        .await
        .expect("SnapshotOp::Restore failed");
    assert_eq!(restored.active_snapshot.as_deref(), Some("golden"));

    let missing_snap = client
        .snapshot(
            Target::Lease(lease.id.clone()),
            SnapshotOp::Restore {
                name: "does-not-exist".to_owned(),
            },
        )
        .await
        .expect_err("expected SnapshotNotFound");
    assert_eq!(
        missing_snap,
        PodraError::SnapshotNotFound {
            name: "does-not-exist".to_owned()
        }
    );

    // Ephemeral spawn skips port 5554 already occupied by discovered emulator.
    let eph = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("ephemeral acquire failed");
    assert_eq!(eph.serial, "emulator-5556");

    harness.shutdown().await;
}

#[cfg(target_os = "macos")]
#[test]
fn system_memory_probe_reports_positive_available_ram_on_macos() {
    let probe = podra_core::SystemMemoryProbe;
    let available = probe.available_bytes();
    assert!(
        available > 0,
        "expected macOS host_statistics64 probe to report > 0 available bytes"
    );
}

#[tokio::test]
async fn daemon_handles_malformed_and_oversized_frames_without_crashing() {
    let harness = DaemonHarness::new(16 * GIB);

    // 1. Malformed JSON returns a structured PodraError::Protocol response.
    {
        let stream = UnixStream::connect(&harness.socket_path)
            .await
            .expect("connect failed");
        let (read_half, mut write_half) = stream.into_split();
        write_half
            .write_all(b"{not-valid-json\n")
            .await
            .expect("write failed");
        write_half.flush().await.expect("flush failed");

        let mut reader = BufReader::new(read_half);
        let resp = read_frame::<_, DaemonResponse>(&mut reader)
            .await
            .expect("read_frame failed")
            .expect("expected protocol error response");
        assert!(matches!(
            resp,
            DaemonResponse::Err {
                error: PodraError::Protocol { .. }
            }
        ));
    }

    // 2. Oversized frame (> MAX_FRAME_BYTES) returns PodraError::Protocol without crashing daemon.
    {
        let stream = UnixStream::connect(&harness.socket_path)
            .await
            .expect("connect failed");
        let (read_half, mut write_half) = stream.into_split();
        let oversized = vec![b'a'; MAX_FRAME_BYTES + 16];
        let _ = write_half.write_all(&oversized).await;
        let _ = write_half.write_all(b"\n").await;
        let _ = write_half.flush().await;

        let mut reader = BufReader::new(read_half);
        let resp = read_frame::<_, DaemonResponse>(&mut reader)
            .await
            .expect("read_frame failed")
            .expect("expected protocol error response for oversized frame");
        assert!(matches!(
            resp,
            DaemonResponse::Err {
                error: PodraError::Protocol { .. }
            }
        ));
    }

    // 3. Daemon remains completely healthy for normal clients afterward.
    let devices = harness
        .client()
        .list_devices()
        .await
        .expect("daemon should remain healthy after malformed/oversized frames");
    assert!(devices.is_empty());

    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_event_subscription_recovers_from_lagged_stream() {
    let config = FleetConfig {
        event_channel_capacity: 16,
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    let client = DaemonClient::new(harness.socket_path.clone()).with_event_channel_capacity(16);

    // Raw socket subscriber that intentionally stops reading so the kernel socket buffer
    // backpressures the server and forces `broadcast::RecvError::Lagged` on the server side.
    let raw_stream = UnixStream::connect(&harness.socket_path)
        .await
        .expect("raw connect failed");
    let (raw_read, mut raw_write) = raw_stream.into_split();
    let mut raw_reader = BufReader::new(raw_read);
    write_frame(&mut raw_write, &DaemonRequest::Subscribe)
        .await
        .expect("raw subscribe write failed");
    let raw_ack = read_frame::<_, DaemonResponse>(&mut raw_reader)
        .await
        .expect("raw ack read failed")
        .expect("expected raw ack");
    assert!(matches!(
        raw_ack,
        DaemonResponse::Ok {
            payload: DaemonResult::Subscribed
        }
    ));

    let mut rx = client.subscribe().await.expect("subscribe failed");
    let lease = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");

    // Emit a burst large enough to overflow both the 16-slot broadcast channel and the socket buffer.
    for _ in 0..80 {
        client
            .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
            .await
            .expect("exec failed");
    }

    // Emit a sentinel operation after the burst and verify both subscribers recover and receive it.
    client
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::OpenDeepLink {
                uri: "podra://after-lag".to_owned(),
            },
        )
        .await
        .expect("sentinel exec failed");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut saw_raw_lagged = false;
    let mut saw_raw_sentinel = false;
    while !saw_raw_sentinel {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out draining raw lagged subscriber (saw_raw_lagged={saw_raw_lagged})"
        );
        let frame = tokio::time::timeout(
            remaining,
            read_frame::<_, EventStreamFrame>(&mut raw_reader),
        )
        .await
        .expect("timed out reading raw frame")
        .expect("raw frame error")
        .expect("raw stream closed early");
        match frame {
            EventStreamFrame::Lagged { skipped } if skipped > 0 => {
                saw_raw_lagged = true;
            }
            EventStreamFrame::Lagged { .. } => {}
            EventStreamFrame::Event { event } => {
                if matches!(
                    event.kind,
                    FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                    if action == "open_deep_link"
                ) {
                    saw_raw_sentinel = true;
                }
            }
        }
    }
    assert!(
        saw_raw_lagged,
        "expected server to emit EventStreamFrame::Lagged under backpressure"
    );

    let mut saw_sentinel = false;
    while !saw_sentinel {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for post-lag event over daemon subscription"
        );
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Ok(ev)) => {
                if matches!(
                    ev.kind,
                    FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                    if action == "open_deep_link"
                ) {
                    saw_sentinel = true;
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                // Expected on the client's local broadcast channel; keep reading.
            }
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                panic!("subscription channel closed unexpectedly after lag");
            }
            Err(_) => panic!("timed out waiting for post-lag event"),
        }
    }

    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_shutdown_does_not_hang_with_idle_and_parked_clients() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(60),
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    let client = harness.client();

    let lease = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");
    client
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");

    // 1. Connect an idle raw client that never sends a single byte.
    let _idle_stream = UnixStream::connect(&harness.socket_path)
        .await
        .expect("idle connect failed");

    // 2. Connect an active event subscriber.
    let _sub_rx = client.subscribe().await.expect("subscribe failed");

    // 3. Park an agent RPC on HumanTakeover (60s timeout).
    let client_for_parked = Arc::clone(&client);
    let parked_lease = lease.id.clone();
    let parked_task = tokio::spawn(async move {
        client_for_parked
            .exec(Target::Lease(parked_lease), DeviceOp::Screenshot)
            .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!parked_task.is_finished());

    // Graceful shutdown must complete promptly instead of hanging for 60 seconds.
    tokio::time::timeout(Duration::from_secs(2), harness.shutdown())
        .await
        .expect("daemon shutdown hung on idle or parked clients");

    let parked_res = tokio::time::timeout(Duration::from_secs(2), parked_task)
        .await
        .expect("parked client task did not unblock after daemon shutdown")
        .expect("parked task panicked");
    assert!(matches!(parked_res, Err(PodraError::Transport { .. })));
}

#[tokio::test]
async fn ephemeral_release_holds_ports_and_defers_device_removed_until_terminate_completes() {
    let harness = InProcessHarness::new(16 * GIB);
    let mut events = harness.fleet.subscribe().await.expect("subscribe failed");

    let lease_a = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-a")))
        .await
        .expect("acquire A failed");
    assert_eq!(lease_a.serial, "emulator-5554");

    // Simulate slow QEMU teardown (80ms).
    harness
        .backend
        .set_terminate_delay(Some(Duration::from_millis(80)));

    let fleet_for_release = Arc::clone(&harness.fleet);
    let lease_a_id = lease_a.id.clone();
    let release_task = tokio::spawn(async move { fleet_for_release.release(&lease_a_id).await });

    // Give release time to enter backend.terminate().
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!release_task.is_finished());

    // Concurrent acquire MUST NOT collide with port 5554 while terminate() is still running!
    let lease_b = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-b")))
        .await
        .expect("acquire B failed");
    assert_eq!(
        lease_b.serial, "emulator-5556",
        "port 5554 must stay reserved until backend.terminate() finishes"
    );

    release_task
        .await
        .expect("release task panicked")
        .expect("release failed");
    assert!(
        harness
            .backend
            .terminated_devices()
            .contains(&lease_a.device_id)
    );

    // Once terminate() completed, port 5554 is free again for a new clone.
    let lease_c = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-c")))
        .await
        .expect("acquire C failed");
    assert_eq!(lease_c.serial, "emulator-5554");

    // Verify DeviceRemoved for A was emitted AFTER B was added (i.e. after terminate finished).
    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceAdded { device } if device.id == lease_c.device_id
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&collected);

    let b_added = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceAdded { device } if device.id == lease_b.device_id
            )
        })
        .expect("missing DeviceAdded for B");
    let a_removed = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, .. } if device_id == &lease_a.device_id
            )
        })
        .expect("missing DeviceRemoved for A");
    assert!(
        b_added < a_removed,
        "DeviceRemoved for A must occur after slow terminate finishes, not before"
    );
}

#[tokio::test]
async fn refresh_devices_removes_disconnected_usb_and_wakes_parked_agent() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    let usb_id = DeviceId::new("usb-pixel-unplug");
    harness
        .backend
        .add_usb_device(usb_id.clone(), "Pixel 9 Pro", "USB-999", Some(35));

    let mut events = harness.fleet.subscribe().await.expect("subscribe failed");
    let lease = harness
        .fleet
        .bind_agent(AgentIdentity::new("claude"), &usb_id)
        .await
        .expect("bind_agent failed");
    harness
        .fleet
        .pause_for_human(&usb_id)
        .await
        .expect("pause_for_human failed");

    let fleet_for_exec = Arc::clone(&harness.fleet);
    let lease_id = lease.id.clone();
    let parked = tokio::spawn(async move {
        fleet_for_exec
            .exec(Target::Lease(lease_id), DeviceOp::Screenshot)
            .await
    });

    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(!parked.is_finished());

    // Simulate physical USB cable unplug + backend refresh.
    assert!(harness.backend.remove_discovered_device(&usb_id));
    harness
        .fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");

    // Parked agent wakes immediately with InvalidLease instead of waiting 10s.
    let err = tokio::time::timeout(Duration::from_secs(2), parked)
        .await
        .expect("parked agent should wake immediately on USB disconnect")
        .expect("task panicked")
        .expect_err("expected InvalidLease");
    assert_eq!(err, PodraError::InvalidLease { lease_id: lease.id });

    assert!(
        harness
            .fleet
            .list_devices()
            .await
            .expect("list_devices failed")
            .is_empty()
    );

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, reason }
                if device_id == &usb_id && reason == "disconnected"
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&collected);
}

#[tokio::test]
async fn non_ephemeral_acquire_filters_by_snapshot_name() {
    let harness = InProcessHarness::new(16 * GIB);
    let emu_id = DeviceId::new("persisted-emu-snaps");
    harness
        .backend
        .add_discovered_device(podra_core::DiscoveredDevice {
            handle: podra_core::DeviceHandle {
                id: emu_id.clone(),
                kind: DeviceKind::AndroidEmulator,
                serial: "emulator-5554".to_owned(),
                console_port: Some(5554),
                grpc_port: Some(8554),
            },
            name: "Pixel_9_API_35".to_owned(),
            api_level: Some(35),
            snapshots: vec!["golden".to_owned(), "logged_in".to_owned()],
        });

    let miss = harness
        .fleet
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                avd_name: None,
                api_level: None,
                snapshot_name: Some("missing_snap".to_owned()),
            },
            ephemeral: false,
            ttl_ms: None,
        })
        .await
        .expect_err("expected NoAvailableDevice when snapshot_name is absent");
    assert_eq!(miss, PodraError::NoAvailableDevice);

    let lease = harness
        .fleet
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                avd_name: None,
                api_level: None,
                snapshot_name: Some("logged_in".to_owned()),
            },
            ephemeral: false,
            ttl_ms: None,
        })
        .await
        .expect("matching snapshot_name should acquire device");
    assert_eq!(lease.device_id, emu_id);
}

#[tokio::test]
async fn concurrent_takeover_resume_exec_stress() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(5),
        event_channel_capacity: 1024,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    let mut events = harness.fleet.subscribe().await.expect("subscribe failed");

    let lease = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new(
            "stress-agent",
        )))
        .await
        .expect("acquire failed");

    // Repeatedly race pause_for_human / resume_agent against concurrent agent exec calls.
    let fleet_toggler = Arc::clone(&harness.fleet);
    let dev_id = lease.device_id.clone();
    let toggler = tokio::spawn(async move {
        for _ in 0..25 {
            if fleet_toggler.pause_for_human(&dev_id).await.is_ok() {
                tokio::task::yield_now().await;
                fleet_toggler
                    .resume_agent(&dev_id)
                    .await
                    .expect("resume_agent after pause must succeed");
            }
            tokio::task::yield_now().await;
        }
    });

    let mut exec_tasks = Vec::new();
    for i in 0..25 {
        let fleet = Arc::clone(&harness.fleet);
        let lease_id = lease.id.clone();
        exec_tasks.push(tokio::spawn(async move {
            fleet
                .exec(
                    Target::Lease(lease_id),
                    DeviceOp::AppInstall {
                        apk_path: format!("/tmp/app-{i}.apk"),
                    },
                )
                .await
        }));
    }

    tokio::time::timeout(Duration::from_secs(5), toggler)
        .await
        .expect("toggler task deadlocked")
        .expect("toggler panicked");

    for task in exec_tasks {
        let res = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("agent exec deadlocked or lost wakeup")
            .expect("exec task panicked")
            .expect("agent exec failed unexpectedly");
        assert!(matches!(res, DeviceOpResult::Ok { .. }));
    }

    assert_eq!(harness.backend.executed_ops().len(), 25);

    let mut drained = Vec::new();
    while let Ok(ev) = events.try_recv() {
        drained.push(ev);
    }
    assert_strictly_increasing_seq(&drained);
}
