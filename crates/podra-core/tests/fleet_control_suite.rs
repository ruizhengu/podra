use std::collections::HashSet;
use std::future::Future;
use std::os::unix::net::UnixListener as StdUnixListener;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    AcquireRequest, AgentIdentity, CloneSpec, DaemonClient, DaemonHandle, DaemonServer,
    DeviceBackend, DeviceHandle, DeviceId, DeviceInstanceId, DeviceKind, DeviceOp, DeviceOpResult,
    DeviceSpec, DeviceState, DiscoveredDevice, Fleet, FleetConfig, FleetControl, FleetEvent,
    FleetEventKind, HealthState, Lease, LeaseId, MemoryProbe, PodraError, ResumeMode, SnapshotInfo,
    SnapshotOp, SpawnedDevice, TakeoverTicket, Target,
    types::{
        MAX_AGENT_NAME_BYTES, MAX_AGENT_SESSION_ID_BYTES, MAX_AGENT_WORKTREE_BYTES,
        MAX_MANAGED_DEVICES, MAX_METADATA_FIELD_BYTES, MAX_SNAPSHOTS_PER_DEVICE,
    },
};
use tempfile::TempDir;
use tokio::net::UnixStream;
use tokio::sync::{Notify, broadcast, watch};

const GIB: u64 = 1024 * 1024 * 1024;

fn default_test_config() -> FleetConfig {
    FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        default_lease_ttl: Duration::from_secs(60),
        takeover_wait_timeout: Duration::from_millis(250),
        ..Default::default()
    }
}

fn build_test_fleet(
    available_ram_bytes: u64,
    config: FleetConfig,
) -> (
    Arc<Fleet<FakeDeviceBackend>>,
    Arc<FakeDeviceBackend>,
    FakeMemoryProbe,
) {
    let backend = Arc::new(FakeDeviceBackend::new());
    let memory_probe = FakeMemoryProbe::new(available_ram_bytes);
    backend.link_memory_probe(memory_probe.clone(), config.clone_ram_estimate_bytes);
    let fleet = Arc::new(Fleet::with_memory_probe(
        Arc::clone(&backend),
        config,
        Arc::new(memory_probe.clone()),
    ));
    (fleet, backend, memory_probe)
}

struct InProcessHarness {
    fleet: Arc<Fleet<FakeDeviceBackend>>,
    backend: Arc<FakeDeviceBackend>,
    memory_probe: FakeMemoryProbe,
}

impl InProcessHarness {
    fn new(available_ram_bytes: u64) -> Self {
        Self::with_config(available_ram_bytes, default_test_config())
    }

    fn with_config(available_ram_bytes: u64, config: FleetConfig) -> Self {
        let (fleet, backend, memory_probe) = build_test_fleet(available_ram_bytes, config);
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
    event_channel_capacity: usize,
    fleet: Arc<Fleet<FakeDeviceBackend>>,
    backend: Arc<FakeDeviceBackend>,
    memory_probe: FakeMemoryProbe,
    server: Option<DaemonHandle>,
}

impl DaemonHarness {
    fn new(available_ram_bytes: u64) -> Self {
        Self::with_config(available_ram_bytes, default_test_config())
    }

    fn with_config(available_ram_bytes: u64, mut config: FleetConfig) -> Self {
        let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
        let socket_path = temp_dir.path().join("daemon.sock");
        config.socket_path = socket_path.clone();

        let event_channel_capacity = config.event_channel_capacity;
        let (fleet, backend, memory_probe) = build_test_fleet(available_ram_bytes, config);

        let server = DaemonServer::bind(
            socket_path.clone(),
            Arc::clone(&fleet) as Arc<dyn FleetControl>,
        )
        .expect("DaemonServer::bind failed")
        .spawn();

        Self {
            _temp_dir: temp_dir,
            socket_path,
            event_channel_capacity,
            fleet,
            backend,
            memory_probe,
            server: Some(server),
        }
    }

    fn client(&self) -> Arc<dyn FleetControl> {
        Arc::new(
            DaemonClient::new(self.socket_path.clone())
                .with_event_channel_capacity(self.event_channel_capacity),
        )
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
    let agent = AgentIdentity::new("claude").with_worktree("fix-auth");
    let lease = control
        .acquire(AcquireRequest::ephemeral(agent.clone()))
        .await
        .expect("acquire failed");

    let mut events = control.subscribe().await.expect("subscribe failed");

    // Human cannot bypass an AgentBound device before calling pause_for_human.
    let rejected_human = control
        .exec(Target::Human(lease.device_id.clone()), DeviceOp::Screenshot)
        .await
        .expect_err("Target::Human must be rejected while AgentBound");
    assert_eq!(
        rejected_human,
        PodraError::DeviceAlreadyLeased {
            device_id: lease.device_id.clone()
        }
    );

    let ticket = control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");
    assert_eq!(ticket.device_id, lease.device_id);
    assert_eq!(ticket.paused_lease_id, lease.id);

    // Public DeviceState::HumanTakeover exposes { paused_lease_id, agent, since_ms, takeover_id }.
    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(
        listed[0].state,
        DeviceState::HumanTakeover {
            paused_lease_id: lease.id.clone(),
            agent: agent.clone(),
            since_ms: ticket.since_ms,
            takeover_id: ticket.takeover_id,
        }
    );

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

    let takeover_on_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::TakeoverChanged { active: true, .. }
            )
        })
        .expect("missing TakeoverChanged(true)");
    let parked_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionParked {
                    device_id,
                    lease_id,
                    agent: ev_agent,
                    action,
                } if device_id == &lease.device_id
                    && lease_id == &lease.id
                    && ev_agent == &agent
                    && action == "app_install"
            )
        })
        .expect("missing AgentActionParked event");
    let takeover_off_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::TakeoverChanged { active: false, .. }
            )
        })
        .expect("missing TakeoverChanged(false)");
    let started_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionStarted { action, .. } if action == "app_install"
            )
        })
        .expect("missing AgentActionStarted");
    assert!(
        takeover_on_idx < parked_idx
            && parked_idx < takeover_off_idx
            && takeover_off_idx < started_idx,
        "expected TakeoverChanged(true) -> AgentActionParked -> TakeoverChanged(false) -> AgentActionStarted, got {collected:?}"
    );
}

async fn scenario_human_takeover_timeout_returns_paused_by_human(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("cursor")))
        .await
        .expect("acquire failed");

    let mut events = control.subscribe().await.expect("subscribe failed");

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

    // Resume first and collect all the way through TakeoverChanged(active=false) before checking
    // for absent AgentActionStarted events so a late start from the timed-out call cannot hide.
    control
        .resume_agent(&lease.device_id)
        .await
        .expect("resume_agent failed");

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                e.kind,
                FleetEventKind::TakeoverChanged { active: false, .. }
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&collected);
    assert!(
        collected.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionParked { action, .. } if action == "app_install"
            )
        }),
        "expected AgentActionParked for timed-out app_install: {collected:?}"
    );
    assert!(
        !collected
            .iter()
            .any(|e| matches!(e.kind, FleetEventKind::AgentActionStarted { .. })),
        "timed-out parked call must not emit AgentActionStarted: {collected:?}"
    );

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

    // Standard release refuses while paused; authorized `force_release` cleans it up cleanly.
    assert!(matches!(
        control.release(&lease_human_protected.id).await,
        Err(PodraError::PausedByHuman { .. })
    ));
    control
        .force_release(&lease_human_protected.id)
        .await
        .expect("force_release while paused failed");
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

async fn scenario_spawn_failure_rolls_back_port_and_memory_reservation(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
    memory_probe: FakeMemoryProbe,
) {
    backend.fail_next_spawn(PodraError::Backend {
        message: "simulated qemu boot crash".to_owned(),
    });

    let err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect_err("expected backend spawn error");
    assert!(matches!(err, PodraError::Backend { .. }));

    // Port slot 0 (emulator-5554) and in-flight RAM reservation must have been rolled back.
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("retry acquire after failed spawn should succeed");
    assert_eq!(lease.serial, "emulator-5554");

    // With max_emulator_slots = 1 and 1 active clone, a second acquire fails with NoAvailablePorts
    // once RAM allows it.
    memory_probe.set_available_bytes(16 * GIB);
    let port_err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("codex")))
        .await
        .expect_err("expected NoAvailablePorts");
    assert_eq!(port_err, PodraError::NoAvailablePorts);

    // Releasing frees the slot immediately.
    control.release(&lease.id).await.expect("release failed");
    let reused = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("codex")))
        .await
        .expect("acquire after slot release should succeed");
    assert_eq!(reused.serial, "emulator-5554");
}

async fn scenario_force_release_during_human_takeover_unblocks_parked_agent_with_invalid_lease(
    control: Arc<dyn FleetControl>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");
    control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");

    let ctrl_for_exec = Arc::clone(&control);
    let lease_id = lease.id.clone();
    let parked = tokio::spawn(async move {
        ctrl_for_exec
            .exec(Target::Lease(lease_id), DeviceOp::Screenshot)
            .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!parked.is_finished());

    // Standard `release` must refuse during HumanTakeover so a suspended agent cannot abort
    // an operator's active takeover or kill the clone underneath them.
    let paused_err = control
        .release(&lease.id)
        .await
        .expect_err("release must fail with PausedByHuman during HumanTakeover");
    assert!(
        matches!(
            paused_err,
            PodraError::PausedByHuman { ref device_id, .. } if *device_id == lease.device_id
        ),
        "expected PausedByHuman, got {paused_err:?}"
    );
    assert!(
        !parked.is_finished(),
        "rejected release must leave parked agent operation paused"
    );

    // Authorized human teardown via `force_release` tears down the takeover and wakes parked calls.
    control
        .force_release(&lease.id)
        .await
        .expect("force_release failed");

    let err = tokio::time::timeout(Duration::from_secs(2), parked)
        .await
        .expect("parked call should wake immediately on force_release")
        .expect("task panicked")
        .expect_err("expected InvalidLease after force_release");
    assert_eq!(err, PodraError::InvalidLease { lease_id: lease.id });
}

async fn scenario_non_ephemeral_acquire_matches_spec_and_all_ops_roundtrip(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let emu_id = DeviceId::new("persisted-emu-35");
    backend.add_discovered_device(DiscoveredDevice {
        handle: DeviceHandle {
            id: emu_id.clone(),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5554".to_owned(),
            console_port: Some(5554),
            grpc_port: Some(8554),
        },
        name: "Pixel_9_API_35".to_owned(),
        api_level: Some(35),
        snapshots: vec!["golden".to_owned()],
    });

    // Spec mismatch returns NoAvailableDevice.
    let miss = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("   "),
            spec: DeviceSpec {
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
    let lease = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("   "),
            spec: DeviceSpec {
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

    // Round-trip every DeviceOp & SnapshotOp variant.
    let env_res = control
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

    let logs_res = control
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

    let shot_res = control
        .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
        .await
        .expect("Screenshot failed");
    assert!(matches!(shot_res, DeviceOpResult::Screenshot { .. }));

    let listed_snaps = control
        .snapshot(Target::Lease(lease.id.clone()), SnapshotOp::List)
        .await
        .expect("SnapshotOp::List failed");
    assert_eq!(listed_snaps.snapshots, vec!["golden".to_owned()]);

    let restored = control
        .snapshot(
            Target::Lease(lease.id.clone()),
            SnapshotOp::Restore {
                name: "golden".to_owned(),
            },
        )
        .await
        .expect("SnapshotOp::Restore failed");
    assert_eq!(restored.active_snapshot.as_deref(), Some("golden"));

    let missing_snap = control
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
    let eph = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("ephemeral acquire failed");
    assert_eq!(eph.serial, "emulator-5556");
}

async fn scenario_non_ephemeral_acquire_filters_by_snapshot_name(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let emu_id = DeviceId::new("persisted-emu-snaps");
    backend.add_discovered_device(DiscoveredDevice {
        handle: DeviceHandle {
            id: emu_id.clone(),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5554".to_owned(),
            console_port: Some(5554),
            grpc_port: Some(8554),
        },
        name: "Pixel_9_API_35".to_owned(),
        api_level: Some(35),
        snapshots: vec!["golden".to_owned(), "logged_in".to_owned()],
    });

    let miss = control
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

    let lease = control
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

async fn scenario_ephemeral_release_holds_ports_and_defers_device_removed_until_terminate_completes(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let mut events = control.subscribe().await.expect("subscribe failed");

    let lease_a = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-a")))
        .await
        .expect("acquire A failed");
    assert_eq!(lease_a.serial, "emulator-5554");

    // Hold backend.terminate() deterministically via BackendGate.
    let terminate_gate = backend.arm_terminate_gate();

    let ctrl_for_release = Arc::clone(&control);
    let lease_a_id = lease_a.id.clone();
    let release_task = tokio::spawn(async move { ctrl_for_release.release(&lease_a_id).await });

    tokio::time::timeout(Duration::from_secs(2), terminate_gate.wait_entered())
        .await
        .expect("release did not enter backend.terminate()");
    assert!(!release_task.is_finished());

    // Concurrent acquire MUST NOT collide with port 5554 while terminate() is still running!
    let lease_b = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-b")))
        .await
        .expect("acquire B failed");
    assert_eq!(
        lease_b.serial, "emulator-5556",
        "port 5554 must stay reserved until backend.terminate() finishes"
    );

    terminate_gate.release();
    release_task
        .await
        .expect("release task panicked")
        .expect("release failed");
    assert!(backend.terminated_devices().contains(&lease_a.device_id));

    // Once terminate() completed, port 5554 is free again for a new clone.
    let lease_c = control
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

async fn scenario_concurrent_takeover_resume_exec_stress(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let mut events = control.subscribe().await.expect("subscribe failed");

    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new(
            "stress-agent",
        )))
        .await
        .expect("acquire failed");

    // Repeatedly race pause_for_human / resume_agent against concurrent agent exec calls.
    let ctrl_toggler = Arc::clone(&control);
    let dev_id = lease.device_id.clone();
    let toggler = tokio::spawn(async move {
        for _ in 0..25 {
            if ctrl_toggler.pause_for_human(&dev_id).await.is_ok() {
                tokio::task::yield_now().await;
                ctrl_toggler
                    .resume_agent(&dev_id)
                    .await
                    .expect("resume_agent after pause must succeed");
            }
            tokio::task::yield_now().await;
        }
    });

    let mut exec_tasks = Vec::new();
    for i in 0..25 {
        let ctrl = Arc::clone(&control);
        let lease_id = lease.id.clone();
        exec_tasks.push(tokio::spawn(async move {
            ctrl.exec(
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

    assert_eq!(backend.executed_ops().len(), 25);

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter()
            .filter(|e| {
                matches!(
                    &e.kind,
                    FleetEventKind::AgentActionFinished {
                        action,
                        succeeded: true,
                        ..
                    } if action == "app_install"
                )
            })
            .count()
            >= 25
    })
    .await;
    assert_strictly_increasing_seq(&collected);
}

async fn scenario_health_recover_retries_offline_exec_and_snapshot(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");

    // 1. Recoverable DeviceOffline on exec -> invokes health_recover once and retries successfully.
    backend.fail_next_exec(PodraError::DeviceOffline {
        device_id: lease.device_id.clone(),
        message: "adb transport offline".to_owned(),
    });
    let res = control
        .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
        .await
        .expect("exec should succeed after health_recover retry");
    assert!(matches!(res, DeviceOpResult::Screenshot { .. }));
    assert_eq!(
        backend.health_recover_calls(),
        vec![lease.device_id.clone()]
    );

    // 2. Recoverable DeviceOffline on snapshot -> invokes health_recover once and retries successfully.
    backend.fail_next_snapshot(PodraError::DeviceOffline {
        device_id: lease.device_id.clone(),
        message: "grpc channel transient drop".to_owned(),
    });
    let snap = control
        .snapshot(
            Target::Lease(lease.id.clone()),
            SnapshotOp::Save {
                name: "after_recovery".to_owned(),
            },
        )
        .await
        .expect("snapshot should succeed after health_recover retry");
    assert!(snap.snapshots.contains(&"after_recovery".to_owned()));
    assert_eq!(
        backend.health_recover_calls(),
        vec![lease.device_id.clone(), lease.device_id.clone()]
    );

    // 3. When health_recover reports Unhealthy, Fleet returns the DeviceOffline error without retrying.
    backend.set_health_recover_result(Some(Ok(HealthState::Unhealthy {
        reason: "usb power lost".to_owned(),
    })));
    backend.fail_next_exec(PodraError::DeviceOffline {
        device_id: lease.device_id.clone(),
        message: "device offline".to_owned(),
    });
    let err = control
        .exec(Target::Lease(lease.id.clone()), DeviceOp::UiTree)
        .await
        .expect_err("unhealthy recovery must surface DeviceOffline");
    assert!(matches!(err, PodraError::DeviceOffline { .. }));
    assert_eq!(backend.health_recover_calls().len(), 3);

    // 4. When health_recover itself returns Err, Fleet surfaces the original DeviceOffline without retrying.
    backend.set_health_recover_result(Some(Err(PodraError::Backend {
        message: "adb server restart failed".to_owned(),
    })));
    backend.fail_next_exec(PodraError::DeviceOffline {
        device_id: lease.device_id.clone(),
        message: "offline before recover error".to_owned(),
    });
    let err = control
        .exec(Target::Lease(lease.id.clone()), DeviceOp::UiTree)
        .await
        .expect_err("failed recovery must surface DeviceOffline");
    assert!(matches!(err, PodraError::DeviceOffline { .. }));
    assert_eq!(backend.health_recover_calls().len(), 4);

    // 5. Two consecutive DeviceOffline errors invoke health_recover ONLY ONCE (bounded single retry).
    backend.set_health_recover_result(None);
    backend.fail_next_exec(PodraError::DeviceOffline {
        device_id: lease.device_id.clone(),
        message: "offline attempt 1".to_owned(),
    });
    backend.fail_next_exec(PodraError::DeviceOffline {
        device_id: lease.device_id.clone(),
        message: "offline attempt 2".to_owned(),
    });
    let err = control
        .exec(Target::Lease(lease.id.clone()), DeviceOp::UiTree)
        .await
        .expect_err("second DeviceOffline must fail after single retry");
    assert!(matches!(
        err,
        PodraError::DeviceOffline { ref message, .. } if message == "offline attempt 2"
    ));
    assert_eq!(backend.health_recover_calls().len(), 5);

    // 6. Non-recoverable Backend error does NOT invoke health_recover.
    backend.set_health_recover_result(None);
    backend.fail_next_exec(PodraError::Backend {
        message: "apk parse error".to_owned(),
    });
    let err = control
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::AppInstall {
                apk_path: "/tmp/corrupt.apk".to_owned(),
            },
        )
        .await
        .expect_err("permanent backend error must not be retried");
    assert!(matches!(err, PodraError::Backend { .. }));
    assert_eq!(backend.health_recover_calls().len(), 5);
}

async fn scenario_human_target_guard_and_per_device_op_serialization(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let usb_id = DeviceId::new("usb-guard-test");
    backend.add_usb_device(usb_id.clone(), "Pixel 9", "USB-GUARD-1", Some(35));

    // Target::Human is allowed while device is Idle.
    let idle_res = control
        .exec(Target::Human(usb_id.clone()), DeviceOp::Screenshot)
        .await
        .expect("Target::Human must succeed on Idle device");
    assert!(matches!(idle_res, DeviceOpResult::Screenshot { .. }));

    // Bind an agent; Target::Human must now be rejected until pause_for_human is called.
    let lease = control
        .bind_agent(AgentIdentity::new("claude"), &usb_id)
        .await
        .expect("bind_agent failed");

    let err = control
        .exec(Target::Human(usb_id.clone()), DeviceOp::Screenshot)
        .await
        .expect_err("Target::Human must fail on AgentBound device");
    assert_eq!(
        err,
        PodraError::DeviceAlreadyLeased {
            device_id: usb_id.clone()
        }
    );

    // Verify per-device op serialization: pause_for_human waits for an in-flight exec to finish
    // so AgentActionFinished strictly precedes TakeoverChanged(active=true).
    let mut events = control.subscribe().await.expect("subscribe failed");
    let exec_gate = backend.arm_exec_gate();

    let ctrl_exec = Arc::clone(&control);
    let lease_id = lease.id.clone();
    let exec_task = tokio::spawn(async move {
        ctrl_exec
            .exec(
                Target::Lease(lease_id),
                DeviceOp::AppInstall {
                    apk_path: "/tmp/slow.apk".to_owned(),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), exec_gate.wait_entered())
        .await
        .expect("exec did not enter backend.exec()");
    assert!(!exec_task.is_finished());

    let ctrl_pause = Arc::clone(&control);
    let pause_dev = usb_id.clone();
    let pause_task = tokio::spawn(async move { ctrl_pause.pause_for_human(&pause_dev).await });
    tokio::task::yield_now().await;
    assert!(
        !pause_task.is_finished(),
        "pause_for_human must wait while exec holds op_lock"
    );

    exec_gate.release();
    let ticket = pause_task
        .await
        .expect("pause task panicked")
        .expect("pause_for_human failed");
    assert_eq!(ticket.paused_lease_id, lease.id);

    exec_task
        .await
        .expect("exec task panicked")
        .expect("in-flight exec should succeed cleanly");

    let collected = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter()
            .any(|e| matches!(e.kind, FleetEventKind::TakeoverChanged { active: true, .. }))
    })
    .await;
    assert_strictly_increasing_seq(&collected);

    let started_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionStarted { action, .. } if action == "app_install"
            )
        })
        .expect("missing AgentActionStarted");
    let finished_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionFinished { action, succeeded: true, .. }
                if action == "app_install"
            )
        })
        .expect("missing AgentActionFinished");
    let takeover_idx = collected
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::TakeoverChanged { active: true, .. }
            )
        })
        .expect("missing TakeoverChanged(true)");

    assert!(
        started_idx < finished_idx && finished_idx < takeover_idx,
        "in-flight exec must finish before TakeoverChanged(true): {collected:?}"
    );
}

async fn scenario_expired_non_ephemeral_lease_reconciles_across_operations(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let usb_id = DeviceId::new("usb-expiry-test");
    backend.add_usb_device(usb_id.clone(), "Pixel 8", "USB-EXP-1", Some(34));

    // 1. Acquire non-ephemeral USB device with short TTL and let it expire.
    let lease_1 = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent-1"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidUsb),
                ..Default::default()
            },
            ephemeral: false,
            ttl_ms: Some(30),
        })
        .await
        .expect("acquire 1 failed");
    tokio::time::sleep(Duration::from_millis(50)).await;

    // list_devices reconciles expired lease and reports Idle.
    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].state, DeviceState::Idle);

    // Expired lease cannot execute.
    let err = control
        .exec(Target::Lease(lease_1.id.clone()), DeviceOp::Screenshot)
        .await
        .expect_err("expired lease must return InvalidLease");
    assert_eq!(
        err,
        PodraError::InvalidLease {
            lease_id: lease_1.id
        }
    );

    // 2. Re-acquire with short TTL, let expire, and verify bind_agent succeeds directly.
    let _lease_2 = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent-2"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidUsb),
                ..Default::default()
            },
            ephemeral: false,
            ttl_ms: Some(30),
        })
        .await
        .expect("acquire 2 failed");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let lease_3 = control
        .bind_agent(AgentIdentity::new("agent-3"), &usb_id)
        .await
        .expect("bind_agent must reclaim expired non-ephemeral device");
    assert_eq!(lease_3.device_id, usb_id);
    control.release(&lease_3.id).await.expect("release failed");

    // 3. Acquire with short TTL, let expire, and verify non-ephemeral acquire succeeds directly.
    let _lease_4 = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent-4"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidUsb),
                ..Default::default()
            },
            ephemeral: false,
            ttl_ms: Some(30),
        })
        .await
        .expect("acquire 4 failed");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let lease_5 = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent-5"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidUsb),
                ..Default::default()
            },
            ephemeral: false,
            ttl_ms: Some(30),
        })
        .await
        .expect("acquire must reclaim expired non-ephemeral device");
    assert_eq!(lease_5.device_id, usb_id);

    // 4. Let lease_5 expire and verify pause_for_human reports DeviceNotLeased and Target::Human succeeds.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let pause_err = control
        .pause_for_human(&usb_id)
        .await
        .expect_err("pause_for_human on expired lease must return DeviceNotLeased");
    assert_eq!(
        pause_err,
        PodraError::DeviceNotLeased {
            device_id: usb_id.clone()
        }
    );
    let human_res = control
        .exec(Target::Human(usb_id), DeviceOp::Screenshot)
        .await
        .expect("Target::Human must succeed after lease expiry");
    assert!(matches!(human_res, DeviceOpResult::Screenshot { .. }));
}

async fn scenario_failed_terminate_keeps_ports_reserved_and_defers_device_removed(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let mut events = control.subscribe().await.expect("subscribe failed");

    let lease_a = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-a")))
        .await
        .expect("acquire A failed");
    assert_eq!(lease_a.serial, "emulator-5554");

    backend.fail_next_terminate(PodraError::Backend {
        message: "simulated qemu kill failure".to_owned(),
    });

    let err = control
        .release(&lease_a.id)
        .await
        .expect_err("failed terminate must propagate error");
    assert!(matches!(err, PodraError::Backend { .. }));

    // A new clone must NOT reuse port 5554 while clone A's teardown failed.
    let lease_b = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-b")))
        .await
        .expect("acquire B failed");
    assert_eq!(
        lease_b.serial, "emulator-5556",
        "ports must stay reserved when terminate() fails"
    );

    // Drain events up through B's DeviceAdded and confirm DeviceRemoved was NOT emitted for A.
    let before_retry = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceAdded { device } if device.id == lease_b.device_id
            )
        })
    })
    .await;
    assert!(
        !before_retry.iter().any(|e| matches!(
            &e.kind,
            FleetEventKind::DeviceRemoved { device_id, .. } if device_id == &lease_a.device_id
        )),
        "DeviceRemoved must NOT be emitted when terminate() fails"
    );

    // Retrying release now succeeds, releases port 5554, and emits DeviceRemoved.
    control
        .release(&lease_a.id)
        .await
        .expect("retry release should succeed");
    let lease_c = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-c")))
        .await
        .expect("acquire C failed");
    assert_eq!(
        lease_c.serial, "emulator-5554",
        "port 5554 must be reusable after terminate() succeeds"
    );

    let after_retry = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, .. } if device_id == &lease_a.device_id
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&after_retry);
}

async fn scenario_concurrent_exec_and_release_serializes_and_multiple_parked_calls_unblock(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let mut events = control.subscribe().await.expect("subscribe failed");
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");

    // 1. Multiple concurrent agent calls park during HumanTakeover and all unblock on resume_agent.
    control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human failed");

    let mut parked_tasks = Vec::new();
    for i in 0..3 {
        let ctrl = Arc::clone(&control);
        let lease_id = lease.id.clone();
        parked_tasks.push(tokio::spawn(async move {
            ctrl.exec(
                Target::Lease(lease_id),
                DeviceOp::OpenDeepLink {
                    uri: format!("podra://parked/{i}"),
                },
            )
            .await
        }));
    }

    let parked_events = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter()
            .filter(|e| {
                matches!(
                    &e.kind,
                    FleetEventKind::AgentActionParked { action, .. } if action == "open_deep_link"
                )
            })
            .count()
            >= 3
    })
    .await;
    assert_strictly_increasing_seq(&parked_events);
    for task in &parked_tasks {
        assert!(!task.is_finished());
    }

    control
        .resume_agent(&lease.device_id)
        .await
        .expect("resume_agent failed");
    for task in parked_tasks {
        let res = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("parked call did not unblock")
            .expect("parked task panicked")
            .expect("unblocked exec failed");
        assert!(matches!(res, DeviceOpResult::Ok { .. }));
    }

    // 2. Concurrent mid-flight exec + release on an ephemeral clone serializes on op_lock so
    //    exec completes cleanly before terminate() runs and AgentActionFinished precedes DeviceRemoved.
    let exec_gate = backend.arm_exec_gate();
    let ctrl_exec = Arc::clone(&control);
    let lease_id_exec = lease.id.clone();
    let exec_task = tokio::spawn(async move {
        ctrl_exec
            .exec(
                Target::Lease(lease_id_exec),
                DeviceOp::AppInstall {
                    apk_path: "/tmp/in-flight.apk".to_owned(),
                },
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), exec_gate.wait_entered())
        .await
        .expect("exec did not enter backend.exec()");
    assert!(!exec_task.is_finished());

    let ctrl_release = Arc::clone(&control);
    let release_lease_id = lease.id.clone();
    let release_task = tokio::spawn(async move { ctrl_release.release(&release_lease_id).await });
    tokio::task::yield_now().await;
    assert!(
        !release_task.is_finished(),
        "release must wait for in-flight exec op_lock"
    );

    exec_gate.release();
    release_task
        .await
        .expect("release task panicked")
        .expect("release after in-flight exec should succeed");
    let exec_res = exec_task
        .await
        .expect("exec task panicked")
        .expect("in-flight exec must complete before terminate");
    assert!(matches!(exec_res, DeviceOpResult::Ok { .. }));
    assert!(backend.terminated_devices().contains(&lease.device_id));

    let teardown_events = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, .. } if device_id == &lease.device_id
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&teardown_events);

    let finished_idx = teardown_events
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionFinished { action, succeeded: true, .. }
                if action == "app_install"
            )
        })
        .expect("missing AgentActionFinished for app_install");
    let removed_idx = teardown_events
        .iter()
        .position(|e| {
            matches!(
                &e.kind,
                FleetEventKind::DeviceRemoved { device_id, .. } if device_id == &lease.device_id
            )
        })
        .expect("missing DeviceRemoved");
    assert!(
        finished_idx < removed_idx,
        "AgentActionFinished must strictly precede DeviceRemoved: {teardown_events:?}"
    );
}

async fn scenario_acquire_existing_idle_serializes_with_human_op_and_avoids_hol_blocking(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let usb_id = DeviceId::new("usb-serial-test");
    backend.add_usb_device(usb_id.clone(), "Pixel 9", "USB-SER-1", Some(35));

    // 1. In-flight Target::Human exec on an Idle device serializes with acquire(ephemeral=false).
    let human_gate = backend.arm_exec_gate();
    let ctrl_human = Arc::clone(&control);
    let human_dev = usb_id.clone();
    let human_task = tokio::spawn(async move {
        ctrl_human
            .exec(Target::Human(human_dev), DeviceOp::Screenshot)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), human_gate.wait_entered())
        .await
        .expect("human exec did not enter backend.exec()");
    assert!(!human_task.is_finished());

    let ctrl_acquire = Arc::clone(&control);
    let mut acquire_task = tokio::spawn(async move {
        ctrl_acquire
            .acquire(AcquireRequest {
                agent: AgentIdentity::new("claude-usb"),
                spec: DeviceSpec {
                    kind: Some(DeviceKind::AndroidUsb),
                    ..Default::default()
                },
                ephemeral: false,
                ttl_ms: Some(30_000),
            })
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut acquire_task)
            .await
            .is_err(),
        "acquire(ephemeral=false) must stay blocked while human op holds op_lock"
    );
    assert!(
        backend.executed_ops().is_empty(),
        "human op should still be paused inside backend.exec()"
    );

    human_gate.release();
    let usb_lease = tokio::time::timeout(Duration::from_secs(2), acquire_task)
        .await
        .expect("acquire did not finish after human gate released")
        .expect("acquire task panicked")
        .expect("non-ephemeral acquire should succeed after human op finishes");
    assert_eq!(usb_lease.device_id, usb_id);
    assert_eq!(
        backend.executed_ops().len(),
        1,
        "human exec must have completed before acquire bound the device"
    );
    human_task
        .await
        .expect("human task panicked")
        .expect("human exec failed");

    // 2. An expired ephemeral clone with a slow terminate() must NOT head-of-line block
    //    list_devices() or pause_for_human() on an unrelated device.
    let expired_clone = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("short-clone"),
            spec: Default::default(),
            ephemeral: true,
            ttl_ms: Some(25),
        })
        .await
        .expect("ephemeral acquire failed");
    tokio::time::sleep(Duration::from_millis(45)).await;

    backend.set_terminate_delay(Some(Duration::from_millis(250)));

    let list_start = tokio::time::Instant::now();
    let _listed = control.list_devices().await.expect("list_devices failed");
    assert!(
        list_start.elapsed() < Duration::from_millis(120),
        "list_devices() must not block on unrelated ephemeral terminate()"
    );

    let pause_start = tokio::time::Instant::now();
    let ticket = control
        .pause_for_human(&usb_id)
        .await
        .expect("pause_for_human on unrelated USB device failed");
    assert_eq!(ticket.paused_lease_id, usb_lease.id);
    assert!(
        pause_start.elapsed() < Duration::from_millis(120),
        "pause_for_human() must not block on unrelated ephemeral terminate()"
    );

    // 3. With max_emulator_slots = 1, acquiring a fresh ephemeral clone reclaims the expired
    //    ephemeral clone on demand and succeeds.
    backend.set_terminate_delay(None);
    let replacement = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("new-agent"),
            spec: Default::default(),
            ephemeral: true,
            ttl_ms: Some(25),
        })
        .await
        .expect("acquire_ephemeral should reclaim expired ephemeral slot on demand");
    assert_eq!(replacement.serial, "emulator-5554");
    assert!(
        backend
            .terminated_devices()
            .contains(&expired_clone.device_id)
    );

    // 4. Targeting an expired ephemeral clone directly with pause_for_human reaps that clone
    //    and returns DeviceNotFound consistently.
    tokio::time::sleep(Duration::from_millis(45)).await;
    let pause_expired_err = control
        .pause_for_human(&replacement.device_id)
        .await
        .expect_err("pause_for_human on expired ephemeral clone must fail");
    assert_eq!(
        pause_expired_err,
        PodraError::DeviceNotFound {
            device_id: replacement.device_id.clone()
        }
    );
    assert!(
        backend
            .terminated_devices()
            .contains(&replacement.device_id)
    );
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
async fn in_process_spawn_failure_rolls_back_port_and_memory_reservation() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(6 * GIB, config);
    scenario_spawn_failure_rolls_back_port_and_memory_reservation(
        harness.control(),
        harness.backend,
        harness.memory_probe,
    )
    .await;
}

#[tokio::test]
async fn in_process_force_release_during_human_takeover_unblocks_parked_agent_with_invalid_lease() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_force_release_during_human_takeover_unblocks_parked_agent_with_invalid_lease(
        harness.control(),
    )
    .await;
}

#[tokio::test]
async fn in_process_non_ephemeral_acquire_matches_spec_and_all_ops_roundtrip() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_non_ephemeral_acquire_matches_spec_and_all_ops_roundtrip(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_non_ephemeral_acquire_filters_by_snapshot_name() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_non_ephemeral_acquire_filters_by_snapshot_name(harness.control(), harness.backend)
        .await;
}

#[tokio::test]
async fn in_process_ephemeral_release_holds_ports_and_defers_device_removed_until_terminate_completes()
 {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_ephemeral_release_holds_ports_and_defers_device_removed_until_terminate_completes(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_concurrent_takeover_resume_exec_stress() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(5),
        event_channel_capacity: 1024,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_concurrent_takeover_resume_exec_stress(harness.control(), harness.backend).await;
}

#[tokio::test]
async fn in_process_health_recover_retries_offline_exec_and_snapshot() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_health_recover_retries_offline_exec_and_snapshot(harness.control(), harness.backend)
        .await;
}

#[tokio::test]
async fn in_process_human_target_guard_and_per_device_op_serialization() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_human_target_guard_and_per_device_op_serialization(harness.control(), harness.backend)
        .await;
}

#[tokio::test]
async fn in_process_expired_non_ephemeral_lease_reconciles_across_operations() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_expired_non_ephemeral_lease_reconciles_across_operations(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_failed_terminate_keeps_ports_reserved_and_defers_device_removed() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_failed_terminate_keeps_ports_reserved_and_defers_device_removed(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_concurrent_exec_and_release_serializes_and_multiple_parked_calls_unblock() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_concurrent_exec_and_release_serializes_and_multiple_parked_calls_unblock(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_acquire_existing_idle_serializes_with_human_op_and_avoids_hol_blocking() {
    let config = FleetConfig {
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_acquire_existing_idle_serializes_with_human_op_and_avoids_hol_blocking(
        harness.control(),
        harness.backend,
    )
    .await;
}

#[tokio::test]
async fn in_process_cancelled_exec_releases_op_lock_and_emits_cancelled_audit_event() {
    let harness = InProcessHarness::new(16 * GIB);
    let mut events = harness.fleet.subscribe().await.expect("subscribe failed");
    let lease = harness
        .fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");

    harness
        .backend
        .set_exec_delay(Some(Duration::from_millis(200)));
    let fleet_for_exec = Arc::clone(&harness.fleet);
    let lease_id = lease.id.clone();
    let exec_task = tokio::spawn(async move {
        fleet_for_exec
            .exec(
                Target::Lease(lease_id),
                DeviceOp::AppInstall {
                    apk_path: "/tmp/cancel-me.apk".to_owned(),
                },
            )
            .await
    });

    // Wait until AgentActionStarted is emitted (exec has acquired op_lock and entered backend.exec).
    let _started = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionStarted { action, .. } if action == "app_install"
            )
        })
    })
    .await;

    // Cancel the in-flight exec future.
    exec_task.abort();
    let _ = exec_task.await;

    // op_lock must be released immediately and AgentActionFinished(cancelled) must be emitted.
    let ticket = tokio::time::timeout(
        Duration::from_millis(100),
        harness.fleet.pause_for_human(&lease.device_id),
    )
    .await
    .expect("pause_for_human deadlocked after cancelled exec")
    .expect("pause_for_human failed");
    assert_eq!(ticket.paused_lease_id, lease.id);

    let finished = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionFinished {
                    action,
                    succeeded: false,
                    error: Some(err),
                    ..
                } if action == "app_install" && err == "cancelled"
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&finished);
}

async fn scenario_zero_delay_parallel_acquire_burst_respects_ram_floor(
    control: Arc<dyn FleetControl>,
    memory_probe: FakeMemoryProbe,
) {
    let tasks: Vec<_> = (0..20)
        .map(|i| {
            let ctrl = Arc::clone(&control);
            tokio::spawn(async move {
                ctrl.acquire(AcquireRequest::ephemeral(AgentIdentity::new(format!(
                    "burst-{i}"
                ))))
                .await
            })
        })
        .collect();

    let mut admitted = 0usize;
    for task in tasks {
        if task.await.expect("task panicked").is_ok() {
            admitted += 1;
        }
    }
    assert_eq!(admitted, 3, "RAM floor must admit at most 3 clones");
    assert_eq!(memory_probe.available_bytes(), 4 * GIB);
}

#[tokio::test]
async fn in_process_zero_delay_parallel_acquire_burst_respects_ram_floor() {
    // Hammer the memory-probe / spawn-commit boundary with 20 concurrent zero-delay acquires
    // against 10 GiB available, 4 GiB floor, 2 GiB per clone -> at most 3 clones ever admitted.
    for _ in 0..10 {
        let harness = InProcessHarness::new(10 * GIB);
        scenario_zero_delay_parallel_acquire_burst_respects_ram_floor(
            harness.control(),
            harness.memory_probe.clone(),
        )
        .await;
    }
}

#[tokio::test]
async fn daemon_zero_delay_parallel_acquire_burst_respects_ram_floor() {
    for _ in 0..3 {
        let harness = DaemonHarness::new(10 * GIB);
        scenario_zero_delay_parallel_acquire_burst_respects_ram_floor(
            harness.client(),
            harness.memory_probe.clone(),
        )
        .await;
        harness.shutdown().await;
    }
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

#[tokio::test]
async fn in_process_refresh_devices_removes_disconnected_usb_and_wakes_parked_agent() {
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
async fn daemon_spawn_failure_rolls_back_port_and_memory_reservation() {
    let config = FleetConfig {
        host_ram_floor_bytes: 4 * GIB,
        clone_ram_estimate_bytes: 2 * GIB,
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(6 * GIB, config);
    scenario_spawn_failure_rolls_back_port_and_memory_reservation(
        harness.client(),
        Arc::clone(&harness.backend),
        harness.memory_probe.clone(),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_force_release_during_human_takeover_unblocks_parked_agent_with_invalid_lease() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(10),
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_force_release_during_human_takeover_unblocks_parked_agent_with_invalid_lease(
        harness.client(),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_non_ephemeral_acquire_matches_spec_and_all_ops_roundtrip() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_non_ephemeral_acquire_matches_spec_and_all_ops_roundtrip(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_non_ephemeral_acquire_filters_by_snapshot_name() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_non_ephemeral_acquire_filters_by_snapshot_name(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_ephemeral_release_holds_ports_and_defers_device_removed_until_terminate_completes()
{
    let harness = DaemonHarness::new(16 * GIB);
    scenario_ephemeral_release_holds_ports_and_defers_device_removed_until_terminate_completes(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_concurrent_takeover_resume_exec_stress() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(5),
        event_channel_capacity: 1024,
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_concurrent_takeover_resume_exec_stress(harness.client(), Arc::clone(&harness.backend))
        .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_health_recover_retries_offline_exec_and_snapshot() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_health_recover_retries_offline_exec_and_snapshot(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_human_target_guard_and_per_device_op_serialization() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_human_target_guard_and_per_device_op_serialization(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_expired_non_ephemeral_lease_reconciles_across_operations() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_expired_non_ephemeral_lease_reconciles_across_operations(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_failed_terminate_keeps_ports_reserved_and_defers_device_removed() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_failed_terminate_keeps_ports_reserved_and_defers_device_removed(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_concurrent_exec_and_release_serializes_and_multiple_parked_calls_unblock() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_concurrent_exec_and_release_serializes_and_multiple_parked_calls_unblock(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_acquire_existing_idle_serializes_with_human_op_and_avoids_hol_blocking() {
    let config = FleetConfig {
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_acquire_existing_idle_serializes_with_human_op_and_avoids_hol_blocking(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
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

// ============================================================================
// Hardened Invariant & Security Regression Scenarios
// ============================================================================

async fn scenario_oversized_metadata_rejected_without_committing_lease(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let usb_id = DeviceId::new("usb-meta-test");
    backend.add_usb_device(usb_id.clone(), "Pixel 9", "USB-META-1", Some(35));

    let oversized_agent = AgentIdentity::new("a".repeat(300));
    let acquire_err = control
        .acquire(AcquireRequest::ephemeral(oversized_agent.clone()))
        .await
        .expect_err("oversized agent name in acquire must fail");
    assert!(matches!(acquire_err, PodraError::InvalidInput { .. }));

    let bind_err = control
        .bind_agent(oversized_agent, &usb_id)
        .await
        .expect_err("oversized agent name in bind_agent must fail");
    assert!(matches!(bind_err, PodraError::InvalidInput { .. }));

    let spec_err = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude"),
            spec: DeviceSpec {
                avd_name: Some("v".repeat(300)),
                ..Default::default()
            },
            ephemeral: true,
            ttl_ms: None,
        })
        .await
        .expect_err("oversized spec.avd_name must fail");
    assert!(matches!(spec_err, PodraError::InvalidInput { .. }));

    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("valid acquire must succeed");
    let snap_err = control
        .snapshot(
            Target::Lease(lease.id.clone()),
            SnapshotOp::Save {
                name: "s".repeat(300),
            },
        )
        .await
        .expect_err("oversized snapshot name must fail");
    assert!(matches!(snap_err, PodraError::InvalidInput { .. }));

    // Only the discovered USB device (still Idle) and the single valid clone should exist.
    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), 2);
    let usb = listed.iter().find(|d| d.id == usb_id).expect("missing usb");
    assert_eq!(usb.state, DeviceState::Idle);
}

async fn scenario_ephemeral_acquire_rejects_unsupported_device_kind(
    control: Arc<dyn FleetControl>,
) {
    let err = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::IosSimulator),
                ..Default::default()
            },
            ephemeral: true,
            ttl_ms: None,
        })
        .await
        .expect_err("IosSimulator ephemeral acquire must be rejected");
    assert_eq!(
        err,
        PodraError::UnsupportedDeviceKind {
            kind: DeviceKind::IosSimulator,
            operation: "spawn_clone".to_owned(),
        }
    );
    assert!(
        control
            .list_devices()
            .await
            .expect("list_devices failed")
            .is_empty()
    );
}

async fn scenario_overlapping_port_ranges_prevent_cross_role_collision(
    control: Arc<dyn FleetControl>,
) {
    let lease_1 = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-1")))
        .await
        .expect("slot 0 (5554, 5556) should succeed");
    assert_eq!(lease_1.serial, "emulator-5554");

    // Slot 1 would try (5556, 5558), colliding with slot 0's gRPC port 5556.
    let err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-2")))
        .await
        .expect_err("cross-role port collision must be rejected");
    assert_eq!(err, PodraError::NoAvailablePorts);
}

async fn scenario_equal_console_and_grpc_ports_rejected(control: Arc<dyn FleetControl>) {
    let err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-1")))
        .await
        .expect_err("equal console and gRPC ports must be rejected");
    assert_eq!(err, PodraError::NoAvailablePorts);
}

#[tokio::test]
async fn in_process_oversized_metadata_rejected_without_committing_lease() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_oversized_metadata_rejected_without_committing_lease(
        harness.control(),
        Arc::clone(&harness.backend),
    )
    .await;
}

#[tokio::test]
async fn daemon_oversized_metadata_rejected_without_committing_lease() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_oversized_metadata_rejected_without_committing_lease(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn in_process_ephemeral_acquire_rejects_unsupported_device_kind() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_ephemeral_acquire_rejects_unsupported_device_kind(harness.control()).await;
}

#[tokio::test]
async fn daemon_ephemeral_acquire_rejects_unsupported_device_kind() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_ephemeral_acquire_rejects_unsupported_device_kind(harness.client()).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn in_process_overlapping_and_equal_port_ranges_prevent_collisions() {
    let overlap_cfg = FleetConfig {
        console_port_start: 5554,
        grpc_port_start: 5556,
        max_emulator_slots: 2,
        ..Default::default()
    };
    let overlap_harness = InProcessHarness::with_config(16 * GIB, overlap_cfg);
    scenario_overlapping_port_ranges_prevent_cross_role_collision(overlap_harness.control()).await;

    let equal_cfg = FleetConfig {
        console_port_start: 5554,
        grpc_port_start: 5554,
        max_emulator_slots: 1,
        ..Default::default()
    };
    let equal_harness = InProcessHarness::with_config(16 * GIB, equal_cfg);
    scenario_equal_console_and_grpc_ports_rejected(equal_harness.control()).await;
}

#[tokio::test]
async fn daemon_overlapping_and_equal_port_ranges_prevent_collisions() {
    let overlap_cfg = FleetConfig {
        console_port_start: 5554,
        grpc_port_start: 5556,
        max_emulator_slots: 2,
        ..Default::default()
    };
    let overlap_harness = DaemonHarness::with_config(16 * GIB, overlap_cfg);
    scenario_overlapping_port_ranges_prevent_cross_role_collision(overlap_harness.client()).await;
    overlap_harness.shutdown().await;

    let equal_cfg = FleetConfig {
        console_port_start: 5554,
        grpc_port_start: 5554,
        max_emulator_slots: 1,
        ..Default::default()
    };
    let equal_harness = DaemonHarness::with_config(16 * GIB, equal_cfg);
    scenario_equal_console_and_grpc_ports_rejected(equal_harness.client()).await;
    equal_harness.shutdown().await;
}

async fn scenario_duplicate_clone_retains_ports_until_terminate_succeeds_and_retries_on_reap(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    backend.add_discovered_device(DiscoveredDevice {
        handle: DeviceHandle {
            id: DeviceId::new("emu-clone-1"),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-9000".to_owned(),
            console_port: Some(9000),
            grpc_port: Some(9002),
        },
        name: "Existing".to_owned(),
        api_level: Some(35),
        snapshots: vec![],
    });
    backend.fail_next_terminate(PodraError::Backend {
        message: "terminate stuck".to_owned(),
    });

    let err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-1")))
        .await
        .expect_err("duplicate id must fail");
    assert!(matches!(err, PodraError::Backend { .. }));

    // While retry terminate still fails, the single emulator port slot remains reserved.
    backend.fail_next_terminate(PodraError::Backend {
        message: "still stuck".to_owned(),
    });
    let no_ports = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-2")))
        .await
        .expect_err("ports must stay reserved while orphan terminate fails");
    assert_eq!(no_ports, PodraError::NoAvailablePorts);

    // Once terminate succeeds, on-demand reap reclaims the orphan and frees port 5554.
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-3")))
        .await
        .expect("orphan cleanup retry should free port slot");
    assert_eq!(lease.serial, "emulator-5554");
    assert!(
        backend
            .terminated_devices()
            .contains(&DeviceId::new("emu-clone-1"))
    );
}

#[tokio::test]
async fn in_process_duplicate_clone_retains_ports_until_terminate_succeeds_and_retries_on_reap() {
    let config = FleetConfig {
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_duplicate_clone_retains_ports_until_terminate_succeeds_and_retries_on_reap(
        harness.control(),
        Arc::clone(&harness.backend),
    )
    .await;
}

#[tokio::test]
async fn daemon_duplicate_clone_retains_ports_until_terminate_succeeds_and_retries_on_reap() {
    let config = FleetConfig {
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_duplicate_clone_retains_ports_until_terminate_succeeds_and_retries_on_reap(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

async fn scenario_ephemeral_release_cleans_up_when_terminate_returns_device_not_found(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let lease_1 = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-1")))
        .await
        .expect("acquire 1 failed");
    assert_eq!(lease_1.serial, "emulator-5554");

    // Simulate the emulator process exiting externally before release/reap runs.
    backend.fail_next_terminate(PodraError::DeviceNotFound {
        device_id: lease_1.device_id.clone(),
    });
    control
        .release(&lease_1.id)
        .await
        .expect("release must clean up when terminate reports DeviceNotFound");

    assert!(
        control
            .list_devices()
            .await
            .expect("list_devices failed")
            .is_empty(),
        "externally exited clone must be removed from fleet inventory"
    );

    // Port 5554 must be immediately reusable on the single slot.
    let lease_2 = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-2")))
        .await
        .expect("port 5554 should be reclaimed after DeviceNotFound terminate");
    assert_eq!(lease_2.serial, "emulator-5554");
}

#[tokio::test]
async fn in_process_ephemeral_release_cleans_up_when_terminate_returns_device_not_found() {
    let config = FleetConfig {
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    scenario_ephemeral_release_cleans_up_when_terminate_returns_device_not_found(
        harness.control(),
        Arc::clone(&harness.backend),
    )
    .await;
}

#[tokio::test]
async fn daemon_ephemeral_release_cleans_up_when_terminate_returns_device_not_found() {
    let config = FleetConfig {
        max_emulator_slots: 1,
        ..Default::default()
    };
    let harness = DaemonHarness::with_config(16 * GIB, config);
    scenario_ephemeral_release_cleans_up_when_terminate_returns_device_not_found(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

async fn scenario_snapshot_save_enforces_per_device_snapshot_cap(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let dev_id = DeviceId::new("emu-snap-cap");
    let prefilled: Vec<String> = (0..MAX_SNAPSHOTS_PER_DEVICE)
        .map(|i| format!("snap-{i}"))
        .collect();
    backend.add_discovered_device(DiscoveredDevice {
        handle: DeviceHandle {
            id: dev_id.clone(),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5590".to_owned(),
            console_port: Some(5590),
            grpc_port: Some(8590),
        },
        name: "SnapCap".to_owned(),
        api_level: Some(35),
        snapshots: prefilled,
    });

    // Overwriting an existing snapshot name at the cap is still allowed.
    let overwrite = control
        .snapshot(
            Target::Human(dev_id.clone()),
            SnapshotOp::Save {
                name: "snap-0".to_owned(),
            },
        )
        .await
        .expect("overwriting existing snapshot at cap must succeed");
    assert_eq!(overwrite.snapshots.len(), MAX_SNAPSHOTS_PER_DEVICE);

    // Adding a brand-new snapshot past the cap must fail with InvalidInput.
    let err = control
        .snapshot(
            Target::Human(dev_id),
            SnapshotOp::Save {
                name: "snap-overflow".to_owned(),
            },
        )
        .await
        .expect_err("saving a new snapshot beyond cap must fail");
    assert!(matches!(err, PodraError::InvalidInput { .. }));
}

#[tokio::test]
async fn in_process_snapshot_save_enforces_per_device_snapshot_cap() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_snapshot_save_enforces_per_device_snapshot_cap(
        harness.control(),
        Arc::clone(&harness.backend),
    )
    .await;
}

#[tokio::test]
async fn daemon_snapshot_save_enforces_per_device_snapshot_cap() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_snapshot_save_enforces_per_device_snapshot_cap(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

/// Signals a [`Notify`] the first time an inner future returns `Poll::Pending`, letting tests
/// deterministically confirm a `FleetControl` call has registered in `Fleet`'s FIFO `op_lock`
/// queue without adding sleep races or test hooks in production code.
struct NotifyOnFirstPending<F> {
    inner: Pin<Box<F>>,
    notify: Arc<Notify>,
    signaled: bool,
}

impl<F: Future> Future for NotifyOnFirstPending<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let res = self.inner.as_mut().poll(cx);
        if res.is_pending() && !self.signaled {
            self.signaled = true;
            self.notify.notify_waiters();
        }
        res
    }
}

struct QueueObservingFleet {
    inner: Arc<dyn FleetControl>,
    pause_queued: Arc<Notify>,
    exec_queued: Arc<Notify>,
}

#[async_trait]
impl FleetControl for QueueObservingFleet {
    async fn spawn_idle_device(
        &self,
        spec: DeviceSpec,
    ) -> Result<podra_core::DeviceSnapshot, PodraError> {
        self.inner.spawn_idle_device(spec).await
    }

    async fn stop_idle_device(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.inner.stop_idle_device(device_id).await
    }

    async fn list_devices(&self) -> Result<Vec<podra_core::DeviceSnapshot>, PodraError> {
        self.inner.list_devices().await
    }

    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        self.inner.acquire(req).await
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.inner.release(lease_id).await
    }

    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.inner.force_release(lease_id).await
    }

    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        self.inner.bind_agent(agent, device_id).await
    }

    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        NotifyOnFirstPending {
            inner: Box::pin(self.inner.pause_for_human(device_id)),
            notify: Arc::clone(&self.pause_queued),
            signaled: false,
        }
        .await
    }

    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.inner.resume_agent(device_id).await
    }

    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError> {
        self.inner
            .resume_takeover(device_id, takeover_id, mode)
            .await
    }

    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        self.inner.snapshot(target, op).await
    }

    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        // Only signal `exec_queued` for Op 2 (`UiTree`) so Op 1 (`Screenshot`) cannot cross-wake
        // Op 2's queue-entry waiter if polled after marking backend entry.
        if matches!(op, DeviceOp::UiTree) {
            NotifyOnFirstPending {
                inner: Box::pin(self.inner.exec(target, op)),
                notify: Arc::clone(&self.exec_queued),
                signaled: false,
            }
            .await
        } else {
            self.inner.exec(target, op).await
        }
    }

    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        self.inner.subscribe().await
    }
}

async fn scenario_takeover_timeout_starts_when_parked_not_while_waiting_on_op_lock(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
    pause_queued: Arc<Notify>,
    exec_queued: Arc<Notify>,
) {
    // takeover_wait_timeout is 150ms. Op 1 holds op_lock for 180ms (> takeover_wait_timeout),
    // pause_for_human queues in FIFO slot 1 behind Op 1, and Op 2 queues in FIFO slot 2 behind
    // pause_for_human. After Op 1 finishes, pause_for_human enters HumanTakeover FIRST and Op 2
    // deterministically parks (emitting AgentActionParked for ui_tree). Resuming within 150ms
    // MUST let Op 2 succeed — proving the takeover budget starts when parked, not on op_lock wait.
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");

    let mut events = control.subscribe().await.expect("subscribe failed");

    let op1_gate = backend.arm_exec_gate();
    let ctrl_1 = Arc::clone(&control);
    let lease_1 = lease.id.clone();
    let op1_task = tokio::spawn(async move {
        ctrl_1
            .exec(Target::Lease(lease_1), DeviceOp::Screenshot)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), op1_gate.wait_entered())
        .await
        .expect("op1 did not enter backend");

    // Wait for explicit proof that pause_for_human has registered in Fleet's FIFO op_lock queue
    // before launching Op 2, eliminating any race between daemon connection tasks.
    let pause_entered_queue = pause_queued.notified();
    tokio::pin!(pause_entered_queue);
    pause_entered_queue.as_mut().enable();
    let ctrl_pause = Arc::clone(&control);
    let dev_id = lease.device_id.clone();
    let pause_task = tokio::spawn(async move { ctrl_pause.pause_for_human(&dev_id).await });
    tokio::time::timeout(Duration::from_secs(2), pause_entered_queue)
        .await
        .expect("pause_for_human did not enter op_lock queue");
    assert!(!pause_task.is_finished());

    // Queue Op 2 behind pause_for_human, confirm it has entered the queue, then hold Op 1 longer
    // than takeover_wait_timeout (180ms > 150ms).
    let op2_entered_queue = exec_queued.notified();
    tokio::pin!(op2_entered_queue);
    op2_entered_queue.as_mut().enable();
    let ctrl_2 = Arc::clone(&control);
    let lease_2 = lease.id.clone();
    let op2_task =
        tokio::spawn(async move { ctrl_2.exec(Target::Lease(lease_2), DeviceOp::UiTree).await });
    tokio::time::timeout(Duration::from_secs(2), op2_entered_queue)
        .await
        .expect("op2 did not enter op_lock queue");
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert!(!op2_task.is_finished());

    // Release Op 1: pause_for_human commits HumanTakeover, then Op 2 MUST park and emit AgentActionParked.
    op1_gate.release();
    op1_task.await.expect("op1 panicked").expect("op1 failed");
    pause_task
        .await
        .expect("pause panicked")
        .expect("pause failed");

    let parked_events = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionParked { action, .. } if action == "ui_tree"
            )
        })
    })
    .await;
    assert_strictly_increasing_seq(&parked_events);

    // Hold HumanTakeover briefly (< 150ms) and assert Op 2 is still parked, then resume.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !op2_task.is_finished(),
        "op2 must remain parked during HumanTakeover instead of timing out immediately"
    );
    control
        .resume_agent(&lease.device_id)
        .await
        .expect("resume failed");

    let op2_res = tokio::time::timeout(Duration::from_secs(2), op2_task)
        .await
        .expect("op2 hung")
        .expect("op2 panicked")
        .expect("op2 must not consume takeover_wait_timeout while waiting on op_lock");
    assert!(matches!(op2_res, DeviceOpResult::UiTree { .. }));

    let _ = collect_events_until(&mut events, Duration::from_secs(2), |evs| {
        evs.iter().any(|e| {
            matches!(
                &e.kind,
                FleetEventKind::AgentActionFinished { action, succeeded: true, .. }
                if action == "ui_tree"
            )
        })
    })
    .await;
}

#[tokio::test]
async fn in_process_takeover_timeout_starts_when_parked_not_while_waiting_on_op_lock() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_millis(150),
        ..Default::default()
    };
    let harness = InProcessHarness::with_config(16 * GIB, config);
    let pause_queued = Arc::new(Notify::new());
    let exec_queued = Arc::new(Notify::new());
    let observing = Arc::new(QueueObservingFleet {
        inner: harness.control(),
        pause_queued: Arc::clone(&pause_queued),
        exec_queued: Arc::clone(&exec_queued),
    });
    scenario_takeover_timeout_starts_when_parked_not_while_waiting_on_op_lock(
        observing,
        Arc::clone(&harness.backend),
        pause_queued,
        exec_queued,
    )
    .await;
}

#[tokio::test]
async fn daemon_takeover_timeout_starts_when_parked_not_while_waiting_on_op_lock() {
    let config = FleetConfig {
        takeover_wait_timeout: Duration::from_millis(150),
        ..Default::default()
    };
    let (fleet, backend, _mem) = build_test_fleet(16 * GIB, config);
    let pause_queued = Arc::new(Notify::new());
    let exec_queued = Arc::new(Notify::new());
    let observing = Arc::new(QueueObservingFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        pause_queued: Arc::clone(&pause_queued),
        exec_queued: Arc::clone(&exec_queued),
    });
    let temp_dir = TempDir::new().expect("failed to create tempdir for daemon socket");
    let socket_path = temp_dir.path().join("daemon.sock");
    let server = DaemonServer::bind(socket_path.clone(), observing)
        .expect("DaemonServer::bind failed")
        .spawn();
    let client = Arc::new(DaemonClient::new(socket_path));

    scenario_takeover_timeout_starts_when_parked_not_while_waiting_on_op_lock(
        client,
        backend,
        pause_queued,
        exec_queued,
    )
    .await;
    server.shutdown().await.expect("daemon shutdown failed");
}

/// A discovered emulator as a backend reports it in `discover`.
fn emulator_device(snapshots: &[&str]) -> DiscoveredDevice {
    DiscoveredDevice {
        handle: DeviceHandle {
            id: DeviceId::new("emu-reconnect"),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5554".to_owned(),
            console_port: Some(5554),
            grpc_port: Some(8554),
        },
        name: "Pixel".to_owned(),
        api_level: Some(35),
        snapshots: snapshots.iter().map(|s| (*s).to_owned()).collect(),
    }
}

async fn scenario_refresh_devices_preserves_op_serialization_and_rejects_stale_snapshot(
    control: Arc<dyn FleetControl>,
    backend: &FakeDeviceBackend,
    server_fleet: &Fleet<FakeDeviceBackend>,
) {
    let dev_id = DeviceId::new("emu-reconnect");
    backend.add_discovered_device(emulator_device(&["initial"]));

    let lease_a = control
        .bind_agent(AgentIdentity::new("agent-a"), &dev_id)
        .await
        .expect("bind A failed");

    // 1. Start a gated snapshot save under lease A, then disconnect & reconnect the same DeviceId.
    let snap_gate = backend.arm_snapshot_gate();
    let snapshotting = Arc::clone(&control);
    let lease_a_id = lease_a.id.clone();
    let snap_task_a = tokio::spawn(async move {
        snapshotting
            .snapshot(
                Target::Lease(lease_a_id),
                SnapshotOp::Save {
                    name: "stale_from_a".to_owned(),
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), snap_gate.wait_entered())
        .await
        .expect("snapshot A did not enter backend");

    assert!(backend.remove_discovered_device(&dev_id));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh remove failed");
    backend.add_discovered_device(emulator_device(&["fresh_after_reconnect"]));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh re-add failed");

    // 2. While A still holds the previous generation's op_lock, Fleet defers re-admission of
    //    the replacement instance so no new operation or stale retry can share the old lock.
    let listed_while_in_flight = control.list_devices().await.expect("list_devices failed");
    assert!(
        listed_while_in_flight.is_empty(),
        "re-admission of a detached device must be deferred while its previous op_lock is held"
    );
    let bind_while_held = control
        .bind_agent(AgentIdentity::new("agent-b"), &dev_id)
        .await
        .expect_err("bind_agent must not admit replacement while old op_lock is still held");
    assert_eq!(
        bind_while_held,
        PodraError::DeviceNotFound {
            device_id: dev_id.clone(),
        }
    );

    // 3. Release A's snapshot: because the old backend instance was replaced, A cleanly fails
    //    with DeviceNotFound instead of mutating the replacement. Once A releases the old op_lock,
    //    the next refresh admits the replacement with its fresh snapshot inventory and B binds it.
    snap_gate.release();
    let snap_a_err = snap_task_a
        .await
        .expect("snap A panicked")
        .expect_err("stale snapshot for replaced device instance must return DeviceNotFound");
    assert_eq!(
        snap_a_err,
        PodraError::DeviceNotFound {
            device_id: dev_id.clone(),
        }
    );

    server_fleet
        .refresh_devices()
        .await
        .expect("refresh after op_lock release failed");
    control
        .bind_agent(AgentIdentity::new("agent-b"), &dev_id)
        .await
        .expect("bind B failed after replacement was admitted");

    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].snapshots,
        vec!["fresh_after_reconnect".to_owned()],
        "stale snapshot completion from previous generation must not overwrite reconnected record"
    );
}

#[tokio::test]
async fn in_process_refresh_devices_preserves_op_serialization_and_rejects_stale_snapshot() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_refresh_devices_preserves_op_serialization_and_rejects_stale_snapshot(
        harness.control(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_refresh_devices_preserves_op_serialization_and_rejects_stale_snapshot() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_refresh_devices_preserves_op_serialization_and_rejects_stale_snapshot(
        harness.client(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn daemon_concurrent_bind_serializes_stale_socket_replacement() {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("race.sock");
    {
        let _stale = StdUnixListener::bind(&socket_path).expect("bind stale socket");
    }

    let make_fleet = || {
        Arc::new(Fleet::with_memory_probe(
            Arc::new(FakeDeviceBackend::new()),
            FleetConfig::default(),
            Arc::new(FakeMemoryProbe::new(16 * GIB)),
        )) as Arc<dyn FleetControl>
    };

    let rt = tokio::runtime::Handle::current();
    let barrier = Arc::new(std::sync::Barrier::new(4));
    let mut threads = Vec::new();
    for _ in 0..4 {
        let sock = socket_path.clone();
        let fleet = make_fleet();
        let bar = Arc::clone(&barrier);
        let rt = rt.clone();
        threads.push(std::thread::spawn(move || {
            let _enter = rt.enter();
            bar.wait();
            DaemonServer::bind(sock, fleet)
        }));
    }

    let mut winners = Vec::new();
    let mut errors = Vec::new();
    for t in threads {
        match t.join().expect("bind thread panicked") {
            Ok(server) => winners.push(server),
            Err(err) => errors.push(err),
        }
    }
    assert_eq!(
        winners.len(),
        1,
        "exactly one concurrent DaemonServer::bind may claim the stale socket"
    );
    assert_eq!(errors.len(), 3);
    for err in errors {
        assert!(matches!(err, PodraError::Transport { .. }));
    }

    let handle = winners.remove(0).spawn();
    let devices = DaemonClient::new(socket_path)
        .list_devices()
        .await
        .expect("winning daemon must remain reachable");
    assert!(devices.is_empty());
    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn in_process_fake_backend_rejects_late_ops_for_replaced_instance() {
    let backend = Arc::new(FakeDeviceBackend::new());
    let dev_id = DeviceId::new("emu-reuse");
    let make = |snaps: Vec<String>| DiscoveredDevice {
        handle: DeviceHandle {
            id: dev_id.clone(),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5554".to_owned(),
            console_port: Some(5554),
            grpc_port: Some(8554),
        },
        name: "Pixel".to_owned(),
        api_level: Some(35),
        snapshots: snaps,
    };
    let old_handle = backend.add_discovered_device(make(vec!["old".to_owned()]));
    let snap_gate = backend.arm_snapshot_gate();

    let b2 = Arc::clone(&backend);
    let h2 = old_handle.clone();
    let old_op = tokio::spawn(async move {
        b2.snapshot(
            &h2,
            SnapshotOp::Save {
                name: "from_old_instance".to_owned(),
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), snap_gate.wait_entered())
        .await
        .expect("snap entered");

    // Replace the device under the exact same DeviceId.
    backend.remove_discovered_device(&dev_id);
    let new_handle = backend.add_discovered_device(make(vec!["fresh".to_owned()]));
    snap_gate.release();

    let old_res = old_op.await.expect("join");
    assert!(matches!(old_res, Err(PodraError::DeviceNotFound { .. })));

    let new_info = backend
        .snapshot(&new_handle, SnapshotOp::List)
        .await
        .expect("list new");
    assert_eq!(new_info.snapshots, vec!["fresh".to_owned()]);

    // The same holds for `exec`: an operation started against the current instance must not run
    // against the replacement that afterwards answers to the same DeviceId.
    let exec_gate = backend.arm_exec_gate();
    let b3 = Arc::clone(&backend);
    let h3 = new_handle.clone();
    let old_exec = tokio::spawn(async move {
        b3.exec(
            &h3,
            DeviceOp::AppInstall {
                apk_path: "from-old-instance.apk".to_owned(),
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), exec_gate.wait_entered())
        .await
        .expect("exec entered");
    backend.remove_discovered_device(&dev_id);
    let newest_handle = backend.add_discovered_device(make(vec!["newest".to_owned()]));
    exec_gate.release();

    let exec_res = old_exec.await.expect("join exec");
    assert!(matches!(exec_res, Err(PodraError::DeviceNotFound { .. })));
    assert!(
        backend.executed_ops().is_empty(),
        "an operation for a replaced instance must not reach the replacement: {:?}",
        backend.executed_ops()
    );

    // ...and for `terminate`: tearing down a replaced instance must not remove the replacement.
    let terminate_gate = backend.arm_terminate_gate();
    let b4 = Arc::clone(&backend);
    let h4 = newest_handle.clone();
    let old_terminate = tokio::spawn(async move { b4.terminate(&h4).await });
    tokio::time::timeout(Duration::from_secs(2), terminate_gate.wait_entered())
        .await
        .expect("terminate entered");
    backend.remove_discovered_device(&dev_id);
    let final_handle = backend.add_discovered_device(make(vec!["final".to_owned()]));
    terminate_gate.release();

    let terminate_res = old_terminate.await.expect("join terminate");
    assert!(matches!(
        terminate_res,
        Err(PodraError::DeviceNotFound { .. })
    ));
    assert!(backend.terminated_devices().is_empty());
    let final_info = backend
        .snapshot(&final_handle, SnapshotOp::List)
        .await
        .expect("the replacement must survive a stale terminate");
    assert_eq!(final_info.snapshots, vec!["final".to_owned()]);
}

// ============================================================================
// Bounded inventory: identical in-process and over the socket
// ============================================================================

async fn scenario_enforces_max_managed_devices_and_rejects_control_chars(
    control: Arc<dyn FleetControl>,
    backend: &FakeDeviceBackend,
    server_fleet: &Fleet<FakeDeviceBackend>,
) {
    let ctrl_err = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("bad\x00name")))
        .await
        .expect_err("control characters in agent metadata must be rejected");
    assert!(matches!(ctrl_err, PodraError::InvalidInput { .. }));

    let snap_err = control
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("claude"),
            spec: DeviceSpec {
                snapshot_name: Some("snap\nline".to_owned()),
                ..Default::default()
            },
            ephemeral: true,
            ttl_ms: None,
        })
        .await
        .expect_err("control characters in snapshot_name must be rejected");
    assert!(matches!(snap_err, PodraError::InvalidInput { .. }));

    // A device whose reported metadata Fleet could not store within its bounds is not tracked.
    // One rule per device, so that a missing rule cannot hide behind another, and while the
    // fleet is still empty, so that the device cap cannot hide behind them either.
    backend.add_discovered_device(usb_device(
        "usb-too-many-snapshots",
        "Too many snapshots",
        "SER-TOO-MANY",
        (0..(MAX_SNAPSHOTS_PER_DEVICE + 1))
            .map(|snap| format!("snap-{snap}"))
            .collect(),
    ));
    backend.add_discovered_device(usb_device(
        "usb-name-too-long",
        "n".repeat(MAX_METADATA_FIELD_BYTES + 1),
        "SER-TOO-LONG",
        Vec::new(),
    ));
    backend.add_discovered_device(usb_device(
        "usb-control-characters",
        "Control characters",
        "SER\u{0007}",
        Vec::new(),
    ));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");
    assert!(
        control
            .list_devices()
            .await
            .expect("list_devices failed")
            .is_empty(),
        "a device whose metadata exceeds the bounds must be ignored"
    );

    // Discovery reports more devices than the fleet may track; inventory must stay capped.
    for i in 0..(MAX_MANAGED_DEVICES + 5) {
        backend.add_usb_device(
            DeviceId::new(format!("usb-{i:03}")),
            format!("Phone {i}"),
            format!("SER-{i:03}"),
            Some(35),
        );
    }
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");
    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), MAX_MANAGED_DEVICES);

    let overflow = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("overflow")))
        .await
        .expect_err("acquire past MAX_MANAGED_DEVICES must fail");
    assert_eq!(
        overflow,
        PodraError::DeviceCapacityReached {
            max_devices: MAX_MANAGED_DEVICES
        }
    );
}

async fn scenario_clone_that_would_exceed_device_cap_mid_flight_is_rejected_and_terminated(
    control: Arc<dyn FleetControl>,
    backend: &FakeDeviceBackend,
    server_fleet: &Fleet<FakeDeviceBackend>,
) {
    // Leave room for exactly one more device when the clone starts spawning.
    for i in 0..(MAX_MANAGED_DEVICES - 2) {
        backend.add_usb_device(
            DeviceId::new(format!("usb-{i:03}")),
            format!("Phone {i}"),
            format!("SER-{i:03}"),
            Some(35),
        );
    }
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");

    let spawn_gate = backend.arm_spawn_gate();
    let acquiring = Arc::clone(&control);
    let acquire_task = tokio::spawn(async move {
        acquiring
            .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), spawn_gate.wait_entered())
        .await
        .expect("spawn did not enter the backend");

    // Discovery fills the fleet to the cap while the clone is still starting.
    for i in (MAX_MANAGED_DEVICES - 2)..MAX_MANAGED_DEVICES {
        backend.add_usb_device(
            DeviceId::new(format!("usb-{i:03}")),
            format!("Phone {i}"),
            format!("SER-{i:03}"),
            Some(35),
        );
    }
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");
    assert_eq!(
        control.list_devices().await.expect("list").len(),
        MAX_MANAGED_DEVICES
    );

    spawn_gate.release();
    let err = acquire_task
        .await
        .expect("acquire panicked")
        .expect_err("a clone that would push the fleet past the cap must be rejected");
    assert_eq!(
        err,
        PodraError::DeviceCapacityReached {
            max_devices: MAX_MANAGED_DEVICES
        }
    );

    // The cap holds exactly, and the clone nobody holds a lease for was torn down.
    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), MAX_MANAGED_DEVICES);
    let terminated = backend.terminated_devices();
    assert_eq!(terminated.len(), 1, "the rejected clone must be terminated");
    assert!(terminated[0].as_str().starts_with("emu-clone-"));
}

/// A USB device as a backend reports it in `discover`.
fn usb_device(
    id: &str,
    name: impl Into<String>,
    serial: impl Into<String>,
    snapshots: Vec<String>,
) -> DiscoveredDevice {
    DiscoveredDevice {
        handle: DeviceHandle {
            id: DeviceId::new(id),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidUsb,
            serial: serial.into(),
            console_port: None,
            grpc_port: None,
        },
        name: name.into(),
        api_level: Some(35),
        snapshots,
    }
}

/// A string of exactly `max_bytes`, distinct per `unique`. `"` fills it because JSON doubles that
/// character, which makes a record built from these the largest one that can be stored at all.
fn maximal_field(unique: usize, max_bytes: usize) -> String {
    format!("{unique:03}{}", "\"".repeat(max_bytes - 3))
}

async fn scenario_largest_possible_inventory_is_listed_in_full(
    control: Arc<dyn FleetControl>,
    backend: &FakeDeviceBackend,
    server_fleet: &Fleet<FakeDeviceBackend>,
) {
    for i in 0..(MAX_MANAGED_DEVICES + 5) {
        backend.add_discovered_device(usb_device(
            &maximal_field(i, MAX_METADATA_FIELD_BYTES),
            maximal_field(i, MAX_METADATA_FIELD_BYTES),
            maximal_field(i, MAX_METADATA_FIELD_BYTES),
            (0..MAX_SNAPSHOTS_PER_DEVICE)
                .map(|snap| maximal_field(snap, MAX_METADATA_FIELD_BYTES))
                .collect(),
        ));
    }
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");

    // Over the socket a refusal to answer would surface here: a frame larger than the daemon
    // accepts cannot be written, so the most the fleet can track must still fit in one.
    let idle = control
        .list_devices()
        .await
        .expect("a full inventory of idle devices must be listed");
    assert_eq!(idle.len(), MAX_MANAGED_DEVICES);

    // A bound device also carries its agent's identity and lease, which makes it larger still.
    for (i, device) in idle.iter().enumerate() {
        let agent = AgentIdentity::new(maximal_field(i, MAX_AGENT_NAME_BYTES))
            .with_session_id(maximal_field(i, MAX_AGENT_SESSION_ID_BYTES))
            .with_worktree("\"".repeat(MAX_AGENT_WORKTREE_BYTES));
        control
            .bind_agent(agent, &device.id)
            .await
            .expect("bind_agent failed on a fleet at the device cap");
    }

    let bound = control
        .list_devices()
        .await
        .expect("a full inventory of bound devices must be listed");
    assert_eq!(bound.len(), MAX_MANAGED_DEVICES);
    for device in &bound {
        assert_eq!(device.snapshots.len(), MAX_SNAPSHOTS_PER_DEVICE);
        let DeviceState::AgentBound { agent, .. } = &device.state else {
            panic!("{} must still be bound", device.id);
        };
        assert_eq!(
            agent.worktree.as_deref().map(str::len),
            Some(MAX_AGENT_WORKTREE_BYTES)
        );
    }
}

#[tokio::test]
async fn in_process_enforces_max_managed_devices_and_rejects_control_chars() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_enforces_max_managed_devices_and_rejects_control_chars(
        harness.control(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_enforces_max_managed_devices_and_rejects_control_chars() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_enforces_max_managed_devices_and_rejects_control_chars(
        harness.client(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn in_process_clone_that_would_exceed_device_cap_mid_flight_is_rejected_and_terminated() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_clone_that_would_exceed_device_cap_mid_flight_is_rejected_and_terminated(
        harness.control(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_clone_that_would_exceed_device_cap_mid_flight_is_rejected_and_terminated() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_clone_that_would_exceed_device_cap_mid_flight_is_rejected_and_terminated(
        harness.client(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn in_process_largest_possible_inventory_is_listed_in_full() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_largest_possible_inventory_is_listed_in_full(
        harness.control(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_largest_possible_inventory_is_listed_in_full() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_largest_possible_inventory_is_listed_in_full(
        harness.client(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
    harness.shutdown().await;
}

/// Delegates to [`FakeDeviceBackend`] but answers one snapshot call successfully after the fake
/// has refused it, standing in for a real adapter whose retired device instance still responds.
struct StaleSnapshotBackend {
    inner: FakeDeviceBackend,
    answer_one_stale_snapshot: AtomicBool,
}

#[async_trait]
impl DeviceBackend for StaleSnapshotBackend {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError> {
        self.inner.discover().await
    }

    async fn spawn_clone(&self, spec: CloneSpec) -> Result<SpawnedDevice, PodraError> {
        self.inner.spawn_clone(spec).await
    }

    async fn terminate(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        self.inner.terminate(handle).await
    }

    async fn snapshot(
        &self,
        handle: &DeviceHandle,
        op: SnapshotOp,
    ) -> Result<SnapshotInfo, PodraError> {
        match self.inner.snapshot(handle, op).await {
            Err(PodraError::DeviceNotFound { .. })
                if self.answer_one_stale_snapshot.swap(false, Ordering::SeqCst) =>
            {
                Ok(SnapshotInfo {
                    device_id: handle.id.clone(),
                    active_snapshot: Some("stale_from_a".to_owned()),
                    snapshots: vec!["stale_from_a".to_owned()],
                })
            }
            other => other,
        }
    }

    async fn exec(
        &self,
        handle: &DeviceHandle,
        op: DeviceOp,
    ) -> Result<DeviceOpResult, PodraError> {
        self.inner.exec(handle, op).await
    }

    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError> {
        self.inner.health_recover(handle).await
    }
}

fn build_stale_snapshot_fleet() -> (Arc<StaleSnapshotBackend>, Arc<Fleet<StaleSnapshotBackend>>) {
    let config = default_test_config();
    let memory_probe = FakeMemoryProbe::new(16 * GIB);
    let inner = FakeDeviceBackend::new();
    inner.link_memory_probe(memory_probe.clone(), config.clone_ram_estimate_bytes);
    let backend = Arc::new(StaleSnapshotBackend {
        inner,
        answer_one_stale_snapshot: AtomicBool::new(true),
    });
    let fleet = Arc::new(Fleet::with_memory_probe(
        Arc::clone(&backend),
        config,
        Arc::new(memory_probe),
    ));
    (backend, fleet)
}

async fn scenario_stale_backend_snapshot_result_cannot_overwrite_a_reconnected_device(
    control: Arc<dyn FleetControl>,
    backend: &StaleSnapshotBackend,
    server_fleet: &Fleet<StaleSnapshotBackend>,
) {
    // The backend contract lets an adapter report success for an operation it started against a
    // device that has since been replaced. Fleet must still keep that result away from the
    // replacement it now tracks under the same DeviceId.
    let dev_id = DeviceId::new("emu-reconnect");
    backend
        .inner
        .add_discovered_device(emulator_device(&["initial"]));
    let lease_a = control
        .bind_agent(AgentIdentity::new("agent-a"), &dev_id)
        .await
        .expect("bind A failed");

    // A's snapshot is in flight when the device disconnects and reconnects.
    let snap_gate = backend.inner.arm_snapshot_gate();
    let snapshotting = Arc::clone(&control);
    let lease_a_id = lease_a.id.clone();
    let snap_task_a = tokio::spawn(async move {
        snapshotting
            .snapshot(
                Target::Lease(lease_a_id),
                SnapshotOp::Save {
                    name: "stale_from_a".to_owned(),
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), snap_gate.wait_entered())
        .await
        .expect("snapshot A did not enter backend");
    assert!(backend.inner.remove_discovered_device(&dev_id));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh remove failed");
    backend
        .inner
        .add_discovered_device(emulator_device(&["fresh_after_reconnect"]));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh re-add failed");
    snap_gate.release();

    let stale = snap_task_a
        .await
        .expect("snap A panicked")
        .expect("the backend reports the stale snapshot as saved");
    assert_eq!(stale.snapshots, vec!["stale_from_a".to_owned()]);

    // Re-admission was deferred while the old op_lock was held; once A releases it,
    // the next refresh admits the replacement with its fresh snapshot list intact.
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh after op_lock release failed");

    let listed = control.list_devices().await.expect("list_devices failed");
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].snapshots,
        vec!["fresh_after_reconnect".to_owned()],
        "a result from the previous device generation must not overwrite the reconnected record"
    );
}

#[tokio::test]
async fn in_process_stale_backend_snapshot_result_cannot_overwrite_a_reconnected_device() {
    let (backend, fleet) = build_stale_snapshot_fleet();
    scenario_stale_backend_snapshot_result_cannot_overwrite_a_reconnected_device(
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
        &backend,
        &fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_stale_backend_snapshot_result_cannot_overwrite_a_reconnected_device() {
    let (backend, fleet) = build_stale_snapshot_fleet();
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("daemon.sock");
    let server = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("DaemonServer::bind failed")
    .spawn();

    scenario_stale_backend_snapshot_result_cannot_overwrite_a_reconnected_device(
        Arc::new(DaemonClient::new(socket_path)),
        &backend,
        &fleet,
    )
    .await;
    server.shutdown().await.expect("daemon shutdown failed");
}

async fn scenario_recovery_retry_does_not_reach_a_replaced_device(
    control: Arc<dyn FleetControl>,
    backend: &FakeDeviceBackend,
    server_fleet: &Fleet<FakeDeviceBackend>,
) {
    // A backend binds each call to the device instance that answers when the call starts. The
    // call that fails here was bound to the old instance, so Fleet must not recover or retry on
    // behalf of it once a different instance has taken over the same DeviceId.
    let dev_id = DeviceId::new("emu-reconnect");
    backend.add_discovered_device(emulator_device(&["initial"]));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh_devices failed");
    backend.fail_next_exec(PodraError::DeviceOffline {
        device_id: dev_id.clone(),
        message: "adb transport offline".to_owned(),
    });
    let exec_gate = backend.arm_exec_gate();

    let executing = Arc::clone(&control);
    let exec_dev = dev_id.clone();
    let exec_task = tokio::spawn(async move {
        executing
            .exec(Target::Human(exec_dev), DeviceOp::UiTree)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), exec_gate.wait_entered())
        .await
        .expect("exec did not enter the backend");

    // The device disconnects and another instance reconnects while the call is in flight.
    assert!(backend.remove_discovered_device(&dev_id));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh remove failed");
    backend.add_discovered_device(emulator_device(&["fresh"]));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh re-add failed");
    exec_gate.release();

    let err = exec_task
        .await
        .expect("exec panicked")
        .expect_err("an operation whose device was replaced must not be retried");
    assert_eq!(err, PodraError::DeviceNotFound { device_id: dev_id });
    assert!(
        backend.health_recover_calls().is_empty(),
        "a stale operation must not trigger recovery: {:?}",
        backend.health_recover_calls()
    );
    assert!(
        backend.executed_ops().is_empty(),
        "the retried operation must not reach the replacement: {:?}",
        backend.executed_ops()
    );
}

#[tokio::test]
async fn in_process_recovery_retry_does_not_reach_a_replaced_device() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_recovery_retry_does_not_reach_a_replaced_device(
        harness.control(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_recovery_retry_does_not_reach_a_replaced_device() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_recovery_retry_does_not_reach_a_replaced_device(
        harness.client(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
    harness.shutdown().await;
}

async fn scenario_resume_takeover_ignores_superseded_takeover_id(control: Arc<dyn FleetControl>) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent")))
        .await
        .expect("acquire failed");

    let ticket_a = control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause A failed");
    assert!(ticket_a.takeover_id > 0);

    control
        .resume_takeover(&lease.device_id, ticket_a.takeover_id, ResumeMode::IfMatch)
        .await
        .expect("resume_takeover matching A must succeed");

    let ticket_b = control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause B failed");
    assert!(ticket_b.takeover_id > ticket_a.takeover_id);

    // A stale compensation call carrying ticket A's generation must fail with NotInHumanTakeover
    // and leave takeover B active.
    let stale_err = control
        .resume_takeover(
            &lease.device_id,
            ticket_a.takeover_id,
            ResumeMode::IfUnclaimed,
        )
        .await
        .expect_err("stale takeover_id must not resume newer takeover B");
    assert_eq!(
        stale_err,
        PodraError::NotInHumanTakeover {
            device_id: lease.device_id.clone(),
        }
    );

    let devices = control.list_devices().await.expect("list_devices failed");
    assert!(
        matches!(
            devices[0].state,
            DeviceState::HumanTakeover { takeover_id, .. } if takeover_id == ticket_b.takeover_id
        ),
        "takeover B must remain active with visible takeover_id after stale resume_takeover(A)"
    );

    control
        .resume_takeover(&lease.device_id, ticket_b.takeover_id, ResumeMode::IfMatch)
        .await
        .expect("resume_takeover matching B must succeed");
    let devices = control.list_devices().await.expect("list_devices failed");
    assert!(matches!(devices[0].state, DeviceState::AgentBound { .. }));
}

#[tokio::test]
async fn in_process_resume_takeover_ignores_superseded_takeover_id() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_resume_takeover_ignores_superseded_takeover_id(harness.control()).await;
}

#[tokio::test]
async fn daemon_resume_takeover_ignores_superseded_takeover_id() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_resume_takeover_ignores_superseded_takeover_id(harness.client()).await;
    harness.shutdown().await;
}

async fn scenario_refresh_detaches_before_capacity_check_and_preserves_excluded_ports(
    control: Arc<dyn FleetControl>,
    backend: &FakeDeviceBackend,
    server_fleet: &Fleet<FakeDeviceBackend>,
) {
    // 1. Fill inventory to MAX_MANAGED_DEVICES.
    for idx in 0..MAX_MANAGED_DEVICES {
        backend.add_usb_device(
            DeviceId::new(format!("usb-cap-{idx:03}")),
            format!("Phone {idx}"),
            format!("SER-{idx:03}"),
            Some(35),
        );
    }
    server_fleet
        .refresh_devices()
        .await
        .expect("initial capacity refresh failed");
    assert_eq!(
        control.list_devices().await.expect("list").len(),
        MAX_MANAGED_DEVICES
    );

    // 2. Unplug device 0 and connect a replacement before a single refresh: detachment runs first,
    //    so the replacement is admitted in that same refresh without exceeding MAX_MANAGED_DEVICES.
    assert!(backend.remove_discovered_device(&DeviceId::new("usb-cap-000")));
    let replacement_id = DeviceId::new("usb-cap-replacement");
    backend.add_usb_device(replacement_id.clone(), "Replacement", "SER-REP", Some(35));
    server_fleet
        .refresh_devices()
        .await
        .expect("swap refresh failed");

    let devices = control.list_devices().await.expect("list");
    assert_eq!(devices.len(), MAX_MANAGED_DEVICES);
    assert!(
        devices.iter().any(|d| d.id == replacement_id),
        "replacement device must be admitted in the same refresh that detaches the old device"
    );

    // 3. Capacity-exclusion port preservation: replace one USB slot with an ephemeral clone
    //    (5554/8554) so inventory is still at MAX_MANAGED_DEVICES, then discover an overflow
    //    emulator also occupying 5554/8554. Releasing the ephemeral clone frees a slot WITHOUT
    //    refreshing; the next ephemeral acquire MUST avoid 5554/8554 while overflow_id exists.
    assert!(backend.remove_discovered_device(&DeviceId::new("usb-cap-001")));
    server_fleet
        .refresh_devices()
        .await
        .expect("refresh after removing usb-cap-001 failed");
    let cap_clone = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("cap-holder")))
        .await
        .expect("acquire cap-holder failed");
    assert_eq!(cap_clone.serial, "emulator-5554");
    assert_eq!(
        control.list_devices().await.expect("list").len(),
        MAX_MANAGED_DEVICES
    );

    let overflow_id = DeviceId::new("emu-over-cap");
    backend.add_discovered_device(DiscoveredDevice {
        handle: DeviceHandle {
            id: overflow_id.clone(),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5554".to_owned(),
            console_port: Some(5554),
            grpc_port: Some(8554),
        },
        name: "OverCap".to_owned(),
        api_level: Some(35),
        snapshots: Vec::new(),
    });
    server_fleet
        .refresh_devices()
        .await
        .expect("overflow refresh failed");
    assert!(
        !control
            .list_devices()
            .await
            .expect("list")
            .iter()
            .any(|d| d.id == overflow_id),
        "overflow device must be excluded at MAX_MANAGED_DEVICES"
    );

    // Release cap_clone without refreshing: 5554/8554 must stay reserved for excluded overflow_id.
    control
        .release(&cap_clone.id)
        .await
        .expect("release cap_clone failed");
    let lease_avoiding_overflow = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("post-cap")))
        .await
        .expect("acquire post-cap failed");
    assert_ne!(
        lease_avoiding_overflow.serial, "emulator-5554",
        "ports (5554/8554) of capacity-excluded device must remain reserved"
    );
    control
        .release(&lease_avoiding_overflow.id)
        .await
        .expect("release post-cap failed");

    // 4. Invalid-metadata exclusion port preservation: remove overflow_id and add an emulator
    //    with oversized metadata on 5556/8556; a new clone must avoid 5556/8556.
    assert!(backend.remove_discovered_device(&overflow_id));
    assert!(backend.remove_discovered_device(&DeviceId::new("usb-cap-002")));
    let oversized_id = DeviceId::new("emu-oversized-meta");
    backend.add_discovered_device(DiscoveredDevice {
        handle: DeviceHandle {
            id: oversized_id.clone(),
            instance_id: DeviceInstanceId::default(),
            kind: DeviceKind::AndroidEmulator,
            serial: "emulator-5556".to_owned(),
            console_port: Some(5556),
            grpc_port: Some(8556),
        },
        name: "x".repeat(MAX_METADATA_FIELD_BYTES + 1),
        api_level: Some(35),
        snapshots: Vec::new(),
    });
    server_fleet
        .refresh_devices()
        .await
        .expect("oversized metadata refresh failed");

    let lease_a = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("clone-a")))
        .await
        .expect("acquire clone-a failed");
    assert_eq!(
        lease_a.serial, "emulator-5554",
        "once capacity-excluded overflow_id disappeared, 5554/8554 must become reusable"
    );
    let lease_a2 = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("clone-a2")))
        .await
        .expect("acquire clone-a2 failed");
    assert_ne!(
        lease_a2.serial, "emulator-5556",
        "excluded oversized-metadata device ports (5556/8556) must remain reserved"
    );

    // 5. Once the oversized-metadata device disappears from discovery, 5556/8556 is reusable too.
    assert!(backend.remove_discovered_device(&oversized_id));
    server_fleet
        .refresh_devices()
        .await
        .expect("cleanup refresh failed");
    control
        .release(&lease_a.id)
        .await
        .expect("release clone-a failed");
    control
        .release(&lease_a2.id)
        .await
        .expect("release clone-a2 failed");

    let lease_b = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("clone-b")))
        .await
        .expect("acquire clone-b failed");
    let lease_c = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("clone-c")))
        .await
        .expect("acquire clone-c failed");
    let serials = HashSet::from([lease_b.serial, lease_c.serial]);
    assert!(
        serials.contains("emulator-5554") && serials.contains("emulator-5556"),
        "ports from removed excluded devices must be released once discovery confirms absence: {serials:?}"
    );
}

#[tokio::test]
async fn in_process_refresh_detaches_before_capacity_check_and_preserves_excluded_ports() {
    let harness = InProcessHarness::new(64 * GIB);
    scenario_refresh_detaches_before_capacity_check_and_preserves_excluded_ports(
        harness.control(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
}

#[tokio::test]
async fn daemon_refresh_detaches_before_capacity_check_and_preserves_excluded_ports() {
    let harness = DaemonHarness::new(64 * GIB);
    scenario_refresh_detaches_before_capacity_check_and_preserves_excluded_ports(
        harness.client(),
        &harness.backend,
        &harness.fleet,
    )
    .await;
    harness.shutdown().await;
}

async fn scenario_takeover_compensation_does_not_undo_claimed_takeover(
    control: Arc<dyn FleetControl>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent")))
        .await
        .expect("acquire");
    let ticket = control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human");

    // A second operator relies on the published takeover by running a Target::Human operation.
    control
        .exec(Target::Human(lease.device_id.clone()), DeviceOp::Screenshot)
        .await
        .expect("human op during takeover");

    // Delayed compensation for the first caller (`ResumeMode::IfUnclaimed`) must NOT wake the agent.
    let err = control
        .resume_takeover(
            &lease.device_id,
            ticket.takeover_id,
            ResumeMode::IfUnclaimed,
        )
        .await
        .expect_err("IfUnclaimed resume must reject an already-claimed takeover");
    assert_eq!(
        err,
        PodraError::TakeoverAlreadyClaimed {
            device_id: lease.device_id.clone(),
            takeover_id: ticket.takeover_id,
        }
    );

    let devices = control.list_devices().await.expect("list_devices");
    assert!(matches!(
        devices[0].state,
        DeviceState::HumanTakeover { takeover_id, .. } if takeover_id == ticket.takeover_id
    ));

    // Conditional recovery with `IfMatch` still succeeds.
    control
        .resume_takeover(&lease.device_id, ticket.takeover_id, ResumeMode::IfMatch)
        .await
        .expect("IfMatch resume must succeed on claimed takeover");
}

#[tokio::test]
async fn in_process_takeover_compensation_does_not_undo_claimed_takeover() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_takeover_compensation_does_not_undo_claimed_takeover(harness.control()).await;
}

#[tokio::test]
async fn daemon_takeover_compensation_does_not_undo_claimed_takeover() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_takeover_compensation_does_not_undo_claimed_takeover(harness.client()).await;
    harness.shutdown().await;
}

async fn scenario_agent_release_fails_fast_during_human_op_in_takeover(
    control: Arc<dyn FleetControl>,
    backend: Arc<FakeDeviceBackend>,
) {
    let lease = control
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent")))
        .await
        .expect("acquire");
    control
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human");

    let gate = backend.arm_exec_gate();
    let ctrl_human = Arc::clone(&control);
    let dev_id = lease.device_id.clone();
    let human_task = tokio::spawn(async move {
        ctrl_human
            .exec(Target::Human(dev_id), DeviceOp::UiTree)
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), gate.wait_entered())
        .await
        .expect("human op did not enter backend");

    // Agent release must return PausedByHuman immediately without waiting for `op_lock`.
    let release_err = tokio::time::timeout(Duration::from_millis(250), control.release(&lease.id))
        .await
        .expect("agent release blocked on op_lock instead of failing fast with PausedByHuman")
        .expect_err("release during takeover must fail");
    assert!(matches!(
        release_err,
        PodraError::PausedByHuman { ref device_id, .. } if *device_id == lease.device_id
    ));

    gate.release();
    human_task
        .await
        .expect("human task panicked")
        .expect("human op failed");
}

#[tokio::test]
async fn in_process_agent_release_fails_fast_during_human_op_in_takeover() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_agent_release_fails_fast_during_human_op_in_takeover(
        harness.control(),
        Arc::clone(&harness.backend),
    )
    .await;
}

#[tokio::test]
async fn daemon_agent_release_fails_fast_during_human_op_in_takeover() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_agent_release_fails_fast_during_human_op_in_takeover(
        harness.client(),
        Arc::clone(&harness.backend),
    )
    .await;
    harness.shutdown().await;
}

#[tokio::test]
async fn in_process_backend_rejects_snapshot_after_pre_entry_replacement_without_absence() {
    let harness = InProcessHarness::new(16 * GIB);
    let dev_id = DeviceId::new("emu-reconnect");
    harness
        .backend
        .add_discovered_device(emulator_device(&["old"]));
    let lease = harness
        .fleet
        .bind_agent(AgentIdentity::new("agent"), &dev_id)
        .await
        .expect("bind_agent");

    // Replace the device under the same DeviceId BEFORE calling snapshot, with NO refresh/absence.
    harness
        .backend
        .add_discovered_device(emulator_device(&["replacement_clean"]));

    let err = harness
        .fleet
        .snapshot(
            Target::Lease(lease.id),
            SnapshotOp::Save {
                name: "stale_save".to_owned(),
            },
        )
        .await
        .expect_err("snapshot must fail with DeviceNotFound when instance_id changed pre-entry");
    assert_eq!(
        err,
        PodraError::DeviceNotFound {
            device_id: dev_id.clone(),
        }
    );

    // Refresh sees the changed instance_id, detaches the old record, and admits the replacement.
    harness
        .fleet
        .refresh_devices()
        .await
        .expect("refresh_devices");
    let listed = harness.fleet.list_devices().await.expect("list_devices");
    assert_eq!(listed.len(), 1);
    assert!(matches!(listed[0].state, DeviceState::Idle));
    assert_eq!(listed[0].snapshots, vec!["replacement_clean".to_owned()]);
}

#[tokio::test]
async fn in_process_device_snapshot_exposes_emulator_ports() {
    let harness = InProcessHarness::new(16 * GIB);
    harness
        .backend
        .add_usb_device("usb-1", "Pixel 9", "SER001", Some(35));

    let lease = harness
        .fleet
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                ..DeviceSpec::default()
            },
            ttl_ms: None,
            ephemeral: true,
        })
        .await
        .expect("acquire ephemeral emulator");

    let devices = harness.fleet.list_devices().await.expect("list_devices");
    let emu = devices
        .iter()
        .find(|d| d.id == lease.device_id)
        .expect("emulator snapshot");
    assert_eq!(emu.console_port, Some(5554));
    assert_eq!(emu.grpc_port, Some(8554));

    let usb = devices
        .iter()
        .find(|d| d.id == DeviceId::new("usb-1"))
        .expect("usb snapshot");
    assert_eq!(usb.console_port, None);
    assert_eq!(usb.grpc_port, None);
}

#[tokio::test]
async fn in_process_backend_op_timeout_releases_op_lock_for_human_takeover() {
    let backend = Arc::new(FakeDeviceBackend::new());
    backend.add_usb_device("usb-wedged", "Pixel 9", "SER-WEDGED", Some(35));
    let mut cfg = FleetConfig {
        backend_op_timeout: Duration::from_millis(80),
        ..FleetConfig::default()
    };
    cfg.socket_path = std::path::PathBuf::from("/tmp/unused.sock");
    let fleet = Arc::new(Fleet::with_memory_probe(
        Arc::clone(&backend),
        cfg,
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    let lease = fleet
        .bind_agent(AgentIdentity::new("agent"), &DeviceId::new("usb-wedged"))
        .await
        .expect("bind_agent");

    let exec_gate = backend.arm_exec_gate();
    let fleet_for_exec = Arc::clone(&fleet);
    let lease_id = lease.id.clone();
    let exec_task = tokio::spawn(async move {
        fleet_for_exec
            .exec(
                Target::Lease(lease_id),
                DeviceOp::AppInstall {
                    apk_path: "/tmp/wedged.apk".to_owned(),
                },
            )
            .await
    });

    exec_gate.wait_entered().await;
    // Even while `exec_gate` is never released, `pause_for_human` unblocks once `backend_op_timeout` fires.
    let ticket = tokio::time::timeout(
        Duration::from_secs(2),
        fleet.pause_for_human(&DeviceId::new("usb-wedged")),
    )
    .await
    .expect("pause_for_human must not hang forever")
    .expect("pause_for_human succeeds after exec times out");
    assert_eq!(ticket.device_id, DeviceId::new("usb-wedged"));

    let exec_err = exec_task
        .await
        .expect("exec join")
        .expect_err("hung exec must time out");
    assert!(matches!(exec_err, PodraError::Backend { .. }));
    exec_gate.release();
}

#[tokio::test]
async fn in_process_cancelled_acquire_terminates_spawned_clone_before_releasing_ports() {
    let harness = InProcessHarness::new(16 * GIB);
    let spawn_gate = harness.backend.arm_spawn_gate();
    let term_gate = harness.backend.arm_terminate_gate();

    let fleet = Arc::clone(&harness.fleet);
    let acquire_task = tokio::spawn(async move {
        fleet
            .acquire(AcquireRequest {
                agent: AgentIdentity::new("agent-cancelled"),
                spec: DeviceSpec {
                    kind: Some(DeviceKind::AndroidEmulator),
                    ..DeviceSpec::default()
                },
                ttl_ms: None,
                ephemeral: true,
            })
            .await
    });

    spawn_gate.wait_entered().await;
    acquire_task.abort();
    let _ = acquire_task.await;

    // Release the spawn; the supervisor task must call `terminate` before releasing ports 5554/8554.
    spawn_gate.release();
    term_gate.wait_entered().await;

    // While terminate is still in flight, the first port pair (5554/8554) must remain reserved.
    let second = harness
        .fleet
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent-2"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                ..DeviceSpec::default()
            },
            ttl_ms: None,
            ephemeral: true,
        })
        .await
        .expect("second acquire gets disjoint port pair");
    let listed = harness.fleet.list_devices().await.expect("list_devices");
    let second_snap = listed
        .iter()
        .find(|d| d.id == second.device_id)
        .expect("second device listed");
    assert_eq!(second_snap.console_port, Some(5556));
    assert_eq!(second_snap.grpc_port, Some(8556));

    // Once terminate finishes, ports 5554/8554 are reclaimed for the next clone.
    term_gate.release();
    tokio::time::sleep(Duration::from_millis(25)).await;
    let third = harness
        .fleet
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("agent-3"),
            spec: DeviceSpec {
                kind: Some(DeviceKind::AndroidEmulator),
                ..DeviceSpec::default()
            },
            ttl_ms: None,
            ephemeral: true,
        })
        .await
        .expect("third acquire reuses reclaimed ports");
    let listed = harness.fleet.list_devices().await.expect("list_devices");
    let third_snap = listed
        .iter()
        .find(|d| d.id == third.device_id)
        .expect("third device listed");
    assert_eq!(third_snap.console_port, Some(5554));
    assert_eq!(third_snap.grpc_port, Some(8554));
}

async fn scenario_spawn_idle_device_persists_across_agent_release_until_stopped(
    control: Arc<dyn FleetControl>,
) {
    let dev = control
        .spawn_idle_device(DeviceSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            ..DeviceSpec::default()
        })
        .await
        .expect("spawn_idle_device");
    assert!(!dev.ephemeral);
    assert!(matches!(dev.state, DeviceState::Idle));
    assert_eq!(dev.console_port, Some(5554));

    // Agent binds the idle device; stopping while leased must be rejected.
    let lease = control
        .bind_agent(AgentIdentity::new("claude"), &dev.id)
        .await
        .expect("bind_agent");
    let stop_leased = control
        .stop_idle_device(&dev.id)
        .await
        .expect_err("stop_idle_device must reject while leased");
    assert!(matches!(
        stop_leased,
        PodraError::DeviceAlreadyLeased { .. }
    ));

    // When the agent releases, the user-spawned device stays on the wall as Idle.
    control.release(&lease.id).await.expect("release");
    let listed = control.list_devices().await.expect("list_devices");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, dev.id);
    assert!(matches!(listed[0].state, DeviceState::Idle));

    // Explicit stop_idle_device tears it down and frees its ports.
    control
        .stop_idle_device(&dev.id)
        .await
        .expect("stop_idle_device");
    assert!(control.list_devices().await.expect("list empty").is_empty());

    // Re-spawning reuses reclaimed port 5554.
    let second = control
        .spawn_idle_device(DeviceSpec::default())
        .await
        .expect("second spawn_idle_device");
    assert_eq!(second.console_port, Some(5554));
}

#[tokio::test]
async fn in_process_spawn_idle_device_persists_across_agent_release_until_stopped() {
    let harness = InProcessHarness::new(16 * GIB);
    scenario_spawn_idle_device_persists_across_agent_release_until_stopped(harness.control()).await;
}

#[tokio::test]
async fn daemon_spawn_idle_device_persists_across_agent_release_until_stopped() {
    let harness = DaemonHarness::new(16 * GIB);
    scenario_spawn_idle_device_persists_across_agent_release_until_stopped(harness.client()).await;
    harness.shutdown().await;
}

#[tokio::test]
async fn in_process_idle_device_survives_refresh_and_rejects_usb_and_takeover_stop() {
    let harness = InProcessHarness::new(16 * GIB);
    harness
        .backend
        .add_usb_device("usb-phys", "Pixel 9", "SER-USB", Some(35));

    let emu = harness
        .fleet
        .spawn_idle_device(DeviceSpec::default())
        .await
        .expect("spawn_idle_device");

    // `refresh_devices` must NOT detach a user-spawned persistent idle emulator.
    harness
        .fleet
        .refresh_devices()
        .await
        .expect("refresh_devices");
    let listed = harness.fleet.list_devices().await.expect("list_devices");
    assert!(listed.iter().any(|d| d.id == emu.id));

    // Stopping a physical USB device must fail with UnsupportedOnPhysicalDevice.
    let usb_err = harness
        .fleet
        .stop_idle_device(&DeviceId::new("usb-phys"))
        .await
        .expect_err("stop_idle_device must reject USB");
    assert!(matches!(
        usb_err,
        PodraError::UnsupportedOnPhysicalDevice { .. }
    ));

    // Stopping a device in HumanTakeover must fail with PausedByHuman.
    let _lease = harness
        .fleet
        .bind_agent(AgentIdentity::new("claude"), &emu.id)
        .await
        .expect("bind_agent");
    harness
        .fleet
        .pause_for_human(&emu.id)
        .await
        .expect("pause_for_human");
    let takeover_err = harness
        .fleet
        .stop_idle_device(&emu.id)
        .await
        .expect_err("stop_idle_device must reject HumanTakeover");
    assert!(matches!(takeover_err, PodraError::PausedByHuman { .. }));
}
