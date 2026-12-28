use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use crate::android::emulator::parse_pid_ini;
use crate::android::runner::{CommandOutput, CommandRunner, CommandSpec};
use crate::android::{
    AndroidEmulatorAdapter, AndroidEmulatorConfig, AndroidUsbAdapter, AndroidUsbConfig,
    CompositeDeviceBackend, discover_emulator_jwks,
};
use crate::backend::{CloneSpec, DeviceBackend, DeviceHandle, HealthState};
use crate::config::FleetConfig;
use crate::error::PodraError;
use crate::fleet::{Fleet, FleetControl};
use crate::testing::FakeMemoryProbe;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotOp,
    Target,
};

const GIB: u64 = 1024 * 1024 * 1024;

#[derive(Default)]
struct MockRunnerState {
    recorded_runs: Vec<CommandSpec>,
    recorded_spawns: Vec<CommandSpec>,
    responses: VecDeque<Result<Option<CommandOutput>, PodraError>>,
    next_pid: u32,
    alive_pids: HashSet<u32>,
    ignore_sigterm_pids: HashSet<u32>,
    signals: Vec<(u32, bool)>,
}

#[derive(Clone, Default)]
struct MockCommandRunner {
    state: Arc<Mutex<MockRunnerState>>,
}

impl MockCommandRunner {
    fn new() -> Self {
        let state = MockRunnerState {
            next_pid: 41_000,
            ..Default::default()
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    fn push_ok(&self, stdout: impl Into<Vec<u8>>) {
        self.state
            .lock()
            .expect("mock lock")
            .responses
            .push_back(Ok(Some(CommandOutput {
                status_code: 0,
                stdout: stdout.into(),
                stderr: Vec::new(),
            })));
    }

    fn push_err(&self, code: i32, stdout: impl Into<Vec<u8>>, stderr: impl Into<Vec<u8>>) {
        self.state
            .lock()
            .expect("mock lock")
            .responses
            .push_back(Ok(Some(CommandOutput {
                status_code: code,
                stdout: stdout.into(),
                stderr: stderr.into(),
            })));
    }

    fn push_not_found(&self) {
        self.state
            .lock()
            .expect("mock lock")
            .responses
            .push_back(Ok(None));
    }

    fn mark_alive(&self, pid: u32, ignore_sigterm: bool) {
        let mut st = self.state.lock().expect("mock lock");
        st.alive_pids.insert(pid);
        if ignore_sigterm {
            st.ignore_sigterm_pids.insert(pid);
        }
    }

    fn mark_dead(&self, pid: u32) {
        self.state
            .lock()
            .expect("mock lock")
            .alive_pids
            .remove(&pid);
    }

    fn recorded_runs(&self) -> Vec<CommandSpec> {
        self.state.lock().expect("mock lock").recorded_runs.clone()
    }

    fn recorded_spawns(&self) -> Vec<CommandSpec> {
        self.state
            .lock()
            .expect("mock lock")
            .recorded_spawns
            .clone()
    }

    fn recorded_signals(&self) -> Vec<(u32, bool)> {
        self.state.lock().expect("mock lock").signals.clone()
    }
}

#[async_trait]
impl CommandRunner for MockCommandRunner {
    async fn run(&self, spec: CommandSpec) -> Result<CommandOutput, PodraError> {
        let program = spec.program.clone();
        self.run_optional(spec)
            .await?
            .ok_or_else(|| PodraError::Backend {
                message: format!("mock binary not found: {}", program.display()),
            })
    }

    async fn run_optional(&self, spec: CommandSpec) -> Result<Option<CommandOutput>, PodraError> {
        let mut st = self.state.lock().expect("mock lock");
        st.recorded_runs.push(spec);
        st.responses.pop_front().unwrap_or_else(|| {
            Ok(Some(CommandOutput {
                status_code: 0,
                stdout: Vec::new(),
                stderr: Vec::new(),
            }))
        })
    }

    async fn spawn_background(&self, spec: CommandSpec) -> Result<u32, PodraError> {
        let mut st = self.state.lock().expect("mock lock");
        st.recorded_spawns.push(spec);
        st.next_pid += 1;
        let pid = st.next_pid;
        st.alive_pids.insert(pid);
        Ok(pid)
    }

    fn is_process_alive(&self, pid: u32) -> bool {
        self.state
            .lock()
            .expect("mock lock")
            .alive_pids
            .contains(&pid)
    }

    fn signal_process(&self, pid: u32, force_kill: bool) -> Result<(), PodraError> {
        let mut st = self.state.lock().expect("mock lock");
        st.signals.push((pid, force_kill));
        if force_kill || !st.ignore_sigterm_pids.contains(&pid) {
            st.alive_pids.remove(&pid);
        }
        Ok(())
    }
}

fn test_emulator_config(dir: &tempfile::TempDir) -> AndroidEmulatorConfig {
    AndroidEmulatorConfig {
        emulator_bin: PathBuf::from("/sdk/emulator/emulator"),
        adb_bin: PathBuf::from("/sdk/platform-tools/adb"),
        sdk_root: Some(PathBuf::from("/sdk")),
        avd_home: dir.path().join("avd"),
        runtime_dir: dir.path().join("runtime"),
        default_avd_name: "Podra_Pixel_9_API_35".to_owned(),
        terminate_grace_period: Duration::from_millis(30),
        jwks_discovery_dirs: vec![dir.path().join("jwks")],
    }
}

#[tokio::test]
async fn emulator_spawn_clone_passes_required_qemu_flags_and_terminate_escalates_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let runner = Arc::new(MockCommandRunner::new());
    let adapter = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), runner.clone());

    let spawned = adapter
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            avd_name: Some("Pixel_Test".to_owned()),
            api_level: Some(35),
            snapshot_name: Some("golden".to_owned()),
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect("spawn_clone failed");

    assert_eq!(spawned.handle.id, DeviceId::new("emu-5554"));
    assert_eq!(spawned.handle.serial, "emulator-5554");
    assert_eq!(spawned.handle.console_port, Some(5554));
    assert_eq!(spawned.handle.grpc_port, Some(8554));

    let spawns = runner.recorded_spawns();
    assert_eq!(spawns.len(), 1);
    let args = &spawns[0].args;
    assert_eq!(
        args,
        &vec![
            "-avd",
            "Pixel_Test",
            "-read-only",
            "-no-window",
            "-no-snapshot-save",
            "-no-boot-anim",
            "-port",
            "5554",
            "-grpc",
            "8554",
            "-grpc-use-jwt",
            "-snapshot",
            "golden",
        ]
    );
    assert!(spawns[0].env.iter().any(|(k, _)| k == "ANDROID_AVD_HOME"));

    let lock_file = dir.path().join("runtime/podra-emu-5554.lock");
    assert!(lock_file.is_file(), "spawn_clone must write lock metadata");

    // Make the spawned PID (41001) ignore SIGTERM so terminate escalates to SIGKILL.
    runner.mark_alive(41_001, true);
    adapter
        .terminate(&spawned.handle)
        .await
        .expect("terminate failed");

    assert_eq!(
        runner.recorded_signals(),
        vec![(41_001, false), (41_001, true)]
    );
    assert!(!lock_file.exists(), "terminate must remove lock metadata");
}

#[tokio::test]
async fn emulator_sweep_orphans_cleans_stale_dead_and_live_orphan_locks_only() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let runtime_dir = dir.path().join("runtime");
    std::fs::create_dir_all(&runtime_dir).expect("mkdir runtime");

    let runner = Arc::new(MockCommandRunner::new());
    let adapter = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), runner.clone());

    // Live tracked clone (PID 41001) must NOT be swept.
    let live_clone = adapter
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            avd_name: None,
            api_level: Some(35),
            snapshot_name: None,
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect("spawn failed");

    // Dead orphan lock (PID 90001).
    let dead_lock = runtime_dir.join("podra-emu-5556.lock");
    std::fs::write(
        &dead_lock,
        r#"{"device_id":"emu-5556","pid":90001,"serial":"emulator-5556","console_port":5556,"grpc_port":8556,"avd_name":"A","created_at_ms":1}"#,
    )
    .expect("write dead lock");

    // Live orphan lock (PID 90002).
    let live_orphan_lock = runtime_dir.join("podra-emu-5558.lock");
    runner.mark_alive(90_002, false);
    std::fs::write(
        &live_orphan_lock,
        r#"{"device_id":"emu-5558","pid":90002,"serial":"emulator-5558","console_port":5558,"grpc_port":8558,"avd_name":"B","created_at_ms":2}"#,
    )
    .expect("write live orphan lock");

    // Corrupt lock file.
    let corrupt_lock = runtime_dir.join("podra-emu-5560.lock");
    std::fs::write(&corrupt_lock, b"{not-json").expect("write corrupt lock");

    let report = adapter.sweep_orphans().await.expect("sweep_orphans failed");
    assert_eq!(report.terminated_pids, vec![90_002]);
    assert_eq!(report.removed_locks.len(), 3);
    assert!(!dead_lock.exists());
    assert!(!live_orphan_lock.exists());
    assert!(!corrupt_lock.exists());
    assert!(runtime_dir.join("podra-emu-5554.lock").is_file());
    assert!(runner.is_process_alive(41_001));

    // Clean up tracked clone.
    adapter
        .terminate(&live_clone.handle)
        .await
        .expect("terminate failed");
}

#[tokio::test]
async fn jwks_pid_ini_discovery_parses_per_pid_grpc_auth_metadata() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let jwks_dir = dir.path().join("jwks");
    std::fs::create_dir_all(&jwks_dir).expect("mkdir jwks");

    let ini = "\
        port.serial=5554\n\
        grpc.port=8554\n\
        grpc.jwks=/tmp/avd/running/pid_41001.jwks\n\
        grpc.jwk_active=/tmp/avd/running/pid_41001.jwk\n\
        grpc.token=secret-jwt-token\n\
        grpc.allowlist=/tmp/avd/running/allowlist.json\n";
    std::fs::write(jwks_dir.join("pid_41001.ini"), ini).expect("write pid ini");

    let parsed = parse_pid_ini(41_001, ini).expect("parse_pid_ini should succeed");
    assert_eq!(parsed.grpc_port, 8554);
    assert_eq!(
        parsed.jwks_path,
        Some(PathBuf::from("/tmp/avd/running/pid_41001.jwks"))
    );
    assert_eq!(parsed.token.as_deref(), Some("secret-jwt-token"));

    let discovered = discover_emulator_jwks(41_001, &[jwks_dir]).expect("discover_emulator_jwks");
    assert_eq!(discovered, parsed);

    let runner = Arc::new(MockCommandRunner::new());
    let adapter = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), runner);
    let spawned = adapter
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            avd_name: None,
            api_level: None,
            snapshot_name: None,
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect("spawn failed");

    assert_eq!(adapter.discover_jwks(&spawned.handle.id), Some(parsed));
}

#[tokio::test]
async fn emulator_exec_set_env_logs_errors_snapshots_and_offline_detection() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let runner = Arc::new(MockCommandRunner::new());
    let adapter = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), runner.clone());

    let handle = DeviceHandle {
        id: DeviceId::new("emu-5554"),
        instance_id: crate::backend::DeviceInstanceId::default(),
        kind: DeviceKind::AndroidEmulator,
        serial: "emulator-5554".to_owned(),
        console_port: Some(5554),
        grpc_port: Some(8554),
    };

    // 1. SetEnv runs dark mode, font scale, locale, geo fix (lon lat!), network, and pm grant.
    for _ in 0..6 {
        runner.push_ok(b"OK\n");
    }
    let res = adapter
        .exec(
            &handle,
            DeviceOp::SetEnv {
                dark_mode: Some(true),
                font_scale: Some(1.25),
                locale: Some("ja-JP".to_owned()),
                gps: Some((37.7749, -122.4194)),
                network: Some("lte".to_owned()),
                permissions: vec!["com.demo.app:android.permission.CAMERA".to_owned()],
            },
        )
        .await
        .expect("SetEnv failed");
    assert!(matches!(res, DeviceOpResult::Ok { .. }));

    let runs = runner.recorded_runs();
    assert_eq!(runs.len(), 6);
    assert_eq!(
        runs[0].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "cmd",
            "uimode",
            "night",
            "yes"
        ]
    );
    assert_eq!(
        runs[1].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "settings",
            "put",
            "system",
            "font_scale",
            "1.25"
        ]
    );
    assert_eq!(
        runs[2].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "settings",
            "put",
            "system",
            "system_locales",
            "ja-JP"
        ]
    );
    // Crucial Android detail: `emu geo fix` takes <longitude> <latitude>.
    assert_eq!(
        runs[3].args,
        vec![
            "-s",
            "emulator-5554",
            "emu",
            "geo",
            "fix",
            "-122.4194",
            "37.7749"
        ]
    );
    assert_eq!(
        runs[4].args,
        vec!["-s", "emulator-5554", "emu", "network", "speed", "lte"]
    );
    assert_eq!(
        runs[5].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "pm",
            "grant",
            "com.demo.app",
            "android.permission.CAMERA"
        ]
    );

    // 2. LogsErrors when app already crashed (pidof returns empty) extracts FATAL + ANR for package.
    runner.push_ok(b"\n"); // pidof empty (app crashed)
    runner.push_ok(
        b"--------- beginning of crash\n\
          05-12 10:15:01.100  4321  4321 E AndroidRuntime: FATAL EXCEPTION: main\n\
          05-12 10:15:01.101  4321  4321 E AndroidRuntime: Process: com.demo.app, PID: 4321\n\
          05-12 10:15:01.102  4321  4321 E AndroidRuntime: java.lang.NullPointerException: boom\n\
          05-12 10:15:01.103  4321  4321 E AndroidRuntime: \tat com.demo.app.Main.run(Main.kt:12)\n\
          05-12 10:15:02.000  9999  9999 E OtherApp: unrelated error\n\
          05-12 10:15:03.000  1000  1001 E ActivityManager: ANR in com.demo.app (com.demo.app/.Main)\n",
    );
    let logs = adapter
        .exec(
            &handle,
            DeviceOp::LogsErrors {
                since_ms: Some(1_700_000_000_500),
                package: Some("com.demo.app".to_owned()),
            },
        )
        .await
        .expect("LogsErrors failed");
    match logs {
        DeviceOpResult::Logs { entries } => {
            assert!(entries.iter().any(|e| e.contains("Process: com.demo.app")));
            assert!(entries.iter().any(|e| e.contains("NullPointerException")));
            assert!(entries.iter().any(|e| e.contains("ANR in com.demo.app")));
            assert!(
                !entries.iter().any(|e| e.contains("OtherApp")),
                "unrelated package errors must be filtered out: {entries:?}"
            );
        }
        other => panic!("expected Logs, got {other:?}"),
    }

    // 3. Screenshot base64 & UiTree footer stripping.
    runner.push_ok(b"\x89PNG\r\n\x1a\nfake");
    let shot = adapter
        .exec(&handle, DeviceOp::Screenshot)
        .await
        .expect("Screenshot failed");
    assert!(matches!(
        shot,
        DeviceOpResult::Screenshot { ref mime_type, ref data_base64 }
        if mime_type == "image/png" && !data_base64.is_empty()
    ));

    runner.push_ok(
        b"<?xml version='1.0' encoding='UTF-8' standalone='yes' ?><hierarchy rotation=\"0\"></hierarchy>UI hierchary dumped to: /dev/tty\n",
    );
    let tree = adapter
        .exec(&handle, DeviceOp::UiTree)
        .await
        .expect("UiTree failed");
    match tree {
        DeviceOpResult::UiTree { xml } => {
            assert!(xml.ends_with("</hierarchy>"), "got {xml}");
            assert!(!xml.contains("dumped to"));
        }
        other => panic!("expected UiTree, got {other:?}"),
    }

    // 4. Snapshot List + Restore SnapshotNotFound + Offline detection.
    runner.push_ok(
        b"List of snapshots present on all disks:\n\
          ID        TAG                 VM SIZE                DATE       VM CLOCK\n\
          --        golden              1.2G                   2026-01-01 00:01:02\n\
          --        logged_in           1.3G                   2026-01-01 00:02:03\n\
          OK\n",
    );
    let list_info = adapter
        .snapshot(&handle, SnapshotOp::List)
        .await
        .expect("snapshot list failed");
    assert_eq!(list_info.snapshots, vec!["golden", "logged_in"]);

    runner.push_ok(b"KO: Snapshot 'nope' does not exist\n");
    let snap_err = adapter
        .snapshot(
            &handle,
            SnapshotOp::Restore {
                name: "nope".to_owned(),
            },
        )
        .await
        .expect_err("missing snapshot must return SnapshotNotFound");
    assert!(matches!(snap_err, PodraError::SnapshotNotFound { name } if name == "nope"));

    runner.push_err(1, b"", b"adb: error: device offline\n");
    let offline_err = adapter
        .exec(&handle, DeviceOp::Screenshot)
        .await
        .expect_err("offline error must be surfaced");
    assert!(matches!(offline_err, PodraError::DeviceOffline { .. }));
}

#[tokio::test]
async fn usb_adapter_discovers_healthy_devices_ignoring_ghost_offline_and_unauthorized() {
    let runner = Arc::new(MockCommandRunner::new());
    let adapter = AndroidUsbAdapter::with_runner(
        AndroidUsbConfig {
            adb_bin: PathBuf::from("/sdk/platform-tools/adb"),
        },
        runner.clone(),
    );

    // Output mirrors real-world `adb devices -l` with emulator, healthy USB, offline ghost, and unauthorized.
    runner.push_ok(
        b"* daemon not running; starting now at tcp:5037\n\
          * daemon started successfully\n\
          List of devices attached\n\
          emulator-5554          device product:sdk_gphone64_arm64 model:sdk_gphone64_arm64 device:emu64a transport_id:1\n\
          R5CT123456A            device usb:1-1 product:cheetah model:Pixel_7_Pro device:cheetah transport_id:2\n\
          R5CT999999GHOST        offline transport_id:3\n\
          UNAUTH0001             unauthorized usb:1-2 transport_id:4\n\
          PIXEL9LIVE             device usb:1-3 product:tokay model:Pixel_9 device:tokay transport_id:5\n",
    );
    runner.push_ok(b"34\n"); // API level for R5CT123456A
    runner.push_ok(b"35\n"); // API level for PIXEL9LIVE

    let devices = adapter.discover().await.expect("discover failed");
    assert_eq!(devices.len(), 2);
    assert_eq!(devices[0].handle.id, DeviceId::new("usb-PIXEL9LIVE"));
    assert_eq!(devices[0].name, "Pixel 9");
    assert_eq!(devices[0].api_level, Some(35));
    assert_eq!(devices[0].handle.kind, DeviceKind::AndroidUsb);

    assert_eq!(devices[1].handle.id, DeviceId::new("usb-R5CT123456A"));
    assert_eq!(devices[1].name, "Pixel 7 Pro");
    assert_eq!(devices[1].api_level, Some(34));

    // Unsupported ops on physical USB devices return typed UnsupportedOnPhysicalDevice.
    let spawn_err = adapter
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidUsb),
            avd_name: None,
            api_level: None,
            snapshot_name: None,
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect_err("spawn_clone must fail on USB");
    assert!(matches!(
        spawn_err,
        PodraError::UnsupportedOnPhysicalDevice { .. }
    ));

    let snap_err = adapter
        .snapshot(&devices[0].handle, SnapshotOp::List)
        .await
        .expect_err("snapshot must fail on USB");
    assert!(matches!(
        snap_err,
        PodraError::UnsupportedOnPhysicalDevice { .. }
    ));

    let gps_err = adapter
        .exec(
            &devices[0].handle,
            DeviceOp::SetEnv {
                dark_mode: None,
                font_scale: None,
                locale: None,
                gps: Some((37.0, -122.0)),
                network: None,
                permissions: Vec::new(),
            },
        )
        .await
        .expect_err("emu geo fix gps must return UnsupportedOnPhysicalDevice on USB");
    assert!(matches!(
        gps_err,
        PodraError::UnsupportedOnPhysicalDevice { .. }
    ));

    // Health recovery transitions transient offline -> Recovered via `adb -s <serial> reconnect`.
    runner.push_err(1, b"", b"error: device offline\n"); // initial get-state
    runner.push_ok(b"reconnecting device\n"); // reconnect
    runner.push_ok(b"device\n"); // post-reconnect get-state
    let health = adapter
        .health_recover(&devices[0].handle)
        .await
        .expect("health_recover failed");
    assert_eq!(health, HealthState::Recovered);
}

#[tokio::test]
async fn emulator_health_recover_detects_dead_pid_as_unhealthy() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let runner = Arc::new(MockCommandRunner::new());
    let adapter = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), runner.clone());

    let spawned = adapter
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            avd_name: None,
            api_level: None,
            snapshot_name: None,
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect("spawn failed");

    // Simulate QEMU crash.
    runner.mark_dead(41_001);
    let state = adapter
        .health_recover(&spawned.handle)
        .await
        .expect("health_recover failed");
    assert!(matches!(state, HealthState::Unhealthy { .. }));
}

#[tokio::test]
async fn composite_backend_routes_emulator_and_usb_cleanly_inside_fleet() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let emu_runner = Arc::new(MockCommandRunner::new());
    let usb_runner = Arc::new(MockCommandRunner::new());

    let emu = Arc::new(AndroidEmulatorAdapter::with_runner(
        test_emulator_config(&dir),
        emu_runner.clone(),
    ));
    let usb = Arc::new(AndroidUsbAdapter::with_runner(
        AndroidUsbConfig {
            adb_bin: PathBuf::from("/sdk/platform-tools/adb"),
        },
        usb_runner.clone(),
    ));

    let composite = Arc::new(
        CompositeDeviceBackend::new()
            .with_backend(DeviceKind::AndroidEmulator, emu)
            .with_backend(DeviceKind::AndroidUsb, usb),
    );

    // Discovery returns 1 physical USB phone (and 0 pre-existing emulators).
    emu_runner.push_ok(b"List of devices attached\n");
    usb_runner.push_ok(
        b"List of devices attached\n\
          USBPHONE1 device model:Pixel_8 transport_id:2\n",
    );
    usb_runner.push_ok(b"34\n");

    let fleet = Fleet::with_memory_probe(
        composite,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    );

    let initial = fleet.list_devices().await.expect("list_devices failed");
    assert_eq!(initial.len(), 1);
    assert_eq!(initial[0].id, DeviceId::new("usb-USBPHONE1"));
    assert_eq!(initial[0].kind, DeviceKind::AndroidUsb);

    // Acquire an ephemeral emulator clone -> routes to AndroidEmulatorAdapter.
    let lease = fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("codex")))
        .await
        .expect("acquire emulator clone failed");
    assert_eq!(lease.kind, DeviceKind::AndroidEmulator);
    assert_eq!(emu_runner.recorded_spawns().len(), 1);

    // Exec on the emulator clone routes to emu_runner.
    emu_runner.push_ok(b"Success\n");
    let exec_res = fleet
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::AppClearData {
                package: "com.example.app".to_owned(),
            },
        )
        .await
        .expect("exec on clone failed");
    assert!(matches!(exec_res, DeviceOpResult::Ok { .. }));

    // Bind USB phone and execute op -> routes to usb_runner; snapshot returns UnsupportedOnPhysicalDevice.
    let usb_lease = fleet
        .bind_agent(
            AgentIdentity::new("claude"),
            &DeviceId::new("usb-USBPHONE1"),
        )
        .await
        .expect("bind USB failed");
    usb_runner.push_ok(b"Success\n");
    let usb_exec = fleet
        .exec(
            Target::Lease(usb_lease.id.clone()),
            DeviceOp::AppClearData {
                package: "com.example.app".to_owned(),
            },
        )
        .await
        .expect("exec on USB failed");
    assert!(matches!(usb_exec, DeviceOpResult::Ok { .. }));

    let usb_snap_err = fleet
        .snapshot(Target::Lease(usb_lease.id), SnapshotOp::List)
        .await
        .expect_err("snapshot on USB must fail");
    assert!(matches!(
        usb_snap_err,
        PodraError::UnsupportedOnPhysicalDevice { .. }
    ));

    // Releasing ephemeral emulator terminates QEMU cleanly.
    fleet.release(&lease.id).await.expect("release failed");
    assert!(!emu_runner.recorded_signals().is_empty());
}

#[tokio::test]
async fn usb_and_emulator_adapters_reject_stale_instance_id_and_quote_shell_args() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let usb_runner = Arc::new(MockCommandRunner::new());
    let usb = AndroidUsbAdapter::with_runner(
        AndroidUsbConfig {
            adb_bin: PathBuf::from("/sdk/platform-tools/adb"),
        },
        usb_runner.clone(),
    );

    // First discovery binds transport_id:1.
    usb_runner.push_ok(b"List of devices attached\nSER123\tdevice model:Pixel_9 transport_id:1\n");
    usb_runner.push_ok(b"35\n");
    let first = usb.discover().await.expect("first discover");
    assert_eq!(first.len(), 1);
    let stale_handle = first[0].handle.clone();
    assert_eq!(stale_handle.instance_id.as_str(), "usb-tid-1");

    // Deep-link URI with `&` and shell metacharacters must be single-quoted for `adb shell`.
    usb_runner.push_ok(b"Starting: Intent { dat=podra://open?a=1&b=2 }\n");
    usb.exec(
        &stale_handle,
        DeviceOp::OpenDeepLink {
            uri: "podra://open?a=1&b=$(id)".to_owned(),
        },
    )
    .await
    .expect("quoted deep link succeeds");
    let last_run = usb_runner.recorded_runs().pop().expect("recorded run");
    assert_eq!(
        last_run.args.last().map(String::as_str),
        Some("'podra://open?a=1&b=$(id)'")
    );

    // Reconnect under new transport_id:2 invalidates `stale_handle`.
    usb_runner.push_ok(b"List of devices attached\nSER123\tdevice model:Pixel_9 transport_id:2\n");
    usb_runner.push_ok(b"35\n");
    let second = usb.discover().await.expect("second discover");
    assert_eq!(second[0].handle.instance_id.as_str(), "usb-tid-2");

    let err = usb
        .exec(
            &stale_handle,
            DeviceOp::AppClearData {
                package: "com.example.app".to_owned(),
            },
        )
        .await
        .expect_err("stale USB instance_id must fail with DeviceNotFound");
    assert_eq!(
        err,
        PodraError::DeviceNotFound {
            device_id: stale_handle.id.clone(),
        }
    );

    // Emulator adapter also rejects stale handles after respawn on the same port.
    let emu_runner = Arc::new(MockCommandRunner::new());
    let emu = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), emu_runner.clone());
    let first_emu = emu
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            avd_name: None,
            api_level: Some(35),
            snapshot_name: None,
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect("first spawn");

    let second_emu = emu
        .spawn_clone(CloneSpec {
            kind: Some(DeviceKind::AndroidEmulator),
            avd_name: None,
            api_level: Some(35),
            snapshot_name: None,
            console_port: 5554,
            grpc_port: 8554,
        })
        .await
        .expect("second spawn");
    assert_ne!(first_emu.handle.instance_id, second_emu.handle.instance_id);

    let emu_err = emu
        .exec(
            &first_emu.handle,
            DeviceOp::AppClearData {
                package: "com.example.app".to_owned(),
            },
        )
        .await
        .expect_err("stale emulator instance_id must fail with DeviceNotFound");
    assert_eq!(
        emu_err,
        PodraError::DeviceNotFound {
            device_id: first_emu.handle.id.clone(),
        }
    );
}

#[tokio::test]
async fn discover_returns_empty_when_adb_binary_is_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let emu_runner = Arc::new(MockCommandRunner::new());
    emu_runner.push_not_found();
    let emu = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), emu_runner);
    assert!(
        emu.discover()
            .await
            .expect("missing adb must return empty emulator list")
            .is_empty()
    );

    let usb_runner = Arc::new(MockCommandRunner::new());
    usb_runner.push_not_found();
    let usb = AndroidUsbAdapter::with_runner(
        AndroidUsbConfig {
            adb_bin: PathBuf::from("/nonexistent/sdk/platform-tools/adb"),
        },
        usb_runner,
    );
    assert!(
        usb.discover()
            .await
            .expect("missing adb must return empty USB list")
            .is_empty()
    );
}

#[tokio::test]
async fn adb_input_ops_validate_and_escape_arguments() {
    let dir = tempfile::tempdir().expect("tempdir");
    let runner = Arc::new(MockCommandRunner::new());
    runner.push_ok(""); // tap
    runner.push_ok(""); // swipe
    runner.push_ok(""); // input_text
    runner.push_ok(""); // press_key

    let adapter = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), runner.clone());
    let handle = DeviceHandle {
        id: DeviceId::new("emu-5554"),
        instance_id: crate::backend::DeviceInstanceId::new("emu-inst-1"),
        kind: DeviceKind::AndroidEmulator,
        serial: "emulator-5554".to_owned(),
        console_port: Some(5554),
        grpc_port: Some(8554),
    };

    adapter
        .exec(&handle, DeviceOp::Tap { x: 540, y: 1200 })
        .await
        .expect("tap");
    adapter
        .exec(
            &handle,
            DeviceOp::Swipe {
                x1: 540,
                y1: 1800,
                x2: 540,
                y2: 400,
                duration_ms: Some(250),
            },
        )
        .await
        .expect("swipe");
    adapter
        .exec(
            &handle,
            DeviceOp::InputText {
                text: "hello world;rm".to_owned(),
            },
        )
        .await
        .expect("input_text");
    adapter
        .exec(
            &handle,
            DeviceOp::PressKey {
                keycode: "KEYCODE_HOME".to_owned(),
            },
        )
        .await
        .expect("press_key");

    let runs = runner.recorded_runs();
    assert_eq!(runs.len(), 4);
    assert_eq!(
        runs[0].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "input",
            "tap",
            "540",
            "1200"
        ]
    );
    assert_eq!(
        runs[1].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "input",
            "swipe",
            "540",
            "1800",
            "540",
            "400",
            "250"
        ]
    );
    assert_eq!(
        runs[2].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "input",
            "text",
            "'hello%sworld;rm'"
        ]
    );
    assert_eq!(
        runs[3].args,
        vec![
            "-s",
            "emulator-5554",
            "shell",
            "input",
            "keyevent",
            "KEYCODE_HOME"
        ]
    );

    // Reject zero-duration or >30s swipes and shell-injected keycodes before spawning adb.
    assert!(matches!(
        adapter
            .exec(
                &handle,
                DeviceOp::Swipe {
                    x1: 10,
                    y1: 20,
                    x2: 30,
                    y2: 40,
                    duration_ms: Some(0),
                },
            )
            .await
            .expect_err("zero swipe duration"),
        PodraError::InvalidInput { .. }
    ));
    assert!(matches!(
        adapter
            .exec(
                &handle,
                DeviceOp::Swipe {
                    x1: 10,
                    y1: 20,
                    x2: 30,
                    y2: 40,
                    duration_ms: Some(30_001),
                },
            )
            .await
            .expect_err("over-limit swipe duration"),
        PodraError::InvalidInput { .. }
    ));
    assert!(matches!(
        adapter
            .exec(
                &handle,
                DeviceOp::PressKey {
                    keycode: "KEYCODE_HOME; rm -rf /".to_owned(),
                },
            )
            .await
            .expect_err("injected keycode"),
        PodraError::InvalidInput { .. }
    ));

    // Literal `%s` sequences must be split between `%` and `s` so Android does not turn them into spaces.
    runner.push_ok("");
    runner.push_ok("");
    adapter
        .exec(
            &handle,
            DeviceOp::InputText {
                text: "a%sb".to_owned(),
            },
        )
        .await
        .expect("input_text with literal %s");
    let runs = runner.recorded_runs();
    assert_eq!(runs.len(), 6);
    assert_eq!(
        runs[4].args,
        vec!["-s", "emulator-5554", "shell", "input", "text", "'a%'"]
    );
    assert_eq!(
        runs[5].args,
        vec!["-s", "emulator-5554", "shell", "input", "text", "sb"]
    );
}

#[tokio::test]
async fn transient_missing_adb_preserves_discovered_instances_and_rejects_stale_handles() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. USB adapter discovers device A, replaces with B (new transport_id), then ADB disappears.
    let usb_runner = Arc::new(MockCommandRunner::new());
    usb_runner.push_ok("List of devices attached\nUSB001 device model:Pixel_8 transport_id:1\n");
    usb_runner.push_ok("34\n");
    usb_runner.push_ok("List of devices attached\nUSB001 device model:Pixel_8 transport_id:2\n");
    usb_runner.push_ok("34\n");
    usb_runner.push_not_found();

    let usb = AndroidUsbAdapter::with_runner(
        AndroidUsbConfig {
            adb_bin: PathBuf::from("/nonexistent/sdk/platform-tools/adb"),
        },
        usb_runner,
    );
    let first = usb.discover().await.expect("first usb discover");
    assert_eq!(first.len(), 1);
    let stale_handle = first[0].handle.clone();

    let second = usb.discover().await.expect("second usb discover");
    assert_eq!(second.len(), 1);
    assert_ne!(stale_handle.instance_id, second[0].handle.instance_id);

    // Missing ADB after prior discovery must error (so Fleet doesn't detach live devices)
    // AND keep the recorded instance ID so stale_handle is still rejected.
    assert!(usb.discover().await.is_err());
    let err = usb
        .exec(&stale_handle, DeviceOp::Screenshot)
        .await
        .expect_err("stale USB handle must remain rejected after missing-ADB tick");
    assert_eq!(
        err,
        PodraError::DeviceNotFound {
            device_id: stale_handle.id.clone(),
        }
    );

    // 2. Same guarantee for AndroidEmulatorAdapter.
    let emu_runner = Arc::new(MockCommandRunner::new());
    emu_runner.push_ok(
        "List of devices attached\nemulator-5554 device model:sdk_gphone transport_id:1\n",
    );
    emu_runner.push_ok(
        "List of devices attached\nemulator-5554 device model:sdk_gphone transport_id:2\n",
    );
    emu_runner.push_not_found();

    let emu = AndroidEmulatorAdapter::with_runner(test_emulator_config(&dir), emu_runner);
    let first_emu = emu.discover().await.expect("first emu discover");
    let stale_emu_handle = first_emu[0].handle.clone();
    let _second_emu = emu.discover().await.expect("second emu discover");
    assert!(emu.discover().await.is_err());
    let emu_err = emu
        .exec(&stale_emu_handle, DeviceOp::Screenshot)
        .await
        .expect_err("stale emulator handle must remain rejected after missing-ADB tick");
    assert_eq!(
        emu_err,
        PodraError::DeviceNotFound {
            device_id: stale_emu_handle.id.clone(),
        }
    );
}

#[tokio::test]
async fn device_poller_exits_promptly_on_shutdown_during_stalled_discovery() {
    struct HangingDiscoverBackend;

    #[async_trait]
    impl DeviceBackend for HangingDiscoverBackend {
        async fn discover(&self) -> Result<Vec<crate::backend::DiscoveredDevice>, PodraError> {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(Vec::new())
        }
        async fn spawn_clone(
            &self,
            _spec: CloneSpec,
        ) -> Result<crate::backend::SpawnedDevice, PodraError> {
            unreachable!()
        }
        async fn terminate(&self, _handle: &DeviceHandle) -> Result<(), PodraError> {
            unreachable!()
        }
        async fn snapshot(
            &self,
            _handle: &DeviceHandle,
            _op: SnapshotOp,
        ) -> Result<crate::types::SnapshotInfo, PodraError> {
            unreachable!()
        }
        async fn exec(
            &self,
            _handle: &DeviceHandle,
            _op: DeviceOp,
        ) -> Result<DeviceOpResult, PodraError> {
            unreachable!()
        }
        async fn health_recover(&self, _handle: &DeviceHandle) -> Result<HealthState, PodraError> {
            unreachable!()
        }
    }

    let fleet = Arc::new(Fleet::with_memory_probe(
        Arc::new(HangingDiscoverBackend),
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let poller = fleet.spawn_device_poller(Duration::from_millis(20), shutdown_rx);

    // Wait until the poller enters the 60s stalled `discover()` call, then signal shutdown.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let _ = shutdown_tx.send(true);

    tokio::time::timeout(Duration::from_millis(500), poller)
        .await
        .expect("device poller must abort stalled discovery promptly on shutdown")
        .expect("poller join");
}
