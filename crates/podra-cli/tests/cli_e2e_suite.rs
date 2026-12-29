use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    DaemonServer, DeviceSnapshot, DeviceState, DiagnosticReport, Fleet, FleetConfig, Lease,
    TakeoverTicket,
};

const GIB: u64 = 1024 * 1024 * 1024;

async fn run_podra(socket_path: &Path, args: &[&str]) -> std::process::Output {
    let socket = socket_path.to_path_buf();
    let owned_args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_podra"))
            .arg("--json")
            .arg("--socket")
            .arg(socket)
            .args(owned_args)
            .output()
            .expect("failed to execute podra binary")
    })
    .await
    .expect("join podra subprocess")
}

#[tokio::test]
async fn cli_end_to_end_doctor_ps_clone_takeover_resume_and_stop() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let socket_path = dir.path().join("cli-test.sock");

    let backend = Arc::new(FakeDeviceBackend::new());
    backend.add_usb_device("usb-pixel-8", "Pixel 8", "USB1234", Some(34));
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));
    let daemon = DaemonServer::bind(socket_path.clone(), fleet)
        .expect("bind test daemon")
        .spawn();

    // 1. `podra --json --socket <sock> doctor` reports daemon_running = true.
    let doctor_out = run_podra(&socket_path, &["doctor"]).await;
    assert!(
        doctor_out.status.success(),
        "doctor stderr: {}",
        String::from_utf8_lossy(&doctor_out.stderr)
    );
    let report: DiagnosticReport =
        serde_json::from_slice(&doctor_out.stdout).expect("parse doctor json");
    assert!(report.daemon_running);
    assert_eq!(report.daemon_socket_path, socket_path);

    // 2. `podra --json ps` lists the pre-existing USB device as idle.
    let ps_out = run_podra(&socket_path, &["ps"]).await;
    assert!(
        ps_out.status.success(),
        "ps stderr: {}",
        String::from_utf8_lossy(&ps_out.stderr)
    );
    let initial_devices: Vec<DeviceSnapshot> =
        serde_json::from_slice(&ps_out.stdout).expect("parse ps json");
    assert_eq!(initial_devices.len(), 1);
    assert_eq!(initial_devices[0].id.as_str(), "usb-pixel-8");
    assert!(matches!(initial_devices[0].state, DeviceState::Idle));

    // 3. `podra --json clone --avd Pixel_Test --snapshot golden --count 2 --ttl 600 --agent claude`
    let clone_out = run_podra(
        &socket_path,
        &[
            "clone",
            "--avd",
            "Pixel_Test",
            "--snapshot",
            "golden",
            "--count",
            "2",
            "--ttl",
            "600",
            "--agent",
            "claude",
        ],
    )
    .await;
    assert!(
        clone_out.status.success(),
        "clone stderr: {}",
        String::from_utf8_lossy(&clone_out.stderr)
    );
    let leases: Vec<Lease> = serde_json::from_slice(&clone_out.stdout).expect("parse clone json");
    assert_eq!(leases.len(), 2);
    assert_eq!(leases[0].agent.name, "claude");
    assert_ne!(leases[0].device_id, leases[1].device_id);

    // 4. `podra --json ps` now shows 3 devices (1 idle USB + 2 agent_bound clones).
    let ps_after_clone = run_podra(&socket_path, &["ps"]).await;
    assert!(ps_after_clone.status.success());
    let devices_after_clone: Vec<DeviceSnapshot> =
        serde_json::from_slice(&ps_after_clone.stdout).expect("parse ps json");
    assert_eq!(devices_after_clone.len(), 3);

    // 5. `podra --json takeover <device-id>` pauses the first clone for human control.
    let target_dev = leases[0].device_id.as_str();
    let takeover_out = run_podra(&socket_path, &["takeover", target_dev]).await;
    assert!(
        takeover_out.status.success(),
        "takeover stderr: {}",
        String::from_utf8_lossy(&takeover_out.stderr)
    );
    let ticket: TakeoverTicket =
        serde_json::from_slice(&takeover_out.stdout).expect("parse takeover json");
    assert_eq!(ticket.device_id, leases[0].device_id);
    assert_eq!(ticket.paused_lease_id, leases[0].id);

    // Verify `ps` reflects `HumanTakeover`.
    let ps_takeover = run_podra(&socket_path, &["ps"]).await;
    let devs_takeover: Vec<DeviceSnapshot> =
        serde_json::from_slice(&ps_takeover.stdout).expect("parse ps json");
    let paused_dev = devs_takeover
        .iter()
        .find(|d| d.id == leases[0].device_id)
        .expect("paused device missing");
    assert!(matches!(
        paused_dev.state,
        DeviceState::HumanTakeover { .. }
    ));

    // 6. `podra --json resume <device-id>` hands device back to agent.
    let resume_out = run_podra(&socket_path, &["resume", target_dev]).await;
    assert!(
        resume_out.status.success(),
        "resume stderr: {}",
        String::from_utf8_lossy(&resume_out.stderr)
    );
    let resume_json: serde_json::Value =
        serde_json::from_slice(&resume_out.stdout).expect("parse resume json");
    assert_eq!(resume_json["resumed"], target_dev);

    // 7. `podra --json stop <lease-id>` releases both clones and removes them from `ps`.
    for lease in &leases {
        let stop_out = run_podra(&socket_path, &["stop", lease.id.as_str()]).await;
        assert!(
            stop_out.status.success(),
            "stop stderr: {}",
            String::from_utf8_lossy(&stop_out.stderr)
        );
        let stop_json: serde_json::Value =
            serde_json::from_slice(&stop_out.stdout).expect("parse stop json");
        assert_eq!(stop_json["released"], lease.id.as_str());
    }

    let ps_final = run_podra(&socket_path, &["ps"]).await;
    assert!(ps_final.status.success());
    let final_devices: Vec<DeviceSnapshot> =
        serde_json::from_slice(&ps_final.stdout).expect("parse final ps json");
    assert_eq!(final_devices.len(), 1);
    assert_eq!(final_devices[0].id.as_str(), "usb-pixel-8");

    // 8. Error path: stopping a nonexistent lease returns structured JSON error + non-zero exit.
    let bad_stop = run_podra(&socket_path, &["stop", "nonexistent-lease"]).await;
    assert!(!bad_stop.status.success());
    let err_json: serde_json::Value =
        serde_json::from_slice(&bad_stop.stderr).expect("parse error stderr json");
    assert_eq!(err_json["error"]["code"], "invalid_lease");

    // 9. Validation: `--count 0` rejected cleanly by CLI argument parser.
    let zero_clone = run_podra(&socket_path, &["clone", "--count", "0"]).await;
    assert!(!zero_clone.status.success());

    // 10. Human-readable (non-JSON) output succeeds for doctor and ps.
    let human_ps_socket = socket_path.clone();
    let human_ps = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_podra"))
            .arg("--socket")
            .arg(&human_ps_socket)
            .arg("ps")
            .output()
            .expect("run human ps")
    })
    .await
    .expect("join human ps");
    assert!(human_ps.status.success());
    assert!(String::from_utf8_lossy(&human_ps.stdout).contains("usb-pixel-8"));

    daemon.shutdown().await.expect("shutdown test daemon");
}

#[tokio::test]
async fn cli_daemon_command_binds_socket_serves_and_shuts_down_on_sigterm() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let socket_path = dir.path().join("real-daemon.sock");

    let mut child = Command::new(env!("CARGO_BIN_EXE_podra"))
        .arg("--socket")
        .arg(&socket_path)
        .arg("daemon")
        .spawn()
        .expect("failed to spawn podra daemon");

    // Wait for daemon socket to become connectable.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if tokio::net::UnixStream::connect(&socket_path).await.is_ok() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for `podra daemon` to bind {}",
            socket_path.display()
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    // `podra --json doctor` detects the live daemon.
    let doctor_out = run_podra(&socket_path, &["doctor"]).await;
    assert!(doctor_out.status.success());
    let report: DiagnosticReport =
        serde_json::from_slice(&doctor_out.stdout).expect("parse doctor json");
    assert!(report.daemon_running);

    // Send SIGTERM and verify clean exit + socket cleanup.
    #[cfg(unix)]
    {
        let pid = child.id() as i32;
        // SAFETY: sending SIGTERM to our own spawned child process.
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
    }

    let status = tokio::task::spawn_blocking(move || child.wait())
        .await
        .expect("join wait")
        .expect("wait on daemon child");
    assert!(
        status.success(),
        "daemon should exit cleanly on SIGTERM, got {status}"
    );
    assert!(
        !socket_path.exists(),
        "daemon must remove its Unix socket on graceful SIGTERM shutdown"
    );
}
