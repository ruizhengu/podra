use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::android::adb::{
    AdbDeviceState, classify_adb_error, exec_adb_op, parse_adb_devices_l, parse_snapshot_list,
    recover_adb_device, resolve_adb_binary, resolve_emulator_binary, resolve_sdk_root, run_adb,
    run_adb_discover,
};
use crate::android::runner::{CommandRunner, CommandSpec, SystemCommandRunner};
use crate::backend::{
    CloneSpec, DeviceBackend, DeviceHandle, DeviceInstanceId, DiscoveredDevice, HealthState,
    SpawnedDevice,
};
use crate::config::default_podra_dir;
use crate::error::PodraError;
use crate::types::{
    DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp, now_epoch_ms,
};
use uuid::Uuid;

const DEFAULT_AVD_NAME: &str = "Podra_Pixel_9_API_35";
const TERMINATE_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Configuration for [`AndroidEmulatorAdapter`].
#[derive(Debug, Clone)]
pub struct AndroidEmulatorConfig {
    pub emulator_bin: PathBuf,
    pub adb_bin: PathBuf,
    pub sdk_root: Option<PathBuf>,
    pub avd_home: PathBuf,
    pub runtime_dir: PathBuf,
    pub default_avd_name: String,
    pub terminate_grace_period: Duration,
    pub jwks_discovery_dirs: Vec<PathBuf>,
}

impl Default for AndroidEmulatorConfig {
    fn default() -> Self {
        let podra_dir = default_podra_dir();
        let sdk_root = podra_dir.join("sdk");
        Self {
            emulator_bin: sdk_root.join("emulator").join("emulator"),
            adb_bin: sdk_root.join("platform-tools").join("adb"),
            sdk_root: Some(sdk_root),
            avd_home: podra_dir.join("avd"),
            runtime_dir: podra_dir.join("runtime"),
            default_avd_name: DEFAULT_AVD_NAME.to_owned(),
            terminate_grace_period: Duration::from_secs(3),
            jwks_discovery_dirs: default_jwks_discovery_dirs(),
        }
    }
}

/// Per-PID gRPC/JWT authentication metadata discovered from Android Emulator's `pid_<pid>.ini`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmulatorGrpcAuth {
    pub pid: u32,
    pub grpc_port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwks_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwk_active_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowlist_path: Option<PathBuf>,
}

/// Result of running [`AndroidEmulatorAdapter::sweep_orphans`] on daemon startup.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SweepReport {
    pub terminated_pids: Vec<u32>,
    pub removed_locks: Vec<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CloneLockRecord {
    device_id: DeviceId,
    pid: u32,
    serial: String,
    console_port: u16,
    grpc_port: u16,
    avd_name: String,
    created_at_ms: u64,
}

#[derive(Debug, Clone)]
struct TrackedClone {
    pid: u32,
    instance_id: DeviceInstanceId,
    lock_path: PathBuf,
}

/// Seam 2 adapter managing ephemeral Android Emulator QCOW2 clones (`-read-only -no-window
/// -no-snapshot-save -grpc-use-jwt`), snapshots, ADB ops, per-PID JWKS discovery, and orphan sweeping.
pub struct AndroidEmulatorAdapter {
    config: AndroidEmulatorConfig,
    runner: Arc<dyn CommandRunner>,
    tracked: Mutex<HashMap<DeviceId, TrackedClone>>,
    discovered_instances: Mutex<HashMap<DeviceId, DeviceInstanceId>>,
}

impl AndroidEmulatorAdapter {
    #[must_use]
    pub fn new(config: AndroidEmulatorConfig) -> Self {
        Self {
            config,
            runner: Arc::new(SystemCommandRunner::new()),
            tracked: Mutex::new(HashMap::new()),
            discovered_instances: Mutex::new(HashMap::new()),
        }
    }

    #[cfg(test)]
    pub(super) fn with_runner(
        config: AndroidEmulatorConfig,
        runner: Arc<dyn CommandRunner>,
    ) -> Self {
        Self {
            config,
            runner,
            tracked: Mutex::new(HashMap::new()),
            discovered_instances: Mutex::new(HashMap::new()),
        }
    }

    fn verify_instance(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        if let Some(tracked) = crate::lock_unpoisoned(&self.tracked).get(&handle.id) {
            if tracked.instance_id != handle.instance_id {
                return Err(PodraError::DeviceNotFound {
                    device_id: handle.id.clone(),
                });
            }
            return Ok(());
        }
        if let Some(live_id) = crate::lock_unpoisoned(&self.discovered_instances).get(&handle.id)
            && live_id != &handle.instance_id
        {
            return Err(PodraError::DeviceNotFound {
                device_id: handle.id.clone(),
            });
        }
        Ok(())
    }

    /// Discovers per-PID emulator gRPC/JWKS authentication metadata (`pid_<pid>.ini`)
    /// for a tracked emulator clone.
    #[must_use]
    pub fn discover_jwks(&self, device_id: &DeviceId) -> Option<EmulatorGrpcAuth> {
        let pid = crate::lock_unpoisoned(&self.tracked)
            .get(device_id)
            .map(|t| t.pid)?;
        discover_emulator_jwks(pid, &self.config.jwks_discovery_dirs)
    }

    /// Startup sweeper: removes stale `podra-emu-*.lock` files and terminates orphaned
    /// Podra-tagged emulator processes left behind by a previous crashed daemon.
    pub async fn sweep_orphans(&self) -> Result<SweepReport, PodraError> {
        let mut report = SweepReport::default();
        if !self.config.runtime_dir.is_dir() {
            return Ok(report);
        }

        let live_tracked_pids: Vec<u32> = crate::lock_unpoisoned(&self.tracked)
            .values()
            .map(|t| t.pid)
            .collect();

        let entries =
            fs::read_dir(&self.config.runtime_dir).map_err(|err| PodraError::Backend {
                message: format!(
                    "failed to scan runtime dir {}: {err}",
                    self.config.runtime_dir.display()
                ),
            })?;

        let mut lock_files: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|name| name.starts_with("podra-emu-") && name.ends_with(".lock"))
            })
            .collect();
        lock_files.sort();

        for lock_path in lock_files {
            let Ok(raw) = fs::read_to_string(&lock_path) else {
                if fs::remove_file(&lock_path).is_ok() {
                    report.removed_locks.push(lock_path);
                }
                continue;
            };

            let Ok(record) = serde_json::from_str::<CloneLockRecord>(&raw) else {
                // Corrupt lock file: remove safely.
                if fs::remove_file(&lock_path).is_ok() {
                    report.removed_locks.push(lock_path);
                }
                continue;
            };

            if live_tracked_pids.contains(&record.pid) {
                continue;
            }

            if self.runner.is_emulator_process(record.pid) {
                self.terminate_pid(record.pid).await?;
                report.terminated_pids.push(record.pid);
            }

            if fs::remove_file(&lock_path).is_ok() {
                report.removed_locks.push(lock_path);
            }
        }

        Ok(report)
    }

    async fn terminate_pid(&self, pid: u32) -> Result<(), PodraError> {
        if !self.runner.is_process_alive(pid) {
            return Ok(());
        }

        self.runner.signal_process(pid, false)?;
        let deadline = Instant::now() + self.config.terminate_grace_period;
        while Instant::now() < deadline {
            if !self.runner.is_process_alive(pid) {
                return Ok(());
            }
            tokio::time::sleep(TERMINATE_POLL_INTERVAL).await;
        }

        if self.runner.is_process_alive(pid) {
            self.runner.signal_process(pid, true)?;
        }
        Ok(())
    }

    fn lock_path_for_port(&self, console_port: u16) -> PathBuf {
        self.config
            .runtime_dir
            .join(format!("podra-emu-{console_port}.lock"))
    }
}

#[async_trait]
impl DeviceBackend for AndroidEmulatorAdapter {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError> {
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        let Some(out) = run_adb_discover(self.runner.as_ref(), &adb_bin).await? else {
            // Preserve recorded instance IDs and fail discovery if we previously observed live
            // emulators so a transient missing-ADB tick never detaches active devices or drops
            // stale-handle protection. On clean first run (no previously discovered emulators),
            // return empty so `list_devices()` / `podra ps` succeeds before SDK install.
            if !crate::lock_unpoisoned(&self.discovered_instances).is_empty() {
                return Err(PodraError::Backend {
                    message: format!(
                        "adb binary `{}` temporarily unavailable; preserving previously discovered emulators",
                        adb_bin.display()
                    ),
                });
            }
            return Ok(Vec::new());
        };
        if !out.success() {
            return Err(PodraError::Backend {
                message: format!("adb devices -l failed: {}", out.stderr_str().trim()),
            });
        }

        let mut devices = Vec::new();
        for entry in parse_adb_devices_l(&out.stdout_str()) {
            if entry.state != AdbDeviceState::Device {
                continue;
            }
            let Some(port_str) = entry.serial.strip_prefix("emulator-") else {
                continue;
            };
            let console_port = port_str.parse::<u16>().ok();
            let id = DeviceId::new(format!(
                "emu-{}",
                console_port.map_or_else(|| entry.serial.clone(), |p| p.to_string())
            ));
            let name = entry
                .model
                .or(entry.device)
                .unwrap_or_else(|| entry.serial.clone());

            let instance_id = crate::lock_unpoisoned(&self.tracked)
                .get(&id)
                .map(|t| t.instance_id.clone())
                .unwrap_or_else(|| {
                    DeviceInstanceId::new(match entry.transport_id {
                        Some(ref tid) => format!("emu-tid-{tid}"),
                        None => format!("emu-serial-{}", entry.serial),
                    })
                });

            devices.push(DiscoveredDevice {
                handle: DeviceHandle {
                    id,
                    instance_id,
                    kind: DeviceKind::AndroidEmulator,
                    serial: entry.serial,
                    console_port,
                    grpc_port: None,
                },
                name,
                api_level: None,
                snapshots: Vec::new(),
            });
        }
        devices.sort_by(|a, b| a.handle.id.cmp(&b.handle.id));
        {
            let mut discovered = crate::lock_unpoisoned(&self.discovered_instances);
            discovered.clear();
            for dev in &devices {
                discovered.insert(dev.handle.id.clone(), dev.handle.instance_id.clone());
            }
        }
        Ok(devices)
    }

    async fn spawn_clone(&self, spec: CloneSpec) -> Result<SpawnedDevice, PodraError> {
        let avd_name = spec
            .avd_name
            .unwrap_or_else(|| self.config.default_avd_name.clone());

        fs::create_dir_all(&self.config.runtime_dir).map_err(|err| PodraError::Backend {
            message: format!(
                "failed to create emulator runtime dir {}: {err}",
                self.config.runtime_dir.display()
            ),
        })?;

        let emulator_bin = resolve_emulator_binary(&self.config.emulator_bin);
        let sdk_root = resolve_sdk_root(self.config.sdk_root.as_deref());

        let mut cmd = CommandSpec::new(&emulator_bin)
            .arg("-avd")
            .arg(&avd_name)
            .arg("-read-only")
            .arg("-no-window")
            .arg("-no-snapshot-save")
            .arg("-no-boot-anim")
            .arg("-port")
            .arg(spec.console_port.to_string())
            .arg("-grpc")
            .arg(spec.grpc_port.to_string())
            .arg("-grpc-use-jwt")
            .env(
                "ANDROID_AVD_HOME",
                self.config.avd_home.to_string_lossy().into_owned(),
            );

        if let Some(ref sdk_root) = sdk_root {
            let sdk_str = sdk_root.to_string_lossy().into_owned();
            cmd = cmd
                .env("ANDROID_SDK_ROOT", sdk_str.clone())
                .env("ANDROID_HOME", sdk_str);
        }

        if let Some(ref snap) = spec.snapshot_name {
            cmd = cmd.arg("-snapshot").arg(snap);
        }

        let pid = self.runner.spawn_background(cmd).await?;

        let device_id = DeviceId::new(format!("emu-{}", spec.console_port));
        let serial = format!("emulator-{}", spec.console_port);
        let lock_path = self.lock_path_for_port(spec.console_port);

        let lock_record = CloneLockRecord {
            device_id: device_id.clone(),
            pid,
            serial: serial.clone(),
            console_port: spec.console_port,
            grpc_port: spec.grpc_port,
            avd_name: avd_name.clone(),
            created_at_ms: now_epoch_ms(),
        };

        let serialized =
            serde_json::to_vec_pretty(&lock_record).map_err(|err| PodraError::Backend {
                message: format!("failed to serialize emulator lock record: {err}"),
            })?;
        if let Err(err) = fs::write(&lock_path, serialized) {
            let _ = self.terminate_pid(pid).await;
            return Err(PodraError::Backend {
                message: format!(
                    "failed to write emulator lock file {}: {err}",
                    lock_path.display()
                ),
            });
        }

        let instance_id = DeviceInstanceId::new(format!("emu-pid-{pid}-{}", Uuid::new_v4()));
        crate::lock_unpoisoned(&self.tracked).insert(
            device_id.clone(),
            TrackedClone {
                pid,
                instance_id: instance_id.clone(),
                lock_path,
            },
        );

        let snapshots = spec.snapshot_name.into_iter().collect();
        Ok(SpawnedDevice {
            handle: DeviceHandle {
                id: device_id,
                instance_id,
                kind: DeviceKind::AndroidEmulator,
                serial,
                console_port: Some(spec.console_port),
                grpc_port: Some(spec.grpc_port),
            },
            name: avd_name,
            api_level: spec.api_level,
            snapshots,
        })
    }

    async fn terminate(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        self.verify_instance(handle)?;
        let tracked = crate::lock_unpoisoned(&self.tracked)
            .get(&handle.id)
            .cloned();

        if let Some(clone) = tracked {
            self.terminate_pid(clone.pid).await?;
            crate::lock_unpoisoned(&self.tracked).remove(&handle.id);
            if let Err(err) = fs::remove_file(&clone.lock_path)
                && err.kind() != std::io::ErrorKind::NotFound
            {
                return Err(PodraError::Backend {
                    message: format!(
                        "failed to remove emulator lock file {}: {err}",
                        clone.lock_path.display()
                    ),
                });
            }
            return Ok(());
        }

        // Check lock file on disk if the emulator was spawned before a restart.
        if let Some(port) = handle.console_port {
            let lock_path = self.lock_path_for_port(port);
            if let Ok(raw) = fs::read_to_string(&lock_path)
                && let Ok(record) = serde_json::from_str::<CloneLockRecord>(&raw)
            {
                self.terminate_pid(record.pid).await?;
                let _ = fs::remove_file(&lock_path);
                return Ok(());
            }
        }

        // Fallback for externally started emulators discovered via ADB.
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        let out = run_adb(
            self.runner.as_ref(),
            &adb_bin,
            Some(&handle.serial),
            &["emu", "kill"],
        )
        .await?;
        if !out.success() {
            let err = classify_adb_error(&handle.id, &out.stdout_str(), &out.stderr_str());
            // If the emulator is already gone/not found, termination succeeded idempotently.
            if !matches!(err, PodraError::DeviceOffline { .. }) {
                return Err(err);
            }
        }
        Ok(())
    }

    async fn snapshot(
        &self,
        handle: &DeviceHandle,
        op: SnapshotOp,
    ) -> Result<SnapshotInfo, PodraError> {
        self.verify_instance(handle)?;
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        match op {
            SnapshotOp::Save { name } => {
                let out = run_adb(
                    self.runner.as_ref(),
                    &adb_bin,
                    Some(&handle.serial),
                    &["emu", "avd", "snapshot", "save", &name],
                )
                .await?;
                let stdout = out.stdout_str();
                let stderr = out.stderr_str();
                if !out.success() || stdout.contains("KO:") {
                    return Err(classify_adb_error(&handle.id, &stdout, &stderr));
                }
                let mut snapshots = self.list_snapshots_best_effort(handle).await;
                if !snapshots.iter().any(|s| s == &name) {
                    snapshots.push(name.clone());
                }
                Ok(SnapshotInfo {
                    device_id: handle.id.clone(),
                    active_snapshot: Some(name),
                    snapshots,
                })
            }
            SnapshotOp::Restore { name } => {
                let out = run_adb(
                    self.runner.as_ref(),
                    &adb_bin,
                    Some(&handle.serial),
                    &["emu", "avd", "snapshot", "load", &name],
                )
                .await?;
                let stdout = out.stdout_str();
                let stderr = out.stderr_str();
                let combined_lower = format!("{stdout}\n{stderr}").to_ascii_lowercase();
                if combined_lower.contains("does not exist")
                    || combined_lower.contains("no such snapshot")
                    || (combined_lower.contains("ko:") && combined_lower.contains("snapshot"))
                {
                    return Err(PodraError::SnapshotNotFound { name });
                }
                if !out.success() || stdout.contains("KO:") {
                    return Err(classify_adb_error(&handle.id, &stdout, &stderr));
                }
                let snapshots = self.list_snapshots_best_effort(handle).await;
                Ok(SnapshotInfo {
                    device_id: handle.id.clone(),
                    active_snapshot: Some(name),
                    snapshots,
                })
            }
            SnapshotOp::List => {
                let out = run_adb(
                    self.runner.as_ref(),
                    &adb_bin,
                    Some(&handle.serial),
                    &["emu", "avd", "snapshot", "list"],
                )
                .await?;
                let stdout = out.stdout_str();
                let stderr = out.stderr_str();
                if !out.success() || stdout.contains("KO:") {
                    return Err(classify_adb_error(&handle.id, &stdout, &stderr));
                }
                Ok(SnapshotInfo {
                    device_id: handle.id.clone(),
                    active_snapshot: None,
                    snapshots: parse_snapshot_list(&stdout),
                })
            }
        }
    }

    async fn exec(
        &self,
        handle: &DeviceHandle,
        op: DeviceOp,
    ) -> Result<DeviceOpResult, PodraError> {
        self.verify_instance(handle)?;
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        exec_adb_op(self.runner.as_ref(), &adb_bin, handle, op, true).await
    }

    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError> {
        self.verify_instance(handle)?;
        let tracked_pid = crate::lock_unpoisoned(&self.tracked)
            .get(&handle.id)
            .map(|t| t.pid);
        if let Some(pid) = tracked_pid
            && !self.runner.is_process_alive(pid)
        {
            return Ok(HealthState::Unhealthy {
                reason: format!("emulator process (PID {pid}) has exited"),
            });
        }
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        recover_adb_device(self.runner.as_ref(), &adb_bin, &handle.serial).await
    }
}

impl AndroidEmulatorAdapter {
    async fn list_snapshots_best_effort(&self, handle: &DeviceHandle) -> Vec<String> {
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        let Ok(out) = run_adb(
            self.runner.as_ref(),
            &adb_bin,
            Some(&handle.serial),
            &["emu", "avd", "snapshot", "list"],
        )
        .await
        else {
            return Vec::new();
        };
        if !out.success() {
            return Vec::new();
        }
        parse_snapshot_list(&out.stdout_str())
    }
}

/// Discovers per-PID emulator gRPC/JWKS metadata by reading `pid_<pid>.ini` from the given
/// Android Emulator discovery directories.
#[must_use]
pub fn discover_emulator_jwks(pid: u32, search_dirs: &[PathBuf]) -> Option<EmulatorGrpcAuth> {
    let filename = format!("pid_{pid}.ini");
    for dir in search_dirs {
        let path = dir.join(&filename);
        if let Ok(contents) = fs::read_to_string(&path)
            && let Some(auth) = parse_pid_ini(pid, &contents)
        {
            return Some(auth);
        }
    }
    None
}

pub(super) fn parse_pid_ini(pid: u32, contents: &str) -> Option<EmulatorGrpcAuth> {
    let mut grpc_port: Option<u16> = None;
    let mut jwks_path: Option<PathBuf> = None;
    let mut jwk_active_path: Option<PathBuf> = None;
    let mut token: Option<String> = None;
    let mut allowlist_path: Option<PathBuf> = None;

    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let val = val.trim();
        if val.is_empty() {
            continue;
        }
        match key {
            "grpc.port" => grpc_port = val.parse::<u16>().ok(),
            "grpc.jwks" => jwks_path = Some(PathBuf::from(val)),
            "grpc.jwk_active" => jwk_active_path = Some(PathBuf::from(val)),
            "grpc.token" => token = Some(val.to_owned()),
            "grpc.allowlist" => allowlist_path = Some(PathBuf::from(val)),
            _ => {}
        }
    }

    let grpc_port = grpc_port?;
    Some(EmulatorGrpcAuth {
        pid,
        grpc_port,
        jwks_path,
        jwk_active_path,
        token,
        allowlist_path,
    })
}

fn default_jwks_discovery_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(home) = dirs::home_dir() {
        // macOS standard Android Emulator running discovery path.
        dirs.push(
            home.join("Library")
                .join("Caches")
                .join("TemporaryItems")
                .join("avd")
                .join("running"),
        );
    }
    if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR")
        && !xdg.is_empty()
    {
        dirs.push(PathBuf::from(xdg).join("avd").join("running"));
    }
    dirs.push(std::env::temp_dir().join("avd").join("running"));
    dirs
}
