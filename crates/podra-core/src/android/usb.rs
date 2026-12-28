use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::android::adb::{
    AdbDeviceState, exec_adb_op, parse_adb_devices_l, recover_adb_device, resolve_adb_binary,
    run_adb, run_adb_discover,
};
use crate::android::runner::{CommandRunner, SystemCommandRunner};
use crate::backend::{
    CloneSpec, DeviceBackend, DeviceHandle, DeviceInstanceId, DiscoveredDevice, HealthState,
    SpawnedDevice,
};
use crate::config::default_podra_dir;
use crate::error::PodraError;
use crate::types::{DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp};

/// Configuration for [`AndroidUsbAdapter`].
#[derive(Debug, Clone)]
pub struct AndroidUsbConfig {
    pub adb_bin: PathBuf,
}

impl Default for AndroidUsbConfig {
    fn default() -> Self {
        let adb_bin = default_podra_dir()
            .join("sdk")
            .join("platform-tools")
            .join("adb");
        Self { adb_bin }
    }
}

/// Seam 2 adapter for physical USB/Wi-Fi Android devices via ADB.
///
/// Explicitly skips `emulator-*` serials and ignores ghost/`offline`/`unauthorized` rows
/// during discovery so a single flaky cable never wipes healthy devices from the fleet.
pub struct AndroidUsbAdapter {
    config: AndroidUsbConfig,
    runner: Arc<dyn CommandRunner>,
    instances: Mutex<HashMap<DeviceId, DeviceInstanceId>>,
}

impl AndroidUsbAdapter {
    #[must_use]
    pub fn new(config: AndroidUsbConfig) -> Self {
        Self {
            config,
            runner: Arc::new(SystemCommandRunner::new()),
            instances: Mutex::new(HashMap::new()),
        }
    }

    #[cfg(test)]
    pub(super) fn with_runner(config: AndroidUsbConfig, runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            config,
            runner,
            instances: Mutex::new(HashMap::new()),
        }
    }

    fn verify_instance(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        let instances = crate::lock_unpoisoned(&self.instances);
        if let Some(live_id) = instances.get(&handle.id)
            && live_id != &handle.instance_id
        {
            return Err(PodraError::DeviceNotFound {
                device_id: handle.id.clone(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl DeviceBackend for AndroidUsbAdapter {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError> {
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        let Some(out) = run_adb_discover(self.runner.as_ref(), &adb_bin).await? else {
            // Preserve recorded instance IDs and fail discovery if we previously observed live
            // USB devices so a transient missing-ADB tick never detaches active devices or drops
            // stale-handle protection. On clean first run (no previously discovered USB devices),
            // return empty so `list_devices()` / `podra ps` succeeds before SDK install.
            if !crate::lock_unpoisoned(&self.instances).is_empty() {
                return Err(PodraError::Backend {
                    message: format!(
                        "adb binary `{}` temporarily unavailable; preserving previously discovered USB devices",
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

        let mut discovered = Vec::new();
        for entry in parse_adb_devices_l(&out.stdout_str()) {
            if entry.serial.starts_with("emulator-") {
                continue;
            }
            if entry.state != AdbDeviceState::Device {
                tracing::debug!(
                    serial = %entry.serial,
                    state = ?entry.state,
                    "ignoring non-ready physical ADB device entry"
                );
                continue;
            }

            let api_level = match run_adb(
                self.runner.as_ref(),
                &adb_bin,
                Some(&entry.serial),
                &["shell", "getprop", "ro.build.version.sdk"],
            )
            .await
            {
                Ok(prop) if prop.success() => prop.stdout_str().trim().parse::<u32>().ok(),
                _ => None,
            };

            let name = entry
                .model
                .map(|m| m.replace('_', " "))
                .or(entry.device)
                .unwrap_or_else(|| entry.serial.clone());

            let id = DeviceId::new(format!("usb-{}", entry.serial));
            let instance_id = DeviceInstanceId::new(match entry.transport_id {
                Some(ref tid) => format!("usb-tid-{tid}"),
                None => format!("usb-serial-{}", entry.serial),
            });

            discovered.push(DiscoveredDevice {
                handle: DeviceHandle {
                    id,
                    instance_id,
                    kind: DeviceKind::AndroidUsb,
                    serial: entry.serial,
                    console_port: None,
                    grpc_port: None,
                },
                name,
                api_level,
                snapshots: Vec::new(),
            });
        }

        discovered.sort_by(|a, b| a.handle.id.cmp(&b.handle.id));
        {
            let mut instances = crate::lock_unpoisoned(&self.instances);
            instances.clear();
            for dev in &discovered {
                instances.insert(dev.handle.id.clone(), dev.handle.instance_id.clone());
            }
        }
        Ok(discovered)
    }

    async fn spawn_clone(&self, _spec: CloneSpec) -> Result<SpawnedDevice, PodraError> {
        Err(PodraError::UnsupportedOnPhysicalDevice {
            operation: "spawn_clone".to_owned(),
        })
    }

    async fn terminate(&self, _handle: &DeviceHandle) -> Result<(), PodraError> {
        Err(PodraError::UnsupportedOnPhysicalDevice {
            operation: "terminate".to_owned(),
        })
    }

    async fn snapshot(
        &self,
        _handle: &DeviceHandle,
        op: SnapshotOp,
    ) -> Result<SnapshotInfo, PodraError> {
        Err(PodraError::UnsupportedOnPhysicalDevice {
            operation: op.op_name().to_owned(),
        })
    }

    async fn exec(
        &self,
        handle: &DeviceHandle,
        op: DeviceOp,
    ) -> Result<DeviceOpResult, PodraError> {
        self.verify_instance(handle)?;
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        exec_adb_op(self.runner.as_ref(), &adb_bin, handle, op, false).await
    }

    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError> {
        self.verify_instance(handle)?;
        let adb_bin = resolve_adb_binary(&self.config.adb_bin);
        recover_adb_device(self.runner.as_ref(), &adb_bin, &handle.serial).await
    }
}
