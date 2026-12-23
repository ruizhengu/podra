use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;

use crate::android::adb::{
    AdbDeviceState, exec_adb_op, parse_adb_devices_l, recover_adb_device, run_adb,
};
use crate::android::runner::{CommandRunner, SystemCommandRunner};
use crate::backend::{
    CloneSpec, DeviceBackend, DeviceHandle, DiscoveredDevice, HealthState, SpawnedDevice,
};
use crate::error::PodraError;
use crate::types::{DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp};

/// Configuration for [`AndroidUsbAdapter`].
#[derive(Debug, Clone)]
pub struct AndroidUsbConfig {
    pub adb_bin: PathBuf,
}

impl Default for AndroidUsbConfig {
    fn default() -> Self {
        let adb_bin = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".podra")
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
}

impl AndroidUsbAdapter {
    #[must_use]
    pub fn new(config: AndroidUsbConfig) -> Self {
        Self {
            config,
            runner: Arc::new(SystemCommandRunner::new()),
        }
    }

    #[cfg(test)]
    pub(super) fn with_runner(config: AndroidUsbConfig, runner: Arc<dyn CommandRunner>) -> Self {
        Self { config, runner }
    }
}

#[async_trait]
impl DeviceBackend for AndroidUsbAdapter {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError> {
        let out = run_adb(
            self.runner.as_ref(),
            &self.config.adb_bin,
            None,
            &["devices", "-l"],
        )
        .await?;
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
                &self.config.adb_bin,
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

            discovered.push(DiscoveredDevice {
                handle: DeviceHandle {
                    id: DeviceId::new(format!("usb-{}", entry.serial)),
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
        exec_adb_op(
            self.runner.as_ref(),
            &self.config.adb_bin,
            handle,
            op,
            false,
        )
        .await
    }

    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError> {
        recover_adb_device(self.runner.as_ref(), &self.config.adb_bin, &handle.serial).await
    }
}
