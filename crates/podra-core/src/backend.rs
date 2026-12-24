use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::PodraError;
use crate::types::{DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp};

/// Handle identifying a concrete backend-managed device instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeviceHandle {
    pub id: DeviceId,
    pub kind: DeviceKind,
    pub serial: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub console_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_port: Option<u16>,
}

/// Pre-existing device discovered by a backend (e.g., USB phone or already-running emulator).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredDevice {
    pub handle: DeviceHandle,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_level: Option<u32>,
    #[serde(default)]
    pub snapshots: Vec<String>,
}

/// Specification passed to [`DeviceBackend::spawn_clone`] when launching an ephemeral clone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloneSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avd_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_level: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_name: Option<String>,
    pub console_port: u16,
    pub grpc_port: u16,
}

/// Metadata returned when a new clone is spawned by a backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnedDevice {
    pub handle: DeviceHandle,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_level: Option<u32>,
    #[serde(default)]
    pub snapshots: Vec<String>,
}

/// Outcome of a backend health recovery probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum HealthState {
    Healthy,
    Recovered,
    Unhealthy { reason: String },
}

/// Seam 2: narrow execution interface translating logical device operations
/// into platform-specific runtime calls (Android Emulator, USB ADB, iOS Simulator, Fake).
///
/// # Instance binding
///
/// A [`DeviceHandle`] names one concrete device *instance*, not just a [`DeviceId`]. Fleet can
/// retire a device (USB unplug, emulator exit) and later manage a different instance under the
/// same `DeviceId` while an operation authorized for the retired instance is still running.
/// Adapters must bind each operation to the instance that existed when the call started: resolve
/// the handle to its instance before the first `.await`, and fail with
/// [`PodraError::DeviceNotFound`] rather than re-resolving `handle.id` afterwards. An adapter
/// that looks the device up by ID after awaiting can apply a stale operation to the replacement
/// instance, which no Fleet-side guard can undo.
#[async_trait]
pub trait DeviceBackend: Send + Sync {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError>;
    async fn spawn_clone(&self, spec: CloneSpec) -> Result<SpawnedDevice, PodraError>;
    async fn terminate(&self, handle: &DeviceHandle) -> Result<(), PodraError>;
    async fn snapshot(
        &self,
        handle: &DeviceHandle,
        op: SnapshotOp,
    ) -> Result<SnapshotInfo, PodraError>;
    async fn exec(&self, handle: &DeviceHandle, op: DeviceOp)
    -> Result<DeviceOpResult, PodraError>;
    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError>;
}
