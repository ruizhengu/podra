use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::PodraError;
use crate::types::{DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp};

/// Opaque backend-minted identifier for one concrete device incarnation (e.g. ADB transport ID,
/// emulator PID + launch nonce, or fake-backend sequence token).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DeviceInstanceId(pub String);

impl DeviceInstanceId {
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for DeviceInstanceId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl From<String> for DeviceInstanceId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for DeviceInstanceId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl fmt::Display for DeviceInstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Logical handle identifying a backend-managed device incarnation (see [`DeviceBackend`] for
/// instance-binding rules).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeviceHandle {
    pub id: DeviceId,
    #[serde(default)]
    pub instance_id: DeviceInstanceId,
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
/// Adapters must mint a fresh [`DeviceHandle::instance_id`] for every concrete device incarnation
/// returned by [`Self::discover`] or [`Self::spawn_clone`]. Whenever a backend replaces a device
/// under the same `DeviceId`, its new `instance_id` must differ from the previous incarnation's.
/// [`Self::terminate`], [`Self::snapshot`], [`Self::exec`], and [`Self::health_recover`] must
/// verify `handle.instance_id` against the live instance both at call entry (before the first
/// `.await`) and before committing post-`.await` side effects, failing with
/// [`PodraError::DeviceNotFound`] on mismatch rather than applying a lease-authorized operation
/// to a replacement device.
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
