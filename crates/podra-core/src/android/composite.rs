use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;

use crate::backend::{
    CloneSpec, DeviceBackend, DeviceHandle, DiscoveredDevice, HealthState, SpawnedDevice,
};
use crate::error::PodraError;
use crate::types::{DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp};

/// Composes multiple concrete [`DeviceBackend`] adapters (for example, [`super::AndroidEmulatorAdapter`]
/// and [`super::AndroidUsbAdapter`]) behind a single [`DeviceBackend`] seam, routing operations by
/// [`DeviceKind`].
#[derive(Default)]
pub struct CompositeDeviceBackend {
    backends: HashMap<DeviceKind, Arc<dyn DeviceBackend>>,
    discovery_order: Vec<DeviceKind>,
}

impl CompositeDeviceBackend {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an adapter for a specific [`DeviceKind`].
    #[must_use]
    pub fn with_backend(mut self, kind: DeviceKind, backend: Arc<dyn DeviceBackend>) -> Self {
        if !self.backends.contains_key(&kind) {
            self.discovery_order.push(kind);
        }
        self.backends.insert(kind, backend);
        self
    }

    fn route(&self, kind: DeviceKind) -> Result<&Arc<dyn DeviceBackend>, PodraError> {
        self.backends.get(&kind).ok_or_else(|| PodraError::Backend {
            message: format!("no device backend registered for kind `{kind:?}`"),
        })
    }
}

#[async_trait]
impl DeviceBackend for CompositeDeviceBackend {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError> {
        let mut merged = Vec::new();
        let mut seen: HashSet<DeviceId> = HashSet::new();

        for kind in &self.discovery_order {
            if let Some(backend) = self.backends.get(kind) {
                for device in backend.discover().await? {
                    if seen.insert(device.handle.id.clone()) {
                        merged.push(device);
                    }
                }
            }
        }

        merged.sort_by(|a, b| a.handle.id.cmp(&b.handle.id));
        Ok(merged)
    }

    async fn spawn_clone(&self, spec: CloneSpec) -> Result<SpawnedDevice, PodraError> {
        let kind = spec.kind.unwrap_or(DeviceKind::AndroidEmulator);
        self.route(kind)?.spawn_clone(spec).await
    }

    async fn terminate(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        self.route(handle.kind)?.terminate(handle).await
    }

    async fn snapshot(
        &self,
        handle: &DeviceHandle,
        op: SnapshotOp,
    ) -> Result<SnapshotInfo, PodraError> {
        self.route(handle.kind)?.snapshot(handle, op).await
    }

    async fn exec(
        &self,
        handle: &DeviceHandle,
        op: DeviceOp,
    ) -> Result<DeviceOpResult, PodraError> {
        self.route(handle.kind)?.exec(handle, op).await
    }

    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError> {
        self.route(handle.kind)?.health_recover(handle).await
    }
}
