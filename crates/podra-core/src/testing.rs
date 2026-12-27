use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Notify;

use crate::backend::{
    CloneSpec, DeviceBackend, DeviceHandle, DeviceInstanceId, DiscoveredDevice, HealthState,
    SpawnedDevice,
};
use crate::config::MemoryProbe;
use crate::error::PodraError;
use crate::types::{DeviceId, DeviceKind, DeviceOp, DeviceOpResult, SnapshotInfo, SnapshotOp};

/// Deterministic, mutable [`MemoryProbe`] for tests.
#[derive(Debug, Clone)]
pub struct FakeMemoryProbe {
    available_bytes: Arc<AtomicU64>,
}

impl FakeMemoryProbe {
    #[must_use]
    pub fn new(available_bytes: u64) -> Self {
        Self {
            available_bytes: Arc::new(AtomicU64::new(available_bytes)),
        }
    }

    pub fn set_available_bytes(&self, bytes: u64) {
        self.available_bytes.store(bytes, Ordering::SeqCst);
    }

    pub fn subtract_bytes(&self, delta: u64) {
        let _ = self
            .available_bytes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                Some(current.saturating_sub(delta))
            });
    }

    pub fn add_bytes(&self, delta: u64) {
        let _ = self
            .available_bytes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                Some(current.saturating_add(delta))
            });
    }
}

impl MemoryProbe for FakeMemoryProbe {
    fn available_bytes(&self) -> u64 {
        self.available_bytes.load(Ordering::SeqCst)
    }
}

/// Deterministic synchronization gate for pausing a single backend call inside
/// [`FakeDeviceBackend`] so concurrency tests verify ordering without sleeps.
#[derive(Debug, Clone)]
pub struct BackendGate {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    has_entered: Arc<AtomicBool>,
    is_released: Arc<AtomicBool>,
}

impl BackendGate {
    #[must_use]
    pub fn new() -> Self {
        Self {
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            has_entered: Arc::new(AtomicBool::new(false)),
            is_released: Arc::new(AtomicBool::new(false)),
        }
    }

    fn mark_entered(&self) {
        self.has_entered.store(true, Ordering::SeqCst);
        self.entered.notify_waiters();
    }

    async fn wait_flag(flag: &AtomicBool, notify: &Notify) {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !flag.load(Ordering::SeqCst) {
            notified.await;
        }
    }

    async fn wait_released(&self) {
        Self::wait_flag(&self.is_released, &self.release).await;
    }

    /// Waits until the armed backend operation has entered the backend method.
    pub async fn wait_entered(&self) {
        Self::wait_flag(&self.has_entered, &self.entered).await;
    }

    /// Allows the paused backend operation to finish.
    pub fn release(&self) {
        self.is_released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}

impl Default for BackendGate {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone)]
struct FakeDeviceRecord {
    instance_id: DeviceInstanceId,
    handle: DeviceHandle,
    name: String,
    api_level: Option<u32>,
    snapshots: BTreeSet<String>,
    active_snapshot: Option<String>,
    discovered: bool,
}

#[derive(Debug, Default)]
struct FakeBackendState {
    devices: HashMap<DeviceId, FakeDeviceRecord>,
    terminated: Vec<DeviceId>,
    terminate_attempts: u32,
    executed_ops: Vec<(DeviceId, DeviceOp)>,
    health_recover_calls: Vec<DeviceId>,
    next_clone_seq: u64,
    next_instance_id: u64,
    spawn_delay: Option<Duration>,
    exec_delay: Option<Duration>,
    terminate_delay: Option<Duration>,
    exec_gates: VecDeque<BackendGate>,
    snapshot_gates: VecDeque<BackendGate>,
    spawn_gates: VecDeque<BackendGate>,
    terminate_gates: VecDeque<BackendGate>,
    fail_next_spawn: Option<PodraError>,
    fail_next_exec: VecDeque<PodraError>,
    fail_next_snapshot: VecDeque<PodraError>,
    fail_next_terminate: VecDeque<PodraError>,
    health_recover_result: Option<Result<HealthState, PodraError>>,
    memory_probe: Option<(FakeMemoryProbe, u64)>,
}

impl FakeBackendState {
    /// A fresh identity for the device that is about to be registered.
    fn mint_instance_id(&mut self) -> DeviceInstanceId {
        self.next_instance_id = self.next_instance_id.saturating_add(1);
        DeviceInstanceId::new(format!("fake-inst-{}", self.next_instance_id))
    }

    /// Ensures `handle` names the exact live device incarnation registered under `handle.id`.
    fn require_instance(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        let matches = self
            .devices
            .get(&handle.id)
            .is_some_and(|rec| rec.instance_id == handle.instance_id);
        if matches {
            Ok(())
        } else {
            Err(PodraError::DeviceNotFound {
                device_id: handle.id.clone(),
            })
        }
    }
}

/// Deterministic in-memory [`DeviceBackend`] adapter for integration tests across
/// `podra-core`, `podra-cli`, and `podra-app`.
#[derive(Debug, Clone, Default)]
pub struct FakeDeviceBackend {
    state: Arc<Mutex<FakeBackendState>>,
}

impl FakeDeviceBackend {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock_state(&self) -> MutexGuard<'_, FakeBackendState> {
        crate::lock_unpoisoned(&self.state)
    }

    async fn wait_gate_and_delay(gate: Option<BackendGate>, delay: Option<Duration>) {
        if let Some(gate) = gate {
            gate.mark_entered();
            gate.wait_released().await;
        }
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
    }

    /// Registers a pre-existing physical USB device that `discover()` will report.
    pub fn add_usb_device(
        &self,
        id: impl Into<DeviceId>,
        name: impl Into<String>,
        serial: impl Into<String>,
        api_level: Option<u32>,
    ) -> DeviceHandle {
        self.add_discovered_device(DiscoveredDevice {
            handle: DeviceHandle {
                id: id.into(),
                instance_id: DeviceInstanceId::default(),
                kind: DeviceKind::AndroidUsb,
                serial: serial.into(),
                console_port: None,
                grpc_port: None,
            },
            name: name.into(),
            api_level,
            snapshots: Vec::new(),
        })
    }

    /// Registers a pre-existing discovered device (emulator, USB phone, or simulator), minting a
    /// fresh [`DeviceInstanceId`] so any replacement under the same `DeviceId` is distinct.
    pub fn add_discovered_device(&self, device: DiscoveredDevice) -> DeviceHandle {
        let mut handle = device.handle;
        let id = handle.id.clone();
        let mut state = self.lock_state();
        let instance_id = state.mint_instance_id();
        handle.instance_id = instance_id.clone();
        state.devices.insert(
            id,
            FakeDeviceRecord {
                instance_id,
                handle: handle.clone(),
                name: device.name,
                api_level: device.api_level,
                snapshots: device.snapshots.into_iter().collect(),
                active_snapshot: None,
                discovered: true,
            },
        );
        handle
    }

    /// Removes a previously added discovered device to simulate USB hot-unplugging.
    pub fn remove_discovered_device(&self, id: &DeviceId) -> bool {
        self.lock_state().devices.remove(id).is_some()
    }

    /// Links a [`FakeMemoryProbe`] so spawning a clone deducts `per_clone_bytes`
    /// and terminating a clone restores `per_clone_bytes`.
    pub fn link_memory_probe(&self, probe: FakeMemoryProbe, per_clone_bytes: u64) {
        let mut state = self.lock_state();
        state.memory_probe = Some((probe, per_clone_bytes));
    }

    pub fn set_spawn_delay(&self, delay: Option<Duration>) {
        self.lock_state().spawn_delay = delay;
    }

    pub fn set_exec_delay(&self, delay: Option<Duration>) {
        self.lock_state().exec_delay = delay;
    }

    pub fn set_terminate_delay(&self, delay: Option<Duration>) {
        self.lock_state().terminate_delay = delay;
    }

    /// Arms a deterministic entry/release gate for the next `exec` backend call.
    #[must_use]
    pub fn arm_exec_gate(&self) -> BackendGate {
        let gate = BackendGate::new();
        self.lock_state().exec_gates.push_back(gate.clone());
        gate
    }

    /// Arms a deterministic entry/release gate for the next `snapshot` backend call.
    #[must_use]
    pub fn arm_snapshot_gate(&self) -> BackendGate {
        let gate = BackendGate::new();
        self.lock_state().snapshot_gates.push_back(gate.clone());
        gate
    }

    /// Arms a deterministic entry/release gate for the next `spawn_clone` backend call.
    #[must_use]
    pub fn arm_spawn_gate(&self) -> BackendGate {
        let gate = BackendGate::new();
        self.lock_state().spawn_gates.push_back(gate.clone());
        gate
    }

    /// Arms a deterministic entry/release gate for the next `terminate` backend call.
    #[must_use]
    pub fn arm_terminate_gate(&self) -> BackendGate {
        let gate = BackendGate::new();
        self.lock_state().terminate_gates.push_back(gate.clone());
        gate
    }

    pub fn fail_next_spawn(&self, err: PodraError) {
        self.lock_state().fail_next_spawn = Some(err);
    }

    pub fn fail_next_exec(&self, err: PodraError) {
        self.lock_state().fail_next_exec.push_back(err);
    }

    pub fn fail_next_snapshot(&self, err: PodraError) {
        self.lock_state().fail_next_snapshot.push_back(err);
    }

    /// Makes the next `terminate` backend call fail with `err`.
    pub fn fail_next_terminate(&self, err: PodraError) {
        self.lock_state().fail_next_terminate.push_back(err);
    }

    /// Makes the next `count` `terminate` backend calls fail with `err`, so tests can hold a
    /// teardown failure across every retry of a compensating release.
    pub fn fail_next_terminates(&self, count: usize, err: PodraError) {
        let mut state = self.lock_state();
        state
            .fail_next_terminate
            .extend(std::iter::repeat_n(err, count));
    }

    pub fn set_health_recover_result(&self, result: Option<Result<HealthState, PodraError>>) {
        self.lock_state().health_recover_result = result;
    }

    #[must_use]
    pub fn terminated_devices(&self) -> Vec<DeviceId> {
        self.lock_state().terminated.clone()
    }

    /// Number of `terminate` backend calls that reached the fake, whether they succeeded or failed.
    #[must_use]
    pub fn terminate_attempts(&self) -> u32 {
        self.lock_state().terminate_attempts
    }

    #[must_use]
    pub fn executed_ops(&self) -> Vec<(DeviceId, DeviceOp)> {
        self.lock_state().executed_ops.clone()
    }

    #[must_use]
    pub fn health_recover_calls(&self) -> Vec<DeviceId> {
        self.lock_state().health_recover_calls.clone()
    }
}

#[async_trait]
impl DeviceBackend for FakeDeviceBackend {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError> {
        let state = self.lock_state();
        let mut discovered: Vec<DiscoveredDevice> = state
            .devices
            .values()
            .filter(|rec| rec.discovered)
            .map(|rec| DiscoveredDevice {
                handle: rec.handle.clone(),
                name: rec.name.clone(),
                api_level: rec.api_level,
                snapshots: rec.snapshots.iter().cloned().collect(),
            })
            .collect();
        discovered.sort_by(|a, b| a.handle.id.cmp(&b.handle.id));
        Ok(discovered)
    }

    async fn spawn_clone(&self, spec: CloneSpec) -> Result<SpawnedDevice, PodraError> {
        let (delay, gate) = {
            let mut state = self.lock_state();
            (state.spawn_delay, state.spawn_gates.pop_front())
        };
        Self::wait_gate_and_delay(gate, delay).await;

        let mut state = self.lock_state();
        if let Some(err) = state.fail_next_spawn.take() {
            return Err(err);
        }

        state.next_clone_seq += 1;
        let seq = state.next_clone_seq;
        let id = DeviceId::new(format!("emu-clone-{seq}"));
        let serial = format!("emulator-{}", spec.console_port);
        let name = spec
            .avd_name
            .unwrap_or_else(|| format!("Pixel_9_API_{}", spec.api_level.unwrap_or(35)));
        let api_level = Some(spec.api_level.unwrap_or(35));

        let mut snapshots = BTreeSet::new();
        snapshots.insert("golden".to_owned());
        if let Some(snap) = spec.snapshot_name.clone() {
            snapshots.insert(snap);
        }

        let instance_id = state.mint_instance_id();
        let handle = DeviceHandle {
            id: id.clone(),
            instance_id: instance_id.clone(),
            kind: DeviceKind::AndroidEmulator,
            serial,
            console_port: Some(spec.console_port),
            grpc_port: Some(spec.grpc_port),
        };

        let record = FakeDeviceRecord {
            instance_id,
            handle: handle.clone(),
            name: name.clone(),
            api_level,
            snapshots: snapshots.clone(),
            active_snapshot: spec.snapshot_name.or_else(|| Some("golden".to_owned())),
            discovered: false,
        };
        state.devices.insert(id, record);

        if let Some((probe, bytes)) = &state.memory_probe {
            probe.subtract_bytes(*bytes);
        }

        Ok(SpawnedDevice {
            handle,
            name,
            api_level,
            snapshots: snapshots.into_iter().collect(),
        })
    }

    async fn terminate(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        let (delay, gate) = {
            let mut state = self.lock_state();
            // USB devices always fail below with `UnsupportedOnPhysicalDevice` so preserve that error.
            if handle.kind != DeviceKind::AndroidUsb {
                state.require_instance(handle)?;
            }
            (state.terminate_delay, state.terminate_gates.pop_front())
        };
        Self::wait_gate_and_delay(gate, delay).await;

        let mut state = self.lock_state();
        state.terminate_attempts = state.terminate_attempts.saturating_add(1);
        if let Some(err) = state.fail_next_terminate.pop_front() {
            return Err(err);
        }
        if handle.kind == DeviceKind::AndroidUsb {
            return Err(PodraError::UnsupportedOnPhysicalDevice {
                operation: "terminate".to_owned(),
            });
        }
        state.require_instance(handle)?;
        if state.devices.remove(&handle.id).is_some() {
            state.terminated.push(handle.id.clone());
            if let Some((probe, bytes)) = &state.memory_probe {
                probe.add_bytes(*bytes);
            }
            Ok(())
        } else {
            Err(PodraError::DeviceNotFound {
                device_id: handle.id.clone(),
            })
        }
    }

    async fn snapshot(
        &self,
        handle: &DeviceHandle,
        op: SnapshotOp,
    ) -> Result<SnapshotInfo, PodraError> {
        if handle.kind == DeviceKind::AndroidUsb {
            return Err(PodraError::UnsupportedOnPhysicalDevice {
                operation: op.op_name().to_owned(),
            });
        }

        let gate = {
            let mut state = self.lock_state();
            state.require_instance(handle)?;
            state.snapshot_gates.pop_front()
        };
        Self::wait_gate_and_delay(gate, None).await;

        let mut state = self.lock_state();
        if let Some(err) = state.fail_next_snapshot.pop_front() {
            return Err(err);
        }
        state.require_instance(handle)?;
        let rec = state
            .devices
            .get_mut(&handle.id)
            .ok_or_else(|| PodraError::DeviceNotFound {
                device_id: handle.id.clone(),
            })?;

        match op {
            SnapshotOp::Save { name } => {
                rec.snapshots.insert(name.clone());
                rec.active_snapshot = Some(name);
            }
            SnapshotOp::Restore { name } => {
                if !rec.snapshots.contains(&name) {
                    return Err(PodraError::SnapshotNotFound { name });
                }
                rec.active_snapshot = Some(name);
            }
            SnapshotOp::List => {}
        }

        Ok(SnapshotInfo {
            device_id: handle.id.clone(),
            active_snapshot: rec.active_snapshot.clone(),
            snapshots: rec.snapshots.iter().cloned().collect(),
        })
    }

    async fn exec(
        &self,
        handle: &DeviceHandle,
        op: DeviceOp,
    ) -> Result<DeviceOpResult, PodraError> {
        let (delay, gate) = {
            let mut state = self.lock_state();
            state.require_instance(handle)?;
            (state.exec_delay, state.exec_gates.pop_front())
        };
        Self::wait_gate_and_delay(gate, delay).await;

        let mut state = self.lock_state();
        if let Some(err) = state.fail_next_exec.pop_front() {
            return Err(err);
        }
        state.require_instance(handle)?;
        state.executed_ops.push((handle.id.clone(), op.clone()));

        let result = match op {
            DeviceOp::AppInstall { apk_path } => DeviceOpResult::Ok {
                message: format!("installed {apk_path}"),
            },
            DeviceOp::AppClearData { package } => DeviceOpResult::Ok {
                message: format!("cleared {package}"),
            },
            DeviceOp::OpenDeepLink { uri } => DeviceOpResult::Ok {
                message: format!("opened {uri}"),
            },
            DeviceOp::SetEnv { .. } => DeviceOpResult::Ok {
                message: "environment updated".to_owned(),
            },
            DeviceOp::LogsErrors { package, .. } => DeviceOpResult::Logs {
                entries: vec![format!(
                    "E/{}: simulated error entry",
                    package.unwrap_or_else(|| "System".to_owned())
                )],
            },
            DeviceOp::Screenshot => DeviceOpResult::Screenshot {
                mime_type: "image/png".to_owned(),
                data_base64: "iVBORw0KGgo=".to_owned(),
            },
            DeviceOp::UiTree => DeviceOpResult::UiTree {
                xml: "<hierarchy rotation=\"0\"/>".to_owned(),
            },
            DeviceOp::Tap { x, y } => DeviceOpResult::Ok {
                message: format!("tapped ({x}, {y})"),
            },
            DeviceOp::Swipe {
                x1,
                y1,
                x2,
                y2,
                duration_ms,
            } => DeviceOpResult::Ok {
                message: format!(
                    "swiped ({x1}, {y1}) -> ({x2}, {y2}) in {}ms",
                    duration_ms.unwrap_or(300)
                ),
            },
            DeviceOp::InputText { text } => DeviceOpResult::Ok {
                message: format!("typed {} character(s)", text.chars().count()),
            },
            DeviceOp::PressKey { keycode } => DeviceOpResult::Ok {
                message: format!("pressed key {keycode}"),
            },
        };
        Ok(result)
    }

    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError> {
        let mut state = self.lock_state();
        state.require_instance(handle)?;
        state.health_recover_calls.push(handle.id.clone());
        if let Some(result) = state.health_recover_result.clone() {
            return result;
        }
        Ok(HealthState::Recovered)
    }
}
