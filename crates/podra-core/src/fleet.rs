use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex as AsyncMutex, Notify, OnceCell, OwnedMutexGuard, broadcast, watch};

use crate::backend::{CloneSpec, DeviceBackend, DeviceHandle, HealthState};
use crate::config::{FleetConfig, MemoryProbe, SystemMemoryProbe};
use crate::error::PodraError;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceKind, DeviceOp, DeviceOpResult, DeviceSnapshot,
    DeviceSpec, DeviceState, FleetEvent, FleetEventKind, Lease, LeaseId, MAX_MANAGED_DEVICES,
    MAX_SNAPSHOTS_PER_DEVICE, ResumeMode, SnapshotInfo, SnapshotOp, TakeoverTicket, Target,
    now_epoch_ms, validate_device_metadata,
};

/// Seam 1: unified control-plane interface consumed by CLI, MCP, GUI, and daemon transport.
#[async_trait]
pub trait FleetControl: Send + Sync {
    /// Spawns a persistent `Idle` device (not bound to any agent). If an agent later leases and
    /// releases it, it returns to `Idle` rather than terminating; tear it down via
    /// [`Self::stop_idle_device`].
    async fn spawn_idle_device(&self, spec: DeviceSpec) -> Result<DeviceSnapshot, PodraError>;

    /// Terminates and removes an `Idle` managed device (rejects physical USB devices and
    /// actively leased/paused devices).
    async fn stop_idle_device(&self, device_id: &DeviceId) -> Result<(), PodraError>;

    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError>;
    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError>;
    /// Releases an active lease. Refuses with [`PodraError::PausedByHuman`] while the device is
    /// in `HumanTakeover` so a suspended agent cannot abort an operator's active takeover.
    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError>;
    /// Forcefully releases a lease even while the device is in `HumanTakeover`, waking any
    /// parked agent operations with [`PodraError::InvalidLease`]. Intended for Human teardown.
    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError>;
    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError>;

    /// Pauses an agent-owned device and grants exclusive human control until [`Self::resume_agent`].
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError>;

    /// Hands a paused device back to its owning agent and unblocks any parked agent operations.
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError>;

    /// Atomically resumes only the specific takeover transition identified by `takeover_id`.
    ///
    /// Returns [`PodraError::NotInHumanTakeover`] without modifying state if a different takeover
    /// is now active, and under [`ResumeMode::IfUnclaimed`] returns
    /// [`PodraError::TakeoverAlreadyClaimed`] if any `Target::Human` operation has already run
    /// on this takeover.
    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError>;

    /// Executes a snapshot operation (lease-checked and takeover-aware for `Target::Lease`).
    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError>;

    /// Executes a device operation (lease-checked and takeover-aware for `Target::Lease`).
    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError>;

    /// Subscribes to the monotonically sequenced stream of [`FleetEvent`]s.
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PortPair {
    console: u16,
    grpc: u16,
}

fn device_ports(handle: &DeviceHandle) -> impl Iterator<Item = u16> {
    [handle.console_port, handle.grpc_port]
        .into_iter()
        .flatten()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseTrigger {
    /// Standard release: refuses while a human holds `HumanTakeover`.
    Agent,
    /// Authorized human teardown: tears down even while in `HumanTakeover`.
    Force,
    /// TTL expiration reaper: skips `HumanTakeover`.
    LeaseExpired,
}

impl ReleaseTrigger {
    const fn removal_reason(self) -> &'static str {
        match self {
            Self::Agent | Self::Force => "released",
            Self::LeaseExpired => "lease_expired",
        }
    }

    const fn only_if_expired(self) -> bool {
        matches!(self, Self::LeaseExpired)
    }
}

#[derive(Debug, Clone)]
enum ManagedDeviceState {
    Idle,
    AgentBound {
        lease_id: LeaseId,
        agent: AgentIdentity,
        expires_at_ms: u64,
    },
    HumanTakeover {
        takeover_id: u64,
        paused_lease_id: LeaseId,
        agent: AgentIdentity,
        since_ms: u64,
        remaining_ttl_ms: u64,
        /// Set on the first admitted `Target::Human` operation against this takeover so
        /// compensation (`ResumeMode::IfUnclaimed`) never resumes an agent mid-workflow.
        human_claimed: bool,
    },
}

impl ManagedDeviceState {
    fn to_public(&self) -> DeviceState {
        match self {
            Self::Idle => DeviceState::Idle,
            Self::AgentBound {
                lease_id,
                agent,
                expires_at_ms,
            } => DeviceState::AgentBound {
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                expires_at_ms: *expires_at_ms,
            },
            Self::HumanTakeover {
                takeover_id,
                paused_lease_id,
                agent,
                since_ms,
                ..
            } => DeviceState::HumanTakeover {
                paused_lease_id: paused_lease_id.clone(),
                agent: agent.clone(),
                since_ms: *since_ms,
                takeover_id: *takeover_id,
            },
        }
    }
}

#[derive(Debug)]
struct ManagedDevice {
    generation: u64,
    handle: DeviceHandle,
    reserved_ports: Option<PortPair>,
    name: String,
    api_level: Option<u32>,
    ephemeral: bool,
    /// `true` for clones spawned by `Fleet` (both ephemeral and persistent idle devices) so
    /// `refresh_devices()` does not detach them when `backend.discover()` omits them.
    spawned: bool,
    snapshots: Vec<String>,
    state: ManagedDeviceState,
    takeover_notify: Arc<Notify>,
    op_lock: Arc<AsyncMutex<()>>,
}

#[derive(Debug)]
struct OrphanClone {
    id: u64,
    handle: DeviceHandle,
    reserved_ports: PortPair,
}

impl ManagedDevice {
    fn build_lease(
        &self,
        lease_id: LeaseId,
        agent: AgentIdentity,
        acquired_at_ms: u64,
        expires_at_ms: u64,
    ) -> Lease {
        Lease {
            id: lease_id,
            device_id: self.handle.id.clone(),
            serial: self.handle.serial.clone(),
            kind: self.handle.kind,
            agent,
            ephemeral: self.ephemeral,
            acquired_at_ms,
            expires_at_ms,
        }
    }

    fn snapshot(&self) -> DeviceSnapshot {
        DeviceSnapshot {
            id: self.handle.id.clone(),
            kind: self.handle.kind,
            name: self.name.clone(),
            serial: self.handle.serial.clone(),
            api_level: self.api_level,
            console_port: self.handle.console_port,
            grpc_port: self.handle.grpc_port,
            ephemeral: self.ephemeral,
            state: self.state.to_public(),
            snapshots: self.snapshots.clone(),
        }
    }

    fn matches_spec(&self, spec: &DeviceSpec) -> bool {
        if let Some(kind) = spec.kind
            && self.handle.kind != kind
        {
            return false;
        }
        if let Some(api_level) = spec.api_level
            && self.api_level != Some(api_level)
        {
            return false;
        }
        if let Some(ref avd_name) = spec.avd_name
            && &self.name != avd_name
        {
            return false;
        }
        if let Some(ref snapshot_name) = spec.snapshot_name
            && !self.snapshots.iter().any(|snap| snap == snapshot_name)
        {
            return false;
        }
        true
    }
}

#[derive(Debug, Default)]
struct FleetState {
    devices: HashMap<DeviceId, ManagedDevice>,
    lease_index: HashMap<LeaseId, DeviceId>,
    device_op_locks: HashMap<DeviceId, Weak<AsyncMutex<()>>>,
    orphan_clones: Vec<OrphanClone>,
    in_flight_spawn_ports: HashMap<u64, PortPair>,
    excluded_discovered_ports: BTreeSet<u16>,
    used_ports: BTreeSet<u16>,
    spawn_commit_gen: u64,
    next_spawn_id: u64,
    next_device_gen: u64,
    next_takeover_id: u64,
    next_orphan_id: u64,
    next_seq: u64,
}

impl FleetState {
    fn emit(&mut self, event_tx: &broadcast::Sender<FleetEvent>, kind: FleetEventKind) {
        self.next_seq = self.next_seq.saturating_add(1);
        let event = FleetEvent {
            seq: self.next_seq,
            timestamp_ms: now_epoch_ms(),
            kind,
        };
        let _ = event_tx.send(event);
    }

    fn resolve_lease_device(
        &self,
        lease_id: &LeaseId,
    ) -> Result<(DeviceId, &ManagedDevice), PodraError> {
        let Some(device_id) = self.lease_index.get(lease_id) else {
            return Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            });
        };
        let Some(dev) = self.devices.get(device_id) else {
            return Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            });
        };
        Ok((device_id.clone(), dev))
    }

    fn emit_release_events(
        &mut self,
        event_tx: &broadcast::Sender<FleetEvent>,
        device_id: &DeviceId,
        was_takeover: bool,
    ) {
        if was_takeover {
            self.emit(
                event_tx,
                FleetEventKind::TakeoverChanged {
                    device_id: device_id.clone(),
                    active: false,
                    agent: None,
                    since_ms: None,
                    takeover_id: None,
                },
            );
        }
        self.emit(
            event_tx,
            FleetEventKind::LeaseChanged {
                device_id: device_id.clone(),
                state: DeviceState::Idle,
            },
        );
    }

    fn next_generation(&mut self) -> u64 {
        self.next_device_gen = self.next_device_gen.saturating_add(1);
        self.next_device_gen
    }

    /// Returns the persistent per-`DeviceId` operation lock, reusing any live lock still held
    /// by an in-flight operation across disconnect/reconnect cycles.
    fn op_lock_for(&mut self, device_id: &DeviceId) -> Arc<AsyncMutex<()>> {
        if let Some(existing) = self.device_op_locks.get(device_id).and_then(Weak::upgrade) {
            return existing;
        }
        self.prune_unused_op_locks();
        let lock = Arc::new(AsyncMutex::new(()));
        self.device_op_locks
            .insert(device_id.clone(), Arc::downgrade(&lock));
        lock
    }

    fn prune_unused_op_locks(&mut self) {
        self.device_op_locks
            .retain(|_, weak| weak.strong_count() > 0);
    }

    fn allocate_port_pair(&mut self, config: &FleetConfig) -> Result<PortPair, PodraError> {
        for slot in 0..config.max_emulator_slots {
            let Some(offset) = slot.checked_mul(2) else {
                break;
            };
            let Some(console) = config.console_port_start.checked_add(offset) else {
                break;
            };
            let Some(grpc) = config.grpc_port_start.checked_add(offset) else {
                break;
            };
            if console != grpc
                && !self.used_ports.contains(&console)
                && !self.used_ports.contains(&grpc)
            {
                self.used_ports.insert(console);
                self.used_ports.insert(grpc);
                return Ok(PortPair { console, grpc });
            }
        }
        Err(PodraError::NoAvailablePorts)
    }

    fn is_port_referenced_by_tracked_resources(&self, port: u16) -> bool {
        self.excluded_discovered_ports.contains(&port)
            || self.devices.values().any(|dev| {
                device_ports(&dev.handle).any(|p| p == port)
                    || dev
                        .reserved_ports
                        .is_some_and(|p| p.console == port || p.grpc == port)
            })
            || self.orphan_clones.iter().any(|orphan| {
                orphan.reserved_ports.console == port || orphan.reserved_ports.grpc == port
            })
            || self
                .in_flight_spawn_ports
                .values()
                .any(|ports| ports.console == port || ports.grpc == port)
    }

    fn release_port_if_unreferenced(&mut self, port: u16) {
        if !self.is_port_referenced_by_tracked_resources(port) {
            self.used_ports.remove(&port);
        }
    }

    fn release_port_pair(&mut self, ports: PortPair) {
        self.release_port_if_unreferenced(ports.console);
        self.release_port_if_unreferenced(ports.grpc);
    }

    fn release_ports(&mut self, handle: &DeviceHandle, reserved: Option<PortPair>) {
        if let Some(ports) = reserved {
            self.release_port_pair(ports);
        }
        for port in device_ports(handle) {
            self.release_port_if_unreferenced(port);
        }
    }

    /// Transitions a single non-ephemeral device back to `Idle` if its `AgentBound` lease has expired.
    ///
    /// Caller must hold the device's `op_lock` (or confirm it is unlocked via `try_lock`) so an
    /// active backend operation is never interrupted mid-flight.
    fn expire_non_ephemeral_device(
        &mut self,
        event_tx: &broadcast::Sender<FleetEvent>,
        device_id: &DeviceId,
        now: u64,
    ) -> bool {
        let expired_lease_id = match self.devices.get(device_id) {
            Some(dev) if !dev.ephemeral => match &dev.state {
                ManagedDeviceState::AgentBound {
                    lease_id,
                    expires_at_ms,
                    ..
                } if now >= *expires_at_ms => Some(lease_id.clone()),
                _ => None,
            },
            _ => None,
        };

        let Some(lease_id) = expired_lease_id else {
            return false;
        };

        self.lease_index.remove(&lease_id);
        if let Some(dev) = self.devices.get_mut(device_id) {
            dev.state = ManagedDeviceState::Idle;
        }
        self.emit(
            event_tx,
            FleetEventKind::LeaseChanged {
                device_id: device_id.clone(),
                state: DeviceState::Idle,
            },
        );
        true
    }

    /// Returns `true` when at least one ephemeral clone has an expired `AgentBound` lease
    /// or an orphan duplicate clone is awaiting retry termination.
    fn has_reclaimable_ephemeral_resources(&self, now: u64) -> bool {
        !self.orphan_clones.is_empty()
            || self.devices.values().any(|dev| {
                dev.ephemeral
                    && matches!(
                        dev.state,
                        ManagedDeviceState::AgentBound { expires_at_ms, .. } if now >= expires_at_ms
                    )
            })
    }

    /// Transitions an `Idle` device to `AgentBound`, indexes the new lease, and emits `LeaseChanged`.
    fn bind_idle_device(
        &mut self,
        event_tx: &broadcast::Sender<FleetEvent>,
        device_id: &DeviceId,
        agent: AgentIdentity,
        now: u64,
        expires_at_ms: u64,
    ) -> Option<Lease> {
        let lease_id = LeaseId::generate();
        let (lease, public_state) = {
            let dev = self.devices.get_mut(device_id)?;
            dev.state = ManagedDeviceState::AgentBound {
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                expires_at_ms,
            };
            let lease = dev.build_lease(lease_id.clone(), agent, now, expires_at_ms);
            (lease, dev.state.to_public())
        };
        self.lease_index.insert(lease_id, device_id.clone());
        self.emit(
            event_tx,
            FleetEventKind::LeaseChanged {
                device_id: device_id.clone(),
                state: public_state,
            },
        );
        Some(lease)
    }

    /// Synchronously reconciles any expired non-ephemeral devices that have no active `op_lock` holder.
    fn expire_idle_non_ephemeral_leases(
        &mut self,
        event_tx: &broadcast::Sender<FleetEvent>,
        now: u64,
    ) {
        let mut expired_ids: Vec<DeviceId> = self
            .devices
            .iter()
            .filter_map(|(id, dev)| {
                if dev.ephemeral {
                    return None;
                }
                match &dev.state {
                    ManagedDeviceState::AgentBound { expires_at_ms, .. }
                        if now >= *expires_at_ms && dev.op_lock.try_lock().is_ok() =>
                    {
                        Some(id.clone())
                    }
                    _ => None,
                }
            })
            .collect();
        expired_ids.sort();
        for device_id in expired_ids {
            self.expire_non_ephemeral_device(event_tx, &device_id, now);
        }
    }
}

struct SpawnReservation {
    state: Arc<Mutex<FleetState>>,
    id: u64,
    ports: PortPair,
    committed: bool,
}

impl SpawnReservation {
    fn commit(mut self, state: &mut FleetState) {
        state.in_flight_spawn_ports.remove(&self.id);
        state.spawn_commit_gen = state.spawn_commit_gen.saturating_add(1);
        self.committed = true;
    }
}

impl Drop for SpawnReservation {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = crate::lock_unpoisoned(&self.state);
            state.in_flight_spawn_ports.remove(&self.id);
            state.release_port_pair(self.ports);
        }
    }
}

struct ActionAuditGuard {
    state: Arc<Mutex<FleetState>>,
    event_tx: broadcast::Sender<FleetEvent>,
    device_id: DeviceId,
    lease_id: LeaseId,
    agent: AgentIdentity,
    action: &'static str,
    completed: bool,
}

impl ActionAuditGuard {
    fn finish(mut self, state: &mut FleetState, res: &Result<(), String>) {
        self.completed = true;
        state.emit(
            &self.event_tx,
            FleetEventKind::AgentActionFinished {
                device_id: self.device_id.clone(),
                lease_id: self.lease_id.clone(),
                agent: self.agent.clone(),
                action: self.action.to_owned(),
                succeeded: res.is_ok(),
                error: res.as_ref().err().cloned(),
            },
        );
    }
}

impl Drop for ActionAuditGuard {
    fn drop(&mut self) {
        if !self.completed {
            let mut state = crate::lock_unpoisoned(&self.state);
            state.emit(
                &self.event_tx,
                FleetEventKind::AgentActionFinished {
                    device_id: self.device_id.clone(),
                    lease_id: self.lease_id.clone(),
                    agent: self.agent.clone(),
                    action: self.action.to_owned(),
                    succeeded: false,
                    error: Some("cancelled".to_owned()),
                },
            );
        }
    }
}

struct AcquiredTarget {
    handle: DeviceHandle,
    device_generation: u64,
    _op_guard: OwnedMutexGuard<()>,
    agent_ctx: Option<(LeaseId, AgentIdentity)>,
}

enum LeaseWaitState {
    Ready { op_lock: Arc<AsyncMutex<()>> },
    Paused(Arc<Notify>),
    Expired,
}

enum LeaseLockedCheck {
    Ready {
        handle: DeviceHandle,
        device_generation: u64,
        agent: AgentIdentity,
    },
    Paused(Arc<Notify>),
    Expired,
}

/// Deep control-plane module managing devices, leases, takeover barriers, RAM floors, and events.
pub struct Fleet<B: DeviceBackend> {
    backend: Arc<B>,
    config: FleetConfig,
    memory_probe: Arc<dyn MemoryProbe>,
    state: Arc<Mutex<FleetState>>,
    event_tx: broadcast::Sender<FleetEvent>,
    initial_discovery: OnceCell<()>,
    discovery_lock: AsyncMutex<()>,
}

impl<B: DeviceBackend + 'static> Fleet<B> {
    #[must_use]
    pub fn new(backend: Arc<B>, config: FleetConfig) -> Self {
        Self::with_memory_probe(backend, config, Arc::new(SystemMemoryProbe))
    }

    #[must_use]
    pub fn with_memory_probe(
        backend: Arc<B>,
        config: FleetConfig,
        memory_probe: Arc<dyn MemoryProbe>,
    ) -> Self {
        let capacity = config.event_channel_capacity.max(16);
        let (event_tx, _) = broadcast::channel(capacity);
        Self {
            backend,
            config,
            memory_probe,
            state: Arc::new(Mutex::new(FleetState::default())),
            event_tx,
            initial_discovery: OnceCell::new(),
            discovery_lock: AsyncMutex::new(()),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, FleetState> {
        crate::lock_unpoisoned(&self.state)
    }

    fn resolve_ttl_ms(&self, requested_ttl_ms: Option<u64>) -> u64 {
        let default_ms =
            u64::try_from(self.config.default_lease_ttl.as_millis()).unwrap_or(u64::MAX);
        requested_ttl_ms.unwrap_or(default_ms).max(1)
    }

    async fn ensure_initial_discovery(&self) -> Result<(), PodraError> {
        self.initial_discovery
            .get_or_try_init(|| async { self.refresh_devices().await })
            .await
            .map(|_| ())
    }

    fn device_op_lock(&self, device_id: &DeviceId) -> Result<Arc<AsyncMutex<()>>, PodraError> {
        let state = self.lock_state();
        state
            .devices
            .get(device_id)
            .map(|dev| Arc::clone(&dev.op_lock))
            .ok_or_else(|| PodraError::DeviceNotFound {
                device_id: device_id.clone(),
            })
    }

    /// Reconciles pre-existing discovered devices (e.g., USB phones) from the backend,
    /// adding newly connected devices and removing detached non-ephemeral devices.
    pub async fn refresh_devices(&self) -> Result<(), PodraError> {
        let _discovery_guard = self.discovery_lock.lock().await;
        let discovered = self.backend.discover().await?;
        let discovered_instances: HashMap<DeviceId, &crate::backend::DeviceInstanceId> = discovered
            .iter()
            .map(|d| (d.handle.id.clone(), &d.handle.instance_id))
            .collect();

        let notifies_to_wake: Vec<Arc<Notify>> = {
            let mut state = self.lock_state();

            // 1. Detach missing or instance-replaced non-ephemeral devices FIRST so newly
            //    connected devices (and replacement incarnations once `op_lock` frees) can
            //    claim inventory slots within the same refresh.
            let mut detached: Vec<(DeviceId, &'static str)> = state
                .devices
                .iter()
                .filter_map(|(id, dev)| {
                    if dev.ephemeral || dev.spawned {
                        return None;
                    }
                    match discovered_instances.get(id) {
                        None => Some((id.clone(), "disconnected")),
                        Some(inst) if *inst != &dev.handle.instance_id => {
                            Some((id.clone(), "replaced"))
                        }
                        Some(_) => None,
                    }
                })
                .collect();
            detached.sort_by(|a, b| a.0.cmp(&b.0));

            let mut notifies = Vec::new();
            for (device_id, reason) in detached {
                let Some(removed) = state.devices.remove(&device_id) else {
                    continue;
                };
                let ManagedDevice {
                    handle,
                    reserved_ports,
                    state: dev_state,
                    takeover_notify,
                    op_lock,
                    ..
                } = removed;
                drop(op_lock);
                state.release_ports(&handle, reserved_ports);

                match &dev_state {
                    ManagedDeviceState::Idle => {}
                    ManagedDeviceState::AgentBound { lease_id, .. } => {
                        state.lease_index.remove(lease_id);
                        state.emit_release_events(&self.event_tx, &device_id, false);
                    }
                    ManagedDeviceState::HumanTakeover {
                        paused_lease_id, ..
                    } => {
                        state.lease_index.remove(paused_lease_id);
                        state.emit_release_events(&self.event_tx, &device_id, true);
                        notifies.push(takeover_notify);
                    }
                }

                state.emit(
                    &self.event_tx,
                    FleetEventKind::DeviceRemoved {
                        device_id,
                        reason: reason.to_owned(),
                    },
                );
            }
            state.prune_unused_op_locks();

            // 2. Admit newly discovered devices, preserving port occupancy for any discovered
            //    device excluded from inventory (over capacity, invalid metadata, or deferred
            //    while a previous instance's operation still holds `op_lock`).
            let mut new_excluded_ports = BTreeSet::new();
            for dev in discovered {
                let id = dev.handle.id.clone();
                if state.devices.contains_key(&id) {
                    continue;
                }
                // An in-flight operation still holds the previous instance's lock. Admit the
                // replacement only after that operation releases it.
                if state
                    .device_op_locks
                    .get(&id)
                    .and_then(Weak::upgrade)
                    .is_some_and(|lock| lock.try_lock().is_err())
                {
                    new_excluded_ports.extend(device_ports(&dev.handle));
                    continue;
                }
                if state.devices.len() >= MAX_MANAGED_DEVICES {
                    tracing::warn!(
                        device_id = %id,
                        max = MAX_MANAGED_DEVICES,
                        "ignoring discovered device beyond MAX_MANAGED_DEVICES"
                    );
                    new_excluded_ports.extend(device_ports(&dev.handle));
                    continue;
                }
                if let Err(err) =
                    validate_device_metadata(&id, &dev.name, &dev.handle.serial, &dev.snapshots)
                {
                    tracing::warn!(
                        device_id = %id,
                        error = %err,
                        "ignoring discovered device with invalid metadata"
                    );
                    new_excluded_ports.extend(device_ports(&dev.handle));
                    continue;
                }
                state.used_ports.extend(device_ports(&dev.handle));
                let generation = state.next_generation();
                let op_lock = state.op_lock_for(&id);
                let managed = ManagedDevice {
                    generation,
                    handle: dev.handle,
                    reserved_ports: None,
                    name: dev.name,
                    api_level: dev.api_level,
                    ephemeral: false,
                    spawned: false,
                    snapshots: dev.snapshots,
                    state: ManagedDeviceState::Idle,
                    takeover_notify: Arc::new(Notify::new()),
                    op_lock,
                };
                let snap = managed.snapshot();
                state.devices.insert(id, managed);
                state.emit(&self.event_tx, FleetEventKind::DeviceAdded { device: snap });
            }

            let old_excluded =
                std::mem::replace(&mut state.excluded_discovered_ports, new_excluded_ports);
            let fleet_state = &mut *state;
            fleet_state
                .used_ports
                .extend(&fleet_state.excluded_discovered_ports);
            for port in old_excluded {
                if !fleet_state.excluded_discovered_ports.contains(&port) {
                    fleet_state.release_port_if_unreferenced(port);
                }
            }

            notifies
        };

        for notify in notifies_to_wake {
            notify.notify_waiters();
        }
        Ok(())
    }

    /// Reaps any expired leases (terminating ephemeral clones and freeing idle non-ephemeral devices)
    /// and retries cleanup of any retained orphan duplicate clones.
    ///
    /// Devices currently in `HumanTakeover` are not reaped while a human is actively in control.
    pub async fn reap_expired_leases(&self) -> Result<Vec<DeviceId>, PodraError> {
        let (expired_leases, orphan_ids): (Vec<LeaseId>, Vec<u64>) = {
            let state = self.lock_state();
            let now = now_epoch_ms();
            let expired = state
                .devices
                .values()
                .filter_map(|dev| match &dev.state {
                    ManagedDeviceState::AgentBound {
                        lease_id,
                        expires_at_ms,
                        ..
                    } if now >= *expires_at_ms => Some(lease_id.clone()),
                    ManagedDeviceState::Idle
                    | ManagedDeviceState::AgentBound { .. }
                    | ManagedDeviceState::HumanTakeover { .. } => None,
                })
                .collect();
            let orphans = state.orphan_clones.iter().map(|o| o.id).collect();
            (expired, orphans)
        };

        let mut reaped = Vec::new();
        let mut first_err: Option<PodraError> = None;

        for lease_id in expired_leases {
            match self
                .release_device_lease(&lease_id, ReleaseTrigger::LeaseExpired)
                .await
            {
                Ok(Some(device_id)) => reaped.push(device_id),
                Ok(None) | Err(PodraError::InvalidLease { .. }) => {
                    // Concurrently released or paused for human before reaper acted; safe to skip.
                }
                Err(err) => {
                    tracing::warn!(%lease_id, error = %err, "failed to reap expired lease");
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }

        for orphan_id in orphan_ids {
            if let Err(err) = self.try_terminate_orphan(orphan_id).await {
                tracing::warn!(orphan_id, error = %err, "failed to terminate orphan clone");
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(reaped)
    }

    async fn terminate_if_present(&self, handle: &DeviceHandle) -> Result<(), PodraError> {
        match self.backend.terminate(handle).await {
            Ok(()) => Ok(()),
            // Treat an externally exited clone as already terminated so ports and leases are freed.
            Err(PodraError::DeviceNotFound { .. }) => Ok(()),
            Err(err) => Err(err),
        }
    }

    async fn try_terminate_orphan(&self, orphan_id: u64) -> Result<(), PodraError> {
        let target = {
            let mut state = self.lock_state();
            state
                .orphan_clones
                .iter()
                .find(|orphan| orphan.id == orphan_id)
                .map(|orphan| orphan.handle.clone())
                .map(|handle| {
                    let op_lock = state.op_lock_for(&handle.id);
                    (handle, op_lock)
                })
        };

        let Some((handle, op_lock)) = target else {
            return Ok(());
        };

        let _guard = op_lock.lock_owned().await;

        let still_present = {
            let state = self.lock_state();
            state.orphan_clones.iter().any(|o| o.id == orphan_id)
        };
        if !still_present {
            return Ok(());
        }

        self.terminate_if_present(&handle).await?;

        let mut state = self.lock_state();
        if let Some(pos) = state.orphan_clones.iter().position(|o| o.id == orphan_id) {
            let removed = state.orphan_clones.remove(pos);
            state.release_port_pair(removed.reserved_ports);
        }
        state.prune_unused_op_locks();
        Ok(())
    }

    /// Spawns a background task that periodically invokes [`Self::reap_expired_leases`].
    pub fn spawn_ttl_reaper(
        self: &Arc<Self>,
        interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let fleet = Arc::clone(self);
        tokio::spawn(async move {
            if *shutdown.borrow() {
                return;
            }
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let _ = fleet.reap_expired_leases().await;
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    }

    /// Spawns a background task that periodically invokes [`Self::refresh_devices`] so newly
    /// attached or detached physical USB devices and externally started emulators appear live.
    pub fn spawn_device_poller(
        self: &Arc<Self>,
        interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let fleet = Arc::clone(self);
        tokio::spawn(async move {
            if *shutdown.borrow() {
                return;
            }
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip the immediate initial tick because startup discovery runs before polling.
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        tokio::select! {
                            biased;
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    break;
                                }
                            }
                            res = fleet.refresh_devices() => {
                                if let Err(err) = res {
                                    tracing::debug!(error = %err, "periodic device discovery tick failed");
                                }
                            }
                        }
                    }
                }
            }
        })
    }

    async fn spawn_managed_clone(
        &self,
        spec: DeviceSpec,
    ) -> Result<(crate::backend::SpawnedDevice, SpawnReservation), PodraError> {
        match spec.kind {
            None | Some(DeviceKind::AndroidEmulator) => {}
            Some(DeviceKind::AndroidUsb) => {
                return Err(PodraError::UnsupportedOnPhysicalDevice {
                    operation: "spawn_clone".to_owned(),
                });
            }
            Some(kind) => {
                return Err(PodraError::UnsupportedDeviceKind {
                    kind,
                    operation: "spawn_clone".to_owned(),
                });
            }
        }

        let mut reaped_once = false;
        let reservation = loop {
            // Probe host memory outside the FleetState mutex so critical sections stay pure
            // in-memory. Recheck `spawn_commit_gen` after locking so a concurrent spawn commit
            // cannot move memory from `in_flight_spawns` into OS usage mid-probe.
            let gen_before = self.lock_state().spawn_commit_gen;
            let raw_available = self.memory_probe.available_bytes();

            let outcome = {
                let mut state = self.lock_state();
                if state.spawn_commit_gen != gen_before {
                    continue;
                }
                let in_flight_reserved = (state.in_flight_spawn_ports.len() as u64)
                    .saturating_mul(self.config.clone_ram_estimate_bytes);
                let projected_available = raw_available.saturating_sub(in_flight_reserved);
                let required_bytes = self
                    .config
                    .host_ram_floor_bytes
                    .saturating_add(self.config.clone_ram_estimate_bytes);

                let capacity_result = if state
                    .devices
                    .len()
                    .saturating_add(state.in_flight_spawn_ports.len())
                    >= MAX_MANAGED_DEVICES
                {
                    Err(PodraError::DeviceCapacityReached {
                        max_devices: MAX_MANAGED_DEVICES,
                    })
                } else if projected_available < required_bytes {
                    Err(PodraError::InsufficientHostMemory {
                        available_bytes: projected_available,
                        required_bytes,
                    })
                } else {
                    state.allocate_port_pair(&self.config).map(|ports| {
                        state.next_spawn_id = state.next_spawn_id.saturating_add(1);
                        let id = state.next_spawn_id;
                        state.in_flight_spawn_ports.insert(id, ports);
                        SpawnReservation {
                            state: Arc::clone(&self.state),
                            id,
                            ports,
                            committed: false,
                        }
                    })
                };

                match capacity_result {
                    Ok(reservation) => Ok(reservation),
                    Err(err) => {
                        let should_reap = !reaped_once
                            && state.has_reclaimable_ephemeral_resources(now_epoch_ms());
                        Err((err, should_reap))
                    }
                }
            };

            match outcome {
                Ok(reservation) => break reservation,
                Err((_, true)) => {
                    reaped_once = true;
                    let _ = self.reap_expired_leases().await;
                }
                Err((err, false)) => return Err(err),
            }
        };

        let clone_spec = CloneSpec {
            kind: spec.kind,
            avd_name: spec.avd_name,
            api_level: spec.api_level,
            snapshot_name: spec.snapshot_name,
            console_port: reservation.ports.console,
            grpc_port: reservation.ports.grpc,
        };

        let backend = Arc::clone(&self.backend);
        let state_for_spawn = Arc::clone(&self.state);
        let terminate_timeout = self.config.backend_op_timeout;
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let spawned = match backend.spawn_clone(clone_spec).await {
                Ok(spawned) => spawned,
                Err(err) => {
                    let _ = tx.send(Err(err));
                    return;
                }
            };
            if let Err(Ok((spawned, reservation))) = tx.send(Ok((spawned, reservation))) {
                let reserved_ports = reservation.ports;
                let term_res =
                    tokio::time::timeout(terminate_timeout, backend.terminate(&spawned.handle))
                        .await;
                let failed = match term_res {
                    Ok(Ok(())) => false,
                    Ok(Err(err)) => {
                        tracing::warn!(
                            device_id = %spawned.handle.id,
                            error = %err,
                            "failed to terminate clone after spawn was cancelled; quarantining ports"
                        );
                        true
                    }
                    Err(_) => {
                        tracing::warn!(
                            device_id = %spawned.handle.id,
                            timeout_ms = terminate_timeout.as_millis(),
                            "timed out terminating clone after spawn was cancelled; quarantining ports"
                        );
                        true
                    }
                };
                if failed {
                    let mut state = crate::lock_unpoisoned(&state_for_spawn);
                    reservation.commit(&mut state);
                    state.next_orphan_id = state.next_orphan_id.saturating_add(1);
                    let orphan_id = state.next_orphan_id;
                    state.orphan_clones.push(OrphanClone {
                        id: orphan_id,
                        handle: spawned.handle,
                        reserved_ports,
                    });
                }
            }
        });

        rx.await.map_err(|_| PodraError::Backend {
            message: "clone spawn task aborted unexpectedly".to_owned(),
        })?
    }

    async fn commit_spawned_device<T, F>(
        &self,
        spawned: crate::backend::SpawnedDevice,
        reservation: SpawnReservation,
        ephemeral: bool,
        on_commit: F,
    ) -> Result<T, PodraError>
    where
        F: FnOnce(&mut FleetState, &mut ManagedDevice) -> T,
    {
        let reserved_ports = reservation.ports;
        let device_id = spawned.handle.id.clone();

        let (orphan_id, rejection) = {
            let mut state = self.lock_state();
            let rejection = validate_device_metadata(
                &device_id,
                &spawned.name,
                &spawned.handle.serial,
                &spawned.snapshots,
            )
            .err()
            .or_else(|| {
                if state.devices.contains_key(&device_id) {
                    Some(PodraError::Backend {
                        message: format!("backend returned duplicate device id: {device_id}"),
                    })
                } else if state.devices.len() >= MAX_MANAGED_DEVICES {
                    // Discovery can admit other devices while this clone spawns, so the cap is
                    // enforced again under the same lock that would commit the device.
                    Some(PodraError::DeviceCapacityReached {
                        max_devices: MAX_MANAGED_DEVICES,
                    })
                } else {
                    None
                }
            });

            let Some(rejection) = rejection else {
                reservation.commit(&mut state);
                let generation = state.next_generation();
                let op_lock = state.op_lock_for(&device_id);
                let mut managed = ManagedDevice {
                    generation,
                    handle: spawned.handle,
                    reserved_ports: Some(reserved_ports),
                    name: spawned.name,
                    api_level: spawned.api_level,
                    ephemeral,
                    spawned: true,
                    snapshots: spawned.snapshots,
                    state: ManagedDeviceState::Idle,
                    takeover_notify: Arc::new(Notify::new()),
                    op_lock,
                };
                let output = on_commit(&mut state, &mut managed);
                let snapshot = managed.snapshot();
                let public_state = snapshot.state.clone();
                let was_leased = !matches!(public_state, DeviceState::Idle);
                state.devices.insert(device_id.clone(), managed);
                state.emit(
                    &self.event_tx,
                    FleetEventKind::DeviceAdded { device: snapshot },
                );
                if was_leased {
                    state.emit(
                        &self.event_tx,
                        FleetEventKind::LeaseChanged {
                            device_id,
                            state: public_state,
                        },
                    );
                }
                return Ok(output);
            };

            // The clone cannot be tracked (colliding DeviceId, invalid metadata, or a full
            // fleet): commit the port reservation into `orphan_clones` so the ports stay reserved
            // until `terminate()` succeeds (even if cleanup fails or this call is cancelled).
            reservation.commit(&mut state);
            state.next_orphan_id = state.next_orphan_id.saturating_add(1);
            let orphan_id = state.next_orphan_id;
            state.orphan_clones.push(OrphanClone {
                id: orphan_id,
                handle: spawned.handle,
                reserved_ports,
            });
            (orphan_id, rejection)
        };

        if let Err(err) = self.try_terminate_orphan(orphan_id).await {
            tracing::warn!(
                %device_id,
                orphan_id,
                error = %err,
                "failed to terminate rejected clone; retaining port reservation for retry"
            );
        }
        Err(rejection)
    }

    async fn acquire_ephemeral(
        &self,
        agent: AgentIdentity,
        spec: DeviceSpec,
        ttl_ms: u64,
    ) -> Result<Lease, PodraError> {
        let (spawned, reservation) = self.spawn_managed_clone(spec).await?;
        self.commit_spawned_device(spawned, reservation, true, |state, managed| {
            let now = now_epoch_ms();
            let expires_at_ms = now.saturating_add(ttl_ms);
            let lease_id = LeaseId::generate();
            managed.state = ManagedDeviceState::AgentBound {
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                expires_at_ms,
            };
            let lease = managed.build_lease(lease_id.clone(), agent, now, expires_at_ms);
            state
                .lease_index
                .insert(lease_id, managed.handle.id.clone());
            lease
        })
        .await
    }

    async fn acquire_existing_idle(
        &self,
        agent: AgentIdentity,
        spec: &DeviceSpec,
        ttl_ms: u64,
    ) -> Result<Lease, PodraError> {
        let mut skipped: HashSet<DeviceId> = HashSet::new();
        loop {
            let candidate = {
                let mut state = self.lock_state();
                let now = now_epoch_ms();
                state.expire_idle_non_ephemeral_leases(&self.event_tx, now);

                let mut matching: Vec<(DeviceId, Arc<AsyncMutex<()>>, bool)> = state
                    .devices
                    .iter()
                    .filter(|(id, dev)| {
                        !skipped.contains(*id)
                            && dev.matches_spec(spec)
                            && match &dev.state {
                                ManagedDeviceState::Idle => true,
                                ManagedDeviceState::AgentBound { expires_at_ms, .. }
                                    if !dev.ephemeral && now >= *expires_at_ms =>
                                {
                                    true
                                }
                                _ => false,
                            }
                    })
                    .map(|(id, dev)| {
                        let uncontended = dev.op_lock.try_lock().is_ok();
                        (id.clone(), Arc::clone(&dev.op_lock), uncontended)
                    })
                    .collect();

                // Prefer uncontended devices first, then deterministic DeviceId order.
                matching.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
                matching.into_iter().next().map(|(id, lock, _)| (id, lock))
            };

            let Some((device_id, op_lock)) = candidate else {
                return Err(PodraError::NoAvailableDevice);
            };

            let _op_guard = op_lock.lock_owned().await;

            let mut state = self.lock_state();
            let now = now_epoch_ms();
            state.expire_non_ephemeral_device(&self.event_tx, &device_id, now);

            let Some(dev) = state.devices.get(&device_id) else {
                skipped.insert(device_id);
                continue;
            };
            if !matches!(dev.state, ManagedDeviceState::Idle) || !dev.matches_spec(spec) {
                skipped.insert(device_id);
                continue;
            }

            let expires_at_ms = now.saturating_add(ttl_ms);
            if let Some(lease) = state.bind_idle_device(
                &self.event_tx,
                &device_id,
                agent.clone(),
                now,
                expires_at_ms,
            ) {
                return Ok(lease);
            }
            skipped.insert(device_id);
        }
    }

    async fn reap_expired_ephemeral_and_not_found(
        &self,
        device_id: &DeviceId,
        expired_lease_id: &LeaseId,
    ) -> PodraError {
        match self
            .release_device_lease(expired_lease_id, ReleaseTrigger::LeaseExpired)
            .await
        {
            Ok(_) | Err(PodraError::InvalidLease { .. }) => PodraError::DeviceNotFound {
                device_id: device_id.clone(),
            },
            Err(err) => err,
        }
    }

    async fn acquire_target(
        &self,
        target: &Target,
        action: &'static str,
    ) -> Result<AcquiredTarget, PodraError> {
        self.ensure_initial_discovery().await?;
        match target {
            Target::Human(device_id) => self.acquire_human_target(device_id).await,
            Target::Lease(lease_id) => self.acquire_lease_target(lease_id, action).await,
        }
    }

    async fn acquire_human_target(
        &self,
        device_id: &DeviceId,
    ) -> Result<AcquiredTarget, PodraError> {
        let op_lock = self.device_op_lock(device_id)?;
        let op_guard = op_lock.lock_owned().await;

        let expired_ephemeral_lease = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            state.expire_non_ephemeral_device(&self.event_tx, device_id, now);

            let dev =
                state
                    .devices
                    .get_mut(device_id)
                    .ok_or_else(|| PodraError::DeviceNotFound {
                        device_id: device_id.clone(),
                    })?;

            match &mut dev.state {
                ManagedDeviceState::Idle => {
                    return Ok(AcquiredTarget {
                        handle: dev.handle.clone(),
                        device_generation: dev.generation,
                        _op_guard: op_guard,
                        agent_ctx: None,
                    });
                }
                ManagedDeviceState::HumanTakeover { human_claimed, .. } => {
                    // Mark the takeover as actively adopted by an operator so delayed compensation
                    // for an undelivered pause reply (`ResumeMode::IfUnclaimed`) cannot undo it.
                    *human_claimed = true;
                    return Ok(AcquiredTarget {
                        handle: dev.handle.clone(),
                        device_generation: dev.generation,
                        _op_guard: op_guard,
                        agent_ctx: None,
                    });
                }
                ManagedDeviceState::AgentBound {
                    lease_id,
                    expires_at_ms,
                    ..
                } if dev.ephemeral && now >= *expires_at_ms => lease_id.clone(),
                ManagedDeviceState::AgentBound { .. } => {
                    return Err(PodraError::DeviceAlreadyLeased {
                        device_id: device_id.clone(),
                    });
                }
            }
        };

        drop(op_guard);
        Err(self
            .reap_expired_ephemeral_and_not_found(device_id, &expired_ephemeral_lease)
            .await)
    }

    fn inspect_lease_for_wait(&self, lease_id: &LeaseId) -> Result<LeaseWaitState, PodraError> {
        let state = self.lock_state();
        let (_, dev) = state.resolve_lease_device(lease_id)?;
        match &dev.state {
            ManagedDeviceState::AgentBound {
                lease_id: active_id,
                expires_at_ms,
                ..
            } if active_id == lease_id => {
                if now_epoch_ms() >= *expires_at_ms {
                    return Ok(LeaseWaitState::Expired);
                }
                Ok(LeaseWaitState::Ready {
                    op_lock: Arc::clone(&dev.op_lock),
                })
            }
            ManagedDeviceState::HumanTakeover {
                paused_lease_id, ..
            } if paused_lease_id == lease_id => {
                Ok(LeaseWaitState::Paused(Arc::clone(&dev.takeover_notify)))
            }
            _ => Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            }),
        }
    }

    /// Re-verifies the lease after registering a `Notify` waiter and emits `AgentActionParked`
    /// atomically under `FleetState` if the device is still in `HumanTakeover`.
    fn check_paused_and_emit_parked(
        &self,
        lease_id: &LeaseId,
        action: &'static str,
    ) -> Result<Option<(DeviceId, u64)>, PodraError> {
        let mut state = self.lock_state();
        let (device_id, dev) = state.resolve_lease_device(lease_id)?;
        match &dev.state {
            ManagedDeviceState::HumanTakeover {
                paused_lease_id,
                agent,
                since_ms,
                ..
            } if paused_lease_id == lease_id => {
                let since_ms = *since_ms;
                let agent = agent.clone();
                state.emit(
                    &self.event_tx,
                    FleetEventKind::AgentActionParked {
                        device_id: device_id.clone(),
                        lease_id: lease_id.clone(),
                        agent,
                        action: action.to_owned(),
                    },
                );
                Ok(Some((device_id, since_ms)))
            }
            ManagedDeviceState::AgentBound {
                lease_id: active_id,
                ..
            } if active_id == lease_id => Ok(None),
            _ => Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            }),
        }
    }

    /// Re-verifies the lease while holding the device's `op_lock` and atomically emits
    /// `AgentActionStarted` if ready so `TakeoverChanged` and `AgentActionStarted` can never invert.
    fn check_lease_under_op_lock(
        &self,
        lease_id: &LeaseId,
        action: &'static str,
    ) -> Result<LeaseLockedCheck, PodraError> {
        let mut state = self.lock_state();
        let (device_id, dev) = state.resolve_lease_device(lease_id)?;
        match &dev.state {
            ManagedDeviceState::AgentBound {
                lease_id: active_id,
                agent,
                expires_at_ms,
            } if active_id == lease_id => {
                if now_epoch_ms() >= *expires_at_ms {
                    return Ok(LeaseLockedCheck::Expired);
                }
                let handle = dev.handle.clone();
                let device_generation = dev.generation;
                let agent = agent.clone();
                state.emit(
                    &self.event_tx,
                    FleetEventKind::AgentActionStarted {
                        device_id,
                        lease_id: lease_id.clone(),
                        agent: agent.clone(),
                        action: action.to_owned(),
                    },
                );
                Ok(LeaseLockedCheck::Ready {
                    handle,
                    device_generation,
                    agent,
                })
            }
            ManagedDeviceState::HumanTakeover {
                paused_lease_id, ..
            } if paused_lease_id == lease_id => {
                Ok(LeaseLockedCheck::Paused(Arc::clone(&dev.takeover_notify)))
            }
            _ => Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            }),
        }
    }

    async fn park_on_takeover(
        &self,
        lease_id: &LeaseId,
        action: &'static str,
        notify: Arc<Notify>,
        deadline: tokio::time::Instant,
    ) -> Result<(), PodraError> {
        // Register waiter BEFORE re-checking state to eliminate lost-wakeup races.
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if let Some((device_id, since_ms)) = self.check_paused_and_emit_parked(lease_id, action)?
            && tokio::time::timeout_at(deadline, notified).await.is_err()
        {
            return Err(PodraError::PausedByHuman {
                device_id,
                since_ms,
            });
        }
        Ok(())
    }

    async fn acquire_lease_target(
        &self,
        lease_id: &LeaseId,
        action: &'static str,
    ) -> Result<AcquiredTarget, PodraError> {
        enum RetryAction {
            Park(Arc<Notify>),
            Expired,
        }

        // Initialize the takeover wait deadline lazily on first park so time spent waiting
        // behind an earlier operation on `op_lock` does not consume `takeover_wait_timeout`.
        let mut takeover_deadline: Option<tokio::time::Instant> = None;
        loop {
            let retry_action = match self.inspect_lease_for_wait(lease_id)? {
                LeaseWaitState::Expired => RetryAction::Expired,
                LeaseWaitState::Paused(notify) => RetryAction::Park(notify),
                LeaseWaitState::Ready { op_lock } => {
                    let op_guard = op_lock.lock_owned().await;
                    match self.check_lease_under_op_lock(lease_id, action)? {
                        LeaseLockedCheck::Ready {
                            handle,
                            device_generation,
                            agent,
                        } => {
                            return Ok(AcquiredTarget {
                                handle,
                                device_generation,
                                _op_guard: op_guard,
                                agent_ctx: Some((lease_id.clone(), agent)),
                            });
                        }
                        LeaseLockedCheck::Expired => {
                            drop(op_guard);
                            RetryAction::Expired
                        }
                        LeaseLockedCheck::Paused(notify) => {
                            // Drop op_lock before parking so human operations and release never deadlock.
                            drop(op_guard);
                            RetryAction::Park(notify)
                        }
                    }
                }
            };

            match retry_action {
                RetryAction::Park(notify) => {
                    let deadline = *takeover_deadline.get_or_insert_with(|| {
                        tokio::time::Instant::now() + self.config.takeover_wait_timeout
                    });
                    self.park_on_takeover(lease_id, action, notify, deadline)
                        .await?;
                }
                RetryAction::Expired => {
                    let _ = self
                        .release_device_lease(lease_id, ReleaseTrigger::LeaseExpired)
                        .await;
                    return Err(PodraError::InvalidLease {
                        lease_id: lease_id.clone(),
                    });
                }
            }
        }
    }

    async fn run_with_recovery<T, F, Fut>(
        &self,
        handle: &DeviceHandle,
        device_generation: u64,
        op: F,
    ) -> Result<T, PodraError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, PodraError>>,
    {
        // A backend binds each call to whichever device instance answers to `handle` when the
        // call starts, and discovery can replace that instance while a call is running. Recovery
        // and the retry are therefore allowed only while `handle` still names the device this
        // operation was authorized for.
        let replaced = || {
            self.lock_state()
                .devices
                .get(&handle.id)
                .is_none_or(|dev| dev.generation != device_generation)
        };
        let not_found = || PodraError::DeviceNotFound {
            device_id: handle.id.clone(),
        };

        let op_timeout = self.config.backend_op_timeout;
        let timeout_err = || PodraError::Backend {
            message: format!(
                "backend operation on `{}` timed out after {} ms",
                handle.id,
                op_timeout.as_millis()
            ),
        };

        if replaced() {
            return Err(not_found());
        }
        let first_attempt = match tokio::time::timeout(op_timeout, op()).await {
            Ok(res) => res,
            Err(_) => return Err(timeout_err()),
        };
        match first_attempt {
            Ok(value) => Ok(value),
            Err(err) if err.is_recoverable_device_error() => {
                if replaced() {
                    return Err(not_found());
                }
                match tokio::time::timeout(op_timeout, self.backend.health_recover(handle)).await {
                    Ok(Ok(HealthState::Healthy | HealthState::Recovered)) => {
                        if replaced() {
                            Err(not_found())
                        } else {
                            match tokio::time::timeout(op_timeout, op()).await {
                                Ok(res) => res,
                                Err(_) => Err(timeout_err()),
                            }
                        }
                    }
                    Ok(Ok(HealthState::Unhealthy { reason })) => {
                        tracing::warn!(
                            device_id = %handle.id,
                            %reason,
                            "device remained unhealthy after health_recover"
                        );
                        Err(err)
                    }
                    Ok(Err(recover_err)) => {
                        tracing::warn!(
                            device_id = %handle.id,
                            error = %recover_err,
                            "health_recover failed"
                        );
                        Err(err)
                    }
                    Err(_) => {
                        tracing::warn!(
                            device_id = %handle.id,
                            timeout_ms = op_timeout.as_millis(),
                            "health_recover timed out"
                        );
                        Err(err)
                    }
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn run_targeted_op<T, F, Fut>(
        &self,
        target: Target,
        action: &'static str,
        op: F,
        on_success: impl FnOnce(&mut FleetState, &DeviceId, u64, &T),
    ) -> Result<T, PodraError>
    where
        F: Fn(DeviceHandle) -> Fut,
        Fut: Future<Output = Result<T, PodraError>>,
    {
        let acquired = self.acquire_target(&target, action).await?;
        let handle = acquired.handle;
        let device_generation = acquired.device_generation;
        let audit_guard = acquired
            .agent_ctx
            .map(|(lease_id, agent)| ActionAuditGuard {
                state: Arc::clone(&self.state),
                event_tx: self.event_tx.clone(),
                device_id: handle.id.clone(),
                lease_id,
                agent,
                action,
                completed: false,
            });

        let res = self
            .run_with_recovery(&handle, device_generation, || op(handle.clone()))
            .await;

        {
            let mut state = self.lock_state();
            if let Ok(ref value) = res {
                on_success(&mut state, &handle.id, device_generation, value);
            }
            if let Some(guard) = audit_guard {
                let status = res.as_ref().map(|_| ()).map_err(ToString::to_string);
                guard.finish(&mut state, &status);
            }
        }
        drop(acquired._op_guard);
        res
    }

    async fn release_device_lease(
        &self,
        lease_id: &LeaseId,
        trigger: ReleaseTrigger,
    ) -> Result<Option<DeviceId>, PodraError> {
        let (device_id, op_lock) = {
            let state = self.lock_state();
            let (device_id, dev) = state.resolve_lease_device(lease_id)?;
            // Reject agent release immediately during HumanTakeover without blocking on an
            // in-flight human operation holding `op_lock`. Post-lock checks remain below for
            // takeovers that start while this call awaits the lock.
            if trigger == ReleaseTrigger::Agent
                && let ManagedDeviceState::HumanTakeover {
                    paused_lease_id,
                    since_ms,
                    ..
                } = &dev.state
                && paused_lease_id == lease_id
            {
                return Err(PodraError::PausedByHuman {
                    device_id,
                    since_ms: *since_ms,
                });
            }
            (device_id, Arc::clone(&dev.op_lock))
        };

        let op_guard = op_lock.lock_owned().await;

        let ephemeral_handle = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            let Some(indexed_device_id) = state.lease_index.get(lease_id).cloned() else {
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            };
            if indexed_device_id != device_id {
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            }
            let Some(dev) = state.devices.get(&device_id) else {
                state.lease_index.remove(lease_id);
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            };

            let state_matches_lease = match &dev.state {
                ManagedDeviceState::AgentBound {
                    lease_id: active_id,
                    expires_at_ms,
                    ..
                } if active_id == lease_id => {
                    if trigger.only_if_expired() && now < *expires_at_ms {
                        return Ok(None);
                    }
                    true
                }
                ManagedDeviceState::HumanTakeover {
                    paused_lease_id,
                    since_ms,
                    ..
                } if paused_lease_id == lease_id => match trigger {
                    ReleaseTrigger::LeaseExpired => {
                        // Never reap a lease while a human actively holds takeover control.
                        return Ok(None);
                    }
                    ReleaseTrigger::Agent => {
                        return Err(PodraError::PausedByHuman {
                            device_id: device_id.clone(),
                            since_ms: *since_ms,
                        });
                    }
                    ReleaseTrigger::Force => true,
                },
                _ => false,
            };

            if !state_matches_lease {
                state.lease_index.remove(lease_id);
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            }

            if dev.ephemeral {
                // Keep device tracked and ports reserved while `terminate()` runs so a failed or
                // slow teardown cannot let a live process collide with a newly spawned clone.
                Some(dev.handle.clone())
            } else {
                let was_takeover = matches!(dev.state, ManagedDeviceState::HumanTakeover { .. });
                let notify = Arc::clone(&dev.takeover_notify);
                if let Some(dev_mut) = state.devices.get_mut(&device_id) {
                    dev_mut.state = ManagedDeviceState::Idle;
                }
                state.lease_index.remove(lease_id);
                state.emit_release_events(&self.event_tx, &device_id, was_takeover);
                drop(state);
                drop(op_guard);
                notify.notify_waiters();
                return Ok(Some(device_id));
            }
        };

        if let Some(handle) = ephemeral_handle {
            // Only release ports and emit DeviceRemoved once `terminate()` succeeds (or confirms gone).
            self.terminate_if_present(&handle).await?;

            let notify = {
                let mut state = self.lock_state();
                state.lease_index.remove(lease_id);
                let removed = state.devices.remove(&device_id);
                if let Some(removed_dev) = removed {
                    let was_takeover =
                        matches!(removed_dev.state, ManagedDeviceState::HumanTakeover { .. });
                    state.release_ports(&removed_dev.handle, removed_dev.reserved_ports);
                    state.emit_release_events(&self.event_tx, &device_id, was_takeover);
                    state.emit(
                        &self.event_tx,
                        FleetEventKind::DeviceRemoved {
                            device_id: device_id.clone(),
                            reason: trigger.removal_reason().to_owned(),
                        },
                    );
                    let notify = removed_dev.takeover_notify;
                    drop(removed_dev.op_lock);
                    state.prune_unused_op_locks();
                    Some(notify)
                } else {
                    None
                }
            };

            drop(op_guard);
            if let Some(notify) = notify {
                notify.notify_waiters();
            }
        }

        Ok(Some(device_id))
    }

    async fn resume_device_takeover(
        &self,
        device_id: &DeviceId,
        expected: Option<(u64, ResumeMode)>,
    ) -> Result<(), PodraError> {
        self.ensure_initial_discovery().await?;
        let op_lock = self.device_op_lock(device_id)?;
        let op_guard = op_lock.lock_owned().await;

        let notify = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            let (resumed_takeover_id, agent, public_state, notify) =
                {
                    let dev = state.devices.get_mut(device_id).ok_or_else(|| {
                        PodraError::DeviceNotFound {
                            device_id: device_id.clone(),
                        }
                    })?;
                    match &dev.state {
                        ManagedDeviceState::HumanTakeover {
                            takeover_id,
                            paused_lease_id,
                            agent,
                            remaining_ttl_ms,
                            human_claimed,
                            ..
                        } => {
                            if let Some((expected_id, mode)) = expected {
                                if expected_id != *takeover_id {
                                    return Err(PodraError::NotInHumanTakeover {
                                        device_id: device_id.clone(),
                                    });
                                }
                                if mode == ResumeMode::IfUnclaimed && *human_claimed {
                                    return Err(PodraError::TakeoverAlreadyClaimed {
                                        device_id: device_id.clone(),
                                        takeover_id: *takeover_id,
                                    });
                                }
                            }
                            let resumed_takeover_id = *takeover_id;
                            let lease_id = paused_lease_id.clone();
                            let agent = agent.clone();
                            let expires_at_ms = now.saturating_add((*remaining_ttl_ms).max(1));
                            dev.state = ManagedDeviceState::AgentBound {
                                lease_id,
                                agent: agent.clone(),
                                expires_at_ms,
                            };
                            (
                                resumed_takeover_id,
                                agent,
                                dev.state.to_public(),
                                Arc::clone(&dev.takeover_notify),
                            )
                        }
                        ManagedDeviceState::Idle | ManagedDeviceState::AgentBound { .. } => {
                            return Err(PodraError::NotInHumanTakeover {
                                device_id: device_id.clone(),
                            });
                        }
                    }
                };

            state.emit(
                &self.event_tx,
                FleetEventKind::TakeoverChanged {
                    device_id: device_id.clone(),
                    active: false,
                    agent: Some(agent),
                    since_ms: None,
                    takeover_id: Some(resumed_takeover_id),
                },
            );
            state.emit(
                &self.event_tx,
                FleetEventKind::LeaseChanged {
                    device_id: device_id.clone(),
                    state: public_state,
                },
            );
            notify
        };

        drop(op_guard);
        notify.notify_waiters();
        Ok(())
    }
}

#[async_trait]
impl<B: DeviceBackend + 'static> FleetControl for Fleet<B> {
    async fn spawn_idle_device(&self, spec: DeviceSpec) -> Result<DeviceSnapshot, PodraError> {
        spec.validate()?;
        self.ensure_initial_discovery().await?;

        let (spawned, reservation) = self.spawn_managed_clone(spec).await?;
        self.commit_spawned_device(spawned, reservation, false, |_state, managed| {
            managed.snapshot()
        })
        .await
    }

    async fn stop_idle_device(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.ensure_initial_discovery().await?;
        let op_lock = {
            let state = self.lock_state();
            let dev = state
                .devices
                .get(device_id)
                .ok_or_else(|| PodraError::DeviceNotFound {
                    device_id: device_id.clone(),
                })?;
            if dev.handle.kind == DeviceKind::AndroidUsb {
                return Err(PodraError::UnsupportedOnPhysicalDevice {
                    operation: "stop_idle_device".to_owned(),
                });
            }
            Arc::clone(&dev.op_lock)
        };

        let op_guard = op_lock.lock_owned().await;
        let handle = {
            let mut state = self.lock_state();
            state.expire_non_ephemeral_device(&self.event_tx, device_id, now_epoch_ms());
            let dev = state
                .devices
                .get(device_id)
                .ok_or_else(|| PodraError::DeviceNotFound {
                    device_id: device_id.clone(),
                })?;
            if dev.handle.kind == DeviceKind::AndroidUsb {
                return Err(PodraError::UnsupportedOnPhysicalDevice {
                    operation: "stop_idle_device".to_owned(),
                });
            }
            match &dev.state {
                ManagedDeviceState::Idle => dev.handle.clone(),
                ManagedDeviceState::AgentBound { .. } => {
                    return Err(PodraError::DeviceAlreadyLeased {
                        device_id: device_id.clone(),
                    });
                }
                ManagedDeviceState::HumanTakeover { since_ms, .. } => {
                    return Err(PodraError::PausedByHuman {
                        device_id: device_id.clone(),
                        since_ms: *since_ms,
                    });
                }
            }
        };

        self.terminate_if_present(&handle).await?;

        {
            let mut state = self.lock_state();
            if let Some(removed) = state.devices.remove(device_id) {
                state.release_ports(&removed.handle, removed.reserved_ports);
                state.emit(
                    &self.event_tx,
                    FleetEventKind::DeviceRemoved {
                        device_id: device_id.clone(),
                        reason: "stopped".to_owned(),
                    },
                );
                drop(removed.op_lock);
                state.prune_unused_op_locks();
            }
        }
        drop(op_guard);
        Ok(())
    }

    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        self.ensure_initial_discovery().await?;
        let mut state = self.lock_state();
        state.expire_idle_non_ephemeral_leases(&self.event_tx, now_epoch_ms());
        let mut devices: Vec<DeviceSnapshot> = state
            .devices
            .values()
            .map(ManagedDevice::snapshot)
            .collect();
        devices.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(devices)
    }

    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        let agent = req.agent.validate_and_normalize()?;
        req.spec.validate()?;
        self.ensure_initial_discovery().await?;
        let ttl_ms = self.resolve_ttl_ms(req.ttl_ms);
        if req.ephemeral {
            self.acquire_ephemeral(agent, req.spec, ttl_ms).await
        } else {
            self.acquire_existing_idle(agent, &req.spec, ttl_ms).await
        }
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.ensure_initial_discovery().await?;
        self.release_device_lease(lease_id, ReleaseTrigger::Agent)
            .await?;
        Ok(())
    }

    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.ensure_initial_discovery().await?;
        self.release_device_lease(lease_id, ReleaseTrigger::Force)
            .await?;
        Ok(())
    }

    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        let agent = agent.validate_and_normalize()?;
        self.ensure_initial_discovery().await?;
        let op_lock = self.device_op_lock(device_id)?;
        let op_guard = op_lock.lock_owned().await;

        let ttl_ms = self.resolve_ttl_ms(None);

        let expired_ephemeral_lease = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            state.expire_non_ephemeral_device(&self.event_tx, device_id, now);
            let expires_at_ms = now.saturating_add(ttl_ms);

            let expired_id = {
                let dev =
                    state
                        .devices
                        .get(device_id)
                        .ok_or_else(|| PodraError::DeviceNotFound {
                            device_id: device_id.clone(),
                        })?;
                match &dev.state {
                    ManagedDeviceState::Idle => None,
                    ManagedDeviceState::AgentBound {
                        lease_id: expired_id,
                        expires_at_ms: dev_expires_at_ms,
                        ..
                    } if dev.ephemeral && now >= *dev_expires_at_ms => Some(expired_id.clone()),
                    ManagedDeviceState::AgentBound { .. }
                    | ManagedDeviceState::HumanTakeover { .. } => {
                        return Err(PodraError::DeviceAlreadyLeased {
                            device_id: device_id.clone(),
                        });
                    }
                }
            };

            if let Some(expired_id) = expired_id {
                expired_id
            } else if let Some(lease) =
                state.bind_idle_device(&self.event_tx, device_id, agent, now, expires_at_ms)
            {
                return Ok(lease);
            } else {
                return Err(PodraError::DeviceNotFound {
                    device_id: device_id.clone(),
                });
            }
        };

        drop(op_guard);
        Err(self
            .reap_expired_ephemeral_and_not_found(device_id, &expired_ephemeral_lease)
            .await)
    }

    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        self.ensure_initial_discovery().await?;
        let op_lock = self.device_op_lock(device_id)?;
        let op_guard = op_lock.lock_owned().await;

        let expired_ephemeral_lease = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            state.expire_non_ephemeral_device(&self.event_tx, device_id, now);

            let outcome =
                {
                    let dev = state.devices.get_mut(device_id).ok_or_else(|| {
                        PodraError::DeviceNotFound {
                            device_id: device_id.clone(),
                        }
                    })?;
                    match &dev.state {
                        ManagedDeviceState::Idle => {
                            return Err(PodraError::DeviceNotLeased {
                                device_id: device_id.clone(),
                            });
                        }
                        ManagedDeviceState::HumanTakeover { .. } => {
                            return Err(PodraError::AlreadyInHumanTakeover {
                                device_id: device_id.clone(),
                            });
                        }
                        ManagedDeviceState::AgentBound {
                            lease_id,
                            expires_at_ms,
                            ..
                        } if now >= *expires_at_ms => Err(lease_id.clone()),
                        ManagedDeviceState::AgentBound {
                            lease_id,
                            agent,
                            expires_at_ms,
                        } => {
                            let paused_lease_id = lease_id.clone();
                            let agent = agent.clone();
                            let remaining_ttl_ms = expires_at_ms.saturating_sub(now);
                            Ok((paused_lease_id, agent, remaining_ttl_ms))
                        }
                    }
                };

            match outcome {
                Ok((paused_lease_id, agent, remaining_ttl_ms)) => {
                    state.next_takeover_id = state.next_takeover_id.saturating_add(1);
                    let takeover_id = state.next_takeover_id;
                    let public_state = {
                        let Some(dev) = state.devices.get_mut(device_id) else {
                            return Err(PodraError::DeviceNotFound {
                                device_id: device_id.clone(),
                            });
                        };
                        dev.state = ManagedDeviceState::HumanTakeover {
                            takeover_id,
                            paused_lease_id: paused_lease_id.clone(),
                            agent: agent.clone(),
                            since_ms: now,
                            remaining_ttl_ms,
                            human_claimed: false,
                        };
                        dev.state.to_public()
                    };
                    let ticket = TakeoverTicket {
                        device_id: device_id.clone(),
                        paused_lease_id,
                        agent,
                        since_ms: now,
                        takeover_id,
                    };
                    state.emit(
                        &self.event_tx,
                        FleetEventKind::TakeoverChanged {
                            device_id: device_id.clone(),
                            active: true,
                            agent: Some(ticket.agent.clone()),
                            since_ms: Some(ticket.since_ms),
                            takeover_id: Some(takeover_id),
                        },
                    );
                    state.emit(
                        &self.event_tx,
                        FleetEventKind::LeaseChanged {
                            device_id: device_id.clone(),
                            state: public_state,
                        },
                    );
                    return Ok(ticket);
                }
                Err(expired_id) => expired_id,
            }
        };

        drop(op_guard);
        Err(self
            .reap_expired_ephemeral_and_not_found(device_id, &expired_ephemeral_lease)
            .await)
    }

    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.resume_device_takeover(device_id, None).await
    }

    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError> {
        self.resume_device_takeover(device_id, Some((takeover_id, mode)))
            .await
    }

    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        op.validate()?;
        let action = op.op_name();
        self.run_targeted_op(
            target,
            action,
            |handle| {
                let op = op.clone();
                async move {
                    if let SnapshotOp::Save { ref name } = op {
                        let state = self.lock_state();
                        if let Some(dev) = state.devices.get(&handle.id)
                            && !dev.snapshots.iter().any(|existing| existing == name)
                            && dev.snapshots.len() >= MAX_SNAPSHOTS_PER_DEVICE
                        {
                            return Err(PodraError::InvalidInput {
                                message: format!(
                                    "device {} reached maximum {} tracked snapshots",
                                    handle.id, MAX_SNAPSHOTS_PER_DEVICE
                                ),
                            });
                        }
                    }
                    self.backend.snapshot(&handle, op).await
                }
            },
            |state, device_id, expected_gen, info| {
                if let Some(dev) = state.devices.get_mut(device_id)
                    && dev.generation == expected_gen
                {
                    if validate_device_metadata(
                        device_id,
                        &dev.name,
                        &dev.handle.serial,
                        &info.snapshots,
                    )
                    .is_ok()
                    {
                        dev.snapshots = info.snapshots.clone();
                    } else {
                        tracing::warn!(
                            %device_id,
                            "ignoring invalid snapshot list returned by backend"
                        );
                    }
                }
            },
        )
        .await
    }

    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        let action = op.op_name();
        self.run_targeted_op(
            target,
            action,
            |handle| {
                let op = op.clone();
                async move { self.backend.exec(&handle, op).await }
            },
            |_, _, _, _| {},
        )
        .await
    }

    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        Ok(self.event_tx.subscribe())
    }
}
