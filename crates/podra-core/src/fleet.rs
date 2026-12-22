use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Notify, OnceCell, broadcast, watch};

use crate::backend::{CloneSpec, DeviceBackend, DeviceHandle};
use crate::config::{FleetConfig, MemoryProbe, SystemMemoryProbe};
use crate::error::PodraError;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceKind, DeviceOp, DeviceOpResult, DeviceSnapshot,
    DeviceSpec, DeviceState, FleetEvent, FleetEventKind, Lease, LeaseId, SnapshotInfo, SnapshotOp,
    TakeoverTicket, Target, now_epoch_ms,
};

/// Seam 1: unified control-plane interface consumed by CLI, MCP, GUI, and daemon transport.
#[async_trait]
pub trait FleetControl: Send + Sync {
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError>;
    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError>;
    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError>;
    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError>;

    /// Pauses an agent-owned device and grants exclusive human control until [`Self::resume_agent`].
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError>;

    /// Hands a paused device back to its owning agent and unblocks any parked agent operations.
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError>;

    /// Executes a snapshot operation (lease-checked and takeover-aware for `Target::Lease`).
    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError>;

    /// Executes a device operation (lease-checked and takeover-aware for `Target::Lease`).
    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError>;

    /// Subscribes to the monotonically sequenced stream of [`FleetEvent`]s.
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError>;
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
        paused_lease_id: LeaseId,
        agent: AgentIdentity,
        since_ms: u64,
        remaining_ttl_ms: u64,
        expires_at_ms: u64,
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
                ..
            } => DeviceState::AgentBound {
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                expires_at_ms: *expires_at_ms,
            },
            Self::HumanTakeover {
                paused_lease_id,
                agent,
                since_ms,
                expires_at_ms,
                ..
            } => DeviceState::HumanTakeover {
                paused_lease_id: paused_lease_id.clone(),
                agent: agent.clone(),
                since_ms: *since_ms,
                expires_at_ms: *expires_at_ms,
            },
        }
    }
}

#[derive(Debug)]
struct ManagedDevice {
    handle: DeviceHandle,
    reserved_ports: Option<(u16, u16)>,
    name: String,
    api_level: Option<u32>,
    ephemeral: bool,
    snapshots: Vec<String>,
    state: ManagedDeviceState,
    takeover_notify: Arc<Notify>,
}

impl ManagedDevice {
    fn snapshot(&self) -> DeviceSnapshot {
        DeviceSnapshot {
            id: self.handle.id.clone(),
            kind: self.handle.kind,
            name: self.name.clone(),
            serial: self.handle.serial.clone(),
            api_level: self.api_level,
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
    used_console_ports: BTreeSet<u16>,
    used_grpc_ports: BTreeSet<u16>,
    in_flight_spawns: usize,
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

    fn allocate_port_pair(&mut self, config: &FleetConfig) -> Result<(u16, u16), PodraError> {
        for slot in 0..config.max_emulator_slots {
            let Some(offset) = slot.checked_mul(2) else {
                break;
            };
            let Some(console_port) = config.console_port_start.checked_add(offset) else {
                break;
            };
            let Some(grpc_port) = config.grpc_port_start.checked_add(offset) else {
                break;
            };
            if !self.used_console_ports.contains(&console_port)
                && !self.used_grpc_ports.contains(&grpc_port)
            {
                self.used_console_ports.insert(console_port);
                self.used_grpc_ports.insert(grpc_port);
                return Ok((console_port, grpc_port));
            }
        }
        Err(PodraError::NoAvailablePorts)
    }

    fn release_ports(&mut self, handle: &DeviceHandle, reserved: Option<(u16, u16)>) {
        if let Some((console_port, grpc_port)) = reserved {
            self.used_console_ports.remove(&console_port);
            self.used_grpc_ports.remove(&grpc_port);
        }
        if let Some(port) = handle.console_port {
            self.used_console_ports.remove(&port);
        }
        if let Some(port) = handle.grpc_port {
            self.used_grpc_ports.remove(&port);
        }
    }
}

struct SpawnReservation {
    state: Arc<Mutex<FleetState>>,
    console_port: u16,
    grpc_port: u16,
    committed: bool,
}

impl SpawnReservation {
    fn commit(mut self, state: &mut FleetState) {
        state.in_flight_spawns = state.in_flight_spawns.saturating_sub(1);
        self.committed = true;
    }
}

impl Drop for SpawnReservation {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.in_flight_spawns = state.in_flight_spawns.saturating_sub(1);
            state.used_console_ports.remove(&self.console_port);
            state.used_grpc_ports.remove(&self.grpc_port);
        }
    }
}

/// Holds allocated emulator ports while `DeviceBackend::terminate` is running so
/// concurrent `acquire` calls cannot collide with a shutting-down process.
struct PortReleaseGuard {
    state: Arc<Mutex<FleetState>>,
    handle: DeviceHandle,
    reserved_ports: Option<(u16, u16)>,
    released: bool,
}

impl PortReleaseGuard {
    fn release_now(mut self, state: &mut FleetState) {
        state.release_ports(&self.handle, self.reserved_ports);
        self.released = true;
    }
}

impl Drop for PortReleaseGuard {
    fn drop(&mut self) {
        if !self.released {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.release_ports(&self.handle, self.reserved_ports);
        }
    }
}

/// Deep control-plane module managing devices, leases, takeover barriers, RAM floors, and events.
pub struct Fleet<B: DeviceBackend> {
    backend: Arc<B>,
    config: FleetConfig,
    memory_probe: Arc<dyn MemoryProbe>,
    state: Arc<Mutex<FleetState>>,
    event_tx: broadcast::Sender<FleetEvent>,
    initial_discovery: OnceCell<()>,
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
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, FleetState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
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

    /// Reconciles pre-existing discovered devices (e.g., USB phones) from the backend,
    /// adding newly connected devices and removing detached non-ephemeral devices.
    pub async fn refresh_devices(&self) -> Result<(), PodraError> {
        let discovered = self.backend.discover().await?;
        let discovered_ids: HashSet<DeviceId> =
            discovered.iter().map(|d| d.handle.id.clone()).collect();

        let notifies_to_wake: Vec<Arc<Notify>> = {
            let mut state = self.lock_state();
            for dev in discovered {
                let id = dev.handle.id.clone();
                if state.devices.contains_key(&id) {
                    continue;
                }
                if let Some(port) = dev.handle.console_port {
                    state.used_console_ports.insert(port);
                }
                if let Some(port) = dev.handle.grpc_port {
                    state.used_grpc_ports.insert(port);
                }
                let managed = ManagedDevice {
                    handle: dev.handle,
                    reserved_ports: None,
                    name: dev.name,
                    api_level: dev.api_level,
                    ephemeral: false,
                    snapshots: dev.snapshots,
                    state: ManagedDeviceState::Idle,
                    takeover_notify: Arc::new(Notify::new()),
                };
                let snap = managed.snapshot();
                state.devices.insert(id, managed);
                state.emit(&self.event_tx, FleetEventKind::DeviceAdded { device: snap });
            }

            let mut detached_ids: Vec<DeviceId> = state
                .devices
                .iter()
                .filter(|(id, dev)| !dev.ephemeral && !discovered_ids.contains(*id))
                .map(|(id, _)| id.clone())
                .collect();
            detached_ids.sort();

            let mut notifies = Vec::new();
            for device_id in detached_ids {
                let Some(removed) = state.devices.remove(&device_id) else {
                    continue;
                };
                state.release_ports(&removed.handle, removed.reserved_ports);

                match &removed.state {
                    ManagedDeviceState::Idle => {}
                    ManagedDeviceState::AgentBound { lease_id, .. } => {
                        state.lease_index.remove(lease_id);
                        state.emit(
                            &self.event_tx,
                            FleetEventKind::LeaseChanged {
                                device_id: device_id.clone(),
                                state: DeviceState::Idle,
                            },
                        );
                    }
                    ManagedDeviceState::HumanTakeover {
                        paused_lease_id, ..
                    } => {
                        state.lease_index.remove(paused_lease_id);
                        state.emit(
                            &self.event_tx,
                            FleetEventKind::TakeoverChanged {
                                device_id: device_id.clone(),
                                active: false,
                                agent: None,
                                since_ms: None,
                            },
                        );
                        state.emit(
                            &self.event_tx,
                            FleetEventKind::LeaseChanged {
                                device_id: device_id.clone(),
                                state: DeviceState::Idle,
                            },
                        );
                        notifies.push(removed.takeover_notify);
                    }
                }

                state.emit(
                    &self.event_tx,
                    FleetEventKind::DeviceRemoved {
                        device_id,
                        reason: "disconnected".to_owned(),
                    },
                );
            }
            notifies
        };

        for notify in notifies_to_wake {
            notify.notify_waiters();
        }
        Ok(())
    }

    /// Reaps any expired leases (terminating ephemeral clones and freeing idle non-ephemeral devices).
    ///
    /// Devices currently in `HumanTakeover` are not reaped while a human is actively in control.
    pub async fn reap_expired_leases(&self) -> Result<Vec<DeviceId>, PodraError> {
        let expired_leases: Vec<LeaseId> = {
            let state = self.lock_state();
            let now = now_epoch_ms();
            state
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
                .collect()
        };

        let mut reaped = Vec::new();
        let mut first_err: Option<PodraError> = None;

        for lease_id in expired_leases {
            match self
                .release_device_lease(&lease_id, "lease_expired", true)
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

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(reaped)
    }

    /// Spawns a background task that periodically invokes [`Self::reap_expired_leases`].
    pub fn spawn_ttl_reaper(
        self: &Arc<Self>,
        interval: Duration,
        mut shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let fleet = Arc::clone(self);
        tokio::spawn(async move {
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

    async fn acquire_ephemeral(
        &self,
        agent: AgentIdentity,
        spec: DeviceSpec,
        ttl_ms: u64,
    ) -> Result<Lease, PodraError> {
        if spec.kind == Some(DeviceKind::AndroidUsb) {
            return Err(PodraError::UnsupportedOnPhysicalDevice {
                operation: "spawn_clone".to_owned(),
            });
        }

        let reservation = {
            let mut state = self.lock_state();
            let raw_available = self.memory_probe.available_bytes();
            let in_flight_reserved = (state.in_flight_spawns as u64)
                .saturating_mul(self.config.clone_ram_estimate_bytes);
            let projected_available = raw_available.saturating_sub(in_flight_reserved);
            let required_bytes = self
                .config
                .host_ram_floor_bytes
                .saturating_add(self.config.clone_ram_estimate_bytes);

            if projected_available < required_bytes {
                return Err(PodraError::InsufficientHostMemory {
                    available_bytes: projected_available,
                    required_bytes,
                });
            }

            let (console_port, grpc_port) = state.allocate_port_pair(&self.config)?;
            state.in_flight_spawns = state.in_flight_spawns.saturating_add(1);
            SpawnReservation {
                state: Arc::clone(&self.state),
                console_port,
                grpc_port,
                committed: false,
            }
        };

        let clone_spec = CloneSpec {
            avd_name: spec.avd_name,
            api_level: spec.api_level,
            snapshot_name: spec.snapshot_name,
            console_port: reservation.console_port,
            grpc_port: reservation.grpc_port,
        };

        let spawned = self.backend.spawn_clone(clone_spec).await?;
        let reserved_ports = (reservation.console_port, reservation.grpc_port);
        let device_id = spawned.handle.id.clone();

        let duplicate_handle = {
            let mut state = self.lock_state();
            if state.devices.contains_key(&device_id) {
                Some(spawned.handle.clone())
            } else {
                let now = now_epoch_ms();
                let expires_at_ms = now.saturating_add(ttl_ms);
                let lease_id = LeaseId::generate();
                let lease = Lease {
                    id: lease_id.clone(),
                    device_id: spawned.handle.id.clone(),
                    serial: spawned.handle.serial.clone(),
                    kind: spawned.handle.kind,
                    agent: agent.clone(),
                    ephemeral: true,
                    acquired_at_ms: now,
                    expires_at_ms,
                };

                reservation.commit(&mut state);
                let managed = ManagedDevice {
                    handle: spawned.handle,
                    reserved_ports: Some(reserved_ports),
                    name: spawned.name,
                    api_level: spawned.api_level,
                    ephemeral: true,
                    snapshots: spawned.snapshots,
                    state: ManagedDeviceState::AgentBound {
                        lease_id: lease_id.clone(),
                        agent,
                        expires_at_ms,
                    },
                    takeover_notify: Arc::new(Notify::new()),
                };
                let snapshot = managed.snapshot();
                let public_state = snapshot.state.clone();
                state.devices.insert(device_id.clone(), managed);
                state.lease_index.insert(lease_id, device_id.clone());
                state.emit(
                    &self.event_tx,
                    FleetEventKind::DeviceAdded { device: snapshot },
                );
                state.emit(
                    &self.event_tx,
                    FleetEventKind::LeaseChanged {
                        device_id,
                        state: public_state,
                    },
                );
                return Ok(lease);
            }
        };

        // Backend returned a colliding DeviceId: drop reservation (rolling back ports & RAM)
        // and attempt to terminate the stray clone.
        drop(reservation);
        if let Some(handle) = duplicate_handle {
            let _ = self.backend.terminate(&handle).await;
        }
        Err(PodraError::Backend {
            message: format!("backend returned duplicate device id: {device_id}"),
        })
    }

    fn acquire_existing_idle(
        &self,
        agent: AgentIdentity,
        spec: &DeviceSpec,
        ttl_ms: u64,
    ) -> Result<Lease, PodraError> {
        let mut state = self.lock_state();
        let mut candidate_ids: Vec<DeviceId> = state
            .devices
            .iter()
            .filter(|(_, dev)| {
                matches!(dev.state, ManagedDeviceState::Idle) && dev.matches_spec(spec)
            })
            .map(|(id, _)| id.clone())
            .collect();
        candidate_ids.sort();
        let Some(device_id) = candidate_ids.into_iter().next() else {
            return Err(PodraError::NoAvailableDevice);
        };
        let now = now_epoch_ms();
        let expires_at_ms = now.saturating_add(ttl_ms);
        let lease_id = LeaseId::generate();

        let (lease, public_state) = {
            let Some(dev) = state.devices.get_mut(&device_id) else {
                return Err(PodraError::NoAvailableDevice);
            };
            dev.state = ManagedDeviceState::AgentBound {
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                expires_at_ms,
            };
            let lease = Lease {
                id: lease_id.clone(),
                device_id: dev.handle.id.clone(),
                serial: dev.handle.serial.clone(),
                kind: dev.handle.kind,
                agent,
                ephemeral: dev.ephemeral,
                acquired_at_ms: now,
                expires_at_ms,
            };
            (lease, dev.state.to_public())
        };
        state.lease_index.insert(lease_id, device_id.clone());
        state.emit(
            &self.event_tx,
            FleetEventKind::LeaseChanged {
                device_id,
                state: public_state,
            },
        );
        Ok(lease)
    }

    async fn resolve_target(
        &self,
        target: &Target,
    ) -> Result<(DeviceHandle, Option<(LeaseId, AgentIdentity)>), PodraError> {
        self.ensure_initial_discovery().await?;
        match target {
            Target::Human(device_id) => {
                let state = self.lock_state();
                let dev =
                    state
                        .devices
                        .get(device_id)
                        .ok_or_else(|| PodraError::DeviceNotFound {
                            device_id: device_id.clone(),
                        })?;
                Ok((dev.handle.clone(), None))
            }
            Target::Lease(lease_id) => self.resolve_lease_target(lease_id).await,
        }
    }

    fn inspect_lease_state(&self, lease_id: &LeaseId) -> Result<LeaseInspect, PodraError> {
        let state = self.lock_state();
        let Some(device_id) = state.lease_index.get(lease_id) else {
            return Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            });
        };
        let Some(dev) = state.devices.get(device_id) else {
            return Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            });
        };
        match &dev.state {
            ManagedDeviceState::AgentBound {
                lease_id: active_id,
                agent,
                expires_at_ms,
            } if active_id == lease_id => {
                if now_epoch_ms() >= *expires_at_ms {
                    return Err(PodraError::InvalidLease {
                        lease_id: lease_id.clone(),
                    });
                }
                Ok(LeaseInspect::Ready {
                    handle: dev.handle.clone(),
                    agent: agent.clone(),
                })
            }
            ManagedDeviceState::HumanTakeover {
                paused_lease_id,
                since_ms,
                ..
            } if paused_lease_id == lease_id => Ok(LeaseInspect::Paused {
                notify: Arc::clone(&dev.takeover_notify),
                device_id: device_id.clone(),
                since_ms: *since_ms,
            }),
            _ => Err(PodraError::InvalidLease {
                lease_id: lease_id.clone(),
            }),
        }
    }

    async fn resolve_lease_target(
        &self,
        lease_id: &LeaseId,
    ) -> Result<(DeviceHandle, Option<(LeaseId, AgentIdentity)>), PodraError> {
        let deadline = tokio::time::Instant::now() + self.config.takeover_wait_timeout;
        loop {
            match self.inspect_lease_state(lease_id)? {
                LeaseInspect::Ready { handle, agent } => {
                    return Ok((handle, Some((lease_id.clone(), agent))));
                }
                LeaseInspect::Paused {
                    notify,
                    device_id,
                    since_ms,
                } => {
                    // Register waiter BEFORE re-checking state to eliminate lost-wakeup races.
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();

                    match self.inspect_lease_state(lease_id)? {
                        LeaseInspect::Ready { handle, agent } => {
                            return Ok((handle, Some((lease_id.clone(), agent))));
                        }
                        LeaseInspect::Paused { .. } => {
                            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                                return Err(PodraError::PausedByHuman {
                                    device_id,
                                    since_ms,
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    fn emit_agent_started(
        &self,
        device_id: &DeviceId,
        lease_id: &LeaseId,
        agent: &AgentIdentity,
        action: &str,
    ) {
        let mut state = self.lock_state();
        state.emit(
            &self.event_tx,
            FleetEventKind::AgentActionStarted {
                device_id: device_id.clone(),
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                action: action.to_owned(),
            },
        );
    }

    fn emit_agent_finished(
        &self,
        device_id: &DeviceId,
        lease_id: &LeaseId,
        agent: &AgentIdentity,
        action: &str,
        result: Result<(), &PodraError>,
    ) {
        let mut state = self.lock_state();
        state.emit(
            &self.event_tx,
            FleetEventKind::AgentActionFinished {
                device_id: device_id.clone(),
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                action: action.to_owned(),
                succeeded: result.is_ok(),
                error: result.err().map(ToString::to_string),
            },
        );
    }

    async fn release_device_lease(
        &self,
        lease_id: &LeaseId,
        reason: &str,
        only_if_expired: bool,
    ) -> Result<Option<DeviceId>, PodraError> {
        let (device_id, terminate_ctx, notify) = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            let Some(device_id) = state.lease_index.get(lease_id).cloned() else {
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            };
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
                    if only_if_expired && now < *expires_at_ms {
                        return Ok(None);
                    }
                    true
                }
                ManagedDeviceState::HumanTakeover {
                    paused_lease_id, ..
                } if paused_lease_id == lease_id => {
                    if only_if_expired {
                        // Never reap a lease while a human actively holds takeover control.
                        return Ok(None);
                    }
                    true
                }
                _ => false,
            };

            if !state_matches_lease {
                state.lease_index.remove(lease_id);
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            }

            state.lease_index.remove(lease_id);
            let Some(dev) = state.devices.get_mut(&device_id) else {
                return Err(PodraError::InvalidLease {
                    lease_id: lease_id.clone(),
                });
            };

            let was_takeover = matches!(dev.state, ManagedDeviceState::HumanTakeover { .. });
            let notify = Arc::clone(&dev.takeover_notify);
            let ephemeral = dev.ephemeral;

            dev.state = ManagedDeviceState::Idle;
            if was_takeover {
                state.emit(
                    &self.event_tx,
                    FleetEventKind::TakeoverChanged {
                        device_id: device_id.clone(),
                        active: false,
                        agent: None,
                        since_ms: None,
                    },
                );
            }
            state.emit(
                &self.event_tx,
                FleetEventKind::LeaseChanged {
                    device_id: device_id.clone(),
                    state: DeviceState::Idle,
                },
            );

            // For ephemeral clones, remove from `devices` immediately so no new caller can bind it,
            // but keep its ports reserved via `PortReleaseGuard` and defer `DeviceRemoved` until
            // `backend.terminate()` finishes.
            let terminate_ctx = if ephemeral {
                state.devices.remove(&device_id).map(|removed_dev| {
                    let guard = PortReleaseGuard {
                        state: Arc::clone(&self.state),
                        handle: removed_dev.handle.clone(),
                        reserved_ports: removed_dev.reserved_ports,
                        released: false,
                    };
                    (removed_dev.handle, guard)
                })
            } else {
                None
            };

            (device_id, terminate_ctx, notify)
        };

        notify.notify_waiters();

        if let Some((handle, port_guard)) = terminate_ctx {
            let term_res = self.backend.terminate(&handle).await;
            {
                let mut state = self.lock_state();
                port_guard.release_now(&mut state);
                state.emit(
                    &self.event_tx,
                    FleetEventKind::DeviceRemoved {
                        device_id: device_id.clone(),
                        reason: reason.to_owned(),
                    },
                );
            }
            term_res?;
        }

        Ok(Some(device_id))
    }
}

enum LeaseInspect {
    Ready {
        handle: DeviceHandle,
        agent: AgentIdentity,
    },
    Paused {
        notify: Arc<Notify>,
        device_id: DeviceId,
        since_ms: u64,
    },
}

#[async_trait]
impl<B: DeviceBackend + 'static> FleetControl for Fleet<B> {
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        self.ensure_initial_discovery().await?;
        let state = self.lock_state();
        let mut devices: Vec<DeviceSnapshot> = state
            .devices
            .values()
            .map(ManagedDevice::snapshot)
            .collect();
        devices.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(devices)
    }

    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        self.ensure_initial_discovery().await?;
        let agent = req.agent.normalized();
        let ttl_ms = self.resolve_ttl_ms(req.ttl_ms);
        if req.ephemeral {
            self.acquire_ephemeral(agent, req.spec, ttl_ms).await
        } else {
            self.acquire_existing_idle(agent, &req.spec, ttl_ms)
        }
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.ensure_initial_discovery().await?;
        self.release_device_lease(lease_id, "released", false)
            .await?;
        Ok(())
    }

    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        self.ensure_initial_discovery().await?;
        let agent = agent.normalized();
        let ttl_ms = self.resolve_ttl_ms(None);
        let lease_id = LeaseId::generate();

        let mut state = self.lock_state();
        let now = now_epoch_ms();
        let expires_at_ms = now.saturating_add(ttl_ms);
        let (lease, public_state) = {
            let dev =
                state
                    .devices
                    .get_mut(device_id)
                    .ok_or_else(|| PodraError::DeviceNotFound {
                        device_id: device_id.clone(),
                    })?;
            if !matches!(dev.state, ManagedDeviceState::Idle) {
                return Err(PodraError::DeviceAlreadyLeased {
                    device_id: device_id.clone(),
                });
            }
            dev.state = ManagedDeviceState::AgentBound {
                lease_id: lease_id.clone(),
                agent: agent.clone(),
                expires_at_ms,
            };
            let lease = Lease {
                id: lease_id.clone(),
                device_id: dev.handle.id.clone(),
                serial: dev.handle.serial.clone(),
                kind: dev.handle.kind,
                agent,
                ephemeral: dev.ephemeral,
                acquired_at_ms: now,
                expires_at_ms,
            };
            (lease, dev.state.to_public())
        };

        state.lease_index.insert(lease_id, device_id.clone());
        state.emit(
            &self.event_tx,
            FleetEventKind::LeaseChanged {
                device_id: device_id.clone(),
                state: public_state,
            },
        );
        Ok(lease)
    }

    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        self.ensure_initial_discovery().await?;
        let mut state = self.lock_state();
        let now = now_epoch_ms();
        let (ticket, public_state) = {
            let dev =
                state
                    .devices
                    .get_mut(device_id)
                    .ok_or_else(|| PodraError::DeviceNotFound {
                        device_id: device_id.clone(),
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
                    agent,
                    expires_at_ms,
                } => {
                    if now >= *expires_at_ms {
                        return Err(PodraError::DeviceNotLeased {
                            device_id: device_id.clone(),
                        });
                    }
                    let paused_lease_id = lease_id.clone();
                    let agent = agent.clone();
                    let remaining_ttl_ms = expires_at_ms.saturating_sub(now);
                    let orig_expires_at_ms = *expires_at_ms;
                    dev.state = ManagedDeviceState::HumanTakeover {
                        paused_lease_id: paused_lease_id.clone(),
                        agent: agent.clone(),
                        since_ms: now,
                        remaining_ttl_ms,
                        expires_at_ms: orig_expires_at_ms,
                    };
                    let ticket = TakeoverTicket {
                        device_id: device_id.clone(),
                        paused_lease_id,
                        agent,
                        since_ms: now,
                    };
                    (ticket, dev.state.to_public())
                }
            }
        };

        state.emit(
            &self.event_tx,
            FleetEventKind::TakeoverChanged {
                device_id: device_id.clone(),
                active: true,
                agent: Some(ticket.agent.clone()),
                since_ms: Some(ticket.since_ms),
            },
        );
        state.emit(
            &self.event_tx,
            FleetEventKind::LeaseChanged {
                device_id: device_id.clone(),
                state: public_state,
            },
        );
        Ok(ticket)
    }

    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.ensure_initial_discovery().await?;
        let notify = {
            let mut state = self.lock_state();
            let now = now_epoch_ms();
            let (agent, public_state, notify) =
                {
                    let dev = state.devices.get_mut(device_id).ok_or_else(|| {
                        PodraError::DeviceNotFound {
                            device_id: device_id.clone(),
                        }
                    })?;
                    match &dev.state {
                        ManagedDeviceState::HumanTakeover {
                            paused_lease_id,
                            agent,
                            remaining_ttl_ms,
                            ..
                        } => {
                            let lease_id = paused_lease_id.clone();
                            let agent = agent.clone();
                            let expires_at_ms = now.saturating_add((*remaining_ttl_ms).max(1));
                            dev.state = ManagedDeviceState::AgentBound {
                                lease_id,
                                agent: agent.clone(),
                                expires_at_ms,
                            };
                            (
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

        notify.notify_waiters();
        Ok(())
    }

    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        let (handle, agent_ctx) = self.resolve_target(&target).await?;
        let action = op.op_name();
        if let Some((ref lease_id, ref agent)) = agent_ctx {
            self.emit_agent_started(&handle.id, lease_id, agent, action);
        }

        let res = self.backend.snapshot(&handle, op).await;

        if let Ok(ref info) = res {
            let mut state = self.lock_state();
            if let Some(dev) = state.devices.get_mut(&handle.id) {
                dev.snapshots = info.snapshots.clone();
            }
        }
        if let Some((ref lease_id, ref agent)) = agent_ctx {
            self.emit_agent_finished(
                &handle.id,
                lease_id,
                agent,
                action,
                res.as_ref().map(|_| ()),
            );
        }
        res
    }

    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        let (handle, agent_ctx) = self.resolve_target(&target).await?;
        let action = op.op_name();
        if let Some((ref lease_id, ref agent)) = agent_ctx {
            self.emit_agent_started(&handle.id, lease_id, agent, action);
        }

        let res = self.backend.exec(&handle, op).await;

        if let Some((ref lease_id, ref agent)) = agent_ctx {
            self.emit_agent_finished(
                &handle.id,
                lease_id,
                agent,
                action,
                res.as_ref().map(|_| ()),
            );
        }
        res
    }

    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        Ok(self.event_tx.subscribe())
    }
}
