# Podra — Deep-Module Codebase Architecture

This document defines the module architecture, seams, interfaces, and test strategy for **Podra** (`podra-core`, `podra-cli`, `podra-app`).

It follows the **deep-module vocabulary** strictly:
- **Module**: an interface paired with an implementation.
- **Interface**: every fact a caller must know (types, invariants, ordering constraints, error modes, configuration, performance).
- **Seam**: the location where an interface lives so behaviour can be swapped without editing callers.
- **Adapter**: a concrete implementation filling a slot at a seam.
- **Depth / Leverage / Locality**: large behaviour behind a small interface, concentrating change and verification in one place.

---

## 1. Core Seam Decisions

Before locking the module graph, two structural decisions were evaluated against **depth**, **locality**, and **seam discipline** (*"one adapter is a hypothetical seam; two adapters is a real one"*).

### Decision 1: Control-Plane Shape Inside `podra-core`

| Dimension | Option A: Shallow Split (`DeviceManager`, `LeaseManager`, `SnapshotManager`, `PortAllocator`) | Option B (Chosen): Deep Unified `Fleet` Module |
|---|---|---|
| **Interface surface** | 4 separate interfaces; callers must coordinate port allocation → emulator spawn → lease acquisition → snapshot rollback → RAM check in the right order. | **1 interface (`FleetControl`)** with cohesive domain operations (`list_devices`, `acquire`, `release`, `bind_agent`, `pause_for_human`, `resume_agent`, `snapshot`, `exec`, `subscribe`). |
| **Deletion test** | Deleting `LeaseManager` pushes lock checks into CLI, MCP, and GUI; deleting `PortAllocator` scatters port math across callers. | Deleting `Fleet` forces every frontend (`podra-cli`, `podra mcp`, `podra-app`) to re-implement takeover parking, RAM floors, zombie sweeping, and event fan-out. |
| **Locality** | A bug in "human pauses agent while snapshot restore is mid-flight" spans 3 modules. | All lease, takeover barrier, RAM-floor, and snapshot invariants live in **one** module and are verified through **one** interface. |

**Decision**: Adopt **Option B (`Fleet`)**. Port allocation, RAM-floor enforcement, TTL reaping, QCOW2 lock sweeping, and the `HumanTakeover` parking barrier are **internal implementation details** of `Fleet`, never exposed on its interface.

### Decision 2: Device Lifecycle vs. Live Video Streaming Seam

| Dimension | Option A: Single Monolithic `DeviceBackend` (lifecycle + ADB + video frames) | Option B (Chosen): Two Orthogonal Real Seams (`DeviceBackend` + `FrameSource`) |
|---|---|---|
| **Real adapters** | Conflates two independent axes of variation (device lifecycle vs. pixel transport). | **`DeviceBackend`** has 4 real adapters (`AndroidEmulator`, `AndroidUsb`, v0.2 `IosSimulator`, `FakeDeviceBackend`). **`FrameSource`** has 3 real adapters (`ScrcpyVideoToolbox`, `EmulatorGrpcFrame`, `FakeFrameSource`). |
| **Headless isolation** | Forces `podra-cli` / `podra mcp` to depend on video decoding types. | Headless CLI/MCP never pulls VideoToolbox or GPUI. |
| **Backend swap** | Switching emulators from `scrcpy-server` to gRPC v37+ touches AVD boot/QCOW2 code. | Swapping emulator streaming backend changes **only** which `FrameSource` adapter is bound, with zero edits to `AndroidEmulatorAdapter` or `Fleet`. |

**Decision**: Adopt **Option B**. Lifecycle/control (`DeviceBackend`) and live pixel+input streaming (`FrameSource`) are separate real seams.

---

## 2. Module Map & Seams

```mermaid
flowchart TB
    subgraph Frontends["Thin Frontends (Zero Business Logic)"]
        CLI["podra-cli (CLI commands)"]
        MCP["podra mcp (rmcp stdio adapter)"]
        APP["podra-app (GPUI Device Wall + Agent Dock)"]
    end

    S1{{"Seam 1: FleetControl (Port)"}}
    IPC["DaemonClient / DaemonServer Adapter (~/.podra/daemon.sock)"]

    subgraph Core["podra-core Deep Modules"]
        FLEET["Fleet Module (Pool, Leases, Takeover Barrier, Snapshots, RAM Floor, Sweeper)"]
        BOOT["SdkBootstrap Module (Zero-JDK XML Download, EULA, AVD Synthesis, Golden Snap)"]
    end

    S2{{"Seam 2: DeviceBackend (Port)"}}
    EMU["AndroidEmulatorAdapter (QCOW2 + Per-PID JWKS gRPC + ADB)"]
    USB["AndroidUsbAdapter (adb_client + Ghost/Offline Recovery)"]
    IOS["IosSimulatorAdapter (v0.2: xcrun simctl)"]
    FAKE_D["FakeDeviceBackend (Test Adapter)"]

    S3{{"Seam 3: FrameSource (Port)"}}
    SCR["ScrcpyVideoToolboxAdapter (H.264 -> 420f CVPixelBuffer + Control Socket)"]
    GRPC_F["EmulatorGrpcFrameAdapter (v37+ Fallback)"]
    FAKE_F["FakeFrameSource (Synthetic Frames for UI Tests)"]

    CLI --> S1
    MCP --> S1
    APP --> S1
    S1 --> IPC
    IPC --> FLEET
    S1 -. "In-Process (Tests)" .-> FLEET

    FLEET --> BOOT
    FLEET --> S2
    S2 --> EMU
    S2 --> USB
    S2 --> IOS
    S2 --> FAKE_D

    APP --> S3
    S3 --> SCR
    S3 --> GRPC_F
    S3 --> FAKE_F
```

---

## 3. Deep Module Specifications

### Module 1: `Fleet` (Seam 1: `FleetControl`)

**Role**: The single control-plane module. Every frontend (`podra-cli`, `podra mcp`, `podra-app`) interacts with Podra exclusively through `FleetControl`.

```rust
#[async_trait]
pub trait FleetControl: Send + Sync {
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError>;
    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError>;
    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError>;
    async fn bind_agent(&self, agent: AgentIdentity, device_id: &DeviceId) -> Result<Lease, PodraError>;

    // Human-in-the-Loop Takeover
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError>;
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError>;

    // Snapshot & Device Operations (lease-checked + takeover-aware)
    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError>;
    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError>;

    // Real-time event stream for Agent Dock & Device Wall
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError>;
}
```

**Interface Contract (Invariants, Ordering, Error Modes, Performance)**:
1. **Single-owner lease invariant**: A device is in exactly one state: `Idle`, `AgentBound { lease_id, agent, expires_at_ms }`, or `HumanTakeover { paused_lease_id, agent, since_ms }`. Remaining lease TTL is held privately while paused and resumes upon `resume_agent`.
2. **Takeover barrier & human guard invariant**: When `exec` or `snapshot` arrives with `Target::Lease(lease_id)` while that device is in `HumanTakeover`, `Fleet` emits `AgentActionParked` and **parks** the call on an internal `tokio::sync::Notify` until `resume_agent` fires or `takeover_wait_timeout` elapses (returning `PodraError::PausedByHuman { device_id, since_ms }`). Human operations (`Target::Human(device_id)`) are permitted on `Idle` and `HumanTakeover` devices and rejected with `PodraError::DeviceAlreadyLeased` while `AgentBound` (the human must call `pause_for_human` first). Per-device operation serialization prevents mid-flight backend overlap and event-order inversion.
3. **Ephemeral cleanup invariant**: Releasing an ephemeral clone or expiring its TTL terminates the clone via `DeviceBackend::terminate`; only once `terminate` succeeds does `Fleet` release allocated ports and emit `LeaseChanged(Idle)` followed by `DeviceRemoved`. If `terminate` fails, allocated ports stay reserved and `DeviceRemoved` is not emitted so a live process cannot collide with a new clone.
4. **RAM-floor invariant**: `acquire` probes host available memory (via an injectable `MemoryProbe`, outside synchronous locks) against `config.host_ram_floor_bytes` plus in-flight clone reservations before spawning a new clone, failing fast with `PodraError::InsufficientHostMemory`.
5. **Single-retry offline recovery invariant**: When `DeviceBackend::exec` or `DeviceBackend::snapshot` fails with a recoverable offline error (`PodraError::DeviceOffline`), `Fleet` invokes `DeviceBackend::health_recover` once and retries the operation once if `Healthy`/`Recovered`.
6. **Audit event ordering**: Every state transition, parked call, and `exec`/`snapshot` call emits a strictly monotonically sequenced `FleetEvent` (`seq: u64`) covering `DeviceAdded`, `DeviceRemoved`, `LeaseChanged`, `TakeoverChanged`, `AgentActionParked`, `AgentActionStarted`, and `AgentActionFinished`.

**Hidden Behind the Seam**:
- Dynamic ADB console port (`5554, 5556, ...`) and gRPC port (`8554, 8556, ...`) allocation with cross-role collision checks and orphan duplicate-clone cleanup tracking.
- Bounded metadata validation (`AgentIdentity`, `DeviceSpec`, `SnapshotOp`) ensuring committed state stays within daemon frame bounds.
- In-flight spawn RAM reservation and cancel-safe port rollback on failure.
- Background, explicit, and opportunistic TTL lease reaping (`reap_expired_leases`).
- Per-`DeviceId` async operation serialization (`op_lock`) preserved across disconnect/reconnect cycles with per-record generation guards, plus `tokio::sync::Notify` takeover barriers with lost-wakeup-free waiter registration.
- Startup QCOW2 lock & zombie-process sweeping (delivered with the real QEMU/ADB adapters in PR #2).
- Unix domain socket JSON-RPC transport (`DaemonServer` / `DaemonClient`) implementing `FleetControl` transparently across process boundaries, with same-UID peer credential verification (`0o600` socket / `0o700` dir / `peer_cred`), per-path `flock` + inode-verified socket ownership, lease response-overflow compensation, and explicit subscription closure on upstream lag.

---

### Module 2: `SdkBootstrap` (Planned PR #2)

**Role**: Deep module guaranteeing a working, zero-JDK Android SDK + golden `arm64-v8a` Quick Boot AVD (or seamlessly adopting an existing `ANDROID_HOME`).

- **Idempotency**: Performs zero downloads when an existing valid `ANDROID_HOME` or `~/.podra/sdk` already satisfies `SdkSpec`.
- **Zero-JDK guarantee**: Never invokes `sdkmanager`, `avdmanager`, or `java`.
- **Integrity & Licensing**: Refuses to extract archives whose SHA-256 fails or without explicit Google license consent.

---

### Module 3: `DeviceBackend` (Seam 2)

**Role**: Narrow execution seam translating logical device operations into platform-specific runtime calls.

```rust
#[async_trait]
pub trait DeviceBackend: Send + Sync {
    async fn discover(&self) -> Result<Vec<DiscoveredDevice>, PodraError>;
    async fn spawn_clone(&self, spec: CloneSpec) -> Result<SpawnedDevice, PodraError>;
    async fn terminate(&self, handle: &DeviceHandle) -> Result<(), PodraError>;
    async fn snapshot(&self, handle: &DeviceHandle, op: SnapshotOp) -> Result<SnapshotInfo, PodraError>;
    async fn exec(&self, handle: &DeviceHandle, op: DeviceOp) -> Result<DeviceOpResult, PodraError>;
    async fn health_recover(&self, handle: &DeviceHandle) -> Result<HealthState, PodraError>;
}
```

**Adapters at Seam 2**:
1. **`AndroidEmulatorAdapter` (Planned PR #2)**: `-read-only -no-window -no-snapshot-save` QCOW2 clones, per-PID `-grpc-use-jwt` client, pure-Rust ADB client, and startup QCOW2 lock / zombie sweeper.
2. **`AndroidUsbAdapter` (Planned PR #2)**: Physical USB/Wi-Fi Android devices via ADB with ghost/offline recovery (`health_recover`) and explicit `UnsupportedOnPhysicalDevice` for clone/snapshot operations.
3. **`IosSimulatorAdapter` (v0.2)**: Wraps `xcrun simctl`.
4. **`FakeDeviceBackend` (`podra_core::testing`)**: Deterministic in-memory adapter with snapshot tables, operation recording, latency, and fault injection for integration tests across `podra-core`, `podra-cli`, and `podra-app`.

---

### Module 4: `FrameSource` (Seam 3, Planned PR #4)

**Role**: Live visual frame delivery + human pointer/keyboard input routing for `podra-app`, decoupled from `Fleet`.

- **Backpressure invariant**: Latest-frame mailbox (never an unbounded queue).
- **Quality transition invariant**: Keeps the last decoded frame pinned during stream reconnects to prevent black flashes.
- **Color-range invariant**: Normalizes VideoToolbox `CVPixelBuffer` surfaces (`420f` full-range) for `gpui::surface()`.

---

### Module 5: Thin Frontends (`podra-cli`, `podra mcp`, `podra-app`)

Every frontend holds zero domain rules and translates its transport directly into `FleetControl` calls:
- **`podra-cli`**: `clap` CLI (`doctor`, `bootstrap`, `up`, `clone`, `ps`, `stop`, `daemon`, `mcp`) with `--json` output.
- **`podra mcp`**: Stateful `stdio` MCP adapter mapping control-plane tools to `FleetControl` with `AgentIdentity` attribution.
- **`podra-app`**: Native macOS GPUI workstation implementing `.stitch/DESIGN.md`, subscribing to `FleetControl::subscribe()` and rendering live tiles via `FrameSource`.

---

## 4. Interface-Level Verification Strategy

All automated tests target external seam interfaces so internal refactors never break tests:

1. **`Fleet` behavioral suite (`Fleet<FakeDeviceBackend>`)** and **`DaemonTransport` round-trip suite (`DaemonServer` ↔ `DaemonClient`)**:
   - A single shared behavioral test suite runs every scenario both in-process and over a `TempDir` Unix domain socket:
     - Parallel `acquire` assigns disjoint devices/leases and rejects with `InsufficientHostMemory` below the host RAM floor.
     - Single-owner lease enforcement (invalid/foreign lease rejected; idle USB device bound via `bind_agent`).
     - `pause_for_human` parks an in-flight agent `exec(AppInstall)`; human `snapshot(Save)` succeeds immediately while paused; `resume_agent` unblocks the parked agent call to completion.
     - `HumanTakeover` timeout returns `PodraError::PausedByHuman` cleanly without corrupting state.
     - Ephemeral clone termination on `release` and TTL expiration emits strictly ordered `FleetEvent`s (`seq` strictly increasing).
     - Event subscription across Unix socket delivers real-time `FleetEvent`s.
2. **`SdkBootstrap` fixture suite (PR #2)**: Real Google XML fixtures via `FixtureFetcher` into `TempDir`.
3. **MCP contract suite (PR #3)**: Drives `podra mcp` over stdio pipes against `Fleet<FakeDeviceBackend>`.
4. **Hardware-in-the-loop smoke suite (`#[ignore]` by default)**: Real zero-JDK SDK, parallel QCOW2 clones, VideoToolbox decode, and GPUI surface smoke check on Apple Silicon.
