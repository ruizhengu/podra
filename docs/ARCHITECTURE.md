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
| **Interface surface** | 4 separate interfaces; callers must coordinate port allocation → emulator spawn → lease acquisition → snapshot rollback → RAM check in the right order. | **1 interface (`FleetControl`)** with cohesive domain operations (`spawn_idle_device`, `stop_idle_device`, `list_devices`, `acquire`, `release`, `force_release`, `bind_agent`, `pause_for_human`, `resume_agent`, `resume_takeover`, `snapshot`, `exec`, `subscribe`). |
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
    async fn spawn_idle_device(&self, spec: DeviceSpec) -> Result<DeviceSnapshot, PodraError>;
    async fn stop_idle_device(&self, device_id: &DeviceId) -> Result<(), PodraError>;
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError>;
    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError>;
    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError>;
    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError>;
    async fn bind_agent(&self, agent: AgentIdentity, device_id: &DeviceId) -> Result<Lease, PodraError>;

    // Human-in-the-Loop Takeover
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError>;
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError>;
    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError>;

    // Snapshot & Device Operations (lease-checked + takeover-aware)
    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError>;
    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError>;

    // Real-time event stream for Agent Dock & Device Wall
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError>;
}
```

**Interface Contract (Invariants, Ordering, Error Modes, Performance)**:
1. **Single-owner lease invariant**: A device is in exactly one state: `Idle`, `AgentBound { lease_id, agent, expires_at_ms }`, or `HumanTakeover { paused_lease_id, agent, since_ms, takeover_id }`. Remaining lease TTL is held privately while paused and resumes upon `resume_agent` / `resume_takeover`.
2. **Takeover barrier & human guard invariant**: When `exec` or `snapshot` arrives with `Target::Lease(lease_id)` while that device is in `HumanTakeover`, `Fleet` emits `AgentActionParked` and **parks** the call on an internal `tokio::sync::Notify` until `resume_agent` fires or `takeover_wait_timeout` elapses (returning `PodraError::PausedByHuman { device_id, since_ms }`). Calling `release(&lease_id)` during `HumanTakeover` is rejected immediately (before waiting on `op_lock`, and re-checked post-lock) with `PodraError::PausedByHuman` so a suspended agent cannot abort an active human takeover or terminate an ephemeral clone under inspection; authorized operator teardown during takeover uses `force_release(&lease_id)`. Human operations (`Target::Human(device_id)`) are permitted on `Idle` and `HumanTakeover` devices (marking the takeover as claimed so compensation using `ResumeMode::IfUnclaimed` fails with `TakeoverAlreadyClaimed` rather than waking an agent mid-workflow) and rejected with `PodraError::DeviceAlreadyLeased` while `AgentBound` (the human must call `pause_for_human` first). Per-device operation serialization prevents mid-flight backend overlap and event-order inversion.
3. **Ephemeral vs. persistent idle cleanup invariant**: Releasing an ephemeral clone (`ephemeral: true`) or expiring its TTL terminates the clone via `DeviceBackend::terminate`; only once `terminate` succeeds does `Fleet` release allocated ports and emit `LeaseChanged(Idle)` followed by `DeviceRemoved`. User-spawned persistent idle devices (`spawn_idle_device`, `spawned: true, ephemeral: false`) survive `refresh_devices()` and return to `Idle` when an agent releases/disconnects; they are torn down only on explicit `stop_idle_device` (which rejects physical USB and leased/paused devices). If `terminate` fails, allocated ports stay reserved and `DeviceRemoved` is not emitted so a live process cannot collide with a new clone.
4. **RAM-floor invariant**: `acquire` probes host available memory (via an injectable `MemoryProbe`, outside synchronous locks) against `config.host_ram_floor_bytes` plus in-flight clone reservations before spawning a new clone, failing fast with `PodraError::InsufficientHostMemory`.
5. **Single-retry offline recovery & bounded op timeout invariant**: When `DeviceBackend::exec` or `DeviceBackend::snapshot` fails with a recoverable offline error (`PodraError::DeviceOffline`), `Fleet` invokes `DeviceBackend::health_recover` once and retries the operation once if `Healthy`/`Recovered`. Neither step runs once the device has been replaced under the same `DeviceId`: the operation then fails with `PodraError::DeviceNotFound` instead of reaching the replacement. Every backend call in `run_with_recovery` is bounded by `config.backend_op_timeout` so a wedged device never blocks `pause_for_human`, `force_release`, or TTL reaping indefinitely.
6. **Audit event ordering**: Every state transition, parked call, and `Target::Lease` `exec`/`snapshot` call emits a strictly monotonically sequenced `FleetEvent` (`seq: u64`) covering `DeviceAdded`, `DeviceRemoved`, `LeaseChanged`, `TakeoverChanged`, `AgentActionParked`, `AgentActionStarted`, and `AgentActionFinished`. Direct human operations (`Target::Human`) execute immediately without emitting agent audit events.
7. **Bounded inventory invariant**: `Fleet` tracks at most `MAX_MANAGED_DEVICES` devices and `MAX_SNAPSHOTS_PER_DEVICE` snapshots per device, and admits no metadata field beyond its byte cap or containing control characters. A `list_devices` response therefore always fits in a single daemon frame, whatever the backend reports.

**Hidden Behind the Seam**:
- Dynamic ADB console port (`5554, 5556, ...`) and gRPC port (`8554, 8556, ...`) allocation with cross-role collision checks and orphan duplicate-clone cleanup tracking.
- Bounded metadata validation (`AgentIdentity`, `DeviceSpec`, `SnapshotOp`, and backend-reported device records) upholding the bounded inventory invariant.
- In-flight spawn RAM reservation and cancel-safe clone spawning (if `acquire` is cancelled mid-`spawn_clone`, a supervised task terminates the booted clone before releasing its ports or quarantines it as an orphan clone if termination fails).
- `DeviceSnapshot` exposes `console_port` and `grpc_port` so `FrameSource` adapters (`EmulatorGrpcFrameAdapter`) can connect directly without breaking Seam 1.
- Background, explicit, and opportunistic TTL lease reaping (`reap_expired_leases`).
- Per-`DeviceId` async operation serialization (`op_lock`) preserved across disconnect/reconnect cycles with per-record generation guards, plus `tokio::sync::Notify` takeover barriers with lost-wakeup-free waiter registration.
- Startup QCOW2 lock & zombie-process sweeping (delivered with the real QEMU/ADB adapters in PR #2).
- Unix domain socket JSON-RPC transport (`DaemonServer` / `DaemonClient`) implementing `FleetControl` transparently across process boundaries, with per-path `O_NOFOLLOW` `flock` and inode-verified socket ownership, compensation for undeliverable responses, and explicit subscription closure on upstream lag. Its trust boundary is specified below.

**Daemon trust boundary** (`DaemonServer` / `DaemonClient`):

- **Same user only.** The socket is created `0o600`, and both ends check the kernel's peer credentials: the server rejects a connection whose peer UID differs from its own before reading a request, and the client does the same before sending one. Daemon and clients must run as the same user; a daemon serving other users is not supported.
- **A pathname both ends can trust.** Neither end uses a socket path that another local user could replace. Every directory and symlink hop along the *named* path — as well as the resolved directory ancestry — is validated: the socket's directory must be owned by the daemon user and neither group- nor world-writable, and every directory above it (and every symlink traversed to reach it) must be owned by root or that user and not writable by any other user. The one exception is a root-owned directory carrying the sticky bit, such as `/tmp`: everyone may create entries there, but only the owner of an entry can remove or rename it. The client also refuses a socket path that is not a socket owned by the current user with owner-only permissions, so a symlink or a planted file is never contacted.
- **Roles among same-user processes (opt-in).** By default every same-UID client has full `Fleet` authority, which is the intended model for a single-user workstation. A launcher that runs mutually untrusted clients — such as LLM-driven agents that must not release one another's leases or seize a human takeover — attaches `DaemonAuth` with `DaemonServer::with_auth` and gives each process only its own token:

  | Role | May |
  | --- | --- |
  | `Human` | Everything, including `spawn_idle_device`, `stop_idle_device`, `force_release`, `pause_for_human`, `resume_agent`, `resume_takeover`, and `Target::Human` operations. |
  | `Agent` | `list_devices`, `subscribe`, `acquire`, and `bind_agent`; `exec`, `snapshot`, and `release` (refused during `HumanTakeover`) on leases it was granted through the daemon. |
  | `Observer` | `list_devices` and `subscribe` only. |

  A request without a registered token is refused with `PodraError::Unauthorized`, and one outside the role with `PodraError::Forbidden`. Clients other than `Human` see other principals' lease IDs as `<redacted>` in inventory and events. Agent names, session IDs, and worktrees stay visible to every role, so that a client can see who holds a device; only the lease IDs that grant authority are hidden. Each token names exactly one principal, and registering a token twice is an error. `DaemonAuth` owns the shared lease-ownership ledger (`Arc<LeaseOwnership>`), so cloning/reusing the same `DaemonAuth` across a clean `DaemonServer` replacement over the same live `Arc<Fleet>` preserves acknowledged Agent leases. Ownership records are reconciled at startup, on `Fleet` lifecycle events, after delayed grants, and on `list_devices` using generation-aware snapshots so expired leases retire without client polling while concurrent grants are never pruned.
  This separates clients that use the socket as intended. It is not a boundary against a same-UID process: such a process can read another process's memory or its token, and it can replace the socket file and impersonate the daemon to collect the token of every client that connects. Separating clients that do not trust each other to that degree needs separate OS users, which this version does not support. Tokens are still secrets: mint them with `DaemonAuth::issue_token`, never log them, and never store them where other users can read them. An `AuthToken` prints as redacted, so debug output of a client or of the token registry does not reveal one.
- **Protocol versioning.** `RequestEnvelope` carries `protocol_version` (currently `1`); `DaemonServer` rejects mismatched versions with a descriptive `PodraError::Protocol` before authentication or dispatch.
- **Connection limits.** `DaemonServer` enforces concurrent connection (`max_connections = 128`), pre-auth (`max_pending_auth = 32`), and initial request read timeout (`initial_read_timeout = 5s`) limits via `DaemonLimits` (customizable with `DaemonServer::with_limits`), releasing the pre-auth slot before long-lived subscriptions or parked calls.
- **Undeliverable responses are undone.** `Fleet` commits a lease or a takeover before the server writes the response. Committing dispatches (`Acquire`, `BindAgent`, `PauseForHuman`) finish within `SHUTDOWN_DRAIN_TIMEOUT` instead of cancelling mid-dispatch on shutdown. Immediately upon commit — before encoding or writing the response frame — the server queues the compensation obligation. `DaemonClient` sends a `ClientAck` frame after decoding a receipt-bearing response (`Acquire`, `BindAgent`, `PauseForHuman`); the server clears compensation only once `ClientAck` arrives within `CLIENT_ACK_TIMEOUT`. If writing fails, `ClientAck` is missing/times out, shutdown aborts delivery, or the frame exceeds the limit, the server releases the lease or calls `resume_takeover(..., ResumeMode::IfUnclaimed)` (so delayed compensation never ends a newer takeover or one another operator has already claimed). Each inline, background, and shutdown-flush attempt is bounded by a timeout (with shutdown dynamically slicing remaining budget across all queued items so no item starves); a teardown that fails is retried three times inline and then up to five times in the background, 100 ms apart, and the server logs any follow-up it gives up on. If a client crashes *after* sending `ClientAck`, operators can inspect `DeviceState::HumanTakeover::takeover_id` in `list_devices` and recover conditionally with `resume_takeover(..., ResumeMode::IfMatch)`.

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

**Instance-binding contract**: Every `DeviceHandle` carries an opaque backend-minted `instance_id: DeviceInstanceId` identifying one concrete device incarnation across replacements. Adapters must mint a fresh `DeviceInstanceId` on `discover` and `spawn_clone`, and verify `handle.instance_id` against the live instance both at call entry (before the first `.await`) and before committing post-`.await` side effects — failing with `PodraError::DeviceNotFound` on mismatch. `Fleet::refresh_devices` treats a changed `instance_id` for an existing `DeviceId` as a detached + replaced device even without an intervening absence, retiring the old lease and deferring re-admission while the previous `op_lock` is held.

**Adapters at Seam 2**:
1. **`AndroidEmulatorAdapter` (Planned PR #2)**: `-read-only -no-window -no-snapshot-save` QCOW2 clones, per-PID `-grpc-use-jwt` client, pure-Rust ADB client, and startup QCOW2 lock / zombie sweeper.
2. **`AndroidUsbAdapter` (Planned PR #2)**: Physical USB/Wi-Fi Android devices via ADB with ghost/offline recovery (`health_recover`) and explicit `UnsupportedOnPhysicalDevice` for clone/snapshot operations.
3. **`IosSimulatorAdapter` (v0.2)**: Wraps `xcrun simctl`.
4. **`FakeDeviceBackend` (`podra_core::testing`)**: Deterministic in-memory adapter with snapshot tables, operation recording, latency, fault injection, and per-instance identity enforcement for integration tests across `podra-core`, `podra-cli`, and `podra-app`.

---

### Module 4: `FrameSource` (Seam 3, Planned PR #4)

**Role**: Live visual frame delivery + human pointer/keyboard input routing for `podra-app`, decoupled from `Fleet`.

- **Backpressure invariant**: Latest-frame mailbox (never an unbounded queue).
- **Quality transition invariant**: Keeps the last decoded frame pinned during stream reconnects to prevent black flashes.
- **Color-range invariant**: Normalizes VideoToolbox `CVPixelBuffer` surfaces (`420f` full-range) for `gpui::surface()`.

---

### Module 5: Thin Frontends (`podra-cli`, `podra mcp`, `podra-app`)

Every frontend holds zero domain rules and translates its transport directly into `FleetControl` calls (PR #1 ships minimal workspace scaffolds; full implementations follow in PR #3–#4):
- **`podra-cli` (Planned PR #3)**: `clap` CLI (`doctor`, `bootstrap`, `up`, `clone`, `ps`, `stop`, `daemon`, `mcp`) with `--json` output.
- **`podra mcp` (Planned PR #3)**: Stateful `stdio` MCP adapter mapping control-plane tools to `FleetControl` with `AgentIdentity` attribution.
- **`podra-app` (Planned PR #4)**: Native macOS GPUI workstation implementing `.stitch/DESIGN.md`, subscribing to `FleetControl::subscribe()` and rendering live tiles via `FrameSource`.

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
