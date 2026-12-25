#![deny(clippy::all)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod android;
pub mod backend;
pub mod config;
pub mod daemon;
pub mod error;
pub mod fleet;
pub mod sdk;
pub mod testing;
pub mod types;

pub use android::{
    AndroidEmulatorAdapter, AndroidEmulatorConfig, AndroidUsbAdapter, AndroidUsbConfig,
    CompositeDeviceBackend, EmulatorGrpcAuth, SweepReport, discover_emulator_jwks,
};
pub use backend::{
    CloneSpec, DeviceBackend, DeviceHandle, DeviceInstanceId, DiscoveredDevice, HealthState,
    SpawnedDevice,
};
pub use config::{FleetConfig, MemoryProbe, SystemMemoryProbe};
pub use daemon::{
    AuthToken, ClientRole, DaemonAuth, DaemonClient, DaemonHandle, DaemonLimits, DaemonServer,
};
pub use error::PodraError;
pub use fleet::{Fleet, FleetControl};
pub use sdk::{
    ArtifactFetcher, BootstrapProgress, DiagnosticReport, EulaConsent, HostArch, HostOs, ReadySdk,
    ReqwestFetcher, SdkBootstrap, SdkSpec, compute_license_sha256,
};
pub use types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceKind, DeviceOp, DeviceOpResult, DeviceSnapshot,
    DeviceSpec, DeviceState, FleetEvent, FleetEventKind, Lease, LeaseId, ResumeMode, SnapshotInfo,
    SnapshotOp, TakeoverTicket, Target,
};

/// Acquires a synchronous mutex, recovering its inner value if a previous holder panicked.
pub(crate) fn lock_unpoisoned<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
