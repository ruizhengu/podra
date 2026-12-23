use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::types::{DeviceId, DeviceKind, LeaseId};

/// Typed error surface shared across `Fleet`, `DeviceBackend`, and daemon transport.
#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize, Deserialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum PodraError {
    #[error("device not found: {device_id}")]
    DeviceNotFound { device_id: DeviceId },

    #[error("device {device_id} is already leased")]
    DeviceAlreadyLeased { device_id: DeviceId },

    #[error("device {device_id} is not leased by an agent")]
    DeviceNotLeased { device_id: DeviceId },

    #[error("device {device_id} is already under human takeover")]
    AlreadyInHumanTakeover { device_id: DeviceId },

    #[error("device {device_id} is not under human takeover")]
    NotInHumanTakeover { device_id: DeviceId },

    #[error(
        "human takeover {takeover_id} on device {device_id} has already been claimed by an operator"
    )]
    TakeoverAlreadyClaimed {
        device_id: DeviceId,
        takeover_id: u64,
    },

    #[error("invalid or expired lease: {lease_id}")]
    InvalidLease { lease_id: LeaseId },

    #[error("no available device matching requested specification")]
    NoAvailableDevice,

    #[error("operation paused by human takeover on device {device_id} since {since_ms}")]
    PausedByHuman { device_id: DeviceId, since_ms: u64 },

    #[error(
        "insufficient host memory: available {available_bytes} bytes, required {required_bytes} bytes"
    )]
    InsufficientHostMemory {
        available_bytes: u64,
        required_bytes: u64,
    },

    #[error("no free emulator ports available in configured range")]
    NoAvailablePorts,

    #[error("fleet is already managing its maximum of {max_devices} devices")]
    DeviceCapacityReached { max_devices: usize },

    #[error("operation not supported on physical device: {operation}")]
    UnsupportedOnPhysicalDevice { operation: String },

    #[error("operation {operation} is not supported for device kind {kind:?}")]
    UnsupportedDeviceKind { kind: DeviceKind, operation: String },

    #[error("invalid input: {message}")]
    InvalidInput { message: String },

    #[error("snapshot not found: {name}")]
    SnapshotNotFound { name: String },

    #[error("device {device_id} is offline: {message}")]
    DeviceOffline {
        device_id: DeviceId,
        message: String,
    },

    #[error(
        "Android SDK license `{license_id}` requires explicit consent (sha256: {license_sha256}, url: {license_url})"
    )]
    EulaConsentRequired {
        license_id: String,
        license_url: String,
        license_sha256: String,
        reason: String,
    },

    #[error("checksum mismatch for {artifact} ({algorithm}): expected {expected}, got {actual}")]
    ChecksumMismatch {
        artifact: String,
        algorithm: String,
        expected: String,
        actual: String,
    },

    #[error("unsafe archive entry path in {archive}: {entry}")]
    InvalidArchivePath { archive: String, entry: String },

    #[error("SDK bootstrap error: {message}")]
    SdkBootstrap { message: String },

    #[error("backend error: {message}")]
    Backend { message: String },

    #[error("transport error: {message}")]
    Transport { message: String },

    #[error("protocol error: {message}")]
    Protocol { message: String },

    #[error("unauthorized: {message}")]
    Unauthorized { message: String },

    #[error("forbidden: {message}")]
    Forbidden { message: String },
}

impl PodraError {
    /// Returns `true` when the error indicates a transient/offline device condition
    /// that warrants a single [`crate::DeviceBackend::health_recover`] attempt.
    #[must_use]
    pub const fn is_recoverable_device_error(&self) -> bool {
        matches!(self, Self::DeviceOffline { .. })
    }
}
