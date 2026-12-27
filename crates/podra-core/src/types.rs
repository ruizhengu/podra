use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::PodraError;

/// Maximum allowed byte length for an agent display name.
pub const MAX_AGENT_NAME_BYTES: usize = 256;
/// Maximum allowed byte length for an agent session identifier.
pub const MAX_AGENT_SESSION_ID_BYTES: usize = 256;
/// Maximum allowed byte length for an agent worktree label/path.
pub const MAX_AGENT_WORKTREE_BYTES: usize = 4096;
/// Maximum allowed byte length for device spec and snapshot name metadata fields.
pub const MAX_METADATA_FIELD_BYTES: usize = 256;
/// Maximum number of tracked snapshots per device so inventory responses stay well within frame
/// limits. Together with [`MAX_MANAGED_DEVICES`] it bounds the size of `list_devices`: changing
/// either value requires re-checking that a full inventory of largest possible devices still fits
/// in one daemon frame.
pub const MAX_SNAPSHOTS_PER_DEVICE: usize = 256;
/// Maximum number of devices `Fleet` tracks at once.
///
/// Every stored string is length-capped and free of control characters, so the largest device
/// record `Fleet` can hold encodes to about 139 KiB of JSON and a full inventory to about
/// 13.0 MiB, 82% of the daemon's 16 MiB frame limit. Discovery beyond this cap is ignored with a
/// warning, and acquiring another clone fails with `PodraError::DeviceCapacityReached`.
pub const MAX_MANAGED_DEVICES: usize = 96;

/// Rejects values beyond `max_bytes` or containing control characters, which JSON would expand
/// to six bytes each; every other byte costs at most two.
fn validate_metadata_field(field: &str, value: &str, max_bytes: usize) -> Result<(), PodraError> {
    if value.len() > max_bytes {
        return Err(PodraError::InvalidInput {
            message: format!(
                "{field} length {} exceeds maximum {max_bytes} bytes",
                value.len()
            ),
        });
    }
    if value.chars().any(char::is_control) {
        return Err(PodraError::InvalidInput {
            message: format!("{field} must not contain control characters"),
        });
    }
    Ok(())
}

/// Validates backend-supplied device metadata so a stored record stays small enough for the
/// bounded inventory invariant to hold.
pub(crate) fn validate_device_metadata(
    id: &DeviceId,
    name: &str,
    serial: &str,
    snapshots: &[String],
) -> Result<(), PodraError> {
    validate_metadata_field("device.id", id.as_str(), MAX_METADATA_FIELD_BYTES)?;
    validate_metadata_field("device.name", name, MAX_METADATA_FIELD_BYTES)?;
    validate_metadata_field("device.serial", serial, MAX_METADATA_FIELD_BYTES)?;
    if snapshots.len() > MAX_SNAPSHOTS_PER_DEVICE {
        return Err(PodraError::InvalidInput {
            message: format!(
                "device {id} reported {} snapshots, exceeding maximum {MAX_SNAPSHOTS_PER_DEVICE}",
                snapshots.len()
            ),
        });
    }
    for snap in snapshots {
        validate_metadata_field("snapshot.name", snap, MAX_METADATA_FIELD_BYTES)?;
    }
    Ok(())
}

macro_rules! define_string_id {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident;
    ) => {
        $(#[$meta])*
        #[serde(transparent)]
        $vis struct $name(pub String);

        impl $name {
            #[must_use]
            pub fn new(id: impl Into<String>) -> Self {
                Self(id.into())
            }

            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

pub(crate) use define_string_id;

define_string_id! {
    /// Strongly typed unique identifier for a managed device (emulator, USB phone, or simulator).
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub struct DeviceId;
}

define_string_id! {
    /// Strongly typed unique identifier for an active or paused device lease.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub struct LeaseId;
}

impl LeaseId {
    #[must_use]
    pub fn generate() -> Self {
        Self(Uuid::new_v4().to_string())
    }
}

/// Identity of an AI agent or automation client holding a lease.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentIdentity {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
}

impl AgentIdentity {
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            session_id: None,
            worktree: None,
        }
    }

    #[must_use]
    pub fn with_session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    #[must_use]
    pub fn with_worktree(mut self, worktree: impl Into<String>) -> Self {
        self.worktree = Some(worktree.into());
        self
    }

    /// Validates metadata byte limits and returns a normalized copy with trimmed fields
    /// and a non-empty fallback name.
    pub fn validate_and_normalize(&self) -> Result<Self, PodraError> {
        validate_metadata_field("agent.name", &self.name, MAX_AGENT_NAME_BYTES)?;
        if let Some(ref session_id) = self.session_id {
            validate_metadata_field("agent.session_id", session_id, MAX_AGENT_SESSION_ID_BYTES)?;
        }
        if let Some(ref worktree) = self.worktree {
            validate_metadata_field("agent.worktree", worktree, MAX_AGENT_WORKTREE_BYTES)?;
        }
        Ok(self.normalized())
    }

    /// Returns a normalized copy with trimmed metadata and a non-empty fallback name.
    #[must_use]
    pub fn normalized(&self) -> Self {
        let trimmed = self.name.trim();
        let name = if trimmed.is_empty() {
            "unknown-agent".to_owned()
        } else {
            trimmed.to_owned()
        };
        let session_id = self
            .session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let worktree = self
            .worktree
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Self {
            name,
            session_id,
            worktree,
        }
    }
}

/// Runtime category of a managed mobile device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceKind {
    AndroidEmulator,
    AndroidUsb,
    IosSimulator,
}

/// Exclusive ownership state of a device inside `Fleet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum DeviceState {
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
        /// Monotonic identifier for this specific takeover transition so operators and recovery
        /// logic can conditionally resume the exact pause they observed.
        #[serde(default)]
        takeover_id: u64,
    },
}

impl DeviceState {
    /// The lease this device is held under: the agent's own while it is bound, or the agent's
    /// lease that a human takeover has paused.
    #[must_use]
    pub fn lease_id(&self) -> Option<&LeaseId> {
        match self {
            Self::Idle => None,
            Self::AgentBound { lease_id, .. }
            | Self::HumanTakeover {
                paused_lease_id: lease_id,
                ..
            } => Some(lease_id),
        }
    }

    pub(crate) fn lease_id_mut(&mut self) -> Option<&mut LeaseId> {
        match self {
            Self::Idle => None,
            Self::AgentBound { lease_id, .. }
            | Self::HumanTakeover {
                paused_lease_id: lease_id,
                ..
            } => Some(lease_id),
        }
    }
}

/// Point-in-time read model of a device in the fleet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceSnapshot {
    pub id: DeviceId,
    pub kind: DeviceKind,
    pub name: String,
    pub serial: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_level: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub console_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc_port: Option<u16>,
    pub ephemeral: bool,
    pub state: DeviceState,
    #[serde(default)]
    pub snapshots: Vec<String>,
}

/// Lease receipt returned when an agent acquires or binds a device.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub id: LeaseId,
    pub device_id: DeviceId,
    pub serial: String,
    pub kind: DeviceKind,
    pub agent: AgentIdentity,
    pub ephemeral: bool,
    pub acquired_at_ms: u64,
    pub expires_at_ms: u64,
}

/// Requested device capabilities when acquiring a lease.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct DeviceSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<DeviceKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avd_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_level: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_name: Option<String>,
}

impl DeviceSpec {
    /// Validates string field lengths on the requested specification.
    pub fn validate(&self) -> Result<(), PodraError> {
        if let Some(ref avd_name) = self.avd_name {
            validate_metadata_field("spec.avd_name", avd_name, MAX_METADATA_FIELD_BYTES)?;
        }
        if let Some(ref snapshot_name) = self.snapshot_name {
            validate_metadata_field(
                "spec.snapshot_name",
                snapshot_name,
                MAX_METADATA_FIELD_BYTES,
            )?;
        }
        Ok(())
    }
}

const fn default_ephemeral() -> bool {
    true
}

/// Request to acquire either a fresh ephemeral clone or an idle existing device.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcquireRequest {
    pub agent: AgentIdentity,
    #[serde(default)]
    pub spec: DeviceSpec,
    #[serde(default = "default_ephemeral")]
    pub ephemeral: bool,
    /// Optional lease duration in milliseconds. Defaults to `FleetConfig::default_lease_ttl`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
}

impl AcquireRequest {
    #[must_use]
    pub fn ephemeral(agent: AgentIdentity) -> Self {
        Self {
            agent,
            spec: DeviceSpec::default(),
            ephemeral: true,
            ttl_ms: None,
        }
    }
}

/// Caller authorization target for `snapshot` and `exec` operations.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "target", content = "id", rename_all = "snake_case")]
pub enum Target {
    Lease(LeaseId),
    Human(DeviceId),
}

/// Snapshot management operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SnapshotOp {
    Save { name: String },
    Restore { name: String },
    List,
}

impl SnapshotOp {
    #[must_use]
    pub const fn op_name(&self) -> &'static str {
        match self {
            Self::Save { .. } => "snapshot_save",
            Self::Restore { .. } => "snapshot_restore",
            Self::List => "snapshot_list",
        }
    }

    /// Validates snapshot name byte limits.
    pub fn validate(&self) -> Result<(), PodraError> {
        match self {
            Self::Save { name } | Self::Restore { name } => {
                validate_metadata_field("snapshot.name", name, MAX_METADATA_FIELD_BYTES)
            }
            Self::List => Ok(()),
        }
    }
}

/// Result of a snapshot operation on a device.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub device_id: DeviceId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_snapshot: Option<String>,
    #[serde(default)]
    pub snapshots: Vec<String>,
}

/// High-level device operations exposed through the control plane.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DeviceOp {
    AppInstall {
        apk_path: String,
    },
    AppClearData {
        package: String,
    },
    OpenDeepLink {
        uri: String,
    },
    SetEnv {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dark_mode: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        font_scale: Option<f32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locale: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gps: Option<(f64, f64)>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        network: Option<String>,
        #[serde(default)]
        permissions: Vec<String>,
    },
    LogsErrors {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        package: Option<String>,
    },
    Screenshot,
    UiTree,
    Tap {
        x: u32,
        y: u32,
    },
    Swipe {
        x1: u32,
        y1: u32,
        x2: u32,
        y2: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u32>,
    },
    InputText {
        text: String,
    },
    PressKey {
        keycode: String,
    },
}

impl DeviceOp {
    #[must_use]
    pub const fn op_name(&self) -> &'static str {
        match self {
            Self::AppInstall { .. } => "app_install",
            Self::AppClearData { .. } => "app_clear_data",
            Self::OpenDeepLink { .. } => "open_deep_link",
            Self::SetEnv { .. } => "set_env",
            Self::LogsErrors { .. } => "logs_errors",
            Self::Screenshot => "screenshot",
            Self::UiTree => "ui_tree",
            Self::Tap { .. } => "tap",
            Self::Swipe { .. } => "swipe",
            Self::InputText { .. } => "input_text",
            Self::PressKey { .. } => "press_key",
        }
    }
}

/// Structured output returned by a device operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeviceOpResult {
    Ok {
        message: String,
    },
    Logs {
        entries: Vec<String>,
    },
    Screenshot {
        mime_type: String,
        data_base64: String,
    },
    UiTree {
        xml: String,
    },
}

/// Receipt returned when a human pauses an agent and takes over a device.
/// Precondition checked atomically by `FleetControl::resume_takeover`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeMode {
    /// Resume whenever the active takeover ID matches.
    #[default]
    IfMatch,
    /// Resume only if the matching takeover has not yet been used by any `Target::Human`
    /// operation; otherwise return [`crate::PodraError::TakeoverAlreadyClaimed`].
    IfUnclaimed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakeoverTicket {
    pub device_id: DeviceId,
    pub paused_lease_id: LeaseId,
    pub agent: AgentIdentity,
    pub since_ms: u64,
    /// Monotonic identifier for this specific takeover transition so compensation can resume
    /// only the exact takeover it created.
    #[serde(default)]
    pub takeover_id: u64,
}

/// Monotonically sequenced control-plane audit event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetEvent {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub kind: FleetEventKind,
}

/// Event payload variants emitted by `Fleet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum FleetEventKind {
    DeviceAdded {
        device: DeviceSnapshot,
    },
    DeviceRemoved {
        device_id: DeviceId,
        reason: String,
    },
    LeaseChanged {
        device_id: DeviceId,
        state: DeviceState,
    },
    TakeoverChanged {
        device_id: DeviceId,
        active: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<AgentIdentity>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        takeover_id: Option<u64>,
    },
    AgentActionParked {
        device_id: DeviceId,
        lease_id: LeaseId,
        agent: AgentIdentity,
        action: String,
    },
    AgentActionStarted {
        device_id: DeviceId,
        lease_id: LeaseId,
        agent: AgentIdentity,
        action: String,
    },
    AgentActionFinished {
        device_id: DeviceId,
        lease_id: LeaseId,
        agent: AgentIdentity,
        action: String,
        succeeded: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

/// Current wall-clock time in Unix epoch milliseconds.
#[must_use]
pub(crate) fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
