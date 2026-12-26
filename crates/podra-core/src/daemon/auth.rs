use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::protocol::DaemonRequest;
use crate::error::PodraError;
use crate::types::{DeviceSnapshot, DeviceState, FleetEvent, FleetEventKind, LeaseId, Target};

const REDACTED_LEASE_ID: &str = "<redacted>";

/// A capability token that lets a daemon client act as one [`ClientRole`].
///
/// `Debug` output never contains the token, so the type can appear in a derived `Debug`
/// implementation without revealing the secret.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AuthToken(String);

impl AuthToken {
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    /// The token as the client process presents it. Use it only to hand the token to that one
    /// process, for example through its environment.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for AuthToken {
    fn from(token: String) -> Self {
        Self(token)
    }
}

impl From<&str> for AuthToken {
    fn from(token: &str) -> Self {
        Self(token.to_owned())
    }
}

impl fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AuthToken(<redacted>)")
    }
}

/// Role assigned to an authenticated daemon client when [`DaemonAuth`] is configured.
///
/// `Human` may issue any request. `Agent` may list devices, subscribe, acquire and bind devices,
/// and act on leases it was itself granted. `Observer` may only list devices and subscribe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientRole {
    Human,
    Agent,
    Observer,
}

#[derive(Debug, Clone)]
struct TokenEntry {
    principal_id: usize,
    role: ClientRole,
    token: AuthToken,
}

/// Optional capability-token authorization policy for [`super::DaemonServer`].
///
/// When attached with [`super::DaemonServer::with_auth`], every request must present a registered
/// token. A token names exactly one principal and one [`ClientRole`], so clients that run as the
/// same user can be given different authority: for example an automation agent that must not
/// release another agent's lease or seize a human takeover. Without this policy every same-UID
/// client has full authority.
///
/// Tokens are secrets: mint them with [`Self::issue_token`], give each process only its own, and
/// never log them or store them where other users can read them. This policy separates clients
/// that use the socket as intended. It is not a boundary against a same-UID process that reads
/// another process's memory, or that replaces the socket file to impersonate the daemon and
/// collect every client's token.
#[derive(Debug, Clone, Default)]
pub struct DaemonAuth {
    entries: Vec<TokenEntry>,
    /// Shared across `clone()` so cleanly replacing a `DaemonServer` over the same live `Fleet`
    /// preserves all active Agent lease ownership records.
    lease_owners: Arc<LeaseOwnership>,
}

impl DaemonAuth {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a token that the launcher provisioned itself for `role`.
    pub fn with_token(
        mut self,
        role: ClientRole,
        token: impl Into<AuthToken>,
    ) -> Result<Self, PodraError> {
        self.register(role, token.into())?;
        Ok(self)
    }

    /// Mints a random token for `role`, registers it, and returns it for the launcher to hand to
    /// exactly one client process.
    pub fn issue_token(&mut self, role: ClientRole) -> AuthToken {
        loop {
            let token = AuthToken::new(format!("podra-{}", Uuid::new_v4().simple()));
            if self.register(role, token.clone()).is_ok() {
                return token;
            }
        }
    }

    fn register(&mut self, role: ClientRole, token: AuthToken) -> Result<(), PodraError> {
        if token.expose().trim().is_empty() {
            return Err(PodraError::InvalidInput {
                message: "daemon auth token must not be empty".to_owned(),
            });
        }
        if self.entries.iter().any(|entry| entry.token == token) {
            // Otherwise the last registration would silently win and move a client to another role.
            return Err(PodraError::InvalidInput {
                message: "daemon auth token is already registered".to_owned(),
            });
        }
        let principal_id = self.entries.len().saturating_add(1);
        self.entries.push(TokenEntry {
            principal_id,
            role,
            token,
        });
        Ok(())
    }

    pub(super) fn lease_owners(&self) -> Arc<LeaseOwnership> {
        Arc::clone(&self.lease_owners)
    }

    pub(super) fn authenticate(
        &self,
        presented: Option<&AuthToken>,
    ) -> Result<Principal, PodraError> {
        let Some(token) = presented else {
            return Err(PodraError::Unauthorized {
                message: "missing daemon auth token".to_owned(),
            });
        };
        let mut matched: Option<Principal> = None;
        for entry in &self.entries {
            if constant_time_eq(entry.token.expose().as_bytes(), token.expose().as_bytes()) {
                matched = Some(Principal {
                    id: entry.principal_id,
                    role: entry.role,
                });
            }
        }
        matched.ok_or_else(|| PodraError::Unauthorized {
            message: "invalid daemon auth token".to_owned(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Principal {
    pub(super) id: usize,
    pub(super) role: ClientRole,
}

#[derive(Debug, Clone, Copy)]
struct LeaseOwnerRecord {
    principal_id: usize,
    grant_gen: u64,
}

#[derive(Debug, Default)]
struct LeaseOwnershipState {
    owners: HashMap<LeaseId, LeaseOwnerRecord>,
    next_gen: u64,
}

/// Which principal holds each lease that was granted through the daemon.
#[derive(Debug, Default)]
pub(super) struct LeaseOwnership {
    state: Mutex<LeaseOwnershipState>,
}

impl LeaseOwnership {
    fn lock(&self) -> MutexGuard<'_, LeaseOwnershipState> {
        crate::lock_unpoisoned(&self.state)
    }

    /// Captures the current grant generation BEFORE reading an inventory snapshot from `Fleet`
    /// so [`Self::prune_to_devices`] never erases leases granted concurrently after that snapshot.
    pub(super) fn snapshot_gen(&self) -> u64 {
        self.lock().next_gen
    }

    pub(super) fn record(&self, lease_id: LeaseId, principal_id: usize) {
        let mut guard = self.lock();
        guard.next_gen = guard.next_gen.saturating_add(1);
        let grant_gen = guard.next_gen;
        guard.owners.insert(
            lease_id,
            LeaseOwnerRecord {
                principal_id,
                grant_gen,
            },
        );
    }

    pub(super) fn remove(&self, lease_id: &LeaseId) {
        self.lock().owners.remove(lease_id);
    }

    fn can_access_lease(&self, principal: Principal, lease_id: &LeaseId) -> bool {
        match principal.role {
            ClientRole::Human => true,
            ClientRole::Observer => false,
            ClientRole::Agent => self
                .lock()
                .owners
                .get(lease_id)
                .is_some_and(|rec| rec.principal_id == principal.id),
        }
    }

    /// Decides whether `principal` may issue `request`.
    pub(super) fn authorize(
        &self,
        principal: Principal,
        request: &DaemonRequest,
    ) -> Result<(), PodraError> {
        match principal.role {
            ClientRole::Human => Ok(()),
            ClientRole::Observer => match request {
                DaemonRequest::ListDevices | DaemonRequest::Subscribe => Ok(()),
                _ => forbidden("observer role is read-only"),
            },
            ClientRole::Agent => match request {
                DaemonRequest::ListDevices
                | DaemonRequest::Subscribe
                | DaemonRequest::Acquire(_)
                | DaemonRequest::BindAgent { .. } => Ok(()),
                DaemonRequest::Release { lease_id } => {
                    self.require_own_lease(principal, lease_id, "release")
                }
                DaemonRequest::Snapshot { target, .. } | DaemonRequest::Exec { target, .. } => {
                    match target {
                        Target::Human(_) => {
                            forbidden("agent role cannot invoke Target::Human operations")
                        }
                        Target::Lease(lease_id) => {
                            self.require_own_lease(principal, lease_id, "operate on")
                        }
                    }
                }
                DaemonRequest::SpawnIdleDevice(_)
                | DaemonRequest::StopIdleDevice { .. }
                | DaemonRequest::ForceRelease { .. }
                | DaemonRequest::PauseForHuman { .. }
                | DaemonRequest::ResumeAgent { .. }
                | DaemonRequest::ResumeTakeover { .. } => {
                    forbidden("agent role cannot invoke human controls")
                }
            },
        }
    }

    fn require_own_lease(
        &self,
        principal: Principal,
        lease_id: &LeaseId,
        action: &str,
    ) -> Result<(), PodraError> {
        if self.can_access_lease(principal, lease_id) {
            Ok(())
        } else {
            forbidden(&format!("agent role may only {action} its own lease"))
        }
    }

    /// Forgets every lease recorded at or before `snapshot_gen` that no longer appears in
    /// `devices`, preserving leases granted concurrently after `snapshot_gen` was captured.
    pub(super) fn prune_to_devices(&self, devices: &[DeviceSnapshot], snapshot_gen: u64) {
        let mut guard = self.lock();
        guard.owners.retain(|lease_id, rec| {
            rec.grant_gen > snapshot_gen
                || devices
                    .iter()
                    .any(|dev| dev.state.lease_id() == Some(lease_id))
        });
    }

    /// Replaces the lease ID in `state` unless `principal` may act on that lease.
    pub(super) fn redact_state(&self, principal: Principal, state: &mut DeviceState) {
        if let Some(lease_id) = state.lease_id_mut() {
            self.redact_lease_id(principal, lease_id);
        }
    }

    /// Replaces every lease ID in `event` that `principal` may not act on.
    pub(super) fn redact_event(&self, principal: Principal, event: &mut FleetEvent) {
        match &mut event.kind {
            FleetEventKind::DeviceAdded { device } => {
                self.redact_state(principal, &mut device.state);
            }
            FleetEventKind::LeaseChanged { state, .. } => self.redact_state(principal, state),
            FleetEventKind::AgentActionParked { lease_id, .. }
            | FleetEventKind::AgentActionStarted { lease_id, .. }
            | FleetEventKind::AgentActionFinished { lease_id, .. } => {
                self.redact_lease_id(principal, lease_id);
            }
            FleetEventKind::DeviceRemoved { .. } | FleetEventKind::TakeoverChanged { .. } => {}
        }
    }

    fn redact_lease_id(&self, principal: Principal, lease_id: &mut LeaseId) {
        if !self.can_access_lease(principal, lease_id) {
            *lease_id = LeaseId::new(REDACTED_LEASE_ID);
        }
    }
}

fn forbidden(message: &str) -> Result<(), PodraError> {
    Err(PodraError::Forbidden {
        message: message.to_owned(),
    })
}

/// Compares two byte slices without short-circuiting on content differences.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for i in 0..max_len {
        let ab = a.get(i).copied().unwrap_or(0);
        let bb = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(ab ^ bb);
    }
    diff == 0
}
