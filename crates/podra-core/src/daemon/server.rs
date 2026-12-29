use std::ffi::OsString;
use std::fs::{DirBuilder, File, OpenOptions, Permissions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast, watch};
use tokio::task::JoinSet;

use crate::daemon::auth::{DaemonAuth, LeaseOwnership, Principal};
use crate::daemon::protocol::{
    ClientAck, DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, PROTOCOL_VERSION,
    RequestEnvelope, encode_frame, read_frame, write_encoded_frame, write_frame,
};
use crate::daemon::trust::{
    PeerCredError, check_peer_credentials, current_euid, require_owner, validate_socket_parent_dir,
};
use crate::daemon::{SOCKET_DIR_MODE, SOCKET_FILE_MODE};
use crate::error::PodraError;
use crate::fleet::FleetControl;
use crate::types::{DeviceId, DeviceState, FleetEventKind, LeaseId, ResumeMode};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
/// Attempts made inline, while the failed connection is still being handled.
const COMPENSATION_IMMEDIATE_ATTEMPTS: usize = 3;
const COMPENSATION_BACKOFF: Duration = Duration::from_millis(15);
/// Per-attempt timeout so one stalled release/resume cannot starve later queued compensations.
const COMPENSATION_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(2);
/// Background attempts are spaced by this interval and bounded by
/// `COMPENSATION_MAX_BACKGROUND_ATTEMPTS`, so a follow-up that keeps failing is not retried forever.
const COMPENSATION_RETRY_INTERVAL: Duration = Duration::from_millis(100);
const COMPENSATION_MAX_BACKGROUND_ATTEMPTS: u32 = 5;
/// Timeout waiting for `DaemonClient`'s post-decode `ClientAck` on receipt-bearing responses.
const CLIENT_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Connection admission and initial-read limits for [`DaemonServer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaemonLimits {
    /// Maximum concurrent Unix-socket connections (including active `subscribe()` streams).
    pub max_connections: usize,
    /// Maximum concurrent connections waiting to read and authenticate their initial request.
    pub max_pending_auth: usize,
    /// Deadline for reading the initial request frame after accepting a connection.
    pub initial_read_timeout: Duration,
}

impl Default for DaemonLimits {
    fn default() -> Self {
        Self {
            max_connections: 128,
            max_pending_auth: 32,
            initial_read_timeout: Duration::from_secs(5),
        }
    }
}

/// Follow-up that undoes a committed state change whose response never reached the client.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PendingCompensation {
    ReleaseLease(LeaseId),
    ResumeTakeover {
        device_id: DeviceId,
        takeover_id: u64,
    },
}

#[derive(Clone, Copy)]
enum FlushBudget {
    PerAttempt(Duration),
    ShutdownDeadline(tokio::time::Instant),
}

#[derive(Debug, Clone)]
struct QueuedCompensation {
    action: PendingCompensation,
    background_attempts: u32,
    /// True while the originating connection is writing the reply or running inline attempts;
    /// cleared on exit or cancellation via [`InlineCompensationGuard`] so background/shutdown
    /// flushes pick up any interrupted write or attempt without double-running.
    in_flight_inline: bool,
}

struct ServerContext {
    fleet: Arc<dyn FleetControl>,
    auth: Option<Arc<DaemonAuth>>,
    /// Shared from `DaemonAuth` when auth is enabled so cleanly replacing `DaemonServer` over
    /// the same live `Fleet` preserves active Agent lease ownership.
    lease_owners: Arc<LeaseOwnership>,
    limits: DaemonLimits,
    pending_auth_sem: Arc<Semaphore>,
    /// Wakes the coalesced ownership reconciler on lifecycle retirement events and delayed grants.
    reconcile_notify: Notify,
    /// Follow-ups waiting for completion or background retry. An entry is recorded BEFORE any
    /// interruptible `.await` (including writing the response frame and awaiting `ClientAck`) and
    /// stays here until resolved or acknowledged, so shutdown abort loses nothing.
    pending_compensations: StdMutex<Vec<QueuedCompensation>>,
    /// Set while a background retry is running, so follow-ups are never retried concurrently.
    compensation_retry_running: AtomicBool,
}

/// Releases `ServerContext::compensation_retry_running` when dropped, including when the retry
/// that created it is abandoned.
struct CompensationRetryRunning<'a>(&'a ServerContext);

impl Drop for CompensationRetryRunning<'_> {
    fn drop(&mut self) {
        self.0
            .compensation_retry_running
            .store(false, Ordering::Release);
    }
}

/// Clears `in_flight_inline` when inline compensation returns or is aborted on shutdown so the
/// shutdown flush and background retry loop immediately see the unresolved item.
struct InlineCompensationGuard<'a> {
    ctx: &'a ServerContext,
    action: PendingCompensation,
}

impl Drop for InlineCompensationGuard<'_> {
    fn drop(&mut self) {
        self.ctx.clear_inline_in_flight(&self.action);
    }
}

impl ServerContext {
    fn lock_pending_compensations(&self) -> std::sync::MutexGuard<'_, Vec<QueuedCompensation>> {
        crate::lock_unpoisoned(&self.pending_compensations)
    }

    fn queue_compensation(&self, action: PendingCompensation, in_flight_inline: bool) {
        self.lock_pending_compensations().push(QueuedCompensation {
            action,
            background_attempts: 0,
            in_flight_inline,
        });
    }

    fn clear_inline_in_flight(&self, action: &PendingCompensation) {
        if let Some(queued) = self
            .lock_pending_compensations()
            .iter_mut()
            .find(|queued| queued.action == *action)
        {
            queued.in_flight_inline = false;
        }
    }

    fn pending_compensations(&self) -> Vec<QueuedCompensation> {
        self.lock_pending_compensations().clone()
    }

    fn has_ready_pending_compensations(&self) -> bool {
        self.lock_pending_compensations()
            .iter()
            .any(|queued| !queued.in_flight_inline)
    }

    fn has_pending_compensations(&self) -> bool {
        !self.lock_pending_compensations().is_empty()
    }

    fn remove_compensation(&self, action: &PendingCompensation) {
        self.lock_pending_compensations()
            .retain(|queued| queued.action != *action);
    }

    /// Gives every ready queued follow-up one bounded attempt, unless a flush is already running.
    ///
    /// A flush works through a snapshot of the ready queue and removes a follow-up only once it is
    /// resolved, so being dropped part-way leaves every unresolved follow-up queued. Under
    /// [`FlushBudget::ShutdownDeadline`], the remaining budget is dynamically sliced across the
    /// remaining items before each attempt so no item is starved even when many items are queued.
    async fn flush_pending_compensations(&self, budget: FlushBudget) {
        if self.compensation_retry_running.swap(true, Ordering::AcqRel) {
            return;
        }
        let _running = CompensationRetryRunning(self);

        let ready: Vec<QueuedCompensation> = self
            .pending_compensations()
            .into_iter()
            .filter(|item| !item.in_flight_inline)
            .collect();
        for (idx, item) in ready.iter().enumerate() {
            let attempt_timeout = match budget {
                FlushBudget::PerAttempt(timeout) => timeout,
                FlushBudget::ShutdownDeadline(deadline) => {
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    let remaining_items = u32::try_from(ready.len() - idx).unwrap_or(u32::MAX);
                    let slice = remaining
                        .checked_div(remaining_items)
                        .unwrap_or(remaining)
                        .min(COMPENSATION_ATTEMPT_TIMEOUT);
                    if slice.is_zero() {
                        break;
                    }
                    slice
                }
            };
            let attempts = item.background_attempts + 1;
            let resolved =
                match tokio::time::timeout(attempt_timeout, self.try_compensate_once(&item.action))
                    .await
                {
                    Ok(resolved) => resolved,
                    Err(_) => {
                        tracing::warn!(
                            action = ?item.action,
                            timeout_ms = attempt_timeout.as_millis(),
                            "background compensation attempt timed out"
                        );
                        false
                    }
                };
            if resolved {
                self.remove_compensation(&item.action);
            } else if attempts < COMPENSATION_MAX_BACKGROUND_ATTEMPTS {
                self.record_background_attempt(&item.action, attempts);
            } else {
                self.give_up(&item.action, attempts);
            }
        }
    }

    fn record_background_attempt(&self, action: &PendingCompensation, attempts: u32) {
        if let Some(queued) = self
            .lock_pending_compensations()
            .iter_mut()
            .find(|queued| queued.action == *action)
        {
            queued.background_attempts = attempts;
        }
    }

    /// Stops retrying `action` and records what that leaves behind.
    fn give_up(&self, action: &PendingCompensation, attempts: u32) {
        self.remove_compensation(action);
        let consequence = match action {
            PendingCompensation::ReleaseLease(_) => {
                "the lease stays held until `reap_expired_leases` reclaims it (or a human calls `resume_agent`/`force_release` if paused)"
            }
            PendingCompensation::ResumeTakeover { .. } => {
                "the device stays paused until a human calls `resume_agent`"
            }
        };
        tracing::error!(
            ?action,
            attempts,
            consequence,
            "compensation did not succeed within its retry budget and will not be retried again"
        );
    }

    /// Attempts a single compensation step. Returns `true` when resolved (or already absent).
    async fn try_compensate_once(&self, action: &PendingCompensation) -> bool {
        match action {
            PendingCompensation::ReleaseLease(lease_id) => {
                match self.fleet.release(lease_id).await {
                    Ok(())
                    | Err(PodraError::InvalidLease { .. } | PodraError::DeviceNotFound { .. }) => {
                        self.lease_owners.remove(lease_id);
                        true
                    }
                    Err(err) => {
                        tracing::warn!(%lease_id, error = %err, "compensating lease release failed");
                        false
                    }
                }
            }
            PendingCompensation::ResumeTakeover {
                device_id,
                takeover_id,
            } => match self
                .fleet
                .resume_takeover(device_id, *takeover_id, ResumeMode::IfUnclaimed)
                .await
            {
                Ok(())
                | Err(
                    PodraError::NotInHumanTakeover { .. }
                    | PodraError::TakeoverAlreadyClaimed { .. }
                    | PodraError::DeviceNotFound { .. },
                ) => true,
                Err(err) => {
                    tracing::warn!(
                        %device_id,
                        takeover_id,
                        error = %err,
                        "compensating takeover resume failed"
                    );
                    false
                }
            },
        }
    }

    /// Authenticates the request when the server requires tokens and checks that the caller's
    /// role may issue it. `Ok(None)` means the server accepts every caller of its own user.
    fn admit(&self, envelope: &RequestEnvelope) -> Result<Option<Principal>, PodraError> {
        let Some(auth) = self.auth.as_ref() else {
            return Ok(None);
        };
        let principal = auth.authenticate(envelope.auth_token.as_ref())?;
        self.lease_owners.authorize(principal, &envelope.request)?;
        Ok(Some(principal))
    }

    /// Returns the compensation follow-up required if `response` commits state that must be undone
    /// when the reply cannot be delivered to the caller.
    fn compensation_action(
        requires_receipt_ack: bool,
        response: &DaemonResponse,
    ) -> Option<PendingCompensation> {
        if !requires_receipt_ack {
            return None;
        }
        match response {
            DaemonResponse::Ok {
                payload: DaemonResult::Lease(lease),
            } => Some(PendingCompensation::ReleaseLease(lease.id.clone())),
            // Nobody received the takeover ticket, so no operator can be holding this takeover.
            DaemonResponse::Ok {
                payload: DaemonResult::Takeover(ticket),
            } => Some(PendingCompensation::ResumeTakeover {
                device_id: ticket.device_id.clone(),
                takeover_id: ticket.takeover_id,
            }),
            _ => None,
        }
    }

    /// Runs immediate inline retry attempts for an already-queued compensation obligation.
    ///
    /// Callers must queue `action` with `in_flight_inline = true` (guarded by
    /// [`InlineCompensationGuard`]) before any interruptible `.await`, so aborting during either
    /// response delivery or inline retries leaves the obligation queued for shutdown handling.
    async fn run_inline_compensation(&self, action: &PendingCompensation, reason: &str) {
        for attempt in 0..COMPENSATION_IMMEDIATE_ATTEMPTS {
            if attempt > 0 {
                let delay =
                    COMPENSATION_BACKOFF.saturating_mul(u32::try_from(attempt).unwrap_or(1));
                tokio::time::sleep(delay).await;
            }
            let resolved = tokio::time::timeout(
                COMPENSATION_ATTEMPT_TIMEOUT,
                self.try_compensate_once(action),
            )
            .await
            .unwrap_or(false);
            if resolved {
                self.remove_compensation(action);
                return;
            }
        }

        tracing::warn!(
            ?action,
            reason,
            "immediate compensation exhausted retries; leaving queued for background retry"
        );
    }
}

/// Handle to a running [`DaemonServer`] background task.
pub struct DaemonHandle {
    socket_path: PathBuf,
    shutdown_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<(), PodraError>>,
}

impl DaemonHandle {
    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Signals graceful shutdown and awaits server cleanup (including socket removal).
    pub async fn shutdown(self) -> Result<(), PodraError> {
        let _ = self.shutdown_tx.send(true);
        self.task.await.map_err(|err| PodraError::Transport {
            message: format!("daemon task join failed: {err}"),
        })?
    }
}

/// Unix-domain-socket server exposing [`FleetControl`] to local CLI, MCP, and GUI clients.
///
/// Trust boundary: `DaemonServer` validates that the socket parent directory is owned by the
/// daemon UID and neither group- nor world-writable (`0o700` for newly created dirs), that no
/// directory above it can be replaced by another local user, sets owner-only socket permissions
/// (`0o600`), serializes pathname ownership with a per-path interprocess `flock`, and verifies
/// kernel peer credentials (`peer_cred().uid() == geteuid()`) on every accepted connection.
///
/// By default, all same-UID clients share single-user `Fleet` authority. Call [`Self::with_auth`]
/// to require capability tokens and enforce `Human`, `Agent`, and `Observer` roles among same-UID
/// processes.
pub struct DaemonServer {
    socket_path: PathBuf,
    listener: UnixListener,
    fleet: Arc<dyn FleetControl>,
    auth: Option<Arc<DaemonAuth>>,
    limits: DaemonLimits,
    _cleanup: SocketCleanupGuard,
}

impl DaemonServer {
    /// Binds a Unix domain socket at `socket_path`, removing any stale leftover socket file first.
    ///
    /// Returns [`PodraError::Transport`] if the parent directory is owned by another UID or is
    /// group/world-writable, if another live or draining daemon already owns `socket_path`, or if
    /// `socket_path` exists and is not a Unix domain socket.
    pub fn bind(socket_path: PathBuf, fleet: Arc<dyn FleetControl>) -> Result<Self, PodraError> {
        let expected_uid = current_euid();
        if let Some(parent) = socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            DirBuilder::new()
                .recursive(true)
                .mode(SOCKET_DIR_MODE)
                .create(parent)
                .map_err(|err| PodraError::Transport {
                    message: format!(
                        "failed to create socket parent directory {}: {err}",
                        parent.display()
                    ),
                })?;
        }
        validate_socket_parent_dir(&socket_path, expected_uid)?;

        // Reject existing non-socket paths before creating a sibling lockfile.
        if let Ok(metadata) = std::fs::symlink_metadata(&socket_path)
            && !metadata.file_type().is_socket()
        {
            return Err(PodraError::Transport {
                message: format!(
                    "refusing to remove non-socket path at {}",
                    socket_path.display()
                ),
            });
        }

        let lock_file = acquire_socket_lock(&socket_path)?;

        if let Ok(metadata) = std::fs::symlink_metadata(&socket_path) {
            if !metadata.file_type().is_socket() {
                return Err(PodraError::Transport {
                    message: format!(
                        "refusing to remove non-socket path at {}",
                        socket_path.display()
                    ),
                });
            }
            match StdUnixStream::connect(&socket_path) {
                Ok(_) => {
                    return Err(PodraError::Transport {
                        message: format!(
                            "another podra daemon is already listening on {}",
                            socket_path.display()
                        ),
                    });
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                    ) =>
                {
                    if let Err(remove_err) = std::fs::remove_file(&socket_path)
                        && remove_err.kind() != std::io::ErrorKind::NotFound
                    {
                        return Err(PodraError::Transport {
                            message: format!(
                                "failed to remove stale socket {}: {remove_err}",
                                socket_path.display()
                            ),
                        });
                    }
                }
                Err(err) => {
                    return Err(PodraError::Transport {
                        message: format!(
                            "refusing to unlink existing socket {} after probe error: {err}",
                            socket_path.display()
                        ),
                    });
                }
            }
        }

        // Bind under the per-path lock and immediately tighten permissions to 0o600 without
        // mutating process-global `umask`. Kernel peer-UID verification in `serve()` also blocks
        // any non-owner UID before request bytes are read.
        let listener = UnixListener::bind(&socket_path).map_err(|err| PodraError::Transport {
            message: format!(
                "failed to bind Unix socket {}: {err}",
                socket_path.display()
            ),
        })?;

        if let Err(err) =
            std::fs::set_permissions(&socket_path, Permissions::from_mode(SOCKET_FILE_MODE))
        {
            let _ = std::fs::remove_file(&socket_path);
            return Err(PodraError::Transport {
                message: format!(
                    "failed to restrict permissions on Unix socket {}: {err}",
                    socket_path.display()
                ),
            });
        }

        let meta = std::fs::symlink_metadata(&socket_path).map_err(|err| {
            let _ = std::fs::remove_file(&socket_path);
            PodraError::Transport {
                message: format!(
                    "failed to stat bound Unix socket {}: {err}",
                    socket_path.display()
                ),
            }
        })?;

        let cleanup = SocketCleanupGuard {
            path: socket_path.clone(),
            dev: meta.dev(),
            ino: meta.ino(),
            _lock_file: lock_file,
        };

        Ok(Self {
            socket_path,
            listener,
            fleet,
            auth: None,
            limits: DaemonLimits::default(),
            _cleanup: cleanup,
        })
    }

    /// Enables capability-token role authorization (`Human`, `Agent`, `Observer`) on this server.
    #[must_use]
    pub fn with_auth(mut self, auth: DaemonAuth) -> Self {
        self.auth = Some(Arc::new(auth));
        self
    }

    /// Overrides connection admission and initial-read timeout limits.
    #[must_use]
    pub fn with_limits(mut self, limits: DaemonLimits) -> Self {
        self.limits = DaemonLimits {
            max_connections: limits.max_connections.max(1),
            max_pending_auth: limits.max_pending_auth.max(1),
            initial_read_timeout: limits.initial_read_timeout.max(Duration::from_millis(10)),
        };
        self
    }

    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Spawns [`Self::serve`] onto the current Tokio runtime and returns a shutdown handle.
    #[must_use]
    pub fn spawn(self) -> DaemonHandle {
        let socket_path = self.socket_path.clone();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(self.serve(shutdown_rx));
        DaemonHandle {
            socket_path,
            shutdown_tx,
            task,
        }
    }

    /// Runs the accept loop until `shutdown` transitions to `true`, drains active connections,
    /// and removes the socket file.
    pub async fn serve(self, mut shutdown: watch::Receiver<bool>) -> Result<(), PodraError> {
        let DaemonServer {
            listener,
            fleet,
            auth,
            limits,
            _cleanup,
            ..
        } = self;
        let lease_owners = auth
            .as_ref()
            .map_or_else(|| Arc::new(LeaseOwnership::default()), |a| a.lease_owners());
        let ctx = Arc::new(ServerContext {
            fleet,
            auth,
            lease_owners,
            limits,
            pending_auth_sem: Arc::new(Semaphore::new(limits.max_pending_auth)),
            reconcile_notify: Notify::new(),
            pending_compensations: StdMutex::new(Vec::new()),
            compensation_retry_running: AtomicBool::new(false),
        });
        let conn_sem = Arc::new(Semaphore::new(limits.max_connections));
        // When token auth is enabled, subscribe to Fleet's lifecycle events so expired or
        // detached leases are retired from `lease_owners` even without client `list_devices` calls.
        let mut auth_events_rx = if ctx.auth.is_some() {
            ctx.fleet.subscribe().await.ok()
        } else {
            None
        };
        let expected_uid = current_euid();
        let mut connections: JoinSet<()> = JoinSet::new();
        if ctx.auth.is_some() {
            // Run one startup reconciliation so leases that expired between replacement servers
            // are pruned immediately even if no new events arrive.
            ctx.reconcile_notify.notify_one();
            let ctx = Arc::clone(&ctx);
            let mut reconcile_shutdown = shutdown.clone();
            connections.spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        () = wait_for_shutdown(&mut reconcile_shutdown) => break,
                        () = ctx.reconcile_notify.notified() => {
                            let snapshot_gen = ctx.lease_owners.snapshot_gen();
                            if let Ok(devices) = ctx.fleet.list_devices().await {
                                ctx.lease_owners.prune_to_devices(&devices, snapshot_gen);
                            }
                        }
                    }
                }
            });
        }
        // Deadline of the next background retry. `None` fires as soon as a follow-up is queued,
        // and each flush pushes the deadline a full interval out so retries stay spaced.
        let mut next_compensation_retry: Option<tokio::time::Instant> = None;

        loop {
            while connections.try_join_next().is_some() {}

            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown) => break,
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
                event_res = async {
                    match auth_events_rx.as_mut() {
                        Some(rx) => Some(rx.recv().await),
                        None => std::future::pending().await,
                    }
                }, if auth_events_rx.is_some() => {
                    match event_res {
                        Some(Ok(event)) if matches!(
                            event.kind,
                            FleetEventKind::LeaseChanged {
                                state: DeviceState::Idle,
                                ..
                            } | FleetEventKind::DeviceRemoved { .. }
                        ) => {
                            ctx.reconcile_notify.notify_one();
                        }
                        Some(Err(broadcast::error::RecvError::Lagged(_))) => {
                            ctx.reconcile_notify.notify_one();
                        }
                        Some(Err(broadcast::error::RecvError::Closed)) => {
                            auth_events_rx = None;
                        }
                        _ => {}
                    }
                }
                _ = tokio::time::sleep_until(
                    next_compensation_retry.unwrap_or_else(tokio::time::Instant::now),
                ), if ctx.has_ready_pending_compensations() => {
                    next_compensation_retry = Some(
                        tokio::time::Instant::now() + COMPENSATION_RETRY_INTERVAL,
                    );
                    let ctx = Arc::clone(&ctx);
                    connections.spawn(async move {
                        ctx.flush_pending_compensations(FlushBudget::PerAttempt(
                            COMPENSATION_ATTEMPT_TIMEOUT,
                        ))
                        .await;
                    });
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _addr)) => {
                            let Ok(conn_permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                                tracing::warn!("dropping daemon connection: max_connections limit reached");
                                drop(stream);
                                continue;
                            };
                            match check_peer_credentials(&stream, expected_uid) {
                                Ok(()) => {}
                                Err(PeerCredError::Disconnected(err)) => {
                                    tracing::debug!(
                                        error = %err,
                                        "daemon peer closed connection before credential check"
                                    );
                                    continue;
                                }
                                Err(PeerCredError::Rejected(err)) => {
                                    tracing::warn!(
                                        error = %err,
                                        "rejected unauthorized daemon peer connection"
                                    );
                                    continue;
                                }
                            }
                            let ctx = Arc::clone(&ctx);
                            let conn_shutdown = shutdown.clone();
                            connections.spawn(async move {
                                let _conn_permit = conn_permit;
                                if let Err(err) = handle_connection(stream, ctx, conn_shutdown).await {
                                    tracing::debug!(error = %err, "daemon client connection ended with error");
                                }
                            });
                        }
                        Err(err) => {
                            tracing::warn!(error = %err, "failed to accept Unix socket connection");
                            tokio::select! {
                                biased;
                                () = wait_for_shutdown(&mut shutdown) => break,
                                () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {}
                            }
                        }
                    }
                }
            }
        }

        // Stop accepting new connections before draining active ones.
        drop(listener);

        let drain_result = tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, async {
            while connections.join_next().await.is_some() {}
        })
        .await;

        if drain_result.is_err() {
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        }

        // Follow-ups still queued after draining get one last attempt before the socket goes away.
        // Dynamically slice the remaining shutdown budget across remaining items so no item starves.
        if ctx.has_pending_compensations() {
            let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
            ctx.flush_pending_compensations(FlushBudget::ShutdownDeadline(deadline))
                .await;
        }
        let unresolved = ctx.pending_compensations();
        if !unresolved.is_empty() {
            tracing::error!(
                unresolved = ?unresolved.iter().map(|queued| queued.action.clone()).collect::<Vec<_>>(),
                "shutting down with follow-ups that could not be completed; they will not be retried"
            );
        }

        drop(_cleanup);
        Ok(())
    }
}

struct SocketCleanupGuard {
    path: PathBuf,
    dev: u64,
    ino: u64,
    // Kept open until after `Drop::drop` removes the owned socket so no concurrent starter can
    // race pathname cleanup during shutdown draining.
    _lock_file: File,
}

impl Drop for SocketCleanupGuard {
    fn drop(&mut self) {
        match std::fs::symlink_metadata(&self.path) {
            Ok(meta)
                if meta.file_type().is_socket()
                    && meta.dev() == self.dev
                    && meta.ino() == self.ino =>
            {
                if let Err(err) = std::fs::remove_file(&self.path)
                    && err.kind() != std::io::ErrorKind::NotFound
                {
                    tracing::warn!(
                        path = %self.path.display(),
                        error = %err,
                        "failed to remove daemon socket on shutdown"
                    );
                }
            }
            Ok(_) => {
                tracing::warn!(
                    path = %self.path.display(),
                    "skipping daemon socket removal because pathname ownership changed"
                );
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    path = %self.path.display(),
                    error = %err,
                    "failed to stat daemon socket during shutdown cleanup"
                );
            }
        }
    }
}

fn lock_file_path(socket_path: &Path) -> PathBuf {
    let mut os: OsString = socket_path.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

fn acquire_socket_lock(socket_path: &Path) -> Result<File, PodraError> {
    let lock_path = lock_file_path(socket_path);
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .mode(SOCKET_FILE_MODE)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&lock_path)
        .map_err(|err| PodraError::Transport {
            message: format!(
                "failed to open daemon lockfile {}: {err}",
                lock_path.display()
            ),
        })?;

    let meta = file.metadata().map_err(|err| PodraError::Transport {
        message: format!(
            "failed to stat daemon lockfile {}: {err}",
            lock_path.display()
        ),
    })?;
    if !meta.file_type().is_file() {
        return Err(PodraError::Transport {
            message: format!(
                "daemon lockfile {} is not a regular file",
                lock_path.display()
            ),
        });
    }
    require_owner("daemon lockfile", &lock_path, meta.uid(), current_euid())?;

    loop {
        // SAFETY: `file.as_raw_fd()` is a valid open descriptor owned by `file`.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(file);
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == std::io::ErrorKind::WouldBlock {
            return Err(PodraError::Transport {
                message: format!(
                    "another podra daemon already owns socket {}",
                    socket_path.display()
                ),
            });
        }
        return Err(PodraError::Transport {
            message: format!(
                "failed to lock daemon lockfile {}: {err}",
                lock_path.display()
            ),
        });
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

async fn handle_connection(
    stream: UnixStream,
    ctx: Arc<ServerContext>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), PodraError> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let pending_auth_permit: OwnedSemaphorePermit =
        match Arc::clone(&ctx.pending_auth_sem).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let error = PodraError::Transport {
                    message: "daemon pending-auth connection limit reached".to_owned(),
                };
                let _ = tokio::time::timeout(
                    ctx.limits.initial_read_timeout,
                    write_frame(&mut write_half, &DaemonResponse::Err { error }),
                )
                .await;
                return Ok(());
            }
        };

    let read_res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => return Ok(()),
        res = tokio::time::timeout(
            ctx.limits.initial_read_timeout,
            read_frame::<_, RequestEnvelope>(&mut reader),
        ) => match res {
            Ok(inner) => inner,
            Err(_) => Err(PodraError::Protocol {
                message: "timed out waiting for initial daemon request frame".to_owned(),
            }),
        },
    };

    let envelope = match read_res {
        Ok(Some(env)) => env,
        Ok(None) => return Ok(()),
        Err(error @ PodraError::Protocol { .. }) => {
            let _ = write_frame(&mut write_half, &DaemonResponse::Err { error }).await;
            return Ok(());
        }
        Err(err) => return Err(err),
    };

    if envelope.protocol_version != PROTOCOL_VERSION {
        let error = PodraError::Protocol {
            message: format!(
                "unsupported daemon protocol version {} (daemon supports v{PROTOCOL_VERSION})",
                envelope.protocol_version
            ),
        };
        let _ = write_frame(&mut write_half, &DaemonResponse::Err { error }).await;
        return Ok(());
    }

    let principal = match ctx.admit(&envelope) {
        Ok(principal) => principal,
        Err(error) => {
            let _ = write_frame(&mut write_half, &DaemonResponse::Err { error }).await;
            return Ok(());
        }
    };
    // Release the pre-auth slot before entering long-lived subscriptions or parked calls.
    drop(pending_auth_permit);

    if matches!(envelope.request, DaemonRequest::Subscribe) {
        match ctx.fleet.subscribe().await {
            Ok(mut rx) => {
                write_frame(
                    &mut write_half,
                    &DaemonResponse::Ok {
                        payload: DaemonResult::Subscribed,
                    },
                )
                .await?;

                loop {
                    tokio::select! {
                        biased;
                        () = wait_for_shutdown(&mut shutdown) => break,
                        peer = reader.fill_buf() => {
                            match peer {
                                Ok([]) | Err(_) => break,
                                Ok(buf) => {
                                    // Consume any unexpected trailing bytes so fill_buf does not spin.
                                    let len = buf.len();
                                    reader.consume(len);
                                }
                            }
                        }
                        item = rx.recv() => {
                            let frame = match item {
                                Ok(mut event) => {
                                    if let Some(p) = principal {
                                        ctx.lease_owners.redact_event(p, &mut event);
                                    }
                                    EventStreamFrame::Event { event: Box::new(event) }
                                }
                                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                    EventStreamFrame::Lagged { skipped }
                                }
                                Err(broadcast::error::RecvError::Closed) => break,
                            };
                            tokio::select! {
                                biased;
                                () = wait_for_shutdown(&mut shutdown) => break,
                                res = write_frame(&mut write_half, &frame) => res?,
                            }
                        }
                    }
                }
            }
            Err(error) => {
                write_frame(&mut write_half, &DaemonResponse::Err { error }).await?;
            }
        }
        return Ok(());
    }

    let requires_receipt_ack = envelope.request.requires_receipt_ack();
    let dispatch_result = if requires_receipt_ack {
        // Let committing dispatches finish within the server's drain timeout so wrapped
        // `FleetControl` implementations that commit before returning still record ownership
        // or enqueue compensation.
        dispatch_request(&ctx, principal, envelope.request).await
    } else {
        tokio::select! {
            biased;
            res = dispatch_request(&ctx, principal, envelope.request) => res,
            () = wait_for_shutdown(&mut shutdown) => return Ok(()),
        }
    };
    let response = match dispatch_result {
        Ok(payload) => DaemonResponse::Ok { payload },
        Err(error) => DaemonResponse::Err { error },
    };
    // Queue compensation BEFORE encoding or awaiting the socket write so a shutdown abort during
    // response delivery or ClientAck wait still leaves the committed lease or takeover queued.
    let pending_action = ServerContext::compensation_action(requires_receipt_ack, &response);
    let inline_guard = pending_action.as_ref().map(|action| {
        ctx.queue_compensation(action.clone(), true);
        InlineCompensationGuard {
            ctx: &ctx,
            action: action.clone(),
        }
    });

    match encode_frame(&response) {
        Ok(encoded) => {
            if let Err(write_err) = write_encoded_frame(&mut write_half, &encoded).await {
                if let Some(action) = &pending_action {
                    ctx.run_inline_compensation(action, "socket write failure")
                        .await;
                }
                return Err(write_err);
            }
            if let Some(action) = &pending_action {
                let acked = tokio::select! {
                    biased;
                    res = tokio::time::timeout(
                        CLIENT_ACK_TIMEOUT,
                        read_frame::<_, ClientAck>(&mut reader),
                    ) => res.is_ok_and(|inner| matches!(inner, Ok(Some(ClientAck)))),
                    () = wait_for_shutdown(&mut shutdown) => {
                        // One brief non-stalling grace read lets an already-written ClientAck
                        // settle before shutdown treats the receipt as unacknowledged.
                        tokio::time::timeout(
                            Duration::from_millis(25),
                            read_frame::<_, ClientAck>(&mut reader),
                        )
                        .await
                        .is_ok_and(|inner| matches!(inner, Ok(Some(ClientAck))))
                    }
                };
                if acked {
                    ctx.remove_compensation(action);
                } else {
                    ctx.run_inline_compensation(action, "missing client receipt ack")
                        .await;
                }
            }
            Ok(())
        }
        Err(error) => {
            if let Some(action) = &pending_action {
                ctx.run_inline_compensation(action, "frame encoding failure")
                    .await;
            }
            drop(inline_guard);
            write_frame(&mut write_half, &DaemonResponse::Err { error }).await
        }
    }
}

fn record_lease_grant(
    ctx: &ServerContext,
    principal: Option<Principal>,
    lease: crate::types::Lease,
) -> DaemonResult {
    if let Some(p) = principal {
        ctx.lease_owners.record(lease.id.clone(), p.id);
        // Reconcile after recording in case a short-TTL lease already expired before
        // `record()` ran; generation-aware pruning preserves still-active grants.
        ctx.reconcile_notify.notify_one();
    }
    DaemonResult::Lease(lease)
}

fn finish_lease_release(
    ctx: &ServerContext,
    lease_id: &LeaseId,
    res: Result<(), PodraError>,
) -> Result<DaemonResult, PodraError> {
    if res.is_ok() || matches!(res, Err(PodraError::InvalidLease { .. })) {
        ctx.lease_owners.remove(lease_id);
    }
    res?;
    Ok(DaemonResult::Unit)
}

async fn dispatch_request(
    ctx: &ServerContext,
    principal: Option<Principal>,
    request: DaemonRequest,
) -> Result<DaemonResult, PodraError> {
    let fleet = ctx.fleet.as_ref();
    match request {
        DaemonRequest::SpawnIdleDevice(spec) => {
            Ok(DaemonResult::Device(fleet.spawn_idle_device(spec).await?))
        }
        DaemonRequest::StopIdleDevice { device_id } => {
            fleet.stop_idle_device(&device_id).await?;
            Ok(DaemonResult::Unit)
        }
        DaemonRequest::ListDevices => {
            // Capture the ownership generation BEFORE reading Fleet inventory so concurrent
            // Acquire/BindAgent grants committed during this call are never pruned.
            let snapshot_gen = ctx.lease_owners.snapshot_gen();
            let mut devices = fleet.list_devices().await?;
            ctx.lease_owners.prune_to_devices(&devices, snapshot_gen);
            if let Some(p) = principal {
                for dev in &mut devices {
                    ctx.lease_owners.redact_state(p, &mut dev.state);
                }
            }
            Ok(DaemonResult::Devices(devices))
        }
        DaemonRequest::Acquire(req) => Ok(record_lease_grant(
            ctx,
            principal,
            fleet.acquire(req).await?,
        )),
        DaemonRequest::Release { lease_id } => {
            finish_lease_release(ctx, &lease_id, fleet.release(&lease_id).await)
        }
        DaemonRequest::ForceRelease { lease_id } => {
            finish_lease_release(ctx, &lease_id, fleet.force_release(&lease_id).await)
        }
        DaemonRequest::BindAgent { agent, device_id } => Ok(record_lease_grant(
            ctx,
            principal,
            fleet.bind_agent(agent, &device_id).await?,
        )),
        DaemonRequest::PauseForHuman { device_id } => Ok(DaemonResult::Takeover(
            fleet.pause_for_human(&device_id).await?,
        )),
        DaemonRequest::ResumeAgent { device_id } => {
            fleet.resume_agent(&device_id).await?;
            Ok(DaemonResult::Unit)
        }
        DaemonRequest::ResumeTakeover {
            device_id,
            takeover_id,
            mode,
        } => {
            fleet.resume_takeover(&device_id, takeover_id, mode).await?;
            Ok(DaemonResult::Unit)
        }
        DaemonRequest::Snapshot { target, op } => {
            Ok(DaemonResult::Snapshot(fleet.snapshot(target, op).await?))
        }
        DaemonRequest::Exec { target, op } => Ok(DaemonResult::Exec(fleet.exec(target, op).await?)),
        DaemonRequest::Subscribe => Err(PodraError::Protocol {
            message: "subscribe must be handled on streaming path".to_owned(),
        }),
    }
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
