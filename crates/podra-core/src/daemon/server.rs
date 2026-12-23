use std::ffi::OsString;
use std::fs::{DirBuilder, File, OpenOptions, Permissions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

use crate::daemon::protocol::{
    DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, encode_frame, read_frame,
    write_encoded_frame, write_frame,
};
use crate::error::PodraError;
use crate::fleet::FleetControl;

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const SOCKET_DIR_MODE: u32 = 0o700;
const SOCKET_FILE_MODE: u32 = 0o600;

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
/// Trust boundary: `DaemonServer` enforces same-UID local admission by restricting newly created
/// parent directories (`0o700`), setting owner-only socket permissions (`0o600`), serializing
/// pathname ownership with a per-path interprocess `flock`, and verifying kernel peer credentials
/// (`peer_cred().uid() == geteuid()`) on every accepted connection.
pub struct DaemonServer {
    socket_path: PathBuf,
    listener: UnixListener,
    fleet: Arc<dyn FleetControl>,
    _cleanup: SocketCleanupGuard,
}

impl DaemonServer {
    /// Binds a Unix domain socket at `socket_path`, removing any stale leftover socket file first.
    ///
    /// Returns [`PodraError::Transport`] if another live or draining daemon already owns
    /// `socket_path` or if `socket_path` exists and is not a Unix domain socket.
    pub fn bind(socket_path: PathBuf, fleet: Arc<dyn FleetControl>) -> Result<Self, PodraError> {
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
            _cleanup: cleanup,
        })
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
            _cleanup,
            ..
        } = self;
        let expected_uid = current_euid();
        let mut connections: JoinSet<()> = JoinSet::new();

        loop {
            while connections.try_join_next().is_some() {}

            if *shutdown.borrow() {
                break;
            }

            tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _addr)) => {
                            if let Err(err) = verify_peer_credentials(&stream, expected_uid) {
                                tracing::warn!(error = %err, "rejected unauthorized daemon peer connection");
                                continue;
                            }
                            let fleet = Arc::clone(&fleet);
                            let conn_shutdown = shutdown.clone();
                            connections.spawn(async move {
                                if let Err(err) = handle_connection(stream, fleet, conn_shutdown).await {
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
    let expected_uid = current_euid();
    if meta.uid() != expected_uid {
        return Err(PodraError::Transport {
            message: format!(
                "daemon lockfile {} is owned by uid {} (expected {})",
                lock_path.display(),
                meta.uid(),
                expected_uid
            ),
        });
    }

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

fn current_euid() -> u32 {
    // SAFETY: `geteuid` is thread-safe and has no preconditions.
    unsafe { libc::geteuid() }
}

fn verify_peer_credentials(stream: &UnixStream, expected_uid: u32) -> Result<(), PodraError> {
    let cred = stream.peer_cred().map_err(|err| PodraError::Transport {
        message: format!("failed to inspect peer credentials: {err}"),
    })?;
    if cred.uid() != expected_uid {
        return Err(PodraError::Transport {
            message: format!(
                "unauthorized peer uid {} (expected {})",
                cred.uid(),
                expected_uid
            ),
        });
    }
    Ok(())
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
    fleet: Arc<dyn FleetControl>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), PodraError> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let read_res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => return Ok(()),
        res = read_frame::<_, DaemonRequest>(&mut reader) => res,
    };

    let request = match read_res {
        Ok(Some(req)) => req,
        Ok(None) => return Ok(()),
        Err(error @ PodraError::Protocol { .. }) => {
            let _ = write_frame(&mut write_half, &DaemonResponse::Err { error }).await;
            return Ok(());
        }
        Err(err) => return Err(err),
    };

    if matches!(request, DaemonRequest::Subscribe) {
        match fleet.subscribe().await {
            Ok(mut rx) => {
                write_frame(
                    &mut write_half,
                    &DaemonResponse::Ok {
                        payload: DaemonResult::Subscribed,
                    },
                )
                .await?;

                loop {
                    if *shutdown.borrow() {
                        break;
                    }
                    tokio::select! {
                        biased;
                        () = wait_for_shutdown(&mut shutdown) => {
                            break;
                        }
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
                                Ok(event) => EventStreamFrame::Event { event: Box::new(event) },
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

    let response = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => return Ok(()),
        res = dispatch_request(fleet.as_ref(), request) => match res {
            Ok(payload) => DaemonResponse::Ok { payload },
            Err(error) => DaemonResponse::Err { error },
        },
    };
    match encode_frame(&response) {
        Ok(encoded) => {
            if let Err(write_err) = write_encoded_frame(&mut write_half, &encoded).await {
                compensate_unacknowledged_lease(fleet.as_ref(), &response, "socket write failure")
                    .await;
                return Err(write_err);
            }
            Ok(())
        }
        Err(error @ PodraError::Protocol { .. }) => {
            compensate_unacknowledged_lease(fleet.as_ref(), &response, "frame size limit").await;
            write_frame(&mut write_half, &DaemonResponse::Err { error }).await
        }
        Err(err) => Err(err),
    }
}

async fn compensate_unacknowledged_lease(
    fleet: &dyn FleetControl,
    response: &DaemonResponse,
    reason: &str,
) {
    if let DaemonResponse::Ok {
        payload: DaemonResult::Lease(lease),
    } = response
        && let Err(release_err) = fleet.release(&lease.id).await
    {
        tracing::warn!(
            lease_id = %lease.id,
            reason,
            error = %release_err,
            "failed to compensate unacknowledged lease"
        );
    }
}

async fn dispatch_request(
    fleet: &dyn FleetControl,
    request: DaemonRequest,
) -> Result<DaemonResult, PodraError> {
    match request {
        DaemonRequest::ListDevices => Ok(DaemonResult::Devices(fleet.list_devices().await?)),
        DaemonRequest::Acquire(req) => Ok(DaemonResult::Lease(fleet.acquire(req).await?)),
        DaemonRequest::Release { lease_id } => {
            fleet.release(&lease_id).await?;
            Ok(DaemonResult::Unit)
        }
        DaemonRequest::BindAgent { agent, device_id } => Ok(DaemonResult::Lease(
            fleet.bind_agent(agent, &device_id).await?,
        )),
        DaemonRequest::PauseForHuman { device_id } => Ok(DaemonResult::Takeover(
            fleet.pause_for_human(&device_id).await?,
        )),
        DaemonRequest::ResumeAgent { device_id } => {
            fleet.resume_agent(&device_id).await?;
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
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener as StdUnixListener;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::config::FleetConfig;
    use crate::daemon::DaemonClient;
    use crate::daemon::protocol::MAX_FRAME_BYTES;
    use crate::fleet::Fleet;
    use crate::testing::{FakeDeviceBackend, FakeMemoryProbe};
    use crate::types::{
        AcquireRequest, AgentIdentity, DeviceId, DeviceKind, DeviceOp, DeviceOpResult,
        DeviceSnapshot, FleetEvent, FleetEventKind, Lease, LeaseId, SnapshotInfo, SnapshotOp,
        TakeoverTicket, Target,
    };

    const GIB: u64 = 1024 * 1024 * 1024;

    fn spawn_test_daemon(config: FleetConfig) -> (tempfile::TempDir, PathBuf, DaemonHandle) {
        let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
        let socket_path = temp_dir.path().join("daemon.sock");
        let backend = Arc::new(FakeDeviceBackend::new());
        let probe = FakeMemoryProbe::new(16 * GIB);
        backend.link_memory_probe(probe.clone(), config.clone_ram_estimate_bytes);
        let fleet = Arc::new(Fleet::with_memory_probe(backend, config, Arc::new(probe)));
        let handle = DaemonServer::bind(socket_path.clone(), fleet)
            .expect("DaemonServer::bind failed")
            .spawn();
        (temp_dir, socket_path, handle)
    }

    #[tokio::test]
    async fn daemon_handles_malformed_and_oversized_frames_without_crashing() {
        let (_dir, socket_path, handle) = spawn_test_daemon(FleetConfig::default());

        // 1. Malformed JSON returns a structured PodraError::Protocol response.
        {
            let stream = UnixStream::connect(&socket_path)
                .await
                .expect("connect failed");
            let (read_half, mut write_half) = stream.into_split();
            write_half
                .write_all(b"{not-valid-json\n")
                .await
                .expect("write failed");
            write_half.flush().await.expect("flush failed");

            let mut reader = BufReader::new(read_half);
            let resp = read_frame::<_, DaemonResponse>(&mut reader)
                .await
                .expect("read_frame failed")
                .expect("expected protocol error response");
            assert!(matches!(
                resp,
                DaemonResponse::Err {
                    error: PodraError::Protocol { .. }
                }
            ));
        }

        // 2. Oversized frame (> MAX_FRAME_BYTES) returns PodraError::Protocol without crashing daemon.
        {
            let stream = UnixStream::connect(&socket_path)
                .await
                .expect("connect failed");
            let (read_half, mut write_half) = stream.into_split();
            let oversized = vec![b'a'; MAX_FRAME_BYTES + 16];
            let _ = write_half.write_all(&oversized).await;
            let _ = write_half.write_all(b"\n").await;
            let _ = write_half.flush().await;

            let mut reader = BufReader::new(read_half);
            let resp = read_frame::<_, DaemonResponse>(&mut reader)
                .await
                .expect("read_frame failed")
                .expect("expected protocol error response for oversized frame");
            assert!(matches!(
                resp,
                DaemonResponse::Err {
                    error: PodraError::Protocol { .. }
                }
            ));
        }

        // 3. Daemon remains completely healthy for normal clients afterward.
        let devices = DaemonClient::new(socket_path)
            .list_devices()
            .await
            .expect("daemon should remain healthy after malformed/oversized frames");
        assert!(devices.is_empty());

        handle.shutdown().await.expect("daemon shutdown failed");
    }

    #[tokio::test]
    async fn daemon_event_subscription_recovers_from_lagged_stream() {
        let config = FleetConfig {
            event_channel_capacity: 16,
            ..Default::default()
        };
        let (_dir, socket_path, handle) = spawn_test_daemon(config);
        let client = DaemonClient::new(socket_path.clone()).with_event_channel_capacity(16);

        // Raw socket subscriber that intentionally stops reading so the kernel socket buffer
        // backpressures the server and forces `broadcast::RecvError::Lagged` on the server side.
        let raw_stream = UnixStream::connect(&socket_path)
            .await
            .expect("raw connect failed");
        let (raw_read, mut raw_write) = raw_stream.into_split();
        let mut raw_reader = BufReader::new(raw_read);
        write_frame(&mut raw_write, &DaemonRequest::Subscribe)
            .await
            .expect("raw subscribe write failed");
        let raw_ack = read_frame::<_, DaemonResponse>(&mut raw_reader)
            .await
            .expect("raw ack read failed")
            .expect("expected raw ack");
        assert!(matches!(
            raw_ack,
            DaemonResponse::Ok {
                payload: DaemonResult::Subscribed
            }
        ));

        let mut rx = client.subscribe().await.expect("subscribe failed");
        let lease = client
            .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
            .await
            .expect("acquire failed");

        // Emit a burst large enough to overflow both the 16-slot broadcast channel and the socket buffer.
        for _ in 0..80 {
            client
                .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
                .await
                .expect("exec failed");
        }

        // Emit a sentinel operation after the burst and verify both subscribers recover and receive it.
        client
            .exec(
                Target::Lease(lease.id.clone()),
                DeviceOp::OpenDeepLink {
                    uri: "podra://after-lag".to_owned(),
                },
            )
            .await
            .expect("sentinel exec failed");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut saw_raw_lagged = false;
        let mut saw_raw_sentinel = false;
        while !saw_raw_sentinel {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out draining raw lagged subscriber (saw_raw_lagged={saw_raw_lagged})"
            );
            let frame = tokio::time::timeout(
                remaining,
                read_frame::<_, EventStreamFrame>(&mut raw_reader),
            )
            .await
            .expect("timed out reading raw frame")
            .expect("raw frame error")
            .expect("raw stream closed early");
            match frame {
                EventStreamFrame::Lagged { skipped } if skipped > 0 => {
                    saw_raw_lagged = true;
                }
                EventStreamFrame::Lagged { .. } => {}
                EventStreamFrame::Event { event } => {
                    if matches!(
                        event.kind,
                        FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                        if action == "open_deep_link"
                    ) {
                        saw_raw_sentinel = true;
                    }
                }
            }
        }
        assert!(
            saw_raw_lagged,
            "expected server to emit EventStreamFrame::Lagged under backpressure"
        );

        let mut saw_sentinel = false;
        let mut saw_closed_for_resync = false;
        while !saw_sentinel && !saw_closed_for_resync {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for post-lag event or resync close over daemon subscription"
            );
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(ev)) => {
                    if matches!(
                        ev.kind,
                        FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                        if action == "open_deep_link"
                    ) {
                        saw_sentinel = true;
                    }
                }
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    // Server-side lag closes the client stream so callers can reconnect & resync.
                    saw_closed_for_resync = true;
                }
                Err(_) => panic!("timed out waiting for post-lag event"),
            }
        }
        if saw_closed_for_resync {
            let mut reconnected = client.subscribe().await.expect("resync subscribe failed");
            client
                .exec(
                    Target::Lease(lease.id.clone()),
                    DeviceOp::OpenDeepLink {
                        uri: "podra://after-resync".to_owned(),
                    },
                )
                .await
                .expect("post-resync exec failed");
            let ev = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Ok(ev) = reconnected.recv().await
                        && matches!(
                            ev.kind,
                            FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                            if action == "open_deep_link"
                        )
                    {
                        break ev;
                    }
                }
            })
            .await
            .expect("timed out waiting for event on reconnected subscription");
            assert!(ev.seq > 0);
        }

        handle.shutdown().await.expect("daemon shutdown failed");
    }

    #[tokio::test]
    async fn daemon_bind_refuses_to_unlink_socket_on_permission_denied() {
        // SAFETY: `geteuid` is thread-safe and has no preconditions.
        if unsafe { libc::geteuid() } == 0 {
            // Root bypasses 000 socket permissions, so skip this assertion when running as root.
            return;
        }

        let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
        let socket_path = temp_dir.path().join("restricted.sock");
        let _live_listener =
            StdUnixListener::bind(&socket_path).expect("bind live listener failed");
        std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o000))
            .expect("chmod 000 failed");

        let backend = Arc::new(FakeDeviceBackend::new());
        let fleet = Arc::new(Fleet::with_memory_probe(
            backend,
            FleetConfig::default(),
            Arc::new(FakeMemoryProbe::new(16 * GIB)),
        ));

        let bind_res = DaemonServer::bind(socket_path.clone(), fleet);
        assert!(
            matches!(bind_res, Err(PodraError::Transport { .. })),
            "expected Transport error when probing restricted socket"
        );
        assert!(
            std::fs::symlink_metadata(&socket_path).is_ok(),
            "restricted socket must NOT be unlinked when connect fails with PermissionDenied"
        );

        let _ = std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600));
    }

    #[tokio::test]
    async fn daemon_bind_rejects_symlink_lockfile() {
        let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
        let socket_path = temp_dir.path().join("symlink-lock.sock");
        let target_file = temp_dir.path().join("target.txt");
        std::fs::write(&target_file, b"keep").expect("write target");
        std::os::unix::fs::symlink(&target_file, lock_file_path(&socket_path))
            .expect("create symlink lockfile");

        let fleet = Arc::new(Fleet::with_memory_probe(
            Arc::new(FakeDeviceBackend::new()),
            FleetConfig::default(),
            Arc::new(FakeMemoryProbe::new(16 * GIB)),
        ));
        let err = DaemonServer::bind(socket_path, fleet)
            .err()
            .expect("symlink lockfile must be rejected");
        assert!(matches!(err, PodraError::Transport { .. }));
    }

    #[tokio::test]
    async fn daemon_compensates_lease_when_client_disconnects_before_reading_response() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let socket_path = temp_dir.path().join("disconnect-compensate.sock");
        let backend = Arc::new(FakeDeviceBackend::new());
        let spawn_gate = backend.arm_spawn_gate();
        let fleet = Arc::new(Fleet::with_memory_probe(
            Arc::clone(&backend),
            FleetConfig::default(),
            Arc::new(FakeMemoryProbe::new(16 * GIB)),
        ));
        let handle = DaemonServer::bind(
            socket_path.clone(),
            Arc::clone(&fleet) as Arc<dyn FleetControl>,
        )
        .expect("bind failed")
        .spawn();

        let mut stream = UnixStream::connect(&socket_path)
            .await
            .expect("connect failed");
        write_frame(
            &mut stream,
            &DaemonRequest::Acquire(AcquireRequest::ephemeral(AgentIdentity::new("ephemeral"))),
        )
        .await
        .expect("write acquire failed");

        tokio::time::timeout(Duration::from_secs(2), spawn_gate.wait_entered())
            .await
            .expect("acquire did not enter backend.spawn_clone()");

        // Drop socket while spawn is in flight so the server's response write fails with
        // BrokenPipe and compensates by releasing the newly committed lease.
        drop(stream);
        spawn_gate.release();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if !backend.terminated_devices().is_empty()
                && fleet.list_devices().await.expect("list_devices").is_empty()
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "server did not compensate lease after client disconnected before reading response"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        handle.shutdown().await.expect("shutdown failed");
    }

    #[tokio::test]
    async fn daemon_bind_sets_owner_only_permissions_and_preserves_replaced_socket() {
        let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
        let socket_path = temp_dir.path().join("private").join("daemon.sock");
        let backend = Arc::new(FakeDeviceBackend::new());
        let fleet = Arc::new(Fleet::with_memory_probe(
            backend,
            FleetConfig::default(),
            Arc::new(FakeMemoryProbe::new(16 * GIB)),
        ));

        let server = DaemonServer::bind(socket_path.clone(), fleet).expect("bind failed");
        let dir_mode = std::fs::symlink_metadata(socket_path.parent().expect("parent"))
            .expect("parent meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "newly created socket dir must be 0o700");

        let sock_mode = std::fs::symlink_metadata(&socket_path)
            .expect("socket meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(sock_mode, 0o600, "bound Unix socket must be 0o600");

        // Even if an external actor replaces the pathname with a new socket inode,
        // dropping the old server must NOT unlink the replacement socket.
        std::fs::remove_file(&socket_path).expect("remove original socket");
        let _replacement =
            StdUnixListener::bind(&socket_path).expect("bind replacement listener failed");
        drop(server);
        assert!(
            std::fs::symlink_metadata(&socket_path).is_ok(),
            "old SocketCleanupGuard must not unlink a replaced socket inode"
        );
    }

    struct OversizedLeaseFleet {
        released: Arc<Mutex<Vec<LeaseId>>>,
    }

    #[async_trait]
    impl FleetControl for OversizedLeaseFleet {
        async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
            Ok(Vec::new())
        }

        async fn acquire(&self, _req: AcquireRequest) -> Result<Lease, PodraError> {
            Ok(Lease {
                id: LeaseId::new("oversized-lease-1"),
                device_id: DeviceId::new("emu-1"),
                serial: "emulator-5554".to_owned(),
                kind: DeviceKind::AndroidEmulator,
                agent: AgentIdentity::new("x".repeat(MAX_FRAME_BYTES)),
                ephemeral: true,
                acquired_at_ms: 1,
                expires_at_ms: 2,
            })
        }

        async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
            self.released
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(lease_id.clone());
            Ok(())
        }

        async fn bind_agent(
            &self,
            _agent: AgentIdentity,
            _device_id: &DeviceId,
        ) -> Result<Lease, PodraError> {
            self.acquire(AcquireRequest::ephemeral(AgentIdentity::new("a")))
                .await
        }

        async fn pause_for_human(
            &self,
            device_id: &DeviceId,
        ) -> Result<TakeoverTicket, PodraError> {
            Err(PodraError::DeviceNotFound {
                device_id: device_id.clone(),
            })
        }

        async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
            Err(PodraError::DeviceNotFound {
                device_id: device_id.clone(),
            })
        }

        async fn snapshot(
            &self,
            _target: Target,
            _op: SnapshotOp,
        ) -> Result<SnapshotInfo, PodraError> {
            Err(PodraError::NoAvailableDevice)
        }

        async fn exec(&self, _target: Target, _op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
            Err(PodraError::NoAvailableDevice)
        }

        async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
            let (_tx, rx) = broadcast::channel(16);
            Ok(rx)
        }
    }

    #[tokio::test]
    async fn daemon_compensates_and_returns_protocol_error_when_lease_response_exceeds_frame_limit()
    {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let socket_path = temp_dir.path().join("oversized.sock");
        let released = Arc::new(Mutex::new(Vec::new()));
        let fleet = Arc::new(OversizedLeaseFleet {
            released: Arc::clone(&released),
        });
        let handle = DaemonServer::bind(socket_path.clone(), fleet)
            .expect("bind failed")
            .spawn();

        let client = DaemonClient::new(socket_path);
        let err = client
            .acquire(AcquireRequest::ephemeral(AgentIdentity::new("small")))
            .await
            .expect_err("oversized lease response must fail with Protocol error");
        assert!(
            matches!(err, PodraError::Protocol { .. }),
            "expected Protocol error, got {err:?}"
        );
        let released_ids = released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert_eq!(released_ids, vec![LeaseId::new("oversized-lease-1")]);

        handle.shutdown().await.expect("shutdown failed");
    }

    #[tokio::test]
    async fn daemon_client_closes_subscription_on_server_lagged_frame() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let socket_path = temp_dir.path().join("mock-lag.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind mock");

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let (read_half, mut write_half) = stream.into_split();
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            reader.read_line(&mut line).await.expect("read subscribe");
            write_frame(
                &mut write_half,
                &DaemonResponse::Ok {
                    payload: DaemonResult::Subscribed,
                },
            )
            .await
            .expect("write ack");
            write_frame(&mut write_half, &EventStreamFrame::Lagged { skipped: 5 })
                .await
                .expect("write lagged");
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let client = DaemonClient::new(socket_path);
        let mut rx = client.subscribe().await.expect("subscribe failed");
        let recv_res = tokio::time::timeout(Duration::from_millis(500), rx.recv())
            .await
            .expect("client must surface server-side Lagged frame promptly");
        assert_eq!(recv_res, Err(broadcast::error::RecvError::Closed));
        server_task.abort();
    }

    #[tokio::test]
    async fn daemon_client_closes_socket_when_receivers_drop_mid_partial_frame() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let socket_path = temp_dir.path().join("mock-partial.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind mock");

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept");
            let (mut read_half, mut write_half) = stream.into_split();
            let mut req_buf = [0u8; 64];
            let _ = read_half.read(&mut req_buf).await;
            write_frame(
                &mut write_half,
                &DaemonResponse::Ok {
                    payload: DaemonResult::Subscribed,
                },
            )
            .await
            .expect("write ack");
            // Send a partial frame prefix with no newline terminator.
            write_half
                .write_all(b"{\"frame\":")
                .await
                .expect("write partial prefix");
            write_half.flush().await.expect("flush partial prefix");
            let mut eof_buf = [0u8; 16];
            let bytes = read_half.read(&mut eof_buf).await.expect("read eof");
            assert_eq!(bytes, 0, "expected client to close socket on receiver drop");
        });

        let client = DaemonClient::new(socket_path);
        let rx = client.subscribe().await.expect("subscribe failed");
        tokio::time::sleep(Duration::from_millis(30)).await;
        drop(rx);

        tokio::time::timeout(Duration::from_secs(1), server_task)
            .await
            .expect("client must close socket even mid-partial-frame when all receivers drop")
            .expect("server task panicked");
    }
}
