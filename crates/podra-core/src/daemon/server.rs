use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

use crate::daemon::protocol::{
    DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, read_frame, write_frame,
};
use crate::error::PodraError;
use crate::fleet::FleetControl;

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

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
pub struct DaemonServer {
    socket_path: PathBuf,
    listener: UnixListener,
    fleet: Arc<dyn FleetControl>,
    _cleanup: SocketCleanupGuard,
}

impl DaemonServer {
    /// Binds a Unix domain socket at `socket_path`, removing any stale leftover socket file first.
    ///
    /// Returns [`PodraError::Transport`] if another live daemon is already accepting connections
    /// on `socket_path` or if `socket_path` exists and is not a Unix domain socket.
    pub fn bind(socket_path: PathBuf, fleet: Arc<dyn FleetControl>) -> Result<Self, PodraError> {
        if let Some(parent) = socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|err| PodraError::Transport {
                message: format!(
                    "failed to create socket parent directory {}: {err}",
                    parent.display()
                ),
            })?;
        }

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

        let listener = UnixListener::bind(&socket_path).map_err(|err| PodraError::Transport {
            message: format!(
                "failed to bind Unix socket {}: {err}",
                socket_path.display()
            ),
        })?;
        let cleanup = SocketCleanupGuard {
            path: socket_path.clone(),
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
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _addr)) => {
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
}

impl Drop for SocketCleanupGuard {
    fn drop(&mut self) {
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
                            match item {
                                Ok(event) => {
                                    write_frame(&mut write_half, &EventStreamFrame::Event { event: Box::new(event) }).await?;
                                }
                                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                    write_frame(&mut write_half, &EventStreamFrame::Lagged { skipped }).await?;
                                }
                                Err(broadcast::error::RecvError::Closed) => break,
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
    write_frame(&mut write_half, &response).await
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

    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::config::FleetConfig;
    use crate::daemon::DaemonClient;
    use crate::daemon::protocol::MAX_FRAME_BYTES;
    use crate::fleet::Fleet;
    use crate::testing::{FakeDeviceBackend, FakeMemoryProbe};
    use crate::types::{AcquireRequest, AgentIdentity, DeviceOp, FleetEventKind, Target};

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
        while !saw_sentinel {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for post-lag event over daemon subscription"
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
                    panic!("subscription channel closed unexpectedly after lag");
                }
                Err(_) => panic!("timed out waiting for post-lag event"),
            }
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
}
