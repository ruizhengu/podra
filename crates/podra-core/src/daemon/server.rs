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
            if StdUnixStream::connect(&socket_path).is_ok() {
                return Err(PodraError::Transport {
                    message: format!(
                        "another podra daemon is already listening on {}",
                        socket_path.display()
                    ),
                });
            }
            if let Err(err) = std::fs::remove_file(&socket_path)
                && err.kind() != std::io::ErrorKind::NotFound
            {
                return Err(PodraError::Transport {
                    message: format!(
                        "failed to remove stale socket {}: {err}",
                        socket_path.display()
                    ),
                });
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
