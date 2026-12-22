use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tokio::io::BufReader;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, watch};

use crate::daemon::protocol::{
    DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, read_frame, write_frame,
};
use crate::error::PodraError;
use crate::fleet::FleetControl;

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
}

impl DaemonServer {
    /// Binds a Unix domain socket at `socket_path`, removing any stale leftover socket file first.
    ///
    /// Returns [`PodraError::Transport`] if another live daemon is already accepting connections
    /// on `socket_path`.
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

        if std::fs::symlink_metadata(&socket_path).is_ok() {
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

        Ok(Self {
            socket_path,
            listener,
            fleet,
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

    /// Runs the accept loop until `shutdown` transitions to `true`, then removes the socket file.
    pub async fn serve(self, mut shutdown: watch::Receiver<bool>) -> Result<(), PodraError> {
        let _cleanup = SocketCleanupGuard {
            path: self.socket_path.clone(),
        };

        loop {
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
                accepted = self.listener.accept() => {
                    match accepted {
                        Ok((stream, _addr)) => {
                            let fleet = Arc::clone(&self.fleet);
                            let conn_shutdown = shutdown.clone();
                            tokio::spawn(async move {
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

async fn handle_connection(
    stream: UnixStream,
    fleet: Arc<dyn FleetControl>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), PodraError> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let request = match read_frame::<_, DaemonRequest>(&mut reader).await {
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
                    tokio::select! {
                        biased;
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                break;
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

    let response = match dispatch_request(fleet.as_ref(), request).await {
        Ok(payload) => DaemonResponse::Ok { payload },
        Err(error) => DaemonResponse::Err { error },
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
