use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::BufReader;
use tokio::net::UnixStream;
use tokio::sync::broadcast;

use crate::daemon::AuthToken;
use crate::daemon::protocol::{
    ClientAck, DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, RequestEnvelope,
    read_frame, write_frame,
};
use crate::daemon::trust::{
    current_euid, validate_socket_file, validate_socket_parent_dir, verify_peer_credentials,
};
use crate::error::PodraError;
use crate::fleet::FleetControl;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceOp, DeviceOpResult, DeviceSnapshot, FleetEvent,
    Lease, LeaseId, ResumeMode, SnapshotInfo, SnapshotOp, TakeoverTicket, Target,
};

const DEFAULT_CLIENT_EVENT_CAPACITY: usize = 256;
const SUBSCRIBER_LIVENESS_POLL: Duration = Duration::from_millis(250);

/// Unix-domain-socket [`FleetControl`] adapter talking to [`super::DaemonServer`].
///
/// Before it sends anything, the client checks that the socket path is a socket owned by the
/// current user in a directory no other local user can replace, and that the process at the
/// other end runs as the same user. A path that fails these checks is refused with
/// [`PodraError::Transport`] rather than connected to.
#[derive(Debug, Clone)]
pub struct DaemonClient {
    socket_path: PathBuf,
    event_channel_capacity: usize,
    auth_token: Option<AuthToken>,
}

impl DaemonClient {
    #[must_use]
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            event_channel_capacity: DEFAULT_CLIENT_EVENT_CAPACITY,
            auth_token: None,
        }
    }

    #[must_use]
    pub fn with_event_channel_capacity(mut self, capacity: usize) -> Self {
        self.event_channel_capacity = capacity.max(16);
        self
    }

    #[must_use]
    pub fn with_auth_token(mut self, token: impl Into<AuthToken>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    async fn connect(&self) -> Result<UnixStream, PodraError> {
        let expected_uid = current_euid();
        validate_socket_parent_dir(&self.socket_path, expected_uid)?;

        let meta =
            std::fs::symlink_metadata(&self.socket_path).map_err(|err| PodraError::Transport {
                message: format!(
                    "failed to stat daemon socket {}: {err}",
                    self.socket_path.display()
                ),
            })?;
        validate_socket_file(&meta, &self.socket_path, expected_uid)?;

        let stream = UnixStream::connect(&self.socket_path)
            .await
            .map_err(|err| PodraError::Transport {
                message: format!(
                    "failed to connect to daemon socket {}: {err}",
                    self.socket_path.display()
                ),
            })?;

        verify_peer_credentials(&stream, expected_uid)?;
        Ok(stream)
    }

    fn envelope(&self, request: DaemonRequest) -> RequestEnvelope {
        RequestEnvelope::new(request, self.auth_token.clone())
    }

    async fn send_request(
        &self,
        request: DaemonRequest,
        eof_message: &'static str,
    ) -> Result<
        (
            DaemonResult,
            BufReader<tokio::net::unix::OwnedReadHalf>,
            tokio::net::unix::OwnedWriteHalf,
        ),
        PodraError,
    > {
        let stream = self.connect().await?;
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        write_frame(&mut write_half, &self.envelope(request)).await?;

        let response = read_frame::<_, DaemonResponse>(&mut reader)
            .await?
            .ok_or_else(|| PodraError::Transport {
                message: eof_message.to_owned(),
            })?;

        match response {
            DaemonResponse::Ok { payload } => Ok((payload, reader, write_half)),
            DaemonResponse::Err { error } => Err(error),
        }
    }

    async fn rpc_expect<T>(
        &self,
        method: &str,
        request: DaemonRequest,
        extract: fn(DaemonResult) -> Option<T>,
    ) -> Result<T, PodraError> {
        let needs_ack = request.requires_receipt_ack();
        let (res, _, mut write_half) = self
            .send_request(
                request,
                "daemon closed connection before sending a response",
            )
            .await?;
        let variant = res.variant_name();
        let value = extract(res).ok_or_else(|| PodraError::Protocol {
            message: format!("unexpected response variant `{variant}` for {method}"),
        })?;
        if needs_ack {
            // Propagate ACK write failure so the caller never receives a receipt that the server
            // is actively compensating/revoking because the ACK was lost.
            write_frame(&mut write_half, &ClientAck).await?;
        }
        Ok(value)
    }

    async fn rpc_unit(&self, method: &str, request: DaemonRequest) -> Result<(), PodraError> {
        self.rpc_expect(method, request, |res| match res {
            DaemonResult::Unit => Some(()),
            _ => None,
        })
        .await
    }
}

#[async_trait]
impl FleetControl for DaemonClient {
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        self.rpc_expect(
            "list_devices",
            DaemonRequest::ListDevices,
            |res| match res {
                DaemonResult::Devices(devices) => Some(devices),
                _ => None,
            },
        )
        .await
    }

    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        self.rpc_expect("acquire", DaemonRequest::Acquire(req), |res| match res {
            DaemonResult::Lease(lease) => Some(lease),
            _ => None,
        })
        .await
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.rpc_unit(
            "release",
            DaemonRequest::Release {
                lease_id: lease_id.clone(),
            },
        )
        .await
    }

    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.rpc_unit(
            "force_release",
            DaemonRequest::ForceRelease {
                lease_id: lease_id.clone(),
            },
        )
        .await
    }

    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        self.rpc_expect(
            "bind_agent",
            DaemonRequest::BindAgent {
                agent,
                device_id: device_id.clone(),
            },
            |res| match res {
                DaemonResult::Lease(lease) => Some(lease),
                _ => None,
            },
        )
        .await
    }

    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        self.rpc_expect(
            "pause_for_human",
            DaemonRequest::PauseForHuman {
                device_id: device_id.clone(),
            },
            |res| match res {
                DaemonResult::Takeover(ticket) => Some(ticket),
                _ => None,
            },
        )
        .await
    }

    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.rpc_unit(
            "resume_agent",
            DaemonRequest::ResumeAgent {
                device_id: device_id.clone(),
            },
        )
        .await
    }

    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError> {
        self.rpc_unit(
            "resume_takeover",
            DaemonRequest::ResumeTakeover {
                device_id: device_id.clone(),
                takeover_id,
                mode,
            },
        )
        .await
    }

    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        self.rpc_expect(
            "snapshot",
            DaemonRequest::Snapshot { target, op },
            |res| match res {
                DaemonResult::Snapshot(info) => Some(info),
                _ => None,
            },
        )
        .await
    }

    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        self.rpc_expect(
            "exec",
            DaemonRequest::Exec { target, op },
            |res| match res {
                DaemonResult::Exec(result) => Some(result),
                _ => None,
            },
        )
        .await
    }

    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        let (payload, mut reader, write_half) = self
            .send_request(
                DaemonRequest::Subscribe,
                "daemon closed connection before confirming subscription",
            )
            .await?;

        if !matches!(payload, DaemonResult::Subscribed) {
            return Err(PodraError::Protocol {
                message: format!(
                    "unexpected response variant `{}` for subscribe",
                    payload.variant_name()
                ),
            });
        }

        let (tx, rx) = broadcast::channel(self.event_channel_capacity);
        tokio::spawn(async move {
            // Keep write_half alive for the duration of the subscription stream.
            let _keep_write_open = write_half;
            let no_receivers = wait_for_no_receivers(&tx);
            tokio::pin!(no_receivers);
            loop {
                if tx.receiver_count() == 0 {
                    break;
                }
                let frame_res = tokio::select! {
                    biased;
                    () = &mut no_receivers => break,
                    res = read_frame::<_, EventStreamFrame>(&mut reader) => res,
                };

                match frame_res {
                    Ok(Some(EventStreamFrame::Event { event })) => {
                        if tx.send(*event).is_err() {
                            break;
                        }
                    }
                    Ok(Some(EventStreamFrame::Lagged { skipped })) => {
                        // `broadcast::Receiver<FleetEvent>` cannot synthesize a remote `Lagged`
                        // error without fabricating events, so close the stream to surface the
                        // discontinuity explicitly and let callers reconnect and resynchronize.
                        tracing::warn!(
                            skipped,
                            "daemon event stream lagged on server; closing subscription for resync"
                        );
                        break;
                    }
                    Ok(None) => break,
                    Err(err) => {
                        tracing::debug!(error = %err, "daemon event stream framing failed");
                        break;
                    }
                }
            }
        });

        Ok(rx)
    }
}

async fn wait_for_no_receivers(tx: &broadcast::Sender<FleetEvent>) {
    while tx.receiver_count() > 0 {
        tokio::time::sleep(SUBSCRIBER_LIVENESS_POLL).await;
    }
}
