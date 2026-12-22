use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::broadcast;

use crate::daemon::protocol::{
    DaemonRequest, DaemonResponse, DaemonResult, EventStreamFrame, read_frame, write_frame,
};
use crate::error::PodraError;
use crate::fleet::FleetControl;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceOp, DeviceOpResult, DeviceSnapshot, FleetEvent,
    Lease, LeaseId, SnapshotInfo, SnapshotOp, TakeoverTicket, Target,
};

const DEFAULT_CLIENT_EVENT_CAPACITY: usize = 256;
const SUBSCRIBER_LIVENESS_POLL: Duration = Duration::from_millis(250);

/// Unix-domain-socket [`FleetControl`] adapter talking to [`super::DaemonServer`].
#[derive(Debug, Clone)]
pub struct DaemonClient {
    socket_path: PathBuf,
    event_channel_capacity: usize,
}

impl DaemonClient {
    #[must_use]
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            event_channel_capacity: DEFAULT_CLIENT_EVENT_CAPACITY,
        }
    }

    #[must_use]
    pub fn with_event_channel_capacity(mut self, capacity: usize) -> Self {
        self.event_channel_capacity = capacity.max(16);
        self
    }

    #[must_use]
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    async fn connect(&self) -> Result<UnixStream, PodraError> {
        UnixStream::connect(&self.socket_path)
            .await
            .map_err(|err| PodraError::Transport {
                message: format!(
                    "failed to connect to daemon socket {}: {err}",
                    self.socket_path.display()
                ),
            })
    }

    async fn rpc(&self, request: DaemonRequest) -> Result<DaemonResult, PodraError> {
        let stream = self.connect().await?;
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        write_frame(&mut write_half, &request).await?;

        let response = read_frame::<_, DaemonResponse>(&mut reader)
            .await?
            .ok_or_else(|| PodraError::Transport {
                message: "daemon closed connection before sending a response".to_owned(),
            })?;

        match response {
            DaemonResponse::Ok { payload } => Ok(payload),
            DaemonResponse::Err { error } => Err(error),
        }
    }

    async fn rpc_expect<T>(
        &self,
        method: &str,
        request: DaemonRequest,
        extract: fn(DaemonResult) -> Option<T>,
    ) -> Result<T, PodraError> {
        let res = self.rpc(request).await?;
        let variant = res.variant_name();
        extract(res).ok_or_else(|| PodraError::Protocol {
            message: format!("unexpected response variant `{variant}` for {method}"),
        })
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
        let stream = self.connect().await?;
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        write_frame(&mut write_half, &DaemonRequest::Subscribe).await?;

        let response = read_frame::<_, DaemonResponse>(&mut reader)
            .await?
            .ok_or_else(|| PodraError::Transport {
                message: "daemon closed connection before confirming subscription".to_owned(),
            })?;

        match response {
            DaemonResponse::Ok {
                payload: DaemonResult::Subscribed,
            } => {}
            DaemonResponse::Err { error } => return Err(error),
            DaemonResponse::Ok { payload } => {
                return Err(PodraError::Protocol {
                    message: format!(
                        "unexpected response variant `{}` for subscribe",
                        payload.variant_name()
                    ),
                });
            }
        }

        let (tx, rx) = broadcast::channel(self.event_channel_capacity);
        tokio::spawn(async move {
            // Keep write_half alive for the duration of the subscription stream.
            let _keep_write_open = write_half;
            loop {
                if tx.receiver_count() == 0 {
                    break;
                }
                // `fill_buf` is cancel-safe: cancelling it keeps buffered bytes inside `BufReader`.
                let has_data = tokio::select! {
                    biased;
                    () = tokio::time::sleep(SUBSCRIBER_LIVENESS_POLL) => {
                        continue;
                    }
                    buf_res = reader.fill_buf() => match buf_res {
                        Ok([]) => false,
                        Ok(_) => true,
                        Err(err) => {
                            tracing::debug!(error = %err, "daemon event stream read failed");
                            false
                        }
                    }
                };
                if !has_data {
                    break;
                }

                match read_frame::<_, EventStreamFrame>(&mut reader).await {
                    Ok(Some(EventStreamFrame::Event { event })) => {
                        if tx.send(*event).is_err() {
                            break;
                        }
                    }
                    Ok(Some(EventStreamFrame::Lagged { skipped })) => {
                        tracing::warn!(skipped, "daemon event stream lagged on server");
                        if tx.receiver_count() == 0 {
                            break;
                        }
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
