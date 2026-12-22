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
}

#[async_trait]
impl FleetControl for DaemonClient {
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        match self.rpc(DaemonRequest::ListDevices).await? {
            DaemonResult::Devices(devices) => Ok(devices),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for list_devices: {other:?}"),
            }),
        }
    }

    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        match self.rpc(DaemonRequest::Acquire(req)).await? {
            DaemonResult::Lease(lease) => Ok(lease),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for acquire: {other:?}"),
            }),
        }
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        match self
            .rpc(DaemonRequest::Release {
                lease_id: lease_id.clone(),
            })
            .await?
        {
            DaemonResult::Unit => Ok(()),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for release: {other:?}"),
            }),
        }
    }

    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        match self
            .rpc(DaemonRequest::BindAgent {
                agent,
                device_id: device_id.clone(),
            })
            .await?
        {
            DaemonResult::Lease(lease) => Ok(lease),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for bind_agent: {other:?}"),
            }),
        }
    }

    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        match self
            .rpc(DaemonRequest::PauseForHuman {
                device_id: device_id.clone(),
            })
            .await?
        {
            DaemonResult::Takeover(ticket) => Ok(ticket),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for pause_for_human: {other:?}"),
            }),
        }
    }

    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        match self
            .rpc(DaemonRequest::ResumeAgent {
                device_id: device_id.clone(),
            })
            .await?
        {
            DaemonResult::Unit => Ok(()),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for resume_agent: {other:?}"),
            }),
        }
    }

    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        match self.rpc(DaemonRequest::Snapshot { target, op }).await? {
            DaemonResult::Snapshot(info) => Ok(info),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for snapshot: {other:?}"),
            }),
        }
    }

    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        match self.rpc(DaemonRequest::Exec { target, op }).await? {
            DaemonResult::Exec(result) => Ok(result),
            other => Err(PodraError::Protocol {
                message: format!("unexpected response for exec: {other:?}"),
            }),
        }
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
                    message: format!("unexpected response for subscribe: {payload:?}"),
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
