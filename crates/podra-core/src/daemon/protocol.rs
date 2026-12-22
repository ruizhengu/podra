use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::PodraError;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceOp, DeviceOpResult, DeviceSnapshot, FleetEvent,
    Lease, LeaseId, SnapshotInfo, SnapshotOp, TakeoverTicket, Target,
};

/// Maximum allowed single JSON-RPC frame size (16 MiB).
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Newline-delimited JSON-RPC request sent by [`super::DaemonClient`] to [`super::DaemonServer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", rename_all = "snake_case")]
pub enum DaemonRequest {
    ListDevices,
    Acquire(AcquireRequest),
    Release {
        lease_id: LeaseId,
    },
    BindAgent {
        agent: AgentIdentity,
        device_id: DeviceId,
    },
    PauseForHuman {
        device_id: DeviceId,
    },
    ResumeAgent {
        device_id: DeviceId,
    },
    Snapshot {
        target: Target,
        op: SnapshotOp,
    },
    Exec {
        target: Target,
        op: DeviceOp,
    },
    Subscribe,
}

/// Successful payload variants returned inside [`DaemonResponse::Ok`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "result", content = "data", rename_all = "snake_case")]
pub enum DaemonResult {
    Devices(Vec<DeviceSnapshot>),
    Lease(Lease),
    Unit,
    Takeover(TakeoverTicket),
    Snapshot(SnapshotInfo),
    Exec(DeviceOpResult),
    Subscribed,
}

/// Top-level JSON-RPC response frame.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DaemonResponse {
    Ok { payload: DaemonResult },
    Err { error: PodraError },
}

/// Stream frame written on a subscribed Unix socket connection after `DaemonResult::Subscribed`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub enum EventStreamFrame {
    Event { event: Box<FleetEvent> },
    Lagged { skipped: u64 },
}

/// Serializes `value` as a single newline-delimited JSON frame and flushes the stream.
pub async fn write_frame<W, T>(writer: &mut W, value: &T) -> Result<(), PodraError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut encoded = serde_json::to_vec(value).map_err(|err| PodraError::Protocol {
        message: format!("failed to serialize frame: {err}"),
    })?;
    if encoded.len() > MAX_FRAME_BYTES {
        return Err(PodraError::Protocol {
            message: format!(
                "encoded frame size {} exceeds maximum {}",
                encoded.len(),
                MAX_FRAME_BYTES
            ),
        });
    }
    encoded.push(b'\n');
    writer
        .write_all(&encoded)
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("socket write failed: {err}"),
        })?;
    writer.flush().await.map_err(|err| PodraError::Transport {
        message: format!("socket flush failed: {err}"),
    })?;
    Ok(())
}

/// Reads a single bounded newline-delimited JSON frame. Returns `Ok(None)` on clean EOF.
pub async fn read_frame<R, T>(reader: &mut R) -> Result<Option<T>, PodraError>
where
    R: AsyncBufRead + Unpin,
    T: DeserializeOwned,
{
    let mut buf = Vec::new();
    // Allow up to MAX_FRAME_BYTES payload plus optional "\r\n" terminator.
    let read_limit = (MAX_FRAME_BYTES as u64).saturating_add(2);
    let mut limited = reader.take(read_limit);
    let bytes_read =
        limited
            .read_until(b'\n', &mut buf)
            .await
            .map_err(|err| PodraError::Transport {
                message: format!("socket read failed: {err}"),
            })?;

    if bytes_read == 0 {
        return Ok(None);
    }

    if !buf.ends_with(b"\n") && buf.len() > MAX_FRAME_BYTES {
        return Err(PodraError::Protocol {
            message: format!("frame exceeded maximum size of {MAX_FRAME_BYTES} bytes"),
        });
    }

    if buf.ends_with(b"\n") {
        buf.pop();
        if buf.ends_with(b"\r") {
            buf.pop();
        }
    }

    if buf.len() > MAX_FRAME_BYTES {
        return Err(PodraError::Protocol {
            message: format!("frame exceeded maximum size of {MAX_FRAME_BYTES} bytes"),
        });
    }

    let parsed = serde_json::from_slice(&buf).map_err(|err| PodraError::Protocol {
        message: format!("invalid JSON frame: {err}"),
    })?;
    Ok(Some(parsed))
}
