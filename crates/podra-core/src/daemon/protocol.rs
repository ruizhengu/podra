use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::AuthToken;
use crate::error::PodraError;
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceOp, DeviceOpResult, DeviceSnapshot, DeviceSpec,
    FleetEvent, Lease, LeaseId, ResumeMode, SnapshotInfo, SnapshotOp, TakeoverTicket, Target,
};

/// Maximum allowed single JSON-RPC frame size (16 MiB).
pub(super) const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Wire protocol version spoken by [`super::DaemonClient`] and [`super::DaemonServer`].
pub(super) const PROTOCOL_VERSION: u32 = 1;

const fn default_protocol_version() -> u32 {
    PROTOCOL_VERSION
}

/// A [`DaemonRequest`] together with the wire protocol version and optional authentication token.
///
/// Flattening keeps request payloads compact while allowing version checks before dispatch.
#[derive(Serialize, Deserialize)]
pub(super) struct RequestEnvelope {
    #[serde(default = "default_protocol_version")]
    pub(super) protocol_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) auth_token: Option<AuthToken>,
    #[serde(flatten)]
    pub(super) request: DaemonRequest,
}

impl RequestEnvelope {
    pub(super) fn new(request: DaemonRequest, auth_token: Option<AuthToken>) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            auth_token,
            request,
        }
    }
}

/// Newline-delimited JSON-RPC request sent by [`super::DaemonClient`] to [`super::DaemonServer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", rename_all = "snake_case")]
pub(super) enum DaemonRequest {
    SpawnIdleDevice(DeviceSpec),
    StopIdleDevice {
        device_id: DeviceId,
    },
    ListDevices,
    Acquire(AcquireRequest),
    Release {
        lease_id: LeaseId,
    },
    ForceRelease {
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
    ResumeTakeover {
        device_id: DeviceId,
        takeover_id: u64,
        #[serde(default)]
        mode: ResumeMode,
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

impl DaemonRequest {
    /// Returns `true` for requests that commit a lease or takeover and require a post-decode
    /// [`ClientAck`] before [`super::DaemonServer`] releases its pending compensation.
    pub(super) const fn requires_receipt_ack(&self) -> bool {
        matches!(
            self,
            Self::Acquire(_) | Self::BindAgent { .. } | Self::PauseForHuman { .. }
        )
    }
}

/// Successful payload variants returned inside [`DaemonResponse::Ok`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "result", content = "data", rename_all = "snake_case")]
pub(super) enum DaemonResult {
    Device(DeviceSnapshot),
    Devices(Vec<DeviceSnapshot>),
    Lease(Lease),
    Unit,
    Takeover(TakeoverTicket),
    Snapshot(SnapshotInfo),
    Exec(DeviceOpResult),
    Subscribed,
}

impl DaemonResult {
    pub(super) const fn variant_name(&self) -> &'static str {
        match self {
            Self::Device(_) => "device",
            Self::Devices(_) => "devices",
            Self::Lease(_) => "lease",
            Self::Unit => "unit",
            Self::Takeover(_) => "takeover",
            Self::Snapshot(_) => "snapshot",
            Self::Exec(_) => "exec",
            Self::Subscribed => "subscribed",
        }
    }
}

/// Top-level JSON-RPC response frame.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(super) enum DaemonResponse {
    Ok { payload: DaemonResult },
    Err { error: PodraError },
}

/// Acknowledgment sent by [`super::DaemonClient`] after decoding a receipt-bearing response
/// (`Acquire`, `BindAgent`, or `PauseForHuman`), allowing [`super::DaemonServer`] to release its
/// pending compensation only once the caller actually holds the receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct ClientAck;

/// Stream frame written on a subscribed Unix socket connection after `DaemonResult::Subscribed`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "frame", rename_all = "snake_case")]
pub(super) enum EventStreamFrame {
    Event { event: Box<FleetEvent> },
    Lagged { skipped: u64 },
}

/// Serializes `value` into a bounded newline-delimited JSON frame buffer.
pub(super) fn encode_frame<T: Serialize>(value: &T) -> Result<Vec<u8>, PodraError> {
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
    Ok(encoded)
}

/// Writes an already-encoded frame buffer and flushes the stream.
pub(super) async fn write_encoded_frame<W>(writer: &mut W, encoded: &[u8]) -> Result<(), PodraError>
where
    W: AsyncWrite + Unpin,
{
    writer
        .write_all(encoded)
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("socket write failed: {err}"),
        })?;
    writer.flush().await.map_err(|err| PodraError::Transport {
        message: format!("socket flush failed: {err}"),
    })?;
    Ok(())
}

/// Serializes `value` as a single newline-delimited JSON frame and flushes the stream.
pub(super) async fn write_frame<W, T>(writer: &mut W, value: &T) -> Result<(), PodraError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let encoded = encode_frame(value)?;
    write_encoded_frame(writer, &encoded).await
}

/// Reads a single bounded newline-delimited JSON frame. Returns `Ok(None)` on clean EOF.
pub(super) async fn read_frame<R, T>(reader: &mut R) -> Result<Option<T>, PodraError>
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

    if !buf.ends_with(b"\n") {
        if buf.len() > MAX_FRAME_BYTES {
            return Err(PodraError::Protocol {
                message: format!("frame exceeded maximum size of {MAX_FRAME_BYTES} bytes"),
            });
        }
        return Err(PodraError::Protocol {
            message: "unterminated JSON frame before EOF".to_owned(),
        });
    }
    buf.pop();
    if buf.ends_with(b"\r") {
        buf.pop();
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

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncWriteExt, BufReader};

    use super::*;
    use crate::types::{AgentIdentity, DeviceId, FleetEventKind, LeaseId};

    #[tokio::test]
    async fn write_and_read_frame_roundtrip_and_eof() {
        let (mut writer, reader) = tokio::io::duplex(4096);
        let mut reader = BufReader::new(reader);

        let frame = EventStreamFrame::Event {
            event: Box::new(FleetEvent {
                seq: 7,
                timestamp_ms: 1_700_000_000_000,
                kind: FleetEventKind::AgentActionParked {
                    device_id: DeviceId::new("emu-1"),
                    lease_id: LeaseId::new("lease-1"),
                    agent: AgentIdentity::new("claude"),
                    action: "app_install".to_owned(),
                },
            }),
        };

        write_frame(&mut writer, &frame)
            .await
            .expect("write_frame failed");
        write_frame(&mut writer, &EventStreamFrame::Lagged { skipped: 3 })
            .await
            .expect("write_frame lagged failed");
        drop(writer);

        let first = read_frame::<_, EventStreamFrame>(&mut reader)
            .await
            .expect("read_frame 1 failed")
            .expect("expected first frame");
        assert!(matches!(
            first,
            EventStreamFrame::Event { event }
            if event.seq == 7
                && matches!(
                    event.kind,
                    FleetEventKind::AgentActionParked { ref action, .. } if action == "app_install"
                )
        ));

        let second = read_frame::<_, EventStreamFrame>(&mut reader)
            .await
            .expect("read_frame 2 failed")
            .expect("expected lagged frame");
        assert!(matches!(second, EventStreamFrame::Lagged { skipped: 3 }));

        let eof = read_frame::<_, EventStreamFrame>(&mut reader)
            .await
            .expect("eof read failed");
        assert!(eof.is_none());
    }

    #[tokio::test]
    async fn read_frame_handles_crlf_and_rejects_malformed_json() {
        let mut reader = BufReader::new(&b"{\"frame\":\"lagged\",\"skipped\":4}\r\n"[..]);
        let parsed = read_frame::<_, EventStreamFrame>(&mut reader)
            .await
            .expect("crlf frame should parse")
            .expect("expected frame");
        assert!(matches!(parsed, EventStreamFrame::Lagged { skipped: 4 }));

        let mut bad_reader = BufReader::new(&b"{not-json\n"[..]);
        let err = read_frame::<_, DaemonRequest>(&mut bad_reader)
            .await
            .expect_err("malformed json must fail");
        assert!(matches!(err, PodraError::Protocol { .. }));

        let mut unterminated = BufReader::new(&b"{\"frame\":\"lagged\",\"skipped\":1}"[..]);
        let err = read_frame::<_, EventStreamFrame>(&mut unterminated)
            .await
            .expect_err("unterminated JSON at EOF must fail");
        assert!(matches!(err, PodraError::Protocol { .. }));
    }

    #[tokio::test]
    async fn read_frame_enforces_exact_max_frame_bytes_boundary() {
        // Exact MAX_FRAME_BYTES JSON string payload terminated by "\r\n" must succeed.
        let mut exact_payload = Vec::with_capacity(MAX_FRAME_BYTES + 2);
        exact_payload.push(b'"');
        exact_payload.resize(MAX_FRAME_BYTES - 1, b'x');
        exact_payload.push(b'"');
        assert_eq!(exact_payload.len(), MAX_FRAME_BYTES);
        exact_payload.extend_from_slice(b"\r\n");

        let mut exact_reader = BufReader::new(exact_payload.as_slice());
        let decoded: String = read_frame(&mut exact_reader)
            .await
            .expect("exact max-size CRLF frame should succeed")
            .expect("expected frame");
        assert_eq!(decoded.len(), MAX_FRAME_BYTES - 2);

        // MAX_FRAME_BYTES + 1 with "\n", with "\r\n", and without terminator must all fail.
        for suffix in [&b"\n"[..], &b"\r\n"[..], &b""[..]] {
            let mut oversized = vec![b'a'; MAX_FRAME_BYTES + 1];
            oversized.extend_from_slice(suffix);
            let mut reader = BufReader::new(oversized.as_slice());
            let err = read_frame::<_, String>(&mut reader)
                .await
                .expect_err("oversized frame must return Protocol error");
            assert!(matches!(err, PodraError::Protocol { .. }));
        }

        // write_frame also rejects payloads larger than MAX_FRAME_BYTES.
        let (mut writer, _reader) = tokio::io::duplex(64);
        let too_large = "x".repeat(MAX_FRAME_BYTES);
        let err = write_frame(&mut writer, &too_large)
            .await
            .expect_err("write_frame must reject oversized payload");
        assert!(matches!(err, PodraError::Protocol { .. }));
        let _ = writer.shutdown().await;
    }
}
