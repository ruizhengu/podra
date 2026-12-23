use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::{DeviceId, PodraError};
use tokio::sync::watch;

use crate::video::{
    FrameSource, FrameStreamHandle, InputEvent, QualityTier, StreamId, StreamTarget, VideoFrame,
};

struct FakeStreamEntry {
    device_id: DeviceId,
    quality: QualityTier,
    tx: watch::Sender<Option<VideoFrame>>,
    next_seq: u64,
}

/// Deterministic in-memory [`FrameSource`] adapter for tests and `--demo` workstation previews.
#[derive(Default)]
pub struct FakeFrameSource {
    streams: Mutex<HashMap<StreamId, FakeStreamEntry>>,
    recorded_inputs: Mutex<Vec<(StreamId, InputEvent)>>,
}

impl FakeFrameSource {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Publishes a synthetic frame to a connected stream's latest-frame mailbox.
    pub fn push_frame(
        &self,
        stream_id: &StreamId,
        width: u32,
        height: u32,
    ) -> Result<u64, PodraError> {
        let mut guard = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard
            .get_mut(stream_id)
            .ok_or_else(|| PodraError::Transport {
                message: format!("unknown stream `{stream_id}`"),
            })?;
        entry.next_seq += 1;
        let seq = entry.next_seq;
        let pixel_count = usize::try_from(width.saturating_mul(height)).unwrap_or(0);
        let rgba: Arc<[u8]> = vec![0x16u8; pixel_count.saturating_mul(4)].into();
        let _ = entry.tx.send(Some(VideoFrame {
            seq,
            width,
            height,
            rgba,
        }));
        Ok(seq)
    }

    /// Returns all input events forwarded through this adapter (useful for tests).
    #[must_use]
    pub fn recorded_inputs(&self) -> Vec<(StreamId, InputEvent)> {
        self.recorded_inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    #[must_use]
    pub fn active_stream_count(&self) -> usize {
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    #[must_use]
    pub fn stream_quality(&self, stream_id: &StreamId) -> Option<QualityTier> {
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(stream_id)
            .map(|e| e.quality)
    }
}

#[async_trait]
impl FrameSource for FakeFrameSource {
    async fn attach(
        &self,
        target: StreamTarget,
        quality: QualityTier,
    ) -> Result<FrameStreamHandle, PodraError> {
        let stream_id = StreamId::generate();
        let (tx, rx) = watch::channel(Some(VideoFrame {
            seq: 1,
            width: quality.max_size(),
            height: quality.max_size() * 2,
            rgba: vec![0x11u8; 4].into(),
        }));

        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                stream_id.clone(),
                FakeStreamEntry {
                    device_id: target.device_id.clone(),
                    quality,
                    tx,
                    next_seq: 1,
                },
            );

        Ok(FrameStreamHandle {
            stream_id,
            device_id: target.device_id,
            quality,
            frames: rx,
        })
    }

    async fn set_quality(
        &self,
        stream_id: &StreamId,
        quality: QualityTier,
    ) -> Result<(), PodraError> {
        let mut guard = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = guard
            .get_mut(stream_id)
            .ok_or_else(|| PodraError::Transport {
                message: format!("unknown stream `{stream_id}`"),
            })?;
        // Notice: last decoded frame remains pinned in `entry.tx` across quality switches!
        entry.quality = quality;
        let _ = &entry.device_id;
        Ok(())
    }

    async fn send_input(&self, stream_id: &StreamId, event: InputEvent) -> Result<(), PodraError> {
        let exists = self
            .streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(stream_id);
        if !exists {
            return Err(PodraError::Transport {
                message: format!("cannot forward input to detached stream `{stream_id}`"),
            });
        }
        self.recorded_inputs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push((stream_id.clone(), event));
        Ok(())
    }

    async fn detach(&self, stream_id: &StreamId) -> Result<(), PodraError> {
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(stream_id);
        Ok(())
    }
}
