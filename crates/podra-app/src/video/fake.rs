use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::PodraError;
use tokio::sync::watch;

use crate::video::{
    FrameSource, FrameStreamHandle, InputEvent, PixelFormat, QualityTier, StreamId, StreamTarget,
    VideoFrame, lock_unpoisoned,
};

struct FakeStreamEntry {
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
        let mut guard = lock_unpoisoned(&self.streams);
        let entry = guard
            .get_mut(stream_id)
            .ok_or_else(|| PodraError::Transport {
                message: format!("unknown stream `{stream_id}`"),
            })?;
        entry.next_seq += 1;
        let seq = entry.next_seq;
        let rgba = render_synthetic_phone_rgba(width, height, seq);
        let _ = entry.tx.send(Some(VideoFrame {
            seq,
            width,
            height,
            native_width: width,
            native_height: height,
            format: PixelFormat::Rgba8,
            rgba,
        }));
        Ok(seq)
    }

    /// Returns all input events forwarded through this adapter (useful for tests).
    #[must_use]
    pub fn recorded_inputs(&self) -> Vec<(StreamId, InputEvent)> {
        lock_unpoisoned(&self.recorded_inputs).clone()
    }

    #[must_use]
    pub fn active_stream_count(&self) -> usize {
        lock_unpoisoned(&self.streams).len()
    }

    #[must_use]
    pub fn stream_quality(&self, stream_id: &StreamId) -> Option<QualityTier> {
        lock_unpoisoned(&self.streams)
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
        let width = 180;
        let height = 360;
        let (tx, rx) = watch::channel(Some(VideoFrame {
            seq: 1,
            width,
            height,
            native_width: width,
            native_height: height,
            format: PixelFormat::Rgba8,
            rgba: render_synthetic_phone_rgba(width, height, 1),
        }));

        lock_unpoisoned(&self.streams).insert(
            stream_id.clone(),
            FakeStreamEntry {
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
        let mut guard = lock_unpoisoned(&self.streams);
        let entry = guard
            .get_mut(stream_id)
            .ok_or_else(|| PodraError::Transport {
                message: format!("unknown stream `{stream_id}`"),
            })?;
        // Notice: last decoded frame remains pinned in `entry.tx` across quality switches!
        entry.quality = quality;
        Ok(())
    }

    async fn send_input(&self, stream_id: &StreamId, event: InputEvent) -> Result<(), PodraError> {
        let exists = lock_unpoisoned(&self.streams).contains_key(stream_id);
        if !exists {
            return Err(PodraError::Transport {
                message: format!("cannot forward input to detached stream `{stream_id}`"),
            });
        }
        lock_unpoisoned(&self.recorded_inputs).push((stream_id.clone(), event));
        Ok(())
    }

    async fn detach(&self, stream_id: &StreamId) -> Result<(), PodraError> {
        lock_unpoisoned(&self.streams).remove(stream_id);
        Ok(())
    }
}

/// Renders a crisp Obsidian Dark synthetic Android home-screen bitmap for `--demo` and tests.
fn render_synthetic_phone_rgba(width: u32, height: u32, seq: u64) -> Arc<Vec<u8>> {
    let w = usize::try_from(width).unwrap_or(0);
    let h = usize::try_from(height).unwrap_or(0);
    let mut buf = vec![0u8; w.saturating_mul(h).saturating_mul(4)];
    let accent_shift = (seq % 24) as u8;

    for y in 0..h {
        let ny = y as f32 / h.max(1) as f32;
        for x in 0..w {
            let nx = x as f32 / w.max(1) as f32;
            // Subtle Obsidian Dark wallpaper gradient.
            let mut r = 14u8.saturating_add((ny * 10.0) as u8);
            let mut g = 16u8.saturating_add((ny * 12.0) as u8);
            let mut b = 24u8.saturating_add((ny * 20.0) as u8);

            // Top status bar pill.
            if ny < 0.06 {
                r = 20;
                g = 22;
                b = 30;
            }
            // Hero card block.
            if (0.11..0.28).contains(&ny) && (0.08..0.92).contains(&nx) {
                r = 28u8.saturating_add(accent_shift / 3);
                g = 36u8.saturating_add(accent_shift / 2);
                b = 58u8.saturating_add(accent_shift);
            }
            // 2x2 app widget cards.
            let in_row = (0.33..0.48).contains(&ny) || (0.52..0.67).contains(&ny);
            let in_col = (0.08..0.47).contains(&nx) || (0.53..0.92).contains(&nx);
            if in_row && in_col {
                r = 24;
                g = 26;
                b = 34;
            }
            // Bottom dock bar.
            if (0.86..0.94).contains(&ny) && (0.12..0.88).contains(&nx) {
                r = 32;
                g = 34;
                b = 44;
            }

            let idx = (y * w + x) * 4;
            buf[idx] = r;
            buf[idx + 1] = g;
            buf[idx + 2] = b;
            buf[idx + 3] = 255;
        }
    }
    Arc::new(buf)
}
