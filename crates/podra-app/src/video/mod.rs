mod fake;
mod scrcpy;

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use podra_core::{DeviceId, DeviceSnapshot, PodraError};
use tokio::sync::watch;
use uuid::Uuid;

pub use fake::FakeFrameSource;
pub use scrcpy::{ScrcpyConfig, ScrcpyFrameSource, encode_scrcpy_control_packet};

pub(super) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Unique identifier for an active live video/input stream.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamId(String);

impl StreamId {
    #[must_use]
    pub fn generate() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Identifies a live device stream target (compatible with both `scrcpy` and emulator gRPC).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamTarget {
    pub device_id: DeviceId,
    pub serial: String,
    pub console_port: Option<u16>,
    pub grpc_port: Option<u16>,
}

impl StreamTarget {
    #[must_use]
    pub fn from_snapshot(dev: &DeviceSnapshot) -> Self {
        Self {
            device_id: dev.id.clone(),
            serial: dev.serial.clone(),
            console_port: dev.console_port,
            grpc_port: dev.grpc_port,
        }
    }
}

/// Streaming quality tier (grid overview vs focused Human Takeover).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualityTier {
    /// Compact wall preview (e.g. 540px max dimension @ 15fps).
    Grid540p15,
    /// High-clarity focused / Human Takeover tier (1080px @ 60fps).
    Focus1080p60,
}

impl QualityTier {
    #[must_use]
    pub const fn max_size(self) -> u32 {
        match self {
            Self::Grid540p15 => 540,
            Self::Focus1080p60 => 1080,
        }
    }

    #[must_use]
    pub const fn max_fps(self) -> u32 {
        match self {
            Self::Grid540p15 => 15,
            Self::Focus1080p60 => 60,
        }
    }

    #[must_use]
    pub const fn bit_rate_bps(self) -> u32 {
        match self {
            Self::Grid540p15 => 2_000_000,
            Self::Focus1080p60 => 8_000_000,
        }
    }
}

/// Decoded video frame delivered through the latest-frame mailbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VideoFrame {
    pub seq: u64,
    pub width: u32,
    pub height: u32,
    /// Tightly packed RGBA8 pixel data (`width * height * 4` bytes).
    pub rgba: Arc<[u8]>,
}

/// Interactive human input events forwarded from a focused/takeover tile.
#[derive(Debug, Clone, PartialEq)]
pub enum InputEvent {
    TouchDown {
        x_norm: f32,
        y_norm: f32,
        screen_width: u32,
        screen_height: u32,
    },
    TouchMove {
        x_norm: f32,
        y_norm: f32,
        screen_width: u32,
        screen_height: u32,
    },
    TouchUp {
        x_norm: f32,
        y_norm: f32,
        screen_width: u32,
        screen_height: u32,
    },
    KeyPress {
        android_keycode: u32,
    },
    Text {
        text: String,
    },
}

/// Active live frame subscription backed by a single-slot latest-frame mailbox (`watch`).
///
/// Enforces the Backpressure Invariant: slow UI repaints always read the freshest frame rather
/// than accumulating unbounded queues, and quality-tier reconnects keep the last decoded frame
/// pinned until the next keyframe decodes.
pub struct FrameStreamHandle {
    pub stream_id: StreamId,
    pub device_id: DeviceId,
    pub quality: QualityTier,
    pub frames: watch::Receiver<Option<VideoFrame>>,
}

/// Seam 3: Live video frame delivery + human pointer/keyboard input routing, decoupled from `Fleet`.
#[async_trait]
pub trait FrameSource: Send + Sync {
    async fn attach(
        &self,
        target: StreamTarget,
        quality: QualityTier,
    ) -> Result<FrameStreamHandle, PodraError>;

    async fn set_quality(
        &self,
        stream_id: &StreamId,
        quality: QualityTier,
    ) -> Result<(), PodraError>;

    async fn send_input(&self, stream_id: &StreamId, event: InputEvent) -> Result<(), PodraError>;

    async fn detach(&self, stream_id: &StreamId) -> Result<(), PodraError>;
}
