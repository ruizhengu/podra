mod fake;
pub mod h264;
mod scrcpy;
pub mod videotoolbox;

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use gpui::RenderImage;
use image::{Frame as ImageFrame, RgbaImage};
use podra_core::{DeviceId, DeviceSnapshot, PodraError};
use smallvec::smallvec;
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

/// Pixel channel layout stored inside [`VideoFrame::rgba`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PixelFormat {
    Rgba8,
    Bgra8,
}

/// Decoded video frame delivered through the latest-frame mailbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VideoFrame {
    pub seq: u64,
    /// Preview bitmap width in pixels (may be downscaled from the physical display).
    pub width: u32,
    /// Preview bitmap height in pixels (may be downscaled from the physical display).
    pub height: u32,
    /// Native Android display width in physical pixels (used for ADB/scrcpy input scaling).
    pub native_width: u32,
    /// Native Android display height in physical pixels (used for ADB/scrcpy input scaling).
    pub native_height: u32,
    /// Pixel layout of [`Self::rgba`]. `Bgra8` (from VideoToolbox) avoids CPU channel swizzling.
    pub format: PixelFormat,
    /// Tightly packed 32-bit pixel data (`width * height * 4` bytes).
    pub rgba: Arc<Vec<u8>>,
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
    Tap {
        x_norm: f32,
        y_norm: f32,
        screen_width: u32,
        screen_height: u32,
    },
    Swipe {
        x1_norm: f32,
        y1_norm: f32,
        x2_norm: f32,
        y2_norm: f32,
        duration_ms: u32,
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

/// Converts a decoded [`VideoFrame`] into a GPUI [`RenderImage`] (BGRA pixel order).
///
/// When `frame.format == PixelFormat::Bgra8` (Apple VideoToolbox output), uses
/// `Arc::unwrap_or_clone` to take ownership of the pixel buffer with zero copies whenever the
/// latest-frame `watch` channel has already advanced to a newer frame (avoiding copies under
/// 60 FPS load) and zero per-pixel channel swizzling. Returns `None` if dimensions are zero or
/// `frame.rgba.len() != width * height * 4`.
#[must_use]
pub fn rgba_frame_to_render_image(frame: VideoFrame) -> Option<Arc<RenderImage>> {
    if frame.width == 0 || frame.height == 0 {
        return None;
    }
    let expected_len = usize::try_from(frame.width)
        .ok()?
        .checked_mul(usize::try_from(frame.height).ok()?)?
        .checked_mul(4)?;
    if frame.rgba.len() != expected_len {
        return None;
    }

    let bgra = match frame.format {
        PixelFormat::Bgra8 => Arc::unwrap_or_clone(frame.rgba),
        PixelFormat::Rgba8 => {
            let mut out = Vec::with_capacity(expected_len);
            let (chunks, _) = frame.rgba.as_chunks::<4>();
            for px in chunks {
                out.push(px[2]); // B
                out.push(px[1]); // G
                out.push(px[0]); // R
                out.push(px[3]); // A
            }
            out
        }
    };
    let buf = RgbaImage::from_raw(frame.width, frame.height, bgra)?;
    Some(Arc::new(RenderImage::new(smallvec![ImageFrame::new(buf)])))
}

/// Window-space rectangle describing a device screen container.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScreenRect {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
}

/// Maps a window-space pointer position against the `ObjectFit::Contain` fitted image rectangle
/// inside `container`.
///
/// When `clamp_outside` is `false` (used on pointer down), points outside the fitted image rect
/// (e.g., letterbox/pillarbox bars) return `None`. When `clamp_outside` is `true` (used on swipe
/// release), points are clamped to `[0.0, 1.0]` so edge-reaching drags are not silently dropped.
#[must_use]
pub fn map_contained_screen_point(
    x: f32,
    y: f32,
    container: ScreenRect,
    image_size: (u32, u32),
    clamp_outside: bool,
) -> Option<(f32, f32)> {
    let (image_w, image_h) = image_size;
    if container.width <= 0.0 || container.height <= 0.0 || image_w == 0 || image_h == 0 {
        return None;
    }
    let img_aspect = image_w as f32 / image_h as f32;
    let box_aspect = container.width / container.height;
    let (fit_w, fit_h) = if img_aspect > box_aspect {
        (container.width, container.width / img_aspect)
    } else {
        (container.height * img_aspect, container.height)
    };
    let fit_x = container.x + (container.width - fit_w) * 0.5;
    let fit_y = container.y + (container.height - fit_h) * 0.5;

    if !clamp_outside && (x < fit_x || x > fit_x + fit_w || y < fit_y || y > fit_y + fit_h) {
        return None;
    }
    Some((
        ((x - fit_x) / fit_w).clamp(0.0, 1.0),
        ((y - fit_y) / fit_h).clamp(0.0, 1.0),
    ))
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
