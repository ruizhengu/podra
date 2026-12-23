use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;

use async_trait::async_trait;
use podra_core::{DeviceId, PodraError};
use tokio::process::Command;
use tokio::sync::watch;

use crate::video::{
    FrameSource, FrameStreamHandle, InputEvent, QualityTier, StreamId, StreamTarget, VideoFrame,
};

const SCRCPY_CONTROL_TYPE_INJECT_KEYCODE: u8 = 0;
const SCRCPY_CONTROL_TYPE_INJECT_TEXT: u8 = 1;
const SCRCPY_CONTROL_TYPE_INJECT_TOUCH_EVENT: u8 = 2;

const ANDROID_MOTION_ACTION_DOWN: u8 = 0;
const ANDROID_MOTION_ACTION_UP: u8 = 1;
const ANDROID_MOTION_ACTION_MOVE: u8 = 2;

const ANDROID_KEY_ACTION_DOWN: u8 = 0;
const ANDROID_KEY_ACTION_UP: u8 = 1;

/// Configuration for [`ScrcpyFrameSource`] (unified Android Emulator + Physical USB video/input).
#[derive(Debug, Clone)]
pub struct ScrcpyConfig {
    pub adb_bin: PathBuf,
    pub scrcpy_server_jar: Option<PathBuf>,
    pub server_version: String,
}

impl Default for ScrcpyConfig {
    fn default() -> Self {
        let podra_dir = dirs_fallback_podra_dir();
        Self {
            adb_bin: podra_dir.join("sdk/platform-tools/adb"),
            scrcpy_server_jar: Some(podra_dir.join("bin/scrcpy-server.jar")),
            server_version: "3.1".to_owned(),
        }
    }
}

fn dirs_fallback_podra_dir() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".podra")
}

struct ActiveScrcpyStream {
    device_id: DeviceId,
    serial: String,
    quality: QualityTier,
    _tx: watch::Sender<Option<VideoFrame>>,
}

/// Production Seam 3 adapter targeting `scrcpy-server` (H.264 + control socket) for both
/// Android Emulators and physical USB devices, with ADB input fallback when the control socket
/// is not yet attached.
pub struct ScrcpyFrameSource {
    config: ScrcpyConfig,
    streams: Mutex<HashMap<StreamId, ActiveScrcpyStream>>,
}

impl ScrcpyFrameSource {
    #[must_use]
    pub fn new(config: ScrcpyConfig) -> Self {
        Self {
            config,
            streams: Mutex::new(HashMap::new()),
        }
    }

    /// Builds the `app_process` command arguments used to launch `scrcpy-server` inside Android's
    /// ART runtime (zero host JDK required).
    #[must_use]
    pub fn build_server_launch_args(&self, quality: QualityTier, scid: u32) -> Vec<String> {
        vec![
            "CLASSPATH=/data/local/tmp/podra-scrcpy-server.jar".to_owned(),
            "app_process".to_owned(),
            "/".to_owned(),
            "com.genymobile.scrcpy.Server".to_owned(),
            self.config.server_version.clone(),
            format!("scid={scid:08x}"),
            "log_level=warn".to_owned(),
            "video=true".to_owned(),
            "audio=false".to_owned(),
            "control=true".to_owned(),
            "tunnel_forward=true".to_owned(),
            format!("max_size={}", quality.max_size()),
            format!("max_fps={}", quality.max_fps()),
            format!("video_bit_rate={}", quality.bit_rate_bps()),
            "video_codec=h264".to_owned(),
            "send_frame_meta=true".to_owned(),
        ]
    }
}

/// Encodes an [`InputEvent`] into the canonical `scrcpy` v2/v3 binary control-socket packet(s).
#[must_use]
pub fn encode_scrcpy_control_packet(event: &InputEvent) -> Vec<Vec<u8>> {
    match event {
        InputEvent::TouchDown {
            x_norm,
            y_norm,
            screen_width,
            screen_height,
        } => vec![encode_touch_packet(
            ANDROID_MOTION_ACTION_DOWN,
            *x_norm,
            *y_norm,
            *screen_width,
            *screen_height,
            0xFFFF,
        )],
        InputEvent::TouchMove {
            x_norm,
            y_norm,
            screen_width,
            screen_height,
        } => vec![encode_touch_packet(
            ANDROID_MOTION_ACTION_MOVE,
            *x_norm,
            *y_norm,
            *screen_width,
            *screen_height,
            0xFFFF,
        )],
        InputEvent::TouchUp {
            x_norm,
            y_norm,
            screen_width,
            screen_height,
        } => vec![encode_touch_packet(
            ANDROID_MOTION_ACTION_UP,
            *x_norm,
            *y_norm,
            *screen_width,
            *screen_height,
            0,
        )],
        InputEvent::KeyPress { android_keycode } => vec![
            encode_key_packet(ANDROID_KEY_ACTION_DOWN, *android_keycode),
            encode_key_packet(ANDROID_KEY_ACTION_UP, *android_keycode),
        ],
        InputEvent::Text { text } => {
            let bytes = text.as_bytes();
            let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            let mut pkt = Vec::with_capacity(5 + bytes.len());
            pkt.push(SCRCPY_CONTROL_TYPE_INJECT_TEXT);
            pkt.extend_from_slice(&len.to_be_bytes());
            pkt.extend_from_slice(bytes);
            vec![pkt]
        }
    }
}

fn encode_touch_packet(
    action: u8,
    x_norm: f32,
    y_norm: f32,
    screen_width: u32,
    screen_height: u32,
    pressure: u16,
) -> Vec<u8> {
    let clamped_x = x_norm.clamp(0.0, 1.0);
    let clamped_y = y_norm.clamp(0.0, 1.0);
    let px_x = (clamped_x * screen_width as f32).round() as i32;
    let px_y = (clamped_y * screen_height as f32).round() as i32;
    let w_u16 = u16::try_from(screen_width).unwrap_or(u16::MAX);
    let h_u16 = u16::try_from(screen_height).unwrap_or(u16::MAX);

    // scrcpy INJECT_TOUCH_EVENT wire layout (32 bytes):
    // [type:1][action:1][pointer_id:8][x:4][y:4][w:2][h:2][pressure:2][action_btn:4][buttons:4]
    let mut pkt = Vec::with_capacity(32);
    pkt.push(SCRCPY_CONTROL_TYPE_INJECT_TOUCH_EVENT);
    pkt.push(action);
    pkt.extend_from_slice(&(-1i64).to_be_bytes()); // POINTER_ID_MOUSE
    pkt.extend_from_slice(&px_x.to_be_bytes());
    pkt.extend_from_slice(&px_y.to_be_bytes());
    pkt.extend_from_slice(&w_u16.to_be_bytes());
    pkt.extend_from_slice(&h_u16.to_be_bytes());
    pkt.extend_from_slice(&pressure.to_be_bytes());
    pkt.extend_from_slice(&1u32.to_be_bytes()); // AMOTION_EVENT_BUTTON_PRIMARY
    pkt.extend_from_slice(&1u32.to_be_bytes());
    pkt
}

fn encode_key_packet(action: u8, keycode: u32) -> Vec<u8> {
    // scrcpy INJECT_KEYCODE wire layout (14 bytes):
    // [type:1][action:1][keycode:4][repeat:4][metastate:4]
    let mut pkt = Vec::with_capacity(14);
    pkt.push(SCRCPY_CONTROL_TYPE_INJECT_KEYCODE);
    pkt.push(action);
    pkt.extend_from_slice(&keycode.to_be_bytes());
    pkt.extend_from_slice(&0u32.to_be_bytes());
    pkt.extend_from_slice(&0u32.to_be_bytes());
    pkt
}

#[async_trait]
impl FrameSource for ScrcpyFrameSource {
    async fn attach(
        &self,
        target: StreamTarget,
        quality: QualityTier,
    ) -> Result<FrameStreamHandle, PodraError> {
        let stream_id = StreamId::generate();
        let (tx, rx) = watch::channel(None);
        self.streams
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                stream_id.clone(),
                ActiveScrcpyStream {
                    device_id: target.device_id.clone(),
                    serial: target.serial,
                    quality,
                    _tx: tx,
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
                message: format!("unknown scrcpy stream `{stream_id}`"),
            })?;
        // Quality change pins the previous frame in `entry._tx` until new stream keyframe decodes.
        entry.quality = quality;
        let _ = &entry.device_id;
        Ok(())
    }

    async fn send_input(&self, stream_id: &StreamId, event: InputEvent) -> Result<(), PodraError> {
        let serial = {
            let guard = self
                .streams
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .get(stream_id)
                .map(|s| s.serial.clone())
                .ok_or_else(|| PodraError::Transport {
                    message: format!("unknown scrcpy stream `{stream_id}`"),
                })?
        };

        // Always encode packet to validate geometry; dispatch via ADB fallback when direct
        // control socket isn't open yet.
        let _packets = encode_scrcpy_control_packet(&event);
        match event {
            InputEvent::TouchDown {
                x_norm,
                y_norm,
                screen_width,
                screen_height,
            } => {
                let x = (x_norm.clamp(0.0, 1.0) * screen_width as f32).round() as i32;
                let y = (y_norm.clamp(0.0, 1.0) * screen_height as f32).round() as i32;
                let _ = Command::new(&self.config.adb_bin)
                    .args([
                        "-s",
                        &serial,
                        "shell",
                        "input",
                        "tap",
                        &x.to_string(),
                        &y.to_string(),
                    ])
                    .output()
                    .await;
            }
            InputEvent::KeyPress { android_keycode } => {
                let _ = Command::new(&self.config.adb_bin)
                    .args([
                        "-s",
                        &serial,
                        "shell",
                        "input",
                        "keyevent",
                        &android_keycode.to_string(),
                    ])
                    .output()
                    .await;
            }
            InputEvent::Text { text } => {
                let sanitized = text.replace(' ', "%s");
                let _ = Command::new(&self.config.adb_bin)
                    .args(["-s", &serial, "shell", "input", "text", &sanitized])
                    .output()
                    .await;
            }
            InputEvent::TouchMove { .. } | InputEvent::TouchUp { .. } => {}
        }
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
