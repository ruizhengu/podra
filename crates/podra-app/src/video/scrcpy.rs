use std::collections::HashMap;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use image::ImageFormat;
use image::imageops::FilterType;
use podra_core::PodraError;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::process::Command;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::video::h264::{parse_scrcpy_packet_header, parse_scrcpy_video_header};
use crate::video::videotoolbox::VideoToolboxDecoder;
use crate::video::{
    FrameSource, FrameStreamHandle, InputEvent, PixelFormat, QualityTier, StreamId, StreamTarget,
    VideoFrame, lock_unpoisoned,
};

const SCRCPY_CONTROL_TYPE_INJECT_KEYCODE: u8 = 0;
const SCRCPY_CONTROL_TYPE_INJECT_TEXT: u8 = 1;
const SCRCPY_CONTROL_TYPE_INJECT_TOUCH_EVENT: u8 = 2;

const ANDROID_MOTION_ACTION_DOWN: u8 = 0;
const ANDROID_MOTION_ACTION_UP: u8 = 1;
const ANDROID_MOTION_ACTION_MOVE: u8 = 2;

const ANDROID_KEY_ACTION_DOWN: u8 = 0;
const ANDROID_KEY_ACTION_UP: u8 = 1;

const SCRCPY_SERVER_VERSION: &str = "3.1";
const SCRCPY_SERVER_URL: &str =
    "https://github.com/Genymobile/scrcpy/releases/download/v3.1/scrcpy-server-v3.1";
const SCRCPY_SERVER_SHA256: &str =
    "958f0944a62f23b1f33a16e9eb14844c1a04b882ca175a738c16d23cb22b86c0";
const MAX_H264_PACKET_BYTES: usize = 16 * 1024 * 1024;
const SWIPE_INTERPOLATION_STEPS: u32 = 6;

const QUALITY_GRID: u8 = 0;
const QUALITY_FOCUS: u8 = 1;
const SCREENCAP_TIMEOUT: Duration = Duration::from_secs(4);
const INPUT_TIMEOUT: Duration = Duration::from_secs(3);
const CONTROL_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const GRID_POLL_INTERVAL: Duration = Duration::from_millis(700);
const FOCUS_POLL_INTERVAL: Duration = Duration::from_millis(250);
const ERROR_BACKOFF_INTERVAL: Duration = Duration::from_millis(1000);

type ControlWriter = Arc<tokio::sync::Mutex<Option<OwnedWriteHalf>>>;

/// Configuration for [`ScrcpyFrameSource`] (unified Android Emulator + Physical USB video/input).
#[derive(Debug, Clone)]
pub struct ScrcpyConfig {
    pub adb_bin: PathBuf,
    pub scrcpy_server_jar: Option<PathBuf>,
    pub server_version: String,
}

impl Default for ScrcpyConfig {
    fn default() -> Self {
        let podra_dir = dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".podra");
        Self {
            adb_bin: podra_dir.join("sdk/platform-tools/adb"),
            scrcpy_server_jar: Some(podra_dir.join("bin/scrcpy-server.jar")),
            server_version: SCRCPY_SERVER_VERSION.to_owned(),
        }
    }
}

struct ActiveScrcpyStream {
    serial: String,
    quality: Arc<AtomicU8>,
    quality_notify: Arc<Notify>,
    control_writer: ControlWriter,
    pump_task: Option<JoinHandle<()>>,
}

impl Drop for ActiveScrcpyStream {
    fn drop(&mut self) {
        if let Some(handle) = self.pump_task.take() {
            handle.abort();
        }
    }
}

fn quality_to_u8(quality: QualityTier) -> u8 {
    match quality {
        QualityTier::Grid540p15 => QUALITY_GRID,
        QualityTier::Focus1080p60 => QUALITY_FOCUS,
    }
}

fn quality_from_u8(raw: u8) -> QualityTier {
    match raw {
        QUALITY_FOCUS => QualityTier::Focus1080p60,
        _ => QualityTier::Grid540p15,
    }
}

fn resolve_adb_binary(configured: &Path) -> PathBuf {
    if configured.is_file() {
        return configured.to_path_buf();
    }
    for env_key in ["ANDROID_HOME", "ANDROID_SDK_ROOT"] {
        if let Some(root) = std::env::var_os(env_key) {
            let candidate = PathBuf::from(root).join("platform-tools").join("adb");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("adb");
            if candidate.is_file() {
                return candidate;
            }
        }
    }
    configured.to_path_buf()
}

fn decode_png_frame(png_bytes: &[u8], max_size: u32, seq: u64) -> Option<VideoFrame> {
    let img = image::load_from_memory_with_format(png_bytes, ImageFormat::Png).ok()?;
    let (native_width, native_height) = (img.width(), img.height());
    let scaled = if native_width > max_size || native_height > max_size {
        img.resize(max_size, max_size, FilterType::Triangle)
    } else {
        img
    };
    let rgba_img = scaled.to_rgba8();
    let (width, height) = rgba_img.dimensions();
    Some(VideoFrame {
        seq,
        width,
        height,
        native_width,
        native_height,
        format: PixelFormat::Rgba8,
        rgba: rgba_img.into_raw().into(),
    })
}

async fn ensure_scrcpy_server_jar(configured: Option<&Path>) -> Result<PathBuf, PodraError> {
    let Some(target_path) = configured else {
        return Err(PodraError::Transport {
            message: "scrcpy_server_jar disabled in config".to_owned(),
        });
    };
    if target_path.is_file() {
        return Ok(target_path.to_path_buf());
    }
    for system_path in [
        Path::new("/opt/homebrew/share/scrcpy/scrcpy-server"),
        Path::new("/usr/local/share/scrcpy/scrcpy-server"),
    ] {
        if system_path.is_file() {
            return Ok(system_path.to_path_buf());
        }
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent(concat!("podra/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|err| PodraError::Transport {
            message: format!("failed to build HTTP client for scrcpy-server: {err}"),
        })?;
    let bytes = client
        .get(SCRCPY_SERVER_URL)
        .send()
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("failed to download scrcpy-server v{SCRCPY_SERVER_VERSION}: {err}"),
        })?
        .error_for_status()
        .map_err(|err| PodraError::Transport {
            message: format!("HTTP error downloading scrcpy-server: {err}"),
        })?
        .bytes()
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("failed to read scrcpy-server body: {err}"),
        })?;

    let digest = format!("{:x}", Sha256::digest(&bytes));
    if digest != SCRCPY_SERVER_SHA256 {
        return Err(PodraError::Protocol {
            message: format!(
                "scrcpy-server SHA-256 mismatch (expected {SCRCPY_SERVER_SHA256}, got {digest})"
            ),
        });
    }

    if let Some(parent) = target_path.parent() {
        fs::create_dir_all(parent).map_err(|err| PodraError::Transport {
            message: format!("failed to create {}: {err}", parent.display()),
        })?;
    }
    let tmp_path = target_path.with_extension(format!("tmp-{}", Uuid::new_v4().simple()));
    fs::write(&tmp_path, &bytes).map_err(|err| PodraError::Transport {
        message: format!("failed to write {}: {err}", tmp_path.display()),
    })?;
    fs::rename(&tmp_path, target_path).map_err(|err| {
        let _ = fs::remove_file(&tmp_path);
        PodraError::Transport {
            message: format!("failed to install {}: {err}", target_path.display()),
        }
    })?;
    Ok(target_path.to_path_buf())
}

async fn query_native_display_size(adb_bin: &Path, serial: &str) -> Option<(u32, u32)> {
    let out = tokio::time::timeout(
        Duration::from_secs(2),
        Command::new(adb_bin)
            .args(["-s", serial, "shell", "wm", "size"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    // Prefer "Override size: WxH" if present, else "Physical size: WxH".
    let mut physical = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("Override size:")
            && let Some(dims) = parse_wxh(rest.trim())
        {
            return Some(dims);
        }
        if let Some(rest) = trimmed.strip_prefix("Physical size:")
            && let Some(dims) = parse_wxh(rest.trim())
        {
            physical = Some(dims);
        }
    }
    physical
}

fn parse_wxh(s: &str) -> Option<(u32, u32)> {
    let (w, h) = s.split_once('x')?;
    let width = w.trim().parse::<u32>().ok()?;
    let height = h.trim().parse::<u32>().ok()?;
    (width > 0 && height > 0).then_some((width, height))
}

fn allocate_ephemeral_port() -> Result<u16, PodraError> {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| PodraError::Transport {
        message: format!("failed to allocate local scrcpy port: {err}"),
    })?;
    let port = listener
        .local_addr()
        .map_err(|err| PodraError::Transport {
            message: format!("failed to inspect local scrcpy port: {err}"),
        })?
        .port();
    drop(listener);
    Ok(port)
}

fn generate_scid() -> u32 {
    let bytes = Uuid::new_v4().into_bytes();
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) & 0x7FFF_FFFF
}

/// Production Seam 3 adapter targeting `scrcpy-server` v3.1 (60 FPS H.264 + Apple VideoToolbox
/// hardware decoding + sub-millisecond binary control socket) for both Android Emulators and
/// physical USB devices, with automatic graceful fallback to `adb exec-out screencap -p` and
/// `adb shell input`.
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
        build_server_launch_args_for_version(&self.config.server_version, quality, scid)
    }
}

fn build_server_launch_args_for_version(
    server_version: &str,
    quality: QualityTier,
    scid: u32,
) -> Vec<String> {
    vec![
        "CLASSPATH=/data/local/tmp/podra-scrcpy-server.jar".to_owned(),
        "app_process".to_owned(),
        "/".to_owned(),
        "com.genymobile.scrcpy.Server".to_owned(),
        server_version.to_owned(),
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
        InputEvent::Swipe {
            x1_norm,
            y1_norm,
            x2_norm,
            y2_norm,
            screen_width,
            screen_height,
            ..
        } => {
            let mut pkts = Vec::with_capacity(2 + SWIPE_INTERPOLATION_STEPS as usize);
            pkts.push(encode_touch_packet(
                ANDROID_MOTION_ACTION_DOWN,
                *x1_norm,
                *y1_norm,
                *screen_width,
                *screen_height,
                0xFFFF,
            ));
            for step in 1..=SWIPE_INTERPOLATION_STEPS {
                let t = step as f32 / SWIPE_INTERPOLATION_STEPS as f32;
                let x = x1_norm + (x2_norm - x1_norm) * t;
                let y = y1_norm + (y2_norm - y1_norm) * t;
                pkts.push(encode_touch_packet(
                    ANDROID_MOTION_ACTION_MOVE,
                    x,
                    y,
                    *screen_width,
                    *screen_height,
                    0xFFFF,
                ));
            }
            pkts.push(encode_touch_packet(
                ANDROID_MOTION_ACTION_UP,
                *x2_norm,
                *y2_norm,
                *screen_width,
                *screen_height,
                0,
            ));
            pkts
        }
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

fn shell_quote_adb_text(text: &str) -> String {
    let space_escaped = text.replace(' ', "%s");
    let mut quoted = String::with_capacity(space_escaped.len() + 2);
    quoted.push('\'');
    for ch in space_escaped.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

struct ScrcpyPumpCtx {
    serial: String,
    configured_adb: PathBuf,
    configured_jar: Option<PathBuf>,
    server_version: String,
    quality_flag: Arc<AtomicU8>,
    quality_notify: Arc<Notify>,
    control_writer: ControlWriter,
    tx: watch::Sender<Option<VideoFrame>>,
}

/// Runs the primary 60 FPS `scrcpy-server` + VideoToolbox loop, seamlessly falling back to the
/// `adb exec-out screencap -p` pump if `scrcpy-server` is disabled, unavailable, or fails.
async fn run_stream_pump(ctx: ScrcpyPumpCtx) {
    let jar_path = if cfg!(target_os = "macos") {
        match ensure_scrcpy_server_jar(ctx.configured_jar.as_deref()).await {
            Ok(path) => Some(path),
            Err(err) => {
                tracing::debug!(
                    serial = %ctx.serial,
                    error = %err,
                    "scrcpy-server unavailable; using adb screencap fallback"
                );
                None
            }
        }
    } else {
        None
    };

    let Some(jar_path) = jar_path else {
        run_screencap_fallback_pump(ctx.serial, ctx.configured_adb, ctx.quality_flag, ctx.tx).await;
        return;
    };

    let mut seq: u64 = 0;
    let mut consecutive_failures: u32 = 0;

    loop {
        if ctx.tx.is_closed() {
            break;
        }
        let quality = quality_from_u8(ctx.quality_flag.load(Ordering::Relaxed));
        match run_single_scrcpy_session(&ctx, &jar_path, quality, &mut seq).await {
            Ok(()) => {
                // Clean restart (e.g., quality-tier switch); reconnect immediately with zero flash.
                consecutive_failures = 0;
            }
            Err(err) => {
                consecutive_failures += 1;
                tracing::warn!(
                    serial = %ctx.serial,
                    attempt = consecutive_failures,
                    error = %err,
                    "scrcpy-server session ended"
                );
                if consecutive_failures >= 2 {
                    tracing::warn!(
                        serial = %ctx.serial,
                        "falling back to adb screencap pump after repeated scrcpy failures"
                    );
                    run_screencap_fallback_pump(
                        ctx.serial,
                        ctx.configured_adb,
                        ctx.quality_flag,
                        ctx.tx,
                    )
                    .await;
                    return;
                }
                tokio::time::sleep(ERROR_BACKOFF_INTERVAL).await;
            }
        }
    }
}

async fn run_single_scrcpy_session(
    ctx: &ScrcpyPumpCtx,
    jar_path: &Path,
    quality: QualityTier,
    seq: &mut u64,
) -> Result<(), PodraError> {
    let adb_bin = resolve_adb_binary(&ctx.configured_adb);

    // 1. Push scrcpy-server.jar onto the device (fast no-op when already cached on /data/local/tmp).
    let push_out = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(&adb_bin)
            .args([
                "-s",
                &ctx.serial,
                "push",
                &jar_path.to_string_lossy(),
                "/data/local/tmp/podra-scrcpy-server.jar",
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| PodraError::Transport {
        message: "adb push scrcpy-server timed out".to_owned(),
    })?
    .map_err(|err| PodraError::Transport {
        message: format!("failed to push scrcpy-server: {err}"),
    })?;
    if !push_out.status.success() {
        return Err(PodraError::Transport {
            message: format!(
                "adb push scrcpy-server failed: {}",
                String::from_utf8_lossy(&push_out.stderr).trim()
            ),
        });
    }

    let native_dims = query_native_display_size(&adb_bin, &ctx.serial).await;
    let scid = generate_scid();
    let local_port = allocate_ephemeral_port()?;
    let forward_local = format!("tcp:{local_port}");
    let forward_remote = format!("localabstract:scrcpy_{scid:08x}");

    let fwd_out = Command::new(&adb_bin)
        .args([
            "-s",
            &ctx.serial,
            "forward",
            &forward_local,
            &forward_remote,
        ])
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("adb forward failed: {err}"),
        })?;
    if !fwd_out.status.success() {
        return Err(PodraError::Transport {
            message: format!(
                "adb forward failed: {}",
                String::from_utf8_lossy(&fwd_out.stderr).trim()
            ),
        });
    }

    // Spawn scrcpy-server inside Android's ART runtime (`kill_on_drop(true)`).
    let server_args = build_server_launch_args_for_version(&ctx.server_version, quality, scid);
    let mut server_cmd = Command::new(&adb_bin);
    server_cmd
        .args(["-s", &ctx.serial, "shell"])
        .args(&server_args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut server_child = server_cmd.spawn().map_err(|err| PodraError::Transport {
        message: format!("failed to launch scrcpy-server: {err}"),
    })?;

    // Ensure the forward tunnel and control writer are cleaned up on every exit path.
    let result = run_connected_scrcpy_sockets(ctx, local_port, native_dims, seq).await;

    *ctx.control_writer.lock().await = None;
    let _ = server_child.kill().await;
    let _ = Command::new(&adb_bin)
        .args(["-s", &ctx.serial, "forward", "--remove", &forward_local])
        .kill_on_drop(true)
        .output()
        .await;

    result
}

async fn run_connected_scrcpy_sockets(
    ctx: &ScrcpyPumpCtx,
    local_port: u16,
    native_dims: Option<(u32, u32)>,
    seq: &mut u64,
) -> Result<(), PodraError> {
    let addr = format!("127.0.0.1:{local_port}");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);

    // Connect video socket and verify the 1-byte tunnel_forward dummy byte arrives.
    let mut video_stream = loop {
        match TcpStream::connect(&addr).await {
            Ok(mut stream) => {
                let _ = stream.set_nodelay(true);
                let mut dummy = [0u8; 1];
                match tokio::time::timeout(
                    Duration::from_millis(500),
                    stream.read_exact(&mut dummy),
                )
                .await
                {
                    Ok(Ok(_)) => break stream,
                    _ => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(PodraError::Transport {
                                message: "timed out waiting for scrcpy-server handshake".to_owned(),
                            });
                        }
                        tokio::time::sleep(Duration::from_millis(60)).await;
                    }
                }
            }
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
            Err(err) => {
                return Err(PodraError::Transport {
                    message: format!("failed to connect scrcpy video socket: {err}"),
                });
            }
        }
    };

    // Connect control socket (second accepted connection when video=true, audio=false, control=true).
    let control_stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(&addr))
        .await
        .map_err(|_| PodraError::Transport {
            message: "timed out connecting scrcpy control socket".to_owned(),
        })?
        .map_err(|err| PodraError::Transport {
            message: format!("failed to connect scrcpy control socket: {err}"),
        })?;
    let _ = control_stream.set_nodelay(true);
    let (_ctrl_read, ctrl_write) = control_stream.into_split();
    *ctx.control_writer.lock().await = Some(ctrl_write);

    // Read 64-byte device name + 12-byte video codec header (`[codec:4][w:4][h:4]`).
    let mut device_name_buf = [0u8; 64];
    video_stream
        .read_exact(&mut device_name_buf)
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("failed to read scrcpy device name: {err}"),
        })?;
    let mut codec_hdr_buf = [0u8; 12];
    video_stream
        .read_exact(&mut codec_hdr_buf)
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("failed to read scrcpy video header: {err}"),
        })?;
    let video_hdr = parse_scrcpy_video_header(codec_hdr_buf)?;
    let (native_w, native_h) = native_dims.unwrap_or((video_hdr.width, video_hdr.height));

    // Dedicated OS thread owns the thread-confined `VideoToolboxDecoder` (`!Send`) and publishes
    // zero-swizzle `PixelFormat::Bgra8` frames directly into the `watch` mailbox.
    let (pkt_tx, pkt_rx) = std::sync::mpsc::sync_channel::<(Vec<u8>, bool, u64)>(4);
    let watch_tx = ctx.tx.clone();
    let decoder_thread = std::thread::Builder::new()
        .name(format!("podra-vt-{}", ctx.serial))
        .spawn(move || {
            let mut decoder = VideoToolboxDecoder::new();
            while let Ok((packet, is_config, frame_seq)) = pkt_rx.recv() {
                if watch_tx.is_closed() {
                    break;
                }
                match decoder.decode_annex_b(&packet, is_config) {
                    Ok(Some(decoded)) => {
                        let _ = watch_tx.send(Some(VideoFrame {
                            seq: frame_seq,
                            width: decoded.width,
                            height: decoded.height,
                            native_width: native_w,
                            native_height: native_h,
                            format: PixelFormat::Bgra8,
                            rgba: decoded.bgra.into(),
                        }));
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::debug!(error = %err, "VideoToolbox packet decode skipped");
                    }
                }
            }
        })
        .map_err(|err| PodraError::Transport {
            message: format!("failed to spawn VideoToolbox decoder thread: {err}"),
        })?;

    // Stream H.264 packets until EOF, quality switch, or watch closure.
    let mut hdr_buf = [0u8; 12];
    let loop_result: Result<(), PodraError> = loop {
        if ctx.tx.is_closed() {
            break Ok(());
        }
        tokio::select! {
            biased;
            _ = ctx.quality_notify.notified() => {
                // Quality tier changed: tear down and reconnect at the new tier cleanly.
                break Ok(());
            }
            read_res = video_stream.read_exact(&mut hdr_buf) => {
                if let Err(err) = read_res {
                    break Err(PodraError::Transport {
                        message: format!("scrcpy video stream closed: {err}"),
                    });
                }
            }
        }

        let pkt_hdr = parse_scrcpy_packet_header(hdr_buf);
        let size = usize::try_from(pkt_hdr.packet_size).unwrap_or(0);
        if size == 0 || size > MAX_H264_PACKET_BYTES {
            break Err(PodraError::Protocol {
                message: format!("invalid scrcpy H.264 packet size {size}"),
            });
        }
        let mut payload = vec![0u8; size];
        video_stream
            .read_exact(&mut payload)
            .await
            .map_err(|err| PodraError::Transport {
                message: format!("scrcpy video payload read failed: {err}"),
            })?;

        *seq = seq.wrapping_add(1);
        if pkt_tx.send((payload, pkt_hdr.is_config, *seq)).is_err() {
            break Ok(());
        }
    };

    drop(pkt_tx);
    let _ = tokio::task::spawn_blocking(move || {
        let _ = decoder_thread.join();
    })
    .await;
    loop_result
}

async fn run_screencap_fallback_pump(
    serial: String,
    configured_adb: PathBuf,
    quality_flag: Arc<AtomicU8>,
    tx: watch::Sender<Option<VideoFrame>>,
) {
    let mut seq: u64 = 0;
    loop {
        if tx.is_closed() {
            break;
        }
        let current_quality = quality_from_u8(quality_flag.load(Ordering::Relaxed));
        let adb_bin = resolve_adb_binary(&configured_adb);

        let cap_result = tokio::time::timeout(
            SCREENCAP_TIMEOUT,
            Command::new(&adb_bin)
                .args(["-s", &serial, "exec-out", "screencap", "-p"])
                .kill_on_drop(true)
                .output(),
        )
        .await;

        let mut captured_ok = false;
        if let Ok(Ok(out)) = cap_result
            && out.status.success()
            && !out.stdout.is_empty()
        {
            let max_size = current_quality.max_size();
            let next_seq = seq.wrapping_add(1);
            let decoded = tokio::task::spawn_blocking(move || {
                decode_png_frame(&out.stdout, max_size, next_seq)
            })
            .await
            .ok()
            .flatten();
            if let Some(frame) = decoded {
                seq = next_seq;
                captured_ok = true;
                if tx.send(Some(frame)).is_err() {
                    break;
                }
            }
        }

        let sleep_for = if !captured_ok {
            ERROR_BACKOFF_INTERVAL
        } else {
            match quality_from_u8(quality_flag.load(Ordering::Relaxed)) {
                QualityTier::Focus1080p60 => FOCUS_POLL_INTERVAL,
                QualityTier::Grid540p15 => GRID_POLL_INTERVAL,
            }
        };
        tokio::time::sleep(sleep_for).await;
    }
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
        let quality_flag = Arc::new(AtomicU8::new(quality_to_u8(quality)));
        let quality_notify = Arc::new(Notify::new());
        let control_writer: ControlWriter = Arc::new(tokio::sync::Mutex::new(None));

        let pump_ctx = ScrcpyPumpCtx {
            serial: target.serial.clone(),
            configured_adb: self.config.adb_bin.clone(),
            configured_jar: self.config.scrcpy_server_jar.clone(),
            server_version: self.config.server_version.clone(),
            quality_flag: Arc::clone(&quality_flag),
            quality_notify: Arc::clone(&quality_notify),
            control_writer: Arc::clone(&control_writer),
            tx,
        };
        let pump_task = tokio::spawn(run_stream_pump(pump_ctx));

        lock_unpoisoned(&self.streams).insert(
            stream_id.clone(),
            ActiveScrcpyStream {
                serial: target.serial,
                quality: quality_flag,
                quality_notify,
                control_writer,
                pump_task: Some(pump_task),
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
        let notify = {
            let guard = lock_unpoisoned(&self.streams);
            let entry = guard.get(stream_id).ok_or_else(|| PodraError::Transport {
                message: format!("unknown scrcpy stream `{stream_id}`"),
            })?;
            // Quality change pins the previous frame in the watch mailbox until the next frame decodes.
            entry
                .quality
                .store(quality_to_u8(quality), Ordering::Relaxed);
            Arc::clone(&entry.quality_notify)
        };
        notify.notify_one();
        Ok(())
    }

    async fn send_input(&self, stream_id: &StreamId, event: InputEvent) -> Result<(), PodraError> {
        let (serial, control_writer) = {
            let guard = lock_unpoisoned(&self.streams);
            let entry = guard.get(stream_id).ok_or_else(|| PodraError::Transport {
                message: format!("unknown scrcpy stream `{stream_id}`"),
            })?;
            (entry.serial.clone(), Arc::clone(&entry.control_writer))
        };

        let packets = encode_scrcpy_control_packet(&event);

        // Fast path: write binary control packets directly into the open scrcpy control socket.
        {
            let mut guard = control_writer.lock().await;
            if let Some(ref mut writer) = *guard {
                let swipe_step_delay = match &event {
                    InputEvent::Swipe { duration_ms, .. } => Some(Duration::from_millis(
                        u64::from((*duration_ms).clamp(50, 2000))
                            / u64::from(SWIPE_INTERPOLATION_STEPS.max(1)),
                    )),
                    _ => None,
                };
                let mut write_ok = true;
                for (idx, pkt) in packets.iter().enumerate() {
                    if idx > 0
                        && let Some(delay) = swipe_step_delay
                    {
                        tokio::time::sleep(delay).await;
                    }
                    if tokio::time::timeout(CONTROL_WRITE_TIMEOUT, writer.write_all(pkt))
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .is_none()
                    {
                        write_ok = false;
                        break;
                    }
                }
                if write_ok {
                    return Ok(());
                }
                *guard = None;
            }
        }

        // Fallback path: dispatch via ADB shell input when in screencap fallback mode.
        let adb_args: Option<Vec<String>> = match event {
            InputEvent::TouchDown {
                x_norm,
                y_norm,
                screen_width,
                screen_height,
            } => {
                let x = (x_norm.clamp(0.0, 1.0) * screen_width as f32).round() as i32;
                let y = (y_norm.clamp(0.0, 1.0) * screen_height as f32).round() as i32;
                Some(vec![
                    "-s".to_owned(),
                    serial,
                    "shell".to_owned(),
                    "input".to_owned(),
                    "tap".to_owned(),
                    x.to_string(),
                    y.to_string(),
                ])
            }
            InputEvent::Swipe {
                x1_norm,
                y1_norm,
                x2_norm,
                y2_norm,
                duration_ms,
                screen_width,
                screen_height,
            } => {
                let x1 = (x1_norm.clamp(0.0, 1.0) * screen_width as f32).round() as i32;
                let y1 = (y1_norm.clamp(0.0, 1.0) * screen_height as f32).round() as i32;
                let x2 = (x2_norm.clamp(0.0, 1.0) * screen_width as f32).round() as i32;
                let y2 = (y2_norm.clamp(0.0, 1.0) * screen_height as f32).round() as i32;
                let dur = duration_ms.clamp(50, 2000);
                Some(vec![
                    "-s".to_owned(),
                    serial,
                    "shell".to_owned(),
                    "input".to_owned(),
                    "swipe".to_owned(),
                    x1.to_string(),
                    y1.to_string(),
                    x2.to_string(),
                    y2.to_string(),
                    dur.to_string(),
                ])
            }
            InputEvent::KeyPress { android_keycode } => Some(vec![
                "-s".to_owned(),
                serial,
                "shell".to_owned(),
                "input".to_owned(),
                "keyevent".to_owned(),
                android_keycode.to_string(),
            ]),
            InputEvent::Text { text } => Some(vec![
                "-s".to_owned(),
                serial,
                "shell".to_owned(),
                "input".to_owned(),
                "text".to_owned(),
                shell_quote_adb_text(&text),
            ]),
            InputEvent::TouchMove { .. } | InputEvent::TouchUp { .. } => None,
        };

        if let Some(args) = adb_args {
            let adb_bin = resolve_adb_binary(&self.config.adb_bin);
            let out = tokio::time::timeout(
                INPUT_TIMEOUT,
                Command::new(&adb_bin)
                    .args(&args)
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .map_err(|_| PodraError::Transport {
                message: "adb input command timed out".to_owned(),
            })?
            .map_err(|err| PodraError::Transport {
                message: format!("failed to run adb input command: {err}"),
            })?;
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr);
                return Err(PodraError::Transport {
                    message: format!("adb input command failed: {}", stderr.trim()),
                });
            }
        }
        Ok(())
    }

    async fn detach(&self, stream_id: &StreamId) -> Result<(), PodraError> {
        let removed = lock_unpoisoned(&self.streams).remove(stream_id);
        if let Some(mut entry) = removed
            && let Some(handle) = entry.pump_task.take()
        {
            handle.abort();
            let _ = handle.await;
        }
        Ok(())
    }
}
