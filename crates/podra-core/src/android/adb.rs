use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;

use crate::android::runner::{CommandOutput, CommandRunner, CommandSpec};
use crate::backend::{DeviceHandle, HealthState};
use crate::config::default_podra_dir;
use crate::error::PodraError;
use crate::types::{DeviceId, DeviceOp, DeviceOpResult};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AdbDeviceState {
    Device,
    Offline,
    Unauthorized,
    Bootloader,
    Recovery,
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AdbDeviceEntry {
    pub serial: String,
    pub state: AdbDeviceState,
    pub model: Option<String>,
    pub device: Option<String>,
    pub transport_id: Option<String>,
}

/// Safely quotes a single argument for `adb shell` (`/system/bin/sh -c`) when it contains
/// shell metacharacters or whitespace, preventing command injection and broken deep-link URLs.
pub(super) fn shell_quote(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b':' | b'/' | b'@' | b'+')
        })
    {
        return arg.to_owned();
    }
    let mut quoted = String::with_capacity(arg.len() + 2);
    quoted.push('\'');
    for ch in arg.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

/// Parses `adb devices -l` stdout cleanly, tolerating daemon startup banners, blank lines,
/// ghost/`offline`, and `unauthorized` entries without aborting parsing of healthy devices.
pub(super) fn parse_adb_devices_l(stdout: &str) -> Vec<AdbDeviceEntry> {
    let mut entries = Vec::new();
    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty()
            || line.starts_with("List of devices")
            || line.starts_with('*')
            || line.starts_with("adb server")
        {
            continue;
        }

        let mut parts = line.split_whitespace();
        let Some(serial) = parts.next() else {
            continue;
        };
        let Some(raw_state) = parts.next() else {
            continue;
        };

        let state = match raw_state {
            "device" => AdbDeviceState::Device,
            "offline" => AdbDeviceState::Offline,
            "unauthorized" => AdbDeviceState::Unauthorized,
            "bootloader" => AdbDeviceState::Bootloader,
            "recovery" => AdbDeviceState::Recovery,
            other => AdbDeviceState::Other(other.to_owned()),
        };

        let mut model = None;
        let mut device = None;
        let mut transport_id = None;

        for token in parts {
            if let Some((key, val)) = token.split_once(':') {
                match key {
                    "model" => model = Some(val.to_owned()),
                    "device" => device = Some(val.to_owned()),
                    "transport_id" => transport_id = Some(val.to_owned()),
                    _ => {}
                }
            }
        }

        entries.push(AdbDeviceEntry {
            serial: serial.to_owned(),
            state,
            model,
            device,
            transport_id,
        });
    }
    entries
}

/// Classifies an ADB error into [`PodraError::DeviceOffline`] when the failure indicates a
/// transient/ghost/disconnected transport, or [`PodraError::Backend`] otherwise.
pub(super) fn classify_adb_error(device_id: &DeviceId, stdout: &str, stderr: &str) -> PodraError {
    let combined = format!("{stdout}\n{stderr}");
    let lower = combined.to_ascii_lowercase();
    let is_offline = lower.contains("device offline")
        || lower.contains("not found")
        || lower.contains("device unauthorized")
        || lower.contains("protocol fault")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("cannot connect to daemon")
        || lower.contains("error: closed")
        || lower.contains("no devices/emulators found");

    let message = combined.trim().to_owned();
    let message = if message.is_empty() {
        "adb command failed with empty output".to_owned()
    } else {
        message
    };

    if is_offline {
        PodraError::DeviceOffline {
            device_id: device_id.clone(),
            message,
        }
    } else {
        PodraError::Backend { message }
    }
}

pub(super) async fn run_adb(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    serial: Option<&str>,
    args: &[&str],
) -> Result<CommandOutput, PodraError> {
    let mut spec = CommandSpec::new(adb_bin);
    if let Some(serial) = serial {
        spec = spec.arg("-s").arg(serial);
    }
    spec = spec.args(args.iter().copied());
    runner.run(spec).await
}

fn candidate_sdk_roots() -> Vec<PathBuf> {
    let mut roots = Vec::with_capacity(3);
    for var in ["ANDROID_HOME", "ANDROID_SDK_ROOT"] {
        if let Some(val) = std::env::var_os(var)
            && !val.is_empty()
        {
            let path = PathBuf::from(val);
            if !roots.contains(&path) {
                roots.push(path);
            }
        }
    }
    let podra_sdk = default_podra_dir().join("sdk");
    if !roots.contains(&podra_sdk) {
        roots.push(podra_sdk);
    }
    roots
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn find_on_path(binary: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(binary);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_bare_command_name(path: &Path) -> bool {
    let mut comps = path.components();
    matches!(
        (comps.next(), comps.next()),
        (Some(std::path::Component::Normal(_)), None)
    )
}

fn resolve_sdk_binary(
    configured: &Path,
    sdk_rel_path: &[&str],
    path_name: Option<&str>,
) -> PathBuf {
    if is_bare_command_name(configured) {
        if let Some(name) = configured.to_str()
            && let Some(found) = find_on_path(name)
        {
            return found;
        }
    } else if is_executable_file(configured) {
        return configured.to_path_buf();
    }
    for root in candidate_sdk_roots() {
        let mut candidate = root;
        for seg in sdk_rel_path {
            candidate.push(seg);
        }
        if is_executable_file(&candidate) {
            return candidate;
        }
    }
    if let Some(name) = path_name
        && let Some(found) = find_on_path(name)
    {
        return found;
    }
    configured.to_path_buf()
}

/// Resolves the effective `adb` binary path, re-probing local SDK roots and `PATH` when the
/// configured path does not exist on disk yet (e.g., SDK installed after daemon startup).
pub(super) fn resolve_adb_binary(configured: &Path) -> PathBuf {
    resolve_sdk_binary(configured, &["platform-tools", "adb"], Some("adb"))
}

/// Resolves the effective `emulator` binary path, re-probing local SDK roots when the configured
/// path does not exist on disk yet.
pub(super) fn resolve_emulator_binary(configured: &Path) -> PathBuf {
    resolve_sdk_binary(configured, &["emulator", "emulator"], Some("emulator"))
}

/// Resolves the effective Android SDK root directory, re-probing local SDK roots when the
/// configured path is missing or does not exist on disk yet.
pub(super) fn resolve_sdk_root(configured: Option<&Path>) -> Option<PathBuf> {
    if let Some(path) = configured
        && path.is_dir()
    {
        return Some(path.to_path_buf());
    }
    for root in candidate_sdk_roots() {
        if root.is_dir() {
            return Some(root);
        }
    }
    configured.map(Path::to_path_buf)
}

/// Runs `adb devices -l` for fleet discovery, returning `Ok(None)` when `adb` is not installed
/// yet so first-run `list_devices()` / `podra ps` / `podra-app` startup succeeds cleanly with
/// zero devices instead of surfacing a hard backend error.
pub(super) async fn run_adb_discover(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
) -> Result<Option<CommandOutput>, PodraError> {
    let spec = CommandSpec::new(adb_bin).args(["devices", "-l"]);
    let out = runner.run_optional(spec).await?;
    if out.is_none() {
        tracing::debug!(
            adb = %adb_bin.display(),
            "adb binary not found during discovery; treating fleet as empty until SDK is installed"
        );
    }
    Ok(out)
}

/// Maximum supported `adb shell input swipe` duration (30s), leaving ample headroom below the
/// 60s default fleet backend operation timeout for ADB startup and response overhead.
const MAX_SWIPE_DURATION_MS: u32 = 30_000;

/// Splits `text` so literal `%s` sequences are never passed in a single `adb shell input text`
/// invocation (Android's `input text` decoder converts `%s` into a space regardless of shell
/// quoting). Splitting between `%` and `s` preserves the literal `%s` while still allowing
/// ordinary spaces in each chunk to be encoded as `%s`.
pub(super) fn split_input_text_chunks(mut remaining: &str) -> Vec<&str> {
    let mut chunks = Vec::new();
    while let Some(idx) = remaining.find("%s") {
        chunks.push(&remaining[..=idx]);
        remaining = &remaining[idx + 1..];
    }
    if !remaining.is_empty() {
        chunks.push(remaining);
    }
    chunks
}

fn validate_keycode(raw: &str) -> Result<&str, PodraError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(PodraError::InvalidInput {
            message: "press_key `keycode` must be a non-empty Android keycode name or integer"
                .to_owned(),
        });
    }
    if trimmed.chars().all(|c| c.is_ascii_digit()) {
        let parsed = trimmed
            .parse::<u32>()
            .map_err(|_| PodraError::InvalidInput {
                message: format!("invalid numeric Android keycode `{trimmed}`"),
            })?;
        if parsed > 999 {
            return Err(PodraError::InvalidInput {
                message: format!("numeric Android keycode `{parsed}` out of range (0..=999)"),
            });
        }
        return Ok(trimmed);
    }
    if trimmed.starts_with("KEYCODE_")
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    {
        return Ok(trimmed);
    }
    Err(PodraError::InvalidInput {
        message: format!(
            "invalid Android keycode `{trimmed}` (expected `KEYCODE_*` or integer 0..=999)"
        ),
    })
}

pub(super) async fn exec_adb_op(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    handle: &DeviceHandle,
    op: DeviceOp,
    is_emulator: bool,
) -> Result<DeviceOpResult, PodraError> {
    match op {
        DeviceOp::AppInstall { apk_path } => {
            let out = run_adb(
                runner,
                adb_bin,
                Some(&handle.serial),
                &["install", "-r", "-t", &apk_path],
            )
            .await?;
            let stdout = out.stdout_str();
            let stderr = out.stderr_str();
            if !out.success() || stdout.contains("Failure") || stderr.contains("Failure") {
                return Err(classify_adb_error(&handle.id, &stdout, &stderr));
            }
            Ok(DeviceOpResult::Ok {
                message: format!("installed {apk_path}"),
            })
        }
        DeviceOp::AppClearData { package } => {
            let quoted_pkg = shell_quote(&package);
            let out = run_adb(
                runner,
                adb_bin,
                Some(&handle.serial),
                &["shell", "pm", "clear", &quoted_pkg],
            )
            .await?;
            let stdout = out.stdout_str();
            let stderr = out.stderr_str();
            if !out.success() || stdout.contains("Failed") {
                return Err(classify_adb_error(&handle.id, &stdout, &stderr));
            }
            Ok(DeviceOpResult::Ok {
                message: format!("cleared data for {package}"),
            })
        }
        DeviceOp::OpenDeepLink { uri } => {
            let quoted_uri = shell_quote(&uri);
            let out = run_adb(
                runner,
                adb_bin,
                Some(&handle.serial),
                &[
                    "shell",
                    "am",
                    "start",
                    "-a",
                    "android.intent.action.VIEW",
                    "-d",
                    &quoted_uri,
                ],
            )
            .await?;
            let stdout = out.stdout_str();
            let stderr = out.stderr_str();
            if !out.success() || stdout.contains("Error:") || stderr.contains("Error:") {
                return Err(classify_adb_error(&handle.id, &stdout, &stderr));
            }
            Ok(DeviceOpResult::Ok {
                message: format!("opened {uri}"),
            })
        }
        DeviceOp::SetEnv {
            dark_mode,
            font_scale,
            locale,
            gps,
            network,
            permissions,
        } => {
            exec_set_env(
                runner,
                adb_bin,
                handle,
                is_emulator,
                SetEnvParams {
                    dark_mode,
                    font_scale,
                    locale,
                    gps,
                    network,
                    permissions,
                },
            )
            .await
        }
        DeviceOp::LogsErrors { since_ms, package } => {
            exec_logs_errors(runner, adb_bin, handle, since_ms, package).await
        }
        DeviceOp::Screenshot => {
            let out = run_adb(
                runner,
                adb_bin,
                Some(&handle.serial),
                &["exec-out", "screencap", "-p"],
            )
            .await?;
            if !out.success() || out.stdout.is_empty() {
                return Err(classify_adb_error(
                    &handle.id,
                    &out.stdout_str(),
                    &out.stderr_str(),
                ));
            }
            Ok(DeviceOpResult::Screenshot {
                mime_type: "image/png".to_owned(),
                data_base64: BASE64_STANDARD.encode(&out.stdout),
            })
        }
        DeviceOp::UiTree => {
            let out = run_adb(
                runner,
                adb_bin,
                Some(&handle.serial),
                &["exec-out", "uiautomator", "dump", "/dev/tty"],
            )
            .await?;
            let stdout = out.stdout_str();
            let stderr = out.stderr_str();
            if !out.success() {
                return Err(classify_adb_error(&handle.id, &stdout, &stderr));
            }
            let xml = strip_uiautomator_footer(&stdout);
            if xml.is_empty() {
                return Err(PodraError::Backend {
                    message: "uiautomator returned empty UI hierarchy".to_owned(),
                });
            }
            Ok(DeviceOpResult::UiTree { xml })
        }
        DeviceOp::Tap { x, y } => {
            let x_str = x.to_string();
            let y_str = y.to_string();
            run_adb_checked(
                runner,
                adb_bin,
                handle,
                &["shell", "input", "tap", &x_str, &y_str],
            )
            .await?;
            Ok(DeviceOpResult::Ok {
                message: format!("tapped ({x}, {y})"),
            })
        }
        DeviceOp::Swipe {
            x1,
            y1,
            x2,
            y2,
            duration_ms,
        } => {
            if let Some(ms) = duration_ms
                && (ms == 0 || ms > MAX_SWIPE_DURATION_MS)
            {
                return Err(PodraError::InvalidInput {
                    message: format!(
                        "swipe duration_ms must be between 1 and {MAX_SWIPE_DURATION_MS} (got {ms})"
                    ),
                });
            }
            let x1_str = x1.to_string();
            let y1_str = y1.to_string();
            let x2_str = x2.to_string();
            let y2_str = y2.to_string();
            let dur_str = duration_ms.map(|ms| ms.to_string());
            let mut args = vec![
                "shell", "input", "swipe", &x1_str, &y1_str, &x2_str, &y2_str,
            ];
            if let Some(ref dur) = dur_str {
                args.push(dur.as_str());
            }
            run_adb_checked(runner, adb_bin, handle, &args).await?;
            Ok(DeviceOpResult::Ok {
                message: format!(
                    "swiped ({x1}, {y1}) -> ({x2}, {y2}) in {}ms",
                    duration_ms.unwrap_or(300)
                ),
            })
        }
        DeviceOp::InputText { text } => {
            if text.is_empty() || text.len() > 4096 {
                return Err(PodraError::InvalidInput {
                    message: "input_text `text` must be between 1 and 4096 bytes".to_owned(),
                });
            }
            if text.chars().any(char::is_control) {
                return Err(PodraError::InvalidInput {
                    message: "input_text `text` cannot contain control characters; use press_key for enter/tab/backspace".to_owned(),
                });
            }
            for chunk in split_input_text_chunks(&text) {
                let adb_escaped = chunk.replace(' ', "%s");
                let quoted = shell_quote(&adb_escaped);
                run_adb_checked(
                    runner,
                    adb_bin,
                    handle,
                    &["shell", "input", "text", &quoted],
                )
                .await?;
            }
            Ok(DeviceOpResult::Ok {
                message: format!("typed {} character(s)", text.chars().count()),
            })
        }
        DeviceOp::PressKey { keycode } => {
            let valid = validate_keycode(&keycode)?;
            run_adb_checked(
                runner,
                adb_bin,
                handle,
                &["shell", "input", "keyevent", valid],
            )
            .await?;
            Ok(DeviceOpResult::Ok {
                message: format!("pressed key {valid}"),
            })
        }
    }
}

struct SetEnvParams {
    dark_mode: Option<bool>,
    font_scale: Option<f32>,
    locale: Option<String>,
    gps: Option<(f64, f64)>,
    network: Option<String>,
    permissions: Vec<String>,
}

async fn exec_set_env(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    handle: &DeviceHandle,
    is_emulator: bool,
    params: SetEnvParams,
) -> Result<DeviceOpResult, PodraError> {
    let mut applied = Vec::new();

    if let Some(dark) = params.dark_mode {
        let mode = if dark { "yes" } else { "no" };
        run_adb_checked(
            runner,
            adb_bin,
            handle,
            &["shell", "cmd", "uimode", "night", mode],
        )
        .await?;
        applied.push(format!("dark_mode={dark}"));
    }

    if let Some(scale) = params.font_scale {
        let scale_str = format!("{scale}");
        run_adb_checked(
            runner,
            adb_bin,
            handle,
            &[
                "shell",
                "settings",
                "put",
                "system",
                "font_scale",
                &scale_str,
            ],
        )
        .await?;
        applied.push(format!("font_scale={scale_str}"));
    }

    if let Some(locale) = params.locale {
        let quoted_locale = shell_quote(&locale);
        run_adb_checked(
            runner,
            adb_bin,
            handle,
            &[
                "shell",
                "settings",
                "put",
                "system",
                "system_locales",
                &quoted_locale,
            ],
        )
        .await?;
        applied.push(format!("locale={locale}"));
    }

    if let Some((lat, lon)) = params.gps {
        if !is_emulator {
            return Err(PodraError::UnsupportedOnPhysicalDevice {
                operation: "set_env.gps".to_owned(),
            });
        }
        // Android emulator `geo fix` expects `<longitude> <latitude>`.
        let lon_str = format!("{lon}");
        let lat_str = format!("{lat}");
        run_adb_checked(
            runner,
            adb_bin,
            handle,
            &["emu", "geo", "fix", &lon_str, &lat_str],
        )
        .await?;
        applied.push(format!("gps=({lat},{lon})"));
    }

    if let Some(network) = params.network {
        if is_emulator {
            run_adb_checked(
                runner,
                adb_bin,
                handle,
                &["emu", "network", "speed", &network],
            )
            .await?;
        } else {
            let mode = match network.to_ascii_lowercase().as_str() {
                "offline" | "airplane" | "none" => "enable",
                "full" | "online" => "disable",
                _ => {
                    return Err(PodraError::UnsupportedOnPhysicalDevice {
                        operation: format!("set_env.network({network})"),
                    });
                }
            };
            run_adb_checked(
                runner,
                adb_bin,
                handle,
                &["shell", "cmd", "connectivity", "airplane-mode", mode],
            )
            .await?;
        }
        applied.push(format!("network={network}"));
    }

    for perm_spec in params.permissions {
        let Some((pkg, perm)) = perm_spec.split_once(':') else {
            return Err(PodraError::Backend {
                message: format!(
                    "invalid permission specification `{perm_spec}`: expected `<package>:<permission>`"
                ),
            });
        };
        let quoted_pkg = shell_quote(pkg);
        let quoted_perm = shell_quote(perm);
        run_adb_checked(
            runner,
            adb_bin,
            handle,
            &["shell", "pm", "grant", &quoted_pkg, &quoted_perm],
        )
        .await?;
        applied.push(format!("grant={perm_spec}"));
    }

    let message = if applied.is_empty() {
        "no environment changes requested".to_owned()
    } else {
        format!("applied {}", applied.join(", "))
    };
    Ok(DeviceOpResult::Ok { message })
}

async fn exec_logs_errors(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    handle: &DeviceHandle,
    since_ms: Option<u64>,
    package: Option<String>,
) -> Result<DeviceOpResult, PodraError> {
    let mut resolved_pid: Option<String> = None;
    if let Some(ref pkg) = package {
        let quoted_pkg = shell_quote(pkg);
        let pid_out = run_adb(
            runner,
            adb_bin,
            Some(&handle.serial),
            &["shell", "pidof", "-s", &quoted_pkg],
        )
        .await?;
        if pid_out.success() {
            let trimmed = pid_out.stdout_str().trim().to_owned();
            if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
                resolved_pid = Some(trimmed);
            }
        } else {
            // If ADB itself failed due to offline device, surface DeviceOffline immediately.
            let err = classify_adb_error(&handle.id, &pid_out.stdout_str(), &pid_out.stderr_str());
            if err.is_recoverable_device_error() {
                return Err(err);
            }
        }
    }

    let mut owned_args: Vec<String> = vec![
        "logcat".to_owned(),
        "-d".to_owned(),
        "-v".to_owned(),
        "threadtime".to_owned(),
    ];
    if let Some(ms) = since_ms {
        owned_args.push("-T".to_owned());
        owned_args.push(format!("{}.{:03}", ms / 1000, ms % 1000));
    }
    if let Some(ref pid) = resolved_pid {
        owned_args.push(format!("--pid={pid}"));
    }
    owned_args.push("*:E".to_owned());

    let arg_refs: Vec<&str> = owned_args.iter().map(String::as_str).collect();
    let out = run_adb(runner, adb_bin, Some(&handle.serial), &arg_refs).await?;
    let stdout = out.stdout_str();
    let stderr = out.stderr_str();
    if !out.success() {
        return Err(classify_adb_error(&handle.id, &stdout, &stderr));
    }

    // When `pidof` resolved a running PID, logcat already filtered by PID; otherwise
    // filter the structured crash/ANR/error summary by package name (handles already-crashed apps).
    let filter_pkg = if resolved_pid.is_some() {
        None
    } else {
        package.as_deref()
    };
    let entries = parse_logcat_errors(&stdout, filter_pkg);
    Ok(DeviceOpResult::Logs { entries })
}

/// Extracts structured crash, ANR, FATAL, and error entries from `logcat -v threadtime` output.
pub(super) fn parse_logcat_errors(raw: &str, package_filter: Option<&str>) -> Vec<String> {
    let mut entries = Vec::new();
    let mut active_crash_block = false;
    let mut crash_block_matches_pkg = package_filter.is_none();

    for raw_line in raw.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with("--------- beginning of") {
            active_crash_block = false;
            continue;
        }

        let is_crash_header = line.contains("FATAL EXCEPTION")
            || line.contains("ANR in ")
            || line.contains("Build fingerprint:")
            || line.contains("Abort message:")
            || line.contains("Fatal signal ");

        if is_crash_header {
            active_crash_block = true;
            crash_block_matches_pkg = package_filter.is_none_or(|pkg| line.contains(pkg));
            if crash_block_matches_pkg {
                entries.push(line.to_owned());
            }
            continue;
        }

        if active_crash_block {
            if let Some(pkg) = package_filter
                && !crash_block_matches_pkg
                && line.contains(pkg)
            {
                crash_block_matches_pkg = true;
            }
            let is_crash_detail = line.contains("AndroidRuntime")
                || line.contains("DEBUG")
                || line.contains("ActivityManager")
                || line.contains("Process:")
                || line.contains("Caused by:")
                || line.contains("\tat ")
                || line.contains(" at ")
                || line.contains("backtrace:");
            if is_crash_detail {
                if crash_block_matches_pkg {
                    entries.push(line.to_owned());
                }
                continue;
            }
            active_crash_block = false;
        }

        if is_error_or_fatal_threadtime_line(line)
            && package_filter.is_none_or(|pkg| line.contains(pkg))
        {
            entries.push(line.to_owned());
        }
    }

    entries
}

fn is_error_or_fatal_threadtime_line(line: &str) -> bool {
    // Threadtime format: `MM-DD HH:MM:SS.mmm  PID  TID LEVEL TAG: message`
    let mut tokens = line.split_whitespace();
    let _date = tokens.next();
    let _time = tokens.next();
    let _pid = tokens.next();
    let _tid = tokens.next();
    matches!(tokens.next(), Some("E" | "F"))
}

pub(super) fn parse_snapshot_list(stdout: &str) -> Vec<String> {
    let mut tags = Vec::new();
    let mut in_table = false;
    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line == "OK" || line.starts_with("List of snapshots") {
            continue;
        }
        if line.starts_with("ID") && line.contains("TAG") {
            in_table = true;
            continue;
        }
        if line
            .chars()
            .all(|c| c == '-' || c == '=' || c.is_whitespace())
        {
            in_table = true;
            continue;
        }
        if line.starts_with("KO:") {
            continue;
        }

        let parts: Vec<&str> = line.split_whitespace().collect();
        if in_table {
            // Typical row: `<id> <tag> <size> <date> <time> <clock>`
            if parts.len() >= 2 {
                let tag = parts[1];
                if !tags.iter().any(|existing| existing == tag) {
                    tags.push(tag.to_owned());
                }
            }
        } else if let Some(first) = parts.first()
            && !tags.iter().any(|existing| existing == first)
        {
            tags.push((*first).to_owned());
        }
    }
    tags
}

pub(super) async fn recover_adb_device(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    serial: &str,
) -> Result<HealthState, PodraError> {
    if is_adb_state_device(runner, adb_bin, serial).await? {
        return Ok(HealthState::Healthy);
    }

    // Attempt targeted reconnect first.
    let _ = run_adb(runner, adb_bin, Some(serial), &["reconnect"]).await;
    if is_adb_state_device(runner, adb_bin, serial).await? {
        return Ok(HealthState::Recovered);
    }

    // Fall back to global offline reconnect + server ensure.
    let _ = run_adb(runner, adb_bin, None, &["reconnect", "offline"]).await;
    let _ = run_adb(runner, adb_bin, None, &["start-server"]).await;
    if is_adb_state_device(runner, adb_bin, serial).await? {
        return Ok(HealthState::Recovered);
    }

    Ok(HealthState::Unhealthy {
        reason: format!("device `{serial}` did not return to `device` state after ADB reconnect"),
    })
}

async fn is_adb_state_device(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    serial: &str,
) -> Result<bool, PodraError> {
    let out = run_adb(runner, adb_bin, Some(serial), &["get-state"]).await?;
    Ok(out.success() && out.stdout_str().trim() == "device")
}

async fn run_adb_checked(
    runner: &dyn CommandRunner,
    adb_bin: &Path,
    handle: &DeviceHandle,
    args: &[&str],
) -> Result<CommandOutput, PodraError> {
    let out = run_adb(runner, adb_bin, Some(&handle.serial), args).await?;
    if !out.success() {
        return Err(classify_adb_error(
            &handle.id,
            &out.stdout_str(),
            &out.stderr_str(),
        ));
    }
    Ok(out)
}

fn strip_uiautomator_footer(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(end_idx) = trimmed.rfind("</hierarchy>") {
        let start_idx = trimmed.find("<?xml").or_else(|| trimmed.find("<hierarchy"));
        if let Some(start) = start_idx {
            return trimmed[start..end_idx + "</hierarchy>".len()].to_owned();
        }
    }
    trimmed
        .trim_end_matches("UI hierchary dumped to: /dev/tty")
        .trim_end_matches("UI hierarchy dumped to: /dev/tty")
        .trim()
        .to_owned()
}
