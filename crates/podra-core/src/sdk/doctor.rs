use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};

use crate::config::MemoryProbe;
use crate::sdk::{DiagnosticReport, HostOs};

pub(super) const RECOMMENDED_MIN_RAM_BYTES: u64 = 4 * 1024 * 1024 * 1024;

pub(super) struct DoctorInput<'a> {
    pub existing_android_home: Option<&'a Path>,
    pub podra_sdk_root: &'a Path,
    pub socket_path: &'a Path,
    pub xcode_candidates: &'a [PathBuf],
    pub host_os: HostOs,
    pub memory_probe: &'a dyn MemoryProbe,
}

pub(super) fn run_doctor(input: DoctorInput<'_>) -> DiagnosticReport {
    let mut issues = Vec::new();

    let (effective_sdk_root, emulator_binary, adb_binary) =
        resolve_sdk_binaries(input.existing_android_home, input.podra_sdk_root);

    if emulator_binary.is_none() {
        issues.push(
            "Android emulator binary not found (run `podra bootstrap --accept-eula` or set ANDROID_HOME)".to_owned(),
        );
    }
    if adb_binary.is_none() {
        issues.push(
            "ADB platform-tools binary not found (run `podra bootstrap --accept-eula` or set ANDROID_HOME)".to_owned(),
        );
    }

    let (xcode_ready, xcode_developer_dir) = check_xcode(input.host_os, input.xcode_candidates);
    if !xcode_ready {
        issues.push(
            "Xcode/Metal developer tools not detected (`DEVELOPER_DIR` or `/Applications/Xcode.app` missing)".to_owned(),
        );
    }

    let available_ram_bytes = input.memory_probe.available_bytes();
    let ram_sufficient = available_ram_bytes >= RECOMMENDED_MIN_RAM_BYTES;
    if !ram_sufficient {
        issues.push(format!(
            "available host RAM ({} MiB) is below recommended minimum ({} MiB)",
            available_ram_bytes / (1024 * 1024),
            RECOMMENDED_MIN_RAM_BYTES / (1024 * 1024),
        ));
    }

    let daemon_running = StdUnixStream::connect(input.socket_path).is_ok();

    let ready = emulator_binary.is_some() && adb_binary.is_some() && xcode_ready && ram_sufficient;

    DiagnosticReport {
        existing_android_home: input.existing_android_home.map(Path::to_path_buf),
        podra_sdk_root: input.podra_sdk_root.to_path_buf(),
        effective_sdk_root,
        emulator_binary,
        adb_binary,
        xcode_ready,
        xcode_developer_dir,
        available_ram_bytes,
        recommended_min_ram_bytes: RECOMMENDED_MIN_RAM_BYTES,
        ram_sufficient,
        daemon_socket_path: input.socket_path.to_path_buf(),
        daemon_running,
        issues,
        ready,
    }
}

pub(super) fn emulator_bin_path(sdk_root: &Path) -> PathBuf {
    sdk_root.join("emulator").join("emulator")
}

pub(super) fn adb_bin_path(sdk_root: &Path) -> PathBuf {
    sdk_root.join("platform-tools").join("adb")
}

pub(super) fn system_image_dir(sdk_root: &Path, api_level: u32, tag: &str, abi: &str) -> PathBuf {
    sdk_root
        .join("system-images")
        .join(format!("android-{api_level}"))
        .join(tag)
        .join(abi)
}

pub(super) fn has_valid_system_image(dir: &Path) -> bool {
    if !dir.is_dir() {
        return false;
    }
    let Ok(mut entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.next().is_some()
}

fn resolve_sdk_binaries(
    existing_android_home: Option<&Path>,
    podra_sdk_root: &Path,
) -> (Option<PathBuf>, Option<PathBuf>, Option<PathBuf>) {
    let mut candidates: Vec<&Path> = Vec::new();
    if let Some(existing) = existing_android_home {
        candidates.push(existing);
    }
    candidates.push(podra_sdk_root);

    // First look for a single root that provides both `emulator` and `adb`.
    for root in &candidates {
        let emu = emulator_bin_path(root);
        let adb = adb_bin_path(root);
        if emu.is_file() && adb.is_file() {
            return (Some((*root).to_path_buf()), Some(emu), Some(adb));
        }
    }

    // Fall back to reporting any partial installation across candidates.
    let mut effective_root = None;
    let mut found_emu = None;
    let mut found_adb = None;
    for root in candidates {
        let emu = emulator_bin_path(root);
        let adb = adb_bin_path(root);
        if found_emu.is_none() && emu.is_file() {
            found_emu = Some(emu);
            if effective_root.is_none() {
                effective_root = Some(root.to_path_buf());
            }
        }
        if found_adb.is_none() && adb.is_file() {
            found_adb = Some(adb);
            if effective_root.is_none() {
                effective_root = Some(root.to_path_buf());
            }
        }
        if effective_root.is_none() && root.is_dir() {
            effective_root = Some(root.to_path_buf());
        }
    }

    (effective_root, found_emu, found_adb)
}

fn check_xcode(host_os: HostOs, candidates: &[PathBuf]) -> (bool, Option<PathBuf>) {
    if host_os != HostOs::MacOs {
        return (true, None);
    }
    for candidate in candidates {
        if candidate.is_dir() {
            return (true, Some(candidate.clone()));
        }
    }
    (false, None)
}
