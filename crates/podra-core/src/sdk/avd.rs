use std::fs;
use std::path::{Path, PathBuf};

use uuid::Uuid;

use crate::error::PodraError;
use crate::sdk::SdkSpec;

/// Synthesizes a zero-JDK Android Virtual Device (`<avd_home>/<name>.ini` and
/// `<avd_home>/<name>.avd/config.ini`) with Apple Silicon / HVF-friendly Pixel defaults.
///
/// Idempotent: preserves an already-present `config.ini` while ensuring the top-level `.ini`
/// points to the AVD directory.
pub(super) fn synthesize_avd(avd_home: &Path, spec: &SdkSpec) -> Result<PathBuf, PodraError> {
    validate_avd_name(&spec.avd_name)?;

    fs::create_dir_all(avd_home).map_err(|err| PodraError::SdkBootstrap {
        message: format!(
            "failed to create AVD home directory {}: {err}",
            avd_home.display()
        ),
    })?;

    let avd_dir = avd_home.join(format!("{}.avd", spec.avd_name));
    fs::create_dir_all(&avd_dir).map_err(|err| PodraError::SdkBootstrap {
        message: format!(
            "failed to create AVD directory {}: {err}",
            avd_dir.display()
        ),
    })?;

    let ini_path = avd_home.join(format!("{}.ini", spec.avd_name));
    if !ini_path.exists() {
        let ini_contents = render_avd_ini(&avd_dir, spec);
        write_atomic(&ini_path, ini_contents.as_bytes())?;
    }

    let config_path = avd_dir.join("config.ini");
    if !config_path.exists() {
        let config_contents = render_avd_config(spec);
        write_atomic(&config_path, config_contents.as_bytes())?;
    }

    Ok(avd_dir)
}

fn validate_avd_name(name: &str) -> Result<(), PodraError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed != name
        || trimmed.contains("..")
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(PodraError::SdkBootstrap {
            message: format!(
                "invalid AVD name `{name}`: must use only ASCII letters, digits, `_`, `-`, or `.`"
            ),
        });
    }
    Ok(())
}

fn render_avd_ini(avd_dir: &Path, spec: &SdkSpec) -> String {
    format!(
        "avd.ini.encoding=UTF-8\n\
         path={}\n\
         path.rel=avd/{}.avd\n\
         target=android-{}\n",
        avd_dir.display(),
        spec.avd_name,
        spec.api_level
    )
}

fn render_avd_config(spec: &SdkSpec) -> String {
    let cpu_arch = match spec.abi.as_str() {
        "arm64-v8a" => "arm64",
        "x86_64" => "x86_64",
        other => other,
    };
    let play_store_enabled = if spec.tag == "google_apis_playstore" {
        "yes"
    } else {
        "no"
    };
    let tag_display = match spec.tag.as_str() {
        "google_apis" => "Google APIs",
        "google_apis_playstore" => "Google Play",
        other => other,
    };

    format!(
        "AvdId={avd_name}\n\
         PlayStore.enabled={play_store_enabled}\n\
         abi.type={abi}\n\
         avd.ini.displayname={avd_name}\n\
         avd.ini.encoding=UTF-8\n\
         cpu.arch={cpu_arch}\n\
         disk.dataPartition.size=4096M\n\
         fastboot.chosenSnapshotFile=\n\
         fastboot.forceChosenSnapshotBoot=no\n\
         fastboot.forceColdBoot=no\n\
         fastboot.forceFastBoot=yes\n\
         hw.accelerometer=yes\n\
         hw.audioInput=yes\n\
         hw.battery=yes\n\
         hw.camera.back=virtualscene\n\
         hw.camera.front=emulated\n\
         hw.cpu.ncore=4\n\
         hw.dPad=no\n\
         hw.device.manufacturer=Google\n\
         hw.device.name=pixel_9\n\
         hw.gps=yes\n\
         hw.gpu.enabled=yes\n\
         hw.gpu.mode=auto\n\
         hw.initialOrientation=Portrait\n\
         hw.keyboard=yes\n\
         hw.lcd.density=420\n\
         hw.lcd.height=2424\n\
         hw.lcd.width=1080\n\
         hw.mainKeys=no\n\
         hw.ramSize=2048\n\
         hw.sdCard=no\n\
         hw.sensors.orientation=yes\n\
         hw.sensors.proximity=yes\n\
         hw.trackBall=no\n\
         image.sysdir.1=system-images/android-{api}/{tag}/{abi}/\n\
         runtime.network.latency=none\n\
         runtime.network.speed=full\n\
         showDeviceFrame=no\n\
         skin.dynamic=yes\n\
         tag.display={tag_display}\n\
         tag.id={tag}\n\
         vm.heapSize=256\n",
        avd_name = spec.avd_name,
        abi = spec.abi,
        api = spec.api_level,
        tag = spec.tag,
    )
}

fn write_atomic(dest: &Path, bytes: &[u8]) -> Result<(), PodraError> {
    let parent = dest.parent().ok_or_else(|| PodraError::SdkBootstrap {
        message: format!("cannot determine parent directory for {}", dest.display()),
    })?;
    let tmp = parent.join(format!(".tmp-{}", Uuid::new_v4()));
    fs::write(&tmp, bytes).map_err(|err| PodraError::SdkBootstrap {
        message: format!("failed to write temporary file {}: {err}", tmp.display()),
    })?;
    if let Err(err) = fs::rename(&tmp, dest) {
        let _ = fs::remove_file(&tmp);
        return Err(PodraError::SdkBootstrap {
            message: format!("failed to persist {}: {err}", dest.display()),
        });
    }
    Ok(())
}
