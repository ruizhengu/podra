use std::collections::HashMap;
use std::io::{Cursor, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    ArtifactFetcher, BootstrapProgress, DaemonServer, EulaConsent, Fleet, FleetConfig, HostArch,
    HostOs, PodraError, SdkBootstrap, SdkSpec, compute_license_sha256,
};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use zip::ZipWriter;
use zip::write::SimpleFileOptions;

const GIB: u64 = 1024 * 1024 * 1024;
const LICENSE_TEXT: &str = "Terms and Conditions\nAndroid SDK License Agreement v2026\n";
const REPO_URL: &str = "https://dl.google.com/android/repository/repository2-3.xml";
const SYS_IMG_URL: &str =
    "https://dl.google.com/android/repository/sys-img/google_apis/sys-img2-3.xml";

#[derive(Default)]
struct FixtureFetcher {
    texts: HashMap<String, String>,
    binaries: HashMap<String, Vec<u8>>,
    fetch_count: AtomicUsize,
    requested_urls: Mutex<Vec<String>>,
}

impl FixtureFetcher {
    fn new() -> Self {
        Self::default()
    }

    fn with_text(mut self, url: impl Into<String>, body: impl Into<String>) -> Self {
        self.texts.insert(url.into(), body.into());
        self
    }

    fn with_bytes(mut self, url: impl Into<String>, body: Vec<u8>) -> Self {
        self.binaries.insert(url.into(), body);
        self
    }

    fn total_fetches(&self) -> usize {
        self.fetch_count.load(Ordering::SeqCst)
    }

    fn requested_urls(&self) -> Vec<String> {
        self.requested_urls
            .lock()
            .expect("requested_urls lock")
            .clone()
    }
}

#[async_trait]
impl ArtifactFetcher for FixtureFetcher {
    async fn fetch_text(&self, url: &str) -> Result<String, PodraError> {
        self.fetch_count.fetch_add(1, Ordering::SeqCst);
        self.requested_urls
            .lock()
            .expect("requested_urls lock")
            .push(url.to_owned());
        self.texts
            .get(url)
            .cloned()
            .ok_or_else(|| PodraError::SdkBootstrap {
                message: format!("fixture text not found for {url}"),
            })
    }

    async fn fetch_bytes(
        &self,
        url: &str,
        on_progress: &(dyn Fn(u64, Option<u64>) + Send + Sync),
    ) -> Result<Vec<u8>, PodraError> {
        self.fetch_count.fetch_add(1, Ordering::SeqCst);
        self.requested_urls
            .lock()
            .expect("requested_urls lock")
            .push(url.to_owned());
        let bytes = self
            .binaries
            .get(url)
            .cloned()
            .ok_or_else(|| PodraError::SdkBootstrap {
                message: format!("fixture binary not found for {url}"),
            })?;
        let len = bytes.len() as u64;
        on_progress(len, Some(len));
        Ok(bytes)
    }
}

fn hex_sha1(data: &[u8]) -> String {
    Sha1::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn hex_sha256(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

enum ZipEntry<'a> {
    File(&'a str, &'a [u8], Option<u32>),
    Symlink(&'a str, &'a str),
}

fn make_zip_entries(entries: &[ZipEntry<'_>]) -> Vec<u8> {
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut writer = ZipWriter::new(&mut cursor);
        for entry in entries {
            match entry {
                ZipEntry::File(name, content, mode) => {
                    let mut opts = SimpleFileOptions::default();
                    if let Some(m) = mode {
                        opts = opts.unix_permissions(*m);
                    }
                    writer.start_file(*name, opts).expect("start_file failed");
                    writer.write_all(content).expect("write_all failed");
                }
                ZipEntry::Symlink(name, target) => {
                    writer
                        .add_symlink(*name, *target, SimpleFileOptions::default())
                        .expect("add_symlink failed");
                }
            }
        }
        writer.finish().expect("zip finish failed");
    }
    cursor.into_inner()
}

fn make_zip(entries: &[(&str, &[u8], Option<u32>)]) -> Vec<u8> {
    let converted: Vec<ZipEntry<'_>> = entries
        .iter()
        .map(|(n, c, m)| ZipEntry::File(n, c, *m))
        .collect();
    make_zip_entries(&converted)
}

fn build_repo_xml(pt_sha1: &str, emu_sha256: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<sdk:sdk-repository xmlns:sdk="http://schemas.android.com/sdk/android/repo/repository2/03"
                    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
  <license id="android-sdk-license" type="text">{LICENSE_TEXT}</license>
  <remotePackage path="platform-tools">
    <revision><major>35</major><minor>0</minor><micro>2</micro></revision>
    <display-name>Android SDK Platform-Tools</display-name>
    <uses-license ref="android-sdk-license"/>
    <channelRef ref="channel-0"/>
    <archives>
      <archive>
        <complete>
          <size>100</size>
          <checksum type="sha1">{pt_sha1}</checksum>
          <url>platform-tools_r35.0.2-darwin.zip</url>
        </complete>
        <host-os>macosx</host-os>
      </archive>
      <archive>
        <complete>
          <size>100</size>
          <checksum type="sha1">0000000000000000000000000000000000000000</checksum>
          <url>platform-tools_r35.0.2-linux.zip</url>
        </complete>
        <host-os>linux</host-os>
      </archive>
    </archives>
  </remotePackage>
  <remotePackage path="emulator">
    <revision><major>36</major><minor>0</minor><micro>0</micro></revision>
    <display-name>Android Emulator Canary</display-name>
    <uses-license ref="android-sdk-license"/>
    <channelRef ref="channel-3"/>
    <archives>
      <archive>
        <complete>
          <size>200</size>
          <checksum type="sha256">aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa</checksum>
          <url>emulator-canary.zip</url>
        </complete>
        <host-os>macosx</host-os>
        <host-arch>aarch64</host-arch>
      </archive>
    </archives>
  </remotePackage>
  <remotePackage path="emulator">
    <revision><major>35</major><minor>4</minor><micro>9</micro></revision>
    <display-name>Android Emulator</display-name>
    <uses-license ref="android-sdk-license"/>
    <channelRef ref="channel-0"/>
    <archives>
      <archive>
        <complete>
          <size>200</size>
          <checksum type="sha256">{emu_sha256}</checksum>
          <url>emulator-darwin_aarch64-35.4.9.zip</url>
        </complete>
        <host-os>macosx</host-os>
        <host-arch>aarch64</host-arch>
      </archive>
      <archive>
        <complete>
          <size>200</size>
          <checksum type="sha256">bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb</checksum>
          <url>emulator-darwin_x64-35.4.9.zip</url>
        </complete>
        <host-os>macosx</host-os>
        <host-arch>x64</host-arch>
      </archive>
    </archives>
  </remotePackage>
</sdk:sdk-repository>"#
    )
}

fn build_sys_img_xml(sys_img_sha1: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<sys-img:sdk-sys-img xmlns:sys-img="http://schemas.android.com/sdk/android/repo/sys-img2/03">
  <license id="android-sdk-license" type="text">{LICENSE_TEXT}</license>
  <remotePackage path="system-images;android-35;google_apis;arm64-v8a">
    <revision><major>9</major></revision>
    <display-name>Google APIs ARM 64 v8a System Image</display-name>
    <uses-license ref="android-sdk-license"/>
    <channelRef ref="channel-0"/>
    <archives>
      <archive>
        <complete>
          <size>300</size>
          <checksum>{sys_img_sha1}</checksum>
          <url>arm64-v8a-35_r09.zip</url>
        </complete>
      </archive>
    </archives>
  </remotePackage>
</sys-img:sdk-sys-img>"#
    )
}

fn build_valid_fixture_fetcher() -> (Arc<FixtureFetcher>, String) {
    let pt_zip = make_zip(&[
        ("platform-tools/adb", b"#!/bin/sh\necho adb\n", Some(0o755)),
        ("platform-tools/NOTICE.txt", b"notice", Some(0o644)),
    ]);
    let emu_zip = make_zip(&[
        (
            "emulator/emulator",
            b"#!/bin/sh\necho emulator\n",
            Some(0o755),
        ),
        ("emulator/package.xml", b"<pkg/>", Some(0o644)),
    ]);
    let sys_img_zip = make_zip(&[
        (
            "arm64-v8a/system.img",
            b"fake-qcow2-system-img",
            Some(0o644),
        ),
        (
            "arm64-v8a/build.prop",
            b"ro.build.version.sdk=35\n",
            Some(0o644),
        ),
    ]);

    let repo_xml = build_repo_xml(&hex_sha1(&pt_zip), &hex_sha256(&emu_zip));
    let sys_img_xml = build_sys_img_xml(&hex_sha1(&sys_img_zip));

    let fetcher = FixtureFetcher::new()
        .with_text(REPO_URL, repo_xml)
        .with_text(SYS_IMG_URL, sys_img_xml)
        .with_bytes(
            "https://dl.google.com/android/repository/platform-tools_r35.0.2-darwin.zip",
            pt_zip,
        )
        .with_bytes(
            "https://dl.google.com/android/repository/emulator-darwin_aarch64-35.4.9.zip",
            emu_zip,
        )
        .with_bytes(
            "https://dl.google.com/android/repository/sys-img/google_apis/arm64-v8a-35_r09.zip",
            sys_img_zip,
        );

    (Arc::new(fetcher), compute_license_sha256(LICENSE_TEXT))
}

fn default_arm64_spec() -> SdkSpec {
    SdkSpec {
        api_level: 35,
        tag: "google_apis".to_owned(),
        abi: "arm64-v8a".to_owned(),
        avd_name: "Podra_Pixel_9_API_35".to_owned(),
    }
}

#[tokio::test]
async fn eula_pending_and_hash_mismatch_fail_without_writing_any_files() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let sdk_root = dir.path().join("sdk");
    let avd_home = dir.path().join("avd");
    let (fetcher, expected_hash) = build_valid_fixture_fetcher();

    let bootstrap = SdkBootstrap::new(Arc::clone(&fetcher))
        .with_sdk_root(sdk_root.clone())
        .with_avd_home(avd_home.clone())
        .with_existing_android_home(None)
        .with_host_platform(HostOs::MacOs, HostArch::Arm64);

    // 1. Pending consent returns typed EulaConsentRequired with license metadata & writes nothing.
    let (tx, _rx) = mpsc::channel(32);
    let err = bootstrap
        .ensure_ready(default_arm64_spec(), EulaConsent::Pending, tx)
        .await
        .expect_err("Pending EULA must fail");

    match err {
        PodraError::EulaConsentRequired {
            license_id,
            license_url,
            license_sha256,
            ..
        } => {
            assert_eq!(license_id, "android-sdk-license");
            assert!(license_url.starts_with("https://"));
            assert_eq!(license_sha256, expected_hash);
        }
        other => panic!("expected EulaConsentRequired, got {other:?}"),
    }
    assert!(
        !sdk_root.exists(),
        "sdk_root must not be created on EULA rejection"
    );
    assert!(
        !avd_home.exists(),
        "avd_home must not be created on EULA rejection"
    );

    // 2. Hash mismatch also rejects without writing any files.
    let (tx2, _rx2) = mpsc::channel(32);
    let err2 = bootstrap
        .ensure_ready(
            default_arm64_spec(),
            EulaConsent::Accepted {
                license_sha256: "deadbeef".to_owned(),
            },
            tx2,
        )
        .await
        .expect_err("Mismatched EULA hash must fail");
    assert!(matches!(err2, PodraError::EulaConsentRequired { .. }));
    assert!(!sdk_root.exists());
    assert!(!avd_home.exists());
}

#[tokio::test]
async fn full_bootstrap_installs_minimal_sdk_synthesizes_avd_and_is_idempotent() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let sdk_root = dir.path().join("sdk");
    let avd_home = dir.path().join("avd");
    let (fetcher, expected_hash) = build_valid_fixture_fetcher();

    let bootstrap = SdkBootstrap::new(Arc::clone(&fetcher))
        .with_sdk_root(sdk_root.clone())
        .with_avd_home(avd_home.clone())
        .with_existing_android_home(None)
        .with_host_platform(HostOs::MacOs, HostArch::Arm64);

    let (tx, mut rx) = mpsc::channel(64);
    let ready = bootstrap
        .ensure_ready(
            default_arm64_spec(),
            EulaConsent::Accepted {
                license_sha256: expected_hash,
            },
            tx,
        )
        .await
        .expect("bootstrap should succeed");

    assert!(!ready.adopted_existing);
    assert_eq!(ready.sdk_root, sdk_root);
    assert!(ready.adb_bin.is_file());
    assert!(ready.emulator_bin.is_file());
    assert!(ready.system_image_dir.join("system.img").is_file());
    assert!(
        !sdk_root.join("platforms").exists(),
        "zero-JDK bootstrap must not create platforms/"
    );

    // Ensure stable channel-0 emulator was chosen (not canary channel-3).
    let urls = fetcher.requested_urls();
    assert!(
        urls.iter()
            .any(|u| u.contains("emulator-darwin_aarch64-35.4.9.zip")),
        "expected stable aarch64 emulator URL, got {urls:?}"
    );
    assert!(
        !urls.iter().any(|u| u.contains("canary")),
        "canary archive must not be downloaded"
    );

    // Verify AVD .ini and config.ini synthesis.
    let avd_ini = std::fs::read_to_string(avd_home.join("Podra_Pixel_9_API_35.ini"))
        .expect("AVD .ini missing");
    assert!(avd_ini.contains("target=android-35"));
    assert!(avd_ini.contains("Podra_Pixel_9_API_35.avd"));

    let config_ini =
        std::fs::read_to_string(avd_home.join("Podra_Pixel_9_API_35.avd").join("config.ini"))
            .expect("AVD config.ini missing");
    assert!(config_ini.contains("abi.type=arm64-v8a"));
    assert!(config_ini.contains("cpu.arch=arm64"));
    assert!(config_ini.contains("hw.gpu.enabled=yes"));
    assert!(config_ini.contains("fastboot.forceFastBoot=yes"));
    assert!(config_ini.contains("image.sysdir.1=system-images/android-35/google_apis/arm64-v8a/"));

    // Verify progress stream emitted expected lifecycle stages.
    let mut stages = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        stages.push(ev);
    }
    assert!(
        stages
            .iter()
            .any(|s| matches!(s, BootstrapProgress::FetchingManifest { .. }))
    );
    assert!(
        stages
            .iter()
            .any(|s| matches!(s, BootstrapProgress::VerifyingChecksum { .. }))
    );
    assert!(
        stages
            .iter()
            .any(|s| matches!(s, BootstrapProgress::SynthesizingAvd { .. }))
    );
    assert!(
        stages
            .iter()
            .any(|s| matches!(s, BootstrapProgress::Ready { .. }))
    );

    // Idempotent second call performs ZERO fetches (even with EulaConsent::Pending!).
    let fetches_before = fetcher.total_fetches();
    let (tx2, _rx2) = mpsc::channel(32);
    let ready2 = bootstrap
        .ensure_ready(default_arm64_spec(), EulaConsent::Pending, tx2)
        .await
        .expect("second ensure_ready should be idempotent");
    assert!(ready2.adopted_existing);
    assert_eq!(fetcher.total_fetches(), fetches_before);
}

#[tokio::test]
async fn adopts_existing_valid_android_home_with_zero_downloads() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let existing_sdk = dir.path().join("existing-android-sdk");
    let podra_sdk = dir.path().join("podra-sdk");
    let avd_home = dir.path().join("avd");

    std::fs::create_dir_all(existing_sdk.join("emulator")).expect("mkdir emulator");
    std::fs::create_dir_all(existing_sdk.join("platform-tools")).expect("mkdir pt");
    std::fs::create_dir_all(existing_sdk.join("system-images/android-35/google_apis/arm64-v8a"))
        .expect("mkdir sys-img");
    std::fs::write(existing_sdk.join("emulator/emulator"), b"bin").expect("write emu");
    std::fs::write(existing_sdk.join("platform-tools/adb"), b"bin").expect("write adb");
    std::fs::write(
        existing_sdk.join("system-images/android-35/google_apis/arm64-v8a/system.img"),
        b"img",
    )
    .expect("write img");

    // Empty fetcher that would fail if any network call were attempted.
    let fetcher = Arc::new(FixtureFetcher::new());
    let bootstrap = SdkBootstrap::new(Arc::clone(&fetcher))
        .with_sdk_root(podra_sdk.clone())
        .with_avd_home(avd_home.clone())
        .with_existing_android_home(Some(existing_sdk.clone()));

    let (tx, _rx) = mpsc::channel(32);
    let ready = bootstrap
        .ensure_ready(default_arm64_spec(), EulaConsent::Pending, tx)
        .await
        .expect("should adopt existing ANDROID_HOME");

    assert!(ready.adopted_existing);
    assert_eq!(ready.sdk_root, existing_sdk);
    assert_eq!(fetcher.total_fetches(), 0);
    assert!(!podra_sdk.exists());
    assert!(
        avd_home
            .join("Podra_Pixel_9_API_35.avd/config.ini")
            .is_file()
    );
}

#[tokio::test]
async fn rejects_sha1_and_sha256_checksum_mismatch_without_extracting() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let sdk_root = dir.path().join("sdk");
    let avd_home = dir.path().join("avd");

    let good_pt = make_zip(&[("platform-tools/adb", b"adb", Some(0o755))]);
    let corrupted_emu = make_zip(&[("emulator/emulator", b"tampered!", Some(0o755))]);
    let sys_img = make_zip(&[("arm64-v8a/system.img", b"img", Some(0o644))]);

    let repo_xml = build_repo_xml(
        &hex_sha1(&good_pt),
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
    );
    let sys_img_xml = build_sys_img_xml(&hex_sha1(&sys_img));

    let fetcher = Arc::new(
        FixtureFetcher::new()
            .with_text(REPO_URL, repo_xml)
            .with_text(SYS_IMG_URL, sys_img_xml)
            .with_bytes(
                "https://dl.google.com/android/repository/platform-tools_r35.0.2-darwin.zip",
                good_pt,
            )
            .with_bytes(
                "https://dl.google.com/android/repository/emulator-darwin_aarch64-35.4.9.zip",
                corrupted_emu,
            )
            .with_bytes(
                "https://dl.google.com/android/repository/sys-img/google_apis/arm64-v8a-35_r09.zip",
                sys_img,
            ),
    );

    let bootstrap = SdkBootstrap::new(fetcher)
        .with_sdk_root(sdk_root.clone())
        .with_avd_home(avd_home)
        .with_existing_android_home(None)
        .with_host_platform(HostOs::MacOs, HostArch::Arm64);

    let (tx, _rx) = mpsc::channel(32);
    let err = bootstrap
        .ensure_ready(default_arm64_spec(), EulaConsent::AcceptCurrent, tx)
        .await
        .expect_err("corrupted checksum must fail");

    assert!(matches!(
        err,
        PodraError::ChecksumMismatch { ref artifact, ref algorithm, .. }
        if artifact == "emulator" && algorithm == "sha256"
    ));
    assert!(!sdk_root.join("emulator").exists());
}

#[tokio::test]
async fn rejects_zip_path_traversal_and_escaping_symlinks() {
    let evil_cases: Vec<(&str, Vec<ZipEntry<'_>>)> = vec![
        (
            "parent_dir_traversal",
            vec![ZipEntry::File("../escape.txt", b"pwned", Some(0o644))],
        ),
        (
            "absolute_entry",
            vec![ZipEntry::File("/etc/pwned", b"pwned", Some(0o644))],
        ),
        (
            "windows_backslash_traversal",
            vec![ZipEntry::File(
                "platform-tools\\..\\..\\escape.txt",
                b"pwned",
                Some(0o644),
            )],
        ),
        (
            "escaping_symlink_top_dir",
            vec![ZipEntry::Symlink("platform-tools/link", "../escape")],
        ),
        (
            "escaping_symlink_deep",
            vec![ZipEntry::Symlink("platform-tools/sub/link", "../../escape")],
        ),
        (
            "symlink_chain_write",
            vec![
                ZipEntry::Symlink("platform-tools/sub/link", ".."),
                ZipEntry::File("platform-tools/sub/link/escape.txt", b"pwned", Some(0o644)),
            ],
        ),
    ];

    for (label, entries) in evil_cases {
        let dir = tempfile::tempdir().expect("tempdir failed");
        let sdk_root = dir.path().join("sdk");
        let avd_home = dir.path().join("avd");

        let evil_pt = make_zip_entries(&entries);
        let good_emu = make_zip(&[("emulator/emulator", b"emu", Some(0o755))]);
        let good_img = make_zip(&[("arm64-v8a/system.img", b"img", Some(0o644))]);

        let repo_xml = build_repo_xml(&hex_sha1(&evil_pt), &hex_sha256(&good_emu));
        let sys_img_xml = build_sys_img_xml(&hex_sha1(&good_img));

        let fetcher = Arc::new(
            FixtureFetcher::new()
                .with_text(REPO_URL, repo_xml)
                .with_text(SYS_IMG_URL, sys_img_xml)
                .with_bytes(
                    "https://dl.google.com/android/repository/platform-tools_r35.0.2-darwin.zip",
                    evil_pt,
                )
                .with_bytes(
                    "https://dl.google.com/android/repository/emulator-darwin_aarch64-35.4.9.zip",
                    good_emu,
                )
                .with_bytes(
                    "https://dl.google.com/android/repository/sys-img/google_apis/arm64-v8a-35_r09.zip",
                    good_img,
                ),
        );

        let bootstrap = SdkBootstrap::new(fetcher)
            .with_sdk_root(sdk_root.clone())
            .with_avd_home(avd_home)
            .with_existing_android_home(None)
            .with_host_platform(HostOs::MacOs, HostArch::Arm64);

        let (tx, _rx) = mpsc::channel(32);
        let err = bootstrap
            .ensure_ready(default_arm64_spec(), EulaConsent::AcceptCurrent, tx)
            .await
            .expect_err(&format!("case `{label}` must be rejected"));

        assert!(
            matches!(err, PodraError::InvalidArchivePath { .. }),
            "case `{label}`: expected InvalidArchivePath, got {err:?}"
        );
        assert!(
            !dir.path().join("escape.txt").exists(),
            "case `{label}` wrote outside sdk_root!"
        );
        assert!(
            !sdk_root.join("platform-tools").exists(),
            "case `{label}` must not commit partial extraction"
        );
    }
}

#[tokio::test]
async fn doctor_reports_sdk_xcode_ram_and_daemon_readiness_accurately() {
    let dir = tempfile::tempdir().expect("tempdir failed");
    let sdk_root = dir.path().join("sdk");
    let fake_xcode = dir.path().join("Xcode.app");
    let socket_path = dir.path().join("daemon.sock");

    // 1. Missing everything + low RAM -> not ready with clear issues.
    let low_ram = Arc::new(FakeMemoryProbe::new(2 * GIB));
    let bootstrap_unready = SdkBootstrap::new(FixtureFetcher::new())
        .with_sdk_root(sdk_root.clone())
        .with_existing_android_home(None)
        .with_socket_path(socket_path.clone())
        .with_host_platform(HostOs::MacOs, HostArch::Arm64)
        .with_memory_probe(low_ram)
        .with_xcode_candidates(vec![fake_xcode.clone()]);

    let report = bootstrap_unready.doctor();
    assert!(!report.ready);
    assert!(!report.xcode_ready);
    assert!(!report.ram_sufficient);
    assert!(!report.daemon_running);
    assert!(report.emulator_binary.is_none());
    assert!(report.adb_binary.is_none());
    assert_eq!(report.issues.len(), 4);

    // 2. Populate SDK binaries, fake Xcode dir, sufficient RAM, and start real DaemonServer.
    std::fs::create_dir_all(sdk_root.join("emulator")).expect("mkdir emulator");
    std::fs::create_dir_all(sdk_root.join("platform-tools")).expect("mkdir pt");
    std::fs::write(sdk_root.join("emulator/emulator"), b"emu").expect("write emu");
    std::fs::write(sdk_root.join("platform-tools/adb"), b"adb").expect("write adb");
    std::fs::create_dir_all(&fake_xcode).expect("mkdir xcode");

    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));
    let daemon = DaemonServer::bind(socket_path.clone(), fleet)
        .expect("bind daemon")
        .spawn();

    let bootstrap_ready = SdkBootstrap::new(FixtureFetcher::new())
        .with_sdk_root(sdk_root)
        .with_existing_android_home(None)
        .with_socket_path(socket_path)
        .with_host_platform(HostOs::MacOs, HostArch::Arm64)
        .with_memory_probe(Arc::new(FakeMemoryProbe::new(16 * GIB)))
        .with_xcode_candidates(vec![PathBuf::from("/nonexistent"), fake_xcode]);

    let report2 = bootstrap_ready.doctor();
    assert!(report2.ready, "issues: {:?}", report2.issues);
    assert!(report2.xcode_ready);
    assert!(report2.ram_sufficient);
    assert!(report2.daemon_running);
    assert!(report2.emulator_binary.is_some());
    assert!(report2.adb_binary.is_some());
    assert!(report2.issues.is_empty());

    daemon.shutdown().await.expect("shutdown daemon");
}
