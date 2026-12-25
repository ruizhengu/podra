mod archive;
mod avd;
mod doctor;
mod manifest;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::config::{FleetConfig, MemoryProbe, SystemMemoryProbe};
use crate::error::PodraError;
use crate::sdk::archive::{extract_zip_atomic, verify_checksum};
use crate::sdk::avd::synthesize_avd;
use crate::sdk::doctor::{
    DoctorInput, adb_bin_path, emulator_bin_path, has_valid_system_image, run_doctor,
    system_image_dir,
};
use crate::sdk::manifest::{SelectedPackage, select_package};

pub use manifest::compute_license_sha256;

const DEFAULT_REPO_MANIFEST_URL: &str =
    "https://dl.google.com/android/repository/repository2-3.xml";
const DEFAULT_SYS_IMG_BASE_URL: &str = "https://dl.google.com/android/repository/sys-img";

/// Target host operating system for Android SDK manifest archive selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostOs {
    MacOs,
    Linux,
    Windows,
}

impl HostOs {
    #[must_use]
    pub const fn current() -> Self {
        #[cfg(target_os = "macos")]
        {
            Self::MacOs
        }
        #[cfg(target_os = "linux")]
        {
            Self::Linux
        }
        #[cfg(target_os = "windows")]
        {
            Self::Windows
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        {
            Self::Linux
        }
    }
}

/// Target host CPU architecture for Android SDK manifest archive selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostArch {
    Arm64,
    X86_64,
}

impl HostArch {
    #[must_use]
    pub const fn current() -> Self {
        #[cfg(target_arch = "aarch64")]
        {
            Self::Arm64
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            Self::X86_64
        }
    }

    #[must_use]
    pub const fn default_android_abi(self) -> &'static str {
        match self {
            Self::Arm64 => "arm64-v8a",
            Self::X86_64 => "x86_64",
        }
    }
}

/// Requested Android SDK + golden AVD configuration for [`SdkBootstrap::ensure_ready`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SdkSpec {
    pub api_level: u32,
    pub tag: String,
    pub abi: String,
    pub avd_name: String,
}

impl Default for SdkSpec {
    fn default() -> Self {
        let api_level = 35;
        let abi = HostArch::current().default_android_abi().to_owned();
        Self {
            api_level,
            tag: "google_apis".to_owned(),
            abi,
            avd_name: format!("Podra_Pixel_9_API_{api_level}"),
        }
    }
}

impl SdkSpec {
    #[must_use]
    pub fn system_image_package_path(&self) -> String {
        format!(
            "system-images;android-{};{};{}",
            self.api_level, self.tag, self.abi
        )
    }

    #[must_use]
    pub fn default_sys_img_manifest_url(&self) -> String {
        format!("{DEFAULT_SYS_IMG_BASE_URL}/{}/sys-img2-3.xml", self.tag)
    }
}

/// Explicit Google Android SDK EULA consent state passed to [`SdkBootstrap::ensure_ready`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum EulaConsent {
    /// License has not been accepted; fail with [`PodraError::EulaConsentRequired`] before writing files.
    Pending,
    /// Caller verified and accepted a specific license SHA-256 digest.
    Accepted { license_sha256: String },
    /// Caller explicitly opted in (e.g., `podra bootstrap --accept-eula`) to accept the official license.
    AcceptCurrent,
}

/// Streaming progress updates emitted during [`SdkBootstrap::ensure_ready`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub enum BootstrapProgress {
    CheckingExistingSdk,
    AdoptedExistingSdk {
        sdk_root: PathBuf,
    },
    FetchingManifest {
        name: String,
        url: String,
    },
    DownloadingComponent {
        component: String,
        downloaded_bytes: u64,
        total_bytes: Option<u64>,
    },
    VerifyingChecksum {
        component: String,
        algorithm: String,
    },
    ExtractingComponent {
        component: String,
    },
    SynthesizingAvd {
        avd_name: String,
        avd_dir: PathBuf,
    },
    Ready {
        sdk_root: PathBuf,
        avd_name: String,
    },
}

/// Verified, ready-to-use zero-JDK Android SDK and base AVD paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadySdk {
    pub sdk_root: PathBuf,
    pub avd_home: PathBuf,
    pub emulator_bin: PathBuf,
    pub adb_bin: PathBuf,
    pub system_image_dir: PathBuf,
    pub avd_name: String,
    pub api_level: u32,
    pub abi: String,
    pub adopted_existing: bool,
}

/// Host readiness diagnostics returned by [`SdkBootstrap::doctor`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_android_home: Option<PathBuf>,
    pub podra_sdk_root: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_sdk_root: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emulator_binary: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adb_binary: Option<PathBuf>,
    pub xcode_ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xcode_developer_dir: Option<PathBuf>,
    pub available_ram_bytes: u64,
    pub recommended_min_ram_bytes: u64,
    pub ram_sufficient: bool,
    pub daemon_socket_path: PathBuf,
    pub daemon_running: bool,
    #[serde(default)]
    pub issues: Vec<String>,
    pub ready: bool,
}

/// Seam for fetching remote Android SDK XML manifests and binary ZIP archives.
#[async_trait]
pub trait ArtifactFetcher: Send + Sync {
    async fn fetch_text(&self, url: &str) -> Result<String, PodraError>;

    async fn fetch_bytes(
        &self,
        url: &str,
        on_progress: &(dyn Fn(u64, Option<u64>) + Send + Sync),
    ) -> Result<Vec<u8>, PodraError>;
}

#[async_trait]
impl<F: ArtifactFetcher + ?Sized> ArtifactFetcher for Arc<F> {
    async fn fetch_text(&self, url: &str) -> Result<String, PodraError> {
        self.as_ref().fetch_text(url).await
    }

    async fn fetch_bytes(
        &self,
        url: &str,
        on_progress: &(dyn Fn(u64, Option<u64>) + Send + Sync),
    ) -> Result<Vec<u8>, PodraError> {
        self.as_ref().fetch_bytes(url, on_progress).await
    }
}

/// Production HTTP [`ArtifactFetcher`] backed by `reqwest`.
#[derive(Debug, Clone)]
pub struct ReqwestFetcher {
    client: reqwest::Client,
}

impl Default for ReqwestFetcher {
    fn default() -> Self {
        Self::new()
    }
}

impl ReqwestFetcher {
    #[must_use]
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .user_agent(concat!("podra/", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { client }
    }
}

#[async_trait]
impl ArtifactFetcher for ReqwestFetcher {
    async fn fetch_text(&self, url: &str) -> Result<String, PodraError> {
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("HTTP request failed for `{url}`: {err}"),
            })?
            .error_for_status()
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("HTTP error fetching `{url}`: {err}"),
            })?;

        resp.text().await.map_err(|err| PodraError::SdkBootstrap {
            message: format!("failed to read text body from `{url}`: {err}"),
        })
    }

    async fn fetch_bytes(
        &self,
        url: &str,
        on_progress: &(dyn Fn(u64, Option<u64>) + Send + Sync),
    ) -> Result<Vec<u8>, PodraError> {
        let mut resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("HTTP request failed for `{url}`: {err}"),
            })?
            .error_for_status()
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("HTTP error fetching `{url}`: {err}"),
            })?;

        let total = resp.content_length();
        let mut bytes = Vec::new();
        if let Some(len) = total
            && let Ok(cap) = usize::try_from(len)
        {
            bytes.reserve(cap.min(64 * 1024 * 1024));
        }

        let mut downloaded: u64 = 0;
        while let Some(chunk) = resp.chunk().await.map_err(|err| PodraError::SdkBootstrap {
            message: format!("failed to stream response body from `{url}`: {err}"),
        })? {
            bytes.extend_from_slice(&chunk);
            downloaded = downloaded.saturating_add(chunk.len() as u64);
            on_progress(downloaded, total);
        }
        Ok(bytes)
    }
}

/// Deep module providing zero-JDK Android SDK bootstrap, existing-SDK adoption,
/// EULA enforcement, checksum-verified atomic extraction, AVD synthesis, and host diagnostics.
pub struct SdkBootstrap<F: ArtifactFetcher = ReqwestFetcher> {
    fetcher: F,
    sdk_root: PathBuf,
    avd_home: PathBuf,
    existing_android_home: Option<PathBuf>,
    socket_path: PathBuf,
    host_os: HostOs,
    host_arch: HostArch,
    memory_probe: Arc<dyn MemoryProbe>,
    repo_manifest_url: String,
    sys_img_manifest_url: Option<String>,
    xcode_candidates: Vec<PathBuf>,
}

impl SdkBootstrap<ReqwestFetcher> {
    /// Creates a production [`SdkBootstrap`] backed by `reqwest`, reading standard host paths.
    #[must_use]
    pub fn with_reqwest() -> Self {
        Self::new(ReqwestFetcher::new())
    }
}

impl<F: ArtifactFetcher> SdkBootstrap<F> {
    /// Creates an [`SdkBootstrap`] with an injected [`ArtifactFetcher`].
    #[must_use]
    pub fn new(fetcher: F) -> Self {
        let podra_dir = default_podra_dir();
        let existing_android_home = detect_env_android_home();
        let xcode_candidates = default_xcode_candidates();
        Self {
            fetcher,
            sdk_root: podra_dir.join("sdk"),
            avd_home: podra_dir.join("avd"),
            existing_android_home,
            socket_path: FleetConfig::default().socket_path,
            host_os: HostOs::current(),
            host_arch: HostArch::current(),
            memory_probe: Arc::new(SystemMemoryProbe),
            repo_manifest_url: DEFAULT_REPO_MANIFEST_URL.to_owned(),
            sys_img_manifest_url: None,
            xcode_candidates,
        }
    }

    #[must_use]
    pub fn with_sdk_root(mut self, sdk_root: PathBuf) -> Self {
        self.sdk_root = sdk_root;
        self
    }

    #[must_use]
    pub fn with_avd_home(mut self, avd_home: PathBuf) -> Self {
        self.avd_home = avd_home;
        self
    }

    #[must_use]
    pub fn with_existing_android_home(mut self, path: Option<PathBuf>) -> Self {
        self.existing_android_home = path;
        self
    }

    #[must_use]
    pub fn with_socket_path(mut self, socket_path: PathBuf) -> Self {
        self.socket_path = socket_path;
        self
    }

    #[must_use]
    pub fn with_host_platform(mut self, host_os: HostOs, host_arch: HostArch) -> Self {
        self.host_os = host_os;
        self.host_arch = host_arch;
        self
    }

    #[must_use]
    pub fn with_memory_probe(mut self, memory_probe: Arc<dyn MemoryProbe>) -> Self {
        self.memory_probe = memory_probe;
        self
    }

    #[must_use]
    pub fn with_repo_manifest_url(mut self, url: impl Into<String>) -> Self {
        self.repo_manifest_url = url.into();
        self
    }

    #[must_use]
    pub fn with_sys_img_manifest_url(mut self, url: impl Into<String>) -> Self {
        self.sys_img_manifest_url = Some(url.into());
        self
    }

    #[must_use]
    pub fn with_xcode_candidates(mut self, candidates: Vec<PathBuf>) -> Self {
        self.xcode_candidates = candidates;
        self
    }

    /// Inspects local Android SDK installations, Xcode/Metal readiness, host RAM, and daemon status.
    #[must_use]
    pub fn doctor(&self) -> DiagnosticReport {
        run_doctor(DoctorInput {
            existing_android_home: self.existing_android_home.as_deref(),
            podra_sdk_root: &self.sdk_root,
            socket_path: &self.socket_path,
            xcode_candidates: &self.xcode_candidates,
            host_os: self.host_os,
            memory_probe: self.memory_probe.as_ref(),
        })
    }

    /// Ensures a zero-JDK Android SDK and base AVD matching `spec` are ready on disk.
    ///
    /// - Adopts an already-valid `ANDROID_HOME` or `~/.podra/sdk` with zero downloads.
    /// - Enforces explicit Google EULA consent before downloading or writing any files.
    /// - Verifies SHA-1/SHA-256 archive checksums and extracts atomically with path-traversal protection.
    /// - Synthesizes base golden AVD `.ini` / `config.ini` files without `avdmanager` or Java.
    pub async fn ensure_ready(
        &self,
        spec: SdkSpec,
        consent: EulaConsent,
        progress: mpsc::Sender<BootstrapProgress>,
    ) -> Result<ReadySdk, PodraError> {
        let _ = progress.send(BootstrapProgress::CheckingExistingSdk).await;

        // 1. Idempotent adoption of existing valid ANDROID_HOME / ANDROID_SDK_ROOT or `~/.podra/sdk`.
        for candidate in self
            .existing_android_home
            .iter()
            .chain(std::iter::once(&self.sdk_root))
        {
            if is_sdk_complete(candidate, &spec) {
                let _ = progress
                    .send(BootstrapProgress::AdoptedExistingSdk {
                        sdk_root: candidate.clone(),
                    })
                    .await;
                let avd_dir = synthesize_avd(&self.avd_home, &spec)?;
                let _ = progress
                    .send(BootstrapProgress::SynthesizingAvd {
                        avd_name: spec.avd_name.clone(),
                        avd_dir,
                    })
                    .await;
                let ready = build_ready_sdk(candidate.clone(), self.avd_home.clone(), &spec, true);
                let _ = progress
                    .send(BootstrapProgress::Ready {
                        sdk_root: ready.sdk_root.clone(),
                        avd_name: ready.avd_name.clone(),
                    })
                    .await;
                return Ok(ready);
            }
        }

        // 3. Determine which minimal components are missing in `self.sdk_root`.
        let need_platform_tools = !adb_bin_path(&self.sdk_root).is_file();
        let need_emulator = !emulator_bin_path(&self.sdk_root).is_file();
        let sys_img_target = system_image_dir(&self.sdk_root, spec.api_level, &spec.tag, &spec.abi);
        let need_sys_img = !has_valid_system_image(&sys_img_target);

        let mut planned: Vec<DownloadPlan> = Vec::new();

        if need_platform_tools || need_emulator {
            let _ = progress
                .send(BootstrapProgress::FetchingManifest {
                    name: "repository2-3.xml".to_owned(),
                    url: self.repo_manifest_url.clone(),
                })
                .await;
            let repo_xml = self.fetcher.fetch_text(&self.repo_manifest_url).await?;

            if need_platform_tools {
                let pkg = select_package(
                    &repo_xml,
                    &self.repo_manifest_url,
                    "platform-tools",
                    self.host_os,
                    self.host_arch,
                )?;
                planned.push(DownloadPlan {
                    component: "platform-tools".to_owned(),
                    package: pkg,
                    target_dir: self.sdk_root.join("platform-tools"),
                    expected_top_dir: "platform-tools".to_owned(),
                    executables: vec!["adb"],
                });
            }

            if need_emulator {
                let pkg = select_package(
                    &repo_xml,
                    &self.repo_manifest_url,
                    "emulator",
                    self.host_os,
                    self.host_arch,
                )?;
                planned.push(DownloadPlan {
                    component: "emulator".to_owned(),
                    package: pkg,
                    target_dir: self.sdk_root.join("emulator"),
                    expected_top_dir: "emulator".to_owned(),
                    executables: vec!["emulator"],
                });
            }
        }

        if need_sys_img {
            let sys_img_url = self
                .sys_img_manifest_url
                .clone()
                .unwrap_or_else(|| spec.default_sys_img_manifest_url());
            let _ = progress
                .send(BootstrapProgress::FetchingManifest {
                    name: "sys-img2-3.xml".to_owned(),
                    url: sys_img_url.clone(),
                })
                .await;
            let sys_img_xml = self.fetcher.fetch_text(&sys_img_url).await?;
            let pkg_path = spec.system_image_package_path();
            let pkg = select_package(
                &sys_img_xml,
                &sys_img_url,
                &pkg_path,
                self.host_os,
                self.host_arch,
            )?;
            planned.push(DownloadPlan {
                component: pkg_path,
                package: pkg,
                target_dir: sys_img_target,
                expected_top_dir: spec.abi.clone(),
                executables: Vec::new(),
            });
        }

        // 4. Enforce EULA consent across EVERY required component BEFORE downloading archives
        //    or creating any directories/files on disk.
        for item in &planned {
            verify_eula_consent(&consent, &item.package)?;
        }

        // 5. Download, verify checksum, and extract each component atomically.
        let staging_parent = self.sdk_root.join(".staging");
        for item in planned {
            let comp_name = item.component.clone();
            let progress_tx = progress.clone();
            let bytes = self
                .fetcher
                .fetch_bytes(&item.package.archive_url, &|downloaded, total| {
                    let _ = progress_tx.try_send(BootstrapProgress::DownloadingComponent {
                        component: comp_name.clone(),
                        downloaded_bytes: downloaded,
                        total_bytes: total,
                    });
                })
                .await?;

            let _ = progress
                .send(BootstrapProgress::VerifyingChecksum {
                    component: item.component.clone(),
                    algorithm: item.package.checksum_alg.as_str().to_owned(),
                })
                .await;
            let checksum_component = item.component.clone();
            let checksum_alg = item.package.checksum_alg;
            let checksum_hex = item.package.checksum_hex.clone();
            let bytes = tokio::task::spawn_blocking(move || {
                verify_checksum(&checksum_component, &bytes, checksum_alg, &checksum_hex)?;
                Ok::<Vec<u8>, PodraError>(bytes)
            })
            .await
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("checksum verification task failed: {err}"),
            })??;

            let _ = progress
                .send(BootstrapProgress::ExtractingComponent {
                    component: item.component.clone(),
                })
                .await;
            let extract_component = item.component.clone();
            let target_dir = item.target_dir.clone();
            let staging_dir = staging_parent.clone();
            let expected_top_dir = item.expected_top_dir.clone();
            let executables = item.executables.clone();
            tokio::task::spawn_blocking(move || {
                extract_zip_atomic(
                    &extract_component,
                    &bytes,
                    &target_dir,
                    &staging_dir,
                    &expected_top_dir,
                    &executables,
                )
            })
            .await
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("archive extraction task failed: {err}"),
            })??;
        }

        // Best-effort cleanup of empty staging parent directory.
        let _ = std::fs::remove_dir(&staging_parent);

        // 6. Synthesize zero-JDK golden AVD configuration files.
        let avd_dir = synthesize_avd(&self.avd_home, &spec)?;
        let _ = progress
            .send(BootstrapProgress::SynthesizingAvd {
                avd_name: spec.avd_name.clone(),
                avd_dir,
            })
            .await;

        let ready = build_ready_sdk(self.sdk_root.clone(), self.avd_home.clone(), &spec, false);
        let _ = progress
            .send(BootstrapProgress::Ready {
                sdk_root: ready.sdk_root.clone(),
                avd_name: ready.avd_name.clone(),
            })
            .await;

        Ok(ready)
    }
}

struct DownloadPlan {
    component: String,
    package: SelectedPackage,
    target_dir: PathBuf,
    expected_top_dir: String,
    executables: Vec<&'static str>,
}

fn verify_eula_consent(consent: &EulaConsent, pkg: &SelectedPackage) -> Result<(), PodraError> {
    match consent {
        EulaConsent::Pending => Err(PodraError::EulaConsentRequired {
            license_id: pkg.license_id.clone(),
            license_url: pkg.license_url.clone(),
            license_sha256: pkg.license_sha256.clone(),
            reason: "license acceptance is pending".to_owned(),
        }),
        EulaConsent::Accepted { license_sha256 } => {
            if license_sha256.eq_ignore_ascii_case(&pkg.license_sha256) {
                Ok(())
            } else {
                Err(PodraError::EulaConsentRequired {
                    license_id: pkg.license_id.clone(),
                    license_url: pkg.license_url.clone(),
                    license_sha256: pkg.license_sha256.clone(),
                    reason: format!(
                        "accepted license hash `{license_sha256}` does not match manifest license hash"
                    ),
                })
            }
        }
        EulaConsent::AcceptCurrent => Ok(()),
    }
}

fn is_sdk_complete(sdk_root: &Path, spec: &SdkSpec) -> bool {
    emulator_bin_path(sdk_root).is_file()
        && adb_bin_path(sdk_root).is_file()
        && has_valid_system_image(&system_image_dir(
            sdk_root,
            spec.api_level,
            &spec.tag,
            &spec.abi,
        ))
}

fn build_ready_sdk(
    sdk_root: PathBuf,
    avd_home: PathBuf,
    spec: &SdkSpec,
    adopted_existing: bool,
) -> ReadySdk {
    let emulator_bin = emulator_bin_path(&sdk_root);
    let adb_bin = adb_bin_path(&sdk_root);
    let sys_img = system_image_dir(&sdk_root, spec.api_level, &spec.tag, &spec.abi);
    ReadySdk {
        sdk_root,
        avd_home,
        emulator_bin,
        adb_bin,
        system_image_dir: sys_img,
        avd_name: spec.avd_name.clone(),
        api_level: spec.api_level,
        abi: spec.abi.clone(),
        adopted_existing,
    }
}

fn default_podra_dir() -> PathBuf {
    crate::config::default_podra_dir()
}

fn detect_env_android_home() -> Option<PathBuf> {
    std::env::var_os("ANDROID_HOME")
        .or_else(|| std::env::var_os("ANDROID_SDK_ROOT"))
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn default_xcode_candidates() -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(dev_dir) = std::env::var_os("DEVELOPER_DIR")
        && !dev_dir.is_empty()
    {
        candidates.push(PathBuf::from(dev_dir));
    }
    candidates.push(PathBuf::from("/Applications/Xcode.app"));
    candidates.push(PathBuf::from("/Applications/Xcode-beta.app"));
    candidates.push(PathBuf::from("/Library/Developer/CommandLineTools"));
    candidates
}
