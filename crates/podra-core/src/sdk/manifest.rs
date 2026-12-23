use std::collections::HashMap;

use roxmltree::{Document, Node};
use sha2::{Digest, Sha256};

use crate::error::PodraError;
use crate::sdk::{HostArch, HostOs};

pub(super) const DEFAULT_LICENSE_URL: &str = "https://developer.android.com/studio/terms";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChecksumAlgorithm {
    Sha1,
    Sha256,
}

impl ChecksumAlgorithm {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Sha1 => "sha1",
            Self::Sha256 => "sha256",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SelectedPackage {
    pub path: String,
    pub archive_url: String,
    pub checksum_alg: ChecksumAlgorithm,
    pub checksum_hex: String,
    pub license_id: String,
    pub license_sha256: String,
    pub license_url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PackageRevision {
    major: u32,
    minor: u32,
    micro: u32,
    /// `true` for non-preview releases so stable outranks preview at equal major.minor.micro.
    is_final: bool,
    preview: u32,
}

/// Computes the deterministic SHA-256 hex digest of normalized Google SDK license text.
#[must_use]
pub fn compute_license_sha256(license_text: &str) -> String {
    let normalized = license_text.replace("\r\n", "\n");
    let trimmed = normalized.trim();
    let digest = Sha256::digest(trimmed.as_bytes());
    hex_encode(&digest)
}

pub(super) fn hex_encode(bytes: &[u8]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(LUT[usize::from(b >> 4)] as char);
        out.push(LUT[usize::from(b & 0x0f)] as char);
    }
    out
}

pub(super) fn select_package(
    xml: &str,
    manifest_url: &str,
    package_path: &str,
    host_os: HostOs,
    host_arch: HostArch,
) -> Result<SelectedPackage, PodraError> {
    let doc = Document::parse(xml).map_err(|err| PodraError::SdkBootstrap {
        message: format!("failed to parse SDK XML manifest `{manifest_url}`: {err}"),
    })?;

    let mut licenses: HashMap<String, String> = HashMap::new();
    for node in doc.descendants().filter(|n| n.has_tag_name("license")) {
        if let Some(id) = node.attribute("id") {
            let text = collect_text(node);
            licenses.insert(id.to_owned(), text);
        }
    }

    let mut best: Option<(u8, u8, PackageRevision, SelectedPackage)> = None;

    for pkg in doc
        .descendants()
        .filter(|n| n.has_tag_name("remotePackage"))
    {
        if pkg.attribute("path") != Some(package_path) {
            continue;
        }

        let channel_priority = parse_channel_priority(pkg);
        let revision = parse_revision(pkg);
        let license_id = pkg
            .children()
            .find(|c| c.has_tag_name("uses-license"))
            .and_then(|c| c.attribute("ref"))
            .ok_or_else(|| PodraError::SdkBootstrap {
                message: format!(
                    "SDK package `{package_path}` in `{manifest_url}` is missing <uses-license>"
                ),
            })?;

        let license_text = licenses
            .get(license_id)
            .ok_or_else(|| PodraError::SdkBootstrap {
                message: format!(
                    "SDK package `{package_path}` references unknown license `{license_id}`"
                ),
            })?;
        let license_sha256 = compute_license_sha256(license_text);

        let Some(archives_node) = pkg.children().find(|c| c.has_tag_name("archives")) else {
            continue;
        };

        for archive in archives_node
            .children()
            .filter(|c| c.has_tag_name("archive"))
        {
            let Some(specificity) = match_host_archive(archive, host_os, host_arch) else {
                continue;
            };
            let Some(complete) = archive.children().find(|c| c.has_tag_name("complete")) else {
                continue;
            };

            let raw_url = child_text(complete, "url")
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| PodraError::SdkBootstrap {
                    message: format!("SDK package `{package_path}` archive is missing <url>"),
                })?;

            let checksum_node = complete
                .children()
                .find(|c| c.has_tag_name("checksum"))
                .ok_or_else(|| PodraError::SdkBootstrap {
                    message: format!("SDK package `{package_path}` archive is missing <checksum>"),
                })?;

            let checksum_hex = collect_text(checksum_node).trim().to_ascii_lowercase();
            let checksum_alg = parse_checksum_algorithm(
                checksum_node.attribute("type"),
                &checksum_hex,
                package_path,
            )?;

            let archive_url = resolve_url(manifest_url, raw_url);
            let candidate = SelectedPackage {
                path: package_path.to_owned(),
                archive_url,
                checksum_alg,
                checksum_hex,
                license_id: license_id.to_owned(),
                license_sha256: license_sha256.clone(),
                license_url: DEFAULT_LICENSE_URL.to_owned(),
            };

            let candidate_key = (channel_priority, specificity, revision);
            let replace = match &best {
                None => true,
                Some((best_ch, best_spec, best_rev, _)) => {
                    candidate_key > (*best_ch, *best_spec, *best_rev)
                }
            };
            if replace {
                best = Some((channel_priority, specificity, revision, candidate));
            }
        }
    }

    best.map(|(_, _, _, pkg)| pkg)
        .ok_or_else(|| PodraError::SdkBootstrap {
            message: format!(
                "no compatible archive found for package `{package_path}` on {host_os:?}/{host_arch:?} in `{manifest_url}`"
            ),
        })
}

fn collect_text(node: Node<'_, '_>) -> String {
    let mut buf = String::new();
    for descendant in node.descendants() {
        if descendant.is_text()
            && let Some(t) = descendant.text()
        {
            buf.push_str(t);
        }
    }
    buf
}

fn child_text<'a>(node: Node<'a, 'a>, tag: &str) -> Option<&'a str> {
    node.children()
        .find(|c| c.has_tag_name(tag))
        .and_then(|c| c.text())
}

/// Higher score is better: channel-0 (Stable) > channel-1 (Beta) > channel-2 (Dev) > channel-3 (Canary).
fn parse_channel_priority(pkg: Node<'_, '_>) -> u8 {
    let channel_ref = pkg
        .children()
        .find(|c| c.has_tag_name("channelRef"))
        .and_then(|c| c.attribute("ref"))
        .unwrap_or("channel-0");
    match channel_ref {
        "channel-0" => 4,
        "channel-1" => 3,
        "channel-2" => 2,
        "channel-3" => 1,
        _ => 0,
    }
}

fn parse_revision(pkg: Node<'_, '_>) -> PackageRevision {
    let Some(rev) = pkg.children().find(|c| c.has_tag_name("revision")) else {
        return PackageRevision {
            major: 0,
            minor: 0,
            micro: 0,
            is_final: true,
            preview: 0,
        };
    };
    let parse_u32 = |name: &str| {
        child_text(rev, name)
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(0)
    };
    let preview_opt = child_text(rev, "preview").and_then(|s| s.trim().parse::<u32>().ok());
    PackageRevision {
        major: parse_u32("major"),
        minor: parse_u32("minor"),
        micro: parse_u32("micro"),
        is_final: preview_opt.is_none(),
        preview: preview_opt.unwrap_or(0),
    }
}

fn match_host_archive(
    archive: Node<'_, '_>,
    target_os: HostOs,
    target_arch: HostArch,
) -> Option<u8> {
    let os_tag = child_text(archive, "host-os")
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let arch_tag = child_text(archive, "host-arch")
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let os_matched = match os_tag {
        None => None,
        Some(raw) => {
            if matches_os(raw, target_os) {
                Some(true)
            } else {
                return None;
            }
        }
    };

    let arch_matched = match arch_tag {
        None => None,
        Some(raw) => {
            if matches_arch(raw, target_arch) {
                Some(true)
            } else {
                return None;
            }
        }
    };

    match (os_matched, arch_matched) {
        (Some(true), Some(true)) => Some(3),
        (Some(true), None) => Some(2),
        (None, Some(true)) => Some(2),
        (None, None) => Some(1),
        _ => None,
    }
}

fn matches_os(raw: &str, target: HostOs) -> bool {
    match target {
        HostOs::MacOs => raw.eq_ignore_ascii_case("macosx") || raw.eq_ignore_ascii_case("darwin"),
        HostOs::Linux => raw.eq_ignore_ascii_case("linux"),
        HostOs::Windows => raw.eq_ignore_ascii_case("windows"),
    }
}

fn matches_arch(raw: &str, target: HostArch) -> bool {
    match target {
        HostArch::Arm64 => raw.eq_ignore_ascii_case("aarch64") || raw.eq_ignore_ascii_case("arm64"),
        HostArch::X86_64 => raw.eq_ignore_ascii_case("x64") || raw.eq_ignore_ascii_case("x86_64"),
    }
}

fn parse_checksum_algorithm(
    attr: Option<&str>,
    checksum_hex: &str,
    package_path: &str,
) -> Result<ChecksumAlgorithm, PodraError> {
    if !checksum_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(PodraError::SdkBootstrap {
            message: format!("invalid non-hex checksum for package `{package_path}`"),
        });
    }
    match attr.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("sha1" | "sha-1") => Ok(ChecksumAlgorithm::Sha1),
        Some("sha256" | "sha-256") => Ok(ChecksumAlgorithm::Sha256),
        Some(other) => Err(PodraError::SdkBootstrap {
            message: format!("unsupported checksum algorithm `{other}` for `{package_path}`"),
        }),
        None => match checksum_hex.len() {
            40 => Ok(ChecksumAlgorithm::Sha1),
            64 => Ok(ChecksumAlgorithm::Sha256),
            len => Err(PodraError::SdkBootstrap {
                message: format!(
                    "cannot infer checksum algorithm from {len}-char digest for `{package_path}`"
                ),
            }),
        },
    }
}

fn resolve_url(manifest_url: &str, archive_url: &str) -> String {
    if archive_url.starts_with("https://") || archive_url.starts_with("http://") {
        return archive_url.to_owned();
    }
    match manifest_url.rfind('/') {
        Some(idx) => format!("{}{}", &manifest_url[..=idx], archive_url),
        None => archive_url.to_owned(),
    }
}
