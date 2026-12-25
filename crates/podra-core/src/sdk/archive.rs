use std::fs::{self, File};
use std::io::{self, Cursor, Read};
use std::path::{Component, Path, PathBuf};

use sha1::Sha1;
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zip::ZipArchive;

use crate::error::PodraError;
use crate::sdk::manifest::{ChecksumAlgorithm, hex_encode};

const MAX_ARCHIVE_ENTRIES: usize = 100_000;
const MAX_ARCHIVE_EXTRACTED_BYTES: u64 = 8 * 1024 * 1024 * 1024;

pub(super) fn verify_checksum(
    artifact: &str,
    bytes: &[u8],
    alg: ChecksumAlgorithm,
    expected_hex: &str,
) -> Result<(), PodraError> {
    let actual = match alg {
        ChecksumAlgorithm::Sha1 => hex_encode(&Sha1::digest(bytes)),
        ChecksumAlgorithm::Sha256 => hex_encode(&Sha256::digest(bytes)),
    };
    if !actual.eq_ignore_ascii_case(expected_hex) {
        return Err(PodraError::ChecksumMismatch {
            artifact: artifact.to_owned(),
            algorithm: alg.as_str().to_owned(),
            expected: expected_hex.to_ascii_lowercase(),
            actual,
        });
    }
    Ok(())
}

struct StagingGuard {
    dir: PathBuf,
    committed: bool,
}

impl StagingGuard {
    fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

/// Validates and extracts a ZIP archive atomically via a staging directory inside `staging_parent`,
/// then renames the verified tree into `target_dir`.
pub(super) fn extract_zip_atomic(
    archive_name: &str,
    zip_bytes: &[u8],
    target_dir: &Path,
    staging_parent: &Path,
    expected_top_dir: &str,
    executable_rel_paths: &[&str],
) -> Result<(), PodraError> {
    let mut archive =
        ZipArchive::new(Cursor::new(zip_bytes)).map_err(|err| PodraError::SdkBootstrap {
            message: format!("failed to open ZIP archive `{archive_name}`: {err}"),
        })?;

    if archive.len() > MAX_ARCHIVE_ENTRIES {
        return Err(PodraError::SdkBootstrap {
            message: format!(
                "ZIP archive `{archive_name}` has {} entries, exceeding limit {MAX_ARCHIVE_ENTRIES}",
                archive.len()
            ),
        });
    }

    // First pass: validate EVERY entry path before creating staging directories or writing bytes.
    let mut validated_paths = Vec::with_capacity(archive.len());
    for i in 0..archive.len() {
        let entry = archive
            .by_index(i)
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("failed to inspect entry {i} in `{archive_name}`: {err}"),
            })?;
        let rel = validate_archive_entry_path(archive_name, entry.name())?;
        validated_paths.push(rel);
    }

    fs::create_dir_all(staging_parent).map_err(|err| PodraError::SdkBootstrap {
        message: format!(
            "failed to create staging parent {}: {err}",
            staging_parent.display()
        ),
    })?;

    let stage_dir = staging_parent.join(format!(".stage-{}", Uuid::new_v4()));
    fs::create_dir_all(&stage_dir).map_err(|err| PodraError::SdkBootstrap {
        message: format!(
            "failed to create staging directory {}: {err}",
            stage_dir.display()
        ),
    })?;
    let mut guard = StagingGuard::new(stage_dir.clone());
    let mut total_extracted_bytes: u64 = 0;

    for (i, rel_path) in validated_paths.into_iter().enumerate() {
        let mut entry = archive
            .by_index(i)
            .map_err(|err| PodraError::SdkBootstrap {
                message: format!("failed to read entry {i} in `{archive_name}`: {err}"),
            })?;

        if rel_path.as_os_str().is_empty() {
            continue;
        }

        let dest = stage_dir.join(&rel_path);
        if entry.is_dir() {
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent).map_err(|err| PodraError::SdkBootstrap {
                    message: format!(
                        "failed to create parent directory {}: {err}",
                        parent.display()
                    ),
                })?;
                ensure_no_symlink_ancestors(archive_name, entry.name(), &stage_dir, parent)?;
            }
            if let Ok(meta) = fs::symlink_metadata(&dest)
                && meta.file_type().is_symlink()
            {
                return Err(PodraError::InvalidArchivePath {
                    archive: archive_name.to_owned(),
                    entry: entry.name().to_owned(),
                });
            }
            fs::create_dir_all(&dest).map_err(|err| PodraError::SdkBootstrap {
                message: format!(
                    "failed to create extracted directory {}: {err}",
                    dest.display()
                ),
            })?;
            continue;
        }

        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).map_err(|err| PodraError::SdkBootstrap {
                message: format!(
                    "failed to create parent directory {}: {err}",
                    parent.display()
                ),
            })?;
            ensure_no_symlink_ancestors(archive_name, entry.name(), &stage_dir, parent)?;
        }

        if let Ok(meta) = fs::symlink_metadata(&dest)
            && meta.file_type().is_symlink()
        {
            return Err(PodraError::InvalidArchivePath {
                archive: archive_name.to_owned(),
                entry: entry.name().to_owned(),
            });
        }

        let unix_mode = entry.unix_mode();
        if entry.is_symlink() || is_unix_symlink(unix_mode) {
            let mut target_buf = String::new();
            entry
                .read_to_string(&mut target_buf)
                .map_err(|err| PodraError::SdkBootstrap {
                    message: format!("failed to read symlink target in `{archive_name}`: {err}"),
                })?;
            validate_symlink_target(
                archive_name,
                entry.name(),
                &rel_path,
                expected_top_dir,
                &target_buf,
            )?;
            create_unix_symlink(Path::new(&target_buf), &dest)?;
            continue;
        }

        let remaining = MAX_ARCHIVE_EXTRACTED_BYTES.saturating_sub(total_extracted_bytes);
        let mut out = File::create(&dest).map_err(|err| PodraError::SdkBootstrap {
            message: format!("failed to create extracted file {}: {err}", dest.display()),
        })?;
        let mut bounded = entry.take(remaining.saturating_add(1));
        let written = io::copy(&mut bounded, &mut out).map_err(|err| PodraError::SdkBootstrap {
            message: format!(
                "failed to extract `{}` from `{archive_name}`: {err}",
                bounded.get_ref().name()
            ),
        })?;
        total_extracted_bytes = total_extracted_bytes.saturating_add(written);
        if total_extracted_bytes > MAX_ARCHIVE_EXTRACTED_BYTES {
            return Err(PodraError::SdkBootstrap {
                message: format!(
                    "ZIP archive `{archive_name}` exceeded maximum extracted size ({MAX_ARCHIVE_EXTRACTED_BYTES} bytes)"
                ),
            });
        }

        apply_unix_permissions(&dest, unix_mode)?;
    }

    let source_dir = resolve_extracted_root(&stage_dir, expected_top_dir)?;
    for rel_exec in executable_rel_paths {
        let bin_path = source_dir.join(rel_exec);
        if bin_path.is_file() {
            ensure_executable(&bin_path)?;
        }
    }

    if let Some(parent) = target_dir.parent() {
        fs::create_dir_all(parent).map_err(|err| PodraError::SdkBootstrap {
            message: format!(
                "failed to create target parent directory {}: {err}",
                parent.display()
            ),
        })?;
    }

    let backup_dir = if target_dir.exists() {
        let backup = staging_parent.join(format!(".backup-{}", Uuid::new_v4()));
        fs::rename(target_dir, &backup).map_err(|err| PodraError::SdkBootstrap {
            message: format!(
                "failed to back up existing directory {}: {err}",
                target_dir.display()
            ),
        })?;
        Some(backup)
    } else {
        None
    };

    if let Err(err) = fs::rename(&source_dir, target_dir) {
        if let Some(backup) = backup_dir {
            let _ = fs::rename(backup, target_dir);
        }
        return Err(PodraError::SdkBootstrap {
            message: format!(
                "failed to promote staged SDK directory {} to {}: {err}",
                source_dir.display(),
                target_dir.display()
            ),
        });
    }

    if let Some(backup) = backup_dir {
        let _ = fs::remove_dir_all(backup);
    }

    if source_dir == stage_dir {
        guard.commit();
    } else {
        // The nested top-level folder moved atomically; let StagingGuard remove the empty outer dir.
    }

    Ok(())
}

fn validate_archive_entry_path(archive_name: &str, raw: &str) -> Result<PathBuf, PodraError> {
    if raw.contains('\\') || raw.contains('\0') || raw.starts_with('/') {
        return Err(PodraError::InvalidArchivePath {
            archive: archive_name.to_owned(),
            entry: raw.to_owned(),
        });
    }

    let mut clean = PathBuf::new();
    for component in Path::new(raw).components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(PodraError::InvalidArchivePath {
                    archive: archive_name.to_owned(),
                    entry: raw.to_owned(),
                });
            }
        }
    }
    Ok(clean)
}

fn ensure_no_symlink_ancestors(
    archive_name: &str,
    entry_name: &str,
    stage_root: &Path,
    parent: &Path,
) -> Result<(), PodraError> {
    let Ok(rel) = parent.strip_prefix(stage_root) else {
        return Err(PodraError::InvalidArchivePath {
            archive: archive_name.to_owned(),
            entry: entry_name.to_owned(),
        });
    };
    let mut cur = stage_root.to_path_buf();
    for comp in rel.components() {
        cur.push(comp);
        if let Ok(meta) = fs::symlink_metadata(&cur)
            && meta.file_type().is_symlink()
        {
            return Err(PodraError::InvalidArchivePath {
                archive: archive_name.to_owned(),
                entry: entry_name.to_owned(),
            });
        }
    }
    Ok(())
}

fn validate_symlink_target(
    archive_name: &str,
    entry_name: &str,
    entry_rel_path: &Path,
    expected_top_dir: &str,
    raw_target: &str,
) -> Result<(), PodraError> {
    if raw_target.is_empty()
        || raw_target.starts_with('/')
        || raw_target.contains('\\')
        || raw_target.contains('\0')
    {
        return Err(PodraError::InvalidArchivePath {
            archive: archive_name.to_owned(),
            entry: format!("{entry_name} -> {raw_target}"),
        });
    }

    // If the entry sits under `expected_top_dir`, that directory will be promoted directly
    // to `target_dir`, so symlink targets must not escape `expected_top_dir` either.
    let effective_rel = entry_rel_path
        .strip_prefix(expected_top_dir)
        .unwrap_or(entry_rel_path);
    let mut depth: isize = effective_rel
        .parent()
        .map(|p| p.components().count() as isize)
        .unwrap_or(0);

    for comp in Path::new(raw_target).components() {
        match comp {
            Component::CurDir => {}
            Component::Normal(_) => depth += 1,
            Component::ParentDir => {
                depth -= 1;
                if depth < 0 {
                    return Err(PodraError::InvalidArchivePath {
                        archive: archive_name.to_owned(),
                        entry: format!("{entry_name} -> {raw_target}"),
                    });
                }
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(PodraError::InvalidArchivePath {
                    archive: archive_name.to_owned(),
                    entry: format!("{entry_name} -> {raw_target}"),
                });
            }
        }
    }

    Ok(())
}

fn is_unix_symlink(mode: Option<u32>) -> bool {
    mode.is_some_and(|m| (m & 0o170_000) == 0o120_000)
}

#[cfg(unix)]
fn create_unix_symlink(target: &Path, link_path: &Path) -> Result<(), PodraError> {
    std::os::unix::fs::symlink(target, link_path).map_err(|err| PodraError::SdkBootstrap {
        message: format!(
            "failed to create symlink {} -> {}: {err}",
            link_path.display(),
            target.display()
        ),
    })
}

#[cfg(not(unix))]
fn create_unix_symlink(_target: &Path, _link_path: &Path) -> Result<(), PodraError> {
    Ok(())
}

#[cfg(unix)]
fn apply_unix_permissions(path: &Path, unix_mode: Option<u32>) -> Result<(), PodraError> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(mode) = unix_mode {
        let safe_mode = (mode & 0o777) | 0o600;
        fs::set_permissions(path, fs::Permissions::from_mode(safe_mode)).map_err(|err| {
            PodraError::SdkBootstrap {
                message: format!("failed to set permissions on {}: {err}", path.display()),
            }
        })?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn apply_unix_permissions(_path: &Path, _unix_mode: Option<u32>) -> Result<(), PodraError> {
    Ok(())
}

#[cfg(unix)]
fn ensure_executable(path: &Path) -> Result<(), PodraError> {
    use std::os::unix::fs::PermissionsExt;
    let meta = fs::metadata(path).map_err(|err| PodraError::SdkBootstrap {
        message: format!("failed to stat {}: {err}", path.display()),
    })?;
    let mode = meta.permissions().mode() | 0o755;
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).map_err(|err| {
        PodraError::SdkBootstrap {
            message: format!("failed to mark {} executable: {err}", path.display()),
        }
    })
}

#[cfg(not(unix))]
fn ensure_executable(_path: &Path) -> Result<(), PodraError> {
    Ok(())
}

fn resolve_extracted_root(stage_dir: &Path, expected_top_dir: &str) -> Result<PathBuf, PodraError> {
    let entries: Vec<PathBuf> = fs::read_dir(stage_dir)
        .map_err(|err| PodraError::SdkBootstrap {
            message: format!(
                "failed to inspect staging directory {}: {err}",
                stage_dir.display()
            ),
        })?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .collect();

    if entries.len() == 1
        && entries[0].is_dir()
        && entries[0]
            .file_name()
            .is_some_and(|name| name == expected_top_dir)
    {
        return Ok(entries[0].clone());
    }
    Ok(stage_dir.to_path_buf())
}
