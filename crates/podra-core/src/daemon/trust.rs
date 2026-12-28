//! Checks by which a daemon and its clients establish that they are talking to each other rather
//! than to another local user's process.

use std::collections::VecDeque;
use std::fs::Metadata;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use tokio::net::UnixStream;

use crate::error::PodraError;

/// Mode bits that grant write access to a file's group or to everyone else.
const WRITABLE_BY_OTHERS: u32 = 0o022;
/// Mode bits that grant any access at all to a file's group or to everyone else.
const ACCESSIBLE_BY_OTHERS: u32 = 0o077;
/// The sticky bit, which restricts removing or renaming a directory's entries to their owners.
const STICKY: u32 = 0o1000;
/// Maximum symlink hops followed while validating a named socket path.
const MAX_SYMLINK_HOPS: usize = 40;

pub(super) fn current_euid() -> u32 {
    // SAFETY: `geteuid` is thread-safe and has no preconditions.
    unsafe { libc::geteuid() }
}

/// Fails unless the file at `path`, described by `what`, is owned by `expected_uid`.
pub(super) fn require_owner(
    what: &str,
    path: &Path,
    actual_uid: u32,
    expected_uid: u32,
) -> Result<(), PodraError> {
    if actual_uid == expected_uid {
        return Ok(());
    }
    Err(PodraError::Transport {
        message: format!(
            "{what} {} is owned by uid {actual_uid} (expected {expected_uid})",
            path.display()
        ),
    })
}

/// Outcome of inspecting a connecting peer's kernel credentials on the daemon accept path.
pub(super) enum PeerCredError {
    /// The client closed the socket before the kernel could report peer credentials (e.g., a
    /// `DaemonClient::connect_or_spawn` liveness probe).
    Disconnected(std::io::Error),
    /// The peer's credentials could not be verified or belonged to a different local user.
    Rejected(PodraError),
}

/// Checks peer credentials on an accepted Unix socket, separating immediate probe disconnects
/// (`ENOTCONN` / `ECONNRESET` / `EPIPE`) from actual authorization failures.
pub(super) fn check_peer_credentials(
    stream: &UnixStream,
    expected_uid: u32,
) -> Result<(), PeerCredError> {
    let cred = stream.peer_cred().map_err(|err| {
        if matches!(
            err.kind(),
            std::io::ErrorKind::NotConnected
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
        ) {
            PeerCredError::Disconnected(err)
        } else {
            PeerCredError::Rejected(PodraError::Transport {
                message: format!("failed to inspect peer credentials: {err}"),
            })
        }
    })?;
    if cred.uid() != expected_uid {
        return Err(PeerCredError::Rejected(PodraError::Transport {
            message: format!(
                "unauthorized peer uid {} (expected {})",
                cred.uid(),
                expected_uid
            ),
        }));
    }
    Ok(())
}

/// Ensures the process on the other end of `stream` runs as `expected_uid`. The kernel reports
/// the peer's credentials, so a client uses this to confirm it reached a daemon of its own user
/// and a daemon uses it to turn away every other user before reading a request.
pub(super) fn verify_peer_credentials(
    stream: &UnixStream,
    expected_uid: u32,
) -> Result<(), PodraError> {
    check_peer_credentials(stream, expected_uid).map_err(|err| match err {
        PeerCredError::Disconnected(io_err) => PodraError::Transport {
            message: format!("failed to inspect peer credentials: {io_err}"),
        },
        PeerCredError::Rejected(podra_err) => podra_err,
    })
}

/// Ensures the socket file at `path` is one that only `expected_uid` could have created: a
/// socket owned by that user, with no permission granted to any other user.
pub(super) fn validate_socket_file(
    meta: &Metadata,
    path: &Path,
    expected_uid: u32,
) -> Result<(), PodraError> {
    if !meta.file_type().is_socket() {
        return Err(PodraError::Transport {
            message: format!(
                "refusing to connect to non-socket path at {}",
                path.display()
            ),
        });
    }
    require_owner("daemon socket", path, meta.uid(), expected_uid)?;
    let mode = meta.permissions().mode() & 0o777;
    if mode & ACCESSIBLE_BY_OTHERS != 0 {
        return Err(PodraError::Transport {
            message: format!(
                "refusing daemon socket {} with insecure mode {mode:#o} (expected owner-only)",
                path.display()
            ),
        });
    }
    Ok(())
}

fn validate_ancestor_dir(
    path: &Path,
    meta: &Metadata,
    expected_uid: u32,
) -> Result<(), PodraError> {
    let mode = meta.permissions().mode();
    let trusted_owner = meta.uid() == 0 || meta.uid() == expected_uid;
    let protected_shared_dir = meta.uid() == 0 && mode & STICKY != 0;
    if !trusted_owner || (mode & WRITABLE_BY_OTHERS != 0 && !protected_shared_dir) {
        return Err(PodraError::Transport {
            message: format!(
                "refusing socket path under {path:?} (owned by uid {}, mode {:#o}): another local user could replace it",
                meta.uid(),
                mode & 0o7777
            ),
        });
    }
    Ok(())
}

/// Extracts normal/`..` path segments from `path`, resetting and validating `/` whenever `path`
/// starts with a root component.
fn extract_segments_and_validate_root(
    path: &Path,
    current: &mut PathBuf,
    expected_uid: u32,
) -> Result<Vec<std::ffi::OsString>, PodraError> {
    let mut segments = Vec::new();
    for comp in path.components() {
        match comp {
            Component::RootDir => {
                *current = PathBuf::from("/");
                let root_meta =
                    std::fs::symlink_metadata(&*current).map_err(|err| PodraError::Transport {
                        message: format!("failed to stat root directory: {err}"),
                    })?;
                validate_ancestor_dir(current, &root_meta, expected_uid)?;
            }
            Component::CurDir | Component::Prefix(_) => {}
            Component::ParentDir => segments.push(std::ffi::OsString::from("..")),
            Component::Normal(seg) => segments.push(seg.to_os_string()),
        }
    }
    Ok(segments)
}

/// Walks every component and symlink hop of `named_parent`, validating every traversed directory
/// and symlink owner along both the spelled-out path and any symlink targets, and returns the
/// resolved directory path.
fn resolve_and_validate_path_hops(
    named_parent: &Path,
    expected_uid: u32,
) -> Result<PathBuf, PodraError> {
    let abs = if named_parent.is_absolute() {
        named_parent.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|err| PodraError::Transport {
                message: format!("failed to resolve current directory: {err}"),
            })?
            .join(named_parent)
    };

    let mut current = PathBuf::new();
    let mut remaining: VecDeque<std::ffi::OsString> =
        extract_segments_and_validate_root(&abs, &mut current, expected_uid)?.into();

    let mut symlink_hops = 0usize;
    while let Some(seg) = remaining.pop_front() {
        if seg == ".." {
            if current != Path::new("/") {
                current.pop();
            }
            continue;
        }
        let next = current.join(&seg);
        let meta = std::fs::symlink_metadata(&next).map_err(|err| PodraError::Transport {
            message: format!(
                "failed to stat socket path component {}: {err}",
                next.display()
            ),
        })?;

        if meta.file_type().is_symlink() {
            symlink_hops += 1;
            if symlink_hops > MAX_SYMLINK_HOPS {
                return Err(PodraError::Transport {
                    message: format!(
                        "too many symlink hops while resolving socket parent {}",
                        named_parent.display()
                    ),
                });
            }
            if meta.uid() != 0 && meta.uid() != expected_uid {
                return Err(PodraError::Transport {
                    message: format!(
                        "refusing symlink {} owned by uid {} (expected root or {expected_uid})",
                        next.display(),
                        meta.uid()
                    ),
                });
            }
            let target = std::fs::read_link(&next).map_err(|err| PodraError::Transport {
                message: format!("failed to read symlink {}: {err}", next.display()),
            })?;
            let prefix_segs =
                extract_segments_and_validate_root(&target, &mut current, expected_uid)?;
            for s in prefix_segs.into_iter().rev() {
                remaining.push_front(s);
            }
            continue;
        }

        if !meta.is_dir() {
            return Err(PodraError::Transport {
                message: format!(
                    "socket parent component {} is not a directory",
                    next.display()
                ),
            });
        }
        current = next;
        if !remaining.is_empty() {
            validate_ancestor_dir(&current, &meta, expected_uid)?;
        }
    }

    Ok(current)
}

/// Ensures no other local user can replace or spoof `socket_path`, which both ends must establish
/// before trusting the pathname: a client sends lease IDs and operation arguments to whatever is
/// listening there, and a daemon would otherwise remove "its" stale socket on startup.
///
/// Validates both the named path (every directory and symlink hop used to reach the socket) and
/// the final resolved directory: the immediate parent must be a directory owned by `expected_uid`
/// that is neither group- nor world-writable, and every directory above it (or containing a
/// symlink hop) must be owned by root or `expected_uid` and not writable by others (except a
/// root-owned sticky directory such as `/tmp`).
pub(super) fn validate_socket_parent_dir(
    socket_path: &Path,
    expected_uid: u32,
) -> Result<(), PodraError> {
    let named_parent = socket_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    let parent = named_parent.unwrap_or(Path::new("."));

    // Validate every named component and symlink hop so a symlink inside a shared writable
    // directory pointing at a private directory is rejected.
    let resolved = resolve_and_validate_path_hops(parent, expected_uid)?;
    let meta = std::fs::metadata(&resolved).map_err(|err| PodraError::Transport {
        message: format!(
            "failed to stat socket parent directory {}: {err}",
            resolved.display()
        ),
    })?;
    if !meta.is_dir() {
        return Err(PodraError::Transport {
            message: format!("socket parent path {} is not a directory", parent.display()),
        });
    }
    require_owner("socket parent directory", parent, meta.uid(), expected_uid)?;
    let mode = meta.permissions().mode() & 0o777;
    if mode & WRITABLE_BY_OTHERS != 0 {
        return Err(PodraError::Transport {
            message: format!(
                "refusing insecure socket parent directory {} with mode {mode:#o} (must not be group- or world-writable)",
                parent.display()
            ),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener as StdUnixListener;

    use tokio::net::UnixListener;

    use super::*;
    use crate::daemon::SOCKET_FILE_MODE;

    // The socket-level tests in `server` prove that `DaemonClient` and `DaemonServer` apply these
    // checks before trusting a socket path or a connection. What they cannot provoke is an owner
    // or a peer who is another user, which would take a second user account, so that one branch
    // of each check is exercised here by naming another user as the expected one.

    /// A UID that is never the current user's.
    fn another_uid() -> u32 {
        let current = current_euid();
        if current == u32::MAX { 0 } else { current + 1 }
    }

    #[tokio::test]
    async fn peer_credentials_must_belong_to_the_expected_user() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("peer.sock");
        let listener = UnixListener::bind(&path).expect("bind");
        let _client_end = UnixStream::connect(&path).await.expect("connect");
        let (server_end, _) = listener.accept().await.expect("accept");

        verify_peer_credentials(&server_end, current_euid())
            .expect("the peer is the expected user");
        let err = verify_peer_credentials(&server_end, another_uid())
            .expect_err("a peer that is not the expected user must be refused");
        assert!(matches!(err, PodraError::Transport { .. }), "{err:?}");
    }

    #[test]
    fn socket_and_its_directory_must_belong_to_the_expected_user() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("daemon.sock");
        let _listener = StdUnixListener::bind(&sock).expect("bind");
        std::fs::set_permissions(&sock, Permissions::from_mode(SOCKET_FILE_MODE)).expect("chmod");
        let meta = std::fs::symlink_metadata(&sock).expect("stat");

        validate_socket_file(&meta, &sock, current_euid())
            .expect("the user's own socket is accepted");
        validate_socket_parent_dir(&sock, current_euid())
            .expect("a directory of the expected user is accepted");

        let err = validate_socket_file(&meta, &sock, another_uid())
            .expect_err("a socket owned by another user must be refused");
        assert!(matches!(err, PodraError::Transport { .. }), "{err:?}");
        let err = validate_socket_parent_dir(&sock, another_uid())
            .expect_err("a directory owned by another user must be refused");
        assert!(matches!(err, PodraError::Transport { .. }), "{err:?}");

        // The directory itself must belong to the user even where every directory above it is
        // trusted. A root-owned directory that only root can write passes the ancestor rule, so
        // only the owner check refuses it.
        if let Some(root_owned) = ["/usr/local", "/usr", "/opt"]
            .into_iter()
            .map(Path::new)
            .find(|dir| is_root_owned_and_closed(dir))
        {
            let err = validate_socket_parent_dir(&root_owned.join("podra.sock"), current_euid())
                .expect_err("a socket directory owned by root must be refused");
            assert!(matches!(err, PodraError::Transport { .. }), "{err:?}");
        }
    }

    fn is_root_owned_and_closed(dir: &Path) -> bool {
        std::fs::metadata(dir).is_ok_and(|meta| {
            meta.is_dir() && meta.uid() == 0 && meta.permissions().mode() & WRITABLE_BY_OTHERS == 0
        })
    }
}
