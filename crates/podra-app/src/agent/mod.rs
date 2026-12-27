mod cli_adapter;
mod fake;

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use async_trait::async_trait;
use podra_core::PodraError;
use tokio::sync::mpsc;
use uuid::Uuid;

pub use cli_adapter::{CliAgentRuntime, parse_ndjson_event, parse_ndjson_event_with_state};
pub use fake::FakeAgentRuntime;

pub(super) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Unique identifier for an in-app agent session managed by [`AgentRuntime`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AgentSessionId(String);

impl AgentSessionId {
    #[must_use]
    pub fn generate() -> Self {
        Self(format!("sess-{}", Uuid::new_v4().simple()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AgentSessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Supported external coding-agent CLIs driven headlessly via structured JSON streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AgentRuntimeKind {
    GeminiCli,
    ClaudeCode,
    Codex,
    OpenCode,
}

impl AgentRuntimeKind {
    pub const ALL: [Self; 4] = [
        Self::GeminiCli,
        Self::ClaudeCode,
        Self::Codex,
        Self::OpenCode,
    ];

    #[must_use]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::GeminiCli => "Gemini CLI",
            Self::ClaudeCode => "Claude Code",
            Self::Codex => "Codex",
            Self::OpenCode => "OpenCode",
        }
    }

    #[must_use]
    pub const fn binary_name(self) -> &'static str {
        match self {
            Self::GeminiCli => "gemini",
            Self::ClaudeCode => "claude",
            Self::Codex => "codex",
            Self::OpenCode => "opencode",
        }
    }
}

/// Host availability of one coding-agent CLI binary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRuntimeAvailability {
    pub kind: AgentRuntimeKind,
    pub binary_path: Option<PathBuf>,
}

/// Detects which supported agent CLIs are installed on `PATH` or common macOS/user bin locations.
#[must_use]
pub fn detect_installed_runtimes() -> Vec<AgentRuntimeAvailability> {
    AgentRuntimeKind::ALL
        .into_iter()
        .map(|kind| AgentRuntimeAvailability {
            kind,
            binary_path: resolve_cli_binary(kind.binary_name()),
        })
        .collect()
}

/// Returns `true` if `path` exists as a regular file and is executable by the current user.
#[must_use]
pub fn is_executable_file(path: &Path) -> bool {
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

/// Resolves an executable named `name` across an ordered list of search directories.
#[must_use]
pub fn resolve_binary_in_dirs(name: &str, dirs: &[PathBuf]) -> Option<PathBuf> {
    for dir in dirs {
        let candidate = dir.join(name);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

pub(super) fn resolve_cli_binary(name: &str) -> Option<PathBuf> {
    let mut dirs_to_search = Vec::new();
    if let Some(path_var) = std::env::var_os("PATH") {
        dirs_to_search.extend(std::env::split_paths(&path_var));
    }
    dirs_to_search.push(PathBuf::from("/opt/homebrew/bin"));
    dirs_to_search.push(PathBuf::from("/usr/local/bin"));
    if let Some(home) = dirs::home_dir() {
        dirs_to_search.push(home.join(".local").join("bin"));
        dirs_to_search.push(home.join(".npm-global").join("bin"));
        // Also probe nvm-managed Node bins (newest semver version first).
        let nvm_root = home.join(".nvm").join("versions").join("node");
        if let Ok(entries) = std::fs::read_dir(nvm_root) {
            let mut node_bins: Vec<_> = entries
                .flatten()
                .filter_map(|e| {
                    let bin = e.path().join("bin");
                    if !bin.is_dir() {
                        return None;
                    }
                    let ver = parse_semver_dir_name(&e.file_name().to_string_lossy());
                    Some((ver, bin))
                })
                .collect();
            node_bins.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
            dirs_to_search.extend(node_bins.into_iter().map(|(_, bin)| bin));
        }
    }
    resolve_binary_in_dirs(name, &dirs_to_search)
}

fn parse_semver_dir_name(name: &str) -> Option<(u32, u32, u32)> {
    let trimmed = name.strip_prefix('v').unwrap_or(name);
    let mut parts = trimmed.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let patch = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    Some((major, minor, patch))
}

/// Configuration for launching a new in-app agent session.
#[derive(Debug, Clone)]
pub struct AgentSessionSpec {
    pub runtime: AgentRuntimeKind,
    /// Short human-readable label shown in the `AGENTS` rail.
    pub label: String,
    /// Optional local repository directory; when `None`, Podra creates a clean scratch workspace.
    pub workspace_dir: Option<PathBuf>,
    /// Resolved `podra` CLI binary path wired into the agent's MCP server config.
    pub podra_bin: PathBuf,
    /// Optional non-default daemon socket path forwarded to `podra --socket <path> mcp`.
    pub custom_socket: Option<PathBuf>,
}

impl AgentSessionSpec {
    #[must_use]
    pub fn display_workspace(&self, resolved: &Path) -> String {
        if self.workspace_dir.is_some() {
            resolved
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| resolved.display().to_string())
        } else {
            "scratch".to_owned()
        }
    }
}

/// Execution state of a tool invocation reported by an agent CLI stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolActivityStatus {
    Running,
    Succeeded,
    Failed,
}

/// Normalized streaming event emitted by any [`AgentRuntime`] adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentSessionEvent {
    SessionReady {
        provider_session_id: Option<String>,
    },
    AssistantDelta {
        text: String,
    },
    ToolActivity {
        name: String,
        status: ToolActivityStatus,
    },
    TurnFinished,
    Error {
        message: String,
    },
    Exited {
        status_code: Option<i32>,
    },
}

/// Handle returned when a new in-app agent session starts.
pub struct AgentSessionHandle {
    pub session_id: AgentSessionId,
    /// Unique, immutable correlation key passed to `podra mcp --worktree <key>` so `AppStore`
    /// binds each card to its own `Fleet` lease without colliding on reusable display labels.
    pub correlation_key: String,
    pub runtime: AgentRuntimeKind,
    pub label: String,
    pub workspace_dir: PathBuf,
    pub events: mpsc::UnboundedReceiver<AgentSessionEvent>,
}

/// Seam 4: In-app coding-agent session runtime (structured JSON streaming + automatic Podra MCP
/// wiring), decoupled from `podra-core` and GPUI rendering.
#[async_trait]
pub trait AgentRuntime: Send + Sync {
    async fn start_session(&self, spec: AgentSessionSpec)
    -> Result<AgentSessionHandle, PodraError>;

    async fn send_prompt(
        &self,
        session_id: &AgentSessionId,
        prompt: String,
    ) -> Result<(), PodraError>;

    async fn stop_session(&self, session_id: &AgentSessionId) -> Result<(), PodraError>;
}
