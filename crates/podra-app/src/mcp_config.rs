use std::fs;
use std::path::{Path, PathBuf};

use podra_core::PodraError;
use serde_json::{Map, Value, json};
use uuid::Uuid;

/// External AI coding agent / IDE clients that can be wired to `podra mcp` in one click.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum McpClientKind {
    ClaudeCode,
    Cursor,
    OpenCode,
    GeminiCli,
    Codex,
}

impl McpClientKind {
    pub const ALL: [Self; 5] = [
        Self::ClaudeCode,
        Self::Cursor,
        Self::OpenCode,
        Self::GeminiCli,
        Self::Codex,
    ];

    #[must_use]
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "Claude Code",
            Self::Cursor => "Cursor",
            Self::OpenCode => "OpenCode",
            Self::GeminiCli => "Gemini CLI",
            Self::Codex => "Codex",
        }
    }

    #[must_use]
    pub fn config_path(self, home_dir: &Path) -> PathBuf {
        match self {
            Self::ClaudeCode => home_dir.join(".claude.json"),
            Self::Cursor => home_dir.join(".cursor").join("mcp.json"),
            Self::OpenCode => home_dir
                .join(".config")
                .join("opencode")
                .join("opencode.json"),
            Self::GeminiCli => home_dir.join(".gemini").join("settings.json"),
            Self::Codex => home_dir.join(".codex").join("config.toml"),
        }
    }

    fn detection_anchor(self, home_dir: &Path) -> PathBuf {
        match self {
            Self::ClaudeCode => home_dir.join(".claude"),
            Self::Cursor => home_dir.join(".cursor"),
            Self::OpenCode => home_dir.join(".config").join("opencode"),
            Self::GeminiCli => home_dir.join(".gemini"),
            Self::Codex => home_dir.join(".codex"),
        }
    }
}

/// Detection & Podra MCP registration status for one external client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpClientStatus {
    pub kind: McpClientKind,
    pub config_path: PathBuf,
    pub detected: bool,
    pub enabled: bool,
}

/// Resolves the `podra` CLI binary path: prefers a sibling `podra` binary next to `current_exe()`
/// (works in `cargo run` / app bundles), falling back to `"podra"` on `PATH`.
#[must_use]
pub fn resolve_podra_cli_binary() -> PathBuf {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("podra");
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from("podra")
}

/// Inspects `home_dir` to detect installed MCP clients and whether `podra` is already enabled.
#[must_use]
pub fn detect_mcp_clients(home_dir: &Path) -> Vec<McpClientStatus> {
    McpClientKind::ALL
        .into_iter()
        .map(|kind| {
            let config_path = kind.config_path(home_dir);
            let detected = config_path.is_file() || kind.detection_anchor(home_dir).is_dir();
            let enabled = is_podra_enabled(kind, &config_path);
            McpClientStatus {
                kind,
                config_path,
                detected,
                enabled,
            }
        })
        .collect()
}

/// Idempotently registers `podra mcp` in the target client's config file without clobbering
/// existing user settings. Writes atomically via a temporary sibling file.
pub fn enable_podra_mcp(
    kind: McpClientKind,
    home_dir: &Path,
    podra_bin: &Path,
) -> Result<PathBuf, PodraError> {
    let config_path = kind.config_path(home_dir);
    if let Some(parent) = config_path.parent() {
        fs::create_dir_all(parent).map_err(|err| PodraError::Transport {
            message: format!(
                "failed to create config directory {}: {err}",
                parent.display()
            ),
        })?;
    }

    let podra_cmd = podra_bin.to_string_lossy().into_owned();
    let updated = match kind {
        McpClientKind::Codex => merge_codex_toml(&config_path, &podra_cmd)?,
        McpClientKind::OpenCode => merge_json_mcp(
            &config_path,
            "mcp",
            json!({
                "type": "local",
                "command": [podra_cmd, "mcp"],
                "enabled": true
            }),
        )?,
        McpClientKind::ClaudeCode | McpClientKind::Cursor | McpClientKind::GeminiCli => {
            merge_json_mcp(
                &config_path,
                "mcpServers",
                json!({
                    "command": podra_cmd,
                    "args": ["mcp"]
                }),
            )?
        }
    };

    write_atomic(&config_path, updated.as_bytes())?;
    Ok(config_path)
}

fn is_podra_enabled(kind: McpClientKind, config_path: &Path) -> bool {
    let Ok(raw) = fs::read_to_string(config_path) else {
        return false;
    };
    match kind {
        McpClientKind::Codex => raw.lines().any(|line| {
            let trimmed = line.trim();
            trimmed == "[mcp_servers.podra]" || trimmed.starts_with("[mcp_servers.podra]")
        }),
        McpClientKind::OpenCode => serde_json::from_str::<Value>(&raw)
            .ok()
            .and_then(|v| v.get("mcp")?.get("podra").cloned())
            .is_some(),
        McpClientKind::ClaudeCode | McpClientKind::Cursor | McpClientKind::GeminiCli => {
            serde_json::from_str::<Value>(&raw)
                .ok()
                .and_then(|v| v.get("mcpServers")?.get("podra").cloned())
                .is_some()
        }
    }
}

fn merge_json_mcp(
    config_path: &Path,
    servers_key: &str,
    entry: Value,
) -> Result<String, PodraError> {
    let mut root: Map<String, Value> = if config_path.is_file() {
        let raw = fs::read_to_string(config_path).map_err(|err| PodraError::Transport {
            message: format!("failed to read {}: {err}", config_path.display()),
        })?;
        if raw.trim().is_empty() {
            Map::new()
        } else {
            let parsed: Value = serde_json::from_str(&raw).map_err(|err| PodraError::Protocol {
                message: format!("failed to parse JSON in {}: {err}", config_path.display()),
            })?;
            parsed
                .as_object()
                .cloned()
                .ok_or_else(|| PodraError::Protocol {
                    message: format!("expected JSON object at root of {}", config_path.display()),
                })?
        }
    } else {
        Map::new()
    };

    let servers = root
        .entry(servers_key.to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    let servers_obj = servers
        .as_object_mut()
        .ok_or_else(|| PodraError::Protocol {
            message: format!(
                "expected `{servers_key}` to be a JSON object in {}",
                config_path.display()
            ),
        })?;
    servers_obj.insert("podra".to_owned(), entry);

    let mut pretty =
        serde_json::to_string_pretty(&Value::Object(root)).map_err(|err| PodraError::Protocol {
            message: format!("failed to serialize {}: {err}", config_path.display()),
        })?;
    pretty.push('\n');
    Ok(pretty)
}

fn merge_codex_toml(config_path: &Path, podra_cmd: &str) -> Result<String, PodraError> {
    let existing = if config_path.is_file() {
        fs::read_to_string(config_path).map_err(|err| PodraError::Transport {
            message: format!("failed to read {}: {err}", config_path.display()),
        })?
    } else {
        String::new()
    };

    // Remove any previous `[mcp_servers.podra]` table cleanly before appending the current block.
    let mut kept_lines = Vec::new();
    let mut skipping_podra = false;
    for line in existing.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            skipping_podra = trimmed == "[mcp_servers.podra]";
        }
        if !skipping_podra {
            kept_lines.push(line);
        }
    }
    while kept_lines.last().is_some_and(|l| l.trim().is_empty()) {
        kept_lines.pop();
    }

    let escaped_cmd = podra_cmd.replace('\\', "\\\\").replace('"', "\\\"");
    let block = format!("[mcp_servers.podra]\ncommand = \"{escaped_cmd}\"\nargs = [\"mcp\"]\n");
    if kept_lines.is_empty() {
        Ok(block)
    } else {
        Ok(format!("{}\n\n{block}", kept_lines.join("\n")))
    }
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), PodraError> {
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(".podra-mcp-{}.tmp", Uuid::new_v4()));
    fs::write(&tmp, bytes).map_err(|err| PodraError::Transport {
        message: format!("failed to write temporary file {}: {err}", tmp.display()),
    })?;
    if let Err(err) = fs::rename(&tmp, target) {
        let _ = fs::remove_file(&tmp);
        return Err(PodraError::Transport {
            message: format!("failed to replace {} atomically: {err}", target.display()),
        });
    }
    Ok(())
}
