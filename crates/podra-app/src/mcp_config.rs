use std::fs::{self, OpenOptions};
use std::io::Write;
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

#[derive(Debug, Clone, Copy)]
enum McpConfigFormat {
    StandardJson { servers_key: &'static str },
    OpenCodeJson,
    CodexToml,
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

    const fn format(self) -> McpConfigFormat {
        match self {
            Self::ClaudeCode | Self::Cursor | Self::GeminiCli => McpConfigFormat::StandardJson {
                servers_key: "mcpServers",
            },
            Self::OpenCode => McpConfigFormat::OpenCodeJson,
            Self::Codex => McpConfigFormat::CodexToml,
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
/// existing user settings. Preserves symlinks and existing file permissions (defaulting new files
/// to `0o600` on Unix) and writes atomically via a temporary sibling file.
pub fn enable_podra_mcp(
    kind: McpClientKind,
    home_dir: &Path,
    podra_bin: &Path,
) -> Result<PathBuf, PodraError> {
    let config_path = kind.config_path(home_dir);
    let write_target = resolve_write_target(&config_path)?;
    if let Some(parent) = write_target.parent() {
        fs::create_dir_all(parent).map_err(|err| PodraError::Transport {
            message: format!(
                "failed to create config directory {}: {err}",
                parent.display()
            ),
        })?;
    }

    let podra_cmd = podra_bin.to_string_lossy().into_owned();
    let updated = match kind.format() {
        McpConfigFormat::CodexToml => merge_codex_toml(&write_target, &podra_cmd)?,
        McpConfigFormat::OpenCodeJson => merge_json_mcp(
            &write_target,
            "mcp",
            json!({
                "type": "local",
                "command": [podra_cmd, "mcp"],
                "enabled": true
            }),
        )?,
        McpConfigFormat::StandardJson { servers_key } => merge_json_mcp(
            &write_target,
            servers_key,
            json!({
                "command": podra_cmd,
                "args": ["mcp"]
            }),
        )?,
    };

    write_atomic(&write_target, updated.as_bytes())?;
    Ok(config_path)
}

fn is_podra_enabled(kind: McpClientKind, config_path: &Path) -> bool {
    let Ok(raw) = fs::read_to_string(config_path) else {
        return false;
    };
    let clean = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    match kind.format() {
        McpConfigFormat::CodexToml => clean
            .lines()
            .filter_map(parse_toml_table_header)
            .any(is_podra_codex_table),
        McpConfigFormat::OpenCodeJson => serde_json::from_str::<Value>(clean)
            .ok()
            .and_then(|v| v.get("mcp")?.get("podra").cloned())
            .is_some(),
        McpConfigFormat::StandardJson { servers_key } => serde_json::from_str::<Value>(clean)
            .ok()
            .and_then(|v| v.get(servers_key)?.get("podra").cloned())
            .is_some(),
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
        let clean = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
        if clean.trim().is_empty() {
            Map::new()
        } else {
            let parsed: Value =
                serde_json::from_str(clean).map_err(|err| PodraError::Protocol {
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

/// Parses a TOML `[table]` or `[[array_table]]` header line while stripping trailing `#` comments.
fn parse_toml_table_header(line: &str) -> Option<&str> {
    let trimmed = line.trim();
    if !trimmed.starts_with('[') {
        return None;
    }
    let without_comment = trimmed.split('#').next().unwrap_or(trimmed).trim();
    if let Some(inner) = without_comment
        .strip_prefix("[[")
        .and_then(|s| s.strip_suffix("]]"))
    {
        return Some(inner.trim());
    }
    without_comment
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .map(str::trim)
}

fn is_podra_codex_table(header: &str) -> bool {
    header == "mcp_servers.podra" || header.starts_with("mcp_servers.podra.")
}

fn merge_codex_toml(config_path: &Path, podra_cmd: &str) -> Result<String, PodraError> {
    let existing = if config_path.is_file() {
        fs::read_to_string(config_path).map_err(|err| PodraError::Transport {
            message: format!("failed to read {}: {err}", config_path.display()),
        })?
    } else {
        String::new()
    };
    let clean = existing.strip_prefix('\u{feff}').unwrap_or(&existing);

    // Remove any previous `[mcp_servers.podra]` (and subtables) before appending the current block.
    let mut kept_lines = Vec::new();
    let mut skipping_podra = false;
    for line in clean.lines() {
        if let Some(header) = parse_toml_table_header(line) {
            skipping_podra = is_podra_codex_table(header);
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

/// If `path` is a symlink (e.g. managed by Stow/Chezmoi), resolves to its real target so atomic
/// replacement updates the target file instead of replacing the symlink with a regular file.
fn resolve_write_target(path: &Path) -> Result<PathBuf, PodraError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            fs::canonicalize(path).map_err(|err| PodraError::Transport {
                message: format!("failed to resolve config symlink {}: {err}", path.display()),
            })
        }
        _ => Ok(path.to_path_buf()),
    }
}

fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), PodraError> {
    let existing_perms = fs::metadata(target).ok().map(|m| m.permissions());
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let tmp = parent.join(format!(".podra-mcp-{}.tmp", Uuid::new_v4()));

    let mut open_opts = OpenOptions::new();
    open_opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let mode = existing_perms.as_ref().map_or(0o600, |p| p.mode() & 0o777);
        open_opts.mode(mode);
    }

    let write_res = open_opts
        .open(&tmp)
        .and_then(|mut file| file.write_all(bytes));
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(PodraError::Transport {
            message: format!("failed to write temporary file {}: {err}", tmp.display()),
        });
    }

    if let Some(perms) = existing_perms
        && let Err(err) = fs::set_permissions(&tmp, perms)
    {
        let _ = fs::remove_file(&tmp);
        return Err(PodraError::Transport {
            message: format!("failed to preserve permissions on {}: {err}", tmp.display()),
        });
    }

    if let Err(err) = fs::rename(&tmp, target) {
        let _ = fs::remove_file(&tmp);
        return Err(PodraError::Transport {
            message: format!("failed to replace {} atomically: {err}", target.display()),
        });
    }
    Ok(())
}
