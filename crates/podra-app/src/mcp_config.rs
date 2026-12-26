use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use podra_core::PodraError;
use serde_json::{Map, Value, json};
use toml_edit::{Array, DocumentMut, Item, Table, value};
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
/// existing user settings. When `custom_socket` is `Some`, includes `--socket <path>` so external
/// agents connect to the exact daemon shown in the workstation. Preserves symlinks and existing
/// file permissions (defaulting new files to `0o600` on Unix) and writes atomically.
pub fn enable_podra_mcp(
    kind: McpClientKind,
    home_dir: &Path,
    podra_bin: &Path,
    custom_socket: Option<&Path>,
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
    let mcp_args = build_mcp_args(custom_socket);
    let updated = match kind.format() {
        McpConfigFormat::CodexToml => merge_codex_toml(&write_target, &podra_cmd, &mcp_args)?,
        McpConfigFormat::OpenCodeJson => {
            let mut command = Vec::with_capacity(1 + mcp_args.len());
            command.push(podra_cmd);
            command.extend(mcp_args);
            merge_json_mcp(
                &write_target,
                "mcp",
                json!({
                    "type": "local",
                    "command": command,
                    "enabled": true
                }),
            )?
        }
        McpConfigFormat::StandardJson { servers_key } => merge_json_mcp(
            &write_target,
            servers_key,
            json!({
                "command": podra_cmd,
                "args": mcp_args
            }),
        )?,
    };

    write_atomic(&write_target, updated.as_bytes())?;
    Ok(config_path)
}

fn build_mcp_args(custom_socket: Option<&Path>) -> Vec<String> {
    match custom_socket {
        Some(sock) => vec![
            "--socket".to_owned(),
            sock.to_string_lossy().into_owned(),
            "mcp".to_owned(),
        ],
        None => vec!["mcp".to_owned()],
    }
}

fn is_podra_enabled(kind: McpClientKind, config_path: &Path) -> bool {
    let Ok(raw) = fs::read_to_string(config_path) else {
        return false;
    };
    let clean = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    match kind.format() {
        McpConfigFormat::CodexToml => clean
            .parse::<DocumentMut>()
            .ok()
            .and_then(|doc| {
                let table = doc.get("mcp_servers")?.get("podra")?.as_table_like()?;
                let cmd = table.get("command")?.as_str()?;
                let enabled = table.get("enabled").and_then(Item::as_bool).unwrap_or(true);
                Some(enabled && !cmd.trim().is_empty())
            })
            .unwrap_or(false),
        McpConfigFormat::OpenCodeJson => serde_json::from_str::<Value>(clean)
            .ok()
            .and_then(|v| {
                let obj = v.get("mcp")?.get("podra")?.as_object()?;
                if obj.get("enabled").and_then(Value::as_bool) == Some(false) {
                    return Some(false);
                }
                let has_cmd = obj
                    .get("command")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| !arr.is_empty());
                Some(has_cmd)
            })
            .unwrap_or(false),
        McpConfigFormat::StandardJson { servers_key } => serde_json::from_str::<Value>(clean)
            .ok()
            .and_then(|v| {
                let obj = v.get(servers_key)?.get("podra")?.as_object()?;
                let cmd = obj.get("command")?.as_str()?;
                Some(!cmd.trim().is_empty())
            })
            .unwrap_or(false),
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

fn merge_codex_toml(
    config_path: &Path,
    podra_cmd: &str,
    mcp_args: &[String],
) -> Result<String, PodraError> {
    let mut doc: DocumentMut = if config_path.is_file() {
        let raw = fs::read_to_string(config_path).map_err(|err| PodraError::Transport {
            message: format!("failed to read {}: {err}", config_path.display()),
        })?;
        let clean = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
        clean
            .parse::<DocumentMut>()
            .map_err(|err| PodraError::Protocol {
                message: format!("failed to parse TOML in {}: {err}", config_path.display()),
            })?
    } else {
        DocumentMut::new()
    };

    if !doc.contains_key("mcp_servers") {
        let mut servers = Table::new();
        servers.set_implicit(true);
        doc["mcp_servers"] = Item::Table(servers);
    }

    let servers_table =
        doc["mcp_servers"]
            .as_table_like_mut()
            .ok_or_else(|| PodraError::Protocol {
                message: format!(
                    "expected `mcp_servers` to be a TOML table in {}",
                    config_path.display()
                ),
            })?;

    let mut podra_table = Table::new();
    podra_table["command"] = value(podra_cmd);
    let mut args_array = Array::new();
    for arg in mcp_args {
        args_array.push(arg.as_str());
    }
    podra_table["args"] = value(args_array);
    servers_table.insert("podra", Item::Table(podra_table));

    let mut out = doc.to_string();
    if !out.ends_with('\n') {
        out.push('\n');
    }
    Ok(out)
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
