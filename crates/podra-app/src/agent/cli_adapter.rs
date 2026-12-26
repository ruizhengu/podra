use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::PodraError;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::agent::{
    AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionHandle, AgentSessionId,
    AgentSessionSpec, ToolActivityStatus, lock_unpoisoned, resolve_cli_binary,
};

struct SessionMcpWiring {
    temp_file: Option<PathBuf>,
    extra_args: Vec<String>,
    extra_env: Vec<(String, String)>,
}

struct ActiveCliSession {
    runtime: AgentRuntimeKind,
    binary: PathBuf,
    workspace_dir: PathBuf,
    scratch_workspace: bool,
    provider_session_id: Option<String>,
    mcp_wiring: SessionMcpWiring,
    tx: mpsc::UnboundedSender<AgentSessionEvent>,
    next_turn_id: u64,
    active_turn: Option<(u64, JoinHandle<()>)>,
}

impl ActiveCliSession {
    fn cleanup_files(&mut self) {
        if let Some(path) = self.mcp_wiring.temp_file.take() {
            let _ = fs::remove_file(path);
        }
        if self.scratch_workspace {
            let _ = fs::remove_dir_all(&self.workspace_dir);
            self.scratch_workspace = false;
        }
    }
}

impl Drop for ActiveCliSession {
    fn drop(&mut self) {
        if let Some((_, handle)) = self.active_turn.take() {
            handle.abort();
        }
        self.cleanup_files();
    }
}

/// Production Seam 4 adapter spawning local coding-agent CLIs (`gemini`, `claude`, `codex`,
/// `opencode`) in headless structured JSON-stream mode with automatic `podra mcp` wiring.
#[derive(Default)]
pub struct CliAgentRuntime {
    sessions: Arc<Mutex<HashMap<AgentSessionId, ActiveCliSession>>>,
    binary_overrides: HashMap<AgentRuntimeKind, PathBuf>,
}

impl CliAgentRuntime {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the executable path for `runtime` instead of searching `PATH`.
    #[must_use]
    pub fn with_binary_override(mut self, runtime: AgentRuntimeKind, binary: PathBuf) -> Self {
        self.binary_overrides.insert(runtime, binary);
        self
    }
}

#[async_trait]
impl AgentRuntime for CliAgentRuntime {
    async fn start_session(
        &self,
        spec: AgentSessionSpec,
    ) -> Result<AgentSessionHandle, PodraError> {
        let binary = self
            .binary_overrides
            .get(&spec.runtime)
            .cloned()
            .or_else(|| resolve_cli_binary(spec.runtime.binary_name()))
            .ok_or_else(|| PodraError::Transport {
                message: format!(
                    "{} (`{}`) was not found on PATH — install it first or use External IDE mode",
                    spec.runtime.display_name(),
                    spec.runtime.binary_name()
                ),
            })?;

        let session_id = AgentSessionId::generate();
        let correlation_key = session_id.as_str().to_owned();
        let (workspace_dir, scratch_workspace) = match &spec.workspace_dir {
            Some(dir) => (dir.clone(), false),
            None => {
                let scratch = dirs::home_dir()
                    .unwrap_or_else(std::env::temp_dir)
                    .join(".podra")
                    .join("workspaces")
                    .join(session_id.as_str());
                fs::create_dir_all(&scratch).map_err(|err| PodraError::Transport {
                    message: format!(
                        "failed to create scratch workspace {}: {err}",
                        scratch.display()
                    ),
                })?;
                (scratch, true)
            }
        };

        let mcp_wiring = match prepare_mcp_wiring(&spec, &correlation_key) {
            Ok(wiring) => wiring,
            Err(err) => {
                if scratch_workspace {
                    let _ = fs::remove_dir_all(&workspace_dir);
                }
                return Err(err);
            }
        };

        let (tx, rx) = mpsc::unbounded_channel();
        let _ = tx.send(AgentSessionEvent::SessionReady {
            provider_session_id: None,
        });

        lock_unpoisoned(&self.sessions).insert(
            session_id.clone(),
            ActiveCliSession {
                runtime: spec.runtime,
                binary,
                workspace_dir: workspace_dir.clone(),
                scratch_workspace,
                provider_session_id: None,
                mcp_wiring,
                tx,
                next_turn_id: 1,
                active_turn: None,
            },
        );

        Ok(AgentSessionHandle {
            session_id,
            correlation_key,
            runtime: spec.runtime,
            label: spec.label,
            workspace_dir,
            events: rx,
        })
    }

    async fn send_prompt(
        &self,
        session_id: &AgentSessionId,
        prompt: String,
    ) -> Result<(), PodraError> {
        let trimmed = prompt.trim().to_owned();
        if trimmed.is_empty() {
            if let Some(session) = lock_unpoisoned(&self.sessions).get(session_id) {
                let _ = session.tx.send(AgentSessionEvent::TurnFinished);
            }
            return Ok(());
        }

        // Validate, reserve the turn slot, and install the JoinHandle atomically under one lock
        // so a concurrent `stop_session` can never orphan a spawned turn task.
        let mut guard = lock_unpoisoned(&self.sessions);
        let session = guard
            .get_mut(session_id)
            .ok_or_else(|| PodraError::Transport {
                message: format!("unknown agent session `{session_id}`"),
            })?;
        if session.active_turn.is_some() {
            return Err(PodraError::Protocol {
                message: "agent is already processing a prompt; wait for it to finish".to_owned(),
            });
        }

        let turn_id = session.next_turn_id;
        session.next_turn_id = session.next_turn_id.wrapping_add(1);

        let runtime = session.runtime;
        let binary = session.binary.clone();
        let workspace_dir = session.workspace_dir.clone();
        let scratch_workspace = session.scratch_workspace;
        let provider_sid = session.provider_session_id.clone();
        let extra_args = session.mcp_wiring.extra_args.clone();
        let extra_env = session.mcp_wiring.extra_env.clone();
        let tx = session.tx.clone();

        let skip_git_check = scratch_workspace || !workspace_dir.join(".git").exists();
        let args = build_turn_args(
            runtime,
            &trimmed,
            provider_sid.as_deref(),
            &extra_args,
            skip_git_check,
        );
        let sessions_ref = Arc::clone(&self.sessions);
        let sid_clone = session_id.clone();

        let join_handle = tokio::spawn(async move {
            let mut cmd = Command::new(&binary);
            cmd.args(&args)
                .envs(extra_env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
                .current_dir(&workspace_dir)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);

            let mut child = match cmd.spawn() {
                Ok(child) => child,
                Err(err) => {
                    clear_active_turn(&sessions_ref, &sid_clone, turn_id);
                    let _ = tx.send(AgentSessionEvent::Error {
                        message: format!("failed to spawn `{}`: {err}", binary.display()),
                    });
                    let _ = tx.send(AgentSessionEvent::TurnFinished);
                    return;
                }
            };

            let stdout = child.stdout.take();
            let stderr = child.stderr.take();

            let stderr_task = tokio::spawn(async move {
                let mut collected = String::new();
                if let Some(err_stream) = stderr {
                    let mut reader = BufReader::new(err_stream).lines();
                    while let Ok(Some(line)) = reader.next_line().await {
                        if collected.len() < 4096 {
                            if !collected.is_empty() {
                                collected.push('\n');
                            }
                            collected.push_str(&line);
                        }
                    }
                }
                collected
            });
            struct AbortOnDrop(tokio::task::AbortHandle);
            impl Drop for AbortOnDrop {
                fn drop(&mut self) {
                    self.0.abort();
                }
            }
            let _stderr_guard = AbortOnDrop(stderr_task.abort_handle());

            let mut tool_names: HashMap<String, String> = HashMap::new();
            if let Some(out_stream) = stdout {
                let mut lines = BufReader::new(out_stream).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    for event in parse_ndjson_event_with_state(runtime, &line, &mut tool_names) {
                        if let AgentSessionEvent::SessionReady {
                            provider_session_id: Some(ref new_sid),
                        } = event
                            && let Some(entry) = lock_unpoisoned(&sessions_ref).get_mut(&sid_clone)
                        {
                            entry.provider_session_id = Some(new_sid.clone());
                        }
                        // Defer TurnFinished until child.wait() + stderr drain complete and the
                        // runtime transitions back to accept-ready.
                        if matches!(event, AgentSessionEvent::TurnFinished) {
                            continue;
                        }
                        let _ = tx.send(event);
                    }
                }
            }

            let wait_result = child.wait().await;
            let stderr_text = stderr_task.await.unwrap_or_default();
            match wait_result {
                Ok(exit) if !exit.success() => {
                    let message = if !stderr_text.trim().is_empty() {
                        stderr_text.trim().to_owned()
                    } else if let Some(code) = exit.code() {
                        format!("{} exited with status code {code}", runtime.display_name())
                    } else {
                        format!("{} terminated abnormally ({exit})", runtime.display_name())
                    };
                    let _ = tx.send(AgentSessionEvent::Error { message });
                }
                Err(err) => {
                    let _ = tx.send(AgentSessionEvent::Error {
                        message: format!(
                            "failed while waiting for {}: {err}",
                            runtime.display_name()
                        ),
                    });
                }
                Ok(_) => {}
            }

            // Transition back to accept-ready BEFORE notifying the UI with TurnFinished.
            clear_active_turn(&sessions_ref, &sid_clone, turn_id);
            let _ = tx.send(AgentSessionEvent::TurnFinished);
        });

        session.active_turn = Some((turn_id, join_handle));
        Ok(())
    }

    async fn stop_session(&self, session_id: &AgentSessionId) -> Result<(), PodraError> {
        let removed = lock_unpoisoned(&self.sessions).remove(session_id);
        if let Some(mut session) = removed {
            // Cancel and await the active turn task BEFORE deleting temp files or the scratch
            // workspace, ensuring the kill_on_drop child has exited first.
            if let Some((_, handle)) = session.active_turn.take() {
                handle.abort();
                let _ = handle.await;
            }
            session.cleanup_files();
            let _ = session.tx.send(AgentSessionEvent::Exited {
                status_code: Some(0),
            });
        }
        Ok(())
    }
}

fn clear_active_turn(
    sessions: &Arc<Mutex<HashMap<AgentSessionId, ActiveCliSession>>>,
    session_id: &AgentSessionId,
    turn_id: u64,
) {
    if let Some(entry) = lock_unpoisoned(sessions).get_mut(session_id)
        && entry
            .active_turn
            .as_ref()
            .is_some_and(|(active_id, _)| *active_id == turn_id)
    {
        entry.active_turn = None;
    }
}

fn prepare_mcp_wiring(
    spec: &AgentSessionSpec,
    correlation_key: &str,
) -> Result<SessionMcpWiring, PodraError> {
    let mut mcp_args = Vec::new();
    if let Some(ref sock) = spec.custom_socket {
        mcp_args.push("--socket".to_owned());
        mcp_args.push(sock.to_string_lossy().into_owned());
    }
    mcp_args.push("mcp".to_owned());
    mcp_args.push("--agent".to_owned());
    mcp_args.push(spec.runtime.display_name().to_owned());
    mcp_args.push("--worktree".to_owned());
    mcp_args.push(correlation_key.to_owned());

    match spec.runtime {
        AgentRuntimeKind::ClaudeCode => {
            let tmp_path = write_temp_mcp_json("podra-claude-mcp", &spec.podra_bin, &mcp_args)?;
            let path_str = tmp_path.to_string_lossy().into_owned();
            Ok(SessionMcpWiring {
                temp_file: Some(tmp_path),
                extra_args: vec!["--mcp-config".to_owned(), path_str],
                extra_env: Vec::new(),
            })
        }
        AgentRuntimeKind::GeminiCli => {
            let tmp_path = write_temp_mcp_json("podra-gemini-mcp", &spec.podra_bin, &mcp_args)?;
            let path_str = tmp_path.to_string_lossy().into_owned();
            Ok(SessionMcpWiring {
                temp_file: Some(tmp_path),
                extra_args: Vec::new(),
                extra_env: vec![("GEMINI_CLI_SYSTEM_SETTINGS_PATH".to_owned(), path_str)],
            })
        }
        AgentRuntimeKind::OpenCode => {
            let mut cmd_vec = Vec::with_capacity(1 + mcp_args.len());
            cmd_vec.push(spec.podra_bin.to_string_lossy().into_owned());
            cmd_vec.extend(mcp_args);
            let payload = json!({
                "mcp": {
                    "podra": {
                        "type": "local",
                        "command": cmd_vec,
                        "enabled": true
                    }
                }
            });
            let content = serde_json::to_string(&payload).map_err(|err| PodraError::Protocol {
                message: format!("failed to serialize OpenCode MCP config: {err}"),
            })?;
            Ok(SessionMcpWiring {
                temp_file: None,
                extra_args: Vec::new(),
                extra_env: vec![("OPENCODE_CONFIG_CONTENT".to_owned(), content)],
            })
        }
        AgentRuntimeKind::Codex => {
            let cmd_toml =
                toml_edit::Value::from(spec.podra_bin.to_string_lossy().as_ref()).to_string();
            let mut args_arr = toml_edit::Array::new();
            for arg in &mcp_args {
                args_arr.push(arg.as_str());
            }
            let args_toml = toml_edit::Value::Array(args_arr).to_string();
            Ok(SessionMcpWiring {
                temp_file: None,
                extra_args: vec![
                    "-c".to_owned(),
                    format!("mcp_servers.podra.command={cmd_toml}"),
                    "-c".to_owned(),
                    format!("mcp_servers.podra.args={args_toml}"),
                    "-c".to_owned(),
                    "mcp_servers.podra.enabled=true".to_owned(),
                ],
                extra_env: Vec::new(),
            })
        }
    }
}

fn write_temp_mcp_json(
    prefix: &str,
    podra_bin: &std::path::Path,
    mcp_args: &[String],
) -> Result<PathBuf, PodraError> {
    let tmp_path =
        std::env::temp_dir().join(format!("{prefix}-{}.json", uuid::Uuid::new_v4().simple()));
    let payload = json!({
        "mcpServers": {
            "podra": {
                "command": podra_bin.to_string_lossy(),
                "args": mcp_args
            }
        }
    });
    let bytes = serde_json::to_vec_pretty(&payload).map_err(|err| PodraError::Protocol {
        message: format!("failed to serialize MCP config: {err}"),
    })?;
    fs::write(&tmp_path, bytes).map_err(|err| PodraError::Transport {
        message: format!(
            "failed to write temp MCP config {}: {err}",
            tmp_path.display()
        ),
    })?;
    Ok(tmp_path)
}

fn build_turn_args(
    runtime: AgentRuntimeKind,
    prompt: &str,
    provider_session_id: Option<&str>,
    extra_args: &[String],
    skip_git_check: bool,
) -> Vec<String> {
    let mut args = Vec::new();
    match runtime {
        AgentRuntimeKind::GeminiCli => {
            args.push("-p".to_owned());
            args.push(prompt.to_owned());
            args.push("-o".to_owned());
            args.push("stream-json".to_owned());
            if let Some(sid) = provider_session_id {
                args.push("--resume".to_owned());
                args.push(sid.to_owned());
            }
        }
        AgentRuntimeKind::ClaudeCode => {
            args.push("-p".to_owned());
            args.push(prompt.to_owned());
            args.push("--output-format".to_owned());
            args.push("stream-json".to_owned());
            args.push("--verbose".to_owned());
            args.extend(extra_args.iter().cloned());
            if let Some(sid) = provider_session_id {
                args.push("--resume".to_owned());
                args.push(sid.to_owned());
            }
        }
        AgentRuntimeKind::Codex => {
            // Global `-c` config overrides precede the `exec` subcommand.
            args.extend(extra_args.iter().cloned());
            args.push("exec".to_owned());
            if let Some(sid) = provider_session_id {
                args.push("resume".to_owned());
                args.push(sid.to_owned());
            }
            if skip_git_check {
                args.push("--skip-git-repo-check".to_owned());
            }
            args.push("--json".to_owned());
            args.push("--".to_owned());
            args.push(prompt.to_owned());
        }
        AgentRuntimeKind::OpenCode => {
            args.push("run".to_owned());
            args.push("--format".to_owned());
            args.push("json".to_owned());
            if let Some(sid) = provider_session_id {
                args.push("--session".to_owned());
                args.push(sid.to_owned());
            }
            args.push("--".to_owned());
            args.push(prompt.to_owned());
        }
    }
    args
}

/// Parses one NDJSON line emitted by Gemini CLI, Claude Code, Codex, or OpenCode into normalized
/// [`AgentSessionEvent`]s. Unrecognized or non-JSON lines are safely ignored.
#[must_use]
pub fn parse_ndjson_event(runtime: AgentRuntimeKind, line: &str) -> Vec<AgentSessionEvent> {
    let mut tool_names = HashMap::new();
    parse_ndjson_event_with_state(runtime, line, &mut tool_names)
}

/// Stateful variant of [`parse_ndjson_event`] that retains `tool_id` → `tool_name` mappings across
/// lines within a turn (required for Gemini CLI `tool_result` correlation).
#[must_use]
pub fn parse_ndjson_event_with_state(
    runtime: AgentRuntimeKind,
    line: &str,
    tool_names: &mut HashMap<String, String>,
) -> Vec<AgentSessionEvent> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        return Vec::new();
    };
    let mut events = Vec::new();
    let event_type = val.get("type").and_then(Value::as_str).unwrap_or("");

    // Capture provider session / thread ID for multi-turn `--resume`.
    if let Some(sid) = val
        .get("session_id")
        .or_else(|| val.get("sessionId"))
        .or_else(|| val.get("sessionID"))
        .or_else(|| val.get("thread_id"))
        .and_then(Value::as_str)
        && !sid.is_empty()
    {
        events.push(AgentSessionEvent::SessionReady {
            provider_session_id: Some(sid.to_owned()),
        });
    }

    match runtime {
        AgentRuntimeKind::GeminiCli => match event_type {
            "message" => {
                let role = val.get("role").and_then(Value::as_str).unwrap_or("");
                if (role == "assistant" || role == "model")
                    && let Some(content) = val.get("content").and_then(Value::as_str)
                    && !content.is_empty()
                {
                    events.push(AgentSessionEvent::AssistantDelta {
                        text: content.to_owned(),
                    });
                }
            }
            "tool_use" => {
                if let Some(name) = val
                    .get("tool_name")
                    .or_else(|| val.get("name"))
                    .and_then(Value::as_str)
                {
                    if let Some(tool_id) = val.get("tool_id").and_then(Value::as_str)
                        && !tool_id.is_empty()
                    {
                        tool_names.insert(tool_id.to_owned(), name.to_owned());
                    }
                    events.push(AgentSessionEvent::ToolActivity {
                        name: name.to_owned(),
                        status: ToolActivityStatus::Running,
                    });
                }
            }
            "tool_result" => {
                let name = val
                    .get("tool_name")
                    .or_else(|| val.get("name"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or_else(|| {
                        val.get("tool_id")
                            .and_then(Value::as_str)
                            .and_then(|id| tool_names.remove(id))
                    })
                    .unwrap_or_else(|| "tool".to_owned());
                let status = if val.get("status").and_then(Value::as_str) == Some("error") {
                    ToolActivityStatus::Failed
                } else {
                    ToolActivityStatus::Succeeded
                };
                events.push(AgentSessionEvent::ToolActivity { name, status });
            }
            "result" => events.push(AgentSessionEvent::TurnFinished),
            "error" => {
                if let Some(msg) = val.get("message").and_then(Value::as_str) {
                    events.push(AgentSessionEvent::Error {
                        message: msg.to_owned(),
                    });
                }
            }
            _ => {}
        },
        AgentRuntimeKind::ClaudeCode => match event_type {
            "assistant" => {
                if let Some(blocks) = val
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    for block in blocks {
                        match block.get("type").and_then(Value::as_str) {
                            Some("text") => {
                                if let Some(text) = block.get("text").and_then(Value::as_str)
                                    && !text.is_empty()
                                {
                                    events.push(AgentSessionEvent::AssistantDelta {
                                        text: text.to_owned(),
                                    });
                                }
                            }
                            Some("tool_use") => {
                                if let Some(name) = block.get("name").and_then(Value::as_str) {
                                    events.push(AgentSessionEvent::ToolActivity {
                                        name: name.to_owned(),
                                        status: ToolActivityStatus::Running,
                                    });
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            "result" => {
                if val.get("is_error").and_then(Value::as_bool) == Some(true)
                    && let Some(msg) = val.get("result").and_then(Value::as_str)
                {
                    events.push(AgentSessionEvent::Error {
                        message: msg.to_owned(),
                    });
                }
                events.push(AgentSessionEvent::TurnFinished);
            }
            _ => {}
        },
        AgentRuntimeKind::Codex => match event_type {
            "item.completed" => {
                if let Some(item) = val.get("item") {
                    match item.get("type").and_then(Value::as_str) {
                        Some("agent_message") => {
                            if let Some(text) = item.get("text").and_then(Value::as_str)
                                && !text.is_empty()
                            {
                                events.push(AgentSessionEvent::AssistantDelta {
                                    text: text.to_owned(),
                                });
                            }
                        }
                        Some("mcp_tool_call") | Some("command_execution") => {
                            let name = item
                                .get("tool")
                                .or_else(|| item.get("command"))
                                .and_then(Value::as_str)
                                .unwrap_or("tool");
                            let failed =
                                item.get("status").and_then(Value::as_str) == Some("failed");
                            events.push(AgentSessionEvent::ToolActivity {
                                name: name.to_owned(),
                                status: if failed {
                                    ToolActivityStatus::Failed
                                } else {
                                    ToolActivityStatus::Succeeded
                                },
                            });
                        }
                        _ => {}
                    }
                }
            }
            "turn.completed" => events.push(AgentSessionEvent::TurnFinished),
            "error" | "turn.failed" => {
                let msg = val
                    .get("message")
                    .or_else(|| val.get("error").and_then(|e| e.get("message")))
                    .and_then(Value::as_str)
                    .unwrap_or("Codex turn failed");
                events.push(AgentSessionEvent::Error {
                    message: msg.to_owned(),
                });
                events.push(AgentSessionEvent::TurnFinished);
            }
            _ => {}
        },
        AgentRuntimeKind::OpenCode => match event_type {
            "text" => {
                if let Some(text) = val
                    .get("part")
                    .and_then(|p| p.get("text"))
                    .or_else(|| val.get("text"))
                    .and_then(Value::as_str)
                    && !text.is_empty()
                {
                    events.push(AgentSessionEvent::AssistantDelta {
                        text: text.to_owned(),
                    });
                }
            }
            "tool_use" => {
                let name = val
                    .get("part")
                    .and_then(|p| p.get("tool"))
                    .or_else(|| val.get("tool"))
                    .and_then(Value::as_str)
                    .unwrap_or("tool");
                events.push(AgentSessionEvent::ToolActivity {
                    name: name.to_owned(),
                    status: ToolActivityStatus::Succeeded,
                });
            }
            "step_finish" | "done" => events.push(AgentSessionEvent::TurnFinished),
            "error" => {
                if let Some(msg) = val.get("message").and_then(Value::as_str) {
                    events.push(AgentSessionEvent::Error {
                        message: msg.to_owned(),
                    });
                }
            }
            _ => {}
        },
    }

    events
}
