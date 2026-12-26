use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::PodraError;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::agent::{
    AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionHandle, AgentSessionId,
    AgentSessionSpec, ToolActivityStatus, lock_unpoisoned, resolve_cli_binary,
};
use crate::mcp_config::enable_podra_mcp;

struct ActiveCliSession {
    runtime: AgentRuntimeKind,
    binary: PathBuf,
    workspace_dir: PathBuf,
    scratch_workspace: bool,
    provider_session_id: Option<String>,
    temp_mcp_config: Option<PathBuf>,
    tx: mpsc::UnboundedSender<AgentSessionEvent>,
    active_turn: Option<AbortHandle>,
}

impl Drop for ActiveCliSession {
    fn drop(&mut self) {
        if let Some(handle) = self.active_turn.take() {
            handle.abort();
        }
        if let Some(path) = self.temp_mcp_config.take() {
            let _ = fs::remove_file(path);
        }
        if self.scratch_workspace {
            let _ = fs::remove_dir_all(&self.workspace_dir);
        }
    }
}

/// Production Seam 4 adapter spawning local coding-agent CLIs (`gemini`, `claude`, `codex`,
/// `opencode`) in headless structured JSON-stream mode with automatic `podra mcp` wiring.
#[derive(Default)]
pub struct CliAgentRuntime {
    sessions: Arc<Mutex<HashMap<AgentSessionId, ActiveCliSession>>>,
}

impl CliAgentRuntime {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AgentRuntime for CliAgentRuntime {
    async fn start_session(
        &self,
        spec: AgentSessionSpec,
    ) -> Result<AgentSessionHandle, PodraError> {
        let binary = resolve_cli_binary(spec.runtime.binary_name()).ok_or_else(|| {
            PodraError::Transport {
                message: format!(
                    "{} (`{}`) was not found on PATH — install it first or use External IDE mode",
                    spec.runtime.display_name(),
                    spec.runtime.binary_name()
                ),
            }
        })?;

        let session_id = AgentSessionId::generate();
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

        let temp_mcp_config = prepare_mcp_wiring(&spec, &workspace_dir, scratch_workspace)?;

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
                temp_mcp_config,
                tx,
                active_turn: None,
            },
        );

        Ok(AgentSessionHandle {
            session_id,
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
            return Ok(());
        }

        let (runtime, binary, workspace_dir, provider_sid, temp_mcp_config, tx) = {
            let guard = lock_unpoisoned(&self.sessions);
            let session = guard.get(session_id).ok_or_else(|| PodraError::Transport {
                message: format!("unknown agent session `{session_id}`"),
            })?;
            if session
                .active_turn
                .as_ref()
                .is_some_and(|h| !h.is_finished())
            {
                return Err(PodraError::Protocol {
                    message: "agent is already processing a prompt; wait for it to finish"
                        .to_owned(),
                });
            }
            (
                session.runtime,
                session.binary.clone(),
                session.workspace_dir.clone(),
                session.provider_session_id.clone(),
                session.temp_mcp_config.clone(),
                session.tx.clone(),
            )
        };

        let args = build_turn_args(
            runtime,
            &trimmed,
            provider_sid.as_deref(),
            temp_mcp_config.as_deref(),
        );
        let sessions_ref = Arc::clone(&self.sessions);
        let sid_clone = session_id.clone();

        let join_handle = tokio::spawn(async move {
            let mut cmd = Command::new(&binary);
            cmd.args(&args)
                .current_dir(&workspace_dir)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);

            let mut child = match cmd.spawn() {
                Ok(child) => child,
                Err(err) => {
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

            let mut saw_turn_finished = false;
            if let Some(out_stream) = stdout {
                let mut lines = BufReader::new(out_stream).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    for event in parse_ndjson_event(runtime, &line) {
                        if let AgentSessionEvent::SessionReady {
                            provider_session_id: Some(ref new_sid),
                        } = event
                            && let Some(entry) = lock_unpoisoned(&sessions_ref).get_mut(&sid_clone)
                        {
                            entry.provider_session_id = Some(new_sid.clone());
                        }
                        if matches!(event, AgentSessionEvent::TurnFinished) {
                            saw_turn_finished = true;
                        }
                        let _ = tx.send(event);
                    }
                }
            }

            let status = child.wait().await.ok();
            let stderr_text = stderr_task.await.unwrap_or_default();
            if let Some(exit) = status
                && !exit.success()
                && !stderr_text.trim().is_empty()
            {
                let _ = tx.send(AgentSessionEvent::Error {
                    message: stderr_text.trim().to_owned(),
                });
            }
            if !saw_turn_finished {
                let _ = tx.send(AgentSessionEvent::TurnFinished);
            }
        });

        if let Some(session) = lock_unpoisoned(&self.sessions).get_mut(session_id) {
            session.active_turn = Some(join_handle.abort_handle());
        }
        Ok(())
    }

    async fn stop_session(&self, session_id: &AgentSessionId) -> Result<(), PodraError> {
        if let Some(session) = lock_unpoisoned(&self.sessions).remove(session_id) {
            let _ = session.tx.send(AgentSessionEvent::Exited {
                status_code: Some(0),
            });
            drop(session);
        }
        Ok(())
    }
}

fn prepare_mcp_wiring(
    spec: &AgentSessionSpec,
    workspace_dir: &Path,
    scratch_workspace: bool,
) -> Result<Option<PathBuf>, PodraError> {
    let mut mcp_args = Vec::new();
    if let Some(ref sock) = spec.custom_socket {
        mcp_args.push("--socket".to_owned());
        mcp_args.push(sock.to_string_lossy().into_owned());
    }
    mcp_args.push("mcp".to_owned());
    mcp_args.push("--agent".to_owned());
    mcp_args.push(spec.runtime.display_name().to_owned());
    mcp_args.push("--worktree".to_owned());
    mcp_args.push(spec.label.clone());

    match spec.runtime {
        AgentRuntimeKind::ClaudeCode => {
            let tmp_path = std::env::temp_dir().join(format!(
                "podra-claude-mcp-{}.json",
                uuid::Uuid::new_v4().simple()
            ));
            let payload = json!({
                "mcpServers": {
                    "podra": {
                        "command": spec.podra_bin.to_string_lossy(),
                        "args": mcp_args
                    }
                }
            });
            let bytes =
                serde_json::to_vec_pretty(&payload).map_err(|err| PodraError::Protocol {
                    message: format!("failed to serialize Claude MCP config: {err}"),
                })?;
            fs::write(&tmp_path, bytes).map_err(|err| PodraError::Transport {
                message: format!(
                    "failed to write temp Claude MCP config {}: {err}",
                    tmp_path.display()
                ),
            })?;
            Ok(Some(tmp_path))
        }
        AgentRuntimeKind::GeminiCli if scratch_workspace => {
            let gemini_dir = workspace_dir.join(".gemini");
            fs::create_dir_all(&gemini_dir).map_err(|err| PodraError::Transport {
                message: format!("failed to create {}: {err}", gemini_dir.display()),
            })?;
            let settings_path = gemini_dir.join("settings.json");
            let payload = json!({
                "mcpServers": {
                    "podra": {
                        "command": spec.podra_bin.to_string_lossy(),
                        "args": mcp_args
                    }
                }
            });
            let bytes =
                serde_json::to_vec_pretty(&payload).map_err(|err| PodraError::Protocol {
                    message: format!("failed to serialize Gemini MCP config: {err}"),
                })?;
            fs::write(&settings_path, bytes).map_err(|err| PodraError::Transport {
                message: format!("failed to write {}: {err}", settings_path.display()),
            })?;
            Ok(None)
        }
        AgentRuntimeKind::GeminiCli | AgentRuntimeKind::Codex | AgentRuntimeKind::OpenCode => {
            if let Some(home) = dirs::home_dir() {
                enable_podra_mcp(
                    spec.runtime.mcp_client_kind(),
                    &home,
                    &spec.podra_bin,
                    spec.custom_socket.as_deref(),
                )?;
            }
            Ok(None)
        }
    }
}

fn build_turn_args(
    runtime: AgentRuntimeKind,
    prompt: &str,
    provider_session_id: Option<&str>,
    temp_mcp_config: Option<&Path>,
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
            if let Some(cfg) = temp_mcp_config {
                args.push("--mcp-config".to_owned());
                args.push(cfg.to_string_lossy().into_owned());
            }
            if let Some(sid) = provider_session_id {
                args.push("--resume".to_owned());
                args.push(sid.to_owned());
            }
        }
        AgentRuntimeKind::Codex => {
            args.push("exec".to_owned());
            if let Some(sid) = provider_session_id {
                args.push("resume".to_owned());
                args.push(sid.to_owned());
            }
            args.push("--json".to_owned());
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
            args.push(prompt.to_owned());
        }
    }
    args
}

/// Parses one NDJSON line emitted by Gemini CLI, Claude Code, Codex, or OpenCode into normalized
/// [`AgentSessionEvent`]s. Unrecognized or non-JSON lines are safely ignored.
#[must_use]
pub fn parse_ndjson_event(runtime: AgentRuntimeKind, line: &str) -> Vec<AgentSessionEvent> {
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
                    .unwrap_or("tool");
                let status = if val.get("status").and_then(Value::as_str) == Some("error") {
                    ToolActivityStatus::Failed
                } else {
                    ToolActivityStatus::Succeeded
                };
                events.push(AgentSessionEvent::ToolActivity {
                    name: name.to_owned(),
                    status,
                });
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
