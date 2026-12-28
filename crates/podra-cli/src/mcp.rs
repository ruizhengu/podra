use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use podra_core::{
    AcquireRequest, AgentIdentity, DeviceKind, DeviceOp, DeviceOpResult, DeviceSpec, FleetControl,
    LeaseId, PodraError, SnapshotOp, Target,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::task::JoinSet;
use uuid::Uuid;

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_MCP_LINE_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONCURRENT_MCP_REQUESTS: usize = 64;
/// Bounded grace period to finish already-dispatched requests when stdin closes cleanly (e.g.,
/// piped JSON-RPC batches) before aborting any remaining parked calls and releasing leases.
const EOF_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

const ERR_PARSE: i32 = -32700;
const ERR_INVALID_REQUEST: i32 = -32600;
const ERR_METHOD_NOT_FOUND: i32 = -32601;
const ERR_INVALID_PARAMS: i32 = -32602;

/// Configuration for a stateful `podra mcp` stdio session.
#[derive(Debug, Clone, Default)]
pub struct McpServerConfig {
    /// Optional explicit agent name override (otherwise derived from MCP `initialize.clientInfo`).
    pub agent_name_override: Option<String>,
    /// Optional git worktree or task label shown in the Agent Dock (e.g. `fix-auth`).
    pub worktree: Option<String>,
}

/// Stateful Model Context Protocol (MCP) server over newline-delimited JSON-RPC 2.0 stdio.
///
/// Tracks leases acquired during the session so that:
/// - Tools can omit `lease_id` to operate on the session's active lease.
/// - Disconnecting (EOF on stdin) automatically releases all leases acquired by this session.
/// - Parked calls during `HumanTakeover` do not block concurrent `ping` or `device_list` requests.
pub struct McpServer {
    fleet: Arc<dyn FleetControl>,
    config: McpServerConfig,
}

struct SessionState {
    agent: AgentIdentity,
    default_lease: Option<LeaseId>,
    owned_leases: BTreeSet<LeaseId>,
    closing: bool,
}

impl SessionState {
    fn new(config: &McpServerConfig) -> Self {
        let fallback_name = config
            .agent_name_override
            .clone()
            .unwrap_or_else(|| "mcp-agent".to_owned());
        let mut agent =
            AgentIdentity::new(fallback_name).with_session_id(format!("mcp-{}", Uuid::new_v4()));
        if let Some(worktree) = &config.worktree {
            agent = agent.with_worktree(worktree.clone());
        }
        Self {
            agent: agent.normalized(),
            default_lease: None,
            owned_leases: BTreeSet::new(),
            closing: false,
        }
    }

    fn apply_client_info(
        &mut self,
        name: &str,
        version: Option<&str>,
        override_name: Option<&str>,
    ) {
        if override_name.is_some() {
            return;
        }
        let label = match version.map(str::trim).filter(|v| !v.is_empty()) {
            Some(ver) => format!("{name}@{ver}"),
            None => name.to_owned(),
        };
        let mut updated = AgentIdentity::new(label);
        if let Some(sid) = &self.agent.session_id {
            updated = updated.with_session_id(sid.clone());
        }
        if let Some(wt) = &self.agent.worktree {
            updated = updated.with_worktree(wt.clone());
        }
        self.agent = updated.normalized();
    }

    fn resolve_lease(&self, explicit: Option<&str>) -> Result<LeaseId, PodraError> {
        if let Some(raw) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
            let lease_id = LeaseId::new(raw);
            if !self.owned_leases.contains(&lease_id) {
                return Err(PodraError::InvalidLease { lease_id });
            }
            return Ok(lease_id);
        }
        self.default_lease
            .clone()
            .ok_or_else(|| PodraError::Protocol {
                message: "no active lease in this MCP session; call device_acquire first"
                    .to_owned(),
            })
    }

    /// Records `lease_id` if the session is still open; returns `false` if the session is already
    /// closing so the caller can immediately release the newly acquired lease.
    fn record_lease(&mut self, lease_id: LeaseId) -> bool {
        if self.closing {
            return false;
        }
        self.owned_leases.insert(lease_id.clone());
        self.default_lease = Some(lease_id);
        true
    }

    fn forget_lease(&mut self, lease_id: &LeaseId) {
        self.owned_leases.remove(lease_id);
        if self.default_lease.as_ref() == Some(lease_id) {
            self.default_lease = self.owned_leases.iter().next().cloned();
        }
    }

    fn begin_close_and_drain(&mut self) -> Vec<LeaseId> {
        self.closing = true;
        self.default_lease = None;
        std::mem::take(&mut self.owned_leases).into_iter().collect()
    }
}

fn lock_session(session: &Mutex<SessionState>) -> MutexGuard<'_, SessionState> {
    session
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    #[serde(default)]
    jsonrpc: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present_option")]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

fn deserialize_present_option<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Value::deserialize(deserializer)?))
}

fn is_valid_jsonrpc_id(id: &Value) -> bool {
    matches!(id, Value::String(_) | Value::Number(_))
}

#[derive(Debug, Serialize)]
struct JsonRpcResponse {
    jsonrpc: &'static str,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
struct JsonRpcError {
    code: i32,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

impl JsonRpcResponse {
    fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: Some(result),
            error: None,
        }
    }

    fn err(id: Value, code: i32, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data,
            }),
        }
    }
}

impl McpServer {
    #[must_use]
    pub fn new(fleet: Arc<dyn FleetControl>, config: McpServerConfig) -> Self {
        Self { fleet, config }
    }

    /// Runs the JSON-RPC 2.0 MCP loop until `reader` reaches EOF or errors, unconditionally
    /// cancelling in-flight handlers and releasing any session-owned leases on exit.
    pub async fn serve<R, W>(self, reader: R, writer: W) -> Result<(), PodraError>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let writer = Arc::new(AsyncMutex::new(writer));
        let session = Arc::new(Mutex::new(SessionState::new(&self.config)));
        let override_name = Arc::new(self.config.agent_name_override.clone());
        let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_MCP_REQUESTS));
        let mut tasks = JoinSet::new();

        let loop_res = self
            .serve_loop(
                reader,
                &writer,
                &session,
                &override_name,
                &permits,
                &mut tasks,
            )
            .await;

        // When stdin reaches clean EOF (e.g. piped batch requests), let already-dispatched
        // handlers finish writing their responses before closing the session and releasing leases.
        if loop_res.is_ok() && !tasks.is_empty() {
            let _ = tokio::time::timeout(EOF_DRAIN_TIMEOUT, async {
                while tasks.join_next().await.is_some() {}
            })
            .await;
        }

        // Mark session closing before aborting any still-parked handlers so a concurrent acquire
        // that finishes racing shutdown immediately releases its lease instead of leaking it.
        let owned = lock_session(&session).begin_close_and_drain();
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        let late_owned = lock_session(&session).begin_close_and_drain();

        for lease_id in owned.into_iter().chain(late_owned) {
            match self.fleet.release(&lease_id).await {
                Ok(()) | Err(PodraError::InvalidLease { .. }) => {}
                Err(PodraError::PausedByHuman { device_id, .. }) => {
                    tracing::warn!(
                        %lease_id,
                        %device_id,
                        "MCP session disconnected while device is in HumanTakeover; deferring lease release to human"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        %lease_id,
                        error = %err,
                        "failed to release MCP session lease on disconnect"
                    );
                }
            }
        }

        loop_res
    }

    async fn serve_loop<R, W>(
        &self,
        mut reader: R,
        writer: &Arc<AsyncMutex<W>>,
        session: &Arc<Mutex<SessionState>>,
        override_name: &Arc<Option<String>>,
        permits: &Arc<Semaphore>,
        tasks: &mut JoinSet<()>,
    ) -> Result<(), PodraError>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        loop {
            // Reap completed handler tasks so long-lived sessions do not accumulate JoinHandles.
            while tasks.try_join_next().is_some() {}

            let Some(line) = read_bounded_line(&mut reader).await? else {
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }

            let req: JsonRpcRequest = match serde_json::from_str(trimmed) {
                Ok(parsed) => parsed,
                Err(err) => {
                    let resp = JsonRpcResponse::err(
                        Value::Null,
                        ERR_PARSE,
                        format!("parse error: {err}"),
                        None,
                    );
                    write_json_line(writer, &resp).await?;
                    continue;
                }
            };

            if req.jsonrpc.as_deref() != Some("2.0") {
                if let Some(id) = req.id.filter(is_valid_jsonrpc_id) {
                    let resp = JsonRpcResponse::err(
                        id,
                        ERR_INVALID_REQUEST,
                        "jsonrpc must be \"2.0\"",
                        None,
                    );
                    write_json_line(writer, &resp).await?;
                }
                continue;
            }

            // Notifications (no `id`) receive no response.
            let Some(id) = req.id else {
                continue;
            };
            if !is_valid_jsonrpc_id(&id) {
                let resp = JsonRpcResponse::err(
                    Value::Null,
                    ERR_INVALID_REQUEST,
                    "jsonrpc `id` must be a string or number",
                    None,
                );
                write_json_line(writer, &resp).await?;
                continue;
            }

            // Handle `initialize` inline so immediately pipelined `tools/call` requests
            // always observe the captured `clientInfo` attribution.
            if req.method == "initialize" {
                let response =
                    handle_initialize(session, override_name.as_deref(), id, &req.params);
                write_json_line(writer, &response).await?;
                continue;
            }

            let Ok(permit) = Arc::clone(permits).acquire_owned().await else {
                break;
            };
            let fleet = Arc::clone(&self.fleet);
            let session = Arc::clone(session);
            let writer_clone = Arc::clone(writer);
            let method = req.method;
            let params = req.params;

            tasks.spawn(async move {
                let _permit = permit;
                let response = dispatch_request(&fleet, &session, id, &method, params).await;
                let _ = write_json_line(&writer_clone, &response).await;
            });
        }

        Ok(())
    }
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<Option<String>, PodraError> {
    let mut buf = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|err| PodraError::Transport {
                message: format!("failed reading MCP stdin: {err}"),
            })?;
        if available.is_empty() {
            break;
        }
        let (take, found_newline) = match available.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (available.len(), false),
        };
        if buf.len().saturating_add(take) > MAX_MCP_LINE_BYTES {
            return Err(PodraError::Protocol {
                message: format!("MCP message exceeded {MAX_MCP_LINE_BYTES} byte limit"),
            });
        }
        buf.extend_from_slice(&available[..take]);
        reader.consume(take);
        if found_newline {
            break;
        }
    }

    if buf.is_empty() {
        return Ok(None);
    }

    String::from_utf8(buf)
        .map(Some)
        .map_err(|err| PodraError::Protocol {
            message: format!("invalid UTF-8 on MCP stdin: {err}"),
        })
}

async fn write_json_line<W: AsyncWrite + Unpin>(
    writer: &Arc<AsyncMutex<W>>,
    response: &JsonRpcResponse,
) -> Result<(), PodraError> {
    let mut line = serde_json::to_string(response).map_err(|err| PodraError::Protocol {
        message: format!("failed to serialize MCP response: {err}"),
    })?;
    line.push('\n');

    let mut guard = writer.lock().await;
    guard
        .write_all(line.as_bytes())
        .await
        .map_err(|err| PodraError::Transport {
            message: format!("failed to write MCP stdout: {err}"),
        })?;
    guard.flush().await.map_err(|err| PodraError::Transport {
        message: format!("failed to flush MCP stdout: {err}"),
    })
}

fn handle_initialize(
    session: &Arc<Mutex<SessionState>>,
    agent_name_override: Option<&str>,
    id: Value,
    params: &Value,
) -> JsonRpcResponse {
    if let Some(client_info) = params.get("clientInfo").and_then(Value::as_object)
        && let Some(name) = client_info.get("name").and_then(Value::as_str)
    {
        let version = client_info.get("version").and_then(Value::as_str);
        lock_session(session).apply_client_info(name, version, agent_name_override);
    }
    JsonRpcResponse::ok(
        id,
        json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "tools": {
                    "listChanged": false
                }
            },
            "serverInfo": {
                "name": "podra",
                "version": env!("CARGO_PKG_VERSION")
            }
        }),
    )
}

async fn dispatch_request(
    fleet: &Arc<dyn FleetControl>,
    session: &Arc<Mutex<SessionState>>,
    id: Value,
    method: &str,
    params: Value,
) -> JsonRpcResponse {
    match method {
        "ping" => JsonRpcResponse::ok(id, json!({})),
        "tools/list" => JsonRpcResponse::ok(id, json!({ "tools": tool_definitions() })),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return JsonRpcResponse::err(
                    id,
                    ERR_INVALID_PARAMS,
                    "missing required `name` parameter",
                    None,
                );
            };
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));

            match call_tool(fleet, session, name, arguments).await {
                Ok(result) => JsonRpcResponse::ok(id, result),
                Err(err) => JsonRpcResponse::ok(id, tool_error_result(&err)),
            }
        }
        other => JsonRpcResponse::err(
            id,
            ERR_METHOD_NOT_FOUND,
            format!("method not found: `{other}`"),
            None,
        ),
    }
}

fn tool_text_result<T: Serialize>(value: &T) -> Result<Value, PodraError> {
    let text = serde_json::to_string_pretty(value).map_err(|err| PodraError::Protocol {
        message: format!("failed to serialize tool result: {err}"),
    })?;
    Ok(json!({
        "content": [
            {
                "type": "text",
                "text": text
            }
        ],
        "isError": false
    }))
}

fn tool_error_result(err: &PodraError) -> Value {
    let payload = serde_json::to_string_pretty(&json!({
        "error": err,
        "message": err.to_string(),
    }))
    .unwrap_or_else(|_| err.to_string());
    json!({
        "content": [
            {
                "type": "text",
                "text": payload
            }
        ],
        "isError": true
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyArgs {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaseOnlyArgs {
    #[serde(default)]
    lease_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotNameArgs {
    #[serde(default)]
    lease_id: Option<String>,
    name: String,
}

async fn exec_leased(
    fleet: &Arc<dyn FleetControl>,
    session: &Arc<Mutex<SessionState>>,
    lease_id: Option<&str>,
    op: DeviceOp,
) -> Result<Value, PodraError> {
    let lease_id = resolve_session_lease(session, lease_id)?;
    let res = fleet.exec(Target::Lease(lease_id), op).await?;
    format_device_op_result(res)
}

async fn call_tool(
    fleet: &Arc<dyn FleetControl>,
    session: &Arc<Mutex<SessionState>>,
    name: &str,
    args: Value,
) -> Result<Value, PodraError> {
    match name {
        "device_list" => {
            let _: EmptyArgs = parse_args(name, args)?;
            let devices = fleet.list_devices().await?;
            tool_text_result(&devices)
        }
        "device_acquire" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct AcquireArgs {
                #[serde(default)]
                kind: Option<DeviceKind>,
                #[serde(default)]
                avd_name: Option<String>,
                #[serde(default)]
                api_level: Option<u32>,
                #[serde(default)]
                snapshot_name: Option<String>,
                #[serde(default = "default_true")]
                ephemeral: bool,
                #[serde(default)]
                ttl_secs: Option<u64>,
            }
            let parsed: AcquireArgs = parse_args(name, args)?;
            let agent = lock_session(session).agent.clone();

            let lease = fleet
                .acquire(AcquireRequest {
                    agent,
                    spec: DeviceSpec {
                        kind: parsed.kind,
                        avd_name: parsed.avd_name,
                        api_level: parsed.api_level,
                        snapshot_name: parsed.snapshot_name,
                    },
                    ephemeral: parsed.ephemeral,
                    ttl_ms: parsed.ttl_secs.map(|s| s.saturating_mul(1000)),
                })
                .await?;

            if !lock_session(session).record_lease(lease.id.clone()) {
                let _ = fleet.release(&lease.id).await;
                return Err(PodraError::Transport {
                    message: "MCP session closed while acquiring device".to_owned(),
                });
            }

            tool_text_result(&lease)
        }
        "device_release" => {
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            fleet.release(&lease_id).await?;
            lock_session(session).forget_lease(&lease_id);
            tool_text_result(&json!({ "released": lease_id }))
        }
        "snapshot_save" => {
            let parsed: SnapshotNameArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let info = fleet
                .snapshot(
                    Target::Lease(lease_id),
                    SnapshotOp::Save { name: parsed.name },
                )
                .await?;
            tool_text_result(&info)
        }
        "snapshot_restore" => {
            let parsed: SnapshotNameArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let info = fleet
                .snapshot(
                    Target::Lease(lease_id),
                    SnapshotOp::Restore { name: parsed.name },
                )
                .await?;
            tool_text_result(&info)
        }
        "snapshot_list" => {
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let info = fleet
                .snapshot(Target::Lease(lease_id), SnapshotOp::List)
                .await?;
            tool_text_result(&info)
        }
        "app_install" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct AppInstallArgs {
                #[serde(default)]
                lease_id: Option<String>,
                apk_path: String,
            }
            let parsed: AppInstallArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::AppInstall {
                    apk_path: parsed.apk_path,
                },
            )
            .await
        }
        "app_clear_data" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct AppClearArgs {
                #[serde(default)]
                lease_id: Option<String>,
                package: String,
            }
            let parsed: AppClearArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::AppClearData {
                    package: parsed.package,
                },
            )
            .await
        }
        "open_deep_link" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct DeepLinkArgs {
                #[serde(default)]
                lease_id: Option<String>,
                uri: String,
            }
            let parsed: DeepLinkArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::OpenDeepLink { uri: parsed.uri },
            )
            .await
        }
        "device_set_env" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct SetEnvArgs {
                #[serde(default)]
                lease_id: Option<String>,
                #[serde(default)]
                dark_mode: Option<bool>,
                #[serde(default)]
                font_scale: Option<f32>,
                #[serde(default)]
                locale: Option<String>,
                #[serde(default)]
                gps_lat: Option<f64>,
                #[serde(default)]
                gps_lon: Option<f64>,
                #[serde(default)]
                network: Option<String>,
                #[serde(default)]
                permissions: Vec<String>,
            }
            let parsed: SetEnvArgs = parse_args(name, args)?;
            let gps = match (parsed.gps_lat, parsed.gps_lon) {
                (Some(lat), Some(lon)) => Some((lat, lon)),
                (None, None) => None,
                _ => {
                    return Err(PodraError::Protocol {
                        message:
                            "device_set_env requires both `gps_lat` and `gps_lon` when setting GPS"
                                .to_owned(),
                    });
                }
            };
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::SetEnv {
                    dark_mode: parsed.dark_mode,
                    font_scale: parsed.font_scale,
                    locale: parsed.locale,
                    gps,
                    network: parsed.network,
                    permissions: parsed.permissions,
                },
            )
            .await
        }
        "logs_errors" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct LogsArgs {
                #[serde(default)]
                lease_id: Option<String>,
                #[serde(default)]
                since_ms: Option<u64>,
                #[serde(default)]
                package: Option<String>,
            }
            let parsed: LogsArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::LogsErrors {
                    since_ms: parsed.since_ms,
                    package: parsed.package,
                },
            )
            .await
        }
        "screenshot" => {
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::Screenshot,
            )
            .await
        }
        "ui_tree" => {
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            exec_leased(fleet, session, parsed.lease_id.as_deref(), DeviceOp::UiTree).await
        }
        "tap" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct TapArgs {
                #[serde(default)]
                lease_id: Option<String>,
                x: u32,
                y: u32,
            }
            let parsed: TapArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::Tap {
                    x: parsed.x,
                    y: parsed.y,
                },
            )
            .await
        }
        "swipe" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct SwipeArgs {
                #[serde(default)]
                lease_id: Option<String>,
                x1: u32,
                y1: u32,
                x2: u32,
                y2: u32,
                #[serde(default)]
                duration_ms: Option<u32>,
            }
            let parsed: SwipeArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::Swipe {
                    x1: parsed.x1,
                    y1: parsed.y1,
                    x2: parsed.x2,
                    y2: parsed.y2,
                    duration_ms: parsed.duration_ms,
                },
            )
            .await
        }
        "input_text" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct InputTextArgs {
                #[serde(default)]
                lease_id: Option<String>,
                text: String,
            }
            let parsed: InputTextArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::InputText { text: parsed.text },
            )
            .await
        }
        "press_key" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct PressKeyArgs {
                #[serde(default)]
                lease_id: Option<String>,
                keycode: String,
            }
            let parsed: PressKeyArgs = parse_args(name, args)?;
            exec_leased(
                fleet,
                session,
                parsed.lease_id.as_deref(),
                DeviceOp::PressKey {
                    keycode: parsed.keycode,
                },
            )
            .await
        }
        unknown => Err(PodraError::Protocol {
            message: format!("unknown MCP tool `{unknown}`"),
        }),
    }
}

fn format_device_op_result(res: DeviceOpResult) -> Result<Value, PodraError> {
    match res {
        DeviceOpResult::Screenshot {
            mime_type,
            data_base64,
        } => Ok(json!({
            "content": [
                {
                    "type": "image",
                    "data": data_base64,
                    "mimeType": mime_type
                }
            ],
            "isError": false
        })),
        other => tool_text_result(&other),
    }
}

fn resolve_session_lease(
    session: &Arc<Mutex<SessionState>>,
    explicit: Option<&str>,
) -> Result<LeaseId, PodraError> {
    lock_session(session).resolve_lease(explicit)
}

fn parse_args<T: for<'de> Deserialize<'de>>(tool: &str, args: Value) -> Result<T, PodraError> {
    serde_json::from_value(args).map_err(|err| PodraError::Protocol {
        message: format!("invalid arguments for `{tool}`: {err}"),
    })
}

const fn default_true() -> bool {
    true
}

fn lease_id_prop() -> Value {
    json!({
        "type": "string",
        "description": "Lease ID returned by device_acquire. Optional if this MCP session already holds an active lease."
    })
}

fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "device_list",
            "description": "List all managed Android emulators, USB devices, and simulators along with their lease and HumanTakeover states.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }
        }),
        json!({
            "name": "device_acquire",
            "description": "Acquire an exclusive lease on a fresh ephemeral QCOW2 emulator clone (default) or an idle physical/existing device. Acquired leases are automatically released if the MCP client disconnects.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "kind": { "type": "string", "enum": ["android_emulator", "android_usb", "ios_simulator"] },
                    "avd_name": { "type": "string", "description": "Base AVD name to clone or match." },
                    "api_level": { "type": "integer", "minimum": 21 },
                    "snapshot_name": { "type": "string", "description": "Quick Boot snapshot name to boot from." },
                    "ephemeral": { "type": "boolean", "default": true },
                    "ttl_secs": { "type": "integer", "minimum": 1, "description": "Lease TTL in seconds." }
                }
            }
        }),
        json!({
            "name": "device_release",
            "description": "Release a device lease (terminating and sweeping the clone if ephemeral).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop()
                }
            }
        }),
        json!({
            "name": "snapshot_save",
            "description": "Save a named Quick Boot snapshot on the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "name": { "type": "string", "description": "Snapshot name (e.g. logged_in)." }
                },
                "required": ["name"]
            }
        }),
        json!({
            "name": "snapshot_restore",
            "description": "Restore a named Quick Boot snapshot on the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "name": { "type": "string", "description": "Snapshot name to restore." }
                },
                "required": ["name"]
            }
        }),
        json!({
            "name": "snapshot_list",
            "description": "List available snapshots on the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop()
                }
            }
        }),
        json!({
            "name": "app_install",
            "description": "Install an APK onto the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "apk_path": { "type": "string", "description": "Local filesystem path to the APK." }
                },
                "required": ["apk_path"]
            }
        }),
        json!({
            "name": "app_clear_data",
            "description": "Clear application data and cache for a package on the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "package": { "type": "string", "description": "Android application package ID." }
                },
                "required": ["package"]
            }
        }),
        json!({
            "name": "open_deep_link",
            "description": "Open a deep link URI via Android VIEW intent on the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "uri": { "type": "string", "description": "URI to open (e.g. myapp://checkout)." }
                },
                "required": ["uri"]
            }
        }),
        json!({
            "name": "device_set_env",
            "description": "Configure device environment: dark mode, font scale, locale, GPS coordinates, network profile, and runtime permissions.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "dark_mode": { "type": "boolean" },
                    "font_scale": { "type": "number" },
                    "locale": { "type": "string" },
                    "gps_lat": { "type": "number" },
                    "gps_lon": { "type": "number" },
                    "network": { "type": "string" },
                    "permissions": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Permissions to grant in `<package>:<android.permission.*>` format."
                    }
                }
            }
        }),
        json!({
            "name": "logs_errors",
            "description": "Return structured crash, ANR, and fatal error lines from device logcat, optionally filtered by package and timestamp.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "since_ms": { "type": "integer" },
                    "package": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "screenshot",
            "description": "Capture a PNG screenshot of the leased device screen.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop()
                }
            }
        }),
        json!({
            "name": "ui_tree",
            "description": "Dump the current Android accessibility UI hierarchy XML from the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop()
                }
            }
        }),
        json!({
            "name": "tap",
            "description": "Tap on the leased device screen at native display pixel coordinates (x, y).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "x": { "type": "integer", "minimum": 0, "description": "Horizontal pixel coordinate." },
                    "y": { "type": "integer", "minimum": 0, "description": "Vertical pixel coordinate." }
                },
                "required": ["x", "y"]
            }
        }),
        json!({
            "name": "swipe",
            "description": "Swipe on the leased device screen from (x1, y1) to (x2, y2) in native display pixels.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "x1": { "type": "integer", "minimum": 0 },
                    "y1": { "type": "integer", "minimum": 0 },
                    "x2": { "type": "integer", "minimum": 0 },
                    "y2": { "type": "integer", "minimum": 0 },
                    "duration_ms": { "type": "integer", "minimum": 1, "maximum": 30000, "description": "Optional swipe duration in milliseconds (max 30000)." }
                },
                "required": ["x1", "y1", "x2", "y2"]
            }
        }),
        json!({
            "name": "input_text",
            "description": "Type text into the currently focused input field on the leased device.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "text": { "type": "string", "minLength": 1, "description": "Text string to type (spaces are automatically escaped)." }
                },
                "required": ["text"]
            }
        }),
        json!({
            "name": "press_key",
            "description": "Send an Android hardware/system key event (e.g. KEYCODE_HOME, KEYCODE_BACK, KEYCODE_ENTER, or numeric keycode).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "lease_id": lease_id_prop(),
                    "keycode": { "type": "string", "description": "Android keycode name (`KEYCODE_*`) or integer (0..=999)." }
                },
                "required": ["keycode"]
            }
        }),
    ]
}
