use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use podra_core::{
    AcquireRequest, AgentIdentity, DeviceKind, DeviceOp, DeviceOpResult, DeviceSpec, FleetControl,
    LeaseId, PodraError, SnapshotOp, Target,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinSet;
use uuid::Uuid;

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_MCP_LINE_BYTES: usize = 8 * 1024 * 1024;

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
    owned_leases: HashSet<LeaseId>,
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
            owned_leases: HashSet::new(),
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
            return Ok(LeaseId::new(raw));
        }
        self.default_lease
            .clone()
            .ok_or_else(|| PodraError::InvalidLease {
                lease_id: LeaseId::new("<none: call device_acquire first or pass lease_id>"),
            })
    }

    fn record_lease(&mut self, lease_id: LeaseId) {
        self.owned_leases.insert(lease_id.clone());
        self.default_lease = Some(lease_id);
    }

    fn forget_lease(&mut self, lease_id: &LeaseId) {
        self.owned_leases.remove(lease_id);
        if self.default_lease.as_ref() == Some(lease_id) {
            self.default_lease = self.owned_leases.iter().next().cloned();
        }
    }

    fn drain_owned_leases(&mut self) -> Vec<LeaseId> {
        self.default_lease = None;
        self.owned_leases.drain().collect()
    }
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    #[serde(default)]
    jsonrpc: Option<String>,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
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

    /// Runs the JSON-RPC 2.0 MCP loop until `reader` reaches EOF, releasing any session-owned
    /// leases cleanly on disconnect.
    pub async fn serve<R, W>(self, mut reader: R, writer: W) -> Result<(), PodraError>
    where
        R: AsyncBufRead + Unpin,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let writer = Arc::new(AsyncMutex::new(writer));
        let session = Arc::new(Mutex::new(SessionState::new(&self.config)));
        let override_name = Arc::new(self.config.agent_name_override.clone());
        let mut tasks = JoinSet::new();

        let mut line = String::new();
        loop {
            line.clear();
            let bytes_read = read_bounded_line(&mut reader, &mut line).await?;
            if bytes_read == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }

            let req: JsonRpcRequest = match serde_json::from_str(trimmed) {
                Ok(parsed) => parsed,
                Err(err) => {
                    let resp = JsonRpcResponse::err(
                        Value::Null,
                        -32700,
                        format!("parse error: {err}"),
                        None,
                    );
                    write_json_line(&writer, &resp).await?;
                    continue;
                }
            };

            if let Some(ref version) = req.jsonrpc
                && version != "2.0"
            {
                if let Some(id) = req.id {
                    let resp = JsonRpcResponse::err(
                        id,
                        -32600,
                        format!("unsupported jsonrpc version `{version}`"),
                        None,
                    );
                    write_json_line(&writer, &resp).await?;
                }
                continue;
            }

            // Notifications (no `id`) receive no response.
            let Some(id) = req.id else {
                continue;
            };

            // Handle `initialize` inline so immediately pipelined `tools/call` requests
            // always observe the captured `clientInfo` attribution.
            if req.method == "initialize" {
                let response =
                    handle_initialize(&session, override_name.as_deref(), id, &req.params);
                write_json_line(&writer, &response).await?;
                continue;
            }

            let fleet = Arc::clone(&self.fleet);
            let session = Arc::clone(&session);
            let writer_clone = Arc::clone(&writer);
            let method = req.method;
            let params = req.params;

            tasks.spawn(async move {
                let response = dispatch_request(&fleet, &session, id, &method, params).await;
                let _ = write_json_line(&writer_clone, &response).await;
            });
        }

        // Cancel any still-parked in-flight handlers on EOF so cleanup does not stall.
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}

        // Release every lease acquired by this session on disconnect.
        let owned = session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain_owned_leases();
        for lease_id in owned {
            let _ = self.fleet.release(&lease_id).await;
        }

        Ok(())
    }
}

async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    out: &mut String,
) -> Result<usize, PodraError> {
    let mut buf = Vec::new();
    let mut total = 0usize;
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
        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            let take = newline_pos + 1;
            if total + take > MAX_MCP_LINE_BYTES {
                return Err(PodraError::Protocol {
                    message: format!("MCP message exceeded {MAX_MCP_LINE_BYTES} byte limit"),
                });
            }
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            total += take;
            break;
        }
        let len = available.len();
        if total + len > MAX_MCP_LINE_BYTES {
            return Err(PodraError::Protocol {
                message: format!("MCP message exceeded {MAX_MCP_LINE_BYTES} byte limit"),
            });
        }
        buf.extend_from_slice(available);
        reader.consume(len);
        total += len;
    }

    if buf.is_empty() {
        return Ok(0);
    }

    let decoded = String::from_utf8(buf).map_err(|err| PodraError::Protocol {
        message: format!("invalid UTF-8 on MCP stdin: {err}"),
    })?;
    out.push_str(&decoded);
    Ok(total)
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
        session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .apply_client_info(name, version, agent_name_override);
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
                return JsonRpcResponse::err(id, -32602, "missing required `name` parameter", None);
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
        other => JsonRpcResponse::err(id, -32601, format!("method not found: `{other}`"), None),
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

async fn call_tool(
    fleet: &Arc<dyn FleetControl>,
    session: &Arc<Mutex<SessionState>>,
    name: &str,
    args: Value,
) -> Result<Value, PodraError> {
    match name {
        "device_list" => {
            let devices = fleet.list_devices().await?;
            tool_text_result(&devices)
        }
        "device_acquire" => {
            #[derive(Deserialize)]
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
            let agent = session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .agent
                .clone();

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

            session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .record_lease(lease.id.clone());

            tool_text_result(&lease)
        }
        "device_release" => {
            #[derive(Deserialize)]
            struct ReleaseArgs {
                #[serde(default)]
                lease_id: Option<String>,
            }
            let parsed: ReleaseArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            fleet.release(&lease_id).await?;
            session
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .forget_lease(&lease_id);
            tool_text_result(&json!({ "released": lease_id }))
        }
        "snapshot_save" => {
            #[derive(Deserialize)]
            struct SnapshotSaveArgs {
                #[serde(default)]
                lease_id: Option<String>,
                name: String,
            }
            let parsed: SnapshotSaveArgs = parse_args(name, args)?;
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
            #[derive(Deserialize)]
            struct SnapshotRestoreArgs {
                #[serde(default)]
                lease_id: Option<String>,
                name: String,
            }
            let parsed: SnapshotRestoreArgs = parse_args(name, args)?;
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
            #[derive(Deserialize)]
            struct LeaseOnlyArgs {
                #[serde(default)]
                lease_id: Option<String>,
            }
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let info = fleet
                .snapshot(Target::Lease(lease_id), SnapshotOp::List)
                .await?;
            tool_text_result(&info)
        }
        "app_install" => {
            #[derive(Deserialize)]
            struct AppInstallArgs {
                #[serde(default)]
                lease_id: Option<String>,
                apk_path: String,
            }
            let parsed: AppInstallArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(
                    Target::Lease(lease_id),
                    DeviceOp::AppInstall {
                        apk_path: parsed.apk_path,
                    },
                )
                .await?;
            format_device_op_result(res)
        }
        "app_clear_data" => {
            #[derive(Deserialize)]
            struct AppClearArgs {
                #[serde(default)]
                lease_id: Option<String>,
                package: String,
            }
            let parsed: AppClearArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(
                    Target::Lease(lease_id),
                    DeviceOp::AppClearData {
                        package: parsed.package,
                    },
                )
                .await?;
            format_device_op_result(res)
        }
        "open_deep_link" => {
            #[derive(Deserialize)]
            struct DeepLinkArgs {
                #[serde(default)]
                lease_id: Option<String>,
                uri: String,
            }
            let parsed: DeepLinkArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(
                    Target::Lease(lease_id),
                    DeviceOp::OpenDeepLink { uri: parsed.uri },
                )
                .await?;
            format_device_op_result(res)
        }
        "device_set_env" => {
            #[derive(Deserialize)]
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
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(
                    Target::Lease(lease_id),
                    DeviceOp::SetEnv {
                        dark_mode: parsed.dark_mode,
                        font_scale: parsed.font_scale,
                        locale: parsed.locale,
                        gps,
                        network: parsed.network,
                        permissions: parsed.permissions,
                    },
                )
                .await?;
            format_device_op_result(res)
        }
        "logs_errors" => {
            #[derive(Deserialize)]
            struct LogsArgs {
                #[serde(default)]
                lease_id: Option<String>,
                #[serde(default)]
                since_ms: Option<u64>,
                #[serde(default)]
                package: Option<String>,
            }
            let parsed: LogsArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(
                    Target::Lease(lease_id),
                    DeviceOp::LogsErrors {
                        since_ms: parsed.since_ms,
                        package: parsed.package,
                    },
                )
                .await?;
            format_device_op_result(res)
        }
        "screenshot" => {
            #[derive(Deserialize)]
            struct LeaseOnlyArgs {
                #[serde(default)]
                lease_id: Option<String>,
            }
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(Target::Lease(lease_id), DeviceOp::Screenshot)
                .await?;
            format_device_op_result(res)
        }
        "ui_tree" => {
            #[derive(Deserialize)]
            struct LeaseOnlyArgs {
                #[serde(default)]
                lease_id: Option<String>,
            }
            let parsed: LeaseOnlyArgs = parse_args(name, args)?;
            let lease_id = resolve_session_lease(session, parsed.lease_id.as_deref())?;
            let res = fleet
                .exec(Target::Lease(lease_id), DeviceOp::UiTree)
                .await?;
            format_device_op_result(res)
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
    session
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .resolve_lease(explicit)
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
    ]
}
