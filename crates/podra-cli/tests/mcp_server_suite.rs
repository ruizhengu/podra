use std::sync::Arc;
use std::time::Duration;

use podra_cli::mcp::{McpServer, McpServerConfig};
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    DaemonServer, DeviceSnapshot, Fleet, FleetConfig, FleetControl, FleetEventKind, Lease,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

const GIB: u64 = 1024 * 1024 * 1024;

async fn send_rpc<W: tokio::io::AsyncWrite + Unpin>(writer: &mut W, payload: &Value) {
    let mut line = serde_json::to_string(payload).expect("serialize rpc");
    line.push('\n');
    writer
        .write_all(line.as_bytes())
        .await
        .expect("write rpc line");
    writer.flush().await.expect("flush rpc line");
}

async fn recv_rpc<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .expect("timed out waiting for MCP response")
        .expect("read rpc line");
    assert!(n > 0, "unexpected EOF waiting for MCP response");
    serde_json::from_str(line.trim()).expect("parse MCP response JSON")
}

#[tokio::test]
async fn mcp_initialize_tools_list_and_full_stateful_lifecycle() {
    let backend = Arc::new(FakeDeviceBackend::new());
    backend.add_usb_device("usb-1", "Pixel 8 Pro", "USB001", Some(34));
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_reader = BufReader::new(client_out);

    let server_fleet: Arc<dyn FleetControl> = Arc::clone(&fleet) as Arc<dyn FleetControl>;
    let server_task = tokio::spawn(async move {
        let server = McpServer::new(
            server_fleet,
            McpServerConfig {
                agent_name_override: None,
                worktree: Some("fix-auth".to_owned()),
            },
        );
        server
            .serve(BufReader::new(server_in), server_out)
            .await
            .expect("mcp serve failed");
    });

    // 1. Initialize handshake captures clientInfo.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "clientInfo": { "name": "claude-code", "version": "1.4.0" }
            }
        }),
    )
    .await;
    let init_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "podra");
    assert_eq!(init_resp["result"]["protocolVersion"], "2025-03-26");

    // 2. Notification produces no response; tools/list returns all 13 control-plane tools.
    send_rpc(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    send_rpc(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    let tools_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(tools_resp["id"], 2);
    let tools = tools_resp["result"]["tools"]
        .as_array()
        .expect("tools array");
    let tool_names: Vec<&str> = tools
        .iter()
        .filter_map(|t| t.get("name").and_then(Value::as_str))
        .collect();
    for expected in [
        "device_list",
        "device_acquire",
        "device_release",
        "snapshot_save",
        "snapshot_restore",
        "snapshot_list",
        "app_install",
        "app_clear_data",
        "open_deep_link",
        "device_set_env",
        "logs_errors",
        "screenshot",
        "ui_tree",
    ] {
        assert!(
            tool_names.contains(&expected),
            "missing expected MCP tool `{expected}` in {tool_names:?}"
        );
    }

    // 3. Acquire ephemeral clone and verify clientInfo + worktree attribution.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "device_acquire",
                "arguments": { "avd_name": "Pixel_9", "ttl_secs": 300 }
            }
        }),
    )
    .await;
    let acq_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(acq_resp["result"]["isError"], false);
    let lease: Lease = serde_json::from_str(
        acq_resp["result"]["content"][0]["text"]
            .as_str()
            .expect("lease text"),
    )
    .expect("parse lease");
    assert_eq!(lease.agent.name, "claude-code@1.4.0");
    assert_eq!(lease.agent.worktree.as_deref(), Some("fix-auth"));

    // 4. Subsequent tools omit `lease_id` and automatically use session default lease.
    for (req_id, tool_name, arguments) in [
        (4, "snapshot_save", json!({ "name": "logged_in" })),
        (5, "snapshot_list", json!({})),
        (6, "snapshot_restore", json!({ "name": "logged_in" })),
        (7, "app_install", json!({ "apk_path": "/tmp/debug.apk" })),
        (8, "app_clear_data", json!({ "package": "com.example.app" })),
        (
            9,
            "open_deep_link",
            json!({ "uri": "myapp://checkout?cart=1" }),
        ),
        (
            10,
            "device_set_env",
            json!({
                "dark_mode": true,
                "font_scale": 1.15,
                "locale": "ar",
                "gps_lat": 37.7749,
                "gps_lon": -122.4194,
                "permissions": ["com.example.app:android.permission.CAMERA"]
            }),
        ),
        (11, "logs_errors", json!({ "package": "com.example.app" })),
        (12, "ui_tree", json!({})),
    ] {
        send_rpc(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools/call",
                "params": { "name": tool_name, "arguments": arguments }
            }),
        )
        .await;
        let resp = recv_rpc(&mut client_reader).await;
        assert_eq!(resp["id"], req_id);
        assert_eq!(
            resp["result"]["isError"], false,
            "tool `{tool_name}` failed: {resp}"
        );
    }

    // 5. Screenshot returns native MCP image content block.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": { "name": "screenshot", "arguments": {} }
        }),
    )
    .await;
    let shot_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(shot_resp["result"]["isError"], false);
    assert_eq!(shot_resp["result"]["content"][0]["type"], "image");
    assert_eq!(shot_resp["result"]["content"][0]["mimeType"], "image/png");
    assert!(
        !shot_resp["result"]["content"][0]["data"]
            .as_str()
            .expect("base64 data")
            .is_empty()
    );

    // 6. Validation errors & malformed JSON do not crash the server.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": { "name": "device_set_env", "arguments": { "gps_lat": 37.0 } }
        }),
    )
    .await;
    let bad_gps = recv_rpc(&mut client_reader).await;
    assert_eq!(bad_gps["result"]["isError"], true);

    client_in
        .write_all(b"{not-valid-json}\n")
        .await
        .expect("write bad json");
    let parse_err = recv_rpc(&mut client_reader).await;
    assert_eq!(parse_err["error"]["code"], -32700);

    // 7. Release using implicit default lease removes the ephemeral clone.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "tools/call",
            "params": { "name": "device_release", "arguments": {} }
        }),
    )
    .await;
    let rel_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(rel_resp["result"]["isError"], false);

    drop(client_in);
    server_task.await.expect("server join");

    let remaining = fleet.list_devices().await.expect("list remaining");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id.as_str(), "usb-1");
}

#[tokio::test]
async fn mcp_human_takeover_parks_tool_call_without_blocking_ping_and_resumes_cleanly() {
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));
    let mut events = fleet.subscribe().await.expect("subscribe");

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_reader = BufReader::new(client_out);

    let server_fleet: Arc<dyn FleetControl> = Arc::clone(&fleet) as Arc<dyn FleetControl>;
    let server_task = tokio::spawn(async move {
        McpServer::new(server_fleet, McpServerConfig::default())
            .serve(BufReader::new(server_in), server_out)
            .await
            .expect("mcp serve");
    });

    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "device_acquire", "arguments": {} }
        }),
    )
    .await;
    let acq_resp = recv_rpc(&mut client_reader).await;
    let lease: Lease = serde_json::from_str(
        acq_resp["result"]["content"][0]["text"]
            .as_str()
            .expect("lease"),
    )
    .expect("parse lease");

    // Human pauses the device.
    fleet
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause_for_human");

    // Agent sends mutating app_install -> parks on takeover barrier.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "app_install", "arguments": { "apk_path": "/tmp/app.apk" } }
        }),
    )
    .await;

    // Wait for AgentActionParked event to confirm the tool call is actively parked.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let ev = tokio::time::timeout_at(deadline, events.recv())
            .await
            .expect("timed out waiting for AgentActionParked")
            .expect("event channel closed");
        if matches!(
            ev.kind,
            FleetEventKind::AgentActionParked { ref action, .. } if action == "app_install"
        ) {
            break;
        }
    }

    // While `app_install` (id 10) is parked, `ping` (id 11) must answer immediately.
    send_rpc(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 11, "method": "ping", "params": {} }),
    )
    .await;
    let ping_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(ping_resp["id"], 11);

    // Human hands device back -> parked `app_install` (id 10) completes.
    fleet
        .resume_agent(&lease.device_id)
        .await
        .expect("resume_agent");
    let install_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(install_resp["id"], 10);
    assert_eq!(install_resp["result"]["isError"], false);

    drop(client_in);
    server_task.await.expect("server join");
}

#[tokio::test]
async fn mcp_disconnect_automatically_releases_session_leases() {
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_reader = BufReader::new(client_out);

    let server_fleet: Arc<dyn FleetControl> = Arc::clone(&fleet) as Arc<dyn FleetControl>;
    let server_task = tokio::spawn(async move {
        McpServer::new(server_fleet, McpServerConfig::default())
            .serve(BufReader::new(server_in), server_out)
            .await
            .expect("mcp serve");
    });

    for id in [1, 2] {
        send_rpc(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": { "name": "device_acquire", "arguments": {} }
            }),
        )
        .await;
        let resp = recv_rpc(&mut client_reader).await;
        assert_eq!(resp["result"]["isError"], false);
    }

    assert_eq!(fleet.list_devices().await.expect("list").len(), 2);

    // Drop stdin without calling device_release (simulates coding agent exiting/crashing).
    drop(client_in);
    server_task.await.expect("server join");

    assert!(
        fleet
            .list_devices()
            .await
            .expect("list after eof")
            .is_empty(),
        "disconnecting MCP client must automatically release and terminate ephemeral clones"
    );
}

#[tokio::test]
async fn mcp_binary_subprocess_end_to_end_over_daemon_socket() {
    let dir = tempfile::tempdir().expect("tempdir");
    let socket_path = dir.path().join("mcp-e2e.sock");

    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));
    let daemon = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind daemon")
    .spawn();

    let mut child = Command::new(env!("CARGO_BIN_EXE_podra"))
        .arg("--socket")
        .arg(&socket_path)
        .arg("mcp")
        .arg("--worktree")
        .arg("checkout")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn podra mcp");

    let mut stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let mut reader = BufReader::new(stdout);

    send_rpc(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "clientInfo": { "name": "codex" } }
        }),
    )
    .await;
    let init = recv_rpc(&mut reader).await;
    assert_eq!(init["result"]["serverInfo"]["name"], "podra");

    send_rpc(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "device_acquire", "arguments": {} }
        }),
    )
    .await;
    let acq = recv_rpc(&mut reader).await;
    assert_eq!(acq["result"]["isError"], false);

    send_rpc(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "device_list", "arguments": {} }
        }),
    )
    .await;
    let list_resp = recv_rpc(&mut reader).await;
    let devices: Vec<DeviceSnapshot> = serde_json::from_str(
        list_resp["result"]["content"][0]["text"]
            .as_str()
            .expect("list text"),
    )
    .expect("parse devices");
    assert_eq!(devices.len(), 1);

    // Closing stdin exits cleanly and releases the acquired ephemeral clone.
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("podra mcp exit timeout")
        .expect("wait");
    assert!(status.success(), "podra mcp exited with {status}");
    assert!(
        fleet.list_devices().await.expect("list final").is_empty(),
        "ephemeral clone should be released when podra mcp exits"
    );

    daemon.shutdown().await.expect("shutdown daemon");
}

#[tokio::test]
async fn mcp_blocks_foreign_lease_and_preserves_human_takeover_on_disconnect() {
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    // Another agent already holds a lease on the fleet.
    let foreign_lease = fleet
        .acquire(podra_core::AcquireRequest {
            agent: podra_core::AgentIdentity::new("other-agent"),
            spec: podra_core::DeviceSpec::default(),
            ephemeral: true,
            ttl_ms: None,
        })
        .await
        .expect("foreign acquire");

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_reader = BufReader::new(client_out);

    let server_fleet: Arc<dyn FleetControl> = Arc::clone(&fleet) as Arc<dyn FleetControl>;
    let server_task = tokio::spawn(async move {
        McpServer::new(server_fleet, McpServerConfig::default())
            .serve(BufReader::new(server_in), server_out)
            .await
            .expect("mcp serve");
    });

    // Attempting to release another session's lease must be rejected.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "device_release",
                "arguments": { "lease_id": foreign_lease.id.as_str() }
            }
        }),
    )
    .await;
    let hijack_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(hijack_resp["result"]["isError"], true);

    // Unknown tool argument fields (e.g. typo `leaseId`) must be rejected.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "screenshot",
                "arguments": { "leaseId": "typo" }
            }
        }),
    )
    .await;
    let typo_resp = recv_rpc(&mut client_reader).await;
    assert_eq!(typo_resp["result"]["isError"], true);

    // Missing jsonrpc version and null id return -32600 Invalid Request.
    send_rpc(
        &mut client_in,
        &json!({ "id": 3, "method": "ping", "params": {} }),
    )
    .await;
    let no_ver = recv_rpc(&mut client_reader).await;
    assert_eq!(no_ver["error"]["code"], -32600);

    send_rpc(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": null, "method": "ping", "params": {} }),
    )
    .await;
    let null_id = recv_rpc(&mut client_reader).await;
    assert_eq!(null_id["error"]["code"], -32600);

    // Acquire own lease, enter HumanTakeover, then disconnect MCP:
    // disconnect must NOT crash and must leave HumanTakeover intact for the operator.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "device_acquire", "arguments": {} }
        }),
    )
    .await;
    let acq_resp = recv_rpc(&mut client_reader).await;
    let own_lease: Lease = serde_json::from_str(
        acq_resp["result"]["content"][0]["text"]
            .as_str()
            .expect("lease"),
    )
    .expect("parse lease");

    fleet
        .pause_for_human(&own_lease.device_id)
        .await
        .expect("pause_for_human");

    drop(client_in);
    server_task.await.expect("server join");

    let devices = fleet.list_devices().await.expect("list_devices");
    let paused = devices
        .iter()
        .find(|d| d.id == own_lease.device_id)
        .expect("paused device must remain intact during HumanTakeover");
    assert!(matches!(
        paused.state,
        podra_core::DeviceState::HumanTakeover { .. }
    ));
}

#[tokio::test]
async fn mcp_exposes_input_tools_and_drains_piped_batch_before_eof_exit() {
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ));

    let (mut client_in, server_in) = tokio::io::duplex(16 * 1024);
    let (server_out, client_out) = tokio::io::duplex(16 * 1024);
    let mut client_reader = BufReader::new(client_out);

    let server = McpServer::new(fleet.clone(), McpServerConfig::default());
    let server_task =
        tokio::spawn(async move { server.serve(BufReader::new(server_in), server_out).await });

    // Pipe initialize + tools/list + device_acquire + tap/swipe/input_text/press_key, then
    // immediately close stdin (EOF) to verify all in-flight responses are drained cleanly.
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "clientInfo": { "name": "batch-client" } }
        }),
    )
    .await;
    send_rpc(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "device_list", "arguments": {} }
        }),
    )
    .await;
    drop(client_in);

    let mut responses = Vec::new();
    for _ in 0..3 {
        responses.push(recv_rpc(&mut client_reader).await);
    }
    server_task
        .await
        .expect("server join")
        .expect("clean eof serve");

    let list_resp = responses
        .iter()
        .find(|r| r["id"] == 2)
        .expect("tools/list response");
    let tool_names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(tool_names.contains(&"tap"));
    assert!(tool_names.contains(&"swipe"));
    assert!(tool_names.contains(&"input_text"));
    assert!(tool_names.contains(&"press_key"));
    assert_eq!(tool_names.len(), 17);

    let call_resp = responses
        .iter()
        .find(|r| r["id"] == 3)
        .expect("piped device_list response must not be dropped on EOF");
    assert_eq!(call_resp["result"]["isError"], false);

    // Also verify tap, swipe, input_text, and press_key execute end-to-end on a leased device.
    let (mut client_in, server_in) = tokio::io::duplex(16 * 1024);
    let (server_out, client_out) = tokio::io::duplex(16 * 1024);
    let mut client_reader = BufReader::new(client_out);
    let server = McpServer::new(fleet.clone(), McpServerConfig::default());
    let server_task =
        tokio::spawn(async move { server.serve(BufReader::new(server_in), server_out).await });

    send_rpc(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "device_acquire", "arguments": {} }
        }),
    )
    .await;
    let acq = recv_rpc(&mut client_reader).await;
    assert_eq!(acq["result"]["isError"], false);

    for (id, name, args) in [
        (11, "tap", json!({ "x": 100, "y": 200 })),
        (
            12,
            "swipe",
            json!({ "x1": 100, "y1": 800, "x2": 100, "y2": 200, "duration_ms": 200 }),
        ),
        (13, "input_text", json!({ "text": "hello podra" })),
        (14, "press_key", json!({ "keycode": "KEYCODE_ENTER" })),
    ] {
        send_rpc(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": { "name": name, "arguments": args }
            }),
        )
        .await;
        let resp = recv_rpc(&mut client_reader).await;
        assert_eq!(resp["id"], id);
        assert_eq!(
            resp["result"]["isError"], false,
            "tool {name} failed: {resp}"
        );
    }

    drop(client_in);
    server_task
        .await
        .expect("server join")
        .expect("clean serve");
}
