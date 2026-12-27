use std::sync::Arc;
use std::time::Duration;

use podra_app::store::{ActionEntryState, AgentStatus, AppStore};
use podra_app::video::{
    FakeFrameSource, FrameSource, InputEvent, QualityTier, ScrcpyConfig, ScrcpyFrameSource,
    StreamTarget, encode_scrcpy_control_packet,
};
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceOp, Fleet, FleetConfig, FleetControl, Target,
};

const GIB: u64 = 1024 * 1024 * 1024;

#[tokio::test]
async fn app_store_tracks_fleet_lifecycle_parked_takeover_and_usb_promotion() {
    let backend = Arc::new(FakeDeviceBackend::new());
    backend.add_usb_device("usb-pixel-8", "Pixel 8 Pro", "USB001", Some(35));
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(34 * GIB)),
    ));

    let mut rx = fleet.subscribe().await.expect("subscribe");
    let mut store = AppStore::new(48 * GIB, 34 * GIB);
    store.sync_devices(fleet.list_devices().await.expect("initial list"));

    assert_eq!(store.ram_summary(), "14.0 / 48 GB");
    assert_eq!(store.wall_devices().len(), 0);
    assert_eq!(store.idle_usb_devices().len(), 1);

    // Acquire an ephemeral clone -> appears on wall and in agent rail.
    let lease = fleet
        .acquire(AcquireRequest::ephemeral(
            AgentIdentity::new("Agent 1").with_worktree("claude / fix-auth"),
        ))
        .await
        .expect("acquire");
    drain_events(&mut rx, &mut store);
    assert_eq!(store.wall_devices().len(), 1);
    assert_eq!(store.agents.len(), 1);
    assert_eq!(store.agents[0].status, AgentStatus::Active);

    // Pause for human -> parked MCP app_install surfaces in AgentStatus::Paused.
    fleet
        .pause_for_human(&lease.device_id)
        .await
        .expect("pause");
    drain_events(&mut rx, &mut store);
    assert_eq!(store.active_takeover_device(), Some(&lease.device_id));

    let fleet_for_exec = Arc::clone(&fleet);
    let lease_for_exec = lease.id.clone();
    let parked_task = tokio::spawn(async move {
        fleet_for_exec
            .exec(
                Target::Lease(lease_for_exec),
                DeviceOp::AppInstall {
                    apk_path: "/tmp/debug.apk".to_owned(),
                },
            )
            .await
    });

    // Wait until AgentActionParked arrives and updates AppStore.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .expect("timed out waiting for parked event")
            .expect("channel open");
        store.apply_event(ev);
        if matches!(
            store.agents[0].status,
            AgentStatus::Paused {
                parked_calls: 1,
                ..
            }
        ) {
            break;
        }
    }
    assert_eq!(
        store.agents[0].status,
        AgentStatus::Paused {
            parked_calls: 1,
            last_parked_action: Some("app_install".to_owned()),
        }
    );

    // Hand back to agent -> parked call completes and status resets to Active.
    fleet.resume_agent(&lease.device_id).await.expect("resume");
    parked_task
        .await
        .expect("join parked")
        .expect("parked exec should succeed");
    drain_events(&mut rx, &mut store);
    assert_eq!(store.active_takeover_device(), None);
    assert_eq!(store.agents[0].status, AgentStatus::Active);
    assert!(
        store.agents[0]
            .recent_actions
            .iter()
            .any(|a| a.action == "app_install" && a.state == ActionEntryState::Succeeded)
    );

    // Binding the idle USB phone promotes it out of the idle USB strip onto the wall.
    fleet
        .bind_agent(
            AgentIdentity::new("Agent 2").with_worktree("usb-debug"),
            &DeviceId::new("usb-pixel-8"),
        )
        .await
        .expect("bind usb");
    drain_events(&mut rx, &mut store);
    assert_eq!(store.idle_usb_devices().len(), 0);
    assert_eq!(store.wall_devices().len(), 2);

    // Releasing ephemeral clone removes it from the wall.
    fleet.release(&lease.id).await.expect("release");
    drain_events(&mut rx, &mut store);
    assert_eq!(store.wall_devices().len(), 1);
}

#[tokio::test]
async fn frame_source_mailbox_backpressure_quality_pin_and_input_routing() {
    let source = FakeFrameSource::new();
    let handle = source
        .attach(
            StreamTarget {
                device_id: DeviceId::new("emu-1"),
                serial: "emulator-5554".to_owned(),
                console_port: Some(5554),
                grpc_port: Some(8554),
            },
            QualityTier::Grid540p15,
        )
        .await
        .expect("attach");

    // Push multiple frames faster than UI consumes -> mailbox keeps only latest frame.
    let _ = source.push_frame(&handle.stream_id, 540, 1200).expect("f2");
    let seq3 = source.push_frame(&handle.stream_id, 540, 1200).expect("f3");
    let latest = handle.frames.borrow().clone().expect("frame present");
    assert_eq!(latest.seq, seq3);

    // Quality transition pins previous frame (no black flash) while updating tier.
    source
        .set_quality(&handle.stream_id, QualityTier::Focus1080p60)
        .await
        .expect("set_quality");
    assert_eq!(
        source.stream_quality(&handle.stream_id),
        Some(QualityTier::Focus1080p60)
    );
    assert_eq!(
        handle.frames.borrow().as_ref().map(|f| f.seq),
        Some(seq3),
        "previous frame must stay pinned across quality switch"
    );

    // Input forwarding records events and rejects after detach.
    let tap = InputEvent::TouchDown {
        x_norm: 0.5,
        y_norm: 0.25,
        screen_width: 1080,
        screen_height: 2400,
    };
    source
        .send_input(&handle.stream_id, tap.clone())
        .await
        .expect("send_input");
    assert_eq!(source.recorded_inputs().len(), 1);
    assert_eq!(source.recorded_inputs()[0].1, tap);

    source.detach(&handle.stream_id).await.expect("detach");
    assert_eq!(source.active_stream_count(), 0);
    assert!(source.send_input(&handle.stream_id, tap).await.is_err());
}

#[test]
fn scrcpy_wire_packet_encoding_and_zero_jdk_server_args() {
    let source = ScrcpyFrameSource::new(ScrcpyConfig::default());
    let args = source.build_server_launch_args(QualityTier::Grid540p15, 0x1a2b_3c4d);
    assert!(args.contains(&"app_process".to_owned()));
    assert!(args.contains(&"max_size=540".to_owned()));
    assert!(args.contains(&"max_fps=15".to_owned()));
    assert!(args.contains(&"video_codec=h264".to_owned()));
    assert!(args.contains(&"control=true".to_owned()));
    assert!(args.contains(&"scid=1a2b3c4d".to_owned()));

    // TouchDown -> single 32-byte scrcpy INJECT_TOUCH_EVENT packet.
    let touch_pkts = encode_scrcpy_control_packet(&InputEvent::TouchDown {
        x_norm: 0.5,
        y_norm: 0.25,
        screen_width: 1080,
        screen_height: 2400,
    });
    assert_eq!(touch_pkts.len(), 1);
    assert_eq!(touch_pkts[0].len(), 32);
    assert_eq!(touch_pkts[0][0], 2); // INJECT_TOUCH_EVENT
    assert_eq!(touch_pkts[0][1], 0); // ACTION_DOWN
    let x = i32::from_be_bytes([
        touch_pkts[0][10],
        touch_pkts[0][11],
        touch_pkts[0][12],
        touch_pkts[0][13],
    ]);
    let y = i32::from_be_bytes([
        touch_pkts[0][14],
        touch_pkts[0][15],
        touch_pkts[0][16],
        touch_pkts[0][17],
    ]);
    assert_eq!(x, 540);
    assert_eq!(y, 600);

    // Tap -> 2 packets (ACTION_DOWN + ACTION_UP), 32 bytes each (#9).
    let tap_pkts = encode_scrcpy_control_packet(&InputEvent::Tap {
        x_norm: 0.5,
        y_norm: 0.25,
        screen_width: 540,
        screen_height: 1200,
    });
    assert_eq!(tap_pkts.len(), 2);
    assert_eq!(tap_pkts[0].len(), 32);
    assert_eq!(tap_pkts[0][1], 0); // ACTION_DOWN
    assert_eq!(tap_pkts[1].len(), 32);
    assert_eq!(tap_pkts[1][1], 1); // ACTION_UP

    // KeyPress -> 2 packets (ACTION_DOWN + ACTION_UP), 14 bytes each.
    let key_pkts = encode_scrcpy_control_packet(&InputEvent::KeyPress { android_keycode: 4 });
    assert_eq!(key_pkts.len(), 2);
    assert_eq!(key_pkts[0].len(), 14);
    assert_eq!(key_pkts[0][1], 0);
    assert_eq!(key_pkts[1][1], 1);

    // Text -> type 1 + 4-byte length + UTF-8 payload.
    let text_pkts = encode_scrcpy_control_packet(&InputEvent::Text {
        text: "123456".to_owned(),
    });
    assert_eq!(text_pkts.len(), 1);
    assert_eq!(text_pkts[0][0], 1);
    assert_eq!(&text_pkts[0][5..], b"123456");
}

fn drain_events(
    rx: &mut tokio::sync::broadcast::Receiver<podra_core::FleetEvent>,
    store: &mut AppStore,
) {
    while let Ok(ev) = rx.try_recv() {
        store.apply_event(ev);
    }
}

#[test]
fn mcp_config_detects_and_enables_clients_idempotently_without_clobbering() {
    use podra_app::mcp_config::{McpClientKind, detect_mcp_clients, enable_podra_mcp};

    let home = tempfile::tempdir().expect("tempdir");
    let podra_bin = std::path::Path::new("/usr/local/bin/podra");

    // Pre-populate existing Claude Code and Codex configs to verify preservation.
    std::fs::write(
        home.path().join(".claude.json"),
        r#"{"theme":"dark","mcpServers":{"other":{"command":"other-mcp","args":[]}}}"#,
    )
    .expect("write claude config");
    std::fs::create_dir_all(home.path().join(".codex")).expect("mkdir codex");
    std::fs::write(
        home.path().join(".codex/config.toml"),
        "model = \"gpt-5\"\n\n[mcp_servers.other]\ncommand = \"other\"\n",
    )
    .expect("write codex config");

    let before = detect_mcp_clients(home.path());
    let claude_before = before
        .iter()
        .find(|c| c.kind == McpClientKind::ClaudeCode)
        .expect("claude status");
    assert!(claude_before.detected);
    assert!(!claude_before.enabled);

    for kind in McpClientKind::ALL {
        let written = enable_podra_mcp(kind, home.path(), podra_bin, None).expect("enable mcp");
        assert!(written.is_file());
        // Calling a second time must remain idempotent.
        enable_podra_mcp(kind, home.path(), podra_bin, None).expect("enable mcp idempotent");
    }

    let after = detect_mcp_clients(home.path());
    assert!(after.iter().all(|c| c.detected && c.enabled));

    // Verify existing Claude settings & sibling MCP servers were preserved.
    let claude_json: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(home.path().join(".claude.json")).expect("read claude"),
    )
    .expect("parse claude");
    assert_eq!(claude_json["theme"], "dark");
    assert_eq!(claude_json["mcpServers"]["other"]["command"], "other-mcp");
    assert_eq!(
        claude_json["mcpServers"]["podra"]["command"],
        "/usr/local/bin/podra"
    );

    // Verify Codex TOML preserved existing settings and only wrote one `[mcp_servers.podra]` block.
    let codex_toml =
        std::fs::read_to_string(home.path().join(".codex/config.toml")).expect("read codex");
    assert!(codex_toml.contains("model = \"gpt-5\""));
    assert!(codex_toml.contains("[mcp_servers.other]"));
    assert_eq!(codex_toml.matches("[mcp_servers.podra]").count(), 1);
}

#[test]
fn mcp_config_preserves_permissions_symlinks_bom_and_toml_inline_comments() {
    use podra_app::mcp_config::{McpClientKind, detect_mcp_clients, enable_podra_mcp};

    let home = tempfile::tempdir().expect("tempdir");
    let podra_bin = std::path::Path::new("/usr/local/bin/podra");

    // 1. Mode 0o600 + UTF-8 BOM + symlink on ~/.claude.json must be preserved.
    let real_claude = home.path().join("dotfiles-claude.json");
    std::fs::write(&real_claude, "\u{feff}{\"theme\":\"dark\"}\n").expect("write real claude");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&real_claude, std::fs::Permissions::from_mode(0o600))
            .expect("chmod 600");
        std::os::unix::fs::symlink(&real_claude, home.path().join(".claude.json"))
            .expect("symlink claude.json");
    }

    enable_podra_mcp(McpClientKind::ClaudeCode, home.path(), podra_bin, None)
        .expect("enable claude");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert!(
            std::fs::symlink_metadata(home.path().join(".claude.json"))
                .expect("lstat")
                .file_type()
                .is_symlink(),
            "symlink must be preserved"
        );
        let mode = std::fs::metadata(&real_claude)
            .expect("stat")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "0o600 permissions must be preserved");
    }

    // 2. Codex TOML with quoted keys, quoted `#`, and inline comments must remain valid TOML.
    std::fs::create_dir_all(home.path().join(".codex")).expect("mkdir codex");
    std::fs::write(
        home.path().join(".codex/config.toml"),
        "[mcp_servers.\"podra\"] # old quoted key\ncommand = \"old\"\n\n[mcp_servers.\"other#prod\"] # keep me\ncommand = \"other-mcp\"\n",
    )
    .expect("write codex");

    let custom_sock = std::path::Path::new("/tmp/custom-podra.sock");
    enable_podra_mcp(
        McpClientKind::Codex,
        home.path(),
        podra_bin,
        Some(custom_sock),
    )
    .expect("enable codex");
    let codex_toml =
        std::fs::read_to_string(home.path().join(".codex/config.toml")).expect("read codex");
    let parsed: toml_edit::DocumentMut = codex_toml.parse().expect("valid TOML output");
    assert_eq!(
        parsed["mcp_servers"]["other#prod"]["command"].as_str(),
        Some("other-mcp"),
        "quoted `#` table must be preserved"
    );
    assert_eq!(
        parsed["mcp_servers"]["podra"]["command"].as_str(),
        Some("/usr/local/bin/podra")
    );
    assert_eq!(
        parsed["mcp_servers"]["podra"]["args"]
            .as_array()
            .expect("args array")
            .iter()
            .filter_map(|v| v.as_str())
            .collect::<Vec<_>>(),
        vec!["--socket", "/tmp/custom-podra.sock", "mcp"]
    );
    assert!(
        detect_mcp_clients(home.path())
            .into_iter()
            .find(|c| c.kind == McpClientKind::Codex)
            .expect("codex")
            .enabled
    );

    // 3. Disabled OpenCode entries and null JSON entries must not report enabled.
    std::fs::create_dir_all(home.path().join(".config/opencode")).expect("mkdir opencode");
    std::fs::write(
        home.path().join(".config/opencode/opencode.json"),
        r#"{"mcp":{"podra":{"type":"local","command":["podra","mcp"],"enabled":false}}}"#,
    )
    .expect("write disabled opencode");
    std::fs::create_dir_all(home.path().join(".cursor")).expect("mkdir cursor");
    std::fs::write(
        home.path().join(".cursor/mcp.json"),
        r#"{"mcpServers":{"podra":null}}"#,
    )
    .expect("write null cursor");

    let statuses = detect_mcp_clients(home.path());
    assert!(
        !statuses
            .iter()
            .find(|c| c.kind == McpClientKind::OpenCode)
            .expect("opencode")
            .enabled
    );
    assert!(
        !statuses
            .iter()
            .find(|c| c.kind == McpClientKind::Cursor)
            .expect("cursor")
            .enabled
    );
}

#[tokio::test]
async fn fake_agent_runtime_and_app_store_correlate_with_fleet_without_duplicate_rows() {
    use podra_app::agent::{
        AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionSpec, FakeAgentRuntime,
    };
    use podra_app::store::ChatRole;

    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(34 * GIB)),
    ));
    let mut fleet_rx = fleet.subscribe().await.expect("subscribe");
    let mut store = AppStore::new(48 * GIB, 34 * GIB);

    let fleet_ctrl: Arc<dyn FleetControl> = fleet.clone();
    let runtime = FakeAgentRuntime::with_fleet(fleet_ctrl);
    let spec = AgentSessionSpec {
        runtime: AgentRuntimeKind::GeminiCli,
        label: "Gemini · demo".to_owned(),
        workspace_dir: None,
        podra_bin: std::path::PathBuf::from("/usr/local/bin/podra"),
        custom_socket: None,
    };

    let mut handle = runtime.start_session(spec.clone()).await.expect("start");
    let sid = handle.session_id.clone();
    let ws_label = spec.display_workspace(&handle.workspace_dir);
    store.register_in_app_session(
        sid.clone(),
        handle.correlation_key.clone(),
        handle.runtime,
        handle.label.clone(),
        ws_label,
    );
    assert_eq!(store.total_agent_count(), 1);
    assert_eq!(store.external_agents().len(), 0);

    store.push_user_prompt(&sid, "Open Settings and take a screenshot".to_owned());
    runtime
        .send_prompt(&sid, "Open Settings and take a screenshot".to_owned())
        .await
        .expect("send_prompt");

    // Drain agent events until TurnFinished arrives.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let ev = tokio::time::timeout_at(deadline, handle.events.recv())
            .await
            .expect("timed out waiting for fake agent event")
            .expect("agent event channel open");
        let done = matches!(ev, AgentSessionEvent::TurnFinished);
        store.apply_agent_event(&sid, ev);
        if done {
            break;
        }
    }
    drain_events(&mut fleet_rx, &mut store);

    // Correlation: Fleet acquired a device for "Gemini · demo", so fleet_row_for_session
    // finds it AND external_agents() excludes it (no duplicate row!).
    let session = store
        .in_app_sessions
        .iter()
        .find(|s| s.id == sid)
        .expect("session present");
    assert!(!session.is_streaming);
    assert!(session.messages.iter().any(|m| m.role == ChatRole::User));
    assert!(
        session
            .messages
            .iter()
            .any(|m| m.role == ChatRole::Assistant && !m.text.is_empty())
    );
    let correlated = store
        .fleet_row_for_session(session)
        .expect("correlated fleet row");
    assert!(correlated.bound_device.is_some());
    assert_eq!(store.external_agents().len(), 0);
    assert_eq!(store.total_agent_count(), 1);

    // Human takeover reflects on the correlated session row.
    let bound_dev = correlated.bound_device.clone().expect("bound device");
    fleet.pause_for_human(&bound_dev).await.expect("pause");
    drain_events(&mut fleet_rx, &mut store);
    assert!(matches!(
        store
            .fleet_row_for_session(&store.in_app_sessions[0])
            .expect("correlated")
            .status,
        AgentStatus::Paused { .. }
    ));

    // Hand back and stop the session -> releases the Fleet lease cleanly.
    fleet.resume_agent(&bound_dev).await.expect("resume");
    runtime.stop_session(&sid).await.expect("stop");
    store.remove_in_app_session(&sid);
    drain_events(&mut fleet_rx, &mut store);
    assert_eq!(store.total_agent_count(), 0);
    assert_eq!(store.wall_devices().len(), 0);
}

#[test]
fn parse_ndjson_event_normalizes_gemini_claude_codex_and_opencode_streams() {
    use podra_app::agent::{
        AgentRuntimeKind, AgentSessionEvent, ToolActivityStatus, parse_ndjson_event,
    };

    // Gemini CLI stream-json
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::GeminiCli,
            r#"{"type":"init","session_id":"gem-123"}"#,
        ),
        vec![AgentSessionEvent::SessionReady {
            provider_session_id: Some("gem-123".to_owned()),
        }]
    );
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::GeminiCli,
            r#"{"type":"message","role":"assistant","content":"Checking the screen","delta":true}"#,
        ),
        vec![AgentSessionEvent::AssistantDelta {
            text: "Checking the screen".to_owned(),
        }]
    );
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::GeminiCli,
            r#"{"type":"tool_use","tool_name":"podra_screenshot"}"#,
        ),
        vec![AgentSessionEvent::ToolActivity {
            name: "podra_screenshot".to_owned(),
            status: ToolActivityStatus::Running,
        }]
    );
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::GeminiCli,
            r#"{"type":"result","status":"success"}"#,
        ),
        vec![AgentSessionEvent::TurnFinished]
    );

    // Claude Code stream-json
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::ClaudeCode,
            r#"{"type":"system","subtype":"init","session_id":"cld-456"}"#,
        ),
        vec![AgentSessionEvent::SessionReady {
            provider_session_id: Some("cld-456".to_owned()),
        }]
    );
    let claude_assistant = parse_ndjson_event(
        AgentRuntimeKind::ClaudeCode,
        r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Launching app"},{"type":"tool_use","name":"podra_tap"}]}}"#,
    );
    assert_eq!(
        claude_assistant,
        vec![
            AgentSessionEvent::AssistantDelta {
                text: "Launching app".to_owned(),
            },
            AgentSessionEvent::ToolActivity {
                name: "podra_tap".to_owned(),
                status: ToolActivityStatus::Running,
            },
        ]
    );

    // Codex exec --json
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::Codex,
            r#"{"type":"thread.started","thread_id":"cdx-789"}"#,
        ),
        vec![AgentSessionEvent::SessionReady {
            provider_session_id: Some("cdx-789".to_owned()),
        }]
    );
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::Codex,
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"Done checking login"}}"#,
        ),
        vec![AgentSessionEvent::AssistantDelta {
            text: "Done checking login".to_owned(),
        }]
    );

    // OpenCode run --format json
    assert_eq!(
        parse_ndjson_event(
            AgentRuntimeKind::OpenCode,
            r#"{"type":"text","sessionID":"oc-012","part":{"text":"Inspecting hierarchy"}}"#,
        ),
        vec![
            AgentSessionEvent::SessionReady {
                provider_session_id: Some("oc-012".to_owned()),
            },
            AgentSessionEvent::AssistantDelta {
                text: "Inspecting hierarchy".to_owned(),
            },
        ]
    );
}

#[tokio::test]
async fn regression_unique_correlation_verbatim_deltas_tool_id_and_takeover_stop() {
    use std::collections::HashMap;

    use podra_app::agent::{
        AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionSpec, FakeAgentRuntime,
        ToolActivityStatus, parse_ndjson_event_with_state, resolve_binary_in_dirs,
    };
    use podra_app::store::ChatRole;

    // 1. Executable check (#11): non-executable file in earlier dir is skipped.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_a = tempfile::tempdir().expect("dir_a");
        let dir_b = tempfile::tempdir().expect("dir_b");
        let non_exec = dir_a.path().join("gemini");
        let exec = dir_b.path().join("gemini");
        std::fs::write(&non_exec, "#!/bin/sh\n").expect("write non_exec");
        std::fs::set_permissions(&non_exec, std::fs::Permissions::from_mode(0o644))
            .expect("chmod 644");
        std::fs::write(&exec, "#!/bin/sh\n").expect("write exec");
        std::fs::set_permissions(&exec, std::fs::Permissions::from_mode(0o755)).expect("chmod 755");
        assert_eq!(
            resolve_binary_in_dirs(
                "gemini",
                &[dir_a.path().to_path_buf(), dir_b.path().to_path_buf()]
            ),
            Some(exec)
        );
    }

    // 2. Gemini tool_id correlation (#7).
    let mut tool_names = HashMap::new();
    let start_evs = parse_ndjson_event_with_state(
        AgentRuntimeKind::GeminiCli,
        r#"{"type":"tool_use","tool_id":"call-42","tool_name":"podra_screenshot"}"#,
        &mut tool_names,
    );
    assert_eq!(
        start_evs,
        vec![AgentSessionEvent::ToolActivity {
            name: "podra_screenshot".to_owned(),
            status: ToolActivityStatus::Running,
        }]
    );
    let result_evs = parse_ndjson_event_with_state(
        AgentRuntimeKind::GeminiCli,
        r#"{"type":"tool_result","tool_id":"call-42","status":"success"}"#,
        &mut tool_names,
    );
    assert_eq!(
        result_evs,
        vec![AgentSessionEvent::ToolActivity {
            name: "podra_screenshot".to_owned(),
            status: ToolActivityStatus::Succeeded,
        }]
    );

    // 3. Verbatim streaming deltas (#12) + unique correlation keys (#16) + stop during HumanTakeover (#10).
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(34 * GIB)),
    ));
    let mut fleet_rx = fleet.subscribe().await.expect("subscribe");
    let mut store = AppStore::new(48 * GIB, 34 * GIB);
    let fleet_ctrl: Arc<dyn FleetControl> = fleet.clone();
    let runtime = FakeAgentRuntime::with_fleet(fleet_ctrl);

    let spec = AgentSessionSpec {
        runtime: AgentRuntimeKind::GeminiCli,
        label: "session-1".to_owned(),
        workspace_dir: None,
        podra_bin: std::path::PathBuf::from("/usr/local/bin/podra"),
        custom_socket: None,
    };

    // Start two sessions with the EXACT same display label; correlation keys must not collide.
    let mut h1 = runtime.start_session(spec.clone()).await.expect("start 1");
    let h2 = runtime.start_session(spec.clone()).await.expect("start 2");
    assert_ne!(h1.correlation_key, h2.correlation_key);

    store.register_in_app_session(
        h1.session_id.clone(),
        h1.correlation_key.clone(),
        h1.runtime,
        h1.label.clone(),
        "scratch".to_owned(),
    );
    store.register_in_app_session(
        h2.session_id.clone(),
        h2.correlation_key.clone(),
        h2.runtime,
        h2.label.clone(),
        "scratch".to_owned(),
    );

    // Verbatim deltas: "Hel" + "lo" -> "Hello" (no inserted newline).
    store.push_user_prompt(&h2.session_id, "hi".to_owned());
    store.apply_agent_event(
        &h2.session_id,
        AgentSessionEvent::AssistantDelta {
            text: "Hel".to_owned(),
        },
    );
    store.apply_agent_event(
        &h2.session_id,
        AgentSessionEvent::AssistantDelta {
            text: "lo".to_owned(),
        },
    );
    assert!(store.active_session_is_streaming());
    // Busy send error must preserve streaming state (#17).
    store.push_send_error(&h2.session_id, "busy".to_owned(), true);
    assert!(store.active_session_is_streaming());
    let s2 = store
        .in_app_sessions
        .iter()
        .find(|s| s.id == h2.session_id)
        .expect("s2");
    assert!(
        s2.messages
            .iter()
            .any(|m| m.role == ChatRole::Assistant && m.text == "Hello")
    );

    // Drive h1 to acquire a device -> only h1 correlates, NOT h2 even though labels match!
    runtime
        .send_prompt(&h1.session_id, "check".to_owned())
        .await
        .expect("send h1");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let ev = tokio::time::timeout_at(deadline, h1.events.recv())
            .await
            .expect("timeout")
            .expect("open");
        if matches!(ev, AgentSessionEvent::TurnFinished) {
            break;
        }
    }
    drain_events(&mut fleet_rx, &mut store);

    let s1 = store
        .in_app_sessions
        .iter()
        .find(|s| s.id == h1.session_id)
        .expect("s1");
    let s2 = store
        .in_app_sessions
        .iter()
        .find(|s| s.id == h2.session_id)
        .expect("s2");
    let row1 = store.fleet_row_for_session(s1).expect("h1 bound");
    assert!(
        store.fleet_row_for_session(s2).is_none(),
        "h2 must not collide with h1's Fleet row"
    );

    // Stop h1 while paused in HumanTakeover -> force_release cleans up the device (#10).
    let dev1 = row1.bound_device.clone().expect("dev1");
    fleet.pause_for_human(&dev1).await.expect("pause");
    runtime.stop_session(&h1.session_id).await.expect("stop h1");
    store.remove_in_app_session(&h1.session_id);
    drain_events(&mut fleet_rx, &mut store);
    assert_eq!(store.wall_devices().len(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn cli_agent_runtime_seam_wires_temp_mcp_config_streams_ndjson_and_cleans_up() {
    use std::os::unix::fs::PermissionsExt;

    use podra_app::agent::{
        AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionSpec, CliAgentRuntime,
        ToolActivityStatus,
    };

    let tmp = tempfile::tempdir().expect("tempdir");
    let stub_script = tmp.path().join("fake-gemini.sh");
    let captured_cfg_path = tmp.path().join("captured-cfg-path.txt");

    // Fake Gemini CLI stub that records GEMINI_CLI_SYSTEM_SETTINGS_PATH, streams NDJSON
    // (including tool_use + tool_result with tool_id), and exits non-zero with empty stderr on "fail".
    let script = format!(
        r#"#!/bin/sh
echo "$GEMINI_CLI_SYSTEM_SETTINGS_PATH" > "{}"
if [ "$2" = "fail" ]; then
  exit 7
fi
echo '{{"type":"init","session_id":"gem-seam-1"}}'
echo '{{"type":"tool_use","tool_id":"t-1","tool_name":"podra_screenshot"}}'
echo '{{"type":"tool_result","tool_id":"t-1","status":"success"}}'
echo '{{"type":"message","role":"assistant","content":"Hel","delta":true}}'
echo '{{"type":"message","role":"assistant","content":"lo","delta":true}}'
echo '{{"type":"result","status":"success"}}'
"#,
        captured_cfg_path.display()
    );
    std::fs::write(&stub_script, script).expect("write stub");
    std::fs::set_permissions(&stub_script, std::fs::Permissions::from_mode(0o755))
        .expect("chmod stub");

    let runtime =
        CliAgentRuntime::new().with_binary_override(AgentRuntimeKind::GeminiCli, stub_script);
    let mut handle = runtime
        .start_session(AgentSessionSpec {
            runtime: AgentRuntimeKind::GeminiCli,
            label: "session-1".to_owned(),
            workspace_dir: None,
            podra_bin: std::path::PathBuf::from("/usr/local/bin/podra"),
            custom_socket: Some(std::path::PathBuf::from("/tmp/test-podra.sock")),
        })
        .await
        .expect("start_session");

    assert!(handle.workspace_dir.is_dir());

    // Turn 1: happy path NDJSON streaming + tool_id correlation + immediate follow-up acceptance.
    runtime
        .send_prompt(&handle.session_id, "hello".to_owned())
        .await
        .expect("send turn 1");

    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let ev = tokio::time::timeout_at(deadline, handle.events.recv())
            .await
            .expect("timeout turn 1")
            .expect("open");
        let done = matches!(ev, AgentSessionEvent::TurnFinished);
        events.push(ev);
        if done {
            break;
        }
    }
    assert!(events.contains(&AgentSessionEvent::ToolActivity {
        name: "podra_screenshot".to_owned(),
        status: ToolActivityStatus::Succeeded,
    }));

    // Verify per-session temp MCP JSON was created with unique correlation_key and custom socket.
    let cfg_path_str = std::fs::read_to_string(&captured_cfg_path)
        .expect("read captured path")
        .trim()
        .to_owned();
    let cfg_path = std::path::PathBuf::from(&cfg_path_str);
    assert!(cfg_path.is_file(), "temp Gemini MCP config must exist");
    let cfg_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&cfg_path).expect("read cfg"))
            .expect("valid json");
    let args = cfg_json["mcpServers"]["podra"]["args"]
        .as_array()
        .expect("args");
    assert!(
        args.iter()
            .any(|a| a.as_str() == Some("/tmp/test-podra.sock"))
    );
    assert!(
        args.iter()
            .any(|a| a.as_str() == Some(handle.correlation_key.as_str()))
    );

    // Turn 2: immediately send follow-up after TurnFinished (#2) and verify non-zero empty-stderr
    // exit emits an Error event (#3).
    runtime
        .send_prompt(&handle.session_id, "fail".to_owned())
        .await
        .expect("immediate follow-up after TurnFinished must succeed");
    let mut saw_error = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let ev = tokio::time::timeout_at(deadline, handle.events.recv())
            .await
            .expect("timeout turn 2")
            .expect("open");
        if let AgentSessionEvent::Error { ref message } = ev
            && message.contains('7')
        {
            saw_error = true;
        }
        if matches!(ev, AgentSessionEvent::TurnFinished) {
            break;
        }
    }
    assert!(saw_error, "non-zero exit with empty stderr must emit Error");

    // Stop session -> cleans up both scratch workspace AND temp MCP config file.
    runtime
        .stop_session(&handle.session_id)
        .await
        .expect("stop_session");
    assert!(
        !cfg_path.exists(),
        "temp MCP config must be deleted on stop_session"
    );
    assert!(
        !handle.workspace_dir.exists(),
        "scratch workspace must be deleted on stop_session"
    );
}

#[test]
fn rgba_frame_to_render_image_converts_valid_frames_and_rejects_malformed_buffers() {
    use podra_app::video::{PixelFormat, VideoFrame, rgba_frame_to_render_image};

    let valid = VideoFrame {
        seq: 1,
        width: 2,
        height: 2,
        native_width: 1080,
        native_height: 2400,
        format: PixelFormat::Rgba8,
        rgba: vec![
            255, 0, 0, 255, 0, 255, 0, 255, 0, 0, 255, 255, 255, 255, 255, 255,
        ]
        .into(),
    };
    assert!(rgba_frame_to_render_image(valid).is_some());

    // Zero-swizzle, zero-copy BGRA8 fast path (Apple VideoToolbox output).
    let valid_bgra = VideoFrame {
        seq: 10,
        width: 2,
        height: 2,
        native_width: 1080,
        native_height: 2400,
        format: PixelFormat::Bgra8,
        rgba: vec![0x10u8; 16].into(),
    };
    assert!(rgba_frame_to_render_image(valid_bgra).is_some());

    let wrong_len = VideoFrame {
        seq: 2,
        width: 2,
        height: 2,
        native_width: 2,
        native_height: 2,
        format: PixelFormat::Rgba8,
        rgba: vec![0u8; 8].into(),
    };
    assert!(rgba_frame_to_render_image(wrong_len).is_none());

    let zero_dim = VideoFrame {
        seq: 3,
        width: 0,
        height: 2,
        native_width: 0,
        native_height: 2,
        format: PixelFormat::Rgba8,
        rgba: Vec::new().into(),
    };
    assert!(rgba_frame_to_render_image(zero_dim).is_none());
}

#[test]
fn normalize_screen_coordinates_maps_bounds_and_clamps_out_of_range() {
    use podra_app::video::{ScreenRect, map_contained_screen_point};

    let portrait_box = ScreenRect {
        x: 0.0,
        y: 0.0,
        width: 200.0,
        height: 400.0,
    };

    // Zero-size container returns None.
    assert_eq!(
        map_contained_screen_point(
            10.0,
            10.0,
            ScreenRect {
                x: 0.0,
                y: 0.0,
                width: 0.0,
                height: 400.0,
            },
            (200, 400),
            false
        ),
        None
    );

    // ObjectFit::Contain: 200x100 landscape image inside 200x400 portrait container
    // fits to 200x100 centered at y = 150..250.
    assert_eq!(
        map_contained_screen_point(100.0, 50.0, portrait_box, (200, 100), false),
        None,
        "pointer-down on top letterbox bar must be rejected"
    );
    assert_eq!(
        map_contained_screen_point(100.0, 350.0, portrait_box, (200, 100), false),
        None,
        "pointer-down on bottom letterbox bar must be rejected"
    );
    assert_eq!(
        map_contained_screen_point(100.0, 350.0, portrait_box, (200, 100), true),
        Some((0.5, 1.0)),
        "swipe release past bottom edge clamps cleanly to 1.0"
    );
    assert_eq!(
        map_contained_screen_point(100.0, 200.0, portrait_box, (200, 100), false),
        Some((0.5, 0.5)),
        "center of fitted landscape image maps cleanly to (0.5, 0.5)"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn scrcpy_frame_source_live_screencap_pump_decodes_png_and_cleans_up_on_detach() {
    use std::io::Cursor;
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().expect("tempdir");
    let png_path = tmp.path().join("frame.png");
    let swipe_log = tmp.path().join("swipe.log");
    let cap_log = tmp.path().join("cap.log");
    let fake_adb = tmp.path().join("adb");

    // Generate a 600x1200 PNG so Grid540p15 downscales preview to 270x540 while preserving
    // native_width=600, native_height=1200 (#7).
    let img_buf = image::RgbaImage::from_pixel(600, 1200, image::Rgba([0x12, 0x34, 0x56, 0xFF]));
    let mut png_bytes = Vec::new();
    img_buf
        .write_to(&mut Cursor::new(&mut png_bytes), image::ImageFormat::Png)
        .expect("encode png");
    std::fs::write(&png_path, &png_bytes).expect("write png");

    let script = format!(
        r#"#!/bin/sh
if [ "$3" = "exec-out" ] && [ "$4" = "screencap" ]; then
  echo "cap" >> "{}"
  cat "{}"
  exit 0
fi
if [ "$3" = "shell" ] && [ "$4" = "input" ] && [ "$5" = "swipe" ]; then
  echo "$6 $7 $8 $9 ${{10}}" > "{}"
  exit 0
fi
exit 0
"#,
        cap_log.display(),
        png_path.display(),
        swipe_log.display()
    );
    std::fs::write(&fake_adb, script).expect("write fake adb");
    std::fs::set_permissions(&fake_adb, std::fs::Permissions::from_mode(0o755))
        .expect("chmod fake adb");

    let source = ScrcpyFrameSource::new(ScrcpyConfig {
        adb_bin: fake_adb,
        scrcpy_server_jar: None,
        server_version: "3.1".to_owned(),
    });
    let mut handle = source
        .attach(
            StreamTarget {
                device_id: DeviceId::new("emu-live"),
                serial: "emulator-5554".to_owned(),
                console_port: Some(5554),
                grpc_port: None,
            },
            QualityTier::Grid540p15,
        )
        .await
        .expect("attach");

    // Wait for the live screencap pump to publish its first decoded RGBA VideoFrame.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let frame = loop {
        if let Some(f) = handle.frames.borrow().clone() {
            break f;
        }
        tokio::time::timeout_at(deadline, handle.frames.changed())
            .await
            .expect("timed out waiting for live screencap frame")
            .expect("watch channel open");
    };
    assert_eq!(frame.width, 270);
    assert_eq!(frame.height, 540);
    assert_eq!(frame.native_width, 600);
    assert_eq!(frame.native_height, 1200);
    assert_eq!(frame.rgba.len(), 270 * 540 * 4);
    assert!(podra_app::video::rgba_frame_to_render_image(frame.clone()).is_some());

    // Verify InputEvent::Swipe dispatches using native display dimensions.
    source
        .send_input(
            &handle.stream_id,
            InputEvent::Swipe {
                x1_norm: 0.5,
                y1_norm: 0.75,
                x2_norm: 0.5,
                y2_norm: 0.25,
                duration_ms: 250,
                screen_width: frame.native_width,
                screen_height: frame.native_height,
            },
        )
        .await
        .expect("send swipe");
    let recorded = std::fs::read_to_string(&swipe_log).expect("read swipe log");
    assert_eq!(recorded.trim(), "300 900 300 300 250");

    // Detach cleanly stops the pump task (#9): capture count must stop growing after detach.
    source.detach(&handle.stream_id).await.expect("detach");
    let count_after_detach = std::fs::read_to_string(&cap_log)
        .unwrap_or_default()
        .lines()
        .count();
    tokio::time::sleep(Duration::from_millis(900)).await;
    let count_later = std::fs::read_to_string(&cap_log)
        .unwrap_or_default()
        .lines()
        .count();
    assert_eq!(
        count_after_detach, count_later,
        "screencap pump must stop executing after detach"
    );
    assert!(
        source
            .send_input(
                &handle.stream_id,
                InputEvent::KeyPress { android_keycode: 4 }
            )
            .await
            .is_err()
    );
}

#[test]
fn h264_annex_b_splitter_avcc_converter_and_scrcpy_v3_headers() {
    use podra_app::video::h264::{
        NALU_TYPE_IDR, NALU_TYPE_PPS, NALU_TYPE_SPS, nalu_type, nalus_to_avcc,
        parse_scrcpy_packet_header, parse_scrcpy_video_header, split_annex_b_nalus,
    };

    // Mixed 4-byte and 3-byte Annex-B start codes containing SPS, PPS, and IDR NALUs.
    let stream = [
        0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E, // SPS (type 7)
        0x00, 0x00, 0x01, 0x68, 0xCE, 0x3C, 0x80, // PPS (type 8)
        0x00, 0x00, 0x00, 0x01, 0x65, 0x88, 0x84, // IDR (type 5)
    ];
    let nalus = split_annex_b_nalus(&stream);
    assert_eq!(nalus.len(), 3);
    assert_eq!(nalu_type(nalus[0]), Some(NALU_TYPE_SPS));
    assert_eq!(nalu_type(nalus[1]), Some(NALU_TYPE_PPS));
    assert_eq!(nalu_type(nalus[2]), Some(NALU_TYPE_IDR));

    let avcc = nalus_to_avcc(&[nalus[2]]);
    assert_eq!(avcc, vec![0x00, 0x00, 0x00, 0x03, 0x65, 0x88, 0x84]);

    // scrcpy v3.1 12-byte video header: "h264" + 1080 + 2400.
    let mut vhdr = [0u8; 12];
    vhdr[0..4].copy_from_slice(b"h264");
    vhdr[4..8].copy_from_slice(&1080u32.to_be_bytes());
    vhdr[8..12].copy_from_slice(&2400u32.to_be_bytes());
    let parsed_vhdr = parse_scrcpy_video_header(vhdr).expect("valid h264 header");
    assert_eq!(parsed_vhdr.width, 1080);
    assert_eq!(parsed_vhdr.height, 2400);

    let mut bad_vhdr = vhdr;
    bad_vhdr[0..4].copy_from_slice(b"av01");
    assert!(parse_scrcpy_video_header(bad_vhdr).is_err());

    // scrcpy v3.1 12-byte packet header: config + keyframe flags + PTS + size.
    let pts_flags: u64 = (1u64 << 63) | (1u64 << 62) | 42_000;
    let mut phdr = [0u8; 12];
    phdr[0..8].copy_from_slice(&pts_flags.to_be_bytes());
    phdr[8..12].copy_from_slice(&1234u32.to_be_bytes());
    let parsed_phdr = parse_scrcpy_packet_header(phdr);
    assert!(parsed_phdr.is_config);
    assert!(parsed_phdr.is_keyframe);
    assert_eq!(parsed_phdr.pts, 42_000);
    assert_eq!(parsed_phdr.packet_size, 1234);
}

#[cfg(target_os = "macos")]
#[test]
fn videotoolbox_decoder_handles_empty_and_non_idr_packets_safely() {
    use podra_app::video::videotoolbox::VideoToolboxDecoder;

    let mut dec = VideoToolboxDecoder::new();
    // Empty or non-Annex-B packets are safely ignored.
    assert!(dec.decode_annex_b(&[], false).expect("empty").is_none());
    // Non-IDR P-frame before any SPS/PPS or IDR is safely dropped.
    let p_frame = [0x00, 0x00, 0x00, 0x01, 0x41, 0x9A, 0x22];
    assert!(
        dec.decode_annex_b(&p_frame, false)
            .expect("drop pre-idr")
            .is_none()
    );
    drop(dec);
}
