#![deny(clippy::all)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::path::PathBuf;
use std::sync::Arc;

use gpui::{App, Bounds, WindowBounds, WindowOptions, prelude::*, px, size};
use gpui_platform::application;
use podra_app::agent::{AgentRuntime, CliAgentRuntime, FakeAgentRuntime};
use podra_app::mcp_config::resolve_podra_cli_binary;
use podra_app::store::AppStore;
use podra_app::ui::{PodraWorkstation, WorkstationDeps};
use podra_app::video::{FakeFrameSource, FrameSource, ScrcpyConfig, ScrcpyFrameSource};
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{DaemonClient, Fleet, FleetConfig, FleetControl, MemoryProbe, SystemMemoryProbe};

const GIB: u64 = 1024 * 1024 * 1024;

fn parse_cli_args() -> (bool, Option<PathBuf>) {
    let mut demo_mode = false;
    let mut custom_socket = None;
    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--demo" => demo_mode = true,
            "--socket" => {
                if let Some(next) = iter.next()
                    && !next.starts_with("--")
                {
                    custom_socket = Some(PathBuf::from(next));
                }
            }
            _ => {}
        }
    }
    (demo_mode, custom_socket)
}

#[cfg(target_os = "macos")]
fn query_host_total_ram_bytes(fallback: u64) -> u64 {
    let mut memsize: u64 = 0;
    let mut len = std::mem::size_of::<u64>();
    // SAFETY: `sysctlbyname` writes a single `u64` into `memsize` with its exact byte length.
    let rc = unsafe {
        libc::sysctlbyname(
            c"hw.memsize".as_ptr(),
            (&raw mut memsize).cast::<libc::c_void>(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc == 0 && memsize > 0 {
        memsize
    } else {
        fallback
    }
}

#[cfg(not(target_os = "macos"))]
fn query_host_total_ram_bytes(fallback: u64) -> u64 {
    fallback
}

struct RuntimeState {
    fleet: Arc<dyn FleetControl>,
    frame_source: Arc<dyn FrameSource>,
    agent_runtime: Arc<dyn AgentRuntime>,
    initial_store: AppStore,
    socket_label: String,
}

fn main() {
    let (demo_mode, custom_socket) = parse_cli_args();

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("failed to initialize Podra async runtime: {err}");
            return;
        }
    };

    let state = if demo_mode {
        rt.block_on(build_demo_state())
    } else {
        let socket_path = custom_socket
            .clone()
            .unwrap_or_else(|| FleetConfig::default().socket_path);
        let label = socket_path.display().to_string();
        let podra_bin = resolve_podra_cli_binary();
        let available = SystemMemoryProbe.available_bytes();
        let total = query_host_total_ram_bytes(available.max(16 * GIB));
        let mut store = AppStore::new(total, available);

        let client: Arc<dyn FleetControl> = match rt.block_on(
            DaemonClient::connect_or_spawn_binary(socket_path.clone(), podra_bin),
        ) {
            Ok(client) => {
                match rt.block_on(client.list_devices()) {
                    Ok(devices) => {
                        store.daemon_connected = true;
                        store.sync_devices(devices);
                    }
                    Err(err) => {
                        store.daemon_connected = false;
                        store.status_banner = Some(format!("Failed to sync daemon: {err}"));
                    }
                }
                Arc::new(client)
            }
            Err(err) => {
                store.daemon_connected = false;
                store.status_banner = Some(format!(
                    "Daemon unavailable ({err}) — run `podra daemon` or launch with `--demo`"
                ));
                Arc::new(DaemonClient::new(socket_path))
            }
        };
        let video: Arc<dyn FrameSource> = Arc::new(ScrcpyFrameSource::new(ScrcpyConfig::default()));
        let runtime: Arc<dyn AgentRuntime> = Arc::new(CliAgentRuntime::new());
        RuntimeState {
            fleet: client,
            frame_source: video,
            agent_runtime: runtime,
            initial_store: store,
            socket_label: label,
        }
    };

    let custom_socket_for_win = if demo_mode {
        None
    } else {
        custom_socket.clone()
    };
    let rt_handle = rt.handle().clone();
    application().run(move |cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(1440.0), px(900.0)), cx);
        let fleet_for_win = Arc::clone(&state.fleet);
        let video_for_win = Arc::clone(&state.frame_source);
        let agent_for_win = Arc::clone(&state.agent_runtime);
        let store_for_win = state.initial_store.clone();
        let label_for_win = state.socket_label.clone();
        let socket_for_win = custom_socket_for_win.clone();
        let rt_for_win = rt_handle.clone();

        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                ..Default::default()
            },
            move |_, cx| {
                cx.new(|cx| {
                    let mut view = PodraWorkstation::new(
                        WorkstationDeps {
                            fleet: fleet_for_win,
                            frame_source: video_for_win,
                            agent_runtime: agent_for_win,
                            rt: rt_for_win,
                            demo_mode,
                            initial_store: store_for_win,
                            socket_label: label_for_win.into(),
                            custom_socket: socket_for_win,
                        },
                        cx,
                    );
                    view.start_event_loop(cx);
                    view
                })
            },
        )
        .detach_and_log_err(cx);
        cx.activate(true);
    });
}

async fn build_demo_state() -> RuntimeState {
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet: Arc<dyn FleetControl> = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(34 * GIB)),
    ));

    // Start cleanly with 0 devices and 0 agents; user clicks `+ Add Device` or `+ Add Agent`.
    let store = AppStore::new(48 * GIB, 34 * GIB);
    let runtime: Arc<dyn AgentRuntime> = Arc::new(FakeAgentRuntime::with_fleet(Arc::clone(&fleet)));

    RuntimeState {
        fleet,
        frame_source: Arc::new(FakeFrameSource::new()),
        agent_runtime: runtime,
        initial_store: store,
        socket_label: "demo (in-process)".to_owned(),
    }
}
