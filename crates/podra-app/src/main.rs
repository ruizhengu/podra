#![deny(clippy::all)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::path::PathBuf;
use std::sync::Arc;

use gpui::{App, Bounds, WindowBounds, WindowOptions, prelude::*, px, size};
use gpui_platform::application;
use podra_app::store::AppStore;
use podra_app::ui::PodraWorkstation;
use podra_app::video::{FakeFrameSource, FrameSource, ScrcpyConfig, ScrcpyFrameSource};
use podra_core::testing::{FakeDeviceBackend, FakeMemoryProbe};
use podra_core::{
    AcquireRequest, AgentIdentity, DaemonClient, DeviceOp, Fleet, FleetConfig, FleetControl,
    MemoryProbe, SnapshotOp, SystemMemoryProbe, Target,
};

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

    let (fleet, frame_source, initial_store, socket_label): (
        Arc<dyn FleetControl>,
        Arc<dyn FrameSource>,
        AppStore,
        String,
    ) = if demo_mode {
        rt.block_on(build_demo_state())
    } else {
        let socket_path = custom_socket.unwrap_or_else(|| FleetConfig::default().socket_path);
        let label = socket_path.display().to_string();
        let client: Arc<dyn FleetControl> = Arc::new(DaemonClient::new(socket_path));
        let available = SystemMemoryProbe.available_bytes();
        let total = query_host_total_ram_bytes(available.max(16 * GIB));
        let mut store = AppStore::new(total, available);
        match rt.block_on(client.list_devices()) {
            Ok(devices) => {
                store.daemon_connected = true;
                store.sync_devices(devices);
            }
            Err(_) => {
                store.daemon_connected = false;
                store.status_banner =
                    Some("Daemon offline — run `podra daemon` or launch with `--demo`".to_owned());
            }
        }
        let video: Arc<dyn FrameSource> = Arc::new(ScrcpyFrameSource::new(ScrcpyConfig::default()));
        (client, video, store, label)
    };

    let rt_handle = rt.handle().clone();
    application().run(move |cx: &mut App| {
        let bounds = Bounds::centered(None, size(px(1440.0), px(900.0)), cx);
        let fleet_for_win = Arc::clone(&fleet);
        let video_for_win = Arc::clone(&frame_source);
        let store_for_win = initial_store.clone();
        let label_for_win = socket_label.clone();
        let rt_for_win = rt_handle.clone();

        cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                ..Default::default()
            },
            move |_, cx| {
                cx.new(|cx| {
                    let mut view = PodraWorkstation::new(
                        fleet_for_win,
                        video_for_win,
                        rt_for_win,
                        store_for_win,
                        label_for_win,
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

async fn build_demo_state() -> (
    Arc<dyn FleetControl>,
    Arc<dyn FrameSource>,
    AppStore,
    String,
) {
    let backend = Arc::new(FakeDeviceBackend::new());
    backend.add_usb_device("usb-pixel-8", "Pixel 8 Pro", "USB8PRO", Some(35));

    let fleet = Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(34 * GIB)),
    ));

    let mut store = AppStore::new(48 * GIB, 34 * GIB);
    let mut rx = fleet.subscribe().await.ok();

    if let Ok(lease1) = fleet
        .acquire(AcquireRequest::ephemeral(
            AgentIdentity::new("Agent 1").with_worktree("claude / fix-auth"),
        ))
        .await
    {
        let _ = fleet
            .snapshot(
                Target::Lease(lease1.id.clone()),
                SnapshotOp::Save {
                    name: "logged_in".to_owned(),
                },
            )
            .await;
        let _ = fleet
            .exec(
                Target::Lease(lease1.id),
                DeviceOp::AppInstall {
                    apk_path: "debug.apk".to_owned(),
                },
            )
            .await;
    }

    let _ = fleet
        .acquire(AcquireRequest::ephemeral(
            AgentIdentity::new("Agent 2").with_worktree("codex / checkout"),
        ))
        .await;

    if let Ok(devices) = fleet.list_devices().await {
        store.sync_devices(devices);
    }
    if let Some(ref mut events) = rx {
        while let Ok(ev) = events.try_recv() {
            store.apply_event(ev);
        }
    }

    (
        fleet as Arc<dyn FleetControl>,
        Arc::new(FakeFrameSource::new()) as Arc<dyn FrameSource>,
        store,
        "demo (in-process)".to_owned(),
    )
}
