use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use gpui::{
    Bounds, Context, Entity, FocusHandle, IntoElement, KeyDownEvent, MouseButton,
    PathPromptOptions, Pixels, Point, RenderImage, SharedString, Window, div, prelude::*, px,
};
use podra_core::{
    AgentIdentity, BootstrapProgress, DeviceId, DeviceOp, DeviceOpResult, DeviceSpec, DeviceState,
    EulaConsent, FleetControl, SdkBootstrap, SdkSpec, SnapshotOp, Target,
};

use crate::agent::{
    AgentRuntime, AgentRuntimeAvailability, AgentRuntimeKind, AgentSessionId, AgentSessionSpec,
    detect_installed_runtimes,
};
use crate::mcp_config::{
    McpClientKind, McpClientStatus, detect_mcp_clients, enable_podra_mcp, resolve_podra_cli_binary,
};
use crate::store::AppStore;
use crate::ui::prompt_input::{PromptInput, PromptSubmitted};
use crate::ui::theme::{
    AMBER_DOT, BG_CANVAS, BG_CHROME, BORDER_HAIRLINE, BTN_PRIMARY_BG, BTN_PRIMARY_FG, EMERALD_DOT,
    TEXT_MUTED, TEXT_PRIMARY, TEXT_SUBTLE, color,
};
use crate::video::{
    FrameSource, InputEvent, QualityTier, ScreenRect, StreamId, StreamTarget,
    map_contained_screen_point, rgba_frame_to_render_image,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AddAgentTab {
    NewSession,
    ExternalIde,
}

#[derive(Clone)]
pub(super) struct DeviceFrameState {
    pub image: Arc<RenderImage>,
    pub width: u32,
    pub height: u32,
    pub native_width: u32,
    pub native_height: u32,
}

enum StreamSlot {
    Pending {
        token: u64,
        desired_quality: QualityTier,
    },
    Active {
        stream_id: StreamId,
        quality: QualityTier,
        watcher_abort: tokio::task::AbortHandle,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SdkSetupState {
    Ready,
    Missing { summary: String },
    Installing { stage: String },
    Failed { message: String },
}

#[derive(Debug, Default)]
pub(super) struct DeviceLogcatState {
    pub entries: Vec<String>,
    pub loading: bool,
    generation: u64,
}

#[derive(Debug, Default)]
pub(super) struct LogcatDrawerState {
    pub open_device: Option<DeviceId>,
    pub per_device: HashMap<DeviceId, DeviceLogcatState>,
}

impl LogcatDrawerState {
    fn bump_generation(&mut self, device_id: &DeviceId) -> u64 {
        let state = self.per_device.entry(device_id.clone()).or_default();
        state.generation = state.generation.wrapping_add(1);
        state.generation
    }

    fn is_current_generation(&self, device_id: &DeviceId, generation: u64) -> bool {
        self.per_device
            .get(device_id)
            .is_some_and(|s| s.generation == generation)
    }

    fn remove_device(&mut self, device_id: &DeviceId) {
        if self.open_device.as_ref() == Some(device_id) {
            self.open_device = None;
        }
        self.per_device.remove(device_id);
    }
}

struct ActiveDrag {
    device_id: DeviceId,
    x_norm: f32,
    y_norm: f32,
    started_at: Instant,
}

/// Main native macOS GPUI Workstation view implementing `.stitch/DESIGN.md`.
///
/// Thin reactive presentation shell: subscribes to `FleetControl` and `AgentRuntime` events via
/// [`AppStore`] and delegates every user click to `FleetControl`, `FrameSource`, or `AgentRuntime`.
pub struct PodraWorkstation {
    fleet: Arc<dyn FleetControl>,
    frame_source: Arc<dyn FrameSource>,
    agent_runtime: Arc<dyn AgentRuntime>,
    rt: tokio::runtime::Handle,
    demo_mode: bool,
    pub(super) store: AppStore,
    socket_label: SharedString,
    custom_socket: Option<PathBuf>,
    streams: HashMap<DeviceId, StreamSlot>,
    input_txs: HashMap<DeviceId, tokio::sync::mpsc::UnboundedSender<(StreamId, InputEvent)>>,
    pub(super) device_frames: HashMap<DeviceId, DeviceFrameState>,
    stale_images: Vec<Arc<RenderImage>>,
    pub(super) screen_bounds: Rc<RefCell<HashMap<DeviceId, Bounds<Pixels>>>>,
    active_drag: Option<ActiveDrag>,
    pub(super) device_focus: FocusHandle,
    pub(super) sdk_state: SdkSetupState,
    dark_mode_state: HashMap<DeviceId, bool>,
    pub(super) gps_popover_device: Option<DeviceId>,
    pub(super) logcat: LogcatDrawerState,
    pub(super) add_agent_open: bool,
    pub(super) add_agent_tab: AddAgentTab,
    pub(super) selected_runtime: AgentRuntimeKind,
    pub(super) selected_workspace: Option<PathBuf>,
    pub(super) agent_runtimes: Vec<AgentRuntimeAvailability>,
    pub(super) mcp_clients: Vec<McpClientStatus>,
    pub(super) prompt_input: Entity<PromptInput>,
    next_session_num: usize,
    next_stream_token: u64,
}

/// Injected runtime seams and initial state for [`PodraWorkstation`].
pub struct WorkstationDeps {
    pub fleet: Arc<dyn FleetControl>,
    pub frame_source: Arc<dyn FrameSource>,
    pub agent_runtime: Arc<dyn AgentRuntime>,
    pub rt: tokio::runtime::Handle,
    pub demo_mode: bool,
    pub initial_store: AppStore,
    pub socket_label: SharedString,
    pub custom_socket: Option<PathBuf>,
}

impl PodraWorkstation {
    pub fn new(deps: WorkstationDeps, cx: &mut Context<Self>) -> Self {
        let prompt_input =
            cx.new(|cx| PromptInput::new("Ask agent to test or drive a device…", cx));
        cx.subscribe(
            &prompt_input,
            |view: &mut Self, _, ev: &PromptSubmitted, cx| {
                view.on_send_agent_prompt(ev.text.clone(), cx);
            },
        )
        .detach();

        Self {
            fleet: deps.fleet,
            frame_source: deps.frame_source,
            agent_runtime: deps.agent_runtime,
            rt: deps.rt,
            demo_mode: deps.demo_mode,
            store: deps.initial_store,
            socket_label: deps.socket_label,
            custom_socket: deps.custom_socket,
            streams: HashMap::new(),
            input_txs: HashMap::new(),
            device_frames: HashMap::new(),
            stale_images: Vec::new(),
            screen_bounds: Rc::new(RefCell::new(HashMap::new())),
            active_drag: None,
            device_focus: cx.focus_handle(),
            sdk_state: SdkSetupState::Ready,
            dark_mode_state: HashMap::new(),
            gps_popover_device: None,
            logcat: LogcatDrawerState::default(),
            add_agent_open: false,
            add_agent_tab: AddAgentTab::NewSession,
            selected_runtime: AgentRuntimeKind::GeminiCli,
            selected_workspace: None,
            agent_runtimes: Vec::new(),
            mcp_clients: Vec::new(),
            prompt_input,
            next_session_num: 1,
            next_stream_token: 1,
        }
    }

    fn refresh_mcp_clients_async(&mut self, cx: &mut Context<Self>) {
        let home_dir = dirs::home_dir();
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            if let Ok((clients, runtimes)) = rt
                .spawn_blocking(move || {
                    let clients = home_dir
                        .as_deref()
                        .map(detect_mcp_clients)
                        .unwrap_or_default();
                    let runtimes = detect_installed_runtimes();
                    (clients, runtimes)
                })
                .await
            {
                let _ = this.update(cx, |view, cx| {
                    view.mcp_clients = clients;
                    view.agent_runtimes = runtimes;
                    cx.notify();
                });
            }
        })
        .detach();
    }

    /// Reconciles active [`FrameSource`] streams with visible `wall_devices()` asynchronously so
    /// the GPUI main thread never blocks on I/O: skips Idle USB pills, prevents overlapping
    /// attachments via a `Pending` slot, detaches removed/ineligible devices, and updates quality
    /// tiers on Human Takeover focus changes.
    fn sync_streams(&mut self, cx: &mut Context<Self>) {
        let wall_devices: Vec<podra_core::DeviceSnapshot> =
            self.store.wall_devices().into_iter().cloned().collect();
        let active_ids: std::collections::HashSet<DeviceId> =
            wall_devices.iter().map(|d| d.id.clone()).collect();

        // Detach streams for removed or no-longer-visible devices (e.g., Idle USB pills).
        let stale_ids: Vec<DeviceId> = self
            .streams
            .keys()
            .filter(|id| !active_ids.contains(*id))
            .cloned()
            .collect();
        for dev_id in stale_ids {
            if let Some(StreamSlot::Active {
                stream_id,
                watcher_abort,
                ..
            }) = self.streams.remove(&dev_id)
            {
                watcher_abort.abort();
                let frame_source = Arc::clone(&self.frame_source);
                self.rt.spawn(async move {
                    let _ = frame_source.detach(&stream_id).await;
                });
            }
            self.input_txs.remove(&dev_id);
            if let Some(old) = self.device_frames.remove(&dev_id) {
                self.stale_images.push(old.image);
            }
            self.screen_bounds.borrow_mut().remove(&dev_id);
            self.dark_mode_state.remove(&dev_id);
            if self.gps_popover_device.as_ref() == Some(&dev_id) {
                self.gps_popover_device = None;
            }
            self.logcat.remove_device(&dev_id);
        }

        // Attach streams for newly visible wall devices and update quality tiers on takeover.
        for dev in &wall_devices {
            let desired_quality = if matches!(dev.state, DeviceState::HumanTakeover { .. }) {
                QualityTier::Focus1080p60
            } else {
                QualityTier::Grid540p15
            };

            match self.streams.get_mut(&dev.id) {
                Some(StreamSlot::Pending {
                    desired_quality: pending_q,
                    ..
                }) => {
                    *pending_q = desired_quality;
                    continue;
                }
                Some(StreamSlot::Active {
                    stream_id,
                    quality: current_quality,
                    ..
                }) => {
                    if *current_quality != desired_quality {
                        *current_quality = desired_quality;
                        let sid = stream_id.clone();
                        let frame_source = Arc::clone(&self.frame_source);
                        self.rt.spawn(async move {
                            let _ = frame_source.set_quality(&sid, desired_quality).await;
                        });
                    }
                    continue;
                }
                None => {}
            }

            // Reserve slot with a unique generation token so remove + re-add before attach
            // resolves can never let a stale attach commit into the new slot.
            let pending_token = self.next_stream_token;
            self.next_stream_token = self.next_stream_token.wrapping_add(1);
            self.streams.insert(
                dev.id.clone(),
                StreamSlot::Pending {
                    token: pending_token,
                    desired_quality,
                },
            );

            let target = StreamTarget::from_snapshot(dev);
            let dev_id = dev.id.clone();
            let frame_source = Arc::clone(&self.frame_source);
            let rt = self.rt.clone();
            cx.spawn(async move |this, cx| {
                let frame_source_for_attach = Arc::clone(&frame_source);
                let res = rt
                    .spawn(async move {
                        frame_source_for_attach
                            .attach(target, desired_quality)
                            .await
                    })
                    .await;
                let Ok(Ok(handle)) = res else {
                    let _ = this.update(cx, |view, _| {
                        if matches!(
                            view.streams.get(&dev_id),
                            Some(StreamSlot::Pending { token, .. }) if *token == pending_token
                        ) {
                            view.streams.remove(&dev_id);
                        }
                    });
                    return;
                };

                let stream_id = handle.stream_id.clone();
                let mut watch_rx = handle.frames;
                // Single-slot latest-frame watch mailbox preserves backpressure even when the
                // GPUI window is minimized or occluded.
                let (frame_tx, mut frame_rx) =
                    tokio::sync::watch::channel::<Option<DeviceFrameState>>(None);

                // Single Tokio bridge task owns `watch_rx` so aborting it on Drop or detach
                // immediately releases the receiver even while blocked on `changed().await`.
                let bridge_rt = rt.clone();
                let bridge_handle = rt.spawn(async move {
                    let mut next_frame = watch_rx.borrow().clone();
                    loop {
                        if let Some(frame) = next_frame.take() {
                            let width = frame.width;
                            let height = frame.height;
                            let native_width = frame.native_width;
                            let native_height = frame.native_height;
                            let converted = bridge_rt
                                .spawn_blocking(move || rgba_frame_to_render_image(frame))
                                .await
                                .ok()
                                .flatten();
                            if let Some(image) = converted
                                && frame_tx
                                    .send(Some(DeviceFrameState {
                                        image,
                                        width,
                                        height,
                                        native_width,
                                        native_height,
                                    }))
                                    .is_err()
                            {
                                break;
                            }
                        }
                        if watch_rx.changed().await.is_err() {
                            break;
                        }
                        next_frame = watch_rx.borrow().clone();
                    }
                });
                let watcher_abort = bridge_handle.abort_handle();

                // Commit only if this device still holds the matching `Pending` token.
                let mut post_attach_quality = None;
                let committed = this.update(cx, |view, _| match view.streams.get(&dev_id) {
                    Some(StreamSlot::Pending {
                        token,
                        desired_quality: latest_q,
                    }) if *token == pending_token => {
                        if *latest_q != desired_quality {
                            post_attach_quality = Some(*latest_q);
                        }
                        view.streams.insert(
                            dev_id.clone(),
                            StreamSlot::Active {
                                stream_id: stream_id.clone(),
                                quality: *latest_q,
                                watcher_abort: watcher_abort.clone(),
                            },
                        );
                        true
                    }
                    _ => false,
                });
                if !matches!(committed, Ok(true)) {
                    watcher_abort.abort();
                    let _ = rt
                        .spawn(async move { frame_source.detach(&stream_id).await })
                        .await;
                    return;
                }
                if let Some(latest_q) = post_attach_quality {
                    let sid = stream_id.clone();
                    let fs = Arc::clone(&frame_source);
                    rt.spawn(async move {
                        let _ = fs.set_quality(&sid, latest_q).await;
                    });
                }

                // Pump latest converted RenderImage onto the GPUI thread, verifying ownership.
                let mut pending_frame = frame_rx.borrow_and_update().clone();
                loop {
                    if let Some(frame_state) = pending_frame.take() {
                        let updated = this.update(cx, |view, cx| {
                            let still_owner = matches!(
                                view.streams.get(&dev_id),
                                Some(StreamSlot::Active {
                                    stream_id: active_sid,
                                    ..
                                }) if active_sid == &stream_id
                            );
                            if !still_owner {
                                view.stale_images.push(frame_state.image);
                                return false;
                            }
                            if let Some(prev) =
                                view.device_frames.insert(dev_id.clone(), frame_state)
                            {
                                view.stale_images.push(prev.image);
                            }
                            cx.notify();
                            true
                        });
                        if !matches!(updated, Ok(true)) {
                            watcher_abort.abort();
                            let _ = rt
                                .spawn(async move { frame_source.detach(&stream_id).await })
                                .await;
                            break;
                        }
                    }

                    let next = rt
                        .spawn(async move {
                            let changed = frame_rx.changed().await;
                            let latest = if changed.is_ok() {
                                frame_rx.borrow_and_update().clone()
                            } else {
                                None
                            };
                            (frame_rx, changed.is_ok(), latest)
                        })
                        .await;
                    let Ok((returned_rx, true, latest)) = next else {
                        break;
                    };
                    frame_rx = returned_rx;
                    pending_frame = latest;
                }
            })
            .detach();
        }
    }

    fn refresh_sdk_status_async(&mut self, cx: &mut Context<Self>) {
        if self.demo_mode {
            self.sdk_state = SdkSetupState::Ready;
            return;
        }
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let result = rt
                .spawn_blocking(|| {
                    let report = SdkBootstrap::with_reqwest().doctor();
                    let spec = SdkSpec::default();
                    let binaries_ok =
                        report.adb_binary.is_some() && report.emulator_binary.is_some();
                    let avd_and_image_ok = has_podra_avd_and_system_image(
                        report.effective_sdk_root.as_deref(),
                        &spec,
                    );
                    (report, spec, binaries_ok, avd_and_image_ok)
                })
                .await;
            if let Ok((report, spec, binaries_ok, avd_and_image_ok)) = result {
                let next_state = if binaries_ok && avd_and_image_ok {
                    SdkSetupState::Ready
                } else {
                    let summary = if !binaries_ok {
                        if report.issues.is_empty() {
                            "No Android SDK (adb + emulator) detected on this machine.".to_owned()
                        } else {
                            report.issues.join(" · ")
                        }
                    } else {
                        format!(
                            "Android SDK binaries found, but Podra AVD `{}` or API {} system image is not installed yet.",
                            spec.avd_name, spec.api_level
                        )
                    };
                    SdkSetupState::Missing { summary }
                };
                let _ = this.update(cx, |view, cx| {
                    if !matches!(view.sdk_state, SdkSetupState::Installing { .. }) {
                        view.sdk_state = next_state;
                        cx.notify();
                    }
                });
            }
        })
        .detach();
    }

    pub(super) fn on_setup_android_sdk(&mut self, cx: &mut Context<Self>) {
        if matches!(self.sdk_state, SdkSetupState::Installing { .. }) {
            return;
        }
        self.sdk_state = SdkSetupState::Installing {
            stage: "Checking existing Android SDK…".to_owned(),
        };
        cx.notify();

        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<BootstrapProgress>(32);
            let mut bootstrap_handle = rt.spawn(async move {
                SdkBootstrap::with_reqwest()
                    .ensure_ready(SdkSpec::default(), EulaConsent::AcceptCurrent, tx)
                    .await
            });

            loop {
                let next = rt
                    .spawn(async move {
                        let ev = rx.recv().await;
                        (rx, ev)
                    })
                    .await;
                let Ok((returned_rx, Some(progress))) = next else {
                    break;
                };
                rx = returned_rx;
                let stage = format_bootstrap_progress(&progress);
                let ok = this.update(cx, |view, cx| {
                    view.sdk_state = SdkSetupState::Installing { stage };
                    cx.notify();
                });
                if ok.is_err() {
                    bootstrap_handle.abort();
                    return;
                }
            }

            let res = (&mut bootstrap_handle).await;
            let _ = this.update(cx, |view, cx| {
                match res {
                    Ok(Ok(ready)) => {
                        view.sdk_state = SdkSetupState::Ready;
                        view.store.status_banner = Some(format!(
                            "Android SDK ready ({}, AVD `{}`)",
                            ready.sdk_root.display(),
                            ready.avd_name
                        ));
                    }
                    Ok(Err(err)) => {
                        view.sdk_state = SdkSetupState::Failed {
                            message: err.to_string(),
                        };
                    }
                    Err(err) => {
                        view.sdk_state = SdkSetupState::Failed {
                            message: format!("SDK bootstrap task interrupted: {err}"),
                        };
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    pub fn start_event_loop(&mut self, cx: &mut Context<Self>) {
        self.sync_streams(cx);
        self.refresh_mcp_clients_async(cx);
        self.refresh_sdk_status_async(cx);

        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let fleet_for_sub = Arc::clone(&fleet);
            let sub = rt
                .spawn(async move { fleet_for_sub.subscribe().await })
                .await;
            let Ok(Ok(mut rx)) = sub else {
                return;
            };
            loop {
                let next_event = rt
                    .spawn(async move {
                        let ev = rx.recv().await;
                        (rx, ev)
                    })
                    .await;
                let Ok((returned_rx, ev)) = next_event else {
                    break;
                };
                rx = returned_rx;
                match ev {
                    Ok(fleet_event) => {
                        let updated = this.update(cx, |view, cx| {
                            view.store.apply_event(fleet_event);
                            view.sync_streams(cx);
                            cx.notify();
                        });
                        if updated.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let fleet_for_resync = Arc::clone(&fleet);
                        if let Ok(Ok(devices)) = rt
                            .spawn(async move { fleet_for_resync.list_devices().await })
                            .await
                        {
                            let updated = this.update(cx, |view, cx| {
                                view.store.sync_devices(devices);
                                view.sync_streams(cx);
                                cx.notify();
                            });
                            if updated.is_err() {
                                break;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        let _ = this.update(cx, |view, cx| {
                            view.store.daemon_connected = false;
                            view.store.status_banner = Some(
                                "Disconnected from daemon — restart `podra daemon` to reconnect"
                                    .to_owned(),
                            );
                            cx.notify();
                        });
                        break;
                    }
                }
            }
        })
        .detach();
    }

    fn run_fleet_action<F, Fut>(
        &mut self,
        cx: &mut Context<Self>,
        success_banner: Option<String>,
        action: F,
    ) where
        F: FnOnce(Arc<dyn FleetControl>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(), podra_core::PodraError>> + Send + 'static,
    {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    action(Arc::clone(&fleet)).await?;
                    fleet.list_devices().await
                })
                .await;
            match res {
                Ok(Ok(devices)) => {
                    let _ = this.update(cx, |view, cx| {
                        view.store.sync_devices(devices);
                        view.sync_streams(cx);
                        view.store.status_banner = success_banner;
                        cx.notify();
                    });
                }
                Ok(Err(err)) => {
                    let _ = this.update(cx, |view, cx| {
                        view.store.status_banner = Some(err.to_string());
                        cx.notify();
                    });
                }
                Err(_) => {}
            }
        })
        .detach();
    }

    pub(super) fn on_add_device(&mut self, cx: &mut Context<Self>) {
        self.run_fleet_action(cx, None, move |fleet| async move {
            fleet.spawn_idle_device(DeviceSpec::default()).await?;
            Ok(())
        });
    }

    pub(super) fn on_stop_idle_device(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        self.run_fleet_action(cx, None, move |fleet| async move {
            fleet.stop_idle_device(&device_id).await
        });
    }

    pub(super) fn on_toggle_add_agent(&mut self, cx: &mut Context<Self>) {
        self.add_agent_open = !self.add_agent_open;
        if self.add_agent_open {
            self.refresh_mcp_clients_async(cx);
        }
        cx.notify();
    }

    pub(super) fn on_pick_workspace_folder(&mut self, cx: &mut Context<Self>) {
        let rx = cx.prompt_for_paths(PathPromptOptions {
            files: false,
            directories: true,
            multiple: false,
            prompt: Some("Select project folder for agent".into()),
        });
        cx.spawn(async move |this, cx| {
            if let Ok(Ok(Some(paths))) = rx.await
                && let Some(dir) = paths.into_iter().next()
            {
                let _ = this.update(cx, |view, cx| {
                    view.selected_workspace = Some(dir);
                    cx.notify();
                });
            }
        })
        .detach();
    }

    pub(super) fn sync_prompt_input_disabled(&mut self, cx: &mut Context<Self>) {
        let busy = self.store.active_session_is_streaming();
        self.prompt_input.update(cx, |input, cx| {
            input.set_disabled(busy, cx);
        });
    }

    pub(super) fn on_select_agent_session(&mut self, sid: AgentSessionId, cx: &mut Context<Self>) {
        self.store.active_session = Some(sid);
        self.sync_prompt_input_disabled(cx);
        cx.notify();
    }

    pub(super) fn on_start_agent_session(&mut self, cx: &mut Context<Self>) {
        let runtime = self.selected_runtime;
        let next_num = self.next_session_num;
        self.next_session_num = self.next_session_num.saturating_add(1);
        let label = format!("session-{next_num}");
        let spec = AgentSessionSpec {
            runtime,
            label: label.clone(),
            workspace_dir: self.selected_workspace.clone(),
            podra_bin: resolve_podra_cli_binary(),
            custom_socket: self.custom_socket.clone(),
        };
        let agent_runtime = Arc::clone(&self.agent_runtime);
        let rt = self.rt.clone();

        cx.spawn(async move |this, cx| {
            let spec_for_label = spec.clone();
            let runtime_for_start = Arc::clone(&agent_runtime);
            let res = rt
                .spawn(async move { runtime_for_start.start_session(spec).await })
                .await;
            match res {
                Ok(Ok(handle)) => {
                    let sid = handle.session_id.clone();
                    let correlation_key = handle.correlation_key;
                    let runtime_kind = handle.runtime;
                    let label = handle.label;
                    let ws_label = spec_for_label.display_workspace(&handle.workspace_dir);
                    let mut events = handle.events;
                    let updated = this.update(cx, |view, cx| {
                        view.store.register_in_app_session(
                            sid.clone(),
                            correlation_key,
                            runtime_kind,
                            label,
                            ws_label,
                        );
                        view.add_agent_open = false;
                        view.store.status_banner = None;
                        view.sync_prompt_input_disabled(cx);
                        cx.notify();
                    });
                    if updated.is_err() {
                        let _ = rt
                            .spawn(async move { agent_runtime.stop_session(&sid).await })
                            .await;
                        return;
                    }

                    // Pump AgentSessionEvent stream into AppStore off the GPUI thread.
                    loop {
                        let next = rt
                            .spawn(async move {
                                let ev = events.recv().await;
                                (events, ev)
                            })
                            .await;
                        let Ok((returned, Some(ev))) = next else {
                            break;
                        };
                        events = returned;
                        let sid_for_ev = sid.clone();
                        let ok = this.update(cx, |view, cx| {
                            view.store.apply_agent_event(&sid_for_ev, ev);
                            view.sync_prompt_input_disabled(cx);
                            cx.notify();
                        });
                        if ok.is_err() {
                            let _ = rt
                                .spawn(async move { agent_runtime.stop_session(&sid).await })
                                .await;
                            break;
                        }
                    }
                }
                Ok(Err(err)) => {
                    let _ = this.update(cx, |view, cx| {
                        view.store.status_banner = Some(err.to_string());
                        cx.notify();
                    });
                }
                Err(_) => {}
            }
        })
        .detach();
    }

    pub(super) fn on_send_agent_prompt(&mut self, prompt: String, cx: &mut Context<Self>) {
        let Some(sid) = self.store.active_session.clone() else {
            return;
        };
        if self.store.active_session_is_streaming() {
            return;
        }
        self.store.push_user_prompt(&sid, prompt.clone());
        self.sync_prompt_input_disabled(cx);
        cx.notify();

        let agent_runtime = Arc::clone(&self.agent_runtime);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let sid_for_err = sid.clone();
            let res = rt
                .spawn(async move { agent_runtime.send_prompt(&sid, prompt).await })
                .await;
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    let preserve_streaming = matches!(err, podra_core::PodraError::Protocol { .. });
                    let _ = this.update(cx, |view, cx| {
                        view.store.push_send_error(
                            &sid_for_err,
                            err.to_string(),
                            preserve_streaming,
                        );
                        view.sync_prompt_input_disabled(cx);
                        cx.notify();
                    });
                }
                Err(join_err) => {
                    let _ = this.update(cx, |view, cx| {
                        view.store.push_send_error(
                            &sid_for_err,
                            format!("prompt dispatch aborted: {join_err}"),
                            false,
                        );
                        view.sync_prompt_input_disabled(cx);
                        cx.notify();
                    });
                }
            }
        })
        .detach();
    }

    pub(super) fn on_stop_agent_session(&mut self, sid: AgentSessionId, cx: &mut Context<Self>) {
        self.store.remove_in_app_session(&sid);
        self.sync_prompt_input_disabled(cx);
        cx.notify();

        let agent_runtime = Arc::clone(&self.agent_runtime);
        self.rt.spawn(async move {
            let _ = agent_runtime.stop_session(&sid).await;
        });
    }

    pub(super) fn on_enable_mcp_client(&mut self, kind: McpClientKind, cx: &mut Context<Self>) {
        let Some(home_dir) = dirs::home_dir() else {
            self.store.status_banner = Some(
                "Cannot enable MCP: unable to determine user home directory (`HOME` unset)"
                    .to_owned(),
            );
            cx.notify();
            return;
        };
        let rt = self.rt.clone();
        let podra_bin = resolve_podra_cli_binary();
        let custom_socket = self.custom_socket.clone();
        cx.spawn(async move |this, cx| {
            let home_for_detect = home_dir.clone();
            let res = rt
                .spawn_blocking(move || {
                    let path =
                        enable_podra_mcp(kind, &home_dir, &podra_bin, custom_socket.as_deref())?;
                    let updated_clients = detect_mcp_clients(&home_for_detect);
                    Ok::<_, podra_core::PodraError>((path, updated_clients))
                })
                .await;
            match res {
                Ok(Ok((path, updated_clients))) => {
                    let _ = this.update(cx, |view, cx| {
                        view.mcp_clients = updated_clients;
                        view.store.status_banner = Some(format!(
                            "Enabled Podra MCP for {} ({})",
                            kind.display_name(),
                            path.display()
                        ));
                        cx.notify();
                    });
                }
                Ok(Err(err)) => {
                    let _ = this.update(cx, |view, cx| {
                        view.store.status_banner = Some(err.to_string());
                        cx.notify();
                    });
                }
                Err(_) => {}
            }
        })
        .detach();
    }

    pub(super) fn on_take_over(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        self.run_fleet_action(cx, None, move |fleet| async move {
            fleet.pause_for_human(&device_id).await?;
            Ok(())
        });
    }

    pub(super) fn on_hand_back(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        self.run_fleet_action(cx, None, move |fleet| async move {
            fleet.resume_agent(&device_id).await?;
            Ok(())
        });
    }

    pub(super) fn on_save_snapshot(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let snap_name = format!("human_checkpoint_{}", self.store.last_event_seq + 1);
        let banner = Some(format!("Saved snapshot `{snap_name}`"));
        self.run_fleet_action(cx, banner, move |fleet| async move {
            fleet
                .snapshot(
                    Target::Human(device_id),
                    SnapshotOp::Save { name: snap_name },
                )
                .await?;
            Ok(())
        });
    }

    pub(super) fn on_toggle_dark_mode(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let next_dark = !self
            .dark_mode_state
            .get(&device_id)
            .copied()
            .unwrap_or(false);
        self.dark_mode_state.insert(device_id.clone(), next_dark);
        let banner = Some(if next_dark {
            "Dark mode enabled".to_owned()
        } else {
            "Light mode enabled".to_owned()
        });
        self.run_fleet_action(cx, banner, move |fleet| async move {
            fleet
                .exec(
                    Target::Human(device_id),
                    DeviceOp::SetEnv {
                        dark_mode: Some(next_dark),
                        font_scale: None,
                        locale: None,
                        gps: None,
                        network: None,
                        permissions: Vec::new(),
                    },
                )
                .await?;
            Ok(())
        });
    }

    pub(super) fn on_toggle_gps_popover(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        if self.gps_popover_device.as_ref() == Some(&device_id) {
            self.gps_popover_device = None;
        } else {
            self.gps_popover_device = Some(device_id);
            self.logcat.open_device = None;
        }
        cx.notify();
    }

    pub(super) fn on_set_gps_preset(
        &mut self,
        device_id: DeviceId,
        label: &'static str,
        lat: f64,
        lon: f64,
        cx: &mut Context<Self>,
    ) {
        self.gps_popover_device = None;
        let banner = Some(format!("GPS set to {label} ({lat:.4}, {lon:.4})"));
        self.run_fleet_action(cx, banner, move |fleet| async move {
            fleet
                .exec(
                    Target::Human(device_id),
                    DeviceOp::SetEnv {
                        dark_mode: None,
                        font_scale: None,
                        locale: None,
                        gps: Some((lat, lon)),
                        network: None,
                        permissions: Vec::new(),
                    },
                )
                .await?;
            Ok(())
        });
    }

    pub(super) fn on_toggle_logcat_drawer(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        if self.logcat.open_device.as_ref() == Some(&device_id) {
            self.logcat.open_device = None;
            cx.notify();
        } else {
            self.logcat.open_device = Some(device_id.clone());
            self.gps_popover_device = None;
            self.on_refresh_logcat(device_id, cx);
        }
    }

    pub(super) fn on_refresh_logcat(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let generation = self.logcat.bump_generation(&device_id);
        self.logcat
            .per_device
            .entry(device_id.clone())
            .or_default()
            .loading = true;
        cx.notify();

        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        let dev_id = device_id.clone();
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    fleet
                        .exec(
                            Target::Human(dev_id),
                            DeviceOp::LogsErrors {
                                since_ms: None,
                                package: None,
                            },
                        )
                        .await
                })
                .await;
            let _ = this.update(cx, |view, cx| {
                if !view.logcat.is_current_generation(&device_id, generation) {
                    return;
                }
                let state = view.logcat.per_device.entry(device_id).or_default();
                state.loading = false;
                match res {
                    Ok(Ok(DeviceOpResult::Logs { entries })) => {
                        state.entries = entries;
                    }
                    Ok(Ok(_)) => {
                        state.entries.clear();
                    }
                    Ok(Err(err)) => {
                        view.store.status_banner = Some(err.to_string());
                    }
                    Err(join_err) => {
                        view.store.status_banner = Some(format!("logcat task failed: {join_err}"));
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }

    pub(super) fn on_clear_logcat(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        self.logcat.bump_generation(&device_id);
        let state = self.logcat.per_device.entry(device_id).or_default();
        state.loading = false;
        state.entries.clear();
        cx.notify();
    }

    pub(super) fn on_bind_usb(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let agent_num = self.store.agents.len() + 1;
        self.run_fleet_action(cx, None, move |fleet| async move {
            let agent = AgentIdentity::new(format!("Agent {agent_num}")).with_worktree("usb-debug");
            fleet.bind_agent(agent, &device_id).await?;
            Ok(())
        });
    }

    fn can_direct_input(&self, device_id: &DeviceId) -> bool {
        self.store
            .devices
            .iter()
            .find(|d| &d.id == device_id)
            .is_some_and(|d| {
                matches!(
                    d.state,
                    DeviceState::Idle | DeviceState::HumanTakeover { .. }
                )
            })
    }

    fn device_screen_dimensions(&self, device_id: &DeviceId) -> (u32, u32) {
        self.device_frames
            .get(device_id)
            .map_or((1080, 2400), |f| (f.native_width, f.native_height))
    }

    fn map_pointer_to_device(
        &self,
        device_id: &DeviceId,
        pos: Point<Pixels>,
        clamp_outside: bool,
    ) -> Option<(f32, f32)> {
        let bounds = self.screen_bounds.borrow().get(device_id).copied()?;
        let frame = self.device_frames.get(device_id)?;
        map_contained_screen_point(
            f32::from(pos.x),
            f32::from(pos.y),
            ScreenRect {
                x: f32::from(bounds.origin.x),
                y: f32::from(bounds.origin.y),
                width: f32::from(bounds.size.width),
                height: f32::from(bounds.size.height),
            },
            (frame.width, frame.height),
            clamp_outside,
        )
    }

    pub(super) fn on_device_mouse_down(
        &mut self,
        device_id: DeviceId,
        pos: Point<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.store.selected_device = Some(device_id.clone());
        self.device_focus.focus(window, cx);
        if self.can_direct_input(&device_id)
            && let Some((x_norm, y_norm)) = self.map_pointer_to_device(&device_id, pos, false)
        {
            self.active_drag = Some(ActiveDrag {
                device_id,
                x_norm,
                y_norm,
                started_at: Instant::now(),
            });
        } else {
            self.active_drag = None;
        }
        cx.notify();
    }

    pub(super) fn on_device_mouse_up(
        &mut self,
        device_id: DeviceId,
        pos: Point<Pixels>,
        _cx: &mut Context<Self>,
    ) {
        let Some(drag) = self.active_drag.take() else {
            return;
        };
        if drag.device_id != device_id || !self.can_direct_input(&device_id) {
            return;
        }
        let Some((x2_norm, y2_norm)) = self.map_pointer_to_device(&device_id, pos, true) else {
            return;
        };
        let (screen_width, screen_height) = self.device_screen_dimensions(&device_id);
        let dist = (x2_norm - drag.x_norm).hypot(y2_norm - drag.y_norm);
        let event = if dist < 0.025 {
            InputEvent::Tap {
                x_norm: x2_norm,
                y_norm: y2_norm,
                screen_width,
                screen_height,
            }
        } else {
            let elapsed_ms = u32::try_from(drag.started_at.elapsed().as_millis()).unwrap_or(300);
            InputEvent::Swipe {
                x1_norm: drag.x_norm,
                y1_norm: drag.y_norm,
                x2_norm,
                y2_norm,
                duration_ms: elapsed_ms.clamp(100, 800),
                screen_width,
                screen_height,
            }
        };
        self.dispatch_device_input(&device_id, event);
    }

    pub(super) fn on_device_key_down(
        &mut self,
        event: &KeyDownEvent,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) {
        let Some(device_id) = self.store.selected_device.clone() else {
            return;
        };
        if !self.can_direct_input(&device_id) {
            return;
        }
        let ks = &event.keystroke;
        if ks.modifiers.control || ks.modifiers.platform {
            return;
        }
        let input = match ks.key.as_str() {
            "enter" => Some(InputEvent::KeyPress {
                android_keycode: 66,
            }),
            "backspace" => Some(InputEvent::KeyPress {
                android_keycode: 67,
            }),
            "escape" => Some(InputEvent::KeyPress { android_keycode: 4 }),
            "tab" => Some(InputEvent::KeyPress {
                android_keycode: 61,
            }),
            "up" => Some(InputEvent::KeyPress {
                android_keycode: 19,
            }),
            "down" => Some(InputEvent::KeyPress {
                android_keycode: 20,
            }),
            "left" => Some(InputEvent::KeyPress {
                android_keycode: 21,
            }),
            "right" => Some(InputEvent::KeyPress {
                android_keycode: 22,
            }),
            _ => ks
                .key_char
                .as_ref()
                .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
                .map(|s| InputEvent::Text { text: s.clone() }),
        };
        if let Some(ev) = input {
            self.dispatch_device_input(&device_id, ev);
        }
    }

    fn dispatch_device_input(&mut self, device_id: &DeviceId, event: InputEvent) {
        let Some(StreamSlot::Active { stream_id, .. }) = self.streams.get(device_id) else {
            return;
        };
        let stream_id = stream_id.clone();
        let tx = self.input_txs.entry(device_id.clone()).or_insert_with(|| {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(StreamId, InputEvent)>();
            let frame_source = Arc::clone(&self.frame_source);
            self.rt.spawn(async move {
                while let Some((sid, ev)) = rx.recv().await {
                    let _ = frame_source.send_input(&sid, ev).await;
                }
            });
            tx
        });
        let _ = tx.send((stream_id, event));
    }

    fn render_titlebar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let ram_text = self.store.ram_summary();
        let dot_color = if self.store.daemon_connected {
            color(EMERALD_DOT)
        } else {
            color(AMBER_DOT)
        };

        div()
            .h(px(40.0))
            .w_full()
            .px_4()
            .bg(color(BG_CHROME))
            .border_b_1()
            .border_color(color(BORDER_HAIRLINE))
            .flex()
            .items_center()
            .justify_between()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(div().w(px(8.0)).h(px(8.0)).rounded_full().bg(dot_color))
                    .child(
                        div()
                            .text_size(px(13.0))
                            .text_color(color(TEXT_PRIMARY))
                            .child("Podra"),
                    )
                    .child(
                        div()
                            .text_size(px(12.0))
                            .text_color(color(TEXT_SUBTLE))
                            .child(format!("· {}", self.socket_label)),
                    ),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_3()
                    .child(
                        div()
                            .text_size(px(12.0))
                            .text_color(color(TEXT_MUTED))
                            .child(ram_text),
                    )
                    .child(
                        div()
                            .px_3()
                            .py_1()
                            .rounded(px(6.0))
                            .bg(color(BTN_PRIMARY_BG))
                            .text_color(color(BTN_PRIMARY_FG))
                            .text_size(px(12.0))
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|view, _, _, cx| view.on_add_device(cx)),
                            )
                            .child("+ Add Device"),
                    ),
            )
    }
}

impl Drop for PodraWorkstation {
    fn drop(&mut self) {
        self.input_txs.clear();
        for (_, slot) in self.streams.drain() {
            if let StreamSlot::Active {
                stream_id,
                watcher_abort,
                ..
            } = slot
            {
                watcher_abort.abort();
                let frame_source = Arc::clone(&self.frame_source);
                self.rt.spawn(async move {
                    let _ = frame_source.detach(&stream_id).await;
                });
            }
        }
    }
}

fn has_podra_avd_and_system_image(sdk_root: Option<&std::path::Path>, spec: &SdkSpec) -> bool {
    let Some(root) = sdk_root else {
        return false;
    };
    let sys_img_dir = root
        .join("system-images")
        .join(format!("android-{}", spec.api_level))
        .join(&spec.tag)
        .join(&spec.abi);
    let has_sys_img = std::fs::read_dir(&sys_img_dir)
        .ok()
        .is_some_and(|mut entries| entries.next().is_some());
    if !has_sys_img {
        return false;
    }
    let avd_ini = dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".podra")
        .join("avd")
        .join(format!("{}.ini", spec.avd_name));
    avd_ini.is_file()
}

fn format_bootstrap_progress(progress: &BootstrapProgress) -> String {
    match progress {
        BootstrapProgress::CheckingExistingSdk => "Checking existing Android SDK…".to_owned(),
        BootstrapProgress::AdoptedExistingSdk { sdk_root } => {
            format!("Adopted existing Android SDK at {}", sdk_root.display())
        }
        BootstrapProgress::FetchingManifest { name, .. } => {
            format!("Fetching {name} manifest…")
        }
        BootstrapProgress::DownloadingComponent {
            component,
            downloaded_bytes,
            total_bytes,
        } => {
            let mb = *downloaded_bytes as f64 / (1024.0 * 1024.0);
            if let Some(total) = total_bytes
                && *total > 0
            {
                let pct = ((*downloaded_bytes as f64 / *total as f64) * 100.0).min(100.0);
                format!("Downloading {component}… {pct:.0}% ({mb:.1} MB)")
            } else {
                format!("Downloading {component}… {mb:.1} MB")
            }
        }
        BootstrapProgress::VerifyingChecksum {
            component,
            algorithm,
        } => format!("Verifying {component} ({algorithm})…"),
        BootstrapProgress::ExtractingComponent { component } => {
            format!("Extracting {component}…")
        }
        BootstrapProgress::SynthesizingAvd { avd_name, .. } => {
            format!("Synthesizing AVD `{avd_name}`…")
        }
        BootstrapProgress::Ready { avd_name, .. } => format!("Ready (AVD `{avd_name}`)"),
    }
}

impl Render for PodraWorkstation {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        // Explicitly drop replaced GPU frame textures from the atlas to prevent VRAM leaks.
        for old_image in self.stale_images.drain(..) {
            let _ = window.drop_image(old_image);
        }

        div()
            .flex()
            .flex_col()
            .size_full()
            .bg(color(BG_CANVAS))
            .text_color(color(TEXT_PRIMARY))
            .child(self.render_titlebar(cx))
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .overflow_hidden()
                    .w_full()
                    .flex()
                    .flex_row()
                    .child(self.render_device_wall(cx))
                    .child(self.render_agent_rail(cx)),
            )
    }
}
