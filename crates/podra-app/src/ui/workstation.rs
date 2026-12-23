use std::sync::Arc;

use gpui::{
    AnyElement, Context, IntoElement, MouseButton, SharedString, Window, div, prelude::*, px,
};
use podra_core::{
    AcquireRequest, AgentIdentity, DeviceId, DeviceOp, DeviceSnapshot, DeviceState, FleetControl,
    SnapshotOp, Target,
};

use crate::store::{ActionEntryState, AgentRow, AgentStatus, AppStore};
use crate::ui::theme::{
    AMBER_DOT, AMBER_RING, AMBER_TEXT, AMBER_TINT, BG_CANVAS, BG_CHROME, BG_HOVER, BG_PILL,
    BG_SCREEN_RECESS, BORDER_BEZEL, BORDER_HAIRLINE, BTN_PRIMARY_BG, BTN_PRIMARY_FG, EMERALD_DOT,
    ERROR_TEXT, TEXT_MUTED, TEXT_PRIMARY, TEXT_SUBTLE, color,
};
use crate::video::{FrameSource, InputEvent, QualityTier, StreamId, StreamTarget};

/// Main native macOS GPUI Workstation view implementing `.stitch/DESIGN.md`.
///
/// Thin reactive presentation shell: subscribes to `FleetControl` events via [`AppStore`]
/// and delegates every user click (`+ Clone`, `Take Over`, `Save Snapshot`, `Hand Back`,
/// quick device pills, screen touch) to `FleetControl` / `FrameSource`.
pub struct PodraWorkstation {
    fleet: Arc<dyn FleetControl>,
    frame_source: Arc<dyn FrameSource>,
    rt: tokio::runtime::Handle,
    store: AppStore,
    socket_label: SharedString,
    streams: std::collections::HashMap<DeviceId, StreamId>,
}

impl PodraWorkstation {
    pub fn new(
        fleet: Arc<dyn FleetControl>,
        frame_source: Arc<dyn FrameSource>,
        rt: tokio::runtime::Handle,
        initial_store: AppStore,
        socket_label: impl Into<SharedString>,
    ) -> Self {
        Self {
            fleet,
            frame_source,
            rt,
            store: initial_store,
            socket_label: socket_label.into(),
            streams: std::collections::HashMap::new(),
        }
    }

    pub fn start_event_loop(&mut self, cx: &mut Context<Self>) {
        // Attach FrameSource streams for initial devices so screen clicks forward input immediately.
        for dev in &self.store.devices {
            if !self.streams.contains_key(&dev.id) {
                let target = StreamTarget {
                    device_id: dev.id.clone(),
                    serial: dev.serial.clone(),
                };
                let frame_source = Arc::clone(&self.frame_source);
                if let Ok(handle) = self
                    .rt
                    .block_on(frame_source.attach(target, QualityTier::Grid540p15))
                {
                    self.streams.insert(dev.id.clone(), handle.stream_id);
                }
            }
        }

        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let sub = rt.spawn(async move { fleet.subscribe().await }).await;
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
                            cx.notify();
                        });
                        if updated.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        })
        .detach();
    }

    fn on_clone_snapshot(&mut self, cx: &mut Context<Self>) {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        let next_idx = self.store.devices.len() + 1;
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    let agent = AgentIdentity::new(format!("Agent {next_idx}"))
                        .with_worktree("manual-clone");
                    fleet.acquire(AcquireRequest::ephemeral(agent)).await?;
                    fleet.list_devices().await
                })
                .await;
            if let Ok(Ok(devices)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.sync_devices(devices);
                    view.store.status_banner = None;
                    cx.notify();
                });
            } else if let Ok(Err(err)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.status_banner = Some(err.to_string());
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn on_take_over(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    fleet.pause_for_human(&device_id).await?;
                    fleet.list_devices().await
                })
                .await;
            if let Ok(Ok(devices)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.sync_devices(devices);
                    view.store.status_banner = None;
                    cx.notify();
                });
            } else if let Ok(Err(err)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.status_banner = Some(err.to_string());
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn on_hand_back(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    fleet.resume_agent(&device_id).await?;
                    fleet.list_devices().await
                })
                .await;
            if let Ok(Ok(devices)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.sync_devices(devices);
                    view.store.status_banner = None;
                    cx.notify();
                });
            } else if let Ok(Err(err)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.status_banner = Some(err.to_string());
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn on_save_snapshot(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        let snap_name = format!("human_checkpoint_{}", self.store.last_event_seq + 1);
        cx.spawn(async move |this, cx| {
            let snap_label = snap_name.clone();
            let res = rt
                .spawn(async move {
                    fleet
                        .snapshot(
                            Target::Human(device_id),
                            SnapshotOp::Save { name: snap_name },
                        )
                        .await?;
                    fleet.list_devices().await
                })
                .await;
            if let Ok(Ok(devices)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.sync_devices(devices);
                    view.store.status_banner = Some(format!("Saved snapshot `{snap_label}`"));
                    cx.notify();
                });
            } else if let Ok(Err(err)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.status_banner = Some(err.to_string());
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn on_toggle_dark_mode(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    fleet
                        .exec(
                            Target::Human(device_id),
                            DeviceOp::SetEnv {
                                dark_mode: Some(true),
                                font_scale: None,
                                locale: None,
                                gps: None,
                                network: None,
                                permissions: Vec::new(),
                            },
                        )
                        .await
                })
                .await;
            if let Ok(Err(err)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.status_banner = Some(err.to_string());
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn on_bind_usb(&mut self, device_id: DeviceId, cx: &mut Context<Self>) {
        let fleet = Arc::clone(&self.fleet);
        let rt = self.rt.clone();
        let agent_num = self.store.agents.len() + 1;
        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    let agent =
                        AgentIdentity::new(format!("Agent {agent_num}")).with_worktree("usb-debug");
                    fleet.bind_agent(agent, &device_id).await?;
                    fleet.list_devices().await
                })
                .await;
            if let Ok(Ok(devices)) = res {
                let _ = this.update(cx, |view, cx| {
                    view.store.sync_devices(devices);
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn on_screen_tap(&mut self, device_id: DeviceId, x_norm: f32, y_norm: f32) {
        if let Some(stream_id) = self.streams.get(&device_id).cloned() {
            let frame_source = Arc::clone(&self.frame_source);
            self.rt.spawn(async move {
                let _ = frame_source
                    .send_input(
                        &stream_id,
                        InputEvent::TouchDown {
                            x_norm,
                            y_norm,
                            screen_width: 1080,
                            screen_height: 2400,
                        },
                    )
                    .await;
            });
        }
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
                                cx.listener(|view, _, _, cx| view.on_clone_snapshot(cx)),
                            )
                            .child("+ Clone"),
                    ),
            )
    }

    fn render_device_wall(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let wall_devices = self.store.wall_devices();
        let idle_usb = self.store.idle_usb_devices();
        let takeover_active_id = self.store.active_takeover_device().cloned();

        let tiles: Vec<AnyElement> = wall_devices
            .into_iter()
            .map(|dev| {
                let dimmed = takeover_active_id
                    .as_ref()
                    .is_some_and(|tid| tid != &dev.id);
                self.render_device_tile(dev, dimmed, cx).into_any_element()
            })
            .collect();

        let usb_pills: Vec<AnyElement> = idle_usb
            .into_iter()
            .map(|usb| {
                let id = usb.id.clone();
                div()
                    .px_3()
                    .py_1()
                    .rounded(px(6.0))
                    .bg(color(BG_PILL))
                    .border_1()
                    .border_color(color(BORDER_HAIRLINE))
                    .text_size(px(12.0))
                    .text_color(color(TEXT_MUTED))
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(move |view, _, _, cx| view.on_bind_usb(id.clone(), cx)),
                    )
                    .child(format!("USB · {} (Free — click to assign)", usb.name))
                    .into_any_element()
            })
            .collect();

        div()
            .flex_1()
            .h_full()
            .bg(color(BG_CANVAS))
            .flex()
            .flex_col()
            .justify_between()
            .p_6()
            .child(
                div()
                    .flex_1()
                    .w_full()
                    .flex()
                    .flex_row()
                    .flex_wrap()
                    .items_center()
                    .justify_center()
                    .gap_8()
                    .children(tiles),
            )
            .child(
                div()
                    .w_full()
                    .pt_3()
                    .border_t_1()
                    .border_color(color(BORDER_HAIRLINE))
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(div().flex().items_center().gap_2().children(usb_pills))
                    .child(
                        div()
                            .px_3()
                            .py_1()
                            .rounded(px(6.0))
                            .border_1()
                            .border_color(color(BORDER_HAIRLINE))
                            .text_size(px(12.0))
                            .text_color(color(TEXT_SUBTLE))
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|view, _, _, cx| view.on_clone_snapshot(cx)),
                            )
                            .child("+ Clone Snapshot"),
                    ),
            )
    }

    fn render_device_tile(
        &self,
        dev: &DeviceSnapshot,
        dimmed: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let is_takeover = matches!(dev.state, DeviceState::HumanTakeover { .. });
        let is_selected = self.store.selected_device.as_ref() == Some(&dev.id);
        let bezel_border = if is_takeover {
            color(AMBER_RING)
        } else if is_selected {
            color(BORDER_BEZEL)
        } else {
            color(BORDER_HAIRLINE)
        };

        let (dot_color, owner_label) = match &dev.state {
            DeviceState::Idle => (color(TEXT_SUBTLE), "Idle".to_owned()),
            DeviceState::AgentBound { agent, .. } => (color(EMERALD_DOT), agent.name.clone()),
            DeviceState::HumanTakeover { .. } => {
                (color(AMBER_DOT), "Human Control · Direct Input".to_owned())
            }
        };

        let tap_device_id = dev.id.clone();
        let select_device_id = dev.id.clone();
        let dark_device_id = dev.id.clone();
        let snap_device_id = dev.id.clone();

        let screen_caption = if is_takeover {
            "2FA Verification — Direct Input Active"
        } else if dev.name.contains("#1") {
            "Auth Flow · Live H.264 Viewport"
        } else {
            "Checkout Flow · Live H.264 Viewport"
        };

        let tile_width = if is_takeover { px(276.0) } else { px(244.0) };
        let tile_height = if is_takeover { px(564.0) } else { px(500.0) };

        let mut container = div().flex().flex_col().items_center().gap_2();
        if dimmed {
            container = container.opacity(0.62);
        }

        container
            // Whisper-quiet single-line header floating above the bezel.
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_size(px(12.0))
                            .text_color(color(TEXT_PRIMARY))
                            .child(dev.name.clone()),
                    )
                    .child(div().w(px(6.0)).h(px(6.0)).rounded_full().bg(dot_color))
                    .child(
                        div()
                            .text_size(px(12.0))
                            .text_color(if is_takeover {
                                color(AMBER_TEXT)
                            } else {
                                color(TEXT_MUTED)
                            })
                            .child(owner_label),
                    ),
            )
            // Razor-thin minimalist phone bezel floating directly on #0B0B0D.
            .child(
                div()
                    .w(tile_width)
                    .h(tile_height)
                    .p(px(6.0))
                    .rounded(px(22.0))
                    .bg(color(BG_CHROME))
                    .border_1()
                    .border_color(bezel_border)
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(move |view, _, _, cx| {
                            view.store.selected_device = Some(select_device_id.clone());
                            view.on_screen_tap(tap_device_id.clone(), 0.5, 0.5);
                            cx.notify();
                        }),
                    )
                    .child(
                        div()
                            .size_full()
                            .rounded(px(16.0))
                            .bg(color(BG_SCREEN_RECESS))
                            .flex()
                            .flex_col()
                            .justify_between()
                            .p_4()
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .justify_between()
                                    .child(
                                        div()
                                            .text_size(px(11.0))
                                            .text_color(color(TEXT_SUBTLE))
                                            .child(dev.serial.clone()),
                                    )
                                    .child(
                                        div()
                                            .text_size(px(11.0))
                                            .text_color(color(TEXT_SUBTLE))
                                            .child(dev.api_level.map_or_else(
                                                || "Android".to_owned(),
                                                |api| format!("API {api}"),
                                            )),
                                    ),
                            )
                            .child(
                                div()
                                    .flex()
                                    .flex_col()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .text_size(px(12.0))
                                            .text_color(color(TEXT_PRIMARY))
                                            .child(screen_caption),
                                    )
                                    .child(
                                        div()
                                            .text_size(px(11.0))
                                            .text_color(color(TEXT_SUBTLE))
                                            .child(if dev.snapshots.is_empty() {
                                                "snap: default".to_owned()
                                            } else {
                                                format!("snaps: {}", dev.snapshots.join(", "))
                                            }),
                                    ),
                            )
                            .child(
                                div()
                                    .w(px(72.0))
                                    .h(px(4.0))
                                    .mx_auto()
                                    .rounded_full()
                                    .bg(color(BORDER_BEZEL)),
                            ),
                    ),
            )
            // Floating low-contrast micro-pill below the focused or taken-over device.
            .when(is_selected || is_takeover, |this| {
                this.child(
                    div()
                        .mt_1()
                        .px_2()
                        .py_1()
                        .rounded(px(8.0))
                        .bg(color(BG_PILL))
                        .border_1()
                        .border_color(color(BORDER_HAIRLINE))
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .rounded(px(4.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .cursor_pointer()
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(move |view, _, _, cx| {
                                        view.on_toggle_dark_mode(dark_device_id.clone(), cx);
                                    }),
                                )
                                .child("Dark"),
                        )
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .child("GPS"),
                        )
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .child("Logcat"),
                        )
                        .child(
                            div()
                                .px_2()
                                .py(px(2.0))
                                .rounded(px(4.0))
                                .text_size(px(11.0))
                                .text_color(color(TEXT_MUTED))
                                .cursor_pointer()
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(move |view, _, _, cx| {
                                        view.on_save_snapshot(snap_device_id.clone(), cx);
                                    }),
                                )
                                .child("Snap"),
                        ),
                )
            })
    }

    fn render_agent_rail(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let rows: Vec<AnyElement> = self
            .store
            .agents
            .iter()
            .map(|row| self.render_agent_row(row, cx).into_any_element())
            .collect();

        div()
            .w(px(420.0))
            .h_full()
            .bg(color(BG_CHROME))
            .border_l_1()
            .border_color(color(BORDER_HAIRLINE))
            .flex()
            .flex_col()
            .child(
                div()
                    .px_5()
                    .py_3()
                    .border_b_1()
                    .border_color(color(BORDER_HAIRLINE))
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(
                        div()
                            .text_size(px(11.0))
                            .text_color(color(TEXT_SUBTLE))
                            .child("AGENTS"),
                    )
                    .child(
                        div()
                            .text_size(px(11.0))
                            .text_color(color(TEXT_SUBTLE))
                            .child(format!("{} connected", self.store.agents.len())),
                    ),
            )
            .when_some(self.store.status_banner.clone(), |this, msg| {
                this.child(
                    div()
                        .px_5()
                        .py_2()
                        .bg(color(BG_PILL))
                        .border_b_1()
                        .border_color(color(BORDER_HAIRLINE))
                        .text_size(px(12.0))
                        .text_color(color(TEXT_MUTED))
                        .child(msg),
                )
            })
            .child(
                div()
                    .flex_1()
                    .flex()
                    .flex_col()
                    .when(rows.is_empty(), |this| {
                        this.p_5().child(
                            div()
                                .text_size(px(12.0))
                                .text_color(color(TEXT_SUBTLE))
                                .child("No agents leased yet. Connect via `podra mcp` or click + Clone."),
                        )
                    })
                    .children(rows),
            )
    }

    fn render_agent_row(&self, row: &AgentRow, cx: &mut Context<Self>) -> impl IntoElement {
        let (dot_color, is_paused, parked_banner) = match &row.status {
            AgentStatus::Active => (color(EMERALD_DOT), false, None),
            AgentStatus::Idle => (color(TEXT_SUBTLE), false, None),
            AgentStatus::Paused {
                parked_calls,
                last_parked_action,
            } => {
                let text = match (parked_calls, last_parked_action) {
                    (0, _) => "Paused · Human control active".to_owned(),
                    (n, Some(op)) => format!("Paused · {n} MCP call parked ({op})"),
                    (n, None) => format!("Paused · {n} MCP call parked"),
                };
                (color(AMBER_DOT), true, Some(text))
            }
        };

        let worktree_label = row
            .agent
            .worktree
            .as_deref()
            .unwrap_or("default")
            .to_owned();
        let bound_pill = row
            .bound_device_name
            .as_deref()
            .map_or_else(|| "Auto-acquire ▾".to_owned(), |n| format!("{n} ▾"));

        let action_lines: Vec<AnyElement> = row
            .recent_actions
            .iter()
            .map(|entry| {
                let line_color = match entry.state {
                    ActionEntryState::Parked => color(AMBER_TEXT),
                    ActionEntryState::Running => color(TEXT_PRIMARY),
                    ActionEntryState::Succeeded => color(TEXT_MUTED),
                    ActionEntryState::Failed(_) => color(ERROR_TEXT),
                };
                div()
                    .text_size(px(12.0))
                    .text_color(line_color)
                    .child(format!("▸ {}", entry.action))
                    .into_any_element()
            })
            .collect();

        let device_for_takeover = row.bound_device.clone();
        let device_for_snapshot = row.bound_device.clone();
        let device_for_handback = row.bound_device.clone();

        div()
            .w_full()
            .px_5()
            .py_4()
            .border_b_1()
            .border_color(color(BORDER_HAIRLINE))
            .flex()
            .flex_col()
            .gap_3()
            // Top row: status dot + agent name + worktree + inline device selector pill.
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(div().w(px(7.0)).h(px(7.0)).rounded_full().bg(dot_color))
                            .child(
                                div()
                                    .text_size(px(13.0))
                                    .text_color(color(TEXT_PRIMARY))
                                    .child(row.agent.name.clone()),
                            )
                            .child(
                                div()
                                    .text_size(px(12.0))
                                    .text_color(color(TEXT_SUBTLE))
                                    .child(worktree_label),
                            ),
                    )
                    .child(
                        div()
                            .px_2()
                            .py(px(3.0))
                            .rounded(px(6.0))
                            .bg(color(BG_PILL))
                            .border_1()
                            .border_color(color(BORDER_HAIRLINE))
                            .text_size(px(12.0))
                            .text_color(color(TEXT_MUTED))
                            .child(bound_pill),
                    ),
            )
            // Optional amber paused banner when in Human Takeover.
            .when_some(parked_banner, |this, banner| {
                this.child(
                    div()
                        .px_2()
                        .py_1()
                        .rounded(px(4.0))
                        .bg(color(AMBER_TINT))
                        .border_1()
                        .border_color(color(AMBER_RING))
                        .text_size(px(12.0))
                        .text_color(color(AMBER_TEXT))
                        .child(banner),
                )
            })
            // Compact monospace MCP action stream.
            .when(!action_lines.is_empty(), |this| {
                this.child(div().flex().flex_col().gap_1().children(action_lines))
            })
            // Action controls: Take Over (active) vs Save Snapshot + Hand Back (paused).
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .when(!is_paused, |this| {
                        this.when_some(device_for_takeover, |inner, dev_id| {
                            inner.child(
                                div()
                                    .px_3()
                                    .py_1()
                                    .rounded(px(6.0))
                                    .bg(color(BG_PILL))
                                    .hover(|s| s.bg(color(BG_HOVER)))
                                    .border_1()
                                    .border_color(color(BORDER_HAIRLINE))
                                    .text_size(px(12.0))
                                    .text_color(color(TEXT_PRIMARY))
                                    .cursor_pointer()
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(move |view, _, _, cx| {
                                            view.on_take_over(dev_id.clone(), cx);
                                        }),
                                    )
                                    .child("Take Over"),
                            )
                        })
                    })
                    .when(is_paused, |this| {
                        this.when_some(device_for_snapshot, |inner, dev_id| {
                            inner.child(
                                div()
                                    .px_3()
                                    .py_1()
                                    .rounded(px(6.0))
                                    .bg(color(BG_PILL))
                                    .hover(|s| s.bg(color(BG_HOVER)))
                                    .border_1()
                                    .border_color(color(BORDER_HAIRLINE))
                                    .text_size(px(12.0))
                                    .text_color(color(TEXT_PRIMARY))
                                    .cursor_pointer()
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(move |view, _, _, cx| {
                                            view.on_save_snapshot(dev_id.clone(), cx);
                                        }),
                                    )
                                    .child("Save Snapshot"),
                            )
                        })
                        .when_some(
                            device_for_handback,
                            |inner, dev_id| {
                                inner.child(
                                    div()
                                        .px_3()
                                        .py_1()
                                        .rounded(px(6.0))
                                        .bg(color(BTN_PRIMARY_BG))
                                        .text_size(px(12.0))
                                        .text_color(color(BTN_PRIMARY_FG))
                                        .cursor_pointer()
                                        .on_mouse_down(
                                            MouseButton::Left,
                                            cx.listener(move |view, _, _, cx| {
                                                view.on_hand_back(dev_id.clone(), cx);
                                            }),
                                        )
                                        .child("Hand Back"),
                                )
                            },
                        )
                    }),
            )
    }
}

impl Render for PodraWorkstation {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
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
                    .w_full()
                    .flex()
                    .flex_row()
                    .child(self.render_device_wall(cx))
                    .child(self.render_agent_rail(cx)),
            )
    }
}
