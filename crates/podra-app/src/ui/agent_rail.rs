use gpui::{AnyElement, Context, IntoElement, MouseButton, div, prelude::*, px};

use crate::agent::AgentRuntimeKind;
use crate::store::{ActionEntryState, AgentRow, AgentStatus, ChatRole, InAppSession};
use crate::ui::theme::{
    AMBER_DOT, AMBER_RING, AMBER_TEXT, AMBER_TINT, BG_CHROME, BG_HOVER, BG_PILL, BG_SCREEN_RECESS,
    BORDER_BEZEL, BORDER_HAIRLINE, BTN_PRIMARY_BG, BTN_PRIMARY_FG, EMERALD_DOT, ERROR_TEXT,
    TEXT_MUTED, TEXT_PRIMARY, TEXT_SUBTLE, color,
};
use crate::ui::workstation::{AddAgentTab, PodraWorkstation};

impl PodraWorkstation {
    pub(super) fn render_agent_rail(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let in_app_cards: Vec<AnyElement> = self
            .store
            .in_app_sessions
            .iter()
            .map(|session| {
                self.render_in_app_session_card(session, cx)
                    .into_any_element()
            })
            .collect();

        let external_rows: Vec<AnyElement> = self
            .store
            .external_agents()
            .into_iter()
            .map(|row| self.render_agent_row(row, cx).into_any_element())
            .collect();

        let total_agents = self.store.total_agent_count();
        let is_empty = in_app_cards.is_empty() && external_rows.is_empty();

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
                            .flex()
                            .items_center()
                            .gap_2()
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
                                    .child(format!("· {total_agents}")),
                            ),
                    )
                    .child(
                        div()
                            .px_2()
                            .py(px(3.0))
                            .rounded(px(5.0))
                            .bg(color(BG_PILL))
                            .hover(|s| s.bg(color(BG_HOVER)))
                            .border_1()
                            .border_color(color(BORDER_HAIRLINE))
                            .text_size(px(11.0))
                            .text_color(color(TEXT_PRIMARY))
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|view, _, _, cx| view.on_toggle_add_agent(cx)),
                            )
                            .child(if self.add_agent_open {
                                "Done"
                            } else {
                                "+ Add Agent"
                            }),
                    ),
            )
            .when(self.add_agent_open, |this| {
                this.child(self.render_add_agent_panel(cx))
            })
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
                    .when(is_empty && !self.add_agent_open, |this| {
                        this.p_6().child(
                            div()
                                .flex()
                                .flex_col()
                                .items_start()
                                .gap_3()
                                .child(
                                    div()
                                        .text_size(px(13.0))
                                        .text_color(color(TEXT_PRIMARY))
                                        .child("No agents connected"),
                                )
                                .child(
                                    div()
                                        .text_size(px(12.0))
                                        .text_color(color(TEXT_SUBTLE))
                                        .child(
                                            "Start an in-app session with Gemini CLI, Claude Code, Codex, or OpenCode — or enable Podra MCP for your external IDE.",
                                        ),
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
                                            cx.listener(|view, _, _, cx| {
                                                view.on_toggle_add_agent(cx);
                                            }),
                                        )
                                        .child("+ Add Agent"),
                                ),
                        )
                    })
                    .children(in_app_cards)
                    .children(external_rows),
            )
    }

    fn render_add_agent_panel(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let is_new_session = self.add_agent_tab == AddAgentTab::NewSession;

        div()
            .px_5()
            .py_4()
            .bg(color(BG_SCREEN_RECESS))
            .border_b_1()
            .border_color(color(BORDER_HAIRLINE))
            .flex()
            .flex_col()
            .gap_3()
            // 2-tab switcher: New Session (primary) vs External IDE.
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(self.render_tab_pill(
                        "New Session",
                        is_new_session,
                        AddAgentTab::NewSession,
                        cx,
                    ))
                    .child(self.render_tab_pill(
                        "External IDE",
                        !is_new_session,
                        AddAgentTab::ExternalIde,
                        cx,
                    )),
            )
            .when(is_new_session, |this| {
                this.child(self.render_new_session_form(cx))
            })
            .when(!is_new_session, |this| {
                this.child(self.render_external_mcp_list(cx))
            })
    }

    fn render_tab_pill(
        &self,
        label: &'static str,
        active: bool,
        tab: AddAgentTab,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        div()
            .px_2()
            .py(px(4.0))
            .rounded(px(5.0))
            .bg(if active {
                color(BG_PILL)
            } else {
                color(BG_SCREEN_RECESS)
            })
            .border_1()
            .border_color(if active {
                color(BORDER_BEZEL)
            } else {
                color(BORDER_HAIRLINE)
            })
            .text_size(px(11.0))
            .text_color(if active {
                color(TEXT_PRIMARY)
            } else {
                color(TEXT_SUBTLE)
            })
            .cursor_pointer()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |view, _, _, cx| {
                    view.add_agent_tab = tab;
                    cx.notify();
                }),
            )
            .child(label)
    }

    fn render_new_session_form(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let runtime_pills: Vec<AnyElement> = AgentRuntimeKind::ALL
            .into_iter()
            .map(|kind| {
                let selected = self.selected_runtime == kind;
                let installed = self
                    .agent_runtimes
                    .iter()
                    .find(|r| r.kind == kind)
                    .is_some_and(|r| r.binary_path.is_some());
                div()
                    .px_2()
                    .py_1()
                    .rounded(px(6.0))
                    .bg(if selected {
                        color(BG_PILL)
                    } else {
                        color(BG_CHROME)
                    })
                    .border_1()
                    .border_color(if selected {
                        color(BORDER_BEZEL)
                    } else {
                        color(BORDER_HAIRLINE)
                    })
                    .flex()
                    .items_center()
                    .gap_1()
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(move |view, _, _, cx| {
                            view.selected_runtime = kind;
                            cx.notify();
                        }),
                    )
                    .child(div().w(px(6.0)).h(px(6.0)).rounded_full().bg(if installed {
                        color(EMERALD_DOT)
                    } else {
                        color(TEXT_SUBTLE)
                    }))
                    .child(
                        div()
                            .text_size(px(11.0))
                            .text_color(if selected {
                                color(TEXT_PRIMARY)
                            } else {
                                color(TEXT_MUTED)
                            })
                            .child(kind.display_name()),
                    )
                    .into_any_element()
            })
            .collect();

        let workspace_label = self.selected_workspace.as_ref().map_or_else(
            || "Scratch workspace (no repo)".to_owned(),
            |p| {
                p.file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| p.display().to_string())
            },
        );

        div()
            .flex()
            .flex_col()
            .gap_3()
            .child(div().flex().flex_wrap().gap_2().children(runtime_pills))
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(
                        div()
                            .text_size(px(11.0))
                            .text_color(color(TEXT_MUTED))
                            .child(format!("Folder: {workspace_label}")),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(
                                div()
                                    .px_2()
                                    .py(px(3.0))
                                    .rounded(px(5.0))
                                    .bg(color(BG_PILL))
                                    .border_1()
                                    .border_color(color(BORDER_HAIRLINE))
                                    .text_size(px(11.0))
                                    .text_color(color(TEXT_PRIMARY))
                                    .cursor_pointer()
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(|view, _, _, cx| {
                                            view.on_pick_workspace_folder(cx);
                                        }),
                                    )
                                    .child("Choose Folder…"),
                            )
                            .when(self.selected_workspace.is_some(), |row| {
                                row.child(
                                    div()
                                        .px_2()
                                        .py(px(3.0))
                                        .rounded(px(5.0))
                                        .text_size(px(11.0))
                                        .text_color(color(TEXT_SUBTLE))
                                        .cursor_pointer()
                                        .on_mouse_down(
                                            MouseButton::Left,
                                            cx.listener(|view, _, _, cx| {
                                                view.selected_workspace = None;
                                                cx.notify();
                                            }),
                                        )
                                        .child("Reset"),
                                )
                            }),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .py(px(6.0))
                    .rounded(px(6.0))
                    .bg(color(BTN_PRIMARY_BG))
                    .text_color(color(BTN_PRIMARY_FG))
                    .text_size(px(12.0))
                    .flex()
                    .justify_center()
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(|view, _, _, cx| view.on_start_agent_session(cx)),
                    )
                    .child(format!(
                        "Start {} Session",
                        self.selected_runtime.display_name()
                    )),
            )
    }

    fn render_external_mcp_list(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let client_rows: Vec<AnyElement> = self
            .mcp_clients
            .iter()
            .map(|client| {
                let kind = client.kind;
                let badge = if client.enabled {
                    "Enabled ✓"
                } else {
                    "Enable MCP"
                };
                div()
                    .w_full()
                    .py_2()
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(
                                div()
                                    .text_size(px(12.0))
                                    .text_color(color(TEXT_PRIMARY))
                                    .child(kind.display_name()),
                            )
                            .when(client.detected, |row| {
                                row.child(
                                    div()
                                        .text_size(px(10.0))
                                        .text_color(color(TEXT_SUBTLE))
                                        .child("installed"),
                                )
                            }),
                    )
                    .child(
                        div()
                            .px_2()
                            .py(px(3.0))
                            .rounded(px(5.0))
                            .bg(if client.enabled {
                                color(BG_PILL)
                            } else {
                                color(BTN_PRIMARY_BG)
                            })
                            .text_size(px(11.0))
                            .text_color(if client.enabled {
                                color(EMERALD_DOT)
                            } else {
                                color(BTN_PRIMARY_FG)
                            })
                            .cursor_pointer()
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(move |view, _, _, cx| {
                                    view.on_enable_mcp_client(kind, cx);
                                }),
                            )
                            .child(badge),
                    )
                    .into_any_element()
            })
            .collect();

        div()
            .flex()
            .flex_col()
            .gap_1()
            .child(
                div()
                    .text_size(px(11.0))
                    .text_color(color(TEXT_SUBTLE))
                    .child("One click registers `podra mcp` — external agents appear here live when they claim a device."),
            )
            .children(client_rows)
    }

    fn render_in_app_session_card(
        &self,
        session: &InAppSession,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let is_active = self.store.active_session.as_ref() == Some(&session.id);
        let fleet_row = self.store.fleet_row_for_session(session);
        let (dot_color, is_paused, parked_banner, bound_device, bound_pill) = match fleet_row {
            Some(row) => {
                let (dot, paused, banner) = match &row.status {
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
                let pill = row
                    .bound_device_name
                    .as_deref()
                    .unwrap_or("Bound")
                    .to_owned();
                (dot, paused, banner, row.bound_device.clone(), pill)
            }
            None => {
                let dot = if session.is_streaming {
                    color(EMERALD_DOT)
                } else {
                    color(TEXT_SUBTLE)
                };
                (dot, false, None, None, "Auto-device".to_owned())
            }
        };

        let mut action_entries = session.tool_activities.clone();
        if let Some(row) = fleet_row {
            for entry in &row.recent_actions {
                if !action_entries.contains(entry) {
                    action_entries.push(entry.clone());
                }
            }
        }
        let action_lines: Vec<AnyElement> = action_entries
            .iter()
            .rev()
            .take(5)
            .rev()
            .map(|entry| {
                let line_color = match entry.state {
                    ActionEntryState::Parked => color(AMBER_TEXT),
                    ActionEntryState::Running => color(TEXT_PRIMARY),
                    ActionEntryState::Succeeded => color(TEXT_MUTED),
                    ActionEntryState::Failed(_) => color(ERROR_TEXT),
                };
                div()
                    .text_size(px(11.0))
                    .text_color(line_color)
                    .child(format!("▸ {}", entry.action))
                    .into_any_element()
            })
            .collect();

        let message_lines: Vec<AnyElement> = session
            .messages
            .iter()
            .rev()
            .take(6)
            .rev()
            .map(|msg| {
                let (prefix, text_col) = match msg.role {
                    ChatRole::User => ("You: ", color(TEXT_PRIMARY)),
                    ChatRole::Assistant => ("", color(TEXT_MUTED)),
                    ChatRole::Error => ("Error: ", color(ERROR_TEXT)),
                };
                div()
                    .px_2()
                    .py_1()
                    .rounded(px(5.0))
                    .bg(if msg.role == ChatRole::User {
                        color(BG_PILL)
                    } else {
                        color(BG_SCREEN_RECESS)
                    })
                    .text_size(px(12.0))
                    .text_color(text_col)
                    .child(format!("{prefix}{}", msg.text))
                    .into_any_element()
            })
            .collect();

        let sid_select = session.id.clone();
        let sid_stop = session.id.clone();
        let dev_takeover = bound_device.clone();
        let dev_snapshot = bound_device.clone();
        let dev_handback = bound_device;

        div()
            .w_full()
            .px_5()
            .py_4()
            .border_b_1()
            .border_color(color(BORDER_HAIRLINE))
            .flex()
            .flex_col()
            .gap_3()
            // Header row: status dot + runtime + workspace + device pill + Stop
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_between()
                    .cursor_pointer()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(move |view, _, _, cx| {
                            view.store.active_session = Some(sid_select.clone());
                            cx.notify();
                        }),
                    )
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
                                    .child(session.runtime.display_name()),
                            )
                            .child(
                                div()
                                    .text_size(px(11.0))
                                    .text_color(color(TEXT_SUBTLE))
                                    .child(session.workspace_label.clone()),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(
                                div()
                                    .px_2()
                                    .py(px(2.0))
                                    .rounded(px(5.0))
                                    .bg(color(BG_PILL))
                                    .border_1()
                                    .border_color(color(BORDER_HAIRLINE))
                                    .text_size(px(11.0))
                                    .text_color(color(TEXT_MUTED))
                                    .child(bound_pill),
                            )
                            .child(
                                div()
                                    .px_2()
                                    .py(px(2.0))
                                    .rounded(px(5.0))
                                    .text_size(px(11.0))
                                    .text_color(color(ERROR_TEXT))
                                    .cursor_pointer()
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(move |view, _, _, cx| {
                                            view.on_stop_agent_session(sid_stop.clone(), cx);
                                        }),
                                    )
                                    .child("×"),
                            ),
                    ),
            )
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
            .when(!message_lines.is_empty(), |this| {
                this.child(div().flex().flex_col().gap_1().children(message_lines))
            })
            .when(!action_lines.is_empty(), |this| {
                this.child(div().flex().flex_col().gap_1().children(action_lines))
            })
            // Take Over / Save Snapshot / Hand Back controls when bound to a Fleet device.
            .when(dev_takeover.is_some(), |this| {
                this.child(
                    div()
                        .flex()
                        .items_center()
                        .gap_2()
                        .when(!is_paused, |row| {
                            row.when_some(dev_takeover, |inner, dev_id| {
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
                        .when(is_paused, |row| {
                            row.when_some(dev_snapshot, |inner, dev_id| {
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
                                dev_handback,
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
            })
            // Native prompt bar on the active session card.
            .when(is_active, |this| this.child(self.prompt_input.clone()))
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
            .when(!action_lines.is_empty(), |this| {
                this.child(div().flex().flex_col().gap_1().children(action_lines))
            })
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
