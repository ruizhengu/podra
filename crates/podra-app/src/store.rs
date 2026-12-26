use std::collections::{HashMap, HashSet};

use podra_core::{
    AgentIdentity, DeviceId, DeviceKind, DeviceSnapshot, DeviceState, FleetEvent, FleetEventKind,
    LeaseId,
};

use crate::agent::{AgentRuntimeKind, AgentSessionEvent, AgentSessionId, ToolActivityStatus};

const MAX_ACTIONS_PER_AGENT: usize = 6;
const MAX_CHAT_MESSAGES_PER_SESSION: usize = 40;

/// Sender role for one message bubble inside an in-app agent card.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatRole {
    User,
    Assistant,
    Error,
}

/// One message entry in an in-app agent's native chat stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMessage {
    pub role: ChatRole,
    pub text: String,
}

/// Live state of an in-app agent session launched from `podra-app`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InAppSession {
    pub id: AgentSessionId,
    /// Unique, immutable correlation key matching `Fleet`'s `AgentIdentity::worktree`.
    pub correlation_key: String,
    pub runtime: AgentRuntimeKind,
    pub label: String,
    pub workspace_label: String,
    pub messages: Vec<ChatMessage>,
    pub tool_activities: Vec<ActionLogEntry>,
    pub is_streaming: bool,
}

/// Visual status of an agent row in the right-hand `AGENTS` stream rail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentStatus {
    Active,
    Paused {
        parked_calls: usize,
        last_parked_action: Option<String>,
    },
    Idle,
}

/// One live monospace action line in an agent's MCP stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionLogEntry {
    pub action: String,
    pub state: ActionEntryState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionEntryState {
    Parked,
    Running,
    Succeeded,
    Failed(Option<String>),
}

/// Read model for a single agent row in the `AGENTS` rail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRow {
    pub key: String,
    pub agent: AgentIdentity,
    pub bound_device: Option<DeviceId>,
    pub bound_device_name: Option<String>,
    pub lease_id: Option<LeaseId>,
    pub status: AgentStatus,
    pub recent_actions: Vec<ActionLogEntry>,
}

/// Pure, event-driven UI state store for `podra-app`.
///
/// Holds zero domain rules: every state mutation comes strictly from [`FleetEvent`]s or an initial
/// [`DeviceSnapshot`] sync from [`podra_core::FleetControl`].
#[derive(Debug, Clone, Default)]
pub struct AppStore {
    pub devices: Vec<DeviceSnapshot>,
    pub agents: Vec<AgentRow>,
    pub in_app_sessions: Vec<InAppSession>,
    pub active_session: Option<AgentSessionId>,
    pub selected_device: Option<DeviceId>,
    pub daemon_connected: bool,
    pub available_ram_bytes: u64,
    pub total_ram_bytes: u64,
    pub last_event_seq: u64,
    pub status_banner: Option<String>,
    actions_by_agent: HashMap<String, Vec<ActionLogEntry>>,
    parked_by_device: HashMap<DeviceId, (usize, Option<String>)>,
    stopping_correlation_keys: HashSet<String>,
}

impl AppStore {
    #[must_use]
    pub fn new(total_ram_bytes: u64, available_ram_bytes: u64) -> Self {
        Self {
            total_ram_bytes,
            available_ram_bytes,
            daemon_connected: true,
            ..Self::default()
        }
    }

    /// Replaces the device list from an authoritative `FleetControl::list_devices()` snapshot
    /// and rebuilds the derived agent rail while preserving recent action history.
    pub fn sync_devices(&mut self, mut devices: Vec<DeviceSnapshot>) {
        devices.sort_by(|a, b| a.id.cmp(&b.id));
        self.devices = devices;
        if let Some(ref sel) = self.selected_device
            && !self.devices.iter().any(|d| &d.id == sel)
        {
            self.selected_device = None;
        }
        if self.selected_device.is_none() {
            self.selected_device = self
                .devices
                .iter()
                .find(|d| d.kind != DeviceKind::AndroidUsb)
                .or_else(|| self.devices.first())
                .map(|d| d.id.clone());
        }
        self.rebuild_agents();
    }

    /// Applies a single ordered [`FleetEvent`] from `FleetControl::subscribe()`.
    pub fn apply_event(&mut self, event: FleetEvent) {
        if event.seq <= self.last_event_seq && self.last_event_seq > 0 {
            return;
        }
        self.last_event_seq = event.seq;

        match event.kind {
            FleetEventKind::DeviceAdded { device } => {
                if let Some(existing) = self.devices.iter_mut().find(|d| d.id == device.id) {
                    *existing = device;
                } else {
                    self.devices.push(device);
                    self.devices.sort_by(|a, b| a.id.cmp(&b.id));
                }
                if self.selected_device.is_none() {
                    self.selected_device = self.devices.first().map(|d| d.id.clone());
                }
            }
            FleetEventKind::DeviceRemoved { device_id, .. } => {
                self.devices.retain(|d| d.id != device_id);
                self.parked_by_device.remove(&device_id);
                if self.selected_device.as_ref() == Some(&device_id) {
                    self.selected_device = self.devices.first().map(|d| d.id.clone());
                }
            }
            FleetEventKind::LeaseChanged { device_id, state } => {
                if !matches!(state, DeviceState::HumanTakeover { .. }) {
                    self.parked_by_device.remove(&device_id);
                }
                if let Some(dev) = self.devices.iter_mut().find(|d| d.id == device_id) {
                    dev.state = state;
                }
            }
            FleetEventKind::TakeoverChanged {
                device_id,
                active,
                agent,
                since_ms,
                takeover_id,
            } => {
                if active {
                    self.selected_device = Some(device_id.clone());
                    if let Some(dev) = self.devices.iter_mut().find(|d| d.id == device_id)
                        && let DeviceState::AgentBound {
                            lease_id,
                            agent: bound_agent,
                            ..
                        } = dev.state.clone()
                    {
                        dev.state = DeviceState::HumanTakeover {
                            paused_lease_id: lease_id,
                            agent: agent.unwrap_or(bound_agent),
                            since_ms: since_ms.unwrap_or(0),
                            takeover_id: takeover_id.unwrap_or(0),
                        };
                    }
                } else {
                    self.parked_by_device.remove(&device_id);
                    if let Some(dev) = self.devices.iter_mut().find(|d| d.id == device_id)
                        && let DeviceState::HumanTakeover {
                            paused_lease_id,
                            agent: paused_agent,
                            ..
                        } = dev.state.clone()
                    {
                        dev.state = DeviceState::AgentBound {
                            lease_id: paused_lease_id,
                            agent: agent.unwrap_or(paused_agent),
                            expires_at_ms: u64::MAX,
                        };
                    }
                }
            }
            FleetEventKind::AgentActionParked {
                device_id,
                agent,
                action,
                ..
            } => {
                let entry = self
                    .parked_by_device
                    .entry(device_id)
                    .or_insert_with(|| (0, None));
                entry.0 = entry.0.saturating_add(1);
                entry.1 = Some(action.clone());
                self.push_action(&agent, action, ActionEntryState::Parked);
            }
            FleetEventKind::AgentActionStarted { agent, action, .. } => {
                self.push_action(&agent, action, ActionEntryState::Running);
            }
            FleetEventKind::AgentActionFinished {
                agent,
                action,
                succeeded,
                error,
                ..
            } => {
                let next_state = if succeeded {
                    ActionEntryState::Succeeded
                } else {
                    ActionEntryState::Failed(error)
                };
                self.finish_action(&agent, action, next_state);
            }
        }

        self.rebuild_agents();
    }

    /// Registers a newly started in-app agent session and selects it as active.
    pub fn register_in_app_session(
        &mut self,
        id: AgentSessionId,
        correlation_key: String,
        runtime: AgentRuntimeKind,
        label: String,
        workspace_label: String,
    ) {
        self.in_app_sessions.push(InAppSession {
            id: id.clone(),
            correlation_key,
            runtime,
            label,
            workspace_label,
            messages: Vec::new(),
            tool_activities: Vec::new(),
            is_streaming: false,
        });
        self.active_session = Some(id);
    }

    /// Returns whether the currently selected in-app session is actively streaming a turn.
    #[must_use]
    pub fn active_session_is_streaming(&self) -> bool {
        self.active_session
            .as_ref()
            .and_then(|active| self.in_app_sessions.iter().find(|s| &s.id == active))
            .is_some_and(|s| s.is_streaming)
    }

    /// Appends a send-failure error to an in-app session without falsely clearing `is_streaming`
    /// when a concurrent turn is still in progress.
    pub fn push_send_error(
        &mut self,
        session_id: &AgentSessionId,
        message: String,
        preserve_streaming: bool,
    ) {
        if let Some(session) = self
            .in_app_sessions
            .iter_mut()
            .find(|s| &s.id == session_id)
        {
            push_bounded_message(
                &mut session.messages,
                ChatMessage {
                    role: ChatRole::Error,
                    text: message,
                },
            );
            if !preserve_streaming {
                session.is_streaming = false;
            }
        }
    }

    /// Appends a user prompt to an in-app session and marks it as streaming.
    pub fn push_user_prompt(&mut self, session_id: &AgentSessionId, prompt: String) {
        if let Some(session) = self
            .in_app_sessions
            .iter_mut()
            .find(|s| &s.id == session_id)
        {
            push_bounded_message(
                &mut session.messages,
                ChatMessage {
                    role: ChatRole::User,
                    text: prompt,
                },
            );
            session.is_streaming = true;
        }
    }

    /// Applies one streaming [`AgentSessionEvent`] to the corresponding in-app session.
    pub fn apply_agent_event(&mut self, session_id: &AgentSessionId, event: AgentSessionEvent) {
        let Some(session) = self
            .in_app_sessions
            .iter_mut()
            .find(|s| &s.id == session_id)
        else {
            return;
        };
        match event {
            AgentSessionEvent::SessionReady { .. } => {}
            AgentSessionEvent::AssistantDelta { text } => {
                if let Some(last) = session.messages.last_mut()
                    && last.role == ChatRole::Assistant
                    && session.is_streaming
                {
                    last.text.push_str(&text);
                } else {
                    push_bounded_message(
                        &mut session.messages,
                        ChatMessage {
                            role: ChatRole::Assistant,
                            text,
                        },
                    );
                }
            }
            AgentSessionEvent::ToolActivity { name, status } => {
                let mapped = match status {
                    ToolActivityStatus::Running => ActionEntryState::Running,
                    ToolActivityStatus::Succeeded => ActionEntryState::Succeeded,
                    ToolActivityStatus::Failed => ActionEntryState::Failed(None),
                };
                if matches!(
                    mapped,
                    ActionEntryState::Succeeded | ActionEntryState::Failed(_)
                ) && let Some(last) = session
                    .tool_activities
                    .iter_mut()
                    .rev()
                    .find(|e| e.action == name && e.state == ActionEntryState::Running)
                {
                    last.state = mapped;
                } else {
                    session.tool_activities.push(ActionLogEntry {
                        action: name,
                        state: mapped,
                    });
                    if session.tool_activities.len() > MAX_ACTIONS_PER_AGENT {
                        let excess = session.tool_activities.len() - MAX_ACTIONS_PER_AGENT;
                        session.tool_activities.drain(0..excess);
                    }
                }
            }
            AgentSessionEvent::TurnFinished => {
                session.is_streaming = false;
            }
            AgentSessionEvent::Error { message } => {
                push_bounded_message(
                    &mut session.messages,
                    ChatMessage {
                        role: ChatRole::Error,
                        text: message,
                    },
                );
            }
            AgentSessionEvent::Exited { .. } => {
                session.is_streaming = false;
            }
        }
    }

    /// Removes a stopped in-app session and shifts active selection if needed.
    pub fn remove_in_app_session(&mut self, session_id: &AgentSessionId) {
        if let Some(removed) = self.in_app_sessions.iter().find(|s| &s.id == session_id) {
            self.stopping_correlation_keys
                .insert(removed.correlation_key.clone());
        }
        self.in_app_sessions.retain(|s| &s.id != session_id);
        if self.active_session.as_ref() == Some(session_id) {
            self.active_session = self.in_app_sessions.last().map(|s| s.id.clone());
        }
    }

    /// Finds the correlated `Fleet` [`AgentRow`] (lease, takeover state, MCP stream) for an in-app
    /// session, matching on the session's unique `correlation_key`.
    #[must_use]
    pub fn fleet_row_for_session(&self, session: &InAppSession) -> Option<&AgentRow> {
        self.agents
            .iter()
            .find(|row| row.agent.worktree.as_deref() == Some(session.correlation_key.as_str()))
    }

    /// Returns `Fleet` [`AgentRow`]s belonging to external MCP clients (not correlated with an
    /// active or recently-stopped in-app session).
    #[must_use]
    pub fn external_agents(&self) -> Vec<&AgentRow> {
        self.agents
            .iter()
            .filter(|row| {
                let wt = row.agent.worktree.as_deref();
                let owned_by_active = self
                    .in_app_sessions
                    .iter()
                    .any(|s| wt == Some(s.correlation_key.as_str()));
                let owned_by_stopping =
                    wt.is_some_and(|key| self.stopping_correlation_keys.contains(key));
                !owned_by_active && !owned_by_stopping
            })
            .collect()
    }

    /// Total number of visible agents in the `AGENTS` rail (in-app sessions + external MCP agents).
    #[must_use]
    pub fn total_agent_count(&self) -> usize {
        self.in_app_sessions.len() + self.external_agents().len()
    }

    /// Returns whether any managed device is currently in `HumanTakeover`.
    #[must_use]
    pub fn active_takeover_device(&self) -> Option<&DeviceId> {
        self.devices
            .iter()
            .find_map(|d| matches!(d.state, DeviceState::HumanTakeover { .. }).then_some(&d.id))
    }

    /// Returns primary wall devices (emulators and simulators, plus any leased USB devices).
    #[must_use]
    pub fn wall_devices(&self) -> Vec<&DeviceSnapshot> {
        self.devices
            .iter()
            .filter(|d| d.kind != DeviceKind::AndroidUsb || !matches!(d.state, DeviceState::Idle))
            .collect()
    }

    /// Returns idle physical USB devices shown in the quiet bottom dock strip.
    #[must_use]
    pub fn idle_usb_devices(&self) -> Vec<&DeviceSnapshot> {
        self.devices
            .iter()
            .filter(|d| d.kind == DeviceKind::AndroidUsb && matches!(d.state, DeviceState::Idle))
            .collect()
    }

    /// Formats the titlebar RAM telemetry string (e.g. `14.2 / 48.0 GB`).
    #[must_use]
    pub fn ram_summary(&self) -> String {
        if self.total_ram_bytes == 0 {
            return "-- / -- GB".to_owned();
        }
        let used = self
            .total_ram_bytes
            .saturating_sub(self.available_ram_bytes);
        let gib = 1024.0 * 1024.0 * 1024.0;
        format!(
            "{:.1} / {:.0} GB",
            used as f64 / gib,
            self.total_ram_bytes as f64 / gib
        )
    }

    fn push_action(&mut self, agent: &AgentIdentity, action: String, state: ActionEntryState) {
        let key = agent_key(agent);
        let list = self.actions_by_agent.entry(key).or_default();
        list.push(ActionLogEntry { action, state });
        if list.len() > MAX_ACTIONS_PER_AGENT {
            let drain_count = list.len() - MAX_ACTIONS_PER_AGENT;
            list.drain(0..drain_count);
        }
    }

    fn finish_action(&mut self, agent: &AgentIdentity, action: String, state: ActionEntryState) {
        let key = agent_key(agent);
        let list = self.actions_by_agent.entry(key).or_default();
        if let Some(last) = list.iter_mut().rev().find(|entry| {
            entry.action == action
                && matches!(
                    entry.state,
                    ActionEntryState::Running | ActionEntryState::Parked
                )
        }) {
            last.state = state;
        } else {
            self.push_action(agent, action, state);
        }
    }

    fn rebuild_agents(&mut self) {
        let mut rows = Vec::new();
        for dev in &self.devices {
            match &dev.state {
                DeviceState::Idle => {}
                DeviceState::AgentBound {
                    lease_id, agent, ..
                } => {
                    let key = agent_key(agent);
                    let recent_actions =
                        self.actions_by_agent.get(&key).cloned().unwrap_or_default();
                    rows.push(AgentRow {
                        key,
                        agent: agent.clone(),
                        bound_device: Some(dev.id.clone()),
                        bound_device_name: Some(dev.name.clone()),
                        lease_id: Some(lease_id.clone()),
                        status: AgentStatus::Active,
                        recent_actions,
                    });
                }
                DeviceState::HumanTakeover {
                    paused_lease_id,
                    agent,
                    ..
                } => {
                    let key = agent_key(agent);
                    let recent_actions =
                        self.actions_by_agent.get(&key).cloned().unwrap_or_default();
                    let (parked_calls, last_parked_action) = self
                        .parked_by_device
                        .get(&dev.id)
                        .cloned()
                        .unwrap_or((0, None));
                    rows.push(AgentRow {
                        key,
                        agent: agent.clone(),
                        bound_device: Some(dev.id.clone()),
                        bound_device_name: Some(dev.name.clone()),
                        lease_id: Some(paused_lease_id.clone()),
                        status: AgentStatus::Paused {
                            parked_calls,
                            last_parked_action,
                        },
                        recent_actions,
                    });
                }
            }
        }
        rows.sort_by(|a, b| a.agent.name.cmp(&b.agent.name).then(a.key.cmp(&b.key)));
        self.agents = rows;
        self.stopping_correlation_keys.retain(|key| {
            self.agents
                .iter()
                .any(|row| row.agent.worktree.as_deref() == Some(key.as_str()))
        });
    }
}

fn push_bounded_message(messages: &mut Vec<ChatMessage>, msg: ChatMessage) {
    messages.push(msg);
    if messages.len() > MAX_CHAT_MESSAGES_PER_SESSION {
        let excess = messages.len() - MAX_CHAT_MESSAGES_PER_SESSION;
        messages.drain(0..excess);
    }
}

fn agent_key(agent: &AgentIdentity) -> String {
    match (&agent.session_id, &agent.worktree) {
        (Some(sid), _) => format!("{}#{sid}", agent.name),
        (None, Some(wt)) => format!("{}@{wt}", agent.name),
        (None, None) => agent.name.clone(),
    }
}
