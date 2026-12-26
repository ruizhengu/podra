use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::{
    AcquireRequest, AgentIdentity, DeviceOp, DeviceState, FleetControl, LeaseId, PodraError, Target,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::agent::{
    AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionHandle, AgentSessionId,
    AgentSessionSpec, ToolActivityStatus, lock_unpoisoned,
};

struct FakeSessionEntry {
    runtime: AgentRuntimeKind,
    correlation_key: String,
    lease_id: Option<LeaseId>,
    tx: mpsc::UnboundedSender<AgentSessionEvent>,
    next_turn_id: u64,
    active_turn: Option<(u64, JoinHandle<()>)>,
}

/// Deterministic in-memory [`AgentRuntime`] adapter for integration tests and `--demo` previews.
///
/// When constructed with [`Self::with_fleet`], sending a prompt automatically claims an idle device
/// (or spawns an ephemeral clone) and executes a real `FleetControl::exec(Screenshot)` call so the
/// full Device Wall + `AGENTS` rail + `HumanTakeover` flow can be exercised without an LLM CLI.
#[derive(Default)]
pub struct FakeAgentRuntime {
    fleet: Option<Arc<dyn FleetControl>>,
    sessions: Arc<Mutex<HashMap<AgentSessionId, FakeSessionEntry>>>,
    recorded_prompts: Arc<Mutex<Vec<(AgentSessionId, String)>>>,
}

impl FakeAgentRuntime {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_fleet(fleet: Arc<dyn FleetControl>) -> Self {
        Self {
            fleet: Some(fleet),
            ..Self::default()
        }
    }

    #[must_use]
    pub fn recorded_prompts(&self) -> Vec<(AgentSessionId, String)> {
        lock_unpoisoned(&self.recorded_prompts).clone()
    }

    #[must_use]
    pub fn active_session_count(&self) -> usize {
        lock_unpoisoned(&self.sessions).len()
    }
}

#[async_trait]
impl AgentRuntime for FakeAgentRuntime {
    async fn start_session(
        &self,
        spec: AgentSessionSpec,
    ) -> Result<AgentSessionHandle, PodraError> {
        let session_id = AgentSessionId::generate();
        let correlation_key = session_id.as_str().to_owned();
        let workspace_dir = spec
            .workspace_dir
            .unwrap_or_else(|| PathBuf::from(format!("/tmp/podra-demo/{session_id}")));
        let (tx, rx) = mpsc::unbounded_channel();
        let _ = tx.send(AgentSessionEvent::SessionReady {
            provider_session_id: Some(format!("fake-{}", session_id.as_str())),
        });

        lock_unpoisoned(&self.sessions).insert(
            session_id.clone(),
            FakeSessionEntry {
                runtime: spec.runtime,
                correlation_key: correlation_key.clone(),
                lease_id: None,
                tx,
                next_turn_id: 1,
                active_turn: None,
            },
        );

        Ok(AgentSessionHandle {
            session_id,
            correlation_key,
            runtime: spec.runtime,
            label: spec.label,
            workspace_dir,
            events: rx,
        })
    }

    async fn send_prompt(
        &self,
        session_id: &AgentSessionId,
        prompt: String,
    ) -> Result<(), PodraError> {
        let fleet = self.fleet.clone();
        let sessions = Arc::clone(&self.sessions);
        let sid = session_id.clone();

        let mut guard = lock_unpoisoned(&self.sessions);
        let entry = guard
            .get_mut(session_id)
            .ok_or_else(|| PodraError::Transport {
                message: format!("unknown fake agent session `{session_id}`"),
            })?;
        if entry.active_turn.is_some() {
            return Err(PodraError::Protocol {
                message: "agent is already processing a prompt; wait for it to finish".to_owned(),
            });
        }
        let turn_id = entry.next_turn_id;
        entry.next_turn_id = entry.next_turn_id.wrapping_add(1);
        let runtime = entry.runtime;
        let correlation_key = entry.correlation_key.clone();
        let existing_lease = entry.lease_id.clone();
        let tx = entry.tx.clone();

        lock_unpoisoned(&self.recorded_prompts).push((session_id.clone(), prompt.clone()));

        let join_handle = tokio::spawn(async move {
            let _ = tx.send(AgentSessionEvent::AssistantDelta {
                text: format!("[{}] Working on: \"{prompt}\"", runtime.display_name()),
            });

            if let Some(fleet) = fleet {
                let lease_id = match existing_lease {
                    Some(id) => Some(id),
                    None => {
                        let _ = tx.send(AgentSessionEvent::ToolActivity {
                            name: "device_acquire".to_owned(),
                            status: ToolActivityStatus::Running,
                        });
                        let agent = AgentIdentity::new(runtime.display_name())
                            .with_worktree(correlation_key.clone());
                        // Prefer claiming an existing Idle device on the wall; otherwise spawn ephemeral.
                        let idle_id = fleet.list_devices().await.ok().and_then(|devs| {
                            devs.into_iter()
                                .find(|d| matches!(d.state, DeviceState::Idle))
                                .map(|d| d.id)
                        });
                        let lease_res = match idle_id {
                            Some(dev_id) => fleet.bind_agent(agent, &dev_id).await,
                            None => fleet.acquire(AcquireRequest::ephemeral(agent)).await,
                        };
                        match lease_res {
                            Ok(lease) => {
                                let still_active = {
                                    let mut map = lock_unpoisoned(&sessions);
                                    if let Some(entry) = map.get_mut(&sid) {
                                        entry.lease_id = Some(lease.id.clone());
                                        true
                                    } else {
                                        false
                                    }
                                };
                                if !still_active {
                                    // Session was stopped while acquire/bind was in flight; release
                                    // the newly acquired lease immediately instead of leaking it.
                                    if let Err(PodraError::PausedByHuman { .. }) =
                                        fleet.release(&lease.id).await
                                    {
                                        let _ = fleet.force_release(&lease.id).await;
                                    }
                                    return;
                                }
                                let _ = tx.send(AgentSessionEvent::ToolActivity {
                                    name: "device_acquire".to_owned(),
                                    status: ToolActivityStatus::Succeeded,
                                });
                                Some(lease.id)
                            }
                            Err(err) => {
                                let _ = tx.send(AgentSessionEvent::ToolActivity {
                                    name: "device_acquire".to_owned(),
                                    status: ToolActivityStatus::Failed,
                                });
                                let _ = tx.send(AgentSessionEvent::Error {
                                    message: err.to_string(),
                                });
                                None
                            }
                        }
                    }
                };

                if let Some(lease_id) = lease_id {
                    let _ = tx.send(AgentSessionEvent::ToolActivity {
                        name: "screenshot".to_owned(),
                        status: ToolActivityStatus::Running,
                    });
                    match fleet
                        .exec(Target::Lease(lease_id.clone()), DeviceOp::Screenshot)
                        .await
                    {
                        Ok(_) => {
                            let _ = tx.send(AgentSessionEvent::ToolActivity {
                                name: "screenshot".to_owned(),
                                status: ToolActivityStatus::Succeeded,
                            });
                            let _ = tx.send(AgentSessionEvent::AssistantDelta {
                                text: "\nCaptured screenshot and inspected device state."
                                    .to_owned(),
                            });
                        }
                        Err(err) => {
                            // Clear an expired/invalid lease so the next prompt can re-acquire,
                            // while preserving the lease during temporary HumanTakeover.
                            if matches!(err, PodraError::InvalidLease { .. })
                                && let Some(entry) = lock_unpoisoned(&sessions).get_mut(&sid)
                                && entry.lease_id.as_ref() == Some(&lease_id)
                            {
                                entry.lease_id = None;
                            }
                            let _ = tx.send(AgentSessionEvent::ToolActivity {
                                name: "screenshot".to_owned(),
                                status: ToolActivityStatus::Failed,
                            });
                            let _ = tx.send(AgentSessionEvent::Error {
                                message: err.to_string(),
                            });
                        }
                    }
                }
            } else {
                let _ = tx.send(AgentSessionEvent::ToolActivity {
                    name: "screenshot".to_owned(),
                    status: ToolActivityStatus::Succeeded,
                });
            }

            // Clear active turn BEFORE notifying the UI with TurnFinished.
            if let Some(entry) = lock_unpoisoned(&sessions).get_mut(&sid)
                && entry
                    .active_turn
                    .as_ref()
                    .is_some_and(|(active_id, _)| *active_id == turn_id)
            {
                entry.active_turn = None;
            }
            let _ = tx.send(AgentSessionEvent::TurnFinished);
        });

        entry.active_turn = Some((turn_id, join_handle));
        Ok(())
    }

    async fn stop_session(&self, session_id: &AgentSessionId) -> Result<(), PodraError> {
        let removed = lock_unpoisoned(&self.sessions).remove(session_id);
        if let Some(mut entry) = removed {
            // Release any known lease FIRST so an in-flight `exec` parked in HumanTakeover
            // wakes up immediately instead of blocking `handle.await` until timeout.
            let mut release_err = None;
            if let (Some(fleet), Some(lease_id)) = (&self.fleet, entry.lease_id.take()) {
                match fleet.release(&lease_id).await {
                    Ok(()) | Err(PodraError::InvalidLease { .. }) => {}
                    Err(PodraError::PausedByHuman { .. }) => {
                        if let Err(err) = fleet.force_release(&lease_id).await {
                            release_err = Some(err);
                        }
                    }
                    Err(err) => release_err = Some(err),
                }
            }
            // Now await any in-flight turn so an in-progress acquire/bind cleanly observes
            // `!still_active` and releases its newly acquired lease.
            if let Some((_, handle)) = entry.active_turn.take() {
                let _ = handle.await;
            }
            let _ = entry.tx.send(AgentSessionEvent::Exited {
                status_code: Some(0),
            });
            if let Some(err) = release_err {
                return Err(err);
            }
        }
        Ok(())
    }
}
