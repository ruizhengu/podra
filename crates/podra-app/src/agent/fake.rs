use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use podra_core::{
    AcquireRequest, AgentIdentity, DeviceOp, DeviceState, FleetControl, LeaseId, PodraError, Target,
};
use tokio::sync::mpsc;

use crate::agent::{
    AgentRuntime, AgentRuntimeKind, AgentSessionEvent, AgentSessionHandle, AgentSessionId,
    AgentSessionSpec, ToolActivityStatus, lock_unpoisoned,
};

struct FakeSessionEntry {
    runtime: AgentRuntimeKind,
    label: String,
    lease_id: Option<LeaseId>,
    tx: mpsc::UnboundedSender<AgentSessionEvent>,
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
                label: spec.label.clone(),
                lease_id: None,
                tx,
            },
        );

        Ok(AgentSessionHandle {
            session_id,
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
        let (runtime, label, existing_lease, tx) = {
            let guard = lock_unpoisoned(&self.sessions);
            let entry = guard.get(session_id).ok_or_else(|| PodraError::Transport {
                message: format!("unknown fake agent session `{session_id}`"),
            })?;
            (
                entry.runtime,
                entry.label.clone(),
                entry.lease_id.clone(),
                entry.tx.clone(),
            )
        };

        lock_unpoisoned(&self.recorded_prompts).push((session_id.clone(), prompt.clone()));

        let fleet = self.fleet.clone();
        let sessions = Arc::clone(&self.sessions);
        let sid = session_id.clone();

        tokio::spawn(async move {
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
                        let agent =
                            AgentIdentity::new(runtime.display_name()).with_worktree(label.clone());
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
                                if let Some(entry) = lock_unpoisoned(&sessions).get_mut(&sid) {
                                    entry.lease_id = Some(lease.id.clone());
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
                        .exec(Target::Lease(lease_id), DeviceOp::Screenshot)
                        .await
                    {
                        Ok(_) => {
                            let _ = tx.send(AgentSessionEvent::ToolActivity {
                                name: "screenshot".to_owned(),
                                status: ToolActivityStatus::Succeeded,
                            });
                            let _ = tx.send(AgentSessionEvent::AssistantDelta {
                                text: "Captured screenshot and inspected device state.".to_owned(),
                            });
                        }
                        Err(err) => {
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

            let _ = tx.send(AgentSessionEvent::TurnFinished);
        });

        Ok(())
    }

    async fn stop_session(&self, session_id: &AgentSessionId) -> Result<(), PodraError> {
        let removed = lock_unpoisoned(&self.sessions).remove(session_id);
        if let Some(entry) = removed {
            if let (Some(fleet), Some(lease_id)) = (&self.fleet, entry.lease_id) {
                let _ = fleet.release(&lease_id).await;
            }
            let _ = entry.tx.send(AgentSessionEvent::Exited {
                status_code: Some(0),
            });
        }
        Ok(())
    }
}
