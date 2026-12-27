use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use tokio::process::{Child, Command};

use crate::error::PodraError;

const DEFAULT_COMMAND_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CommandSpec {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

impl CommandSpec {
    pub(super) fn new(program: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            env: Vec::new(),
        }
    }

    pub(super) fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    pub(super) fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub(super) fn env(mut self, key: impl Into<String>, val: impl Into<String>) -> Self {
        self.env.push((key.into(), val.into()));
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CommandOutput {
    pub status_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl CommandOutput {
    pub(super) fn success(&self) -> bool {
        self.status_code == 0
    }

    pub(super) fn stdout_str(&self) -> String {
        String::from_utf8_lossy(&self.stdout).into_owned()
    }

    pub(super) fn stderr_str(&self) -> String {
        String::from_utf8_lossy(&self.stderr).into_owned()
    }
}

#[async_trait]
pub(super) trait CommandRunner: Send + Sync {
    async fn run(&self, spec: CommandSpec) -> Result<CommandOutput, PodraError>;
    /// Runs `spec`, returning `Ok(None)` when the executable does not exist (`ErrorKind::NotFound`).
    async fn run_optional(&self, spec: CommandSpec) -> Result<Option<CommandOutput>, PodraError> {
        self.run(spec).await.map(Some)
    }
    async fn spawn_background(&self, spec: CommandSpec) -> Result<u32, PodraError>;
    fn is_process_alive(&self, pid: u32) -> bool;
    /// Returns `true` when `pid` is alive and appears to be an Android emulator/QEMU process.
    /// Defaults to `is_process_alive` for deterministic test fakes.
    fn is_emulator_process(&self, pid: u32) -> bool {
        self.is_process_alive(pid)
    }
    fn signal_process(&self, pid: u32, force_kill: bool) -> Result<(), PodraError>;
}

/// Real OS process runner that retains spawned background [`Child`] handles so exited
/// emulator processes are reaped cleanly without leaving Unix zombies.
#[derive(Debug, Default)]
pub(super) struct SystemCommandRunner {
    children: Mutex<HashMap<u32, Child>>,
}

impl SystemCommandRunner {
    pub(super) fn new() -> Self {
        Self::default()
    }

    fn reap_if_owned(&self, pid: u32) -> Option<bool> {
        let mut children = crate::lock_unpoisoned(&self.children);
        let child = children.get_mut(&pid)?;
        match child.try_wait() {
            Ok(Some(_status)) => {
                children.remove(&pid);
                Some(false)
            }
            Ok(None) => Some(true),
            Err(_) => {
                children.remove(&pid);
                Some(false)
            }
        }
    }
}

#[async_trait]
impl CommandRunner for SystemCommandRunner {
    async fn run_optional(&self, spec: CommandSpec) -> Result<Option<CommandOutput>, PodraError> {
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }

        match tokio::time::timeout(DEFAULT_COMMAND_TIMEOUT, cmd.output()).await {
            Ok(Ok(output)) => Ok(Some(CommandOutput {
                status_code: output.status.code().unwrap_or(-1),
                stdout: output.stdout,
                stderr: output.stderr,
            })),
            Ok(Err(err)) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Ok(Err(err)) => Err(PodraError::Backend {
                message: format!("failed to execute `{}`: {err}", spec.program.display()),
            }),
            Err(_) => Err(PodraError::Backend {
                message: format!(
                    "command `{}` timed out after {}s",
                    spec.program.display(),
                    DEFAULT_COMMAND_TIMEOUT.as_secs()
                ),
            }),
        }
    }

    async fn run(&self, spec: CommandSpec) -> Result<CommandOutput, PodraError> {
        let program = spec.program.clone();
        self.run_optional(spec)
            .await?
            .ok_or_else(|| PodraError::Backend {
                message: format!(
                    "failed to execute `{}`: No such file or directory",
                    program.display()
                ),
            })
    }

    async fn spawn_background(&self, spec: CommandSpec) -> Result<u32, PodraError> {
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }

        let child = cmd.spawn().map_err(|err| PodraError::Backend {
            message: format!("failed to spawn `{}`: {err}", spec.program.display()),
        })?;
        let pid = child.id().ok_or_else(|| PodraError::Backend {
            message: format!(
                "spawned `{}` exited immediately before yielding a PID",
                spec.program.display()
            ),
        })?;

        let mut children = crate::lock_unpoisoned(&self.children);
        // Opportunistically reap any previously exited children.
        children.retain(|_, existing| matches!(existing.try_wait(), Ok(None)));
        children.insert(pid, child);

        Ok(pid)
    }

    fn is_emulator_process(&self, pid: u32) -> bool {
        if !self.is_process_alive(pid) {
            return false;
        }
        if crate::lock_unpoisoned(&self.children).contains_key(&pid) {
            return true;
        }
        #[cfg(unix)]
        {
            let Ok(out) = std::process::Command::new("ps")
                .args(["-p", &pid.to_string(), "-o", "comm="])
                .output()
            else {
                return false;
            };
            if !out.status.success() {
                return false;
            }
            let comm = String::from_utf8_lossy(&out.stdout).to_ascii_lowercase();
            comm.contains("qemu") || comm.contains("emulator")
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    fn is_process_alive(&self, pid: u32) -> bool {
        if let Some(alive) = self.reap_if_owned(pid) {
            return alive;
        }
        #[cfg(unix)]
        {
            let Ok(raw_pid) = libc::pid_t::try_from(pid) else {
                return false;
            };
            if raw_pid <= 0 {
                return false;
            }
            // SAFETY: `kill(pid, 0)` does not send a signal; it probes process existence.
            let res = unsafe { libc::kill(raw_pid, 0) };
            if res == 0 {
                return true;
            }
            let err = std::io::Error::last_os_error();
            err.raw_os_error() == Some(libc::EPERM)
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            false
        }
    }

    fn signal_process(&self, pid: u32, force_kill: bool) -> Result<(), PodraError> {
        #[cfg(unix)]
        {
            let raw_pid = libc::pid_t::try_from(pid).map_err(|_| PodraError::Backend {
                message: format!("invalid process ID: {pid}"),
            })?;
            if raw_pid <= 0 {
                return Err(PodraError::Backend {
                    message: format!("refusing to signal non-positive PID: {pid}"),
                });
            }
            let sig = if force_kill {
                libc::SIGKILL
            } else {
                libc::SIGTERM
            };
            // SAFETY: `raw_pid` is strictly positive and `sig` is SIGTERM or SIGKILL.
            let res = unsafe { libc::kill(raw_pid, sig) };
            if res != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::ESRCH) {
                    return Err(PodraError::Backend {
                        message: format!("failed to signal PID {pid}: {err}"),
                    });
                }
            }
            let _ = self.reap_if_owned(pid);
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = (pid, force_kill);
            Ok(())
        }
    }
}
