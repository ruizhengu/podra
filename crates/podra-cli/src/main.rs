#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};
use podra_cli::mcp::{McpServer, McpServerConfig};
use podra_core::{
    AcquireRequest, AgentIdentity, AndroidEmulatorAdapter, AndroidEmulatorConfig,
    AndroidUsbAdapter, AndroidUsbConfig, BootstrapProgress, CompositeDeviceBackend, DaemonClient,
    DaemonServer, DeviceId, DeviceKind, DeviceSnapshot, DeviceSpec, DeviceState, DiagnosticReport,
    EulaConsent, Fleet, FleetConfig, FleetControl, HostArch, Lease, LeaseId, PodraError, ReadySdk,
    SdkBootstrap, SdkSpec, TakeoverTicket,
};
use serde::Serialize;
use tokio::sync::{mpsc, watch};

const DAEMON_REAPER_INTERVAL: Duration = Duration::from_secs(5);
const DAEMON_DEVICE_POLL_INTERVAL: Duration = Duration::from_secs(3);

#[derive(Debug, Parser)]
#[command(
    name = "podra",
    version,
    about = "Headless CLI and local daemon for the Podra mobile device fleet"
)]
struct Cli {
    /// Emit machine-readable JSON on stdout.
    #[arg(long, global = true)]
    json: bool,

    /// Override the daemon Unix domain socket path.
    #[arg(long, global = true)]
    socket: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum AbiArg {
    #[value(name = "arm64-v8a")]
    Arm64V8a,
    #[value(name = "x86_64")]
    X86_64,
}

impl AbiArg {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Arm64V8a => "arm64-v8a",
            Self::X86_64 => "x86_64",
        }
    }
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Inspect local Android SDK, Xcode/Metal, host RAM, and daemon readiness.
    Doctor,

    /// Zero-JDK Android SDK bootstrap and golden AVD synthesis.
    Bootstrap {
        /// Android API level to install.
        #[arg(long, default_value_t = 35)]
        api: u32,

        /// System image ABI (`arm64-v8a` or `x86_64`). Defaults to host architecture.
        #[arg(long, value_enum)]
        abi: Option<AbiArg>,

        /// Base AVD name to synthesize (defaults to `Podra_Pixel_9_API_<api>`).
        #[arg(long)]
        avd: Option<String>,

        /// Explicitly accept Google's official Android SDK license terms.
        #[arg(long)]
        accept_eula: bool,
    },

    /// Run the foreground Podra fleet daemon on the configured Unix domain socket.
    Daemon,

    /// Run a stateful stdio MCP server for AI coding agents (Claude Code, Codex, Cursor, Gemini).
    Mcp {
        /// Override agent display name (otherwise read from MCP `initialize.clientInfo`).
        #[arg(long)]
        agent: Option<String>,

        /// Optional worktree or task label shown in the Agent Dock (defaults to PODRA_AGENT_WORKTREE).
        #[arg(long)]
        worktree: Option<String>,
    },

    /// List managed devices, ownership state, active agent, and lease ID.
    Ps,

    /// Spawn and lease one or more ephemeral emulator clones.
    Clone {
        /// Base AVD name to clone.
        #[arg(long)]
        avd: Option<String>,

        /// Snapshot name to boot from.
        #[arg(long)]
        snapshot: Option<String>,

        /// Number of parallel clones to acquire.
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        count: u32,

        /// Lease TTL in seconds.
        #[arg(long)]
        ttl: Option<u64>,

        /// Owning agent name recorded on the lease.
        #[arg(long, default_value = "cli")]
        agent: String,
    },

    /// Release a lease (and terminate the clone if ephemeral).
    Stop {
        /// Lease ID to release.
        lease_id: String,
    },

    /// Pause an agent-owned device for exclusive human takeover.
    Takeover {
        /// Device ID to pause.
        device_id: String,
    },

    /// Hand a paused device back to its owning agent.
    Resume {
        /// Device ID to resume.
        device_id: String,
    },
}

#[derive(Debug, Serialize)]
struct StopOutput {
    released: LeaseId,
}

#[derive(Debug, Serialize)]
struct ResumeOutput {
    resumed: DeviceId,
}

#[derive(Debug, Serialize)]
struct JsonErrorEnvelope<'a> {
    error: &'a PodraError,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let json = cli.json;

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            if json {
                let envelope = JsonErrorEnvelope { error: &err };
                match serde_json::to_string_pretty(&envelope) {
                    Ok(rendered) => eprintln!("{rendered}"),
                    Err(_) => eprintln!("{{\"error\":\"{err}\"}}"),
                }
            } else {
                eprintln!("error: {err}");
            }
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), PodraError> {
    let socket_path = cli
        .socket
        .unwrap_or_else(|| FleetConfig::default().socket_path);

    match cli.command {
        Commands::Doctor => {
            let report = SdkBootstrap::with_reqwest()
                .with_socket_path(socket_path)
                .doctor();
            render_doctor(&report, cli.json)
        }
        Commands::Bootstrap {
            api,
            abi,
            avd,
            accept_eula,
        } => {
            let abi_str = abi
                .map(AbiArg::as_str)
                .unwrap_or_else(|| HostArch::current().default_android_abi())
                .to_owned();
            let avd_name = avd.unwrap_or_else(|| format!("Podra_Pixel_9_API_{api}"));
            let spec = SdkSpec {
                api_level: api,
                tag: "google_apis".to_owned(),
                abi: abi_str,
                avd_name,
            };
            let consent = if accept_eula {
                EulaConsent::AcceptCurrent
            } else {
                EulaConsent::Pending
            };

            let (tx, mut rx) = mpsc::channel(64);
            let json_mode = cli.json;
            let progress_task = tokio::spawn(async move {
                while let Some(ev) = rx.recv().await {
                    if !json_mode {
                        print_progress(&ev);
                    }
                }
            });

            let bootstrap = SdkBootstrap::with_reqwest().with_socket_path(socket_path);
            let result = bootstrap.ensure_ready(spec, consent, tx).await;
            let _ = progress_task.await;
            let ready = result?;
            render_bootstrap(&ready, cli.json)
        }
        Commands::Daemon => run_daemon(socket_path).await,
        Commands::Mcp { agent, worktree } => {
            let worktree = worktree.or_else(|| std::env::var("PODRA_AGENT_WORKTREE").ok());
            let client = DaemonClient::connect_or_spawn_default(socket_path).await?;
            let server = McpServer::new(
                Arc::new(client) as Arc<dyn FleetControl>,
                McpServerConfig {
                    agent_name_override: agent,
                    worktree,
                },
            );
            let stdin = tokio::io::BufReader::new(tokio::io::stdin());
            let stdout = tokio::io::stdout();
            server.serve(stdin, stdout).await
        }
        Commands::Ps => {
            let client = DaemonClient::connect_or_spawn_default(socket_path).await?;
            let devices = client.list_devices().await?;
            render_ps(&devices, cli.json)
        }
        Commands::Clone {
            avd,
            snapshot,
            count,
            ttl,
            agent,
        } => {
            let client = DaemonClient::connect_or_spawn_default(socket_path).await?;
            let mut leases = Vec::with_capacity(count as usize);
            let ttl_ms = ttl.map(|secs| secs.saturating_mul(1000));

            for _ in 0..count {
                let req = AcquireRequest {
                    agent: AgentIdentity::new(agent.clone()),
                    spec: DeviceSpec {
                        kind: Some(DeviceKind::AndroidEmulator),
                        avd_name: avd.clone(),
                        api_level: None,
                        snapshot_name: snapshot.clone(),
                    },
                    ephemeral: true,
                    ttl_ms,
                };
                match client.acquire(req).await {
                    Ok(lease) => leases.push(lease),
                    Err(err) => {
                        for acquired in leases {
                            let _ = client.release(&acquired.id).await;
                        }
                        return Err(err);
                    }
                }
            }
            render_leases(&leases, cli.json)
        }
        Commands::Stop { lease_id } => {
            let client = DaemonClient::connect_or_spawn_default(socket_path).await?;
            let id = LeaseId::new(lease_id);
            client.release(&id).await?;
            render_stop(&id, cli.json)
        }
        Commands::Takeover { device_id } => {
            let client = DaemonClient::connect_or_spawn_default(socket_path).await?;
            let ticket = client.pause_for_human(&DeviceId::new(device_id)).await?;
            render_takeover(&ticket, cli.json)
        }
        Commands::Resume { device_id } => {
            let client = DaemonClient::connect_or_spawn_default(socket_path).await?;
            let id = DeviceId::new(device_id);
            client.resume_agent(&id).await?;
            render_resume(&id, cli.json)
        }
    }
}

async fn run_daemon(socket_path: PathBuf) -> Result<(), PodraError> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .try_init();

    let doctor = SdkBootstrap::with_reqwest()
        .with_socket_path(socket_path.clone())
        .doctor();

    let mut emu_cfg = AndroidEmulatorConfig::default();
    if let Some(sdk_root) = doctor.effective_sdk_root {
        emu_cfg.sdk_root = Some(sdk_root);
    }
    if let Some(emu_bin) = doctor.emulator_binary {
        emu_cfg.emulator_bin = emu_bin;
    }
    if let Some(ref adb_bin) = doctor.adb_binary {
        emu_cfg.adb_bin = adb_bin.clone();
    }

    let mut usb_cfg = AndroidUsbConfig::default();
    if let Some(adb_bin) = doctor.adb_binary {
        usb_cfg.adb_bin = adb_bin;
    }

    let emulator_adapter = Arc::new(AndroidEmulatorAdapter::new(emu_cfg));
    match emulator_adapter.sweep_orphans().await {
        Ok(report) => {
            if !report.terminated_pids.is_empty() || !report.removed_locks.is_empty() {
                tracing::info!(
                    terminated_pids = ?report.terminated_pids,
                    removed_locks = report.removed_locks.len(),
                    "swept orphaned emulator processes and stale locks"
                );
            }
        }
        Err(err) => {
            tracing::warn!(error = %err, "startup orphan sweep encountered an error");
        }
    }

    let usb_adapter = Arc::new(AndroidUsbAdapter::new(usb_cfg));
    let backend = Arc::new(
        CompositeDeviceBackend::new()
            .with_backend(DeviceKind::AndroidEmulator, emulator_adapter)
            .with_backend(DeviceKind::AndroidUsb, usb_adapter),
    );

    let config = FleetConfig {
        socket_path: socket_path.clone(),
        ..FleetConfig::default()
    };
    let fleet = Arc::new(Fleet::new(backend, config));

    if let Err(err) = fleet.refresh_devices().await {
        tracing::warn!(
            error = %err,
            "initial device discovery skipped (ADB may not be installed yet)"
        );
    }

    let shutdown_signals = ShutdownSignals::install();

    let server = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reaper_task = fleet.spawn_ttl_reaper(DAEMON_REAPER_INTERVAL, shutdown_rx.clone());
    let device_poller_task =
        fleet.spawn_device_poller(DAEMON_DEVICE_POLL_INTERVAL, shutdown_rx.clone());

    tracing::info!(socket = %socket_path.display(), "podra daemon listening");

    let serve_task = tokio::spawn(server.serve(shutdown_rx));
    shutdown_signals.wait().await;
    tracing::info!("shutdown signal received; stopping podra daemon");
    let _ = shutdown_tx.send(true);

    let serve_res = serve_task.await.map_err(|err| PodraError::Transport {
        message: format!("daemon server task failed: {err}"),
    })?;
    let _ = reaper_task.await;
    let _ = device_poller_task.await;
    serve_res
}

struct ShutdownSignals {
    #[cfg(unix)]
    sigterm: Option<tokio::signal::unix::Signal>,
}

impl ShutdownSignals {
    fn install() -> Self {
        Self {
            #[cfg(unix)]
            sigterm: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok(),
        }
    }

    async fn wait(self) {
        #[cfg(unix)]
        if let Some(mut sigterm) = self.sigterm {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn print_json<T: Serialize>(value: &T) -> Result<(), PodraError> {
    let rendered = serde_json::to_string_pretty(value).map_err(|err| PodraError::Protocol {
        message: format!("failed to serialize CLI JSON output: {err}"),
    })?;
    println!("{rendered}");
    Ok(())
}

fn render_doctor(report: &DiagnosticReport, json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(report);
    }
    println!(
        "Podra Doctor: {}",
        if report.ready {
            "READY"
        } else {
            "ACTION REQUIRED"
        }
    );
    println!(
        "  SDK root:      {}",
        report
            .effective_sdk_root
            .as_ref()
            .map_or_else(|| "not found".to_owned(), |p| p.display().to_string())
    );
    println!(
        "  Emulator:      {}",
        report
            .emulator_binary
            .as_ref()
            .map_or_else(|| "missing".to_owned(), |p| p.display().to_string())
    );
    println!(
        "  ADB:           {}",
        report
            .adb_binary
            .as_ref()
            .map_or_else(|| "missing".to_owned(), |p| p.display().to_string())
    );
    println!(
        "  Xcode/Metal:   {}",
        if report.xcode_ready { "ok" } else { "missing" }
    );
    println!(
        "  Available RAM: {} MiB (min {} MiB)",
        report.available_ram_bytes / (1024 * 1024),
        report.recommended_min_ram_bytes / (1024 * 1024)
    );
    println!(
        "  Daemon:        {} ({})",
        if report.daemon_running {
            "running"
        } else {
            "stopped"
        },
        report.daemon_socket_path.display()
    );
    if !report.issues.is_empty() {
        println!("Issues:");
        for issue in &report.issues {
            println!("  - {issue}");
        }
    }
    Ok(())
}

fn render_bootstrap(ready: &ReadySdk, json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(ready);
    }
    println!(
        "Android SDK ready ({})",
        if ready.adopted_existing {
            "adopted existing"
        } else {
            "installed"
        }
    );
    println!("  SDK root:     {}", ready.sdk_root.display());
    println!("  Emulator:     {}", ready.emulator_bin.display());
    println!("  ADB:          {}", ready.adb_bin.display());
    println!("  System image: {}", ready.system_image_dir.display());
    println!(
        "  AVD:          {} (API {}, {})",
        ready.avd_name, ready.api_level, ready.abi
    );
    Ok(())
}

fn render_ps(devices: &[DeviceSnapshot], json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(&devices);
    }
    if devices.is_empty() {
        println!("No devices in fleet.");
        return Ok(());
    }
    println!(
        "{:<18} {:<16} {:<16} {:<14} {:<16} LEASE ID",
        "DEVICE ID", "KIND", "SERIAL", "STATE", "AGENT"
    );
    for dev in devices {
        let kind = match dev.kind {
            DeviceKind::AndroidEmulator => "android_emu",
            DeviceKind::AndroidUsb => "android_usb",
            DeviceKind::IosSimulator => "ios_sim",
        };
        let (state, agent, lease) = match &dev.state {
            DeviceState::Idle => ("idle", "-", "-"),
            DeviceState::AgentBound {
                lease_id, agent, ..
            } => ("agent_bound", agent.name.as_str(), lease_id.as_str()),
            DeviceState::HumanTakeover {
                paused_lease_id,
                agent,
                ..
            } => (
                "human_takeover",
                agent.name.as_str(),
                paused_lease_id.as_str(),
            ),
        };
        println!(
            "{:<18} {:<16} {:<16} {:<14} {:<16} {}",
            dev.id, kind, dev.serial, state, agent, lease
        );
    }
    Ok(())
}

fn render_leases(leases: &[Lease], json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(&leases);
    }
    for lease in leases {
        println!(
            "Acquired {} ({}) -> lease {} for agent `{}`",
            lease.device_id, lease.serial, lease.id, lease.agent.name
        );
    }
    Ok(())
}

fn render_stop(lease_id: &LeaseId, json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(&StopOutput {
            released: lease_id.clone(),
        });
    }
    println!("Released lease {lease_id}");
    Ok(())
}

fn render_takeover(ticket: &TakeoverTicket, json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(ticket);
    }
    println!(
        "Human takeover active on {} (paused lease {} owned by `{}`)",
        ticket.device_id, ticket.paused_lease_id, ticket.agent.name
    );
    Ok(())
}

fn render_resume(device_id: &DeviceId, json: bool) -> Result<(), PodraError> {
    if json {
        return print_json(&ResumeOutput {
            resumed: device_id.clone(),
        });
    }
    println!("Resumed agent control on {device_id}");
    Ok(())
}

fn print_progress(ev: &BootstrapProgress) {
    match ev {
        BootstrapProgress::CheckingExistingSdk => eprintln!("Checking existing Android SDK..."),
        BootstrapProgress::AdoptedExistingSdk { sdk_root } => {
            eprintln!("Adopting existing SDK at {}", sdk_root.display());
        }
        BootstrapProgress::FetchingManifest { name, .. } => {
            eprintln!("Fetching manifest {name}...");
        }
        BootstrapProgress::DownloadingComponent {
            component,
            downloaded_bytes,
            total_bytes,
        } => {
            if let Some(total) = total_bytes {
                eprintln!(
                    "Downloading {component}: {}/{} KiB",
                    downloaded_bytes / 1024,
                    total / 1024
                );
            } else {
                eprintln!("Downloading {component}: {} KiB", downloaded_bytes / 1024);
            }
        }
        BootstrapProgress::VerifyingChecksum {
            component,
            algorithm,
        } => {
            eprintln!("Verifying {algorithm} checksum for {component}...");
        }
        BootstrapProgress::ExtractingComponent { component } => {
            eprintln!("Extracting {component}...");
        }
        BootstrapProgress::SynthesizingAvd { avd_name, .. } => {
            eprintln!("Synthesizing AVD `{avd_name}`...");
        }
        BootstrapProgress::Ready { avd_name, .. } => {
            eprintln!("Bootstrap complete (AVD `{avd_name}`).");
        }
    }
}
