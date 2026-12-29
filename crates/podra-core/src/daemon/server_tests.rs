use std::future::Future;
use std::os::unix::net::UnixListener as StdUnixListener;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::config::FleetConfig;
use crate::daemon::DaemonClient;
use crate::daemon::auth::{AuthToken, ClientRole};
use crate::daemon::protocol::MAX_FRAME_BYTES;
use crate::fleet::Fleet;
use crate::testing::{FakeDeviceBackend, FakeMemoryProbe};
use crate::types::{
    AcquireRequest, AgentIdentity, DeviceKind, DeviceOp, DeviceOpResult, DeviceSnapshot,
    DeviceSpec, FleetEvent, Lease, SnapshotInfo, SnapshotOp, TakeoverTicket, Target, now_epoch_ms,
};

const GIB: u64 = 1024 * 1024 * 1024;
/// The retry policy `docs/ARCHITECTURE.md` promises for an undeliverable response: three
/// attempts while the connection is still open, then up to five in the background. Written as
/// plain numbers on purpose, so that changing the policy is a deliberate edit here too.
const INLINE_ATTEMPTS: usize = 3;
const BACKGROUND_ATTEMPTS: usize = 5;
const RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// Default-forwarding trait for test wrappers so each test only overrides the methods it hooks.
#[async_trait]
trait DelegatingFleetControl: Send + Sync {
    fn inner(&self) -> &dyn FleetControl;

    async fn spawn_idle_device(&self, spec: DeviceSpec) -> Result<DeviceSnapshot, PodraError> {
        self.inner().spawn_idle_device(spec).await
    }
    async fn stop_idle_device(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.inner().stop_idle_device(device_id).await
    }
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        self.inner().list_devices().await
    }
    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        self.inner().acquire(req).await
    }
    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.inner().release(lease_id).await
    }
    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.inner().force_release(lease_id).await
    }
    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        self.inner().bind_agent(agent, device_id).await
    }
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        self.inner().pause_for_human(device_id).await
    }
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.inner().resume_agent(device_id).await
    }
    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError> {
        self.inner()
            .resume_takeover(device_id, takeover_id, mode)
            .await
    }
    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        self.inner().snapshot(target, op).await
    }
    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        self.inner().exec(target, op).await
    }
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        self.inner().subscribe().await
    }
}

struct WrappedFleet<T>(T);

#[async_trait]
impl<T: DelegatingFleetControl> FleetControl for WrappedFleet<T> {
    async fn spawn_idle_device(&self, spec: DeviceSpec) -> Result<DeviceSnapshot, PodraError> {
        self.0.spawn_idle_device(spec).await
    }
    async fn stop_idle_device(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.0.stop_idle_device(device_id).await
    }
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        self.0.list_devices().await
    }
    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        self.0.acquire(req).await
    }
    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.0.release(lease_id).await
    }
    async fn force_release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        self.0.force_release(lease_id).await
    }
    async fn bind_agent(
        &self,
        agent: AgentIdentity,
        device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        self.0.bind_agent(agent, device_id).await
    }
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        self.0.pause_for_human(device_id).await
    }
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        self.0.resume_agent(device_id).await
    }
    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        takeover_id: u64,
        mode: ResumeMode,
    ) -> Result<(), PodraError> {
        self.0.resume_takeover(device_id, takeover_id, mode).await
    }
    async fn snapshot(&self, target: Target, op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        self.0.snapshot(target, op).await
    }
    async fn exec(&self, target: Target, op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        self.0.exec(target, op).await
    }
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        self.0.subscribe().await
    }
}

/// Empty stub [`FleetControl`] used as `inner()` by synthetic-lease test wrappers.
struct NoopFleet;

static NOOP_FLEET: NoopFleet = NoopFleet;

#[async_trait]
impl FleetControl for NoopFleet {
    async fn spawn_idle_device(&self, _spec: DeviceSpec) -> Result<DeviceSnapshot, PodraError> {
        Err(PodraError::NoAvailableDevice)
    }
    async fn stop_idle_device(&self, _device_id: &DeviceId) -> Result<(), PodraError> {
        Ok(())
    }
    async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
        Ok(Vec::new())
    }
    async fn acquire(&self, _req: AcquireRequest) -> Result<Lease, PodraError> {
        Err(PodraError::NoAvailableDevice)
    }
    async fn release(&self, _lease_id: &LeaseId) -> Result<(), PodraError> {
        Ok(())
    }
    async fn force_release(&self, _lease_id: &LeaseId) -> Result<(), PodraError> {
        Ok(())
    }
    async fn bind_agent(
        &self,
        _agent: AgentIdentity,
        _device_id: &DeviceId,
    ) -> Result<Lease, PodraError> {
        Err(PodraError::NoAvailableDevice)
    }
    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        Err(PodraError::DeviceNotFound {
            device_id: device_id.clone(),
        })
    }
    async fn resume_agent(&self, device_id: &DeviceId) -> Result<(), PodraError> {
        Err(PodraError::DeviceNotFound {
            device_id: device_id.clone(),
        })
    }
    async fn resume_takeover(
        &self,
        device_id: &DeviceId,
        _takeover_id: u64,
        _mode: ResumeMode,
    ) -> Result<(), PodraError> {
        Err(PodraError::DeviceNotFound {
            device_id: device_id.clone(),
        })
    }
    async fn snapshot(&self, _target: Target, _op: SnapshotOp) -> Result<SnapshotInfo, PodraError> {
        Err(PodraError::NoAvailableDevice)
    }
    async fn exec(&self, _target: Target, _op: DeviceOp) -> Result<DeviceOpResult, PodraError> {
        Err(PodraError::NoAvailableDevice)
    }
    async fn subscribe(&self) -> Result<broadcast::Receiver<FleetEvent>, PodraError> {
        let (_tx, rx) = broadcast::channel(16);
        Ok(rx)
    }
}

fn spawn_test_daemon(config: FleetConfig) -> (tempfile::TempDir, PathBuf, DaemonHandle) {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("daemon.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let probe = FakeMemoryProbe::new(16 * GIB);
    backend.link_memory_probe(probe.clone(), config.clone_ram_estimate_bytes);
    let fleet = Arc::new(Fleet::with_memory_probe(backend, config, Arc::new(probe)));
    let handle = DaemonServer::bind(socket_path.clone(), fleet)
        .expect("DaemonServer::bind failed")
        .spawn();
    (temp_dir, socket_path, handle)
}

#[tokio::test]
async fn daemon_handles_malformed_and_oversized_frames_without_crashing() {
    let (_dir, socket_path, handle) = spawn_test_daemon(FleetConfig::default());

    // 1. Malformed JSON returns a structured PodraError::Protocol response.
    {
        let stream = UnixStream::connect(&socket_path)
            .await
            .expect("connect failed");
        let (read_half, mut write_half) = stream.into_split();
        write_half
            .write_all(b"{not-valid-json\n")
            .await
            .expect("write failed");
        write_half.flush().await.expect("flush failed");

        let mut reader = BufReader::new(read_half);
        let resp = read_frame::<_, DaemonResponse>(&mut reader)
            .await
            .expect("read_frame failed")
            .expect("expected protocol error response");
        assert!(matches!(
            resp,
            DaemonResponse::Err {
                error: PodraError::Protocol { .. }
            }
        ));
    }

    // 2. Oversized frame (> MAX_FRAME_BYTES) returns PodraError::Protocol without crashing daemon.
    {
        let stream = UnixStream::connect(&socket_path)
            .await
            .expect("connect failed");
        let (read_half, mut write_half) = stream.into_split();
        let oversized = vec![b'a'; MAX_FRAME_BYTES + 16];
        let _ = write_half.write_all(&oversized).await;
        let _ = write_half.write_all(b"\n").await;
        let _ = write_half.flush().await;

        let mut reader = BufReader::new(read_half);
        let resp = read_frame::<_, DaemonResponse>(&mut reader)
            .await
            .expect("read_frame failed")
            .expect("expected protocol error response for oversized frame");
        assert!(matches!(
            resp,
            DaemonResponse::Err {
                error: PodraError::Protocol { .. }
            }
        ));
    }

    // 3. Daemon remains completely healthy for normal clients afterward.
    let devices = DaemonClient::new(socket_path)
        .list_devices()
        .await
        .expect("daemon should remain healthy after malformed/oversized frames");
    assert!(devices.is_empty());

    handle.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn daemon_event_subscription_recovers_from_lagged_stream() {
    let config = FleetConfig {
        event_channel_capacity: 16,
        ..Default::default()
    };
    let (_dir, socket_path, handle) = spawn_test_daemon(config);
    let client = DaemonClient::new(socket_path.clone()).with_event_channel_capacity(16);

    // Raw socket subscriber that intentionally stops reading so the kernel socket buffer
    // backpressures the server and forces `broadcast::RecvError::Lagged` on the server side.
    let raw_stream = UnixStream::connect(&socket_path)
        .await
        .expect("raw connect failed");
    let (raw_read, mut raw_write) = raw_stream.into_split();
    let mut raw_reader = BufReader::new(raw_read);
    write_frame(&mut raw_write, &DaemonRequest::Subscribe)
        .await
        .expect("raw subscribe write failed");
    let raw_ack = read_frame::<_, DaemonResponse>(&mut raw_reader)
        .await
        .expect("raw ack read failed")
        .expect("expected raw ack");
    assert!(matches!(
        raw_ack,
        DaemonResponse::Ok {
            payload: DaemonResult::Subscribed
        }
    ));

    let mut rx = client.subscribe().await.expect("subscribe failed");
    let lease = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire failed");

    // Emit a burst large enough to overflow both the 16-slot broadcast channel and the socket buffer.
    for _ in 0..80 {
        client
            .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
            .await
            .expect("exec failed");
    }

    // Emit a sentinel operation after the burst and verify both subscribers recover and receive it.
    client
        .exec(
            Target::Lease(lease.id.clone()),
            DeviceOp::OpenDeepLink {
                uri: "podra://after-lag".to_owned(),
            },
        )
        .await
        .expect("sentinel exec failed");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut saw_raw_lagged = false;
    let mut saw_raw_sentinel = false;
    while !saw_raw_sentinel {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out draining raw lagged subscriber (saw_raw_lagged={saw_raw_lagged})"
        );
        let frame = tokio::time::timeout(
            remaining,
            read_frame::<_, EventStreamFrame>(&mut raw_reader),
        )
        .await
        .expect("timed out reading raw frame")
        .expect("raw frame error")
        .expect("raw stream closed early");
        match frame {
            EventStreamFrame::Lagged { skipped } if skipped > 0 => {
                saw_raw_lagged = true;
            }
            EventStreamFrame::Lagged { .. } => {}
            EventStreamFrame::Event { event } => {
                if matches!(
                    event.kind,
                    FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                    if action == "open_deep_link"
                ) {
                    saw_raw_sentinel = true;
                }
            }
        }
    }
    assert!(
        saw_raw_lagged,
        "expected server to emit EventStreamFrame::Lagged under backpressure"
    );

    let mut saw_sentinel = false;
    let mut saw_closed_for_resync = false;
    while !saw_sentinel && !saw_closed_for_resync {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for post-lag event or resync close over daemon subscription"
        );
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Ok(ev)) => {
                if matches!(
                    ev.kind,
                    FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                    if action == "open_deep_link"
                ) {
                    saw_sentinel = true;
                }
            }
            Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                // Server-side lag closes the client stream so callers can reconnect & resync.
                saw_closed_for_resync = true;
            }
            Err(_) => panic!("timed out waiting for post-lag event"),
        }
    }
    if saw_closed_for_resync {
        let mut reconnected = client.subscribe().await.expect("resync subscribe failed");
        client
            .exec(
                Target::Lease(lease.id.clone()),
                DeviceOp::OpenDeepLink {
                    uri: "podra://after-resync".to_owned(),
                },
            )
            .await
            .expect("post-resync exec failed");
        let ev = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(ev) = reconnected.recv().await
                    && matches!(
                        ev.kind,
                        FleetEventKind::AgentActionFinished { ref action, succeeded: true, .. }
                        if action == "open_deep_link"
                    )
                {
                    break ev;
                }
            }
        })
        .await
        .expect("timed out waiting for event on reconnected subscription");
        assert!(ev.seq > 0);
    }

    handle.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn daemon_bind_refuses_to_unlink_socket_on_permission_denied() {
    if current_euid() == 0 {
        // Root bypasses 000 socket permissions, so skip this assertion when running as root.
        return;
    }

    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("restricted.sock");
    let _live_listener = bind_mock_listener(&socket_path, 0o000);
    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));

    let bind_res = DaemonServer::bind(socket_path.clone(), fleet);
    assert!(
        matches!(bind_res, Err(PodraError::Transport { .. })),
        "expected Transport error when probing restricted socket"
    );
    assert!(
        std::fs::symlink_metadata(&socket_path).is_ok(),
        "restricted socket must NOT be unlinked when connect fails with PermissionDenied"
    );

    let _ = std::fs::set_permissions(&socket_path, Permissions::from_mode(0o600));
}

#[tokio::test]
async fn daemon_bind_rejects_symlink_lockfile() {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("symlink-lock.sock");
    let target_file = temp_dir.path().join("target.txt");
    std::fs::write(&target_file, b"keep").expect("write target");
    std::os::unix::fs::symlink(&target_file, lock_file_path(&socket_path))
        .expect("create symlink lockfile");

    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));
    let err = DaemonServer::bind(socket_path, fleet)
        .err()
        .expect("symlink lockfile must be rejected");
    assert!(matches!(err, PodraError::Transport { .. }));
}

#[tokio::test]
async fn daemon_compensates_lease_when_client_disconnects_before_reading_response() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("disconnect-compensate.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let handle = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind failed")
    .spawn();

    commit_undeliverable_lease(&backend, &socket_path, None).await;

    wait_until(
        "server compensates lease after client disconnects before reading response",
        || async { !backend.terminated_devices().is_empty() && fleet_is_empty(&fleet).await },
    )
    .await;

    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn daemon_bind_sets_owner_only_permissions_and_preserves_replaced_socket() {
    let temp_dir = tempfile::tempdir().expect("failed to create tempdir");
    let socket_path = temp_dir.path().join("private").join("daemon.sock");
    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));

    let server = DaemonServer::bind(socket_path.clone(), fleet).expect("bind failed");
    let dir_mode = std::fs::symlink_metadata(socket_path.parent().expect("parent"))
        .expect("parent meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(dir_mode, 0o700, "newly created socket dir must be 0o700");

    let sock_mode = std::fs::symlink_metadata(&socket_path)
        .expect("socket meta")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(sock_mode, 0o600, "bound Unix socket must be 0o600");

    // Even if an external actor replaces the pathname with a new socket inode,
    // dropping the old server must NOT unlink the replacement socket.
    std::fs::remove_file(&socket_path).expect("remove original socket");
    let _replacement =
        StdUnixListener::bind(&socket_path).expect("bind replacement listener failed");
    drop(server);
    assert!(
        std::fs::symlink_metadata(&socket_path).is_ok(),
        "old SocketCleanupGuard must not unlink a replaced socket inode"
    );
}

struct OversizedLeaseFleet {
    released: Arc<StdMutex<Vec<LeaseId>>>,
}

#[async_trait]
impl DelegatingFleetControl for OversizedLeaseFleet {
    fn inner(&self) -> &dyn FleetControl {
        &NOOP_FLEET
    }

    async fn acquire(&self, _req: AcquireRequest) -> Result<Lease, PodraError> {
        Ok(Lease {
            id: LeaseId::new("oversized-lease-1"),
            device_id: DeviceId::new("emu-1"),
            serial: "emulator-5554".to_owned(),
            kind: DeviceKind::AndroidEmulator,
            agent: AgentIdentity::new("x".repeat(MAX_FRAME_BYTES)),
            ephemeral: true,
            acquired_at_ms: 1,
            expires_at_ms: 2,
        })
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        crate::lock_unpoisoned(&self.released).push(lease_id.clone());
        Ok(())
    }
}

#[tokio::test]
async fn daemon_compensates_and_returns_protocol_error_when_lease_response_exceeds_frame_limit() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("oversized.sock");
    let released = Arc::new(StdMutex::new(Vec::new()));
    let fleet = Arc::new(WrappedFleet(OversizedLeaseFleet {
        released: Arc::clone(&released),
    }));
    let handle = DaemonServer::bind(socket_path.clone(), fleet)
        .expect("bind failed")
        .spawn();

    let client = DaemonClient::new(socket_path);
    let err = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("small")))
        .await
        .expect_err("oversized lease response must fail with Protocol error");
    assert!(
        matches!(err, PodraError::Protocol { .. }),
        "expected Protocol error, got {err:?}"
    );
    let released_ids = crate::lock_unpoisoned(&released).clone();
    assert_eq!(released_ids, vec![LeaseId::new("oversized-lease-1")]);

    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn daemon_client_closes_subscription_on_server_lagged_frame() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("mock-lag.sock");
    let listener = bind_mock_listener(&socket_path, 0o600);

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        reader.read_line(&mut line).await.expect("read subscribe");
        write_frame(
            &mut write_half,
            &DaemonResponse::Ok {
                payload: DaemonResult::Subscribed,
            },
        )
        .await
        .expect("write ack");
        write_frame(&mut write_half, &EventStreamFrame::Lagged { skipped: 5 })
            .await
            .expect("write lagged");
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let client = DaemonClient::new(socket_path);
    let mut rx = client.subscribe().await.expect("subscribe failed");
    let recv_res = tokio::time::timeout(Duration::from_millis(500), rx.recv())
        .await
        .expect("client must surface server-side Lagged frame promptly");
    assert_eq!(recv_res, Err(broadcast::error::RecvError::Closed));
    server_task.abort();
}

#[tokio::test]
async fn daemon_client_closes_socket_when_receivers_drop_mid_partial_frame() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("mock-partial.sock");
    let listener = bind_mock_listener(&socket_path, 0o600);

    let server_task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let (mut read_half, mut write_half) = stream.into_split();
        let mut req_buf = [0u8; 64];
        let _ = read_half.read(&mut req_buf).await;
        write_frame(
            &mut write_half,
            &DaemonResponse::Ok {
                payload: DaemonResult::Subscribed,
            },
        )
        .await
        .expect("write ack");
        // Send a partial frame prefix with no newline terminator.
        write_half
            .write_all(b"{\"frame\":")
            .await
            .expect("write partial prefix");
        write_half.flush().await.expect("flush partial prefix");
        let mut eof_buf = [0u8; 16];
        let bytes = read_half.read(&mut eof_buf).await.expect("read eof");
        assert_eq!(bytes, 0, "expected client to close socket on receiver drop");
    });

    let client = DaemonClient::new(socket_path);
    let rx = client.subscribe().await.expect("subscribe failed");
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(rx);

    tokio::time::timeout(Duration::from_secs(1), server_task)
        .await
        .expect("client must close socket even mid-partial-frame when all receivers drop")
        .expect("server task panicked");
}

fn new_test_fleet(backend: Arc<FakeDeviceBackend>) -> Arc<Fleet<FakeDeviceBackend>> {
    Arc::new(Fleet::with_memory_probe(
        backend,
        FleetConfig::default(),
        Arc::new(FakeMemoryProbe::new(16 * GIB)),
    ))
}

/// Binds a raw listener that stands in for a socket sitting at the daemon's pathname, so
/// tests can check what `DaemonClient` does before it sends anything.
fn bind_mock_listener(path: &Path, mode: u32) -> UnixListener {
    let listener = UnixListener::bind(path).expect("bind mock listener");
    std::fs::set_permissions(path, Permissions::from_mode(mode)).expect("chmod mock listener");
    listener
}

/// A new private directory under `/tmp` when `/tmp` is the root-owned sticky directory that
/// shared systems provide, else `None` so that a test can skip that case.
fn private_dir_under_sticky_tmp() -> Option<tempfile::TempDir> {
    let meta = std::fs::metadata("/tmp").ok()?;
    let shared_but_protected = meta.uid() == 0 && meta.permissions().mode() & 0o1002 == 0o1002;
    shared_but_protected.then(|| {
        tempfile::Builder::new()
            .prefix("podra-")
            .tempdir_in("/tmp")
            .expect("tempdir in /tmp")
    })
}

/// Polls `condition` until it holds, failing with `what` after a few seconds.
async fn wait_until<F, Fut>(what: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !condition().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Commits an ephemeral lease on the server whose response can never be delivered: the client
/// disconnects while the clone is still spawning, before the lease even exists.
async fn commit_undeliverable_lease(
    backend: &FakeDeviceBackend,
    socket_path: &Path,
    ttl_ms: Option<u64>,
) {
    let spawn_gate = backend.arm_spawn_gate();
    let mut stream = UnixStream::connect(socket_path).await.expect("connect");
    write_frame(
        &mut stream,
        &DaemonRequest::Acquire(AcquireRequest {
            agent: AgentIdentity::new("ephemeral"),
            spec: DeviceSpec::default(),
            ephemeral: true,
            ttl_ms,
        }),
    )
    .await
    .expect("write acquire");
    tokio::time::timeout(Duration::from_secs(2), spawn_gate.wait_entered())
        .await
        .expect("acquire did not reach the backend");
    drop(stream);
    spawn_gate.release();
}

fn terminate_failure() -> PodraError {
    PodraError::Backend {
        message: "emulator process did not exit".to_owned(),
    }
}

async fn fleet_is_empty(fleet: &Fleet<FakeDeviceBackend>) -> bool {
    fleet
        .list_devices()
        .await
        .map(|devices| devices.is_empty())
        .unwrap_or(false)
}

#[tokio::test]
async fn daemon_bind_refuses_socket_paths_other_users_could_replace() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let fleet = || new_test_fleet(Arc::new(FakeDeviceBackend::new()));

    // A parent writable by another user lets them unlink the daemon's socket and bind their own.
    for mode in [0o770, 0o707, 0o777] {
        let dir = temp_dir.path().join(format!("shared-{mode:o}"));
        std::fs::create_dir(&dir).expect("mkdir");
        std::fs::set_permissions(&dir, Permissions::from_mode(mode)).expect("chmod");
        let sock = dir.join("daemon.sock");
        let err = DaemonServer::bind(sock.clone(), fleet())
            .err()
            .unwrap_or_else(|| panic!("bind must refuse a parent dir with mode {mode:o}"));
        assert!(
            matches!(err, PodraError::Transport { .. }),
            "{mode:o}: {err:?}"
        );
        assert!(
            !sock.exists() && !lock_file_path(&sock).exists(),
            "a refused bind must not leave a socket or lockfile behind"
        );
    }

    // A private directory created *inside* a shared one is still replaceable: whoever writes
    // to the shared parent can rename the new directory out of the way.
    let shared_parent = temp_dir.path().join("shared-parent");
    std::fs::create_dir(&shared_parent).expect("mkdir");
    std::fs::set_permissions(&shared_parent, Permissions::from_mode(0o777)).expect("chmod");
    let nested = shared_parent.join("podra");
    let err = DaemonServer::bind(nested.join("daemon.sock"), fleet())
        .err()
        .expect("bind must refuse a private dir nested under a shared one");
    assert!(matches!(err, PodraError::Transport { .. }), "{err:?}");

    // A symlink inside a shared writable directory pointing at a private directory is also
    // replaceable along the named path even though the resolved target is private.
    let private_target = temp_dir.path().join("private-target");
    std::fs::create_dir(&private_target).expect("mkdir private-target");
    std::fs::set_permissions(&private_target, Permissions::from_mode(0o700)).expect("chmod");
    let alias = shared_parent.join("alias");
    std::os::unix::fs::symlink(&private_target, &alias).expect("symlink alias");
    let err = DaemonServer::bind(alias.join("daemon.sock"), fleet())
        .err()
        .expect("bind must refuse a symlink inside a shared writable directory");
    assert!(matches!(err, PodraError::Transport { .. }), "{err:?}");

    // A directory that merely exists keeps working (for example a `~/.podra` created by
    // another tool with the default umask).
    let existing = temp_dir.path().join("existing");
    std::fs::create_dir(&existing).expect("mkdir");
    std::fs::set_permissions(&existing, Permissions::from_mode(0o755)).expect("chmod");
    drop(
        DaemonServer::bind(existing.join("daemon.sock"), fleet())
            .expect("bind into an existing private directory"),
    );

    // A root-owned sticky directory such as `/tmp` is shared but protected: other users
    // cannot rename or remove entries they do not own.
    if let Some(sticky_dir) = private_dir_under_sticky_tmp() {
        drop(
            DaemonServer::bind(sticky_dir.path().join("daemon.sock"), fleet())
                .expect("bind under a root-owned sticky directory"),
        );
    }
}

#[tokio::test]
async fn daemon_client_refuses_socket_paths_it_cannot_attribute_to_the_daemon() {
    let temp_dir = tempfile::tempdir().expect("tempdir");

    // A daemon-looking socket that the client must never reach through an indirection.
    let genuine = temp_dir.path().join("genuine.sock");
    let genuine_listener = bind_mock_listener(&genuine, 0o600);
    let via_symlink = temp_dir.path().join("symlink.sock");
    std::os::unix::fs::symlink("genuine.sock", &via_symlink).expect("create symlink");

    // Owner-only permissions, so that the permission check cannot be what refuses it. The
    // OS would also refuse to connect to a regular file, with the same error, so this case
    // pins the outcome rather than which check produces it.
    let regular_file = temp_dir.path().join("regular.sock");
    std::fs::write(&regular_file, b"not a socket").expect("write file");
    std::fs::set_permissions(&regular_file, Permissions::from_mode(0o600)).expect("chmod");

    let group_readable = temp_dir.path().join("group-readable.sock");
    let group_readable_listener = bind_mock_listener(&group_readable, 0o640);

    let shared = temp_dir.path().join("shared");
    std::fs::create_dir(&shared).expect("mkdir");
    std::fs::set_permissions(&shared, Permissions::from_mode(0o777)).expect("chmod");
    let in_shared_dir = shared.join("daemon.sock");
    let shared_dir_listener = bind_mock_listener(&in_shared_dir, 0o600);

    // Private, but nested in a shared directory that anyone can rename out of the way.
    let nested = shared.join("podra");
    std::fs::create_dir(&nested).expect("mkdir");
    let in_nested_dir = nested.join("daemon.sock");
    let nested_dir_listener = bind_mock_listener(&in_nested_dir, 0o600);

    // Private socket reached through a symlink living inside a shared writable directory.
    let private_target = temp_dir.path().join("private-target");
    std::fs::create_dir(&private_target).expect("mkdir private-target");
    std::fs::set_permissions(&private_target, Permissions::from_mode(0o700)).expect("chmod");
    let target_sock = private_target.join("daemon.sock");
    let alias_listener = bind_mock_listener(&target_sock, 0o600);
    let shared_alias = shared.join("alias");
    std::os::unix::fs::symlink(&private_target, &shared_alias).expect("symlink alias");
    let via_shared_alias = shared_alias.join("daemon.sock");

    // A client that skipped one of these checks would reach the mock listener behind it and
    // then wait indefinitely for a reply, so every refusal is bounded in time.
    for path in [
        &via_symlink,
        &regular_file,
        &group_readable,
        &in_shared_dir,
        &in_nested_dir,
        &via_shared_alias,
    ] {
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            DaemonClient::new(path.clone()).list_devices(),
        )
        .await;
        let err = match outcome {
            Err(_elapsed) => panic!(
                "client did not refuse {} promptly: it connected to it instead",
                path.display()
            ),
            Ok(Ok(devices)) => panic!(
                "client must refuse {}, got a successful reply: {devices:?}",
                path.display()
            ),
            Ok(Err(err)) => err,
        };
        assert!(
            matches!(err, PodraError::Transport { .. }),
            "{}: {err:?}",
            path.display()
        );
    }
    // Every refusal happens before connecting, so no listener ever saw a request.
    for listener in [
        genuine_listener,
        group_readable_listener,
        shared_dir_listener,
        nested_dir_listener,
        alias_listener,
    ] {
        assert!(
            tokio::time::timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err(),
            "client must not connect before it has validated the socket path"
        );
    }
}

#[tokio::test]
async fn daemon_client_connects_to_its_own_daemon_under_a_root_owned_sticky_directory() {
    // `/tmp` is writable by everyone, which the client refuses for every other ancestor: the
    // sticky bit makes it the exception, because other users cannot replace entries in it.
    let Some(sticky_dir) = private_dir_under_sticky_tmp() else {
        return;
    };
    let socket_path = sticky_dir.path().join("daemon.sock");
    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));
    let server = DaemonServer::bind(socket_path.clone(), fleet)
        .expect("bind under a root-owned sticky directory")
        .spawn();

    let devices = tokio::time::timeout(
        Duration::from_secs(2),
        DaemonClient::new(socket_path).list_devices(),
    )
    .await
    .expect("the client did not connect to its own daemon under a sticky directory")
    .expect("list_devices under a sticky directory");
    assert!(devices.is_empty());
    server.shutdown().await.expect("daemon shutdown failed");
}

#[tokio::test]
async fn daemon_enforces_roles_and_lease_ownership_when_auth_is_configured() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("auth.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let usb_id = DeviceId::new("pixel-8");
    backend.add_usb_device(usb_id.clone(), "Pixel 8", "SERIAL-8", Some(35));
    let fleet = new_test_fleet(Arc::clone(&backend));

    let mut auth = DaemonAuth::new();
    let human_token = auth.issue_token(ClientRole::Human);
    let agent_a_token = auth.issue_token(ClientRole::Agent);
    let agent_b_token = auth.issue_token(ClientRole::Agent);
    let observer_token = auth.issue_token(ClientRole::Observer);
    // A token names exactly one principal: registering it again is refused instead of
    // silently moving every client that presents it to the other role.
    assert!(matches!(
        auth.clone()
            .with_token(ClientRole::Agent, human_token.clone()),
        Err(PodraError::InvalidInput { .. })
    ));
    assert!(matches!(
        auth.clone().with_token(ClientRole::Observer, "   "),
        Err(PodraError::InvalidInput { .. })
    ));
    let minted = [
        human_token.expose(),
        agent_a_token.expose(),
        agent_b_token.expose(),
        observer_token.expose(),
    ];
    let distinct: std::collections::HashSet<&str> = minted.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        minted.len(),
        "every minted token must be distinct"
    );
    let debug = format!("{auth:?}");
    assert!(
        minted.iter().all(|token| !debug.contains(token)),
        "Debug output must not leak capability tokens: {debug}"
    );

    let handle = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind failed")
    .with_auth(auth)
    .spawn();

    let client_for = |token: Option<&AuthToken>| {
        let client = DaemonClient::new(socket_path.clone());
        match token {
            Some(token) => client.with_auth_token(token.clone()),
            None => client,
        }
    };
    let unauthenticated = client_for(None);
    let wrong_token = client_for(Some(&AuthToken::new("not-a-registered-token")));
    let human = client_for(Some(&human_token));
    let agent_a = client_for(Some(&agent_a_token));
    let agent_b = client_for(Some(&agent_b_token));
    let observer = client_for(Some(&observer_token));
    assert!(
        !format!("{agent_a:?}").contains(agent_a_token.expose()),
        "Debug output of a client must not leak its capability token"
    );

    for client in [&unauthenticated, &wrong_token] {
        assert!(matches!(
            client.list_devices().await,
            Err(PodraError::Unauthorized { .. })
        ));
    }

    let lease_a = agent_a
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("agent-a")))
        .await
        .expect("agent_a acquire");
    let device_a = lease_a.device_id.clone();

    let shows_lease =
        |device: &DeviceSnapshot, lease_id: &LeaseId| device.state.lease_id() == Some(lease_id);
    let has_redacted_lease = |device: &DeviceSnapshot| {
        device
            .state
            .lease_id()
            .is_some_and(|lease_id| lease_id.as_str() == "<redacted>")
    };

    // Another agent can see that the device is taken but cannot act on it: not through its
    // lease ID, not by releasing it, and not through the human-only controls.
    let seen_by_b = agent_b.list_devices().await.expect("agent_b list_devices");
    assert!(seen_by_b.iter().any(has_redacted_lease));
    let denied = [
        agent_b
            .exec(Target::Lease(lease_a.id.clone()), DeviceOp::Screenshot)
            .await
            .map(|_| ()),
        agent_b
            .snapshot(Target::Lease(lease_a.id.clone()), SnapshotOp::List)
            .await
            .map(|_| ()),
        agent_b.release(&lease_a.id).await,
        agent_b.pause_for_human(&device_a).await.map(|_| ()),
        agent_b.resume_agent(&device_a).await,
        agent_a
            .exec(Target::Human(device_a.clone()), DeviceOp::UiTree)
            .await
            .map(|_| ()),
    ];
    assert!(
        denied
            .iter()
            .all(|result| matches!(result, Err(PodraError::Forbidden { .. }))),
        "agent requests outside their own lease must be forbidden: {denied:?}"
    );
    agent_a
        .exec(Target::Lease(lease_a.id.clone()), DeviceOp::Screenshot)
        .await
        .expect("agent_a must still be able to use the lease agent_b tried to release");

    // An agent may claim a free device for itself, and that lease belongs to it alone.
    let lease_b = agent_b
        .bind_agent(AgentIdentity::new("agent-b"), &usb_id)
        .await
        .expect("agent_b bind_agent");
    assert!(matches!(
        agent_a
            .exec(Target::Lease(lease_b.id.clone()), DeviceOp::UiTree)
            .await,
        Err(PodraError::Forbidden { .. })
    ));
    agent_b
        .exec(Target::Lease(lease_b.id.clone()), DeviceOp::UiTree)
        .await
        .expect("agent_b exec on its own lease");

    // Observers are read-only and never learn a lease ID.
    let mut observer_events = observer.subscribe().await.expect("observer subscribe");
    let seen_by_observer = observer
        .list_devices()
        .await
        .expect("observer list_devices");
    assert!(
        seen_by_observer
            .iter()
            .all(|device| !shows_lease(device, &lease_a.id) && !shows_lease(device, &lease_b.id)),
        "observer must not see a real lease ID: {seen_by_observer:?}"
    );
    assert!(seen_by_observer.iter().any(has_redacted_lease));
    assert!(matches!(
        observer
            .acquire(AcquireRequest::ephemeral(AgentIdentity::new("observer")))
            .await,
        Err(PodraError::Forbidden { .. })
    ));
    agent_b
        .exec(Target::Lease(lease_b.id.clone()), DeviceOp::UiTree)
        .await
        .expect("agent_b exec for the observer's benefit");
    let event = tokio::time::timeout(Duration::from_secs(2), observer_events.recv())
        .await
        .expect("observer event timeout")
        .expect("observer event recv");
    assert!(
        matches!(
            &event.kind,
            FleetEventKind::AgentActionStarted { lease_id, .. }
                | FleetEventKind::AgentActionFinished { lease_id, .. }
                if lease_id.as_str() == "<redacted>"
        ),
        "observer events must redact lease IDs: {:?}",
        event.kind
    );

    // The human role sees the real lease IDs and holds the takeover controls.
    let seen_by_human = human.list_devices().await.expect("human list_devices");
    assert!(
        seen_by_human
            .iter()
            .any(|device| shows_lease(device, &lease_a.id))
    );
    human
        .pause_for_human(&device_a)
        .await
        .expect("human pause_for_human");
    // While paused for a human, the lease-owning agent must NOT be able to end the takeover
    // via either `release` (refused with PausedByHuman) or `force_release` (Forbidden).
    assert!(matches!(
        agent_a.release(&lease_a.id).await,
        Err(PodraError::PausedByHuman { ref device_id, .. }) if *device_id == device_a
    ));
    assert!(matches!(
        agent_a.force_release(&lease_a.id).await,
        Err(PodraError::Forbidden { .. })
    ));
    assert!(
        human
            .list_devices()
            .await
            .expect("human list_devices during takeover")
            .iter()
            .any(|dev| dev.id == device_a
                && matches!(dev.state, DeviceState::HumanTakeover { .. })),
        "device must remain in HumanTakeover after agent release attempts"
    );
    human
        .resume_agent(&device_a)
        .await
        .expect("human resume_agent");
    agent_a
        .release(&lease_a.id)
        .await
        .expect("agent_a release of its own lease after human resume");

    // A human may forcefully tear down a paused device via `force_release`.
    let device_b = lease_b.device_id.clone();
    human
        .pause_for_human(&device_b)
        .await
        .expect("human pause_for_human on device_b");
    human
        .force_release(&lease_b.id)
        .await
        .expect("human force_release during takeover");
    assert!(
        human
            .list_devices()
            .await
            .expect("human list_devices after force_release")
            .iter()
            .any(|dev| dev.id == device_b && matches!(dev.state, DeviceState::Idle))
    );

    handle.shutdown().await.expect("shutdown failed");
}

/// A real `Fleet` that holds the result of the next `pause_for_human` until the test releases
/// it, so a test can disconnect the client after the takeover is committed but before its
/// ticket has been written to the socket.
struct HeldTakeoverFleet {
    inner: Arc<Fleet<FakeDeviceBackend>>,
    hold_next_takeover: AtomicBool,
    takeover_committed: Notify,
    return_ticket: Notify,
}

#[async_trait]
impl DelegatingFleetControl for HeldTakeoverFleet {
    fn inner(&self) -> &dyn FleetControl {
        self.inner.as_ref()
    }

    async fn pause_for_human(&self, device_id: &DeviceId) -> Result<TakeoverTicket, PodraError> {
        let ticket = self.inner.pause_for_human(device_id).await?;
        if self.hold_next_takeover.swap(false, Ordering::SeqCst) {
            self.takeover_committed.notify_one();
            self.return_ticket.notified().await;
        }
        Ok(ticket)
    }
}

#[tokio::test]
async fn daemon_compensates_takeover_when_client_disconnects_before_ticket_delivery() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("pause-drop.sock");
    let inner = new_test_fleet(Arc::new(FakeDeviceBackend::new()));
    let lease = inner
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire");
    let held = Arc::new(WrappedFleet(HeldTakeoverFleet {
        inner: Arc::clone(&inner),
        hold_next_takeover: AtomicBool::new(true),
        takeover_committed: Notify::new(),
        return_ticket: Notify::new(),
    }));
    let handle = DaemonServer::bind(sock.clone(), held.clone() as Arc<dyn FleetControl>)
        .expect("bind")
        .spawn();

    let mut stream = UnixStream::connect(&sock).await.expect("connect");
    write_frame(
        &mut stream,
        &DaemonRequest::PauseForHuman {
            device_id: lease.device_id.clone(),
        },
    )
    .await
    .expect("write pause request");

    // Only once the server has committed the takeover does the client go away, so nothing
    // depends on a request being delivered to a socket that is already closed.
    tokio::time::timeout(Duration::from_secs(2), held.0.takeover_committed.notified())
        .await
        .expect("server never committed the takeover");
    drop(stream);
    held.0.return_ticket.notify_one();

    wait_until("the takeover without a ticket is released", || async {
        inner.list_devices().await.is_ok_and(|devices| {
            matches!(
                devices.as_slice(),
                [DeviceSnapshot {
                    state: DeviceState::AgentBound { .. },
                    ..
                }]
            )
        })
    })
    .await;

    // The device is usable again: the same pause can be retried and now returns its ticket.
    let ticket = DaemonClient::new(sock)
        .pause_for_human(&lease.device_id)
        .await
        .expect("retrying pause_for_human must succeed after compensation");
    assert_eq!(ticket.device_id, lease.device_id);

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_retries_a_compensating_release_that_hits_a_transient_terminate_failure() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("compensate-transient.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let handle = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind")
    .spawn();

    // Tearing the undelivered clone down fails once; the very next attempt succeeds.
    backend.fail_next_terminate(terminate_failure());
    commit_undeliverable_lease(&backend, &socket_path, None).await;

    wait_until("the undelivered lease is released by a retry", || async {
        !backend.terminated_devices().is_empty() && fleet_is_empty(&fleet).await
    })
    .await;
    assert_eq!(
        backend.terminate_attempts(),
        2,
        "one failed terminate, then one successful retry"
    );
    assert_eq!(backend.terminated_devices().len(), 1);

    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn daemon_keeps_retrying_a_failed_compensation_in_the_background() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("compensate-background.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let handle = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind")
    .spawn();

    // Every inline attempt fails, and so does the first background one.
    backend.fail_next_terminates(INLINE_ATTEMPTS + 1, terminate_failure());
    commit_undeliverable_lease(&backend, &socket_path, None).await;

    wait_until(
        "a background retry releases the undelivered lease",
        || async { !backend.terminated_devices().is_empty() && fleet_is_empty(&fleet).await },
    )
    .await;
    assert_eq!(
        backend.terminate_attempts() as usize,
        INLINE_ATTEMPTS + 2,
        "the inline attempts, one failed background attempt, then a successful one"
    );

    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn daemon_stops_retrying_a_failing_compensation_and_a_later_reap_reclaims_the_lease() {
    const TTL_MS: u64 = 1_000;
    let failing_attempts = INLINE_ATTEMPTS + BACKGROUND_ATTEMPTS;
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("compensate-exhausted.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let handle = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind")
    .spawn();

    // The teardown keeps failing for longer than the daemon retries.
    backend.fail_next_terminates(failing_attempts, terminate_failure());
    commit_undeliverable_lease(&backend, &socket_path, Some(TTL_MS)).await;
    wait_until("every compensation attempt has been made", || async {
        backend.terminate_attempts() as usize >= failing_attempts
    })
    .await;
    // Having spent its budget, the daemon stops, although the next attempt would succeed.
    tokio::time::sleep(2 * RETRY_INTERVAL).await;
    assert_eq!(
        backend.terminate_attempts() as usize,
        failing_attempts,
        "no terminate call may follow the exhausted retry budget"
    );

    // The clone is never forgotten: it stays leased, so its ports stay reserved, until
    // something can actually tear it down.
    let devices = fleet.list_devices().await.expect("list_devices");
    let [device] = devices.as_slice() else {
        panic!("expected exactly one tracked device, got {devices:?}");
    };
    let DeviceState::AgentBound { expires_at_ms, .. } = &device.state else {
        panic!("expected the device to stay leased, got {:?}", device.state);
    };
    let expires_at_ms = *expires_at_ms;
    let device_id = device.id.clone();

    // Once the TTL passes, Fleet's reaper picks the lease up and `terminate` now succeeds.
    wait_until("the lease expires", || async {
        now_epoch_ms() >= expires_at_ms
    })
    .await;
    let reaped = fleet
        .reap_expired_leases()
        .await
        .expect("reap after expiry");
    assert_eq!(reaped, vec![device_id]);
    assert!(fleet_is_empty(&fleet).await);
    assert_eq!(
        backend.terminate_attempts() as usize,
        failing_attempts + 1,
        "the reap must be the only terminate call beyond the failed attempts"
    );

    handle.shutdown().await.expect("shutdown failed");
}

/// Parameterized test wrapper that gates each `acquire` reply individually so the test can
/// enqueue undelivered compensations in deterministic FIFO order, then applies a controlled
/// release policy to exercise background and shutdown compensation timeouts at the public
/// `DaemonServer` seam.
#[derive(Clone, Copy)]
enum CompensationReleasePolicy {
    /// Lease 0 holds Flush #1 on `release_barrier_bg` while Lease 1 and Lease 2 finish all
    /// inline attempts and queue behind it; releasing Lease 0 lets Flush #2 deterministically
    /// see `[Lease 1 (ready), Lease 2 (ready)]`, where Lease 1 hangs and Lease 2 succeeds.
    BarrierThenHangSecondBackground,
    /// Hang inline attempt 1 on every lease so shutdown aborts both inline tasks, then keep
    /// hanging Lease 0 during shutdown final flush while letting Lease 1 succeed.
    HangInlineThenHangFirstShutdown,
}

struct SequencedCompensationFleet {
    inner: Arc<dyn FleetControl>,
    policy: CompensationReleasePolicy,
    acquire_entered: Arc<Notify>,
    acquire_release_gates: Vec<Arc<Notify>>,
    barrier_bg_entered: Arc<Notify>,
    release_barrier_bg: Arc<Notify>,
    acquired_order: Arc<StdMutex<Vec<LeaseId>>>,
    release_counts: Arc<StdMutex<std::collections::HashMap<LeaseId, usize>>>,
}

#[async_trait]
impl DelegatingFleetControl for SequencedCompensationFleet {
    fn inner(&self) -> &dyn FleetControl {
        self.inner.as_ref()
    }

    async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
        let lease = self.inner.acquire(req).await?;
        let idx = {
            let mut order = crate::lock_unpoisoned(&self.acquired_order);
            order.push(lease.id.clone());
            order.len() - 1
        };
        let gate = self.acquire_release_gates[idx].notified();
        tokio::pin!(gate);
        gate.as_mut().enable();
        self.acquire_entered.notify_waiters();
        gate.await;
        Ok(lease)
    }

    async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
        let attempt = {
            let mut counts = crate::lock_unpoisoned(&self.release_counts);
            let entry = counts.entry(lease_id.clone()).or_insert(0);
            *entry += 1;
            *entry
        };
        let position = crate::lock_unpoisoned(&self.acquired_order)
            .iter()
            .position(|id| id == lease_id);
        match self.policy {
            CompensationReleasePolicy::BarrierThenHangSecondBackground => {
                if attempt <= INLINE_ATTEMPTS {
                    return Err(PodraError::Transport {
                        message: "transient inline failure".to_owned(),
                    });
                }
                match position {
                    Some(0) => {
                        self.barrier_bg_entered.notify_waiters();
                        self.release_barrier_bg.notified().await;
                        self.inner.release(lease_id).await
                    }
                    Some(1) => std::future::pending().await,
                    _ => self.inner.release(lease_id).await,
                }
            }
            CompensationReleasePolicy::HangInlineThenHangFirstShutdown => {
                if attempt == 1 {
                    std::future::pending::<()>().await;
                }
                if position == Some(0) {
                    std::future::pending::<()>().await;
                }
                self.inner.release(lease_id).await
            }
        }
    }
}

/// Commits one ephemeral acquire, drops its client socket, releases its reply gate, and waits
/// until `release_counts[lease_id] >= min_release_attempts`.
async fn trigger_undelivered_acquire(
    sock: &Path,
    agent_name: &str,
    acquire_entered: &Notify,
    release_gate: &Notify,
    acquired_order: &Arc<StdMutex<Vec<LeaseId>>>,
    release_counts: &Arc<StdMutex<std::collections::HashMap<LeaseId, usize>>>,
    min_release_attempts: usize,
) -> LeaseId {
    let entered = acquire_entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut stream = UnixStream::connect(sock).await.expect("connect");
    write_frame(
        &mut stream,
        &RequestEnvelope::new(
            DaemonRequest::Acquire(AcquireRequest::ephemeral(AgentIdentity::new(agent_name))),
            None,
        ),
    )
    .await
    .expect("write acquire");
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("acquire did not commit");
    let lease_id = crate::lock_unpoisoned(acquired_order)
        .last()
        .cloned()
        .expect("acquired lease recorded");
    drop(stream);
    release_gate.notify_waiters();
    wait_until("compensation attempts reached target", || {
        let release_counts = Arc::clone(release_counts);
        let lease_id = lease_id.clone();
        async move {
            crate::lock_unpoisoned(&release_counts)
                .get(&lease_id)
                .copied()
                .unwrap_or(0)
                >= min_release_attempts
        }
    })
    .await;
    lease_id
}

#[tokio::test]
async fn daemon_background_compensation_times_out_hung_item_and_continues_to_next() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("bg-timeout.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let acquire_entered = Arc::new(Notify::new());
    let gate_0 = Arc::new(Notify::new());
    let gate_1 = Arc::new(Notify::new());
    let gate_2 = Arc::new(Notify::new());
    let barrier_bg_entered = Arc::new(Notify::new());
    let release_barrier_bg = Arc::new(Notify::new());
    let acquired_order = Arc::new(StdMutex::new(Vec::new()));
    let release_counts = Arc::new(StdMutex::new(std::collections::HashMap::new()));
    let wrapped = Arc::new(WrappedFleet(SequencedCompensationFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        policy: CompensationReleasePolicy::BarrierThenHangSecondBackground,
        acquire_entered: Arc::clone(&acquire_entered),
        acquire_release_gates: vec![
            Arc::clone(&gate_0),
            Arc::clone(&gate_1),
            Arc::clone(&gate_2),
        ],
        barrier_bg_entered: Arc::clone(&barrier_bg_entered),
        release_barrier_bg: Arc::clone(&release_barrier_bg),
        acquired_order: Arc::clone(&acquired_order),
        release_counts: Arc::clone(&release_counts),
    }));
    let handle = DaemonServer::bind(sock.clone(), wrapped)
        .expect("bind")
        .spawn();

    // 1. Hold Flush #1 open on a barrier lease so Lease 1 and Lease 2 can both finish all
    //    inline retries and sit ready in `[Lease 1, Lease 2]` before Flush #2 snapshots.
    let barrier_entered = barrier_bg_entered.notified();
    tokio::pin!(barrier_entered);
    barrier_entered.as_mut().enable();
    let _barrier_lease = trigger_undelivered_acquire(
        &sock,
        "barrier-agent",
        &acquire_entered,
        &gate_0,
        &acquired_order,
        &release_counts,
        INLINE_ATTEMPTS,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), barrier_entered)
        .await
        .expect("barrier lease did not enter Flush #1");

    // 2. Enqueue hung Lease 1 strictly ahead of healthy Lease 2 while Flush #1 is held.
    let hung_lease = trigger_undelivered_acquire(
        &sock,
        "hung-agent",
        &acquire_entered,
        &gate_1,
        &acquired_order,
        &release_counts,
        INLINE_ATTEMPTS,
    )
    .await;
    let healthy_lease = trigger_undelivered_acquire(
        &sock,
        "healthy-agent",
        &acquire_entered,
        &gate_2,
        &acquired_order,
        &release_counts,
        INLINE_ATTEMPTS,
    )
    .await;
    // Let both connection tasks finish dropping their inline guards before releasing Flush #1.
    tokio::time::sleep(Duration::from_millis(20)).await;
    release_barrier_bg.notify_waiters();

    // 3. Flush #2 runs `[hung_lease, healthy_lease]`: `hung_lease` times out at
    //    COMPENSATION_ATTEMPT_TIMEOUT and `healthy_lease` immediately completes next.
    wait_until(
        "second queued lease is released after first times out",
        || {
            let fleet = Arc::clone(&fleet);
            let healthy_lease = healthy_lease.clone();
            async move {
                let devices = fleet.list_devices().await.expect("list");
                devices.len() == 1 && devices[0].state.lease_id() != Some(&healthy_lease)
            }
        },
    )
    .await;

    let hung_attempts = crate::lock_unpoisoned(&release_counts)
        .get(&hung_lease)
        .copied()
        .unwrap_or(0);
    assert!(
        hung_attempts > INLINE_ATTEMPTS,
        "hung lease must have entered background flush and timed out (attempts={hung_attempts})"
    );

    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn daemon_shutdown_flush_bounds_hung_item_and_runs_later_compensation() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("shutdown-flush-timeout.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let acquire_entered = Arc::new(Notify::new());
    let gate_1 = Arc::new(Notify::new());
    let gate_2 = Arc::new(Notify::new());
    let barrier_bg_entered = Arc::new(Notify::new());
    let release_barrier_bg = Arc::new(Notify::new());
    let acquired_order = Arc::new(StdMutex::new(Vec::new()));
    let release_counts = Arc::new(StdMutex::new(std::collections::HashMap::new()));
    let wrapped = Arc::new(WrappedFleet(SequencedCompensationFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        policy: CompensationReleasePolicy::HangInlineThenHangFirstShutdown,
        acquire_entered: Arc::clone(&acquire_entered),
        acquire_release_gates: vec![Arc::clone(&gate_1), Arc::clone(&gate_2)],
        barrier_bg_entered: Arc::clone(&barrier_bg_entered),
        release_barrier_bg: Arc::clone(&release_barrier_bg),
        acquired_order: Arc::clone(&acquired_order),
        release_counts: Arc::clone(&release_counts),
    }));
    let handle = DaemonServer::bind(sock.clone(), wrapped)
        .expect("bind")
        .spawn();

    // Queue lease 1 strictly ahead of lease 2 so shutdown final flush processes `[lease 1, lease 2]`.
    let first_lease = trigger_undelivered_acquire(
        &sock,
        "shutdown-hung",
        &acquire_entered,
        &gate_1,
        &acquired_order,
        &release_counts,
        1,
    )
    .await;
    let second_lease = trigger_undelivered_acquire(
        &sock,
        "shutdown-healthy",
        &acquire_entered,
        &gate_2,
        &acquired_order,
        &release_counts,
        1,
    )
    .await;

    // Shutdown aborts both hung inline tasks, then runs the final flush. Even though lease 1
    // hangs during final flush, per-item shutdown timeout lets lease 2 complete before exit.
    handle.shutdown().await.expect("shutdown failed");

    let first_attempts = crate::lock_unpoisoned(&release_counts)
        .get(&first_lease)
        .copied()
        .unwrap_or(0);
    assert_eq!(
        first_attempts, 2,
        "first lease must have entered both inline attempt and timed-out shutdown flush"
    );
    let devices = fleet.list_devices().await.expect("list");
    assert_eq!(
        devices.len(),
        1,
        "shutdown final flush must release second lease despite first hanging: {devices:?}"
    );
    assert_ne!(devices[0].state.lease_id(), Some(&second_lease));
}

#[tokio::test]
async fn daemon_retains_inline_compensation_when_aborted_during_shutdown() {
    struct HangFirstResumeTakeoverFleet {
        inner: Arc<dyn FleetControl>,
        pause_committed: Arc<Notify>,
        pause_release: Arc<Notify>,
        inline_resume_entered: Arc<Notify>,
        hang_first_resume: AtomicBool,
    }

    #[async_trait]
    impl DelegatingFleetControl for HangFirstResumeTakeoverFleet {
        fn inner(&self) -> &dyn FleetControl {
            self.inner.as_ref()
        }

        async fn pause_for_human(
            &self,
            device_id: &DeviceId,
        ) -> Result<TakeoverTicket, PodraError> {
            let ticket = self.inner.pause_for_human(device_id).await?;
            self.pause_committed.notify_waiters();
            self.pause_release.notified().await;
            Ok(ticket)
        }

        async fn resume_takeover(
            &self,
            device_id: &DeviceId,
            takeover_id: u64,
            mode: ResumeMode,
        ) -> Result<(), PodraError> {
            if self.hang_first_resume.swap(false, Ordering::SeqCst) {
                self.inline_resume_entered.notify_waiters();
                std::future::pending::<()>().await;
            }
            self.inner
                .resume_takeover(device_id, takeover_id, mode)
                .await
        }
    }

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("inline-abort-shutdown.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let lease = fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire");

    let pause_committed = Arc::new(Notify::new());
    let pause_release = Arc::new(Notify::new());
    let inline_resume_entered = Arc::new(Notify::new());
    let wrapped = Arc::new(WrappedFleet(HangFirstResumeTakeoverFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        pause_committed: Arc::clone(&pause_committed),
        pause_release: Arc::clone(&pause_release),
        inline_resume_entered: Arc::clone(&inline_resume_entered),
        hang_first_resume: AtomicBool::new(true),
    }));
    let handle = DaemonServer::bind(sock.clone(), wrapped)
        .expect("bind")
        .spawn();

    let committed = pause_committed.notified();
    tokio::pin!(committed);
    committed.as_mut().enable();
    let mut stream = UnixStream::connect(&sock).await.expect("connect");
    write_frame(
        &mut stream,
        &RequestEnvelope::new(
            DaemonRequest::PauseForHuman {
                device_id: lease.device_id.clone(),
            },
            None,
        ),
    )
    .await
    .expect("write pause");
    tokio::time::timeout(Duration::from_secs(2), committed)
        .await
        .expect("pause did not commit");

    let inline = inline_resume_entered.notified();
    tokio::pin!(inline);
    inline.as_mut().enable();
    drop(stream);
    pause_release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(2), inline)
        .await
        .expect("inline takeover compensation did not start");

    // Shutdown drains, aborts the hung inline connection task, and completes the queued
    // takeover resume in the final shutdown flush.
    handle.shutdown().await.expect("shutdown failed");
    let devices = fleet.list_devices().await.expect("list");
    assert!(
        matches!(devices[0].state, DeviceState::AgentBound { .. }),
        "takeover queued before inline await must be resumed during shutdown final flush: {:?}",
        devices[0].state
    );
}

#[tokio::test]
async fn daemon_auth_prunes_expired_leases_without_client_list_devices() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let socket_path = temp_dir.path().join("auth-expiry.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let usb_id = DeviceId::new("usb-short-ttl");
    backend.add_usb_device(usb_id.clone(), "Pixel", "SER-1", Some(35));
    let fleet = new_test_fleet(Arc::clone(&backend));

    let mut auth = DaemonAuth::new();
    let agent_tok = auth.issue_token(ClientRole::Agent);
    let handle = DaemonServer::bind(
        socket_path.clone(),
        Arc::clone(&fleet) as Arc<dyn FleetControl>,
    )
    .expect("bind")
    .with_auth(auth)
    .spawn();
    let client = DaemonClient::new(socket_path).with_auth_token(agent_tok);

    let mut first_lease = None;
    for _ in 0..3 {
        let lease = client
            .acquire(AcquireRequest {
                agent: AgentIdentity::new("churn"),
                spec: crate::types::DeviceSpec {
                    kind: Some(DeviceKind::AndroidUsb),
                    ..Default::default()
                },
                ephemeral: false,
                ttl_ms: Some(25),
            })
            .await
            .expect("acquire short ttl");
        if first_lease.is_none() {
            first_lease = Some(lease.id);
        }
        tokio::time::sleep(Duration::from_millis(45)).await;
    }
    // Trigger expiry of the last lease via a final acquire without ever calling list_devices
    // or release.
    let _latest = client
        .acquire(AcquireRequest {
            agent: AgentIdentity::new("churn"),
            spec: crate::types::DeviceSpec {
                kind: Some(DeviceKind::AndroidUsb),
                ..Default::default()
            },
            ephemeral: false,
            ttl_ms: Some(5_000),
        })
        .await
        .expect("final acquire");

    // Poll a non-mutating operation (`exec`) rather than `release`, because `release` removes
    // stale ownership records on `InvalidLease` and would mask missing event-driven cleanup.
    let expired_id = first_lease.expect("first lease");
    wait_until(
        "event-driven cleanup retires expired lease ownership",
        || {
            let client = client.clone();
            let expired_id = expired_id.clone();
            async move {
                matches!(
                    client
                        .exec(Target::Lease(expired_id), DeviceOp::Screenshot)
                        .await,
                    Err(PodraError::Forbidden { .. })
                )
            }
        },
    )
    .await;

    handle.shutdown().await.expect("shutdown failed");
}

#[tokio::test]
async fn daemon_takeover_compensation_does_not_resume_newer_acknowledged_takeover() {
    struct GatedResumeTakeoverFleet {
        inner: Arc<dyn FleetControl>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        completed: Arc<Notify>,
        gate_once: AtomicBool,
    }

    #[async_trait]
    impl DelegatingFleetControl for GatedResumeTakeoverFleet {
        fn inner(&self) -> &dyn FleetControl {
            self.inner.as_ref()
        }

        async fn resume_takeover(
            &self,
            device_id: &DeviceId,
            takeover_id: u64,
            mode: ResumeMode,
        ) -> Result<(), PodraError> {
            let gated = self.gate_once.swap(false, Ordering::SeqCst);
            if gated {
                self.entered.notify_waiters();
                self.release.notified().await;
            }
            let res = self
                .inner
                .resume_takeover(device_id, takeover_id, mode)
                .await;
            if gated {
                self.completed.notify_waiters();
            }
            res
        }
    }

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("takeover-gen.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let completed = Arc::new(Notify::new());
    let wrapped = Arc::new(WrappedFleet(GatedResumeTakeoverFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
        completed: Arc::clone(&completed),
        gate_once: AtomicBool::new(true),
    }));
    let handle = DaemonServer::bind(sock.clone(), wrapped)
        .expect("bind")
        .spawn();

    let lease = fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire");
    let exec_gate = backend.arm_exec_gate();
    let f2 = Arc::clone(&fleet);
    let lid = lease.id.clone();
    let exec_task =
        tokio::spawn(async move { f2.exec(Target::Lease(lid), DeviceOp::Screenshot).await });
    tokio::time::timeout(Duration::from_secs(2), exec_gate.wait_entered())
        .await
        .expect("exec entered");

    let mut stream = UnixStream::connect(&sock).await.expect("connect");
    write_frame(
        &mut stream,
        &RequestEnvelope::new(
            DaemonRequest::PauseForHuman {
                device_id: lease.device_id.clone(),
            },
            None,
        ),
    )
    .await
    .expect("write pause");
    tokio::time::sleep(Duration::from_millis(25)).await;

    let comp_started = entered.notified();
    tokio::pin!(comp_started);
    comp_started.as_mut().enable();
    drop(stream);
    exec_gate.release();
    exec_task.await.expect("join").expect("exec ok");

    tokio::time::timeout(Duration::from_secs(2), comp_started)
        .await
        .expect("compensation for Pause A did not start");

    // Another operator legitimately resumes A and starts a newer Pause B.
    fleet
        .resume_agent(&lease.device_id)
        .await
        .expect("human resume A");
    let ticket_b = fleet
        .pause_for_human(&lease.device_id)
        .await
        .expect("human pause B");
    assert!(ticket_b.takeover_id > 1);

    // Compensation for A finishes now and must leave Pause B intact!
    let comp_done = completed.notified();
    tokio::pin!(comp_done);
    comp_done.as_mut().enable();
    release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(2), comp_done)
        .await
        .expect("compensation for Pause A did not complete");
    let devices = fleet.list_devices().await.expect("list");
    assert!(
        matches!(devices[0].state, DeviceState::HumanTakeover { .. }),
        "compensation for superseded Pause A must not resume Pause B: {:?}",
        devices[0].state
    );

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_list_devices_does_not_prune_concurrent_acquire_ownership() {
    struct GatedListFleet {
        inner: Arc<dyn FleetControl>,
        list_entered: Arc<Notify>,
        list_release: Arc<Notify>,
        gate_once: AtomicBool,
    }

    #[async_trait]
    impl DelegatingFleetControl for GatedListFleet {
        fn inner(&self) -> &dyn FleetControl {
            self.inner.as_ref()
        }

        async fn list_devices(&self) -> Result<Vec<DeviceSnapshot>, PodraError> {
            let devices = self.inner.list_devices().await?;
            if self.gate_once.swap(false, Ordering::SeqCst) {
                self.list_entered.notify_waiters();
                self.list_release.notified().await;
            }
            Ok(devices)
        }
    }

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("list-race-auth.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let list_entered = Arc::new(Notify::new());
    let list_release = Arc::new(Notify::new());
    let wrapped = Arc::new(WrappedFleet(GatedListFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        list_entered: Arc::clone(&list_entered),
        list_release: Arc::clone(&list_release),
        gate_once: AtomicBool::new(true),
    }));

    let mut auth = DaemonAuth::new();
    let observer_tok = auth.issue_token(ClientRole::Observer);
    let agent_tok = auth.issue_token(ClientRole::Agent);
    let handle = DaemonServer::bind(sock.clone(), wrapped)
        .expect("bind")
        .with_auth(auth)
        .spawn();

    let observer = DaemonClient::new(sock.clone()).with_auth_token(observer_tok);
    let agent = DaemonClient::new(sock).with_auth_token(agent_tok);

    // 1. Observer starts list_devices, reads an empty snapshot from Fleet, and pauses
    //    right before ServerContext::prune_to_devices runs.
    let entered = list_entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let list_task = tokio::spawn(async move { observer.list_devices().await });
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("observer list_devices did not reach gate");

    // 2. While the stale snapshot is in flight, Agent acquires a lease and records ownership.
    let lease = agent
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("racer")))
        .await
        .expect("agent acquire failed");

    // 3. Release Observer's stale list_devices; generation-aware pruning must keep Agent's lease!
    list_release.notify_waiters();
    let listed = list_task
        .await
        .expect("list join")
        .expect("observer list failed");
    assert!(listed.is_empty());

    // 4. Agent can still exec and release its newly granted lease without Forbidden.
    agent
        .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
        .await
        .expect("concurrent lease must remain authorized after stale list_devices");
    agent
        .release(&lease.id)
        .await
        .expect("concurrent lease must remain releasable after stale list_devices");

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_reconciles_delayed_grant_that_expired_before_recording() {
    struct DelayedAcquireFleet {
        inner: Arc<dyn FleetControl>,
        committed: Arc<Notify>,
        release_reply: Arc<Notify>,
        gate_once: AtomicBool,
    }

    #[async_trait]
    impl DelegatingFleetControl for DelayedAcquireFleet {
        fn inner(&self) -> &dyn FleetControl {
            self.inner.as_ref()
        }

        async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
            let lease = self.inner.acquire(req).await?;
            if self.gate_once.swap(false, Ordering::SeqCst) {
                let release = self.release_reply.notified();
                tokio::pin!(release);
                release.as_mut().enable();
                self.committed.notify_waiters();
                release.await;
            }
            Ok(lease)
        }
    }

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("delayed-grant.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let usb_id = DeviceId::new("usb-delayed");
    backend.add_usb_device(usb_id.clone(), "Pixel", "SER-DELAY", Some(35));
    let fleet = new_test_fleet(Arc::clone(&backend));

    let committed = Arc::new(Notify::new());
    let release_reply = Arc::new(Notify::new());
    let wrapped = Arc::new(WrappedFleet(DelayedAcquireFleet {
        inner: Arc::clone(&fleet) as Arc<dyn FleetControl>,
        committed: Arc::clone(&committed),
        release_reply: Arc::clone(&release_reply),
        gate_once: AtomicBool::new(true),
    }));

    let mut auth = DaemonAuth::new();
    let agent_tok = auth.issue_token(ClientRole::Agent);
    let handle = DaemonServer::bind(sock.clone(), wrapped)
        .expect("bind")
        .with_auth(auth)
        .spawn();
    let client = DaemonClient::new(sock).with_auth_token(agent_tok);

    // 1. Start a short-TTL acquire that pauses AFTER Fleet commits, BEFORE `lease_owners.record`.
    let on_commit = committed.notified();
    tokio::pin!(on_commit);
    on_commit.as_mut().enable();
    let client_acq = client.clone();
    let acq_task = tokio::spawn(async move {
        client_acq
            .acquire(AcquireRequest {
                agent: AgentIdentity::new("slow-recorder"),
                spec: DeviceSpec {
                    kind: Some(DeviceKind::AndroidUsb),
                    ..Default::default()
                },
                ephemeral: false,
                ttl_ms: Some(25),
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), on_commit)
        .await
        .expect("acquire did not commit");

    // 2. Let the lease expire and get reaped (emitting LeaseChanged(Idle)) BEFORE record() runs.
    tokio::time::sleep(Duration::from_millis(45)).await;
    let reaped = fleet.reap_expired_leases().await.expect("reap");
    assert_eq!(reaped, vec![usb_id]);
    tokio::time::sleep(Duration::from_millis(20)).await;

    // 3. Now let Acquire return and call `record()`. Post-record reconciliation must prune the
    //    already-expired grant even with no further retirement event or list_devices call.
    release_reply.notify_waiters();
    let expired_lease = acq_task
        .await
        .expect("join")
        .expect("delayed acquire returned lease");

    wait_until(
        "post-record reconciliation retires already-expired delayed grant",
        || {
            let client = client.clone();
            let lease_id = expired_lease.id.clone();
            async move {
                matches!(
                    client
                        .exec(Target::Lease(lease_id), DeviceOp::Screenshot)
                        .await,
                    Err(PodraError::Forbidden { .. })
                )
            }
        },
    )
    .await;

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_queues_compensation_before_response_write_for_shutdown_flush() {
    // Return a lease whose JSON frame (~4 MiB) fits under MAX_FRAME_BYTES (16 MiB) yet
    // exceeds both macOS and Linux default Unix-socket send buffers so writing to a live
    // non-reading peer blocks inside `write_encoded_frame`. Shutdown aborts that blocked write
    // and must still release the committed lease in its final flush.
    struct LargeReplyFleet {
        released: Arc<StdMutex<Vec<LeaseId>>>,
    }

    #[async_trait]
    impl DelegatingFleetControl for LargeReplyFleet {
        fn inner(&self) -> &dyn FleetControl {
            &NOOP_FLEET
        }
        async fn acquire(&self, _req: AcquireRequest) -> Result<Lease, PodraError> {
            Ok(Lease {
                id: LeaseId::new("blocked-write-lease"),
                device_id: DeviceId::new("emu-big"),
                serial: "emulator-5554".to_owned(),
                kind: DeviceKind::AndroidEmulator,
                agent: AgentIdentity::new("x".repeat(4 * 1024 * 1024)),
                ephemeral: true,
                acquired_at_ms: 1,
                expires_at_ms: 2,
            })
        }
        async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
            crate::lock_unpoisoned(&self.released).push(lease_id.clone());
            Ok(())
        }
    }

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("blocked-write-shutdown.sock");
    let released = Arc::new(StdMutex::new(Vec::new()));
    let handle = DaemonServer::bind(
        sock.clone(),
        Arc::new(WrappedFleet(LargeReplyFleet {
            released: Arc::clone(&released),
        })),
    )
    .expect("bind")
    .spawn();

    let mut stalled_peer = UnixStream::connect(&sock).await.expect("connect");
    write_frame(
        &mut stalled_peer,
        &RequestEnvelope::new(
            DaemonRequest::Acquire(AcquireRequest::ephemeral(AgentIdentity::new("stalled"))),
            None,
        ),
    )
    .await
    .expect("write acquire");
    // Waiting for the peer to become readable proves `dispatch_request` returned,
    // `queue_compensation` ran, and `write_encoded_frame` began writing the 4 MiB reply
    // (and is now blocked on the full socket buffer since we do not read from `stalled_peer`).
    tokio::time::timeout(Duration::from_secs(2), stalled_peer.readable())
        .await
        .expect("server did not start writing reply")
        .expect("peer readable error");

    handle.shutdown().await.expect("shutdown failed");
    drop(stalled_peer);
    assert_eq!(
        *crate::lock_unpoisoned(&released),
        vec![LeaseId::new("blocked-write-lease")],
        "lease whose reply write was aborted by shutdown must be released during final flush"
    );
}

#[tokio::test]
async fn daemon_shutdown_flush_slices_budget_across_more_than_ten_hung_items() {
    // Queue 12 undelivered leases whose inline releases all hang: items 0..11 keep hanging
    // during shutdown final flush while item 11 (the 12th) succeeds. Dynamic per-item budget
    // slicing must ensure item 11 still runs within SHUTDOWN_DRAIN_TIMEOUT (500ms).
    const TOTAL: usize = 12;

    struct TwelveItemsFleet {
        acquire_entered: Arc<Notify>,
        acquire_gates: Vec<Arc<Notify>>,
        acquired: Arc<StdMutex<Vec<LeaseId>>>,
        release_counts: Arc<StdMutex<std::collections::HashMap<LeaseId, usize>>>,
        released_last: Arc<AtomicBool>,
    }

    #[async_trait]
    impl DelegatingFleetControl for TwelveItemsFleet {
        fn inner(&self) -> &dyn FleetControl {
            &NOOP_FLEET
        }
        async fn acquire(&self, req: AcquireRequest) -> Result<Lease, PodraError> {
            let (idx, lease_id) = {
                let mut list = crate::lock_unpoisoned(&self.acquired);
                let idx = list.len();
                let id = LeaseId::new(format!("many-lease-{idx}"));
                list.push(id.clone());
                (idx, id)
            };
            let gate = self.acquire_gates[idx].notified();
            tokio::pin!(gate);
            gate.as_mut().enable();
            self.acquire_entered.notify_waiters();
            gate.await;
            Ok(Lease {
                id: lease_id,
                device_id: DeviceId::new(format!("emu-many-{idx}")),
                serial: format!("emulator-{}", 5554 + idx * 2),
                kind: DeviceKind::AndroidEmulator,
                agent: req.agent,
                ephemeral: true,
                acquired_at_ms: 1,
                expires_at_ms: 2,
            })
        }
        async fn release(&self, lease_id: &LeaseId) -> Result<(), PodraError> {
            let attempt = {
                let mut counts = crate::lock_unpoisoned(&self.release_counts);
                let entry = counts.entry(lease_id.clone()).or_insert(0);
                *entry += 1;
                *entry
            };
            if attempt == 1 || lease_id.as_str() != "many-lease-11" {
                std::future::pending().await
            }
            self.released_last.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("twelve-items-shutdown.sock");
    let acquire_entered = Arc::new(Notify::new());
    let acquire_gates: Vec<Arc<Notify>> = (0..TOTAL).map(|_| Arc::new(Notify::new())).collect();
    let acquired = Arc::new(StdMutex::new(Vec::new()));
    let release_counts = Arc::new(StdMutex::new(std::collections::HashMap::new()));
    let released_last = Arc::new(AtomicBool::new(false));
    let handle = DaemonServer::bind(
        sock.clone(),
        Arc::new(WrappedFleet(TwelveItemsFleet {
            acquire_entered: Arc::clone(&acquire_entered),
            acquire_gates: acquire_gates.clone(),
            acquired: Arc::clone(&acquired),
            release_counts: Arc::clone(&release_counts),
            released_last: Arc::clone(&released_last),
        })),
    )
    .expect("bind")
    .spawn();

    for (idx, gate) in acquire_gates.iter().enumerate() {
        let _ = trigger_undelivered_acquire(
            &sock,
            &format!("agent-{idx}"),
            &acquire_entered,
            gate,
            &acquired,
            &release_counts,
            1,
        )
        .await;
    }

    handle.shutdown().await.expect("shutdown failed");
    assert!(
        released_last.load(Ordering::SeqCst),
        "12th queued item must still receive its slice within the shutdown flush budget"
    );
}

#[tokio::test]
async fn daemon_auth_preserves_lease_ownership_across_server_replacement() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("auth-replace.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));

    let mut auth = DaemonAuth::new();
    let agent_tok = auth.issue_token(ClientRole::Agent);

    let server_v1 = DaemonServer::bind(sock.clone(), Arc::clone(&fleet) as Arc<dyn FleetControl>)
        .expect("bind v1")
        .with_auth(auth.clone())
        .spawn();

    let client = DaemonClient::new(sock.clone()).with_auth_token(agent_tok);
    let lease = client
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("persistent")))
        .await
        .expect("acquire on v1");

    server_v1.shutdown().await.expect("shutdown v1");

    let server_v2 = DaemonServer::bind(sock, Arc::clone(&fleet) as Arc<dyn FleetControl>)
        .expect("bind v2")
        .with_auth(auth)
        .spawn();

    client
        .exec(Target::Lease(lease.id.clone()), DeviceOp::Screenshot)
        .await
        .expect("agent must retain access to acknowledged lease after server replacement");
    client
        .release(&lease.id)
        .await
        .expect("agent must still be able to release lease after server replacement");

    server_v2.shutdown().await.expect("shutdown v2");
}

#[tokio::test]
async fn daemon_compensates_takeover_when_client_drops_before_sending_ack() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("takeover-no-ack.sock");
    let backend = Arc::new(FakeDeviceBackend::new());
    let fleet = new_test_fleet(Arc::clone(&backend));
    let handle = DaemonServer::bind(sock.clone(), Arc::clone(&fleet) as Arc<dyn FleetControl>)
        .expect("bind")
        .spawn();

    let lease = fleet
        .acquire(AcquireRequest::ephemeral(AgentIdentity::new("claude")))
        .await
        .expect("acquire");

    let stream = UnixStream::connect(&sock).await.expect("connect");
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    write_frame(
        &mut write_half,
        &RequestEnvelope::new(
            DaemonRequest::PauseForHuman {
                device_id: lease.device_id.clone(),
            },
            None,
        ),
    )
    .await
    .expect("write pause");

    // Read the complete TakeoverTicket (proving the socket write SUCCEEDED), then drop the
    // connection WITHOUT sending ClientAck.
    let resp = read_frame::<_, DaemonResponse>(&mut reader)
        .await
        .expect("read response")
        .expect("expected takeover response");
    assert!(matches!(
        resp,
        DaemonResponse::Ok {
            payload: DaemonResult::Takeover(_)
        }
    ));
    drop((reader, write_half));

    wait_until(
        "server compensates takeover when ClientAck is missing",
        || async {
            fleet.list_devices().await.is_ok_and(|devices| {
                matches!(
                    devices.as_slice(),
                    [DeviceSnapshot {
                        state: DeviceState::AgentBound { .. },
                        ..
                    }]
                )
            })
        },
    )
    .await;

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_enforces_connection_limit_and_initial_read_timeout() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("limits.sock");
    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));
    let handle = DaemonServer::bind(sock.clone(), fleet)
        .expect("bind")
        .with_limits(DaemonLimits {
            max_connections: 2,
            max_pending_auth: 1,
            initial_read_timeout: Duration::from_millis(80),
        })
        .spawn();

    // 1. A silent client must time out promptly with a Protocol error.
    let silent = UnixStream::connect(&sock).await.expect("connect silent");
    let (read_half, _write_half) = silent.into_split();
    let mut reader = BufReader::new(read_half);
    let resp = tokio::time::timeout(
        Duration::from_secs(2),
        read_frame::<_, DaemonResponse>(&mut reader),
    )
    .await
    .expect("initial read timeout did not fire")
    .expect("read error")
    .expect("expected error frame");
    assert!(matches!(
        resp,
        DaemonResponse::Err {
            error: PodraError::Protocol { .. }
        }
    ));

    // 2. Once the timed-out slot is released, a normal client still succeeds.
    let client = DaemonClient::new(sock);
    let devices = client.list_devices().await.expect("client list_devices");
    assert!(devices.is_empty());

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_rejects_unsupported_protocol_version() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("proto-ver.sock");
    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));
    let handle = DaemonServer::bind(sock.clone(), fleet)
        .expect("bind")
        .spawn();

    let stream = UnixStream::connect(&sock).await.expect("connect");
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    write_half
        .write_all(b"{\"protocol_version\":999,\"method\":\"list_devices\"}\n")
        .await
        .expect("write mismatched version");
    write_half.flush().await.expect("flush");

    let resp = read_frame::<_, DaemonResponse>(&mut reader)
        .await
        .expect("read frame")
        .expect("response");
    match resp {
        DaemonResponse::Err {
            error: PodraError::Protocol { message },
        } => {
            assert!(
                message.contains("999") && message.contains("v1"),
                "expected version mismatch message, got: {message}"
            );
        }
        other => panic!("expected Protocol version mismatch error, got {other:?}"),
    }

    handle.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn daemon_auth_restricts_idle_device_controls_to_human_role() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let sock = temp_dir.path().join("idle-auth.sock");
    let fleet = new_test_fleet(Arc::new(FakeDeviceBackend::new()));

    let mut auth = DaemonAuth::new();
    let human_token = auth.issue_token(ClientRole::Human);
    let agent_token = auth.issue_token(ClientRole::Agent);
    let observer_token = auth.issue_token(ClientRole::Observer);

    let handle = DaemonServer::bind(sock.clone(), fleet)
        .expect("bind")
        .with_auth(auth)
        .spawn();

    let human = DaemonClient::new(sock.clone()).with_auth_token(human_token);
    let agent = DaemonClient::new(sock.clone()).with_auth_token(agent_token);
    let observer = DaemonClient::new(sock).with_auth_token(observer_token);

    assert!(matches!(
        agent.spawn_idle_device(DeviceSpec::default()).await,
        Err(PodraError::Forbidden { .. })
    ));
    assert!(matches!(
        observer.spawn_idle_device(DeviceSpec::default()).await,
        Err(PodraError::Forbidden { .. })
    ));

    let spawned = human
        .spawn_idle_device(DeviceSpec::default())
        .await
        .expect("human spawn_idle_device");

    assert!(matches!(
        agent.stop_idle_device(&spawned.id).await,
        Err(PodraError::Forbidden { .. })
    ));
    assert!(matches!(
        observer.stop_idle_device(&spawned.id).await,
        Err(PodraError::Forbidden { .. })
    ));

    human
        .stop_idle_device(&spawned.id)
        .await
        .expect("human stop_idle_device");

    handle.shutdown().await.expect("shutdown");
}

#[test]
fn compensation_action_requires_receipt_ack() {
    let lease_resp = DaemonResponse::Ok {
        payload: DaemonResult::Lease(Lease {
            id: LeaseId::new("lease-1"),
            device_id: DeviceId::new("emu-1"),
            serial: "emulator-5554".to_owned(),
            kind: DeviceKind::AndroidEmulator,
            agent: AgentIdentity::new("agent-a"),
            ephemeral: true,
            acquired_at_ms: 1,
            expires_at_ms: 2,
        }),
    };
    let takeover_resp = DaemonResponse::Ok {
        payload: DaemonResult::Takeover(TakeoverTicket {
            device_id: DeviceId::new("emu-1"),
            paused_lease_id: LeaseId::new("lease-1"),
            agent: AgentIdentity::new("agent-a"),
            since_ms: 10,
            takeover_id: 7,
        }),
    };

    assert!(ServerContext::compensation_action(false, &lease_resp).is_none());
    assert!(ServerContext::compensation_action(false, &takeover_resp).is_none());
    assert!(matches!(
        ServerContext::compensation_action(true, &lease_resp),
        Some(PendingCompensation::ReleaseLease(id)) if id == LeaseId::new("lease-1")
    ));
    assert!(matches!(
        ServerContext::compensation_action(true, &takeover_resp),
        Some(PendingCompensation::ResumeTakeover { device_id, takeover_id: 7 })
            if device_id == DeviceId::new("emu-1")
    ));
}
