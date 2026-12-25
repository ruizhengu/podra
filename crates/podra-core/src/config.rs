use std::path::PathBuf;
use std::time::Duration;

const GIB: u64 = 1024 * 1024 * 1024;

pub(crate) fn default_podra_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".podra")
}

/// Configuration for the `Fleet` control plane and local daemon transport.
#[derive(Debug, Clone)]
pub struct FleetConfig {
    /// Path to the Unix domain socket used by `podra-daemon`.
    pub socket_path: PathBuf,
    /// Minimum available host RAM that must remain free before spawning a new clone.
    pub host_ram_floor_bytes: u64,
    /// Estimated RAM reserved for each in-flight or newly spawned emulator clone.
    pub clone_ram_estimate_bytes: u64,
    /// Default lease TTL when `AcquireRequest::ttl_ms` is omitted.
    pub default_lease_ttl: Duration,
    /// Maximum duration an agent call parks during `HumanTakeover` before returning `PausedByHuman`.
    pub takeover_wait_timeout: Duration,
    /// Maximum duration a single backend call (`exec`, `snapshot`, `health_recover`, or
    /// cancelled-spawn `terminate`) may hold the per-device operation lock before timing out.
    pub backend_op_timeout: Duration,
    /// Starting even ADB console port (`5554, 5556, ...`).
    pub console_port_start: u16,
    /// Maximum number of concurrent managed emulator port pairs.
    pub max_emulator_slots: u16,
    /// Starting emulator gRPC port (`8554, 8556, ...`).
    pub grpc_port_start: u16,
    /// Capacity of the `FleetEvent` broadcast channel.
    pub event_channel_capacity: usize,
}

impl Default for FleetConfig {
    fn default() -> Self {
        let base_dir = default_podra_dir();
        Self {
            socket_path: base_dir.join("daemon.sock"),
            host_ram_floor_bytes: 4 * GIB,
            clone_ram_estimate_bytes: 2 * GIB,
            default_lease_ttl: Duration::from_secs(30 * 60),
            takeover_wait_timeout: Duration::from_secs(120),
            backend_op_timeout: Duration::from_secs(60),
            console_port_start: 5554,
            max_emulator_slots: 16,
            grpc_port_start: 8554,
            event_channel_capacity: 256,
        }
    }
}

/// Internal seam for probing currently available host RAM in bytes.
///
/// Production code defaults to [`SystemMemoryProbe`]; tests can inject a deterministic probe.
pub trait MemoryProbe: Send + Sync {
    /// Returns the estimated currently available host RAM in bytes.
    fn available_bytes(&self) -> u64;
}

/// Real host memory probe (Mach `host_statistics64` on macOS, `/proc/meminfo` on Linux).
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemMemoryProbe;

impl MemoryProbe for SystemMemoryProbe {
    fn available_bytes(&self) -> u64 {
        query_host_available_bytes()
    }
}

#[cfg(target_os = "macos")]
fn query_host_available_bytes() -> u64 {
    use std::mem::MaybeUninit;

    unsafe extern "C" {
        static mach_task_self_: libc::mach_port_t;
        fn mach_host_self() -> libc::mach_port_t;
        fn mach_port_deallocate(
            task: libc::mach_port_t,
            name: libc::mach_port_t,
        ) -> libc::kern_return_t;
    }

    // SAFETY: `sysconf(_SC_PAGESIZE)` is thread-safe and has no pointer arguments.
    let page_size_raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    let page_size = u64::try_from(page_size_raw).unwrap_or(16_384);

    let mut stats = MaybeUninit::<libc::vm_statistics64>::zeroed();
    let mut count = libc::HOST_VM_INFO64_COUNT;

    // SAFETY: `mach_host_self()` returns a Mach send right for the current host.
    let host_port = unsafe { mach_host_self() };

    // SAFETY: `host_port` is the host send right returned by `mach_host_self()`, and
    // `host_statistics64` writes `count` natural_t words into `stats` matching `HOST_VM_INFO64_COUNT`.
    let kr = unsafe {
        libc::host_statistics64(
            host_port,
            libc::HOST_VM_INFO64,
            stats.as_mut_ptr().cast::<libc::integer_t>(),
            &mut count,
        )
    };

    // SAFETY: `mach_host_self()` creates a Mach send right that must be deallocated to avoid leaking rights.
    unsafe {
        let _ = mach_port_deallocate(mach_task_self_, host_port);
    }

    if kr != libc::KERN_SUCCESS {
        return 0;
    }

    // SAFETY: `host_statistics64` succeeded and initialized `stats`.
    let stats = unsafe { stats.assume_init() };
    // `purgeable_count` overlaps with active/inactive queues in XNU, so sum only free + inactive
    // for a conservative available-memory estimate.
    let reclaimable_pages =
        u64::from(stats.free_count).saturating_add(u64::from(stats.inactive_count));
    reclaimable_pages.saturating_mul(page_size)
}

#[cfg(any(target_os = "linux", test))]
fn parse_proc_meminfo_available_bytes(contents: &str) -> u64 {
    for line in contents.lines() {
        if let Some(rest) = line.strip_prefix("MemAvailable:")
            && let Some(kb_str) = rest.split_whitespace().next()
            && let Ok(kb) = kb_str.parse::<u64>()
        {
            return kb.saturating_mul(1024);
        }
    }
    0
}

#[cfg(target_os = "linux")]
fn query_host_available_bytes() -> u64 {
    let Ok(contents) = std::fs::read_to_string("/proc/meminfo") else {
        return 0;
    };
    parse_proc_meminfo_available_bytes(&contents)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn query_host_available_bytes() -> u64 {
    0
}

#[cfg(test)]
mod tests {
    use super::parse_proc_meminfo_available_bytes;

    #[test]
    fn parse_proc_meminfo_extracts_available_bytes() {
        let sample = "\
MemTotal:       32768000 kB
MemFree:         2048000 kB
MemAvailable:   16384000 kB
Buffers:          512000 kB
";
        assert_eq!(
            parse_proc_meminfo_available_bytes(sample),
            16_384_000 * 1024
        );
        assert_eq!(parse_proc_meminfo_available_bytes("MemFree: 1024 kB\n"), 0);
        assert_eq!(
            parse_proc_meminfo_available_bytes("MemAvailable: not-a-number kB\n"),
            0
        );
    }
}
