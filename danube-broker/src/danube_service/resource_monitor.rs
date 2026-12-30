//! CPU, memory, disk and network use of this broker, for load reports.
//!
//! In a container, CPU and memory are measured against the container's own limits
//! (`cgroup.rs`). Everywhere else they describe the host. Rates are averages since the
//! previous sample.

mod cgroup;

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sysinfo::{
    get_current_pid, CpuRefreshKind, MemoryRefreshKind, Networks, ProcessRefreshKind,
    ProcessesToUpdate, RefreshKind, System,
};
use tokio::time::sleep;
use tracing::info;

use cgroup::Cgroup;

/// Shorter samples would report noise instead of an average.
const MIN_SAMPLE_TIME: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct ResourceUsage {
    /// 0 to 100, where 100 is every core this broker may use.
    pub(crate) cpu_percent: f64,
    /// 0 to 100. Memory held by processes, without the page cache.
    pub(crate) memory_percent: f64,
    /// Bytes read and written by this broker.
    pub(crate) disk_bytes_per_sec: u64,
    /// Bytes received and sent, without the loopback interface.
    pub(crate) network_bytes_per_sec: u64,
}

pub(crate) struct ResourceMonitor {
    /// The container's cgroup. `None` outside containers.
    cgroup: Option<Cgroup>,
    system: System,
    networks: Networks,
    previous: Counters,
}

/// Values that only grow.
struct Counters {
    at: Instant,
    /// CPU time used by the container.
    cpu_time: Option<Duration>,
    disk_bytes: u64,
    network_bytes: u64,
}

impl ResourceMonitor {
    pub(crate) fn new() -> Self {
        let cgroup = Cgroup::of_this_container();
        info!(container = cgroup.is_some(), "resource monitoring started");
        let system = System::new_with_specifics(
            RefreshKind::nothing()
                .with_cpu(CpuRefreshKind::nothing().with_cpu_usage())
                .with_memory(MemoryRefreshKind::nothing().with_ram()),
        );
        let mut monitor = Self {
            cgroup,
            system,
            networks: Networks::new_with_refreshed_list(),
            previous: Counters {
                at: Instant::now(),
                cpu_time: None,
                disk_bytes: 0,
                network_bytes: 0,
            },
        };
        monitor.previous = monitor.read_counters();
        monitor
    }

    /// Usage since the previous sample. Waits when that was less than a second ago.
    pub(crate) async fn sample(&mut self) -> ResourceUsage {
        sleep(MIN_SAMPLE_TIME.saturating_sub(self.previous.at.elapsed())).await;
        self.system.refresh_cpu_usage();
        self.system.refresh_memory();
        let now = self.read_counters();
        let elapsed = now.at.duration_since(self.previous.at);

        let usage = ResourceUsage {
            cpu_percent: self
                .container_cpu_percent(&now, elapsed)
                .unwrap_or_else(|| f64::from(self.system.global_cpu_usage()))
                .clamp(0.0, 100.0),
            memory_percent: self
                .container_memory_percent()
                .unwrap_or_else(|| percent(self.system.used_memory(), self.system.total_memory()))
                .clamp(0.0, 100.0),
            disk_bytes_per_sec: per_second(self.previous.disk_bytes, now.disk_bytes, elapsed),
            network_bytes_per_sec: per_second(
                self.previous.network_bytes,
                now.network_bytes,
                elapsed,
            ),
        };
        self.previous = now;
        usage
    }

    /// CPU time used since the previous sample, divided by what the container may use: its
    /// limit, or every core without one.
    fn container_cpu_percent(&self, now: &Counters, elapsed: Duration) -> Option<f64> {
        let used = now.cpu_time?.checked_sub(self.previous.cpu_time?)?;
        let cores = self.cgroup.as_ref()?.cpu_limit().unwrap_or_else(|| {
            std::thread::available_parallelism().map_or(1.0, |cores| cores.get() as f64)
        });
        Some(used.as_secs_f64() / (elapsed.as_secs_f64() * cores) * 100.0)
    }

    fn container_memory_percent(&self) -> Option<f64> {
        let cgroup = self.cgroup.as_ref()?;
        let host = self.system.total_memory();
        let available = cgroup.memory_limit().map_or(host, |limit| limit.min(host));
        Some(percent(cgroup.process_memory()?, available))
    }

    fn read_counters(&mut self) -> Counters {
        self.networks.refresh(true);
        let network_bytes = self
            .networks
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "lo" | "lo0"))
            .map(|(_, n)| n.total_received() + n.total_transmitted())
            .sum();
        Counters {
            at: Instant::now(),
            cpu_time: self.cgroup.as_ref().and_then(Cgroup::cpu_time),
            disk_bytes: self.disk_bytes().unwrap_or(0),
            network_bytes,
        }
    }

    fn disk_bytes(&mut self) -> Option<u64> {
        let pid = get_current_pid().ok()?;
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            false,
            ProcessRefreshKind::nothing()
                .with_disk_usage()
                .without_tasks(),
        );
        let usage = self.system.process(pid)?.disk_usage();
        Some(usage.total_read_bytes + usage.total_written_bytes)
    }
}

fn percent(used: u64, available: u64) -> f64 {
    if available == 0 {
        return 0.0;
    }
    used as f64 / available as f64 * 100.0
}

/// A counter that went back (an interface disappeared) counts as no traffic.
fn per_second(before: u64, now: u64, elapsed: Duration) -> u64 {
    (now.saturating_sub(before) as f64 / elapsed.as_secs_f64()) as u64
}

#[cfg(test)]
#[path = "resource_monitor_test.rs"]
mod tests;
