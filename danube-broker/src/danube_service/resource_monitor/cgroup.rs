//! CPU and memory of a container, from the cgroup files (v1 and v2).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

const CGROUP_ROOT: &str = "/sys/fs/cgroup";

#[derive(Debug)]
pub(super) enum Cgroup {
    /// One directory with every file.
    V2(PathBuf),
    /// One directory per controller (`memory`, `cpu`, `cpuacct`) under this one.
    V1(PathBuf),
}

impl Cgroup {
    /// `None` when this process does not run in a container.
    pub(super) fn of_this_container() -> Option<Self> {
        let own = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
        let in_container = Path::new("/.dockerenv").exists()
            || Path::new("/run/.containerenv").exists()
            || std::env::var_os("KUBERNETES_SERVICE_HOST").is_some()
            || own.contains("docker")
            || own.contains("kubepods");
        if !in_container {
            return None;
        }
        Self::open(Path::new(CGROUP_ROOT), &own)
    }

    /// `own` is the content of `/proc/self/cgroup`. With v2 it is `0::/`, or the full path
    /// when the container shares the cgroup namespace of the host.
    fn open(root: &Path, own: &str) -> Option<Self> {
        if root.join("cgroup.controllers").exists() {
            let path = own.lines().find_map(|line| line.strip_prefix("0::/"));
            let dir = root.join(path.unwrap_or_default());
            let found = dir.join("cpu.stat").exists();
            return Some(Self::V2(if found { dir } else { root.to_path_buf() }));
        }
        root.join("memory")
            .exists()
            .then(|| Self::V1(root.to_path_buf()))
    }

    /// CPU time used since the container started.
    pub(super) fn cpu_time(&self) -> Option<Duration> {
        match self {
            Self::V2(dir) => field(&dir.join("cpu.stat"), "usage_usec").map(Duration::from_micros),
            Self::V1(root) => number(&root.join("cpuacct/cpuacct.usage")).map(Duration::from_nanos),
        }
    }

    /// How many cores the container may use. `None` without a limit.
    pub(super) fn cpu_limit(&self) -> Option<f64> {
        let (quota, period): (u64, u64) = match self {
            Self::V2(dir) => {
                // "50000 100000" is half a core, "max 100000" is no limit.
                let limit = fs::read_to_string(dir.join("cpu.max")).ok()?;
                let (quota, period) = limit.trim().split_once(' ')?;
                (quota.parse().ok()?, period.parse().ok()?)
            }
            // -1 is no limit, and does not parse as a number here.
            Self::V1(root) => (
                number(&root.join("cpu/cpu.cfs_quota_us"))?,
                number(&root.join("cpu/cpu.cfs_period_us"))?,
            ),
        };
        (quota > 0 && period > 0).then(|| quota as f64 / period as f64)
    }

    /// Bytes held by the processes. The page cache is left out: the kernel takes it back
    /// when needed, and writing a WAL fills it on a healthy broker.
    pub(super) fn process_memory(&self) -> Option<u64> {
        match self {
            Self::V2(dir) => field(&dir.join("memory.stat"), "anon"),
            Self::V1(root) => field(&root.join("memory/memory.stat"), "total_rss"),
        }
    }

    /// `None` without a limit. With v1, no limit is a huge number.
    pub(super) fn memory_limit(&self) -> Option<u64> {
        match self {
            Self::V2(dir) => number(&dir.join("memory.max")),
            Self::V1(root) => number(&root.join("memory/memory.limit_in_bytes")),
        }
    }
}

fn number(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// The value of a `name value` line.
fn field(path: &Path, name: &str) -> Option<u64> {
    let content = fs::read_to_string(path).ok()?;
    let (_, value) = content
        .lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(key, _)| *key == name)?;
    value.trim().parse().ok()
}

#[cfg(test)]
#[path = "cgroup_test.rs"]
mod tests;
