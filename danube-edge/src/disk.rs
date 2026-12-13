//! Free-space guard for the edge WAL disk.
//!
//! During a long cloud outage the edge keeps every message until it is
//! replicated, so its disk can fill. The rule (ADR 0012): below a free-space
//! reserve the edge **refuses** new messages (QoS 1 gets no `PUBACK`, QoS 0 is
//! dropped and counted) and **never deletes** unreplicated data. The reserve
//! is kept before the disk is actually full, so a WAL write never fails
//! half-way.
//!
//! A background task samples the free space every second; the ingest path
//! only reads an atomic flag.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tokio::sync::watch;
use tracing::{error, info, warn};

/// How often the free space is sampled.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

/// Free space to keep on the WAL disk: a percentage of the disk or a size.
///
/// Parsed from `"5%"`, `"2GiB"`, `"500MB"`, `"1048576"`. Default: `5%`.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(try_from = "String")]
pub enum DiskReserve {
    Percent(f64),
    Bytes(u64),
}

impl Default for DiskReserve {
    fn default() -> Self {
        DiskReserve::Percent(5.0)
    }
}

impl DiskReserve {
    /// The reserve in bytes for a disk of `total` bytes.
    pub fn bytes(&self, total: u64) -> u64 {
        match *self {
            DiskReserve::Percent(p) => (total as f64 * p / 100.0) as u64,
            DiskReserve::Bytes(b) => b,
        }
    }
}

impl FromStr for DiskReserve {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();
        if let Some(p) = s.strip_suffix('%') {
            let p: f64 = p
                .trim()
                .parse()
                .map_err(|_| format!("invalid percentage '{s}'"))?;
            if !(0.0..100.0).contains(&p) {
                return Err(format!("percentage must be 0 to 99.99, got '{s}'"));
            }
            return Ok(DiskReserve::Percent(p));
        }
        let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
        let (num, unit) = s.split_at(split);
        let num: u64 = num
            .parse()
            .map_err(|_| format!("invalid size '{s}' (examples: 5%, 2GiB, 500MB)"))?;
        let mult: u64 = match unit.trim().to_ascii_lowercase().as_str() {
            "" | "b" => 1,
            "kb" => 1_000,
            "mb" => 1_000_000,
            "gb" => 1_000_000_000,
            "kib" => 1 << 10,
            "mib" => 1 << 20,
            "gib" => 1 << 30,
            other => return Err(format!("unknown size unit '{other}' in '{s}'")),
        };
        Ok(DiskReserve::Bytes(num.saturating_mul(mult)))
    }
}

impl TryFrom<String> for DiskReserve {
    type Error = String;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

impl fmt::Display for DiskReserve {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DiskReserve::Percent(p) => write!(f, "{p}%"),
            DiskReserve::Bytes(b) => write!(f, "{b} bytes"),
        }
    }
}

/// Tracks whether the WAL disk is below its reserve.
pub struct DiskGuard {
    path: PathBuf,
    reserve: DiskReserve,
    low: AtomicBool,
    free: AtomicU64,
}

impl DiskGuard {
    pub fn new(path: impl Into<PathBuf>, reserve: DiskReserve) -> Arc<Self> {
        Arc::new(Self {
            path: path.into(),
            reserve,
            low: AtomicBool::new(false),
            free: AtomicU64::new(u64::MAX),
        })
    }

    /// `true` while free space is below the reserve: refuse new messages.
    pub fn is_low(&self) -> bool {
        self.low.load(Ordering::Relaxed)
    }

    /// Apply one sample. The refusal starts below the reserve and ends only
    /// once free space is a little above it (5% of the reserve, at least
    /// 16 MiB), so it does not flap on every write. Returns the new state.
    pub(crate) fn update(&self, free: u64, total: u64) -> bool {
        let reserve = self.reserve.bytes(total);
        let was_low = self.low.load(Ordering::Relaxed);
        let resume_at = reserve.saturating_add((reserve / 20).max(16 << 20));
        let low = if was_low {
            free < resume_at
        } else {
            free < reserve
        };
        self.free.store(free, Ordering::Relaxed);
        self.low.store(low, Ordering::Relaxed);

        metrics::gauge!("edge_wal_disk_free_bytes").set(free as f64);
        metrics::gauge!("edge_wal_disk_total_bytes").set(total as f64);
        metrics::gauge!("edge_wal_disk_low").set(if low { 1.0 } else { 0.0 });

        if low && !was_low {
            error!(
                path = %self.path.display(),
                free_bytes = free,
                reserve_bytes = reserve,
                "edge WAL disk below its free-space reserve: refusing MQTT messages \
                 (QoS 1 gets no PUBACK, QoS 0 is dropped) until space is freed; \
                 unreplicated data is never deleted"
            );
        } else if !low && was_low {
            info!(
                path = %self.path.display(),
                free_bytes = free,
                "edge WAL disk back above its reserve: accepting MQTT messages again"
            );
        }
        low
    }

    /// Sample the disk once. On error the previous state is kept.
    pub fn sample(&self) {
        match free_space(&self.path) {
            Ok((free, total)) => {
                self.update(free, total);
            }
            Err(e) => warn!(
                path = %self.path.display(),
                error = %e,
                "cannot read free space of the edge WAL disk"
            ),
        }
    }

    /// Sample now, then every second until `shutdown` turns `true`.
    pub fn spawn_sampler(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        self.sample();
        info!(
            path = %self.path.display(),
            reserve = %self.reserve,
            "edge WAL disk guard started"
        );
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SAMPLE_INTERVAL);
            loop {
                tokio::select! {
                    _ = tick.tick() => self.sample(),
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
        });
    }
}

/// `(available to unprivileged writers, total)` bytes of the filesystem
/// holding `path`.
#[cfg(unix)]
fn free_space(path: &std::path::Path) -> std::io::Result<(u64, u64)> {
    let st = rustix::fs::statvfs(path)?;
    Ok((
        st.f_bavail.saturating_mul(st.f_frsize),
        st.f_blocks.saturating_mul(st.f_frsize),
    ))
}

#[cfg(not(unix))]
fn free_space(_path: &std::path::Path) -> std::io::Result<(u64, u64)> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "free-space check is only supported on Unix",
    ))
}

#[cfg(test)]
#[path = "disk_test.rs"]
mod tests;
