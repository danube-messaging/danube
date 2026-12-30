use super::*;
use std::io::Write;

#[test]
fn rates_are_per_second() {
    let elapsed = Duration::from_secs(30);
    assert_eq!(per_second(1_000, 31_000, elapsed), 1_000);
    assert_eq!(per_second(5_000, 100, elapsed), 0, "the counter went back");
    assert_eq!(percent(1, 4), 25.0);
    assert_eq!(percent(1, 0), 0.0);
}

/// The real monitor on this machine: writes show up as a rate, then go away.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn disk_writes_are_a_rate_not_a_total() {
    const WRITTEN: usize = 32 * 1024 * 1024;
    let mut monitor = ResourceMonitor::new();
    // Next to the build, because /tmp is often in memory.
    let mut file = tempfile::tempfile_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    file.write_all(&vec![1u8; WRITTEN]).unwrap();
    file.sync_all().unwrap();

    let busy = monitor.sample().await;
    let idle = monitor.sample().await;

    assert!(busy.disk_bytes_per_sec > 1024 * 1024, "{busy:?}");
    assert!(
        idle.disk_bytes_per_sec < busy.disk_bytes_per_sec,
        "{idle:?} after {busy:?}"
    );
    assert!((0.0..=100.0).contains(&busy.cpu_percent));
    assert!(busy.memory_percent > 0.0 && busy.memory_percent <= 100.0);
}
