use super::*;

const GIB: u64 = 1 << 30;

#[test]
fn reserve_parses_percent_and_sizes() {
    assert_eq!("5%".parse(), Ok(DiskReserve::Percent(5.0)));
    assert_eq!(" 2.5 % ".parse(), Ok(DiskReserve::Percent(2.5)));
    assert_eq!("2GiB".parse(), Ok(DiskReserve::Bytes(2 * GIB)));
    assert_eq!("500MB".parse(), Ok(DiskReserve::Bytes(500_000_000)));
    assert_eq!("64 mib".parse(), Ok(DiskReserve::Bytes(64 << 20)));
    assert_eq!("1048576".parse(), Ok(DiskReserve::Bytes(1 << 20)));
    assert!("100%".parse::<DiskReserve>().is_err());
    assert!("lots".parse::<DiskReserve>().is_err());
    assert!("5TB".parse::<DiskReserve>().is_err(), "unknown unit");
    assert_eq!(DiskReserve::default(), DiskReserve::Percent(5.0));
}

#[test]
fn reserve_in_bytes() {
    assert_eq!(DiskReserve::Percent(5.0).bytes(100 * GIB), 5 * GIB);
    assert_eq!(DiskReserve::Bytes(GIB).bytes(100 * GIB), GIB);
}

#[test]
fn refuses_below_reserve_and_resumes_with_hysteresis() {
    let g = DiskGuard::new("/unused", DiskReserve::Bytes(GIB));
    assert!(!g.is_low());
    assert!(!g.update(GIB + 1, 100 * GIB), "above the reserve");
    assert!(g.update(GIB - 1, 100 * GIB), "below the reserve: refuse");
    assert!(g.is_low());
    // Just above the reserve is not enough to resume (no flapping).
    assert!(g.update(GIB + (1 << 20), 100 * GIB));
    // Resume at reserve + max(5% of reserve, 16 MiB) = 1 GiB + 51.2 MiB.
    assert!(!g.update(GIB + GIB / 20 + 1, 100 * GIB));
    assert!(!g.is_low());
}

#[cfg(unix)]
#[test]
fn samples_a_real_filesystem() {
    let dir = tempfile::tempdir().unwrap();
    let (free, total) = free_space(dir.path()).unwrap();
    assert!(total > 0 && free <= total);

    let fine = DiskGuard::new(dir.path(), DiskReserve::Bytes(0));
    fine.sample();
    assert!(!fine.is_low());
    let tight = DiskGuard::new(dir.path(), DiskReserve::Bytes(u64::MAX));
    tight.sample();
    assert!(tight.is_low(), "a reserve larger than the disk refuses");
}
