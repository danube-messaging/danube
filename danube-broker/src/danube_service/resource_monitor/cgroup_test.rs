use super::*;

/// A cgroup directory with these files.
fn files(files: &[(&str, &str)]) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    for (path, content) in files {
        let path = root.path().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    root
}

#[test]
fn v2_reads_usage_and_limits() {
    let root = files(&[
        ("cgroup.controllers", "cpu memory"),
        ("cpu.stat", "usage_usec 2500000\nuser_usec 2000000\n"),
        ("cpu.max", "150000 100000\n"),
        ("memory.current", "900"),
        ("memory.stat", "anon 200\nfile 700\nanon_thp 5\n"),
        ("memory.max", "1000\n"),
    ]);
    let cgroup = Cgroup::open(root.path(), "0::/\n").unwrap();
    assert_eq!(cgroup.cpu_time(), Some(Duration::from_millis(2500)));
    assert_eq!(cgroup.cpu_limit(), Some(1.5));
    assert_eq!(cgroup.process_memory(), Some(200), "without the page cache");
    assert_eq!(cgroup.memory_limit(), Some(1000));
}

#[test]
fn v2_without_limits() {
    let root = files(&[
        ("cgroup.controllers", ""),
        ("cpu.stat", "usage_usec 1\n"),
        ("cpu.max", "max 100000\n"),
        ("memory.max", "max\n"),
    ]);
    let cgroup = Cgroup::open(root.path(), "0::/\n").unwrap();
    assert_eq!(cgroup.cpu_limit(), None);
    assert_eq!(cgroup.memory_limit(), None);
}

/// With `--cgroupns=host` the container sees the cgroups of the whole host.
#[test]
fn v2_finds_the_container_in_the_host_tree() {
    let root = files(&[
        ("cgroup.controllers", ""),
        ("cpu.stat", "usage_usec 999\n"),
        ("docker/abc/cpu.stat", "usage_usec 5\n"),
    ]);
    let cgroup = Cgroup::open(root.path(), "0::/docker/abc\n").unwrap();
    assert_eq!(cgroup.cpu_time(), Some(Duration::from_micros(5)));
}

#[test]
fn v1_reads_usage_and_limits() {
    let root = files(&[
        ("cpuacct/cpuacct.usage", "3000000000\n"),
        ("cpu/cpu.cfs_quota_us", "50000\n"),
        ("cpu/cpu.cfs_period_us", "100000\n"),
        ("memory/memory.stat", "cache 700\nrss 100\ntotal_rss 200\n"),
        ("memory/memory.limit_in_bytes", "1000\n"),
    ]);
    let cgroup = Cgroup::open(root.path(), "").unwrap();
    assert_eq!(cgroup.cpu_time(), Some(Duration::from_secs(3)));
    assert_eq!(cgroup.cpu_limit(), Some(0.5));
    assert_eq!(cgroup.process_memory(), Some(200));
    assert_eq!(cgroup.memory_limit(), Some(1000));

    fs::write(root.path().join("cpu/cpu.cfs_quota_us"), "-1\n").unwrap();
    assert_eq!(cgroup.cpu_limit(), None);
}

#[test]
fn no_cgroup_files() {
    assert!(Cgroup::open(files(&[]).path(), "").is_none());
}
