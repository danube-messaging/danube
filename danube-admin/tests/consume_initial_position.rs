//! `danube consume --initial-position` (danube-messaging/danube#263): a new subscription
//! reads what the topic already holds with `earliest`, and only new messages by default.

mod common;
use assert_cmd::assert::OutputAssertExt;
use common::*;
use std::time::Duration;

/// Run the CLI for at most `secs` seconds (a consumer without a limit never exits).
fn run_for(args: &[&str], secs: u64) -> std::process::Output {
    let mut cmd = cli();
    cmd.args(args);
    assert_cmd::Command::from_std(cmd)
        .timeout(Duration::from_secs(secs))
        .output()
        .expect("run danube")
}

fn offsets(stdout: &[u8]) -> Vec<u64> {
    String::from_utf8_lossy(stdout)
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter_map(|v| v.get("offset").and_then(|o| o.as_u64()))
        .collect()
}

#[test]
fn consume_from_earliest_reads_existing_messages() {
    let ns = unique_ns();
    create_ns(&ns);
    let topic = format!("/{ns}/history");

    for i in 0..3 {
        cli()
            .args(["produce", &topic, "-m", &format!("{{\"n\":{i}}}"), "-r"])
            .assert()
            .success();
    }

    let out = run_for(
        &[
            "consume",
            &topic,
            "-s",
            "replay",
            "--initial-position",
            "earliest",
            "-l",
            "3",
            "-o",
            "jsonl",
        ],
        20,
    );
    assert!(
        out.status.success(),
        "consume failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(offsets(&out.stdout), vec![0, 1, 2]);

    // Default (latest): a new subscription gets nothing that was already published
    let out = run_for(&["consume", &topic, "-s", "fresh", "-o", "jsonl"], 3);
    assert!(
        offsets(&out.stdout).is_empty(),
        "latest read old messages: {}",
        String::from_utf8_lossy(&out.stdout)
    );

    cli().args(["topic", "delete", &topic]).assert().success();
    delete_ns(&ns);
}
