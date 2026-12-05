//! A deleted topic is gone: describe and peek say so, and a topic recreated with the
//! same name starts empty at offset 0 (danube-messaging/danube#262).

mod common;
use assert_cmd::assert::OutputAssertExt;
use common::*;
use std::thread::sleep;
use std::time::Duration;

fn peek(topic: &str) -> std::process::Output {
    cli()
        .args(["topic", "peek", topic])
        .output()
        .expect("run topic peek")
}

/// The cluster deletes stored data on the owning broker in the background, and refuses
/// to recreate the name until that is done: retry the produce for a few seconds.
fn produce_until_accepted(topic: &str, payload: &str) {
    for _ in 0..20 {
        let out = cli()
            .args(["produce", topic, "-m", payload, "-r"])
            .output()
            .expect("run produce");
        if out.status.success() {
            return;
        }
        sleep(Duration::from_millis(500));
    }
    panic!("produce to {topic} was not accepted after the delete");
}

#[test]
fn deleted_topic_is_gone_and_recreated_topic_starts_empty() {
    let ns = unique_ns();
    let topic = format!("/{}/delete-me", ns);
    create_ns(&ns);

    cli()
        .args(["produce", &topic, "-m", r#"{"old":1}"#, "-r"])
        .assert()
        .success();
    let before = String::from_utf8(peek(&topic).stdout).unwrap();
    assert!(
        before.contains(r#"{"old":1}"#),
        "peek before delete: {before}"
    );

    cli().args(["topic", "delete", &topic]).assert().success();

    // describe and peek report the topic as missing instead of answering for it
    cli().args(["topic", "describe", &topic]).assert().failure();
    let after = peek(&topic);
    assert!(
        !after.status.success(),
        "peek of a deleted topic must fail, got: {}",
        String::from_utf8_lossy(&after.stdout)
    );

    produce_until_accepted(&topic, r#"{"new":1}"#);
    let out = peek(&topic);
    let recreated = String::from_utf8_lossy(&out.stdout);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !recreated.contains(r#"{"old":1}"#),
        "deleted message came back: {recreated}"
    );
    assert!(
        recreated.contains(r#"[offset=0]"#) && recreated.contains(r#"{"new":1}"#),
        "recreated topic must start at offset 0: stdout: {recreated} stderr: {err}"
    );

    cli().args(["topic", "delete", &topic]).assert().success();
    delete_ns(&ns);
}

#[test]
fn describe_and_peek_of_unknown_topic_fail() {
    let ns = unique_ns();
    create_ns(&ns);
    let topic = format!("/{}/never-created", ns);

    cli().args(["topic", "describe", &topic]).assert().failure();
    assert!(!peek(&topic).status.success());

    delete_ns(&ns);
}

fn topic_names(ns: &str) -> Vec<String> {
    let out = cli()
        .args(["topic", "list", "--namespace", ns, "--output", "json"])
        .output()
        .expect("run topic list");
    let arr: Vec<serde_json::Value> =
        serde_json::from_slice(&out.stdout).expect("valid JSON array");
    arr.iter()
        .filter_map(|v| v.get("name").and_then(|n| n.as_str()).map(String::from))
        .collect()
}

/// Topic names that share a prefix stay separate: `orders` is not `orders-v2` or
/// `orders-dlq`, and only `-part-<digits>` names are partitions.
#[test]
fn topics_sharing_a_prefix_stay_separate() {
    let ns = unique_ns();
    create_ns(&ns);
    let orders = format!("/{ns}/orders");
    let v2 = format!("/{ns}/orders-v2");
    let dlq = format!("/{ns}/orders-dlq");

    cli()
        .args(["topic", "create", &v2, "--partitions", "2"])
        .assert()
        .success();
    cli().args(["topic", "create", &dlq]).assert().success();

    // `orders` does not exist: it must not be described, deleted, or blocked by them
    cli()
        .args(["topic", "describe", &orders])
        .assert()
        .failure();
    cli().args(["topic", "delete", &orders]).assert().failure();
    let names = topic_names(&ns);
    assert!(
        names.contains(&format!("{v2}-part-0")) && names.contains(&format!("{v2}-part-1")),
        "deleting {orders} removed {v2}'s partitions: {names:?}"
    );
    cli().args(["topic", "create", &orders]).assert().success();

    // A single partition can not be deleted, only the whole topic
    cli()
        .args(["topic", "delete", &format!("{v2}-part-0")])
        .assert()
        .failure();

    // `-part-` without a number is an ordinary name
    let spare = format!("/{ns}/spare-part-orders");
    cli().args(["topic", "create", &spare]).assert().success();
    cli().args(["topic", "delete", &spare]).assert().success();

    for t in [&orders, &v2, &dlq] {
        cli().args(["topic", "delete", t]).assert().success();
    }
    delete_ns(&ns);
}
