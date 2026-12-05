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
    let recreated = String::from_utf8(peek(&topic).stdout).unwrap();
    assert!(
        !recreated.contains(r#"{"old":1}"#),
        "deleted message came back: {recreated}"
    );
    assert!(
        recreated.contains(r#"[offset=0]"#) && recreated.contains(r#"{"new":1}"#),
        "recreated topic must start at offset 0: {recreated}"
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
