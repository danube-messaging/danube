extern crate danube_client;

use anyhow::{bail, Context, Result};
use danube_client::{DanubeClient, SubType};
use serde::Deserialize;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Command;
use tokio::time::{sleep, timeout, Duration};

#[path = "test_utils.rs"]
mod test_utils;

#[derive(Debug, Clone, PartialEq, Eq)]
struct FailurePolicySpec {
    max_redelivery_count: u32,
    ack_timeout_ms: u64,
    base_redelivery_delay_ms: u64,
    max_redelivery_delay_ms: u64,
    backoff_strategy: &'static str,
    dead_letter_topic: Option<String>,
    poison_policy: &'static str,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct FailurePolicyDescription {
    max_redelivery_count: u32,
    ack_timeout_ms: u64,
    base_redelivery_delay_ms: u64,
    max_redelivery_delay_ms: u64,
    backoff_strategy: String,
    dead_letter_topic: Option<String>,
    poison_policy: String,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")))
        .to_path_buf()
}

fn resolve_existing_path(path: impl AsRef<Path>) -> Option<PathBuf> {
    let path = path.as_ref();
    let candidates = if path.is_absolute() {
        vec![path.to_path_buf()]
    } else {
        let mut candidates = Vec::new();
        if let Ok(current_dir) = std::env::current_dir() {
            candidates.push(current_dir.join(path));
        }
        candidates.push(PathBuf::from(path));
        candidates.push(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(path));
        candidates.push(workspace_root().join(path));
        candidates
    };

    candidates.into_iter().find(|candidate| candidate.exists())
}

fn admin_cli() -> (Command, String) {
    let mut resolved_program = None;

    if let Ok(bin) = std::env::var("DANUBE_BIN") {
        resolved_program = resolve_existing_path(&bin).or_else(|| Some(PathBuf::from(bin)));
    }

    if resolved_program.is_none() {
        resolved_program = resolve_existing_path("./target/release/danube");
    }
    if resolved_program.is_none() {
        resolved_program = resolve_existing_path("./target/debug/danube");
    }

    let (mut cmd, program_description) = if let Some(program) = resolved_program {
        let description = program.display().to_string();
        let c = Command::new(&program);
        (c, description)
    } else {
        let mut cargo = Command::new("cargo");
        cargo.current_dir(workspace_root());
        cargo.args(["run", "-p", "danube-broker", "--bin", "danube", "--"]);
        (
            cargo,
            "cargo run -p danube-broker --bin danube --".to_string(),
        )
    };

    cmd.env(
        "DANUBE_ENDPOINT",
        std::env::var("DANUBE_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:6650".into()),
    );
    (cmd, program_description)
}

fn run_admin<S: AsRef<OsStr>>(args: &[S]) -> Result<String> {
    let (mut cmd, program_description) = admin_cli();
    let output = cmd
        .args(args)
        .output()
        .with_context(|| format!("failed to execute danube using {}", program_description))?;

    if !output.status.success() {
        bail!(
            "danube failed using {}\nstdout:\n{}\nstderr:\n{}",
            program_description,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    String::from_utf8(output.stdout).context("danube output was not valid utf-8")
}

/// Admin endpoint of a broker that does not own `topic`; `None` with one broker.
fn non_owner_admin_endpoint(topic: &str) -> Result<Option<String>> {
    let described: serde_json::Value = serde_json::from_str(&run_admin(&[
        "topic", "describe", topic, "--output", "json",
    ])?)?;
    let owner = described["broker_id"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    let brokers: Vec<serde_json::Value> =
        serde_json::from_str(&run_admin(&["broker", "list", "--output", "json"])?)?;
    Ok(brokers
        .iter()
        .filter(|b| b["broker_id"].as_str() != Some(owner.as_str()))
        .find_map(|b| b["admin_addr"].as_str().map(str::to_string)))
}

fn create_topic(topic: &str, dispatch_strategy: &str) -> Result<()> {
    let args = vec![
        "topic".to_string(),
        "create".to_string(),
        topic.to_string(),
        "--dispatch-strategy".to_string(),
        dispatch_strategy.to_string(),
    ];
    let _ = run_admin(&args)?;
    Ok(())
}

fn set_failure_policy(
    topic: &str,
    subscription: &str,
    failure_policy: &FailurePolicySpec,
) -> Result<()> {
    let mut args = vec![
        "topic".to_string(),
        "subscription".to_string(),
        "failure-policy".to_string(),
        "set".to_string(),
        topic.to_string(),
        "--subscription".to_string(),
        subscription.to_string(),
        "--max-redelivery-count".to_string(),
        failure_policy.max_redelivery_count.to_string(),
        "--ack-timeout-ms".to_string(),
        failure_policy.ack_timeout_ms.to_string(),
        "--base-redelivery-delay-ms".to_string(),
        failure_policy.base_redelivery_delay_ms.to_string(),
        "--max-redelivery-delay-ms".to_string(),
        failure_policy.max_redelivery_delay_ms.to_string(),
        "--backoff-strategy".to_string(),
        failure_policy.backoff_strategy.to_string(),
        "--poison-policy".to_string(),
        failure_policy.poison_policy.to_string(),
    ];

    if let Some(dead_letter_topic) = failure_policy.dead_letter_topic.as_ref() {
        args.push("--dead-letter-topic".to_string());
        args.push(dead_letter_topic.clone());
    }

    let _ = run_admin(&args)?;

    let stored = get_failure_policy(topic, subscription)?;

    assert_eq!(
        stored.max_redelivery_count,
        failure_policy.max_redelivery_count
    );
    assert_eq!(stored.ack_timeout_ms, failure_policy.ack_timeout_ms);
    assert_eq!(
        stored.base_redelivery_delay_ms,
        failure_policy.base_redelivery_delay_ms
    );
    assert_eq!(
        stored.max_redelivery_delay_ms,
        failure_policy.max_redelivery_delay_ms
    );
    assert_eq!(stored.backoff_strategy, failure_policy.backoff_strategy);
    assert_eq!(stored.dead_letter_topic, failure_policy.dead_letter_topic);
    assert_eq!(stored.poison_policy, failure_policy.poison_policy);

    Ok(())
}

fn get_failure_policy(topic: &str, subscription: &str) -> Result<FailurePolicyDescription> {
    let args = vec![
        "topic".to_string(),
        "subscription".to_string(),
        "failure-policy".to_string(),
        "get".to_string(),
        topic.to_string(),
        "--subscription".to_string(),
        subscription.to_string(),
        "--output".to_string(),
        "json".to_string(),
    ];
    let body = run_admin(&args)?;
    serde_json::from_str(&body).context("failed to parse failure policy output")
}

fn fixed_failure_policy(
    max_redelivery_count: u32,
    ack_timeout_ms: u64,
    poison_policy: &'static str,
    dead_letter_topic: Option<String>,
) -> FailurePolicySpec {
    FailurePolicySpec {
        max_redelivery_count,
        ack_timeout_ms,
        base_redelivery_delay_ms: 50,
        max_redelivery_delay_ms: 50,
        backoff_strategy: "fixed",
        dead_letter_topic,
        poison_policy,
    }
}

async fn create_reliable_producer(
    client: &DanubeClient,
    topic: &str,
    producer_name: &str,
) -> Result<danube_client::Producer> {
    let mut producer = client
        .new_producer()
        .with_topic(topic)
        .with_name(producer_name)
        .with_reliable_dispatch()
        .build()?;
    producer.create().await?;
    Ok(producer)
}

async fn create_consumer(
    client: &DanubeClient,
    topic: &str,
    consumer_name: &str,
    subscription: &str,
    sub_type: SubType,
) -> Result<danube_client::Consumer> {
    let mut consumer = client
        .new_consumer()
        .with_topic(topic.to_string())
        .with_consumer_name(consumer_name.to_string())
        .with_subscription(subscription.to_string())
        .with_subscription_type(sub_type)
        .build()?;
    consumer.subscribe().await?;
    Ok(consumer)
}

/// Verifies that a reliable exclusive subscription redelivers the same message
/// after the consumer issues a negative acknowledgment.
/// This protects the at-least-once contract for the explicit failure path.
#[tokio::test]
async fn reliable_exclusive_nack_redelivers_same_message() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/reliable_failure_nack_exclusive");
    let subscription = "sub_failure_nack_exclusive";

    create_topic(&topic, "reliable")?;
    set_failure_policy(
        &topic,
        subscription,
        &fixed_failure_policy(2, 5_000, "block", None),
    )?;

    let producer =
        create_reliable_producer(&client, &topic, "producer_failure_nack_exclusive").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_failure_nack_exclusive",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;

    producer.send(b"nack-exclusive".to_vec(), None).await?;

    let first = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected first delivery");
    consumer
        .nack(&first, Some(0), Some("retry please".to_string()))
        .await?;

    let redelivered = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected redelivery");
    assert_eq!(redelivered.payload, first.payload);
    assert_eq!(redelivered.msg_id.topic_offset, first.msg_id.topic_offset);
    // #264: the broker reports each attempt.
    assert_eq!(first.delivery_count, 1);
    assert_eq!(redelivered.delivery_count, 2);
    consumer.ack(&redelivered).await?;

    Ok(())
}

/// Verifies that the reliable shared dispatcher also redelivers the same
/// message after a negative acknowledgment.
/// This ensures the shared path matches the exclusive path for nack handling.
#[tokio::test]
async fn reliable_shared_nack_redelivers_same_message() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/reliable_failure_nack_shared");
    let subscription = "sub_failure_nack_shared";

    create_topic(&topic, "reliable")?;
    set_failure_policy(
        &topic,
        subscription,
        &fixed_failure_policy(2, 5_000, "block", None),
    )?;

    let producer =
        create_reliable_producer(&client, &topic, "producer_failure_nack_shared").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_failure_nack_shared",
        subscription,
        SubType::Shared,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;

    producer.send(b"nack-shared".to_vec(), None).await?;

    let first = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected first delivery");
    consumer
        .nack(&first, Some(0), Some("retry shared".to_string()))
        .await?;

    let redelivered = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected redelivery");
    assert_eq!(redelivered.payload, first.payload);
    assert_eq!(redelivered.msg_id.topic_offset, first.msg_id.topic_offset);
    // #264: the broker reports each attempt.
    assert_eq!(first.delivery_count, 1);
    assert_eq!(redelivered.delivery_count, 2);
    consumer.ack(&redelivered).await?;

    Ok(())
}

/// Verifies that when a consumer does not acknowledge a message before the
/// configured timeout, the broker redelivers that same message automatically.
/// This covers the implicit failure path where no explicit nack is sent.
#[tokio::test]
async fn reliable_exclusive_ack_timeout_redelivers_same_message() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/reliable_failure_ack_timeout");
    let subscription = "sub_failure_ack_timeout";

    create_topic(&topic, "reliable")?;
    set_failure_policy(
        &topic,
        subscription,
        &fixed_failure_policy(2, 200, "block", None),
    )?;

    let producer =
        create_reliable_producer(&client, &topic, "producer_failure_ack_timeout").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_failure_ack_timeout",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;

    producer.send(b"ack-timeout".to_vec(), None).await?;

    let first = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected first delivery");

    let redelivered = timeout(Duration::from_secs(10), stream.recv())
        .await?
        .expect("expected timeout-based redelivery");
    assert_eq!(redelivered.payload, first.payload);
    assert_eq!(redelivered.msg_id.topic_offset, first.msg_id.topic_offset);
    // #264: the broker reports each attempt.
    assert_eq!(first.delivery_count, 1);
    assert_eq!(redelivered.delivery_count, 2);
    consumer.ack(&redelivered).await?;

    Ok(())
}

/// Verifies that the `block` poison policy stops subscription progress once a
/// message exhausts its retry budget.
/// The test confirms later messages are not delivered past the blocked one.
#[tokio::test]
async fn reliable_retry_exhausted_block_prevents_progress() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/reliable_failure_block");
    let subscription = "sub_failure_block";

    create_topic(&topic, "reliable")?;
    set_failure_policy(
        &topic,
        subscription,
        &fixed_failure_policy(0, 5_000, "block", None),
    )?;

    let producer = create_reliable_producer(&client, &topic, "producer_failure_block").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_failure_block",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;

    producer.send(b"blocked-msg".to_vec(), None).await?;

    let first = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected first delivery");
    consumer
        .nack(&first, Some(0), Some("block it".to_string()))
        .await?;

    producer.send(b"after-block".to_vec(), None).await?;

    let blocked = timeout(Duration::from_secs(2), stream.recv()).await;
    assert!(
        blocked.is_err(),
        "blocked poison policy should stall progress"
    );

    Ok(())
}

/// Verifies that the `drop` poison policy discards a message after retry
/// exhaustion and allows the subscription to continue with the next message.
/// This protects forward progress when operators choose to skip poison items.
#[tokio::test]
async fn reliable_retry_exhausted_drop_skips_poisoned_message() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/reliable_failure_drop");
    let subscription = "sub_failure_drop";

    create_topic(&topic, "reliable")?;
    set_failure_policy(
        &topic,
        subscription,
        &fixed_failure_policy(0, 5_000, "drop", None),
    )?;

    let producer = create_reliable_producer(&client, &topic, "producer_failure_drop").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_failure_drop",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;

    producer.send(b"drop-me".to_vec(), None).await?;

    let first = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected first delivery");
    consumer
        .nack(&first, Some(0), Some("drop it".to_string()))
        .await?;

    sleep(Duration::from_millis(200)).await;
    producer.send(b"after-drop".to_vec(), None).await?;

    let next = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected next message after drop");
    assert_eq!(next.payload.as_ref(), b"after-drop");
    consumer.ack(&next).await?;

    Ok(())
}

/// Verifies that the `dead_letter` poison policy republishes the exhausted
/// message to the configured DLQ with origin and failure metadata attached.
/// It also confirms the main subscription resumes progress after DLQ routing.
#[tokio::test]
async fn reliable_retry_exhausted_deadletter_routes_message_to_dlq() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/reliable_failure_deadletter");
    let dlq_topic = format!("{}-dlq", topic);
    let subscription = "sub_failure_deadletter";

    create_topic(&topic, "reliable")?;
    create_topic(&dlq_topic, "reliable")?;
    set_failure_policy(
        &topic,
        subscription,
        &fixed_failure_policy(0, 5_000, "dead_letter", Some(dlq_topic.clone())),
    )?;

    let producer = create_reliable_producer(&client, &topic, "producer_failure_deadletter").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_failure_deadletter",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    let mut dlq_consumer = create_consumer(
        &client,
        &dlq_topic,
        "consumer_failure_deadletter_dlq",
        "sub_failure_deadletter_dlq",
        SubType::Exclusive,
    )
    .await?;
    let mut dlq_stream = dlq_consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;

    producer.send(b"to-dlq".to_vec(), None).await?;

    let first = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected first delivery");
    consumer
        .nack(&first, Some(0), Some("dead-letter it".to_string()))
        .await?;

    let dlq_msg = timeout(Duration::from_secs(5), dlq_stream.recv())
        .await?
        .expect("expected dlq message");
    assert_eq!(dlq_msg.payload.as_ref(), b"to-dlq");
    assert_eq!(dlq_msg.msg_id.topic_name, dlq_topic);
    assert_eq!(
        dlq_msg
            .attributes
            .get("x-original-topic")
            .map(String::as_str),
        Some(topic.as_str())
    );
    assert_eq!(
        dlq_msg
            .attributes
            .get("x-original-subscription")
            .map(String::as_str),
        Some(subscription)
    );
    assert_eq!(
        dlq_msg
            .attributes
            .get("x-poison-policy")
            .map(String::as_str),
        Some("dead_letter")
    );
    assert_eq!(
        dlq_msg
            .attributes
            .get("x-failure-reason")
            .map(String::as_str),
        Some("dead-letter it")
    );

    sleep(Duration::from_millis(200)).await;
    producer.send(b"after-dlq".to_vec(), None).await?;

    let next = timeout(Duration::from_secs(5), stream.recv())
        .await?
        .expect("expected progress after dlq routing");
    assert_eq!(next.payload.as_ref(), b"after-dlq");
    consumer.ack(&next).await?;

    Ok(())
}

#[tokio::test]
async fn failure_policy_update_applies_live_and_survives_reconnect() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/failure_live_update");
    let dlq_topic = format!("{topic}-dlq");
    let subscription = "sub_live_update";

    create_topic(&topic, "reliable")?;
    create_topic(&dlq_topic, "reliable")?;

    let producer = create_reliable_producer(&client, &topic, "producer_live_update").await?;
    let mut consumer = create_consumer(
        &client,
        &topic,
        "consumer_live_update_1",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    let mut stream = consumer.receive().await?;

    // Update policy AFTER the consumer has already subscribed (default was 5 retries / block).
    let updated = fixed_failure_policy(2, 5_000, "dead_letter", Some(dlq_topic.clone()));
    set_failure_policy(&topic, subscription, &updated)?;
    sleep(Duration::from_millis(250)).await;

    let mut dlq_consumer = create_consumer(
        &client,
        &dlq_topic,
        "consumer_live_update_dlq",
        "sub_live_update_dlq",
        SubType::Exclusive,
    )
    .await?;
    let mut dlq_stream = dlq_consumer.receive().await?;

    producer.send(b"live-poison".to_vec(), None).await?;

    for expected_attempt in 1..=3u32 {
        let msg = timeout(Duration::from_secs(5), stream.recv())
            .await?
            .expect("expected delivery");
        assert_eq!(msg.payload.as_ref(), b"live-poison");
        assert_eq!(msg.delivery_count, expected_attempt);
        consumer
            .nack(&msg, Some(0), Some(format!("fail-{expected_attempt}")))
            .await?;
    }

    let dlq_msg = timeout(Duration::from_secs(5), dlq_stream.recv())
        .await?
        .expect("expected dlq message after 3 total deliveries");
    assert_eq!(dlq_msg.payload.as_ref(), b"live-poison");
    dlq_consumer.ack(&dlq_msg).await?;

    // Clean reconnect must not revert the stored policy.
    drop(stream);
    consumer.close().await;
    drop(consumer);
    sleep(Duration::from_millis(300)).await;

    let _consumer2 = create_consumer(
        &client,
        &topic,
        "consumer_live_update_2",
        subscription,
        SubType::Exclusive,
    )
    .await?;
    sleep(Duration::from_millis(300)).await;

    let stored = get_failure_policy(&topic, subscription)?;
    assert_eq!(stored.max_redelivery_count, 2);
    assert_eq!(stored.poison_policy, "dead_letter");
    assert_eq!(
        stored.dead_letter_topic.as_deref(),
        Some(dlq_topic.as_str())
    );

    Ok(())
}

#[tokio::test]
async fn shared_dlq_replay_filters_by_original_subscription() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/shared_dlq_replay");
    let dlq_topic = format!("{topic}-dlq");

    create_topic(&topic, "reliable")?;
    create_topic(&dlq_topic, "reliable")?;

    let policy = fixed_failure_policy(0, 5_000, "dead_letter", Some(dlq_topic.clone()));
    set_failure_policy(&topic, "sub_a", &policy)?;
    set_failure_policy(&topic, "sub_b", &policy)?;

    let producer = create_reliable_producer(&client, &topic, "producer_shared_dlq").await?;
    let mut consumer_a = create_consumer(
        &client,
        &topic,
        "consumer_shared_a",
        "sub_a",
        SubType::Exclusive,
    )
    .await?;
    let mut stream_a = consumer_a.receive().await?;
    let mut consumer_b = create_consumer(
        &client,
        &topic,
        "consumer_shared_b",
        "sub_b",
        SubType::Exclusive,
    )
    .await?;
    let mut stream_b = consumer_b.receive().await?;

    let mut dlq_consumer = create_consumer(
        &client,
        &dlq_topic,
        "consumer_shared_dlq_watch",
        "sub_dlq_watch",
        SubType::Exclusive,
    )
    .await?;
    let mut dlq_stream = dlq_consumer.receive().await?;

    sleep(Duration::from_millis(200)).await;
    producer.send(b"job-a".to_vec(), None).await?;
    producer.send(b"job-b".to_vec(), None).await?;

    // sub_a rejects job-a and acks job-b; sub_b acks job-a and rejects job-b.
    for _ in 0..2 {
        let m = timeout(Duration::from_secs(5), stream_a.recv())
            .await?
            .expect("sub_a msg");
        if m.payload.as_ref() == b"job-a" {
            consumer_a.nack(&m, Some(0), Some("a-fail".into())).await?;
        } else {
            consumer_a.ack(&m).await?;
        }
    }
    for _ in 0..2 {
        let m = timeout(Duration::from_secs(5), stream_b.recv())
            .await?
            .expect("sub_b msg");
        if m.payload.as_ref() == b"job-b" {
            consumer_b.nack(&m, Some(0), Some("b-fail".into())).await?;
        } else {
            consumer_b.ack(&m).await?;
        }
    }

    for _ in 0..2 {
        let dlq_msg = timeout(Duration::from_secs(5), dlq_stream.recv())
            .await?
            .expect("expected both dead-lettered messages");
        dlq_consumer.ack(&dlq_msg).await?;
    }

    // A broker that does not own the DLQ refuses to read it; the CLI follows the
    // refusal to the owner. The dry run publishes nothing.
    let mut dry_run = vec![
        "topic".to_string(),
        "dlq".to_string(),
        "replay".to_string(),
        topic.clone(),
        "--subscription".to_string(),
        "sub_a".to_string(),
        "--dlq-topic".to_string(),
        dlq_topic.clone(),
        "--dry-run".to_string(),
    ];
    if let Some(endpoint) = non_owner_admin_endpoint(&dlq_topic)? {
        dry_run.extend(["--endpoint".to_string(), endpoint]);
    }
    let output = run_admin(&dry_run)?;
    assert!(
        output.contains("Dry run: would replay 1 message(s)"),
        "dry run must find only sub_a's dead letter, got: {output}"
    );
    assert!(
        timeout(Duration::from_millis(500), stream_a.recv())
            .await
            .is_err(),
        "a dry run must not publish"
    );

    let output = run_admin(&[
        "topic",
        "dlq",
        "replay",
        &topic,
        "--subscription",
        "sub_a",
        "--dlq-topic",
        &dlq_topic,
    ])?;
    assert!(
        output.contains("Replayed 1 message(s)"),
        "expected only sub_a's message to be replayed, got: {output}"
    );
    assert!(output.contains("Next start offset:"), "output: {output}");

    let replayed = timeout(Duration::from_secs(5), stream_a.recv())
        .await?
        .expect("expected replayed job-a");
    assert_eq!(replayed.payload.as_ref(), b"job-a");
    assert_eq!(
        replayed
            .attributes
            .get("x-danube-replayed-subscription")
            .map(String::as_str),
        Some("sub_a")
    );
    consumer_a.ack(&replayed).await?;

    Ok(())
}
