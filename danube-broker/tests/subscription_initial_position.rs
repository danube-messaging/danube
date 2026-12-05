//! Where a new subscription starts reading (danube-messaging/danube#263).
//!
//! - `Latest` (default): only messages published after the subscription is created.
//! - `Earliest`: the oldest message the topic retains, on every partition.
//! - The position is used only when the subscription is created.
//! - `Earliest` on a non-reliable topic is refused with `FailedPrecondition`, at once.

extern crate danube_client;

use anyhow::Result;
use danube_client::{Consumer, DanubeClient, InitialPosition, SubType};
use std::collections::BTreeSet;
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout, Duration, Instant};

#[path = "test_utils.rs"]
mod test_utils;

async fn consumer(
    client: &DanubeClient,
    topic: &str,
    name: &str,
    subscription: &str,
    sub_type: SubType,
    position: Option<InitialPosition>,
) -> Result<Consumer> {
    let mut builder = client
        .new_consumer()
        .with_topic(topic)
        .with_consumer_name(name)
        .with_subscription(subscription)
        .with_subscription_type(sub_type);
    if let Some(position) = position {
        builder = builder.with_initial_position(position);
    }
    let mut consumer = builder.build()?;
    consumer.subscribe().await?;
    Ok(consumer)
}

/// Receive `n` payloads, acking each one.
async fn receive_n(
    consumer: &mut Consumer,
    stream: &mut mpsc::Receiver<danube_core::message::StreamMessage>,
    n: usize,
) -> Result<Vec<String>> {
    let mut got = Vec::new();
    timeout(Duration::from_secs(15), async {
        while got.len() < n {
            let msg = stream.recv().await.expect("stream open");
            consumer.ack(&msg).await.expect("ack");
            got.push(String::from_utf8(msg.payload.to_vec()).expect("utf8"));
        }
    })
    .await?;
    Ok(got)
}

/// Nothing more arrives within `wait`.
async fn assert_quiet(
    stream: &mut mpsc::Receiver<danube_core::message::StreamMessage>,
    wait: Duration,
) {
    if let Ok(Some(msg)) = timeout(wait, stream.recv()).await {
        panic!(
            "unexpected message: {}",
            String::from_utf8_lossy(&msg.payload)
        );
    }
}

#[tokio::test]
/// Messages published before any consumer exist are read by an `Earliest` subscription
/// and not by a default (`Latest`) one. Once a subscription exists, a consumer asking
/// for `Earliest` continues from the subscription's position instead of rewinding it.
async fn earliest_reads_history_and_latest_does_not() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/initial_position");

    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("producer_initial_position")
        .with_reliable_dispatch()
        .build()?;
    producer.create().await?;
    for i in 0..5 {
        producer.send(format!("m{i}").into_bytes(), None).await?;
    }

    let mut latest = consumer(
        &client,
        &topic,
        "c_latest",
        "sub_latest",
        SubType::Exclusive,
        None,
    )
    .await?;
    let mut latest_stream = latest.receive().await?;
    let mut earliest = consumer(
        &client,
        &topic,
        "c_earliest",
        "sub_earliest",
        SubType::Exclusive,
        Some(InitialPosition::Earliest),
    )
    .await?;
    let mut earliest_stream = earliest.receive().await?;
    sleep(Duration::from_millis(400)).await;

    producer.send(b"m5".to_vec(), None).await?;

    let got = receive_n(&mut earliest, &mut earliest_stream, 6).await?;
    assert_eq!(got, vec!["m0", "m1", "m2", "m3", "m4", "m5"]);
    let got = receive_n(&mut latest, &mut latest_stream, 1).await?;
    assert_eq!(
        got,
        vec!["m5"],
        "Latest must skip what was published before"
    );
    assert_quiet(&mut latest_stream, Duration::from_millis(500)).await;

    // The subscription exists: Earliest from a new consumer does not rewind it
    latest.close().await;
    producer.send(b"m6".to_vec(), None).await?;
    let mut rejoin = consumer(
        &client,
        &topic,
        "c_rejoin",
        "sub_latest",
        SubType::Exclusive,
        Some(InitialPosition::Earliest),
    )
    .await?;
    let mut rejoin_stream = rejoin.receive().await?;
    let got = receive_n(&mut rejoin, &mut rejoin_stream, 1).await?;
    assert_eq!(
        got,
        vec!["m6"],
        "an existing subscription keeps its position"
    );
    assert_quiet(&mut rejoin_stream, Duration::from_millis(500)).await;

    rejoin.close().await;
    earliest.close().await;
    Ok(())
}

#[tokio::test]
/// On a partitioned topic, `Earliest` starts every partition at its oldest message.
async fn earliest_reads_every_partition() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/initial_position_part");

    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("producer_initial_position_part")
        .with_reliable_dispatch()
        .with_partitions(3)
        .build()?;
    producer.create().await?;
    let sent: BTreeSet<String> = (0..9).map(|i| format!("p{i}")).collect();
    for payload in &sent {
        producer.send(payload.clone().into_bytes(), None).await?;
    }

    let mut c = consumer(
        &client,
        &topic,
        "c_part_earliest",
        "sub_part_earliest",
        SubType::Shared,
        Some(InitialPosition::Earliest),
    )
    .await?;
    let mut stream = c.receive().await?;
    let got: BTreeSet<String> = receive_n(&mut c, &mut stream, 9)
        .await?
        .into_iter()
        .collect();
    assert_eq!(got, sent);
    c.close().await;
    Ok(())
}

#[tokio::test]
/// A non-reliable topic keeps no history: `Earliest` fails at once with
/// `FailedPrecondition` (not retried), while the default `Latest` still works.
async fn earliest_on_non_reliable_topic_is_refused() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/initial_position_nr");

    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("producer_initial_position_nr")
        .build()?;
    producer.create().await?;

    let started = Instant::now();
    let err = consumer(
        &client,
        &topic,
        "c_nr_earliest",
        "sub_nr_earliest",
        SubType::Shared,
        Some(InitialPosition::Earliest),
    )
    .await
    .expect_err("Earliest on a non-reliable topic must fail");
    let status = err
        .downcast_ref::<danube_client::errors::DanubeError>()
        .and_then(|e| e.extract_status())
        .unwrap_or_else(|| panic!("expected a gRPC status, got: {err}"));
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status}");
    assert!(status.message().contains("non-reliable"), "{status}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "FailedPrecondition must not be retried"
    );

    let mut latest = consumer(
        &client,
        &topic,
        "c_nr_latest",
        "sub_nr_latest",
        SubType::Shared,
        None,
    )
    .await?;
    latest.close().await;
    Ok(())
}
