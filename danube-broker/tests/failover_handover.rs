//! Fail-over hand-over and exclusive takeover (danube-messaging/danube#261)
//!
//! A consumer that closed or went away must not keep a fail-over or exclusive
//! subscription for itself.

extern crate danube_client;

use anyhow::Result;
use danube_client::{Consumer, DanubeClient, Producer, SubType};
use tokio::time::{sleep, timeout, Duration};

#[path = "test_utils.rs"]
mod test_utils;

async fn consumer(
    client: &DanubeClient,
    topic: &str,
    name: &str,
    sub: &str,
    sub_type: SubType,
) -> Result<Consumer> {
    let mut c = client
        .new_consumer()
        .with_topic(topic.to_string())
        .with_consumer_name(name.to_string())
        .with_subscription(sub.to_string())
        .with_subscription_type(sub_type)
        .build()?;
    c.subscribe().await?;
    Ok(c)
}

/// Reliable producer. Created before any consumer, so the topic is reliable (a
/// consumer that subscribes first auto-creates a non-reliable topic).
async fn producer(client: &DanubeClient, topic: &str, name: &str) -> Result<Producer> {
    let mut producer = client
        .new_producer()
        .with_topic(topic)
        .with_name(name)
        .with_reliable_dispatch()
        .build()?;
    producer.create().await?;
    Ok(producer)
}

async fn publish(producer: &mut Producer, range: std::ops::Range<usize>) -> Result<()> {
    for i in range {
        producer.send(format!("m{i}").into_bytes(), None).await?;
    }
    Ok(())
}

/// Receive and ack up to `count` messages; return their payloads in order.
async fn receive_acked(c: &mut Consumer, count: usize, within: Duration) -> Result<Vec<String>> {
    let mut stream = c.receive().await?;
    let mut got = Vec::new();
    let _ = timeout(within, async {
        while got.len() < count {
            match stream.recv().await {
                Some(msg) => {
                    got.push(String::from_utf8(msg.payload.to_vec()).unwrap());
                    let _ = c.ack(&msg).await;
                }
                None => break,
            }
        }
    })
    .await;
    Ok(got)
}

fn expected(count: usize) -> Vec<String> {
    (0..count).map(|i| format!("m{i}")).collect()
}

#[tokio::test]
/// The issue's case: a consumer creates the fail-over subscription and closes
/// without receiving; messages are published right away; a consumer with another
/// name must get all of them.
async fn failover_closed_creator_does_not_block_worker() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/fo_closed_creator");

    let mut prod = producer(&client, &topic, "prod-fo-closed-creator").await?;
    let mut creator = consumer(&client, &topic, "creator", "ordered", SubType::FailOver).await?;
    creator.close().await;

    publish(&mut prod, 0..30).await?;

    let mut worker = consumer(&client, &topic, "worker", "ordered", SubType::FailOver).await?;
    let got = receive_acked(&mut worker, 30, Duration::from_secs(15)).await?;
    assert_eq!(got, expected(30));
    worker.close().await;
    Ok(())
}

#[tokio::test]
/// Classic fail-over: the active consumer closes, the connected standby gets the
/// rest, in order.
async fn failover_standby_takes_over_when_active_closes() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/fo_handover");

    let mut prod = producer(&client, &topic, "prod-fo-handover").await?;
    // `a` subscribes and connects its stream first, so it is the active consumer.
    let mut active = consumer(&client, &topic, "a", "fo", SubType::FailOver).await?;
    let mut active_stream = active.receive().await?;
    sleep(Duration::from_millis(300)).await;
    let mut standby = consumer(&client, &topic, "b", "fo", SubType::FailOver).await?;
    let mut standby_stream = standby.receive().await?;
    sleep(Duration::from_millis(300)).await;

    publish(&mut prod, 0..5).await?;
    let mut first = Vec::new();
    let _ = timeout(Duration::from_secs(10), async {
        while first.len() < 5 {
            match active_stream.recv().await {
                Some(msg) => {
                    first.push(String::from_utf8(msg.payload.to_vec()).unwrap());
                    let _ = active.ack(&msg).await;
                }
                None => break,
            }
        }
    })
    .await;
    assert_eq!(first, expected(5));
    // The standby got nothing while `a` was active.
    assert!(
        timeout(Duration::from_millis(300), standby_stream.recv())
            .await
            .is_err(),
        "standby received a message while the active consumer was connected"
    );
    active.close().await;

    publish(&mut prod, 5..10).await?;

    let mut rest = Vec::new();
    let _ = timeout(Duration::from_secs(10), async {
        while rest.len() < 5 {
            match standby_stream.recv().await {
                Some(msg) => {
                    rest.push(String::from_utf8(msg.payload.to_vec()).unwrap());
                    let _ = standby.ack(&msg).await;
                }
                None => break,
            }
        }
    })
    .await;
    assert_eq!(rest, (5..10).map(|i| format!("m{i}")).collect::<Vec<_>>());
    standby.close().await;
    Ok(())
}

#[tokio::test]
/// Exclusive: another name is refused while the holder is connected, and accepted
/// once the holder closes.
async fn exclusive_accepts_new_consumer_after_holder_closes() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let topic = test_utils::unique_topic("/default/ex_takeover");

    let _prod = producer(&client, &topic, "prod-ex-takeover").await?;
    let mut holder = consumer(&client, &topic, "holder", "ex", SubType::Exclusive).await?;
    let _holder_stream = holder.receive().await?;
    sleep(Duration::from_millis(300)).await;

    assert!(
        consumer(&client, &topic, "other", "ex", SubType::Exclusive)
            .await
            .is_err(),
        "exclusive subscription must refuse a second name while the holder is connected"
    );

    holder.close().await;
    let mut other = consumer(&client, &topic, "other", "ex", SubType::Exclusive).await?;
    other.close().await;
    Ok(())
}
