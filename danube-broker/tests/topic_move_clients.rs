//! A topic moves to another broker while clients use it, for example during a rebalance.
//! The same producer and the same consumer must go on without help from the application.
//!
//! Needs a cluster with at least two brokers.

extern crate danube_client;

use anyhow::{anyhow, Result};
use danube_admin::core::{AdminGrpcClient, GrpcClientConfig};
use danube_client::SubType;
use danube_core::admin_proto::{DescribeTopicRequest, TopicRequest};
use danube_core::proto::{
    consumer_service_client::ConsumerServiceClient, AckRequest, MsgId, NackRequest,
};
use tokio::time::{sleep, timeout, Duration, Instant};

#[path = "test_utils.rs"]
mod test_utils;

const RECOVERY_LIMIT: Duration = Duration::from_secs(30);

async fn admin() -> Result<AdminGrpcClient> {
    AdminGrpcClient::connect(GrpcClientConfig {
        endpoint: std::env::var("DANUBE_ADMIN_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:50051".into()),
        ..Default::default()
    })
    .await
}

async fn owner_of(admin: &AdminGrpcClient, topic: &str) -> Result<String> {
    let request = DescribeTopicRequest {
        name: topic.to_string(),
    };
    Ok(admin.describe_topic(request).await?.broker_id)
}

/// Unload the topic and wait until another broker owns it.
async fn move_topic(admin: &AdminGrpcClient, topic: &str) -> Result<()> {
    let before = owner_of(admin, topic).await?;
    let request = TopicRequest {
        name: topic.to_string(),
        ..Default::default()
    };
    admin.unload_topic(request).await?;
    let started = Instant::now();
    while started.elapsed() < RECOVERY_LIMIT {
        match owner_of(admin, topic).await {
            Ok(owner) if !owner.is_empty() && owner != before => return Ok(()),
            _ => sleep(Duration::from_millis(100)).await,
        }
    }
    Err(anyhow!("{topic} did not move away from broker {before}"))
}

#[tokio::test]
async fn a_producer_follows_its_topic() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let admin = admin().await?;
    let topic = test_utils::unique_topic("/default/move_producer");
    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("move_producer")
        .build()?;
    producer.create().await?;
    producer.send(b"before".to_vec(), None).await?;

    move_topic(&admin, &topic).await?;

    // No error reaches the application, only a delay.
    timeout(RECOVERY_LIMIT, producer.send(b"after".to_vec(), None)).await??;
    Ok(())
}

#[tokio::test]
async fn a_consumer_follows_its_topic() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let admin = admin().await?;
    let topic = test_utils::unique_topic("/default/move_consumer");
    let new_producer = |name: &str| {
        client
            .new_producer()
            .with_topic(&topic)
            .with_name(name)
            .build()
    };
    let mut producer = new_producer("before")?;
    producer.create().await?;
    let mut consumer = client
        .new_consumer()
        .with_topic(&topic)
        .with_consumer_name("move_consumer")
        .with_subscription("move_sub")
        .with_subscription_type(SubType::Exclusive)
        .build()?;
    consumer.subscribe().await?;
    let mut messages = consumer.receive().await?;
    sleep(Duration::from_millis(500)).await;
    producer.send(b"before".to_vec(), None).await?;
    let message = timeout(Duration::from_secs(10), messages.recv()).await?;
    assert_eq!(message.expect("stream open").payload.as_ref(), b"before");

    move_topic(&admin, &topic).await?;

    // The topic is not reliable: keep sending until the consumer is back.
    let mut producer = new_producer("after")?;
    producer.create().await?;
    let started = Instant::now();
    while started.elapsed() < RECOVERY_LIMIT {
        producer.send(b"after".to_vec(), None).await?;
        match timeout(Duration::from_millis(500), messages.recv()).await {
            Ok(Some(message)) => {
                assert_eq!(message.payload.as_ref(), b"after");
                return Ok(());
            }
            Ok(None) => return Err(anyhow!("the consumer gave up")),
            Err(_) => {}
        }
    }
    Err(anyhow!("the consumer got nothing after the move"))
}

/// A client acknowledges on the old broker, because it has not noticed the move yet. The
/// answer must tell it to look the topic up, not report a broker error.
#[tokio::test]
async fn the_old_broker_sends_acks_to_the_new_owner() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let admin = admin().await?;
    let topic = test_utils::unique_topic("/default/move_ack");
    let mut producer = client
        .new_producer()
        .with_topic(&topic)
        .with_name("move_ack")
        .build()?;
    producer.create().await?;
    let old_owner = owner_of(&admin, &topic).await?;
    move_topic(&admin, &topic).await?;

    let brokers = admin.list_brokers().await?.brokers;
    let old_broker = brokers.iter().find(|b| b.broker_id == old_owner);
    let old_broker = old_broker
        .expect("the old owner is alive")
        .broker_addr
        .clone();
    let mut consumers = ConsumerServiceClient::connect(old_broker).await?;
    let msg_id = Some(MsgId {
        topic_name: topic.clone(),
        ..Default::default()
    });
    let ack = AckRequest {
        msg_id: msg_id.clone(),
        subscription_name: "move_sub".to_string(),
        ..Default::default()
    };
    let nack = NackRequest {
        msg_id,
        subscription_name: "move_sub".to_string(),
        ..Default::default()
    };
    let acked = consumers.ack(ack.clone()).await.unwrap_err();
    assert_eq!(acked.code(), tonic::Code::Unavailable, "{acked}");
    let nacked = consumers.nack(nack).await.unwrap_err();
    assert_eq!(nacked.code(), tonic::Code::Unavailable, "{nacked}");

    // A topic that does not exist is not worth looking up.
    let mut unknown = ack;
    unknown.msg_id.as_mut().unwrap().topic_name = "/default/never_created".to_string();
    let unknown = consumers.ack(unknown).await.unwrap_err();
    assert_eq!(unknown.code(), tonic::Code::NotFound, "{unknown}");
    Ok(())
}
