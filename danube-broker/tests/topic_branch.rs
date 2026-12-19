//! `topic branch` across brokers.
//!
//! A branch copies the source's messages up to an offset. The part not yet in exported
//! segments is copied as new messages, and the load manager may place the branch on any
//! broker: the copy must reach the branch's owner, whichever broker that is.

extern crate danube_client;

use anyhow::Result;
use danube_admin::core::{AdminGrpcClient, GrpcClientConfig};
use danube_client::{InitialPosition, SubType};
use danube_core::admin_proto::{BranchTopicRequest, DescribeTopicRequest};
use std::collections::BTreeSet;
use tokio::time::{timeout, Duration};

#[path = "test_utils.rs"]
mod test_utils;

fn admin_endpoint() -> String {
    std::env::var("DANUBE_BROKER_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:6650".into())
}

async fn owner_of(admin: &AdminGrpcClient, topic: &str) -> Result<String> {
    let described = admin
        .describe_topic(DescribeTopicRequest {
            name: topic.to_string(),
        })
        .await?;
    Ok(described.broker_id)
}

/// **What:** Branch a reliable topic at offset 2, three times, and read each branch.
/// **Why:** With three brokers, some branches land on a broker that does not own the
/// source. Each must still hold exactly the source's first three messages.
#[tokio::test]
async fn branch_holds_the_copied_messages_on_any_broker() -> Result<()> {
    let client = test_utils::setup_client().await?;
    let admin = AdminGrpcClient::connect(GrpcClientConfig {
        endpoint: admin_endpoint(),
        ..Default::default()
    })
    .await?;
    let source = test_utils::unique_topic("/default/branch_source");

    let mut producer = client
        .new_producer()
        .with_topic(&source)
        .with_name("producer_branch_source")
        .with_reliable_dispatch()
        .build()?;
    producer.create().await?;
    for i in 0..5 {
        producer.send(format!("m{i}").into_bytes(), None).await?;
    }
    let source_owner = owner_of(&admin, &source).await?;

    let mut owners = BTreeSet::new();
    for n in 0..3 {
        let target = format!("{source}-branch{n}");
        let branched = admin
            .branch_topic(BranchTopicRequest {
                source_topic: source.clone(),
                target_topic: target.clone(),
                at_offset: Some(2),
                at_timestamp_ns: None,
            })
            .await?;
        assert!(branched.success, "branch {target} failed");

        let mut consumer = client
            .new_consumer()
            .with_topic(&target)
            .with_consumer_name(format!("c_branch{n}"))
            .with_subscription(format!("sub_branch{n}"))
            .with_subscription_type(SubType::Exclusive)
            .with_initial_position(InitialPosition::Earliest)
            .build()?;
        consumer.subscribe().await?;
        let mut stream = consumer.receive().await?;

        let mut got = Vec::new();
        timeout(Duration::from_secs(15), async {
            while got.len() < 3 {
                let msg = stream.recv().await.expect("stream open");
                consumer.ack(&msg).await.expect("ack");
                got.push(String::from_utf8(msg.payload.to_vec()).expect("utf8"));
            }
        })
        .await?;
        assert_eq!(got, ["m0", "m1", "m2"], "branch {target}");
        assert!(
            timeout(Duration::from_millis(500), stream.recv())
                .await
                .is_err(),
            "branch {target} holds more than the first three messages"
        );
        owners.insert(owner_of(&admin, &target).await?);
    }

    println!("source owner {source_owner}, branch owners {owners:?}");
    Ok(())
}
