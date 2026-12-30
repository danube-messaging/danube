use super::*;

fn load(name: String, bytes_in: f64) -> TopicLoad {
    TopicLoad {
        topic_name: name,
        traffic: Traffic {
            bytes_in,
            ..Default::default()
        },
    }
}

fn report_size(topics: usize) -> usize {
    let loads = (0..topics)
        .map(|i| load(format!("/default/topic-{i:06}"), 1_000_000.0 + i as f64))
        .collect();
    let (top_topics, other_topics) = split_top(loads);
    let report = LoadReport {
        top_topics,
        other_topics,
        ..Default::default()
    };
    serde_json::to_vec(&report).unwrap().len()
}

#[test]
fn the_report_does_not_grow_with_the_topics() {
    let (hundred, ten_thousand) = (report_size(100), report_size(10_000));
    assert!(ten_thousand < 8_000, "{ten_thousand} bytes");
    assert!(ten_thousand < hundred + 50, "{hundred} -> {ten_thousand}");
}

#[test]
fn the_most_expensive_topics_are_named_and_the_rest_is_summed() {
    let loads = (0..60).map(|i| load(format!("/default/{i}"), i as f64 * 1_000.0));
    let (top, others) = split_top(loads.collect());

    assert_eq!(top.len(), MAX_NAMED_TOPICS);
    assert_eq!(top[0].topic_name, "/default/59");
    assert_eq!(others.count, 10);
    assert_eq!(others.traffic.bytes_in, 45_000.0);
    assert_eq!(others.average().bytes_in, 4_500.0);
}

#[test]
fn idle_topics_are_only_counted() {
    let (top, others) = split_top((0..5).map(|i| load(format!("/default/{i}"), 0.0)).collect());
    assert!(top.is_empty());
    assert_eq!((others.count, others.traffic.cost()), (5, 0.0));
}

/// 50 subscriptions on 10 MB/s send 500 MB/s, and that is what costs.
#[test]
fn fan_out_and_small_messages_cost() {
    let fan_out = Traffic {
        bytes_in: 10e6,
        bytes_out: 500e6,
        messages: 0.0,
    };
    assert_eq!(fan_out.cost(), 510.0);
    let small_messages = Traffic {
        messages: 10_000.0,
        ..Default::default()
    };
    assert_eq!(small_messages.cost(), 10.0);
}

#[tokio::test]
async fn a_report_survives_the_metadata_store() {
    let mut reporter = LoadReporter::new(7);
    let totals = TrafficTotals {
        bytes_in: 5_000_000,
        bytes_out: 10_000_000,
        messages: 3_000,
    };
    let report = reporter
        .report(|| vec![("/default/a".to_string(), totals)])
        .await;
    let json = serde_json::to_vec(&report).unwrap();
    let read: LoadReport = serde_json::from_slice(&json).unwrap();

    assert_eq!(read.broker_id, 7);
    assert_eq!(read.top_topics, report.top_topics);
    assert!(read.top_topics[0].traffic.bytes_out > read.top_topics[0].traffic.bytes_in);
}
