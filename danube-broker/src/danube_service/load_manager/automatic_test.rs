use super::super::test_support::TestCluster;
use super::*;

/// Broker 1 has 20 topics, broker 2 none. Both report.
async fn uneven_cluster() -> TestCluster {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", 20).await;
    c.report_idle(&[1, 2]);
    c
}

fn auto() -> LoadManagerConfig {
    LoadManagerConfig {
        mode: Mode::Auto,
        ..Default::default()
    }
}

async fn new_watch(c: &TestCluster) -> Watch {
    Watch::new(&c.lm.view().await.unwrap())
}

async fn due(c: &TestCluster, watch: &mut Watch, config: &LoadManagerConfig) -> Option<usize> {
    let view = c.lm.view().await.unwrap();
    let balance = Balance::of(&view);
    let moves = c.lm.due_moves(watch, &view, &balance, config).await;
    moves.map(|moves| moves.len())
}

/// Some time passes. The brokers `reporting` keep sending load reports.
async fn wait_reports(c: &TestCluster, intervals: u32, reporting: &[u64]) {
    for _ in 0..intervals {
        tokio::time::advance(LOAD_REPORT_INTERVAL).await;
        c.report_idle(reporting);
    }
}

#[tokio::test(start_paused = true)]
async fn an_imbalance_must_last() {
    let c = uneven_cluster().await;
    let mut watch = new_watch(&c).await;
    assert_eq!(due(&c, &mut watch, &auto()).await, None);
    wait_reports(&c, 2, &[1, 2]).await;
    assert_eq!(due(&c, &mut watch, &auto()).await, None);
    wait_reports(&c, 1, &[1, 2]).await;
    assert!(due(&c, &mut watch, &auto()).await.unwrap() >= 8);
}

#[tokio::test(start_paused = true)]
async fn nothing_moves_when_automatic_rebalancing_is_off() {
    let c = uneven_cluster().await;
    let mut watch = new_watch(&c).await;
    let off = LoadManagerConfig::default();
    for _ in 0..3 {
        assert_eq!(due(&c, &mut watch, &off).await, None);
        wait_reports(&c, 3, &[1, 2]).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_broker_is_used_as_soon_as_it_reports() {
    let c = TestCluster::new(&[1]).await;
    c.assign_many(1, "t", 20).await;
    c.report_idle(&[1]);
    let mut watch = new_watch(&c).await;
    assert_eq!(due(&c, &mut watch, &auto()).await, None);

    c.register(2).await;
    assert_eq!(due(&c, &mut watch, &auto()).await, None);
    // The new leader wait is over, and the broker sends its first report.
    wait_reports(&c, 1, &[1, 2]).await;
    assert!(due(&c, &mut watch, &auto()).await.is_some());
}

/// Broker 3 is registered but never reports.
#[tokio::test(start_paused = true)]
async fn one_silent_broker_does_not_block() {
    let c = uneven_cluster().await;
    c.register(3).await;
    let mut watch = new_watch(&c).await;
    assert_eq!(due(&c, &mut watch, &auto()).await, None);
    wait_reports(&c, 2, &[1, 2]).await;
    assert_eq!(due(&c, &mut watch, &auto()).await, None);
    wait_reports(&c, 3, &[1, 2]).await;

    assert!(due(&c, &mut watch, &auto()).await.is_some());
    assert!(watch.reported.contains("silent brokers [3]"));
}

#[tokio::test(start_paused = true)]
async fn topics_that_should_stay_are_left_out() {
    let c = uneven_cluster().await;
    for i in 0..3 {
        let strategy = serde_json::to_value(ConfigDispatchStrategy::Reliable).unwrap();
        c.put(&format!("/topics/default/t-{i}/delivery"), strategy)
            .await;
    }
    let config = LoadManagerConfig {
        pinned_topics: (3..6).map(|i| format!("/default/t-{i}")).collect(),
        ..auto()
    };
    for i in 6..9 {
        let topic = format!("/default/t-{i}");
        c.lm.moved_at.lock().unwrap().insert(topic, Instant::now());
    }

    let plan =
        c.lm.automatic_plan(&c.lm.view().await.unwrap(), &config)
            .await;
    assert!(plan.moves.len() >= 8);
    for i in 0..9 {
        let topic = format!("/default/t-{i}");
        assert!(plan.moves.iter().all(|mv| mv.topic != topic), "{topic}");
    }

    // Later the topics that moved may move again.
    tokio::time::advance(TOPIC_COOLDOWN).await;
    c.report_idle(&[1, 2]);
    let plan =
        c.lm.automatic_plan(&c.lm.view().await.unwrap(), &config)
            .await;
    assert!(plan.moves.len() >= 8);
    assert!(c.lm.moved_within(TOPIC_COOLDOWN).is_empty());
}

/// Seen in review: with nothing to move, the leader planned again every 5 seconds.
#[tokio::test(start_paused = true)]
async fn a_plan_without_moves_is_not_repeated_at_once() {
    let c = uneven_cluster().await;
    let pinned = LoadManagerConfig {
        pinned_topics: vec!["/default/*".to_string()],
        ..auto()
    };
    let mut watch = new_watch(&c).await;
    assert_eq!(due(&c, &mut watch, &pinned).await, None);
    wait_reports(&c, 3, &[1, 2]).await;
    assert_eq!(due(&c, &mut watch, &pinned).await, None);
    assert!(watch.reported.contains("no topic can move"));

    // The pins are gone, but the next plan comes with new reports.
    assert_eq!(due(&c, &mut watch, &auto()).await, None);
    wait_reports(&c, 3, &[1, 2]).await;
    assert!(due(&c, &mut watch, &auto()).await.is_some());
}
