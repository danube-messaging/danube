use super::super::balance::Balance;
use super::super::config::{LoadManagerConfig, Pace};
use super::super::planner::plan;
use super::super::test_support::TestCluster;
use super::*;
use danube_core::dispatch_strategy::ConfigDispatchStrategy;
use danube_core::metadata::MetadataStore;
use serde_json::json;
use tokio::time::timeout;

async fn planned(c: &TestCluster) -> Vec<PlannedMove> {
    plan(&c.lm.view().await.unwrap(), usize::MAX, |_| true).moves
}

fn set_pace(c: &TestCluster, pace: Pace) {
    c.lm.update_config(LoadManagerConfig {
        pace,
        ..Default::default()
    });
}

/// Run these moves to the end. Fails instead of hanging.
async fn run(c: &TestCluster, moves: Vec<PlannedMove>, pace: Pace, leader: bool) -> RunStatus {
    set_pace(c, pace);
    let run =
        c.lm.start_run(Trigger::Manual, moves)
            .expect("no other run");
    let execute = c.lm.execute(run, || leader);
    let status = timeout(Duration::from_secs(20), execute).await;
    status.expect("the run must end")
}

/// Broker 1 has `topics` topics, broker 2 none.
async fn uneven_cluster(topics: usize) -> TestCluster {
    let c = TestCluster::new(&[1, 2]).await;
    c.assign_many(1, "t", topics).await;
    c.report_idle(&[1, 2]);
    c
}

#[tokio::test]
async fn a_run_balances_the_cluster_and_loses_no_topic() {
    let c = uneven_cluster(60).await;
    c.spawn_handovers();
    let moves = planned(&c).await;
    let count = moves.len();

    let status = run(&c, moves, Pace::Fast, true).await;

    assert_eq!((status.moved, status.skipped), (count, 0));
    assert_eq!(status.message, "finished");
    assert!(!status.is_running());
    assert!(Balance::of(&c.lm.view().await.unwrap()).is_even());
    assert_eq!(c.topic_count(1).await + c.topic_count(2).await, 60);
    assert_eq!(c.lm.moved_within(Duration::from_secs(600)).len(), count);
}

/// The source never seals its topics, so no move finishes.
#[tokio::test]
async fn a_run_stays_within_its_pace() {
    for (pace, expected) in [(Pace::Slow, 1), (Pace::Normal, 4), (Pace::Fast, 16)] {
        let c = uneven_cluster(60).await;
        set_pace(&c, pace);
        let permit = c.lm.start_run(Trigger::Manual, planned(&c).await).unwrap();
        let _ = timeout(Duration::from_millis(350), c.lm.execute(permit, || true)).await;
        let queued = c.store.get_childrens("/cluster/unassigned").await.unwrap();
        assert_eq!(queued.len(), expected);
    }
}

#[tokio::test]
async fn a_move_that_no_longer_makes_sense_is_skipped() {
    let c = uneven_cluster(10).await;
    c.spawn_handovers();
    let moves = planned(&c).await;
    let count = moves.len();
    c.store
        .delete(&format!("/cluster/brokers/1{}", moves[0].topic))
        .await
        .unwrap();

    let status = run(&c, moves, Pace::Fast, true).await;

    assert_eq!((status.moved, status.skipped), (count - 1, 1));
}

/// Seen live before: a topic that could not move was picked again and again, 1,402 times
/// in 10 seconds. Now a run stops when nothing works.
#[tokio::test]
async fn a_run_stops_after_repeated_problems() {
    let c = uneven_cluster(40).await;
    let moves = planned(&c).await;
    c.drain(2).await;

    let status = run(&c, moves, Pace::Fast, true).await;

    assert_eq!(status.moved, 0);
    assert_eq!(status.skipped, MAX_PROBLEMS_IN_A_ROW as usize);
    assert!(status.message.contains("too many moves failed"));
    assert_eq!(c.topic_count(1).await, 40);
}

#[tokio::test]
async fn a_topic_that_is_already_moving_is_left_alone() {
    let c = uneven_cluster(10).await;
    let moves = vec![planned(&c).await.remove(0)];
    let marker = json!({"reason": "unload", "from_broker": 1, "ready": false, "id": "x"});
    let key = c.queue(&moves[0].topic, marker.clone()).await;
    assert_eq!(run(&c, moves, Pace::Fast, true).await.skipped, 1);
    assert_eq!(c.get(&key).await, Some(marker));
}

#[tokio::test]
async fn a_run_stops_when_leadership_is_lost() {
    let c = uneven_cluster(10).await;
    let status = run(&c, planned(&c).await, Pace::Fast, false).await;
    assert_eq!(status.moved, 0);
    assert!(status.message.contains("leader"));
    assert_eq!(c.topic_count(1).await, 10);
}

/// The moves that have started finish, the others do not start.
#[tokio::test]
async fn cancel_stops_a_run() {
    let c = uneven_cluster(60).await;
    assert!(!c.lm.cancel_run(), "nothing to cancel");
    let permit = c.lm.start_run(Trigger::Manual, planned(&c).await).unwrap();
    let lm = c.lm.clone();
    let task = tokio::spawn(async move { lm.execute(permit, || true).await });
    sleep(Duration::from_millis(250)).await;
    assert_eq!(c.lm.run_status().unwrap().in_progress, 4);

    assert!(c.lm.cancel_run());
    assert!(c.lm.run_status().unwrap().is_running());
    c.spawn_handovers();

    let status = task.await.unwrap();
    assert_eq!((status.moved, status.message.as_str()), (4, "cancelled"));
    assert_eq!(c.topic_count(2).await, 4);
}

#[tokio::test]
async fn only_one_run_at_a_time() {
    let c = uneven_cluster(10).await;
    assert!(c.lm.run_status().is_none());
    let permit = c.lm.start_run(Trigger::Manual, planned(&c).await);
    assert!(permit.is_some());
    assert!(c.lm.start_run(Trigger::Auto, vec![]).is_none());
    drop(permit);
    assert!(!c.lm.run_status().unwrap().is_running());
    assert!(c.lm.start_run(Trigger::Auto, vec![]).is_some());
}

/// 16 moves start and wait for their source broker. Then the settings change, and the
/// source broker finishes.
async fn run_with_change(
    trigger: Trigger,
    change: impl FnOnce(&mut LoadManagerConfig),
) -> RunStatus {
    let c = uneven_cluster(80).await;
    let mut config = LoadManagerConfig {
        mode: Mode::Auto,
        pace: Pace::Fast,
        ..Default::default()
    };
    c.lm.update_config(config.clone());
    let permit = c.lm.start_run(trigger, planned(&c).await).unwrap();
    let lm = c.lm.clone();
    let task = tokio::spawn(async move { lm.execute(permit, || true).await });
    sleep(Duration::from_millis(250)).await;
    assert_eq!(c.lm.run_status().unwrap().in_progress, 16);

    change(&mut config);
    c.lm.update_config(config);
    c.spawn_handovers();
    let status = timeout(Duration::from_secs(20), task).await;
    status.expect("the run must end").unwrap()
}

#[tokio::test]
async fn mode_advise_stops_an_automatic_run_only() {
    let advise = |config: &mut LoadManagerConfig| config.mode = Mode::Advise;
    let auto = run_with_change(Trigger::Auto, advise).await;
    assert_eq!(auto.moved, 16);
    assert!(auto.message.contains("not auto any more"));

    let manual = run_with_change(Trigger::Manual, advise).await;
    assert_eq!(
        (manual.moved, manual.message.as_str()),
        (manual.planned, "finished")
    );
}

#[tokio::test]
async fn topics_pinned_during_a_run_stay() {
    let pin = |config: &mut LoadManagerConfig| config.pinned_topics.push("/default/*".into());
    let status = run_with_change(Trigger::Manual, pin).await;
    assert_eq!((status.moved, status.skipped), (16, status.planned - 16));
    assert_eq!(status.message, "finished");
}

#[tokio::test]
async fn a_new_pace_applies_to_a_run_in_progress() {
    let c = uneven_cluster(60).await;
    set_pace(&c, Pace::Slow);
    let permit = c.lm.start_run(Trigger::Manual, planned(&c).await).unwrap();
    let lm = c.lm.clone();
    let task = tokio::spawn(async move { lm.execute(permit, || true).await });
    sleep(Duration::from_millis(250)).await;
    assert_eq!(c.lm.run_status().unwrap().in_progress, 1);

    set_pace(&c, Pace::Fast);
    sleep(Duration::from_millis(250)).await;
    assert_eq!(c.lm.run_status().unwrap().in_progress, 16);
    task.abort();
}

/// A run is dropped after its result is known. Another run can start in between.
#[tokio::test]
async fn a_finished_run_does_not_touch_the_next_one() {
    let c = uneven_cluster(10).await;
    let first = c.lm.start_run(Trigger::Manual, planned(&c).await).unwrap();
    first.finish("finished");
    let second = c.lm.start_run(Trigger::Auto, planned(&c).await).unwrap();

    drop(first);

    assert!(c.lm.run_status().unwrap().is_running());
    assert!(c.lm.start_run(Trigger::Manual, vec![]).is_none());
    drop(second);
    let status = c.lm.run_status().unwrap();
    assert_eq!(status.message, "stopped unexpectedly");
}

/// The topic was not reliable when the plan was made. With local storage, moving it now
/// would leave its stored messages behind.
#[tokio::test]
async fn a_topic_that_became_reliable_during_a_run_stays() {
    let c = uneven_cluster(10).await;
    c.spawn_handovers();
    let moves = planned(&c).await;
    let count = moves.len();
    for mv in &moves {
        let strategy = serde_json::to_value(ConfigDispatchStrategy::Reliable).unwrap();
        let key = format!("/topics{}/delivery", mv.topic);
        c.put(&key, strategy).await;
    }

    let status = run(&c, moves, Pace::Fast, true).await;

    assert_eq!((status.moved, status.skipped), (0, count));
    assert_eq!(status.message, "finished");

    // With --force they move.
    let mut forced = c.lm.start_run(Trigger::Manual, planned(&c).await).unwrap();
    forced.force = true;
    assert_eq!(c.lm.execute(forced, || true).await.moved, count);
}
