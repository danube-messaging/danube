use super::super::balance::Balance;
use super::super::test_support::{broker_with, cluster_of};
use super::super::view::BrokerView;
use super::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const IDLE: f64 = IDLE_TOPIC_COST;

fn plan_all(view: &ClusterView) -> Plan {
    plan(view, usize::MAX, |_| true)
}

/// The cluster after the plan.
fn apply(view: &ClusterView, plan: &Plan) -> ClusterView {
    let mut view = view.clone();
    for mv in &plan.moves {
        let source = &mut view.brokers.get_mut(&mv.from).unwrap().topics;
        let at = source.iter().position(|t| t.name == mv.topic).unwrap();
        let topic = source.remove(at);
        view.brokers.get_mut(&mv.to).unwrap().topics.push(topic);
    }
    view
}

fn with_cpu(mut broker: BrokerView, cpu_percent: f64) -> BrokerView {
    broker.resources.as_mut().unwrap().cpu_percent = cpu_percent;
    broker
}

#[test]
fn a_balanced_cluster_needs_no_moves() {
    let brokers = ["a", "b", "c"].map(|p| broker_with(p, &[IDLE; 4]));
    let plan = plan_all(&cluster_of(brokers.to_vec()));
    assert!(plan.moves.is_empty() && plan.hotspots.is_empty());
    assert!(plan_all(&cluster_of(vec![])).moves.is_empty());
    assert!(plan_all(&cluster_of(vec![broker_with("a", &[1.0; 9])]))
        .moves
        .is_empty());
}

/// 1,000 idle topics on three brokers, then two empty brokers join.
#[test]
fn new_brokers_get_their_part_of_idle_topics() {
    let mut brokers: Vec<BrokerView> = [("a", 334), ("b", 333), ("c", 333)]
        .map(|(p, count)| broker_with(p, &vec![IDLE; count]))
        .to_vec();
    brokers.extend([broker_with("d", &[]), broker_with("e", &[])]);
    let view = cluster_of(brokers);

    let plan = plan_all(&view);

    // 400 topics have to move for a perfect result.
    assert!(
        (380..=400).contains(&plan.moves.len()),
        "{}",
        plan.moves.len()
    );
    let after = apply(&view, &plan);
    for (id, broker) in &after.brokers {
        assert!((190..=210).contains(&broker.topics.len()), "broker {id}");
    }
    assert!(
        plan.moves.iter().all(|mv| mv.to > 3),
        "no move between old brokers"
    );
}

/// The old planner moved the lightest topics first, so it needed many moves.
#[test]
fn the_topic_that_fits_moves_first() {
    let mut costs = vec![IDLE; 50];
    costs.extend([4.0, 4.0]);
    let view = cluster_of(vec![
        broker_with("a", &costs),
        broker_with("b", &[IDLE; 50]),
    ]);
    let plan = plan_all(&view);
    assert_eq!(plan.moves.len(), 1);
    assert_eq!(plan.moves[0].cost, 4.0);
    assert!(plan.variation_after < 0.01);
}

#[test]
fn a_hot_topic_is_reported_and_its_neighbours_stay() {
    let mut costs = vec![IDLE; 20];
    costs.push(8.0);
    let view = cluster_of(vec![
        broker_with("a", &costs),
        broker_with("b", &[IDLE; 20]),
    ]);
    let plan = plan_all(&view);
    assert!(plan.moves.is_empty(), "{:?}", plan.moves);
    assert_eq!(plan.hotspots.len(), 1);
    assert_eq!(
        plan.hotspots[0].to_string(),
        "/default/a-20 is 98% of the load on broker 1. Moving it does not help, add partitions"
    );
}

/// What shares the broker of a hot topic moves away when that is worth it.
#[test]
fn load_next_to_a_hot_topic_moves_away() {
    let view = cluster_of(vec![
        broker_with("a", &[8.0, 2.0, 2.0]),
        broker_with("b", &[1.0]),
    ]);
    let plan = plan_all(&view);
    let after = apply(&view, &plan);
    let mut costs = [after.brokers[&1].cost(), after.brokers[&2].cost()];
    costs.sort_by(f64::total_cmp);
    assert_eq!(costs, [5.0, 8.0], "the hot topic is alone");
    assert_eq!(plan.hotspots.len(), 1);
}

#[test]
fn pinned_topics_stay_but_count_as_hotspots() {
    let view = cluster_of(vec![
        broker_with("pinned", &[9.0, 1.0]),
        broker_with("b", &[1.0]),
    ]);
    let plan = plan(&view, usize::MAX, |topic| !topic.contains("pinned"));
    assert!(plan.moves.is_empty());
    assert_eq!(plan.hotspots[0].topic, "/default/pinned-0");
}

#[test]
fn a_silent_broker_neither_gives_nor_gets() {
    let mut silent = broker_with("s", &[]);
    silent.reporting = false;
    let view = cluster_of(vec![
        broker_with("a", &[IDLE; 40]),
        silent,
        broker_with("c", &[]),
    ]);
    let plan = plan_all(&view);
    assert!(plan.moves.len() >= 18);
    assert!(plan.moves.iter().all(|mv| mv.from == 1 && mv.to == 3));
}

/// Costs are equal, but broker 1 has no CPU left.
#[test]
fn a_broker_over_its_limit_gives_topics_away() {
    let view = cluster_of(vec![
        with_cpu(broker_with("a", &[1.0; 10]), 95.0),
        with_cpu(broker_with("b", &[1.0; 10]), 30.0),
    ]);
    let plan = plan_all(&view);
    assert!((1..=3).contains(&plan.moves.len()), "{:?}", plan.moves);
    assert!(plan.moves.iter().all(|mv| mv.from == 1));
}

#[test]
fn no_move_overloads_another_broker() {
    let view = cluster_of(vec![
        with_cpu(broker_with("a", &[1.0; 10]), 95.0),
        with_cpu(broker_with("b", &[1.0; 2]), 71.0),
    ]);
    assert!(plan_all(&view).moves.is_empty());
}

/// High CPU that does not come from topics must not empty the broker.
#[test]
fn an_overloaded_broker_keeps_half_of_the_average() {
    let view = cluster_of(vec![
        with_cpu(broker_with("a", &[0.1; 100]), 400.0),
        with_cpu(broker_with("b", &[0.1; 100]), 0.0),
    ]);
    let after = apply(&view, &plan_all(&view));
    assert!(after.brokers[&1].cost() > 4.9);
}

#[test]
fn partitions_move_apart_when_topics_cost_the_same() {
    let mut full = broker_with("t", &[1.0; 10]);
    full.topics
        .extend(broker_with("orders-part", &[1.0; 6]).topics);
    let mut target = broker_with("u", &[1.0; 9]);
    target.topics[0].name = "/default/orders-part-6".into();
    let view = cluster_of(vec![full, target]);

    let after = apply(&view, &plan_all(&view));

    let partitions = |id: u64| {
        let topics = after.brokers[&id].topics.iter();
        topics.filter(|t| t.name.contains("-part-")).count()
    };
    assert_eq!(partitions(1) + partitions(2), 7);
    assert!((3..=4).contains(&partitions(1)), "{}", partitions(1));
}

#[test]
fn a_shortened_plan_is_the_start_of_the_full_one() {
    let view = cluster_of(vec![broker_with("a", &[IDLE; 40]), broker_with("b", &[])]);
    let full = plan_all(&view);
    let short = plan(&view, 3, |_| true);
    assert_eq!(short.moves, full.moves[..3]);
    assert!(short.variation_after > full.variation_after);
}

/// Random clusters, mostly idle topics with a few expensive ones.
fn random_cluster(rng: &mut StdRng) -> ClusterView {
    let brokers = rng.random_range(2..=8);
    let mut views = Vec::new();
    for id in 0..brokers {
        let count = rng.random_range(0..200);
        let costs: Vec<f64> = (0..count)
            .map(|_| match rng.random_range(0..100) {
                0..70 => IDLE,
                70..97 => rng.random_range(0.01..0.5),
                _ => rng.random_range(0.5..10.0),
            })
            .collect();
        let mut broker = with_cpu(
            broker_with(&format!("b{id}"), &costs),
            rng.random_range(0.0..100.0),
        );
        broker.reporting = rng.random_range(0..10) > 0;
        views.push(broker);
    }
    cluster_of(views)
}

#[test]
fn generated_clusters_get_better_and_stay_stable() {
    let mut rng = StdRng::seed_from_u64(7);
    for round in 0..500 {
        let view = random_cluster(&mut rng);
        let plan = plan_all(&view);
        let mut names: Vec<&str> = plan.moves.iter().map(|mv| mv.topic.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), plan.moves.len(), "round {round}: moved twice");
        assert!(plan.moves.iter().all(|mv| view.brokers[&mv.from].reporting
            && view.brokers[&mv.to].reporting
            && mv.from != mv.to));

        // Without a broker over its limits, only the balance counts: it never gets worse,
        // and the cluster is even or the plan names the reason.
        let mut calm = view.clone();
        for broker in calm.brokers.values_mut() {
            broker.resources.as_mut().unwrap().cpu_percent = 0.0;
            broker.reporting = true;
        }
        let plan = plan_all(&calm);
        let after = apply(&calm, &plan);
        let (before, balance) = (Balance::of(&calm), Balance::of(&after));
        assert!(balance.std_deviation <= before.std_deviation + 1e-9);
        assert!((balance.coefficient_of_variation - plan.variation_after).abs() < 1e-6);
        assert!(
            balance.is_even() || !plan.hotspots.is_empty(),
            "round {round}: {balance:?}"
        );
        // Planning again soon finds nothing to do: topics do not move back and forth.
        let mut settled = after;
        for _ in 0..3 {
            settled = apply(&settled, &plan_all(&settled));
        }
        let again = plan_all(&settled).moves.len();
        assert_eq!(again, 0, "round {round}");
    }
}

#[test]
fn a_large_cluster_is_planned_quickly() {
    let mut rng = StdRng::seed_from_u64(1);
    let mut brokers: Vec<BrokerView> = (0..10)
        .map(|id| {
            let costs: Vec<f64> = (0..5_000).map(|_| rng.random_range(0.01..0.1)).collect();
            broker_with(&format!("b{id}"), &costs)
        })
        .collect();
    brokers.extend((0..5).map(|_| broker_with("new", &[])));
    let started = std::time::Instant::now();
    let plan = plan_all(&cluster_of(brokers));
    println!("{} moves in {:?}", plan.moves.len(), started.elapsed());
    assert!(plan.moves.len() > 5_000);
    assert!(started.elapsed().as_secs() < 20, "{:?}", started.elapsed());
}

/// The plan cannot fill a silent broker, so it must not promise an even cluster.
#[test]
fn the_variation_after_counts_silent_brokers() {
    let mut silent = broker_with("s", &[]);
    silent.reporting = false;
    let mut view = cluster_of(vec![
        broker_with("a", &[0.01; 15]),
        broker_with("b", &[0.01; 5]),
        silent,
    ]);
    let plan = plan(&view, usize::MAX, |_| true);
    assert_eq!(plan.moves.len(), 4);

    for mv in &plan.moves {
        let from = &mut view.brokers.get_mut(&mv.from).unwrap().topics;
        let at = from.iter().position(|t| t.name == mv.topic).unwrap();
        let topic = from.remove(at);
        view.brokers.get_mut(&mv.to).unwrap().topics.push(topic);
    }
    let real = Balance::of(&view).coefficient_of_variation;
    assert!(real > 0.7);
    assert!((plan.variation_after - real).abs() < 1e-9);
}
