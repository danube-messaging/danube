use super::*;
use crate::danube_service::load_manager::executor::Trigger;
use crate::danube_service::load_manager::planner::PlannedMove;

fn analysis(uneven: bool, moves: usize) -> Analysis {
    let mv = PlannedMove {
        topic: "/default/t".into(),
        from: 1,
        to: 2,
        cost: 1.0,
    };
    Analysis {
        balance: Balance {
            coefficient_of_variation: 0.8,
            overloaded: if uneven { vec![1] } else { vec![] },
            ..Default::default()
        },
        plan: Plan {
            moves: vec![mv; moves],
            variation_after: 0.02,
            ..Default::default()
        },
        warnings: vec!["something is left out".into()],
    }
}

#[test]
fn the_summary_says_what_to_do() {
    let summary = |a: Analysis, mode, brokers| a.advice(mode, brokers, None)[0].clone();
    let advise = summary(analysis(true, 3), Mode::Advise, 2);
    assert!(advise.contains("Moving 3 topic(s)") && advise.contains("from 80% to 2%"));
    assert!(advise.contains("danube broker rebalance --dry-run"));
    assert!(summary(analysis(true, 3), Mode::Auto, 2).contains("Mode auto moves them"));
    assert!(summary(analysis(true, 0), Mode::Auto, 2).contains("no topic can move"));
    assert!(summary(analysis(false, 0), Mode::Auto, 2).contains("is balanced"));
    assert!(summary(analysis(false, 0), Mode::Auto, 1).contains("Fewer than two"));
}

#[test]
fn a_running_rebalance_comes_first_and_warnings_follow() {
    let run = RunStatus {
        trigger: Trigger::Manual,
        planned: 9,
        in_progress: 1,
        moved: 4,
        skipped: 0,
        started_at: 0,
        finished_at: None,
        message: String::new(),
    };
    let advice = analysis(true, 3).advice(Mode::Advise, 2, Some(&run));
    assert!(advice[0].contains("4 of 9"));
    assert_eq!(advice[1], "something is left out");
}

#[test]
fn long_lists_of_topics_are_cut() {
    let topics: Vec<String> = (10..25).map(|i| format!("/default/t{i}")).collect();
    let text = names(topics.iter().map(String::as_str).collect());
    assert!(text.starts_with("/default/t10, ") && text.ends_with(" and 5 more"));
}
