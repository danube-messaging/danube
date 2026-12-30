use super::*;

fn totals(bytes_in: u64, bytes_out: u64, messages: u64) -> TrafficTotals {
    TrafficTotals {
        bytes_in,
        bytes_out,
        messages,
    }
}

fn update(rates: &mut TopicRates, totals: TrafficTotals, now: Instant) -> Traffic {
    rates.update(vec![("/default/a".to_string(), totals)], now)[0].traffic
}

#[test]
fn steady_traffic_gives_its_rate() {
    let start = Instant::now();
    let mut rates = TopicRates::new(start);
    for i in 1..=5 {
        let now = start + Duration::from_secs(30 * i);
        let traffic = update(&mut rates, totals(3_000 * i, 30_000 * i, 60 * i), now);
        assert!((traffic.bytes_in - 100.0).abs() < 0.001);
        assert!((traffic.bytes_out - 1_000.0).abs() < 0.001);
        assert!((traffic.messages - 2.0).abs() < 0.001);
    }
}

#[test]
fn a_short_burst_is_smoothed_and_fades() {
    let start = Instant::now();
    let mut rates = TopicRates::new(start);
    let at = |secs| start + Duration::from_secs(secs);
    update(&mut rates, totals(0, 0, 0), at(30));

    let burst = update(&mut rates, totals(30_000, 0, 1), at(60)).bytes_in;
    assert!(burst > 300.0 && burst < 500.0, "{burst} of 1000");

    let mut last = burst;
    for i in 3..20 {
        let traffic = update(&mut rates, totals(30_000, 0, 1), at(30 * i)).bytes_in;
        assert!(traffic < last);
        last = traffic;
    }
    assert!(last < 1.0);
}

#[test]
fn a_topic_that_came_back_starts_from_zero() {
    let start = Instant::now();
    let mut rates = TopicRates::new(start);
    let at = |secs| start + Duration::from_secs(secs);
    update(&mut rates, totals(1_000_000, 0, 1_000), at(10));
    let traffic = update(&mut rates, totals(100, 0, 1), at(20));
    assert!(traffic.bytes_in < 100_000.0 && traffic.bytes_in > 0.0);
}

#[test]
fn topics_that_left_are_forgotten() {
    let start = Instant::now();
    let mut rates = TopicRates::new(start);
    update(&mut rates, totals(1, 1, 1), start + Duration::from_secs(1));
    assert!(rates
        .update(vec![], start + Duration::from_secs(2))
        .is_empty());
    assert!(rates.topics.is_empty());
}
