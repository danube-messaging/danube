use super::*;

fn pinning(pins: &[&str]) -> LoadManagerConfig {
    LoadManagerConfig {
        pinned_topics: pins.iter().map(|p| p.to_string()).collect(),
        ..Default::default()
    }
}

#[test]
fn the_defaults_only_advise() {
    let config: LoadManagerConfig = serde_yaml::from_str("{}").unwrap();
    assert_eq!(config, LoadManagerConfig::default());
    assert_eq!(config.mode, Mode::Advise);
    assert_eq!(config.pace, Pace::Normal);
    assert_eq!(config.failover_delay_seconds, 32);
    config.validate().unwrap();
}

#[test]
fn names_match_the_stored_settings() {
    for mode in [Mode::Advise, Mode::Auto] {
        assert_eq!(serde_json::to_value(mode).unwrap(), mode.name());
        assert_eq!(Mode::from_name(mode.name()), Ok(mode));
    }
    for pace in [Pace::Slow, Pace::Normal, Pace::Fast] {
        assert_eq!(serde_json::to_value(pace).unwrap(), pace.name());
        assert_eq!(Pace::from_name(pace.name()), Ok(pace));
    }
    assert!(Mode::from_name("on").is_err());
    assert!(Pace::from_name("aggressive").is_err());
}

#[test]
fn settings_of_older_versions_are_refused() {
    let error = serde_yaml::from_str::<LoadManagerConfig>("assignment_strategy: weighted_load")
        .unwrap_err()
        .to_string();
    assert!(error.contains("assignment_strategy") && error.contains("mode"));
}

#[test]
fn a_failover_delay_below_the_registration_ttl_is_refused() {
    let config = |seconds| LoadManagerConfig {
        failover_delay_seconds: seconds,
        ..Default::default()
    };
    assert!(config(31).validate().is_err());
    config(32).validate().unwrap();
}

#[test]
fn only_topics_and_namespaces_can_be_pinned() {
    for pin in ["/default/payments", "/default/*", "/default/a/b"] {
        pinning(&[pin]).validate().unwrap();
    }
    let wrong = [
        "",
        "/",
        "*",
        "/*",
        "//*",
        "payments",
        "/default",
        "/default/",
        "/default/pay*",
        "/*/t",
    ];
    for pin in wrong {
        assert!(pinning(&[pin]).validate().is_err(), "{pin}");
    }
}

#[test]
fn pinned_topics() {
    let config = pinning(&["/system/*", "/admin/critical"]);
    for topic in [
        "/system/metrics",
        "/system/logs/a",
        "/admin/critical",
        "/admin/critical-part-0",
    ] {
        assert!(config.is_pinned(topic), "{topic}");
    }
    for topic in ["/systemx/t", "/system/", "/admin/critical-2", "/default/t"] {
        assert!(!config.is_pinned(topic), "{topic}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_pace_limits_the_moves_per_minute() {
    let mut starts: VecDeque<Instant> = (0..20).map(|_| Instant::now()).collect();
    assert!(!Pace::Normal.allows_another(&mut starts));
    assert!(Pace::Fast.allows_another(&mut starts));
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(Pace::Normal.allows_another(&mut starts));
}
