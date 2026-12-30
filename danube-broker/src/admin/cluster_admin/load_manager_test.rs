use super::*;

#[test]
fn only_the_given_settings_change() {
    let mut cfg = LoadManagerConfig::default();
    let req = ConfigureLoadManagerRequest {
        mode: Some("auto".into()),
        pin: vec![
            "/default/a".into(),
            "/default/b".into(),
            "/default/a".into(),
        ],
        ..Default::default()
    };
    change(&mut cfg, req).unwrap();
    let req = ConfigureLoadManagerRequest {
        pace: Some("fast".into()),
        unpin: vec!["/default/a".into()],
        ..Default::default()
    };
    change(&mut cfg, req).unwrap();

    assert_eq!(cfg.mode, Mode::Auto);
    assert_eq!(cfg.pace, Pace::Fast);
    assert_eq!(cfg.pinned_topics, ["/default/b"]);
}

#[test]
fn mistakes_are_refused() {
    let wrong = [
        ConfigureLoadManagerRequest {
            mode: Some("on".into()),
            ..Default::default()
        },
        ConfigureLoadManagerRequest {
            unpin: vec!["/default/not-pinned".into()],
            ..Default::default()
        },
        ConfigureLoadManagerRequest {
            failover_delay_seconds: Some(5),
            ..Default::default()
        },
    ];
    for req in wrong {
        assert!(change(&mut LoadManagerConfig::default(), req).is_err());
    }
}
