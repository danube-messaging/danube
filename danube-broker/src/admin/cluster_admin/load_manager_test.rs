use super::*;
use danube_core::metadata::MemoryStore;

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
    change(&mut cfg, &req).unwrap();
    let req = ConfigureLoadManagerRequest {
        pace: Some("fast".into()),
        unpin: vec!["/default/a".into()],
        ..Default::default()
    };
    change(&mut cfg, &req).unwrap();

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
        assert!(change(&mut LoadManagerConfig::default(), &req).is_err());
    }
}

/// Two commands at the same time: both changes are kept.
#[tokio::test]
async fn changes_at_the_same_time_are_all_kept() {
    let store = MetadataStorage::InMemory(MemoryStore::new().await.unwrap());
    let auto = ConfigureLoadManagerRequest {
        mode: Some("auto".into()),
        ..Default::default()
    };
    let pin = ConfigureLoadManagerRequest {
        pin: vec!["/default/a".into()],
        ..Default::default()
    };
    // Both start from the same old settings, like two brokers that lag behind.
    let old = LoadManagerConfig::default;
    let (first, second) = tokio::join!(
        change_stored(&store, old(), &auto),
        change_stored(&store, old(), &pin)
    );
    first.unwrap();
    second.unwrap();

    let stored = store.get(CONFIG_PATH, MetaOptions::None).await.unwrap();
    let cfg: LoadManagerConfig = serde_json::from_value(stored.unwrap()).unwrap();
    assert_eq!(cfg.mode, Mode::Auto);
    assert_eq!(cfg.pinned_topics, ["/default/a"]);
}
