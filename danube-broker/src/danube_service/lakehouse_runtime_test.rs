use super::{start_lakehouse_runtime, NodeRole};

#[tokio::test(flavor = "multi_thread")]
async fn no_config_starts_no_runtime() {
    for role in [NodeRole::All, NodeRole::Lakehouse, NodeRole::Broker] {
        assert!(start_lakehouse_runtime(role, None).await.unwrap().is_none());
    }
}

/// Regression: the runtime used `block_on` inside the broker's async startup,
/// which panics as soon as `DANUBE_LAKEHOUSE_CONFIG` is set.
#[tokio::test(flavor = "multi_thread")]
async fn config_starts_runtime_inside_async_startup() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("lakehouse.yaml");
    std::fs::write(
        &cfg_path,
        format!(
            "broker:\n  address: \"127.0.0.1:1\"\nstorage:\n  backend: fs\n  root: \"{}\"\ntopics:\n  - namespace: default\n    topic: events\n    table_name: events\n",
            dir.path().display()
        ),
    )
    .unwrap();

    let rt = start_lakehouse_runtime(NodeRole::All, Some(cfg_path.to_string_lossy().into_owned()))
        .await
        .unwrap()
        .expect("runtime started");
    rt.shutdown().await;
}
