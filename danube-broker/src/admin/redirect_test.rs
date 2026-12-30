use super::{reachable_admin_endpoint, refusal};
use danube_core::admin_proto::OWNER_ADMIN_ADDR_METADATA;
use serde_json::{json, Map, Value};

fn registration(value: Value) -> Map<String, Value> {
    value.as_object().cloned().expect("object")
}

#[test]
fn admin_endpoint_is_the_registered_address() {
    let info = registration(json!({
        "broker_url": "http://10.0.0.5:6650",
        "admin_addr": "http://10.0.0.5:50051",
    }));
    assert_eq!(
        reachable_admin_endpoint(&info).as_deref(),
        Some("http://10.0.0.5:50051")
    );
}

#[test]
fn admin_endpoint_bound_on_all_interfaces_uses_the_advertised_host() {
    let info = registration(json!({
        "broker_url": "https://broker-1.danube.svc:6650",
        "admin_addr": "https://0.0.0.0:50051",
    }));
    assert_eq!(
        reachable_admin_endpoint(&info).as_deref(),
        Some("https://broker-1.danube.svc:50051")
    );

    let ipv6 = registration(json!({
        "broker_url": "http://broker-2:6650",
        "admin_addr": "http://[::]:6650",
    }));
    assert_eq!(
        reachable_admin_endpoint(&ipv6).as_deref(),
        Some("http://broker-2:6650")
    );
}

#[test]
fn admin_endpoint_missing_from_registration() {
    let info = registration(json!({ "broker_url": "http://10.0.0.5:6650" }));
    assert_eq!(reachable_admin_endpoint(&info), None);
}

#[test]
fn refusal_names_the_owner_and_carries_its_endpoint() {
    let status = refusal(
        "topic /default/orders",
        "42",
        Some("http://10.0.0.5:6650".to_string()),
    );
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(status.message().contains("broker 42"));
    assert_eq!(
        status
            .metadata()
            .get(OWNER_ADMIN_ADDR_METADATA)
            .and_then(|v| v.to_str().ok()),
        Some("http://10.0.0.5:6650")
    );

    let unknown = refusal("topic /default/orders", "42", None);
    assert!(unknown.metadata().get(OWNER_ADMIN_ADDR_METADATA).is_none());
}
