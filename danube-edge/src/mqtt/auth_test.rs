use super::*;
use bytes::Bytes;
use danube_core::jwt::{create_token, Claims};
use mqtt_frame::ProtocolLevel;

const SECRET: &str = "device-secret";

fn connect(password: Option<&str>) -> Connect {
    Connect {
        protocol_level: ProtocolLevel::V311,
        client_id: "c1".into(),
        clean_session: true,
        keep_alive: 30,
        will: None,
        username: Some("ignored".into()),
        password: password.map(|p| Bytes::from(p.to_string())),
        properties: vec![],
    }
}

fn token(sub: &str, secret: &str, exp_offset: i64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let claims = Claims {
        iss: "danube-auth".into(),
        exp: (now + exp_offset) as u64,
        sub: sub.into(),
        principal_type: "service_account".into(),
        principal_name: sub.into(),
    };
    create_token(&claims, secret).unwrap()
}

fn auth(mode: MqttAuthMode, allowed: Option<&str>) -> DeviceAuth {
    DeviceAuth::new(&MqttAuth {
        mode,
        jwt_secret: Some(SECRET.into()),
        allowed_topics: allowed.map(str::to_string),
    })
}

#[test]
fn none_accepts_anyone_and_any_topic() {
    let device = auth(MqttAuthMode::None, None)
        .authenticate(&connect(None), None)
        .unwrap();
    assert_eq!(device.identity, None);
    assert!(device.may_publish("anything/at/all"));
}

#[test]
fn jwt_takes_the_subject_as_identity() {
    let t = token("press-3", SECRET, 3600);
    let device = auth(MqttAuthMode::Jwt, None)
        .authenticate(&connect(Some(&t)), None)
        .unwrap();
    assert_eq!(device.identity.as_deref(), Some("press-3"));
}

#[test]
fn jwt_refuses_missing_wrong_secret_expired_and_garbage() {
    let a = auth(MqttAuthMode::Jwt, None);
    let bad = Err(Refusal::BadCredentials);
    assert_eq!(a.authenticate(&connect(None), None), bad);
    assert_eq!(a.authenticate(&connect(Some("not-a-jwt")), None), bad);
    let other = token("press-3", "the-cluster-secret", 3600);
    assert_eq!(a.authenticate(&connect(Some(&other)), None), bad);
    let expired = token("press-3", SECRET, -3600);
    assert_eq!(a.authenticate(&connect(Some(&expired)), None), bad);
    // A certificate identity does not replace the token.
    assert_eq!(a.authenticate(&connect(None), Some("press-3")), bad);
}

#[test]
fn mtls_takes_the_certificate_identity() {
    let a = auth(MqttAuthMode::Mtls, None);
    let device = a.authenticate(&connect(None), Some("press-3")).unwrap();
    assert_eq!(device.identity.as_deref(), Some("press-3"));
    assert_eq!(
        a.authenticate(&connect(None), None),
        Err(Refusal::NotAuthorized)
    );
}

#[test]
fn the_topic_rule_is_filled_with_the_identity() {
    let a = auth(MqttAuthMode::Mtls, Some("plant-7/{id}/#"));
    let device = a.authenticate(&connect(None), Some("press-3")).unwrap();
    assert!(device.may_publish("plant-7/press-3/temp"));
    assert!(device.may_publish("plant-7/press-3/a/b/c"));
    assert!(
        device.may_publish("plant-7/press-3"),
        "# also matches the parent level"
    );
    assert!(!device.may_publish("plant-7/press-4/temp"));
    assert!(!device.may_publish("plant-7/press-30/temp"));
    assert!(!device.may_publish("plant-8/press-3/temp"));
}

#[test]
fn single_level_wildcards_and_fixed_rules() {
    let a = auth(MqttAuthMode::Jwt, Some("devices/{id}/+/telemetry"));
    let t = token("s1", SECRET, 3600);
    let device = a.authenticate(&connect(Some(&t)), None).unwrap();
    assert!(device.may_publish("devices/s1/room-2/telemetry"));
    assert!(!device.may_publish("devices/s1/room-2/telemetry/extra"));
    assert!(!device.may_publish("devices/s1/telemetry"));

    // A rule without {id} applies to every device, also without auth.
    let fixed = auth(MqttAuthMode::None, Some("sensors/#"))
        .authenticate(&connect(None), None)
        .unwrap();
    assert!(fixed.may_publish("sensors/x"));
    assert!(!fixed.may_publish("actuators/x"));
}

#[test]
fn an_identity_that_would_widen_the_rule_is_refused() {
    let a = auth(MqttAuthMode::Mtls, Some("devices/{id}/#"));
    for id in ["#", "+", "a/b", "", "a\0b"] {
        assert_eq!(
            a.authenticate(&connect(None), Some(id)),
            Err(Refusal::NotAuthorized),
            "identity {id:?}"
        );
    }
}

#[test]
fn connack_codes() {
    assert_eq!(Refusal::BadCredentials.connack_code(false), 0x04);
    assert_eq!(Refusal::NotAuthorized.connack_code(false), 0x05);
    assert_eq!(Refusal::BadCredentials.connack_code(true), 0x86);
    assert_eq!(Refusal::NotAuthorized.connack_code(true), 0x87);
}

#[test]
fn config_validation() {
    let tls = |ca: bool| crate::config::MqttTls {
        cert: "c".into(),
        key: "k".into(),
        client_ca: ca.then(|| "ca".into()),
    };
    let cfg = |mode, secret: Option<&str>, allowed: Option<&str>| MqttAuth {
        mode,
        jwt_secret: secret.map(str::to_string),
        allowed_topics: allowed.map(str::to_string),
    };
    assert!(cfg(MqttAuthMode::Jwt, None, None).validate(None).is_err());
    assert!(cfg(MqttAuthMode::Jwt, Some("s"), None)
        .validate(None)
        .is_ok());
    assert!(cfg(MqttAuthMode::Mtls, None, None)
        .validate(Some(&tls(false)))
        .is_err());
    assert!(cfg(MqttAuthMode::Mtls, None, None)
        .validate(Some(&tls(true)))
        .is_ok());
    assert!(cfg(MqttAuthMode::None, None, Some("d/{id}/#"))
        .validate(None)
        .is_err());
    assert!(cfg(MqttAuthMode::None, None, Some("d/#"))
        .validate(None)
        .is_ok());
}
