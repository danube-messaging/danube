use super::*;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;

const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/mqtt/testdata");

fn der(name: &str) -> Vec<u8> {
    CertificateDer::from_pem_file(format!("{DIR}/{name}"))
        .unwrap()
        .to_vec()
}

fn tls(client_ca: Option<&str>) -> MqttTls {
    MqttTls {
        cert: format!("{DIR}/server.pem"),
        key: format!("{DIR}/server-key.pem"),
        client_ca: client_ca.map(|c| format!("{DIR}/{c}")),
    }
}

#[test]
fn identity_is_the_cn_then_the_first_dns_san() {
    assert_eq!(
        cert_identity(&der("device-cn.pem")).as_deref(),
        Some("press-3")
    );
    assert_eq!(
        cert_identity(&der("device-san.pem")).as_deref(),
        Some("sensor-9")
    );
    assert_eq!(cert_identity(&der("device-anon.pem")), None);
    assert_eq!(
        cert_identity(&der("server.pem")).as_deref(),
        Some("localhost")
    );
}

#[test]
fn garbage_is_no_identity() {
    assert_eq!(cert_identity(&[]), None);
    assert_eq!(cert_identity(&[0x30, 0x84, 0xff, 0xff, 0xff, 0xff]), None);
    let mut cut = der("device-cn.pem");
    cut.truncate(cut.len() / 2);
    assert_eq!(cert_identity(&cut), None);
}

#[test]
fn acceptor_builds_with_and_without_client_ca() {
    assert!(build_acceptor(&tls(None)).is_ok());
    assert!(build_acceptor(&tls(Some("ca.pem"))).is_ok());
}

#[test]
fn bad_files_fail_at_boot_with_the_path() {
    let mut t = tls(None);
    t.cert = "/nonexistent/mqtt.pem".into();
    let err = build_acceptor(&t).err().unwrap().to_string();
    assert!(err.contains("/nonexistent/mqtt.pem"), "{err}");

    let mut t = tls(None);
    t.key = format!("{DIR}/device-cn-key.pem");
    let err = format!("{:#}", build_acceptor(&t).err().unwrap());
    assert!(err.contains("do not match"), "{err}");

    let err = build_acceptor(&tls(Some("missing-ca.pem")))
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("missing-ca.pem"), "{err}");
}
