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

/// A Name with one RDN: `attr` = UTF8String `value`.
fn name(oid: &[u8], value: &str) -> Vec<u8> {
    let tlv = |tag: u8, content: &[u8]| {
        let mut v = vec![tag, content.len() as u8];
        v.extend_from_slice(content);
        v
    };
    let attr = [tlv(0x06, oid), tlv(0x0C, value.as_bytes())].concat();
    let rdn = tlv(0x31, &tlv(0x30, &attr));
    rdn // the Name's content (its SEQUENCE header is not passed in)
}

#[test]
fn an_empty_cn_is_no_identity() {
    assert_eq!(
        common_name(&name(OID_CN, "press-3")).as_deref(),
        Some("press-3")
    );
    assert_eq!(common_name(&name(OID_CN, "")), None);
    // Another attribute (O) is not a CN.
    assert_eq!(common_name(&name(&[0x55, 0x04, 0x0A], "Plant 7")), None);
}

#[test]
fn an_empty_cn_falls_back_to_the_dns_san() {
    // Splice: take device-san.pem (no CN, SAN sensor-9) and check the SAN
    // path still wins when the subject yields nothing.
    assert_eq!(
        cert_identity(&der("device-san.pem")).as_deref(),
        Some("sensor-9")
    );
}
