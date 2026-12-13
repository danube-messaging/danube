//! TLS for the MQTT listener (port 8883).
//!
//! - [`build_acceptor`]: a `TlsAcceptor` from PEM files, on the aws-lc-rs
//!   provider the rest of the workspace uses. With a client CA, every device
//!   must present a certificate signed by it (mTLS).
//! - [`cert_identity`]: the device identity of a verified client
//!   certificate: its subject CN, else its first DNS SAN.

use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

use crate::config::MqttTls;

/// Build the MQTT TLS acceptor. Fails on unreadable or invalid files, so a
/// misconfigured edge stops at boot instead of refusing every device.
pub fn build_acceptor(tls: &MqttTls) -> Result<TlsAcceptor> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&tls.cert)
        .with_context(|| format!("cannot read MQTT TLS certificate {}", tls.cert))?
        .collect::<Result<_, _>>()
        .with_context(|| format!("invalid MQTT TLS certificate {}", tls.cert))?;
    if certs.is_empty() {
        return Err(anyhow!("no certificate in {}", tls.cert));
    }
    let key = PrivateKeyDer::from_pem_file(&tls.key)
        .with_context(|| format!("cannot read MQTT TLS key {}", tls.key))?;

    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .context("TLS protocol versions")?;

    let builder = match &tls.client_ca {
        Some(ca_path) => {
            let mut roots = RootCertStore::empty();
            for ca in CertificateDer::pem_file_iter(ca_path)
                .with_context(|| format!("cannot read MQTT client CA {ca_path}"))?
            {
                let ca = ca.with_context(|| format!("invalid MQTT client CA {ca_path}"))?;
                roots
                    .add(ca)
                    .with_context(|| format!("invalid MQTT client CA {ca_path}"))?;
            }
            if roots.is_empty() {
                return Err(anyhow!("no certificate in MQTT client CA {ca_path}"));
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .context("MQTT client certificate verifier")?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };

    let config = builder
        .with_single_cert(certs, key)
        .context("MQTT TLS certificate and key do not match")?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Device identity of a client certificate: the subject CN, else the first
/// DNS SAN. `None` when it has neither or cannot be read. Only called on a
/// certificate rustls already verified.
pub fn cert_identity(cert: &[u8]) -> Option<String> {
    let tbs = tbs_fields(cert)?;
    common_name(tbs.subject).or_else(|| tbs.extensions.and_then(first_dns_san))
}

// ── Minimal DER reading (X.509 subject and SAN only) ────────────────────────

const SEQUENCE: u8 = 0x30;
const SET: u8 = 0x31;
const OID: u8 = 0x06;
const OCTET_STRING: u8 = 0x04;
const EXPLICIT_0: u8 = 0xA0;
const EXPLICIT_3: u8 = 0xA3;
const DNS_NAME: u8 = 0x82;
/// 2.5.4.3 (commonName)
const OID_CN: &[u8] = &[0x55, 0x04, 0x03];
/// 2.5.29.17 (subjectAltName)
const OID_SAN: &[u8] = &[0x55, 0x1D, 0x11];

/// One tag-length-value: `(tag, content, rest)`. Single-byte tags only.
fn tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = if first < 0x80 {
        (first as usize, rest)
    } else {
        let n = (first & 0x7F) as usize;
        if n == 0 || n > 4 || rest.len() < n {
            return None;
        }
        let len = rest[..n]
            .iter()
            .fold(0usize, |acc, b| (acc << 8) | *b as usize);
        (len, &rest[n..])
    };
    if rest.len() < len {
        return None;
    }
    Some((tag, &rest[..len], &rest[len..]))
}

/// Iterate the elements of a constructed value.
fn elements(mut content: &[u8]) -> impl Iterator<Item = (u8, &[u8])> {
    std::iter::from_fn(move || {
        let (tag, value, rest) = tlv(content)?;
        content = rest;
        Some((tag, value))
    })
}

struct Tbs<'a> {
    subject: &'a [u8],
    extensions: Option<&'a [u8]>,
}

fn tbs_fields(cert: &[u8]) -> Option<Tbs<'_>> {
    let (tag, certificate, _) = tlv(cert)?;
    if tag != SEQUENCE {
        return None;
    }
    let (tag, tbs, _) = tlv(certificate)?;
    if tag != SEQUENCE {
        return None;
    }
    let mut fields = elements(tbs).peekable();
    if fields.peek().map(|(t, _)| *t) == Some(EXPLICIT_0) {
        fields.next(); // version
    }
    fields.next()?; // serialNumber
    fields.next()?; // signature algorithm
    fields.next()?; // issuer
    fields.next()?; // validity
    let (tag, subject) = fields.next()?;
    if tag != SEQUENCE {
        return None;
    }
    let extensions = fields.find(|(t, _)| *t == EXPLICIT_3).map(|(_, v)| v);
    Some(Tbs {
        subject,
        extensions,
    })
}

/// The first commonName of a Name.
fn common_name(name: &[u8]) -> Option<String> {
    for (tag, rdn) in elements(name) {
        if tag != SET {
            continue;
        }
        for (tag, attr) in elements(rdn) {
            if tag != SEQUENCE {
                continue;
            }
            let mut parts = elements(attr);
            let (tag, oid) = parts.next()?;
            if tag == OID && oid == OID_CN {
                let (tag, value) = parts.next()?;
                // UTF8String, PrintableString, IA5String
                // An empty CN is no identity: fall back to the DNS SAN.
                if matches!(tag, 0x0C | 0x13 | 0x16) && !value.is_empty() {
                    return std::str::from_utf8(value).ok().map(str::to_string);
                }
            }
        }
    }
    None
}

/// The first dNSName of the subjectAltName extension.
fn first_dns_san(explicit_extensions: &[u8]) -> Option<String> {
    let (tag, extensions, _) = tlv(explicit_extensions)?;
    if tag != SEQUENCE {
        return None;
    }
    for (tag, ext) in elements(extensions) {
        if tag != SEQUENCE {
            continue;
        }
        let mut parts = elements(ext);
        let Some((OID, oid)) = parts.next() else {
            continue;
        };
        if oid != OID_SAN {
            continue;
        }
        // Skip the optional `critical` BOOLEAN; extnValue is an OCTET STRING.
        let value = parts.find(|(t, _)| *t == OCTET_STRING).map(|(_, v)| v)?;
        let (tag, names, _) = tlv(value)?;
        if tag != SEQUENCE {
            return None;
        }
        return elements(names)
            .find(|(t, v)| *t == DNS_NAME && !v.is_empty())
            .and_then(|(_, v)| std::str::from_utf8(v).ok().map(str::to_string));
    }
    None
}

#[cfg(test)]
#[path = "tls_test.rs"]
mod tests;
