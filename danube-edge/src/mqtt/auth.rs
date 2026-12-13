//! MQTT device authentication and the topic rule (`--mqtt-auth`,
//! `--mqtt-allowed-topics`).
//!
//! - `none`: any device connects; no identity.
//! - `jwt`: a Danube JWT in the CONNECT password, signed with the MQTT JWT
//!   secret (not the cluster's) and not expired. Identity: its subject.
//! - `mtls`: the TLS layer already verified a client certificate against the
//!   MQTT client CA. Identity: its CN, else its first DNS SAN.
//!
//! One rule decides where a device may publish: an MQTT topic filter in
//! which `{id}` is the device identity (`devices/{id}/#`). Without a rule a
//! device may publish to any mapped topic.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mqtt_frame::packet::Connect;

use crate::config::{MqttAuth, MqttAuthMode};

/// Why a CONNECT was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// Missing, invalid or expired credentials.
    BadCredentials,
    /// Authenticated, but without a usable identity.
    NotAuthorized,
}

impl Refusal {
    /// CONNACK return code (v3.1.1) or reason code (v5).
    pub fn connack_code(self, v5: bool) -> u8 {
        match (self, v5) {
            (Refusal::BadCredentials, false) => 0x04,
            (Refusal::NotAuthorized, false) => 0x05,
            (Refusal::BadCredentials, true) => 0x86,
            (Refusal::NotAuthorized, true) => 0x87,
        }
    }

    pub fn metric_reason(self) -> &'static str {
        match self {
            Refusal::BadCredentials => "bad_credentials",
            Refusal::NotAuthorized => "not_authorized",
        }
    }
}

/// An authenticated device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Device {
    /// JWT subject or certificate identity; `None` with `--mqtt-auth none`.
    pub identity: Option<String>,
    /// The topic rule with `{id}` filled in, split into levels.
    allowed: Option<Vec<String>>,
    /// When the device's token expires (`jwt`); the session ends then.
    pub expires_at: Option<SystemTime>,
}

impl Device {
    /// Whether the token has expired (never without a token).
    pub fn expired(&self) -> bool {
        self.expires_at.is_some_and(|at| SystemTime::now() >= at)
    }

    /// Time left until the token expires; `None` without a token.
    pub fn time_left(&self) -> Option<Duration> {
        self.expires_at.map(|at| {
            at.duration_since(SystemTime::now())
                .unwrap_or(Duration::ZERO)
        })
    }

    /// Whether the device may publish to `topic`.
    pub fn may_publish(&self, topic: &str) -> bool {
        match &self.allowed {
            None => true,
            Some(filter) => filter_matches(filter, topic),
        }
    }
}

/// Device authentication of one listener.
#[derive(Debug, Clone)]
pub struct DeviceAuth {
    mode: MqttAuthMode,
    jwt_secret: Option<danube_core::secret::Secret>,
    allowed_topics: Option<String>,
}

impl DeviceAuth {
    pub fn new(config: &MqttAuth) -> Self {
        Self {
            mode: config.mode,
            jwt_secret: config.jwt_secret.clone(),
            allowed_topics: config.allowed_topics.clone(),
        }
    }

    pub fn mode(&self) -> MqttAuthMode {
        self.mode
    }

    /// Check a CONNECT. `cert_identity` is the identity of the verified
    /// client certificate, if the device presented one.
    pub fn authenticate(
        &self,
        connect: &Connect,
        cert_identity: Option<&str>,
    ) -> Result<Device, Refusal> {
        let mut expires_at = None;
        let identity = match self.mode {
            MqttAuthMode::None => None,
            MqttAuthMode::Jwt => {
                let token = connect
                    .password
                    .as_ref()
                    .and_then(|p| std::str::from_utf8(p).ok())
                    .ok_or(Refusal::BadCredentials)?;
                let secret = self.jwt_secret.as_deref().ok_or(Refusal::BadCredentials)?;
                let claims = danube_core::jwt::validate_token(token.trim(), secret)
                    .map_err(|_| Refusal::BadCredentials)?;
                let expiry = UNIX_EPOCH + Duration::from_secs(claims.exp);
                // validate_token allows 60 s of clock skew; a session needs
                // time left, or it would be closed right after CONNACK.
                if SystemTime::now() >= expiry {
                    return Err(Refusal::BadCredentials);
                }
                expires_at = Some(expiry);
                Some(claims.sub)
            }
            MqttAuthMode::Mtls => Some(
                cert_identity
                    .map(str::to_string)
                    .ok_or(Refusal::NotAuthorized)?,
            ),
        };

        // An empty (or blank) subject or certificate identity names nobody:
        // it would label messages with "" and let such devices take over
        // each other's sessions.
        if identity.as_deref().is_some_and(|id| id.trim().is_empty()) {
            return Err(Refusal::NotAuthorized);
        }

        let allowed = match &self.allowed_topics {
            None => None,
            Some(template) => Some(fill_template(template, identity.as_deref())?),
        };
        Ok(Device {
            identity,
            allowed,
            expires_at,
        })
    }
}

/// Split the rule into levels and put the identity in place of `{id}`. The
/// identity is one literal level: one with `/`, `+`, `#` or NUL would widen
/// the rule, so it is refused.
fn fill_template(template: &str, identity: Option<&str>) -> Result<Vec<String>, Refusal> {
    let needs_id = template.contains("{id}");
    let id = match (needs_id, identity) {
        (false, _) => "",
        (true, Some(id))
            if !id.is_empty() && !id.contains(['/', '+', '#', '\0']) && id.len() <= 256 =>
        {
            id
        }
        (true, _) => return Err(Refusal::NotAuthorized),
    };
    Ok(template
        .split('/')
        .map(|level| level.replace("{id}", id))
        .collect())
}

/// MQTT filter match: `+` one level, `#` the rest (also none).
fn filter_matches(filter: &[String], topic: &str) -> bool {
    let mut levels = topic.split('/');
    for f in filter {
        if f == "#" {
            return true;
        }
        match levels.next() {
            Some(level) if f == "+" || f == level => {}
            _ => return false,
        }
    }
    levels.next().is_none()
}

#[cfg(test)]
#[path = "auth_test.rs"]
mod tests;
