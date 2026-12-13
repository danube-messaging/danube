//! [`Secret`]: a string that never shows up in `Debug` output.
//!
//! For JWT secrets, tokens and passwords held in configuration structs that
//! derive `Debug`: a `{:?}` of the struct prints `<redacted>` instead of the
//! value. There is no `Display`, so `{}` does not compile; read the value
//! with [`Secret::expose`] (or through `Deref<Target = str>`) where it is
//! actually used.

use std::fmt;
use std::ops::Deref;

use serde::{Deserialize, Serialize};

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The secret value.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            f.write_str("\"\"")
        } else {
            f.write_str("<redacted>")
        }
    }
}

impl Deref for Secret {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl std::str::FromStr for Secret {
    type Err = std::convert::Infallible;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    #[allow(dead_code)]
    struct Config {
        name: &'static str,
        secret: Secret,
        maybe: Option<Secret>,
    }

    #[test]
    fn debug_never_shows_the_value() {
        let c = Config {
            name: "edge",
            secret: Secret::new("hunter2"),
            maybe: Some("s3cret".into()),
        };
        let out = format!("{c:?} {c:#?}");
        assert!(!out.contains("hunter2") && !out.contains("s3cret"), "{out}");
        assert!(out.contains("<redacted>"));
        assert_eq!(format!("{:?}", Secret::default()), "\"\"");
    }

    #[test]
    fn value_is_kept_and_serialized_as_a_plain_string() {
        let s: Secret = "k".parse().unwrap();
        assert_eq!(s.expose(), "k");
        assert_eq!(&*s, "k");
        assert_eq!(serde_json::to_string(&s).unwrap(), "\"k\"");
        let back: Secret = serde_json::from_str("\"k\"").unwrap();
        assert_eq!(back, s);
    }
}
