//! The load manager settings of the cluster, stored in Raft. The CLI, MCP and
//! `danube apply` use the same four fields.

use std::collections::VecDeque;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::resources::partition_base;

/// Broker registration TTL in cluster mode (seconds).
pub(crate) const REGISTRATION_TTL_SECONDS: u64 = 32;

/// How often each broker reports its load.
pub(crate) const LOAD_REPORT_INTERVAL: Duration = Duration::from_secs(10);

/// Example: `{"mode":"auto","pace":"normal","pinned_topics":["/default/payments"],
/// "failover_delay_seconds":32}`. Unknown fields are refused, so a typo or a setting of an
/// older version never looks accepted.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadManagerConfig {
    pub mode: Mode,
    pub pace: Pace,
    /// Rebalancing never moves these: a topic (`/default/payments`, with its partitions)
    /// or a namespace (`/system/*`).
    pub pinned_topics: Vec<String>,
    /// How long a broker may stay unresponsive before its topics move to other brokers. A
    /// larger value gives a restarting broker time to come back and keep its topics.
    pub failover_delay_seconds: u64,
}

/// Whether the leader rebalances on its own. New topics are placed, and dead brokers are
/// replaced, in both modes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Show what to move, and move nothing.
    #[default]
    Advise,
    Auto,
}

/// How fast a rebalance runs, which is how many clients reconnect at the same time.
#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pace {
    Slow,
    #[default]
    Normal,
    Fast,
}

impl Default for LoadManagerConfig {
    fn default() -> Self {
        Self {
            mode: Mode::default(),
            pace: Pace::default(),
            pinned_topics: Vec::new(),
            failover_delay_seconds: REGISTRATION_TTL_SECONDS,
        }
    }
}

impl LoadManagerConfig {
    /// Checks what the types cannot. The error says what to write instead.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.failover_delay_seconds < REGISTRATION_TTL_SECONDS {
            return Err(format!(
                "failover_delay_seconds must be at least {REGISTRATION_TTL_SECONDS}: that is how long it takes to notice that a broker is gone"
            ));
        }
        match self.pinned_topics.iter().find(|p| !is_valid_pin(p)) {
            Some(pin) => Err(format!(
                "cannot pin '{pin}': use a topic like /default/payments, or a namespace like /default/*"
            )),
            None => Ok(()),
        }
    }

    /// One line for messages and the plan of `danube apply`.
    pub(crate) fn summary(&self) -> String {
        format!(
            "mode={} pace={} pinned_topics={:?} failover_delay_seconds={}",
            self.mode.name(),
            self.pace.name(),
            self.pinned_topics,
            self.failover_delay_seconds
        )
    }

    /// True when rebalancing must leave the topic where it is.
    pub(crate) fn is_pinned(&self, topic: &str) -> bool {
        self.pinned_topics
            .iter()
            .any(|pin| match pin.strip_suffix('*') {
                Some(namespace) => topic.len() > namespace.len() && topic.starts_with(namespace),
                None => pin == topic || partition_base(topic) == Some(pin),
            })
    }
}

/// `/namespace/topic` or `/namespace/*`.
fn is_valid_pin(pin: &str) -> bool {
    let Some((namespace, topic)) = pin.strip_prefix('/').and_then(|p| p.split_once('/')) else {
        return false;
    };
    let has_wildcard = pin.contains('*') && topic != "*";
    !namespace.is_empty() && !topic.is_empty() && !has_wildcard && !namespace.contains('*')
}

impl Mode {
    pub(crate) fn from_name(name: &str) -> Result<Self, String> {
        match name {
            "advise" => Ok(Self::Advise),
            "auto" => Ok(Self::Auto),
            _ => Err(format!("unknown mode '{name}': use advise or auto")),
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Advise => "advise",
            Self::Auto => "auto",
        }
    }
}

impl Pace {
    pub(crate) fn from_name(name: &str) -> Result<Self, String> {
        match name {
            "slow" => Ok(Self::Slow),
            "normal" => Ok(Self::Normal),
            "fast" => Ok(Self::Fast),
            _ => Err(format!("unknown pace '{name}': use slow, normal or fast")),
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Slow => "slow",
            Self::Normal => "normal",
            Self::Fast => "fast",
        }
    }

    /// Moves at the same time.
    pub(crate) fn parallel(self) -> usize {
        match self {
            Self::Slow => 1,
            Self::Normal => 4,
            Self::Fast => 16,
        }
    }

    /// Moves started per minute. `None` is no limit.
    fn per_minute(self) -> Option<usize> {
        match self {
            Self::Slow => Some(2),
            Self::Normal => Some(20),
            Self::Fast => None,
        }
    }

    /// Whether one more move may start now. `starts` are the previous ones, oldest first.
    pub(super) fn allows_another(self, starts: &mut VecDeque<Instant>) -> bool {
        while starts
            .front()
            .map_or(false, |at| at.elapsed() >= Duration::from_secs(60))
        {
            starts.pop_front();
        }
        self.per_minute().map_or(true, |limit| starts.len() < limit)
    }
}

#[cfg(test)]
#[path = "config_test.rs"]
mod tests;
