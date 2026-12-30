use std::collections::VecDeque;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

/// Assignment strategy for new topics
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum AssignmentStrategy {
    /// Fair distribution - simple topic count only (simplest, most predictable)
    /// Best for: Development, testing, predictable placement
    Fair,

    /// Balanced multi-factor scoring (RECOMMENDED, default)
    /// Formula: (weighted_topic_load × 0.3) + (CPU × 0.35) + (Memory × 0.35)
    /// Best for: General purpose, mixed workloads, production clusters
    Balanced,

    /// Adaptive weighted load - smart bottleneck detection
    /// Automatically prioritizes the resource under most pressure
    /// Best for: Variable workloads, auto-optimization, advanced users
    WeightedLoad,
}

impl Default for AssignmentStrategy {
    fn default() -> Self {
        Self::Balanced
    }
}

/// Rebalancing aggressiveness level
/// Controls how aggressively to optimize cluster balance
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum RebalancingAggressiveness {
    /// Fewer moves, only when severely imbalanced (CV > 40%), more stable
    Conservative,
    /// Moderate optimization (CV > 30%), good for most production clusters
    Balanced,
    /// Optimize harder (CV > 20%), more moves, responds faster to changes
    Aggressive,
}

impl Default for RebalancingAggressiveness {
    fn default() -> Self {
        Self::Balanced
    }
}

impl RebalancingAggressiveness {
    /// Get default check interval based on aggressiveness (seconds)
    pub fn default_check_interval(&self) -> u64 {
        match self {
            Self::Conservative => 600, // 10 minutes
            Self::Balanced => 240,     // 4 minutes
            Self::Aggressive => 120,   // 2 minutes
        }
    }

    /// Get default max moves per hour based on aggressiveness
    pub fn default_max_moves_per_hour(&self) -> usize {
        match self {
            Self::Conservative => 5,
            Self::Balanced => 10,
            Self::Aggressive => 20,
        }
    }

    /// Get default cooldown seconds based on aggressiveness
    pub fn default_cooldown_seconds(&self) -> u64 {
        match self {
            Self::Conservative => 120, // 2 minutes
            Self::Balanced => 60,      // 1 minute
            Self::Aggressive => 30,    // 30 seconds
        }
    }
}

fn default_min_topic_age_before_move_secs() -> u64 {
    60
}

fn default_topic_move_cooldown_secs() -> u64 {
    120
}

/// Rebalancing configuration
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct RebalancingConfig {
    /// Enable/disable automated rebalancing
    pub enabled: bool,
    /// Aggressiveness level (conservative, balanced, aggressive)
    pub aggressiveness: RebalancingAggressiveness,
    /// How often to check cluster balance (seconds)
    pub check_interval_seconds: u64,
    /// Max topic moves per hour (rate limiting)
    pub max_moves_per_hour: usize,
    /// Wait time between individual topic moves (seconds)
    pub cooldown_seconds: u64,
    /// Minimum brokers needed to enable rebalancing
    pub min_brokers_for_rebalance: usize,
    /// Don't move topics younger than this (seconds)
    pub min_topic_age_seconds: u64,
    /// Minimum topic age before automated rebalancing considers moving it (seconds)
    #[serde(default = "default_min_topic_age_before_move_secs")]
    pub min_topic_age_before_move_secs: u64,
    /// Minimum cooldown before the same topic can be moved again (seconds)
    #[serde(default = "default_topic_move_cooldown_secs")]
    pub topic_move_cooldown_secs: u64,
    /// Topics matching these patterns will never be rebalanced
    pub blacklist_topics: Vec<String>,
}

impl Default for RebalancingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            aggressiveness: RebalancingAggressiveness::Balanced,
            check_interval_seconds: 300,
            max_moves_per_hour: 10,
            cooldown_seconds: 60,
            min_brokers_for_rebalance: 2,
            min_topic_age_seconds: 300,
            min_topic_age_before_move_secs: default_min_topic_age_before_move_secs(),
            topic_move_cooldown_secs: default_topic_move_cooldown_secs(),
            blacklist_topics: vec![],
        }
    }
}

/// Load Manager configuration (Phase 3)
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct LoadManagerConfig {
    /// Topic assignment strategy for new topics
    #[serde(default)]
    pub assignment_strategy: AssignmentStrategy,

    /// How often brokers publish load reports to the metadata store (seconds)
    /// Default: 30 seconds
    /// - Lower values (5-10s): Faster response, more etcd traffic, better for testing
    /// - Higher values (30-60s): Less overhead, suitable for stable production clusters
    #[serde(default = "default_load_report_interval")]
    pub load_report_interval_seconds: u64,

    /// Automated rebalancing configuration
    #[serde(default)]
    pub rebalancing: RebalancingConfig,

    /// Total time (seconds) a broker may stay unresponsive before its topics move to
    /// other brokers. Default 32, the broker registration TTL. Larger values give a
    /// restarting broker (for example a rescheduled pod with its volume) time to come
    /// back and keep its topics; values at or below 32 fail over at the TTL.
    #[serde(default = "default_failover_delay")]
    pub failover_delay_seconds: u64,
}

/// Broker registration TTL in cluster mode (seconds).
pub(crate) const REGISTRATION_TTL_SECONDS: u64 = 32;

pub(crate) fn default_failover_delay() -> u64 {
    REGISTRATION_TTL_SECONDS
}

impl AssignmentStrategy {
    pub fn from_str_name(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "fair" => Ok(Self::Fair),
            "balanced" => Ok(Self::Balanced),
            "weighted_load" | "weighted-load" | "weighted" => Ok(Self::WeightedLoad),
            other => Err(format!(
                "invalid assignment_strategy '{}'; expected 'fair', 'balanced', or 'weighted_load'",
                other
            )),
        }
    }
}

impl RebalancingAggressiveness {
    pub fn from_str_name(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "conservative" => Ok(Self::Conservative),
            "balanced" => Ok(Self::Balanced),
            "aggressive" => Ok(Self::Aggressive),
            other => Err(format!(
                "invalid rebalancing profile '{}'; expected 'conservative', 'balanced', or 'aggressive'",
                other
            )),
        }
    }
}

impl RebalancingConfig {
    /// Apply an aggressiveness profile preset (check interval, max moves/hour, cooldown).
    pub fn apply_profile(&mut self, profile: RebalancingAggressiveness) {
        self.check_interval_seconds = profile.default_check_interval();
        self.max_moves_per_hour = profile.default_max_moves_per_hour();
        self.cooldown_seconds = profile.default_cooldown_seconds();
        self.aggressiveness = profile;
    }

    pub(crate) fn pace(&self) -> Pace {
        match self.aggressiveness {
            RebalancingAggressiveness::Conservative => Pace::SLOW,
            RebalancingAggressiveness::Balanced => Pace::NORMAL,
            RebalancingAggressiveness::Aggressive => Pace::FAST,
        }
    }

    /// True when rebalancing must leave the topic where it is. Patterns are an exact
    /// topic (`/default/payments`) or a whole namespace (`/system/*`).
    pub(crate) fn is_pinned(&self, topic: &str) -> bool {
        self.blacklist_topics
            .iter()
            .any(|pattern| match pattern.strip_suffix('*') {
                Some(namespace) if namespace.ends_with('/') => {
                    topic.starts_with(namespace) && topic.len() > namespace.len()
                }
                _ => pattern == topic,
            })
    }
}

/// How fast a rebalance runs, which is how many clients reconnect at the same time.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Pace {
    /// Moves at the same time.
    pub(crate) parallel: usize,
    /// Moves started per minute. `None` is no limit.
    pub(crate) per_minute: Option<usize>,
}

impl Pace {
    pub(crate) const SLOW: Self = Self {
        parallel: 1,
        per_minute: Some(2),
    };
    pub(crate) const NORMAL: Self = Self {
        parallel: 4,
        per_minute: Some(20),
    };
    pub(crate) const FAST: Self = Self {
        parallel: 16,
        per_minute: None,
    };

    /// Whether one more move may start now. `starts` are the previous ones, oldest first.
    pub(super) fn allows_another(&self, starts: &mut VecDeque<Instant>) -> bool {
        while starts
            .front()
            .map_or(false, |at| at.elapsed() >= Duration::from_secs(60))
        {
            starts.pop_front();
        }
        self.per_minute.map_or(true, |limit| starts.len() < limit)
    }
}

fn default_load_report_interval() -> u64 {
    30
}

impl Default for LoadManagerConfig {
    fn default() -> Self {
        Self {
            assignment_strategy: AssignmentStrategy::default(),
            load_report_interval_seconds: default_load_report_interval(),
            rebalancing: RebalancingConfig::default(),
            failover_delay_seconds: default_failover_delay(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_assignment_strategy() {
        let strategy = AssignmentStrategy::default();
        assert_eq!(strategy, AssignmentStrategy::Balanced);
    }

    #[test]
    fn test_default_rebalancing_aggressiveness() {
        let agg = RebalancingAggressiveness::default();
        assert_eq!(agg, RebalancingAggressiveness::Balanced);
    }

    #[test]
    fn test_aggressiveness_defaults() {
        let conservative = RebalancingAggressiveness::Conservative;
        assert_eq!(conservative.default_check_interval(), 600);
        assert_eq!(conservative.default_max_moves_per_hour(), 5);
        assert_eq!(conservative.default_cooldown_seconds(), 120);

        let balanced = RebalancingAggressiveness::Balanced;
        assert_eq!(balanced.default_check_interval(), 240);
        assert_eq!(balanced.default_max_moves_per_hour(), 10);
        assert_eq!(balanced.default_cooldown_seconds(), 60);

        let aggressive = RebalancingAggressiveness::Aggressive;
        assert_eq!(aggressive.default_check_interval(), 120);
        assert_eq!(aggressive.default_max_moves_per_hour(), 20);
        assert_eq!(aggressive.default_cooldown_seconds(), 30);
    }

    #[test]
    fn test_rebalancing_config_defaults() {
        let config = RebalancingConfig::default();
        assert!(!config.enabled); // Should start disabled
        assert_eq!(config.aggressiveness, RebalancingAggressiveness::Balanced);
        assert_eq!(config.check_interval_seconds, 300);
        assert_eq!(config.max_moves_per_hour, 10);
        assert_eq!(config.cooldown_seconds, 60);
        assert_eq!(config.min_brokers_for_rebalance, 2);
        assert_eq!(config.min_topic_age_seconds, 300);
        assert_eq!(config.blacklist_topics, Vec::<String>::new());
    }

    #[test]
    fn test_load_manager_config_defaults() {
        let config = LoadManagerConfig::default();
        assert_eq!(config.assignment_strategy, AssignmentStrategy::Balanced);
        assert!(!config.rebalancing.enabled);
    }

    #[test]
    fn test_rebalancing_apply_profile() {
        let mut cfg = RebalancingConfig::default();
        cfg.apply_profile(RebalancingAggressiveness::Aggressive);
        assert_eq!(cfg.aggressiveness, RebalancingAggressiveness::Aggressive);
        assert_eq!(cfg.check_interval_seconds, 120);
        assert_eq!(cfg.max_moves_per_hour, 20);
        assert_eq!(cfg.cooldown_seconds, 30);

        cfg.apply_profile(RebalancingAggressiveness::Conservative);
        assert_eq!(cfg.aggressiveness, RebalancingAggressiveness::Conservative);
        assert_eq!(cfg.check_interval_seconds, 600);
        assert_eq!(cfg.max_moves_per_hour, 5);
        assert_eq!(cfg.cooldown_seconds, 120);
    }

    #[test]
    fn pinned_patterns() {
        let config = RebalancingConfig {
            blacklist_topics: vec!["/system/*".into(), "/admin/critical".into()],
            ..Default::default()
        };
        for topic in ["/system/metrics", "/system/logs/a", "/admin/critical"] {
            assert!(config.is_pinned(topic), "{topic}");
        }
        for topic in ["/systemx/t", "/system/", "/admin/critical-2", "/default/t"] {
            assert!(!config.is_pinned(topic), "{topic}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pace_limits_the_moves_per_minute() {
        let mut starts: VecDeque<Instant> = (0..20).map(|_| Instant::now()).collect();
        assert!(!Pace::NORMAL.allows_another(&mut starts));
        assert!(Pace::FAST.allows_another(&mut starts));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(Pace::NORMAL.allows_another(&mut starts));
    }
}
