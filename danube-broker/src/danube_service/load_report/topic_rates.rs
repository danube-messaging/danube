//! Traffic per second of each topic, from counters that only grow.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::{TopicLoad, Traffic};
use crate::topic_traffic::TrafficTotals;

/// A change in traffic counts for about two thirds after this long.
const SMOOTHING_TIME: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(super) struct TopicRates {
    updated: Instant,
    topics: HashMap<String, (TrafficTotals, Traffic)>,
}

impl TopicRates {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            updated: now,
            topics: HashMap::new(),
        }
    }

    /// The smoothed traffic of `topics`. Topics that are no longer listed are forgotten.
    pub(super) fn update(
        &mut self,
        topics: Vec<(String, TrafficTotals)>,
        now: Instant,
    ) -> Vec<TopicLoad> {
        let elapsed = now.duration_since(self.updated).as_secs_f64().max(0.001);
        let weight = 1.0 - (-elapsed / SMOOTHING_TIME.as_secs_f64()).exp();
        let mut previous = std::mem::take(&mut self.topics);
        self.updated = now;

        let mut loads = Vec::with_capacity(topics.len());
        for (topic_name, totals) in topics {
            let traffic = match previous.remove(&topic_name) {
                Some((before, smoothed)) => {
                    let latest = per_second(before, totals, elapsed);
                    blend(smoothed, latest, weight)
                }
                // Loaded since the last update, so its counters started at zero.
                None => per_second(TrafficTotals::default(), totals, elapsed),
            };
            self.topics.insert(topic_name.clone(), (totals, traffic));
            loads.push(TopicLoad {
                topic_name,
                traffic,
            });
        }
        loads
    }
}

fn per_second(before: TrafficTotals, now: TrafficTotals, elapsed: f64) -> Traffic {
    // The topic left and came back: its counters started at zero again.
    let reset = now.messages < before.messages;
    let before = if reset {
        TrafficTotals::default()
    } else {
        before
    };
    let rate = |before: u64, now: u64| now.saturating_sub(before) as f64 / elapsed;
    Traffic {
        bytes_in: rate(before.bytes_in, now.bytes_in),
        bytes_out: rate(before.bytes_out, now.bytes_out),
        messages: rate(before.messages, now.messages),
    }
}

fn blend(old: Traffic, new: Traffic, weight: f64) -> Traffic {
    let mix = |old: f64, new: f64| old + (new - old) * weight;
    Traffic {
        bytes_in: mix(old.bytes_in, new.bytes_in),
        bytes_out: mix(old.bytes_out, new.bytes_out),
        messages: mix(old.messages, new.messages),
    }
}

#[cfg(test)]
#[path = "topic_rates_test.rs"]
mod tests;
