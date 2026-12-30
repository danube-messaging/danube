//! Which topics to move where. `plan` is a pure function: the dry run, manual and
//! automatic rebalancing all use it, so what is shown is what runs.
//!
//! It simulates one move after the other:
//!
//! 1. A broker over its CPU or memory limit gives topics away until it is below.
//! 2. Then the most expensive broker gives to the cheapest one, until costs are close.
//!
//! Each move takes the topic that fits the gap best, not the lightest one, so few moves
//! are needed. A topic moves at most once per plan.

use std::collections::HashMap;

use super::balance::{coefficient_of_variation, margin};
use super::view::{ClusterView, IDLE_TOPIC_COST};
use crate::resources::partition_base;

/// Costs are close when they differ by less than this part of the average.
const CLOSE: f64 = 0.05;
/// In a small idle cluster, two topics more are close.
const MIN_GAP: f64 = 2.5 * IDLE_TOPIC_COST;
/// The topics that can move must close at least this part of a gap. Otherwise moving them
/// disconnects clients for nothing, for example the idle topics next to one hot topic.
const WORTH_IT: f64 = 0.2;
/// No move takes a broker above this part of its CPU or memory limit.
pub(super) const TARGET_PRESSURE: f64 = 0.9;
/// A broker over its limit keeps at least this part of the average cost: when that does
/// not help, its topics are not the reason.
const KEEP_WHEN_OVERLOADED: f64 = 0.5;
/// How many topics of similar cost are compared to spread partitions.
const SIMILAR_TOPICS: usize = 100;

#[derive(Debug, Clone, Default)]
pub(crate) struct Plan {
    /// Best moves first, so a shortened plan is still useful.
    pub(crate) moves: Vec<PlannedMove>,
    pub(crate) hotspots: Vec<Hotspot>,
    /// Standard deviation of the cost divided by the mean, after the moves. Counts every
    /// active broker, like `Balance`, also the ones that do not report.
    pub(crate) variation_after: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PlannedMove {
    pub(crate) topic: String,
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) cost: f64,
}

/// A topic that is too expensive for any broker to balance.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Hotspot {
    pub(crate) topic: String,
    pub(crate) broker: u64,
    /// Its part of the cost of the broker, 0 to 1.
    pub(crate) share: f64,
}

impl std::fmt::Display for Hotspot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} is {:.0}% of the load on broker {}. Moving it does not help, add partitions",
            self.topic,
            self.share * 100.0,
            self.broker
        )
    }
}

/// Only topics for which `movable` is true move. Brokers that are not active or did not
/// report lately neither give nor get topics.
pub(crate) fn plan(view: &ClusterView, max_moves: usize, movable: impl Fn(&str) -> bool) -> Plan {
    let mut sim = Simulation::new(view, movable);
    let mut moves = Vec::new();
    let mut variation_after = sim.variation();
    // Always plan to the end: what no plan can solve does not depend on `max_moves`.
    while let Some(mv) = sim.next_move() {
        moves.push(mv);
        if moves.len() <= max_moves {
            variation_after = sim.variation();
        }
    }
    let hotspots = sim.hotspots(view, &moves);
    moves.truncate(max_moves);
    Plan {
        moves,
        hotspots,
        variation_after,
    }
}

struct Simulation<'a> {
    brokers: Vec<SimBroker<'a>>,
    mean: f64,
    /// Costs of the active brokers that do not report. The plan leaves them alone.
    silent: Vec<f64>,
}

struct SimBroker<'a> {
    id: u64,
    cost: f64,
    pressure: f64,
    /// Movable topics that did not move yet, cheapest first.
    topics: Vec<SimTopic<'a>>,
    /// Partitions here, per partitioned topic.
    partitions: HashMap<&'a str, i64>,
}

#[derive(Debug, Clone, Copy)]
struct SimTopic<'a> {
    name: &'a str,
    cost: f64,
}

impl<'a> Simulation<'a> {
    fn new(view: &'a ClusterView, movable: impl Fn(&str) -> bool) -> Self {
        let brokers: Vec<SimBroker> = view
            .brokers
            .iter()
            .filter(|(_, b)| b.state.accepts_topics() && b.reporting)
            .map(|(id, b)| {
                let mut partitions = HashMap::new();
                for base in b.topics.iter().filter_map(|t| partition_base(&t.name)) {
                    *partitions.entry(base).or_default() += 1;
                }
                let mut topics: Vec<SimTopic> = b
                    .topics
                    .iter()
                    .filter(|t| movable(&t.name))
                    .map(|t| SimTopic {
                        name: &t.name,
                        cost: t.cost,
                    })
                    .collect();
                topics.sort_by(|a, b| a.cost.total_cmp(&b.cost));
                SimBroker {
                    id: *id,
                    cost: b.cost(),
                    pressure: b.pressure(),
                    topics,
                    partitions,
                }
            })
            .collect();
        let mean = brokers.iter().map(|b| b.cost).sum::<f64>() / brokers.len().max(1) as f64;
        let silent = view.brokers.values();
        let silent = silent.filter(|b| b.state.accepts_topics() && !b.reporting);
        Self {
            brokers,
            mean,
            silent: silent.map(|b| b.cost()).collect(),
        }
    }

    /// The next move, already applied to the simulation.
    fn next_move(&mut self) -> Option<PlannedMove> {
        let (from, to, topic) = self.relieve().or_else(|| self.even_out())?;
        let topic = self.brokers[from].topics.remove(topic);
        let pressure = self.brokers[from].pressure_of(topic.cost);

        let source = &mut self.brokers[from];
        source.cost -= topic.cost;
        source.pressure -= pressure;
        let target = &mut self.brokers[to];
        target.cost += topic.cost;
        target.pressure += pressure;
        if let Some(base) = partition_base(topic.name) {
            *self.brokers[from].partitions.entry(base).or_default() -= 1;
            *self.brokers[to].partitions.entry(base).or_default() += 1;
        }
        Some(PlannedMove {
            topic: topic.name.to_string(),
            from: self.brokers[from].id,
            to: self.brokers[to].id,
            cost: topic.cost,
        })
    }

    /// Step 1: a topic of a broker over its limit, to the broker with the most room.
    /// Returns the source, the target and the position of the topic in the source.
    fn relieve(&self) -> Option<(usize, usize, usize)> {
        let mut sources = self.sorted(|b| -b.pressure);
        sources.retain(|i| self.brokers[*i].pressure > 1.0);
        let targets = self.sorted(|b| b.pressure);
        sources.into_iter().find_map(|from| {
            let source = &self.brokers[from];
            let spare = source.cost - self.mean * KEEP_WHEN_OVERLOADED;
            // What has to leave to get just below the limit.
            let excess = source.cost * (1.0 - 1.0 / source.pressure);
            targets.iter().filter(|to| **to != from).find_map(|to| {
                let target = &self.brokers[*to];
                let topic = source.closest(excess, |cost| {
                    cost <= spare && target.has_room_for(source.pressure_of(cost))
                })?;
                Some((from, *to, topic))
            })
        })
    }

    /// Step 2: the topic that best closes the gap between an expensive and a cheap broker.
    fn even_out(&self) -> Option<(usize, usize, usize)> {
        let by_cost = self.sorted(|b| b.cost);
        by_cost.iter().rev().find_map(|from| {
            let source = &self.brokers[*from];
            by_cost.iter().find_map(|to| {
                let target = &self.brokers[*to];
                let gap = source.cost - target.cost;
                if gap <= (self.mean * CLOSE).max(MIN_GAP) || !source.can_close(gap) {
                    return None;
                }
                // Moving half of the gap makes both brokers equal.
                let topic = source.closest(gap / 2.0, |cost| {
                    cost < gap && target.has_room_for(source.pressure_of(cost))
                })?;
                Some((
                    *from,
                    *to,
                    self.spread_partitions(source, target, gap, topic),
                ))
            })
        })
    }

    /// Among the topics that close the gap about as well as `best`, prefer a partition with
    /// more siblings on the source than on the target.
    fn spread_partitions(
        &self,
        source: &SimBroker,
        target: &SimBroker,
        gap: f64,
        best: usize,
    ) -> usize {
        let gain = |i: usize| source.topics[i].cost.min(gap - source.topics[i].cost);
        let crowding = |i: usize| {
            partition_base(source.topics[i].name).map_or(0, |base| {
                let on = |b: &SimBroker| b.partitions.get(base).copied().unwrap_or(0);
                // Moving one partition changes the difference by two.
                on(target) - on(source) + 1
            })
        };
        let first = best.saturating_sub(SIMILAR_TOPICS / 2);
        let last = (best + SIMILAR_TOPICS / 2).min(source.topics.len());
        (first..last)
            .filter(|i| gain(*i) >= gain(best) * 0.9)
            .filter(|i| {
                let pressure = source.pressure_of(source.topics[*i].cost);
                target.has_room_for(pressure)
            })
            .min_by_key(|i| (crowding(*i), i.abs_diff(best)))
            .unwrap_or(best)
    }

    fn sorted(&self, key: impl Fn(&SimBroker) -> f64) -> Vec<usize> {
        let mut order: Vec<usize> = (0..self.brokers.len()).collect();
        order.sort_by(|a, b| key(&self.brokers[*a]).total_cmp(&key(&self.brokers[*b])));
        order
    }

    /// Topics that cost more than an average broker, on a broker that stays well above the
    /// average. Pinned topics count too: the admin has to know.
    fn hotspots(&self, view: &ClusterView, moves: &[PlannedMove]) -> Vec<Hotspot> {
        let limit = self.mean + margin(self.mean);
        let mut hotspots = Vec::new();
        for broker in self.brokers.iter().filter(|b| b.cost > limit) {
            let stayed = view.brokers[&broker.id]
                .topics
                .iter()
                .filter(|t| t.cost > self.mean && !moves.iter().any(|mv| mv.topic == t.name))
                .map(|t| (&t.name, t.cost));
            let arrived = moves
                .iter()
                .filter(|mv| mv.to == broker.id && mv.cost > self.mean)
                .map(|mv| (&mv.topic, mv.cost));
            hotspots.extend(stayed.chain(arrived).map(|(topic, cost)| Hotspot {
                topic: topic.clone(),
                broker: broker.id,
                share: cost / broker.cost,
            }));
        }
        hotspots
    }

    fn variation(&self) -> f64 {
        let reporting = self.brokers.iter().map(|b| b.cost);
        let costs: Vec<f64> = reporting.chain(self.silent.iter().copied()).collect();
        coefficient_of_variation(&costs)
    }
}

impl SimBroker<'_> {
    /// The pressure that a topic of this cost causes here. Assumes brokers of equal size
    /// when it moves to another one.
    fn pressure_of(&self, cost: f64) -> f64 {
        if self.cost > 0.0 {
            self.pressure * cost / self.cost
        } else {
            0.0
        }
    }

    fn has_room_for(&self, pressure: f64) -> bool {
        self.pressure + pressure <= TARGET_PRESSURE
    }

    /// The position of the topic with the cost closest to `wanted`, among the allowed ones.
    fn closest(&self, wanted: f64, allowed: impl Fn(f64) -> bool) -> Option<usize> {
        let above = self.topics.partition_point(|t| t.cost < wanted);
        let up = (above..self.topics.len()).find(|i| allowed(self.topics[*i].cost));
        let down = (0..above).rev().find(|i| allowed(self.topics[*i].cost));
        let distance = |i: &usize| (self.topics[*i].cost - wanted).abs();
        up.into_iter()
            .chain(down)
            .min_by(|a, b| distance(a).total_cmp(&distance(b)))
    }

    /// True when the movable topics can close a good part of the gap: one of them alone,
    /// or many small ones together.
    fn can_close(&self, gap: f64) -> bool {
        let needed = gap * WORTH_IT;
        let half = self.topics.partition_point(|t| t.cost <= gap / 2.0);
        if self
            .topics
            .get(half)
            .map_or(false, |t| gap - t.cost >= needed)
        {
            return true;
        }
        let mut sum = 0.0;
        self.topics[..half].iter().rev().any(|t| {
            sum += t.cost;
            sum >= needed
        })
    }
}

#[cfg(test)]
#[path = "planner_test.rs"]
mod tests;
