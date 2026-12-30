//! Runs a plan: several moves at the same time, at the configured pace. It follows changes
//! of the settings while it runs.
//!
//! One run at a time, on the leader, kept in memory. Every move that has started has a
//! marker in Raft, so the reconciler finishes it when the leader changes. The rest of the
//! plan is dropped then.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use metrics::{counter, histogram};
use tokio::time::{sleep, Instant};
use tracing::{info, warn};

use super::config::{LoadManagerConfig, Mode};
use super::moves::StartedMove;
use super::planner::PlannedMove;
use super::LoadManager;
use crate::broker_metrics::{
    REBALANCING_CYCLE_DURATION_SECONDS, REBALANCING_FAILURES_TOTAL, REBALANCING_MOVES_TOTAL,
};

const CHECK_INTERVAL: Duration = Duration::from_millis(100);
/// A move that takes longer counts as failed. The reconciler still finishes it.
const MOVE_TIME_LIMIT: Duration = Duration::from_secs(60);
/// A run stops after this many moves in a row that failed or could not start.
const MAX_PROBLEMS_IN_A_ROW: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Trigger {
    Manual,
    Auto,
}

impl Trigger {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Auto => "auto",
        }
    }
}

/// The current run, or the last one.
#[derive(Debug, Clone)]
pub(crate) struct RunStatus {
    pub(crate) trigger: Trigger,
    pub(crate) planned: usize,
    pub(crate) in_progress: usize,
    pub(crate) moved: usize,
    /// Moves that failed, or no longer made sense when their turn came.
    pub(crate) skipped: usize,
    /// Unix time in seconds.
    pub(crate) started_at: u64,
    pub(crate) finished_at: Option<u64>,
    /// How the run is going, or how it ended.
    pub(crate) message: String,
}

impl RunStatus {
    pub(crate) fn is_running(&self) -> bool {
        self.finished_at.is_none()
    }
}

/// The current run or the last one, shared by every clone of the load manager. Each run has
/// a state of its own, so a run that ends can never change the one that follows.
#[derive(Debug, Default)]
pub(super) struct LatestRun(Mutex<Option<Arc<RunState>>>);

#[derive(Debug)]
struct RunState {
    status: Mutex<RunStatus>,
    cancelled: AtomicBool,
}

impl RunState {
    fn status(&self) -> RunStatus {
        self.status.lock().expect("run status lock").clone()
    }
}

/// Permission to run a plan. Only one exists at a time.
#[derive(Debug)]
pub(crate) struct Run {
    state: Arc<RunState>,
    trigger: Trigger,
    moves: VecDeque<PlannedMove>,
    /// Also move reliable topics whose stored messages stay behind.
    pub(crate) force: bool,
}

impl Run {
    fn update(&self, change: impl FnOnce(&mut RunStatus)) {
        change(&mut self.state.status.lock().expect("run status lock"));
    }

    fn finish(&self, message: &str) {
        self.update(|status| {
            if status.is_running() {
                status.message = message.to_string();
                status.in_progress = 0;
                status.finished_at = Some(unix_seconds());
            }
        });
    }

    fn is_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::Acquire)
    }
}

/// A run that ends in any way, also in a panic, lets the next one start.
impl Drop for Run {
    fn drop(&mut self) {
        self.finish("stopped unexpectedly");
    }
}

impl LoadManager {
    /// Reserve the executor for these moves. `None` while another run is in progress.
    pub(crate) fn start_run(&self, trigger: Trigger, moves: Vec<PlannedMove>) -> Option<Run> {
        let mut latest = self.run.0.lock().expect("latest run lock");
        if latest.as_ref().is_some_and(|r| r.status().is_running()) {
            return None;
        }
        let status = RunStatus {
            trigger,
            planned: moves.len(),
            in_progress: 0,
            moved: 0,
            skipped: 0,
            started_at: unix_seconds(),
            finished_at: None,
            message: "running".to_string(),
        };
        let state = Arc::new(RunState {
            status: Mutex::new(status),
            cancelled: AtomicBool::new(false),
        });
        *latest = Some(Arc::clone(&state));
        Some(Run {
            state,
            trigger,
            moves: moves.into(),
            force: false,
        })
    }

    /// The current run or the last one. `None` when this broker has not run any.
    pub(crate) fn run_status(&self) -> Option<RunStatus> {
        self.latest_run().map(|run| run.status())
    }

    fn latest_run(&self) -> Option<Arc<RunState>> {
        self.run.0.lock().expect("latest run lock").clone()
    }

    /// Ask the current run to stop. Moves that have started still finish. `false` when
    /// nothing is running.
    pub(crate) fn cancel_run(&self) -> bool {
        let Some(run) = self.latest_run() else {
            return false;
        };
        let mut status = run.status.lock().expect("run status lock");
        if !status.is_running() {
            return false;
        }
        status.message = "cancelling, waiting for the moves in progress".to_string();
        run.cancelled.store(true, Ordering::Release);
        true
    }

    /// Execute the run to its end and return the final status.
    pub(crate) async fn execute(&self, mut run: Run, is_leader: impl Fn() -> bool) -> RunStatus {
        let started = Instant::now();
        let message = self.run_moves(&mut run, is_leader).await;
        run.finish(message);
        histogram!(REBALANCING_CYCLE_DURATION_SECONDS.name).record(started.elapsed().as_secs_f64());
        let status = run.state.status();
        info!(
            trigger = status.trigger.name(),
            planned = status.planned,
            moved = status.moved,
            skipped = status.skipped,
            "rebalance {message}"
        );
        status
    }

    /// Returns how the run ended. The settings are read again for each step, so a change of
    /// the mode, the pace or the pins also applies to a run in progress.
    async fn run_moves(&self, run: &mut Run, is_leader: impl Fn() -> bool) -> &'static str {
        let mut moving: Vec<(PlannedMove, Instant)> = Vec::new();
        let mut starts: VecDeque<Instant> = VecDeque::new();
        let mut problems = 0;
        loop {
            if !is_leader() {
                return "stopped: another broker became the leader";
            }
            self.collect_finished(run, &mut moving, &mut problems).await;
            let config = self.current_config();
            let stop = if run.is_cancelled() {
                Some("cancelled")
            } else if run.trigger == Trigger::Auto && config.mode != Mode::Auto {
                Some("stopped: the mode is not auto any more")
            } else if problems >= MAX_PROBLEMS_IN_A_ROW {
                Some("stopped: too many moves failed in a row, see the broker log")
            } else if run.moves.is_empty() {
                Some("finished")
            } else {
                None
            };
            match stop {
                Some(message) if moving.is_empty() => return message,
                Some(_) => {}
                None => {
                    while problems < MAX_PROBLEMS_IN_A_ROW
                        && moving.len() < config.pace.parallel()
                        && config.pace.allows_another(&mut starts)
                    {
                        let Some(mv) = run.moves.pop_front() else {
                            break;
                        };
                        let stays = self.reason_to_stay(run, &config, &mv.topic).await;
                        if let Some(reason) = stays {
                            info!(topic = %mv.topic, reason, "move skipped");
                            run.update(|status| status.skipped += 1);
                            continue;
                        }
                        if self.start_next(run, &mv, &mut problems).await {
                            starts.push_back(Instant::now());
                            moving.push((mv, Instant::now()));
                        }
                    }
                }
            }
            run.update(|status| status.in_progress = moving.len());
            sleep(CHECK_INTERVAL).await;
        }
    }

    /// The topic may have changed since the plan was made, for example when it was deleted
    /// and created again.
    async fn reason_to_stay(
        &self,
        run: &Run,
        config: &LoadManagerConfig,
        topic: &str,
    ) -> Option<&'static str> {
        if config.is_pinned(topic) {
            Some("the topic is pinned now")
        } else if !run.force && self.is_node_bound(topic).await {
            Some("the topic is reliable now, its stored messages would stay behind")
        } else {
            None
        }
    }

    async fn start_next(&self, run: &Run, mv: &PlannedMove, problems: &mut u32) -> bool {
        match self.start_move(mv).await {
            Ok(StartedMove::Started) => return true,
            Ok(StartedMove::Outdated(reason)) => info!(topic = %mv.topic, reason, "move skipped"),
            Err(e) => {
                counter!(REBALANCING_FAILURES_TOTAL.name).increment(1);
                warn!(topic = %mv.topic, error = %e, "move failed");
            }
        }
        *problems += 1;
        run.update(|status| status.skipped += 1);
        false
    }

    /// Take the finished and the failed moves out of `moving`.
    async fn collect_finished(
        &self,
        run: &Run,
        moving: &mut Vec<(PlannedMove, Instant)>,
        problems: &mut u32,
    ) {
        for (mv, started) in std::mem::take(moving) {
            if matches!(self.has_finished_moving(&mv.topic).await, Ok(true)) {
                *problems = 0;
                self.remember_move(&mv.topic);
                run.update(|status| {
                    status.moved += 1;
                    let trigger = status.trigger.name();
                    counter!(REBALANCING_MOVES_TOTAL.name, "reason" => trigger).increment(1);
                });
            } else if started.elapsed() > MOVE_TIME_LIMIT {
                *problems += 1;
                counter!(REBALANCING_FAILURES_TOTAL.name).increment(1);
                warn!(topic = %mv.topic, "move takes too long, the reconciler will finish it");
                run.update(|status| status.skipped += 1);
            } else {
                moving.push((mv, started));
            }
        }
    }

    pub(super) fn remember_move(&self, topic: &str) {
        let mut moved = self.moved_at.lock().expect("moved topics lock");
        moved.insert(topic.to_string(), Instant::now());
    }

    /// Topics that moved less than `time` ago. Forgets the older ones.
    pub(super) fn moved_within(&self, time: Duration) -> HashMap<String, Instant> {
        let mut moved = self.moved_at.lock().expect("moved topics lock");
        moved.retain(|_, at| at.elapsed() < time);
        moved.clone()
    }
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

#[cfg(test)]
#[path = "executor_test.rs"]
mod tests;
