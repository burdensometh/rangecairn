use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::mem::Bounds;
use crate::{invalid, Error, Result};

use super::{Database, StateReport};

const DEFAULT_RECHECK: Duration = Duration::from_millis(250);
const ACTIONS_PER_WAKE: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaintenancePolicy {
    pub flush_bytes: usize,
    pub level_zero_files: usize,
    pub level_one_files: usize,
    pub collect_unpinned: bool,
}

impl MaintenancePolicy {
    pub fn validate(&self) -> Result<()> {
        if self.flush_bytes == 0 {
            return Err(invalid("maintenance flush threshold must be positive"));
        }
        if self.level_zero_files < 2 || self.level_one_files < 2 {
            return Err(invalid("maintenance file thresholds must be at least two"));
        }
        Ok(())
    }
}

impl Default for MaintenancePolicy {
    fn default() -> Self {
        Self {
            flush_bytes: 8 * 1024 * 1024,
            level_zero_files: 8,
            level_one_files: 16,
            collect_unpinned: true,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaintenanceStatus {
    pub requested: u64,
    pub observed: u64,
    pub last_epoch: u64,
    pub last_sequence: u64,
    pub flushes: u64,
    pub merges: [u64; 2],
    pub removed: u64,
    pub pending: bool,
    pub running: bool,
    pub paused: bool,
    pub stopped: bool,
    pub failures: u64,
    pub last_error: Option<String>,
}

pub(super) struct Background {
    inner: Arc<Shared>,
    worker: Option<JoinHandle<()>>,
}

struct Shared {
    gate: Mutex<Progress>,
    wake: Condvar,
}

struct Progress {
    report: MaintenanceStatus,
    stop: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Work {
    Flush,
    Merge(u8),
    Collect,
}

struct Completed {
    epoch: u64,
    sequence: u64,
    work: Option<Work>,
    removed: usize,
}

impl Background {
    pub(super) fn start(database: Arc<Database>, policy: MaintenancePolicy) -> Result<Self> {
        policy.validate()?;
        let inner = Arc::new(Shared::new());
        let shared = Arc::clone(&inner);
        let worker = thread::Builder::new()
            .name("rangecairn-maintenance".to_owned())
            .spawn(move || worker_loop(database, policy, shared))?;
        Ok(Self { inner, worker: Some(worker) })
    }

    pub(super) fn notify(&self) -> Result<u64> {
        let mut progress = self.inner.lock()?;
        if progress.stop {
            return Err(Error::Closed("maintenance is shutting down".into()));
        }
        progress.report.requested = progress.report.requested.saturating_add(1);
        progress.report.pending = true;
        self.inner.wake.notify_one();
        Ok(progress.report.requested)
    }

    pub(super) fn state(&self) -> Result<MaintenanceStatus> {
        Ok(self.inner.lock()?.report.clone())
    }

    pub(super) fn pause(&self, paused: bool) -> Result<MaintenanceStatus> {
        let mut progress = self.inner.lock()?;
        progress.report.paused = paused;
        if !paused {
            progress.report.pending = true;
        }
        self.inner.wake.notify_one();
        Ok(progress.report.clone())
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        if let Ok(mut progress) = self.inner.lock() {
            progress.stop = true;
            self.inner.wake.notify_all();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Shared {
    fn new() -> Self {
        Self {
            gate: Mutex::new(Progress {
                report: MaintenanceStatus {
                    requested: 1,
                    observed: 0,
                    last_epoch: 0,
                    last_sequence: 0,
                    flushes: 0,
                    merges: [0; 2],
                    removed: 0,
                    pending: true,
                    running: false,
                    paused: false,
                    stopped: false,
                    failures: 0,
                    last_error: None,
                },
                stop: false,
            }),
            wake: Condvar::new(),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, Progress>> {
        self.gate.lock().map_err(|_| Error::Closed("maintenance status lock poisoned".into()))
    }

    fn wait(&self) -> Result<Option<u64>> {
        let mut progress = self.lock()?;
        loop {
            if progress.stop {
                progress.report.stopped = true;
                return Ok(None);
            }
            if !progress.report.paused && progress.report.pending {
                progress.report.pending = false;
                progress.report.running = true;
                return Ok(Some(progress.report.requested));
            }
            let (new_progress, elapsed) = self.wake.wait_timeout(progress, DEFAULT_RECHECK)
                .map_err(|_| Error::Closed("maintenance status lock poisoned".into()))?;
            progress = new_progress;
            if elapsed.timed_out() && !progress.report.paused && !progress.stop {
                progress.report.pending = true;
            }
        }
    }

    fn complete(&self, generation: u64, report: Pass) -> Result<()> {
        let mut progress = self.lock()?;
        progress.report.observed = generation;
        progress.report.running = false;
        if let Some(error) = report.error {
            progress.report.failures = progress.report.failures.saturating_add(1);
            progress.report.last_error = Some(error.to_string());
        } else {
            progress.report.last_error = None;
        }
        for item in report.completed {
            progress.report.last_epoch = item.epoch;
            progress.report.last_sequence = item.sequence;
            match item.work {
                Some(Work::Flush) => {
                    progress.report.flushes = progress.report.flushes.saturating_add(1);
                }
                Some(Work::Merge(level)) => {
                    let count = &mut progress.report.merges[usize::from(level)];
                    *count = count.saturating_add(1);
                }
                Some(Work::Collect) => {
                    progress.report.removed = progress.report.removed.saturating_add(item.removed as u64);
                }
                None => {}
            }
        }
        Ok(())
    }

    fn interrupted(&self) -> Result<bool> {
        let progress = self.lock()?;
        Ok(progress.stop || progress.report.paused)
    }
}

struct Pass {
    completed: Vec<Completed>,
    error: Option<Error>,
}

fn worker_loop(database: Arc<Database>, policy: MaintenancePolicy, shared: Arc<Shared>) {
    loop {
        let generation = match shared.wait() {
            Ok(Some(generation)) => generation,
            Ok(None) | Err(_) => break,
        };
        let report = run_pass(&database, &policy, &shared);
        if shared.complete(generation, report).is_err() {
            break;
        }
    }
}

fn run_pass(database: &Database, policy: &MaintenancePolicy, shared: &Shared) -> Pass {
    let mut report = Pass { completed: Vec::new(), error: None };
    for _ in 0..ACTIONS_PER_WAKE {
        match shared.interrupted().and_then(|stop| {
            if stop {
                Ok(None)
            } else {
                step(database, policy).map(Some)
            }
        }) {
            Ok(None) => break,
            Ok(Some(completed)) => {
                let idle = completed.work.is_none();
                report.completed.push(completed);
                if idle {
                    break;
                }
            }
            Err(error) => {
                report.error = Some(error);
                break;
            }
        }
    }
    report
}

fn step(database: &Database, policy: &MaintenancePolicy) -> Result<Completed> {
    let current = database.status()?;
    let work = select(&current, policy);
    let mut removed = 0;
    let mut changed = false;
    match work {
        Some(Work::Flush) => {
            changed = database.flush()?.new_table.is_some();
        }
        Some(Work::Merge(level)) => {
            changed = database.compact(level, &Bounds::default())?.is_some();
        }
        Some(Work::Collect) => {
            removed = database.collect()?;
            changed = removed > 0;
        }
        None => {}
    }
    let after = if changed { database.status()? } else { current };
    Ok(Completed {
        epoch: after.epoch,
        sequence: after.sequence,
        work: work.filter(|_| changed),
        removed,
    })
}

fn select(current: &StateReport, policy: &MaintenancePolicy) -> Option<Work> {
    if !current.writable {
        return None;
    }
    if current.active_bytes >= policy.flush_bytes {
        return Some(Work::Flush);
    }
    if current.level_files[1] >= policy.level_one_files {
        return Some(Work::Merge(1));
    }
    if current.level_files[0] >= policy.level_zero_files {
        return Some(Work::Merge(0));
    }
    if policy.collect_unpinned && current.retired_files > current.pinned_files {
        return Some(Work::Collect);
    }
    None
}
