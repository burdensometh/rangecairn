use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};

use crate::compaction::{self, MergeReport};
use crate::mem::{Bounds, Key, Memtable, Mutation, Sequence};
use crate::recovery::{self, Catalog, OpenReport};
use crate::table::{self, BuildOptions, Table};
use crate::visibility::Snapshot;
use crate::wal::Wal;
use crate::{invalid, Error, Result};

use super::{FaultPoint, Observer};

#[derive(Clone, Debug)]
pub struct Options {
    pub block_bytes: usize,
    pub merge_keys: usize,
    pub max_active_bytes: usize,
    pub max_merge_bytes: u64,
    /// Maximum number of frozen flush generations allowed to be unpublished at once.
    /// `0` means unlimited. Reaching the cap rejects new writes with a retry hint.
    pub max_pending_generations: usize,
    /// Maximum total encoded bytes held by frozen generations awaiting publication.
    /// `0` means unlimited.
    pub max_pending_bytes: usize,
    /// Delay hint (milliseconds) attached to backpressure rejections so clients know when
    /// to retry. The engine keeps draining generations concurrently.
    pub retry_after_ms: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            block_bytes: 32 * 1024,
            merge_keys: 2048,
            max_active_bytes: 64 * 1024 * 1024,
            max_merge_bytes: 256 * 1024 * 1024,
            max_pending_generations: 0,
            max_pending_bytes: 0,
            retry_after_ms: 250,
        }
    }
}

impl Options {
    fn validate(&self) -> Result<()> {
        self.blocks().validate()?;
        if self.merge_keys == 0 || self.max_active_bytes == 0 || self.max_merge_bytes == 0 {
            return Err(invalid("engine resource limits must be positive"));
        }
        if self.retry_after_ms > 60_000 {
            return Err(invalid("retry-after hint must not exceed 60000 ms"));
        }
        Ok(())
    }

    fn blocks(&self) -> BuildOptions {
        BuildOptions { block_target: self.block_bytes }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    pub first: Sequence,
    pub last: Sequence,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushReport {
    pub epoch: u64,
    pub floor: Sequence,
    pub new_table: Option<u64>,
    pub operations: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateReport {
    pub epoch: u64,
    pub sequence: Sequence,
    pub floor: Sequence,
    pub active_operations: usize,
    pub active_bytes: usize,
    pub wal_bytes: u64,
    pub level_files: [usize; 3],
    pub retired_files: usize,
    pub pinned_files: usize,
    pub block_reads: u64,
    pub writable: bool,
    pub pending_generations: usize,
    pub pending_bytes: usize,
    pub flush_watermark: u64,
    pub retry_after_ms: u64,
}

/// Point-in-time backlog accounting for the pipelined flush path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BacklogReport {
    pub sequence: Sequence,
    pub floor: Sequence,
    pub active_operations: usize,
    pub active_bytes: usize,
    pub pending_generations: usize,
    pub pending_bytes: usize,
    pub flush_watermark: u64,
    pub next_table_id: u64,
    pub max_active_bytes: usize,
    pub max_pending_generations: usize,
    pub max_pending_bytes: usize,
    pub retry_after_ms: u64,
    pub writable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableInfo {
    pub id: u64,
    pub level: u8,
    pub first_key: Key,
    pub last_key: Key,
    pub includes_last: bool,
    pub first_sequence: Sequence,
    pub last_sequence: Sequence,
    pub points: u64,
    pub intervals: u64,
    pub bytes: u64,
    pub checksum: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verification {
    pub epoch: u64,
    pub files: usize,
    pub points: u64,
    pub intervals: u64,
    pub bytes: u64,
}

pub struct Database {
    root: PathBuf,
    options: Options,
    observer: Observer,
    state: Mutex<State>,
    maintenance: Mutex<()>,
    /// Held only while an SST file is being materialized so a concurrent directory sweep
    /// cannot unlink a `.building` output mid-write.
    build_io: Mutex<()>,
    /// Signalled when flush generations resolve or the ordered publication watermark moves.
    flush_cv: Condvar,
    opened: OpenReport,
    _owner: File,
}

struct State {
    catalog: Catalog,
    mem: Arc<Memtable>,
    tables: Vec<Arc<Table>>,
    retired: Vec<Retired>,
    wal: Wal,
    visible: Sequence,
    write_error: Option<String>,
    /// Frozen generations keyed by monotonic flush order. Every generation is published in
    /// key order so the manifest durable floor never skips an earlier generation.
    jobs: BTreeMap<u64, FlushJob>,
    next_order: u64,
    /// Highest flush order whose table has been published into the manifest.
    published_order: u64,
    /// Monotonic table identity allocator shared by flush and compaction.
    next_table_id: u64,
}

struct Retired {
    id: u64,
    table: Weak<Table>,
}

struct FlushJob {
    id: u64,
    cutoff: Sequence,
    operations: usize,
    bytes: usize,
    mem: Arc<Memtable>,
    status: JobStatus,
    table: Option<Arc<Table>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JobStatus {
    Building,
    Built,
    Failed,
}

struct OwnGeneration {
    order: u64,
    id: u64,
    mem: Arc<Memtable>,
}

impl Database {
    pub fn open(root: impl AsRef<Path>, options: Options) -> Result<Self> {
        Self::with_observer(root, options, Observer::default())
    }

    pub fn with_observer(
        root: impl AsRef<Path>,
        options: Options,
        observer: Observer,
    ) -> Result<Self> {
        options.validate()?;
        let root = absolute(root.as_ref())?;
        let recovered = recovery::open(&root)?;
        let next_table_id = recovered.catalog.next_id;
        let state = State {
            catalog: recovered.catalog,
            mem: Arc::new(recovered.mem),
            tables: recovered.tables,
            retired: Vec::new(),
            wal: recovered.wal,
            visible: recovered.report.replay.high,
            write_error: None,
            jobs: BTreeMap::new(),
            next_order: 0,
            published_order: 0,
            next_table_id,
        };
        Ok(Self {
            root,
            options,
            observer,
            state: Mutex::new(state),
            maintenance: Mutex::new(()),
            build_io: Mutex::new(()),
            flush_cv: Condvar::new(),
            opened: recovered.report,
            _owner: recovered.owner,
        })
    }

    pub fn opened(&self) -> &OpenReport {
        &self.opened
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        let state = self.lock()?;
        // Oldest frozen generation first; the active writable table is the newest layer.
        let mut mems = Vec::with_capacity(state.jobs.len() + 1);
        for job in state.jobs.values() {
            mems.push(Arc::clone(&job.mem));
        }
        mems.push(Arc::clone(&state.mem));
        Ok(Snapshot {
            cutoff: state.visible,
            epoch: state.catalog.epoch,
            mems,
            tables: state.tables.clone(),
        })
    }

    pub fn commit(&self, operations: Vec<Mutation>) -> Result<Commit> {
        Wal::validate(&operations)?;
        let bytes: usize = operations.iter().map(Mutation::encoded_len).sum();
        let mut state = self.lock()?;
        state.require_writable()?;
        self.admit_write(&state, bytes)?;
        let stamp = state.wal.append(&operations, &self.observer);
        let stamp = match stamp {
            Ok(stamp) => stamp,
            Err(error) => {
                state.write_error = Some(error.to_string());
                return Err(error);
            }
        };
        Arc::make_mut(&mut state.mem).apply(stamp, operations);
        state.visible = stamp.last;
        Ok(Commit {
            first: stamp.first,
            last: stamp.last,
        })
    }

    /// Freeze the current active generation and flush it through the pipeline. The call is
    /// a barrier for its own generation (the returned report is produced only after the
    /// table is published), but the slow SST build and manifest publication happen without
    /// holding the state lock, so concurrent commits keep flowing into a fresh active
    /// generation. Generations from concurrent callers publish in freeze order; a failed
    /// head generation is retried by the next flush call instead of skipping its sequences.
    pub fn flush(&self) -> Result<FlushReport> {
        self.drain_failed_heads()?;
        let Some(own) = self.freeze_active()? else {
            return Ok(self.empty_flush_report()?);
        };
        self.build_generation(&own)?;
        self.publish_order(own.order)
    }

    pub fn compact(&self, level: u8, bounds: &Bounds) -> Result<Option<MergeReport>> {
        let _maintenance = self.maintain()?;
        let (plan, first_id) = {
            let mut state = self.lock()?;
            state.require_writable()?;
            let plan = compaction::select(
                state.catalog.epoch,
                level,
                bounds,
                &state.tables,
                self.options.max_merge_bytes,
            )?;
            let Some(plan) = plan else {
                return Ok(None);
            };
            // Reserve the whole possible output id range up front so concurrent flush
            // generations (which allocate from the same counter) can never collide. The
            // partition count is bounded by the distinct source keys plus one.
            let reserve = plan
                .inputs
                .iter()
                .map(|table| {
                    table
                        .meta()
                        .point_count
                        .saturating_add(table.meta().range_count)
                        .saturating_add(1)
                })
                .fold(0u64, u64::saturating_add);
            let first_id = state.next_table_id;
            state.next_table_id = state
                .next_table_id
                .checked_add(reserve)
                .ok_or_else(|| invalid("table identity exhausted"))?;
            (plan, first_id)
        };

        let built = {
            let _build_guard = self.build_io.lock().map_err(|_| Error::Closed("build lock poisoned".into()))?;
            compaction::build(
                &self.root,
                first_id,
                plan,
                self.options.merge_keys,
                self.options.blocks(),
                &self.observer,
            )?
        };

        let mut state = match self.lock() {
            Ok(state) => state,
            Err(error) => {
                built.abort(&self.root);
                return Err(error);
            }
        };
        let ids = compaction::input_ids(&built.plan);
        let prepared = self.prepare_merge(&state, &built, &ids);
        let catalog = match prepared {
            Ok(catalog) => catalog,
            Err(error) => {
                built.abort(&self.root);
                return Err(error);
            }
        };

        self.install(&mut state, catalog)?;
        let report = built.report(state.catalog.epoch);
        state.replace(&ids, built.tables);
        Ok(Some(report))
    }

    fn prepare_merge(
        &self,
        state: &State,
        built: &compaction::Built,
        inputs: &BTreeSet<u64>,
    ) -> Result<Catalog> {
        state.require_writable()?;
        if built.plan.epoch != state.catalog.epoch
            || !inputs
                .iter()
                .all(|id| state.tables.iter().any(|table| table.meta().id == *id))
        {
            return Err(Error::Stale("compaction inputs no longer match the manifest".into()));
        }
        let metadata = state
            .catalog
            .tables
            .iter()
            .filter(|meta| !inputs.contains(&meta.id))
            .cloned()
            .chain(built.tables.iter().map(|table| table.meta().clone()))
            .collect();
        state
            .catalog
            .advance(state.next_table_id, state.catalog.floor, metadata)
    }

    fn install(&self, state: &mut State, catalog: Catalog) -> Result<()> {
        match recovery::install(&self.root, &catalog, &self.observer) {
            Ok(()) => {
                state.catalog = catalog;
                Ok(())
            }
            Err(error) => {
                state.write_error = Some(error.to_string());
                Err(error)
            }
        }
    }

    pub fn collect(&self) -> Result<usize> {
        let _maintenance = self.maintain()?;
        // Exclude concurrent SST materialization before sweeping the directory.
        let _build_guard = self.build_io.lock().map_err(|_| Error::Closed("build lock poisoned".into()))?;
        let mut state = self.lock()?;
        state.require_writable()?;
        let reachable = state
            .tables
            .iter()
            .map(|table| table.meta().id)
            .chain(
                state
                    .retired
                    .iter()
                    .filter(|retired| retired.table.strong_count() > 0)
                    .map(|retired| retired.id),
            )
            // Frozen generations whose tables are built or still building own physical files
            // that must survive the sweep until their manifest publication.
            .chain(state.jobs.values().map(|job| job.id))
            .collect::<Vec<_>>();
        let removed = recovery::collect(&self.root, reachable)?;
        state.retired.retain(|retired| retired.table.strong_count() > 0);
        Ok(removed)
    }

    pub fn status(&self) -> Result<StateReport> {
        let state = self.lock()?;
        let mut level_files = [0; 3];
        for table in &state.tables {
            level_files[usize::from(table.meta().level)] += 1;
        }
        let pinned_files = state.retired.iter().filter(|retired| retired.table.strong_count() > 0).count();
        let block_reads = state
            .tables
            .iter()
            .map(|table| table.block_reads())
            .chain(state.retired.iter().filter_map(|retired| retired.table.upgrade()).map(|table| table.block_reads()))
            .sum();
        let pending_bytes = state.jobs.values().map(|job| job.bytes).sum();
        Ok(StateReport {
            epoch: state.catalog.epoch,
            sequence: state.visible,
            floor: state.catalog.floor,
            active_operations: state.mem.operations(),
            active_bytes: state.mem.bytes(),
            wal_bytes: state.wal.bytes(),
            level_files,
            retired_files: state.retired.len(),
            pinned_files,
            block_reads,
            writable: state.write_error.is_none(),
            pending_generations: state.jobs.len(),
            pending_bytes,
            flush_watermark: state.published_order,
            retry_after_ms: self.options.retry_after_ms,
        })
    }

    pub fn backlog(&self) -> Result<BacklogReport> {
        let state = self.lock()?;
        let pending_bytes = state.jobs.values().map(|job| job.bytes).sum();
        Ok(BacklogReport {
            sequence: state.visible,
            floor: state.catalog.floor,
            active_operations: state.mem.operations(),
            active_bytes: state.mem.bytes(),
            pending_generations: state.jobs.len(),
            pending_bytes,
            flush_watermark: state.published_order,
            next_table_id: state.next_table_id,
            max_active_bytes: self.options.max_active_bytes,
            max_pending_generations: self.options.max_pending_generations,
            max_pending_bytes: self.options.max_pending_bytes,
            retry_after_ms: self.options.retry_after_ms,
            writable: state.write_error.is_none(),
        })
    }

    pub fn tables(&self) -> Result<Vec<TableInfo>> {
        let state = self.lock()?;
        let mut records = Vec::with_capacity(state.tables.len());
        for table in &state.tables {
            let meta = table.meta();
            records.push(TableInfo {
                id: meta.id,
                level: meta.level,
                first_key: meta.span.first.clone(),
                last_key: meta.span.last.clone(),
                includes_last: meta.span.includes_last,
                first_sequence: meta.first_seq,
                last_sequence: meta.last_seq,
                points: meta.point_count,
                intervals: meta.range_count,
                bytes: meta.bytes,
                checksum: meta.fingerprint,
            });
        }
        records.sort_unstable_by_key(|record| (record.level, record.id));
        Ok(records)
    }

    pub fn audit(&self) -> Result<super::AuditReport> {
        let _maintenance = self.maintain()?;
        let state = self.lock()?;
        state.require_writable()?;
        // The committed WAL tail above the durable floor is the union of every frozen
        // generation still in the pipeline and the current active generation.
        let mut layers: Vec<&Arc<Memtable>> = state.jobs.values().map(|job| &job.mem).collect();
        layers.push(&state.mem);
        let active = Memtable::merged(&layers);
        recovery::audit(
            &self.root,
            &state.catalog,
            &active,
            &state.tables,
            &state.retired.iter().map(|entry| entry.id).collect(),
            state.visible,
        )
    }

    pub fn timeline(&self, after: Sequence, limit: usize) -> Result<super::WalTimeline> {
        let state = self.lock()?;
        state.require_writable()?;
        Wal::timeline(&self.root, after, limit, state.catalog.floor, state.visible)
    }

    pub fn inventory(&self) -> Result<Vec<super::InventoryFile>> {
        let state = self.lock()?;
        let retired = state.retired.iter().map(|entry| entry.id).collect();
        recovery::inventory(&self.root, &state.catalog, &retired)
    }

    pub fn plan(&self, level: u8, bounds: &Bounds) -> Result<super::MergePreview> {
        let state = self.lock()?;
        let plan = compaction::select(
            state.catalog.epoch,
            level,
            bounds,
            &state.tables,
            self.options.max_merge_bytes,
        )?;
        Ok(super::MergePreview::new(
            state.catalog.epoch,
            level,
            bounds,
            state.tables.iter().map(|table| table.meta().id),
            plan.as_ref(),
            self.options.max_merge_bytes,
        ))
    }

    pub fn verify(&self) -> Result<Verification> {
        let snapshot = self.snapshot()?;
        let mut report = Verification {
            epoch: snapshot.epoch(),
            files: 0,
            points: 0,
            intervals: 0,
            bytes: 0,
        };
        for table in snapshot.tables {
            table.verify()?;
            let meta = table.meta();
            report.files += 1;
            report.points += meta.point_count;
            report.intervals += meta.range_count;
            report.bytes += meta.bytes;
        }
        Ok(report)
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::Closed("database state lock poisoned".into()))
    }

    fn maintain(&self) -> Result<MutexGuard<'_, ()>> {
        self.maintenance
            .lock()
            .map_err(|_| Error::Closed("maintenance lock poisoned".into()))
    }

    // -----------------------------------------------------------------------
    // Flush pipeline
    // -----------------------------------------------------------------------

    /// Admission control for a new write. The active memtable keeps its historical byte
    /// budget; the pipeline caps bound the generations piled up behind slow flushers.
    /// Every rejection carries a machine-parseable retry hint.
    fn admit_write(&self, state: &State, incoming: usize) -> Result<()> {
        let active_bytes = state.mem.bytes();
        if incoming > self.options.max_active_bytes.saturating_sub(active_bytes) {
            return Err(self.backpressure(
                format!(
                    "active write backlog limit reached (active_bytes={active_bytes}, incoming_bytes={incoming}, limit={})",
                    self.options.max_active_bytes
                ),
                state,
            ));
        }
        if self.options.max_pending_generations != 0
            && state.jobs.len() >= self.options.max_pending_generations
        {
            return Err(self.backpressure(
                format!(
                    "flush generation backlog limit reached (pending_generations={}, limit={})",
                    state.jobs.len(),
                    self.options.max_pending_generations
                ),
                state,
            ));
        }
        let pending_bytes: usize = state.jobs.values().map(|job| job.bytes).sum();
        if self.options.max_pending_bytes != 0 && pending_bytes >= self.options.max_pending_bytes {
            return Err(self.backpressure(
                format!(
                    "flush byte backlog limit reached (pending_bytes={pending_bytes}, limit={})",
                    self.options.max_pending_bytes
                ),
                state,
            ));
        }
        Ok(())
    }

    fn check_flush_caps(&self, state: &State) -> Result<()> {
        if self.options.max_pending_generations != 0
            && state.jobs.len() >= self.options.max_pending_generations
        {
            return Err(self.backpressure(
                format!(
                    "flush generation backlog limit reached (pending_generations={}, limit={})",
                    state.jobs.len(),
                    self.options.max_pending_generations
                ),
                state,
            ));
        }
        let pending_bytes: usize = state.jobs.values().map(|job| job.bytes).sum();
        if self.options.max_pending_bytes != 0 && pending_bytes >= self.options.max_pending_bytes {
            return Err(self.backpressure(
                format!(
                    "flush byte backlog limit reached (pending_bytes={pending_bytes}, limit={})",
                    self.options.max_pending_bytes
                ),
                state,
            ));
        }
        Ok(())
    }

    fn backpressure(&self, reason: String, state: &State) -> Error {
        let ms = self.options.retry_after_ms;
        let pending_generations = state.jobs.len();
        let pending_bytes: usize = state.jobs.values().map(|job| job.bytes).sum();
        Error::Busy(format!(
            "{reason}; flush pipeline is draining concurrently: pending_generations={pending_generations} \
             pending_bytes={pending_bytes}; retry-after={ms}ms retry_after_ms={ms}; retry the batch after the hinted delay"
        ))
    }

    fn empty_flush_report(&self) -> Result<FlushReport> {
        let state = self.lock()?;
        Ok(FlushReport {
            epoch: state.catalog.epoch,
            floor: state.catalog.floor,
            new_table: None,
            operations: 0,
        })
    }

    /// Freeze the current active memtable into a new pipeline generation and swap in a
    /// fresh active table. This critical section is short: no disk I/O happens here.
    fn freeze_active(&self) -> Result<Option<OwnGeneration>> {
        let mut state = self.lock()?;
        state.require_writable()?;
        if state.mem.operations() == 0 {
            return Ok(None);
        }
        self.check_flush_caps(&state)?;
        let order = state
            .next_order
            .checked_add(1)
            .ok_or_else(|| invalid("flush generation exhausted"))?;
        let id = state.next_table_id;
        state.next_table_id = state
            .next_table_id
            .checked_add(1)
            .ok_or_else(|| invalid("table identity exhausted"))?;
        state.next_order = order;
        let cutoff = state.mem.high();
        let operations = state.mem.operations();
        let bytes = state.mem.bytes();
        let mem = std::mem::replace(&mut state.mem, Arc::new(Memtable::default()));
        state.jobs.insert(
            order,
            FlushJob {
                id,
                cutoff,
                operations,
                bytes,
                mem: Arc::clone(&mem),
                status: JobStatus::Building,
                table: None,
            },
        );
        Ok(Some(OwnGeneration { order, id, mem }))
    }

    /// Materialize one generation's SST outside the state lock and fire the flush fault
    /// point. On failure the generation is retained in the pipeline as `Failed` (with its
    /// immutable memtable) so a later flush can rebuild it and no acknowledged sequence is
    /// ever dropped.
    fn build_generation(&self, own: &OwnGeneration) -> Result<()> {
        self.build_job(own.order, own.id, Arc::clone(&own.mem))
    }

    fn build_job(&self, order: u64, id: u64, mem: Arc<Memtable>) -> Result<()> {
        let frozen = mem.freeze();
        let table = {
            let _build_guard = self
                .build_io
                .lock()
                .map_err(|_| Error::Closed("build lock poisoned".into()))?;
            table::build(&self.root, id, 0, &frozen, self.options.blocks())
        };
        let table = match table {
            Ok(table) => Arc::new(table),
            Err(error) => {
                self.mark_job_failed(order);
                return Err(error);
            }
        };
        if let Err(error) = self.observer.notify(FaultPoint::FlushBuilt) {
            let _ = fs::remove_file(table::path(&self.root, id));
            self.mark_job_failed(order);
            return Err(error);
        }
        let mut state = self.lock()?;
        if let Some(job) = state.jobs.get_mut(&order) {
            job.status = JobStatus::Built;
            job.table = Some(table);
        }
        self.flush_cv.notify_all();
        Ok(())
    }

    fn mark_job_failed(&self, order: u64) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(job) = state.jobs.get_mut(&order) {
                job.status = JobStatus::Failed;
            }
            self.flush_cv.notify_all();
        }
    }

    /// Retry the earliest failed generations before freezing new work. Failed heads block
    /// ordered publication, so draining them here keeps the pipeline self-healing without
    /// requiring a reopen for transient build faults.
    fn drain_failed_heads(&self) -> Result<()> {
        loop {
            let claim = {
                let mut state = self.lock()?;
                let Some(&head) = state.jobs.keys().next() else {
                    return Ok(());
                };
                let Some(job) = state.jobs.get_mut(&head) else {
                    return Ok(());
                };
                if job.status != JobStatus::Failed {
                    return Ok(());
                }
                job.status = JobStatus::Building;
                Some((head, job.id, Arc::clone(&job.mem)))
            };
            let Some((order, id, mem)) = claim else {
                return Ok(());
            };
            self.build_job(order, id, mem)?;
            self.publish_order(order)?;
        }
    }

    /// Publish generations in freeze order. Completion order may vary because builds run
    /// on caller threads; this barrier makes the manifest floor advance only over a
    /// contiguous published prefix. A failed predecessor is claimed and rebuilt by the
    /// calling thread instead of deadlocking later generations.
    fn publish_order(&self, order: u64) -> Result<FlushReport> {
        loop {
            let mut state = self.lock()?;
            if state.published_order >= order {
                return Ok(FlushReport {
                    epoch: state.catalog.epoch,
                    floor: state.catalog.floor,
                    new_table: None,
                    operations: 0,
                });
            }
            if state.published_order == order - 1 {
                return self.publish_locked(state, order);
            }

            let failed_head = state
                .jobs
                .iter()
                .find(|(job_order, job)| **job_order < order && job.status == JobStatus::Failed)
                .map(|(job_order, _)| *job_order);
            if let Some(head) = failed_head {
                let claim = if let Some(job) = state.jobs.get_mut(&head) {
                    if job.status == JobStatus::Failed {
                        job.status = JobStatus::Building;
                        Some((head, job.id, Arc::clone(&job.mem)))
                    } else {
                        None
                    }
                } else {
                    None
                };
                drop(state);
                if let Some((head, id, mem)) = claim {
                    self.build_job(head, id, mem)?;
                    self.publish_order(head)?;
                }
                continue;
            }

            let _waited = self
                .flush_cv
                .wait(state)
                .map_err(|_| Error::Closed("flush pipeline condition lock poisoned".into()))?;
        }
    }

    fn publish_locked(
        &self,
        mut state: MutexGuard<'_, State>,
        order: u64,
    ) -> Result<FlushReport> {
        let (id, cutoff, operations, table) = {
            let job = state
                .jobs
                .get(&order)
                .ok_or_else(|| invalid("flush generation disappeared before publication"))?;
            let table = job
                .table
                .clone()
                .ok_or_else(|| Error::Corrupt("flush generation table was not built".into()))?;
            (job.id, job.cutoff, job.operations, table)
        };
        let mut metadata = state.catalog.tables.clone();
        metadata.push(table.meta().clone());
        let next_id = state.next_table_id;
        let catalog = state.catalog.advance(next_id, cutoff, metadata)?;
        self.install(&mut state, catalog)?;
        state.tables.push(table);
        state.jobs.remove(&order);
        state.published_order = order;
        self.flush_cv.notify_all();
        Ok(FlushReport {
            epoch: state.catalog.epoch,
            floor: state.catalog.floor,
            new_table: Some(id),
            operations,
        })
    }
}

impl State {
    fn require_writable(&self) -> Result<()> {
        if let Some(cause) = &self.write_error {
            return Err(Error::Closed(format!("reopen after uncertain durable write: {cause}")));
        }
        Ok(())
    }

    fn replace(&mut self, inputs: &BTreeSet<u64>, tables: Vec<Arc<Table>>) {
        let previous = std::mem::take(&mut self.tables);
        for table in previous {
            let id = table.meta().id;
            if inputs.contains(&id) {
                self.retired.push(Retired { id, table: Arc::downgrade(&table) });
            } else {
                self.tables.push(table);
            }
        }
        self.tables.extend(tables);
    }
}

fn absolute(path: &Path) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(invalid("database directory is required"));
    }
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}
