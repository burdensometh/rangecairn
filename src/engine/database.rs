use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::compaction::{self, MergeReport};
use crate::guard::{GuardSet, GuardedOutcome, RangeRead};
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
    pub max_guards: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            block_bytes: 32 * 1024,
            merge_keys: 2048,
            max_active_bytes: 64 * 1024 * 1024,
            max_merge_bytes: 256 * 1024 * 1024,
            max_guards: 1024,
        }
    }
}

impl Options {
    fn validate(&self) -> Result<()> {
        self.blocks().validate()?;
        if self.merge_keys == 0
            || self.max_active_bytes == 0
            || self.max_merge_bytes == 0
            || self.max_guards == 0
        {
            return Err(invalid("engine resource limits must be positive"));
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
    guards: GuardSet,
    write_error: Option<String>,
}

struct Retired {
    id: u64,
    table: Weak<Table>,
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
        let state = State {
            catalog: recovered.catalog,
            mem: Arc::new(recovered.mem),
            tables: recovered.tables,
            retired: Vec::new(),
            wal: recovered.wal,
            visible: recovered.report.replay.high,
            guards: GuardSet::new(options.max_guards),
            write_error: None,
        };
        Ok(Self {
            root,
            options,
            observer,
            state: Mutex::new(state),
            maintenance: Mutex::new(()),
            opened: recovered.report,
            _owner: recovered.owner,
        })
    }

    pub fn opened(&self) -> &OpenReport {
        &self.opened
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        let state = self.lock()?;
        Ok(Snapshot {
            cutoff: state.visible,
            epoch: state.catalog.epoch,
            mem: Arc::clone(&state.mem),
            tables: state.tables.clone(),
        })
    }

    pub fn commit(&self, operations: Vec<Mutation>) -> Result<Commit> {
        Wal::validate(&operations)?;
        let bytes: usize = operations.iter().map(Mutation::encoded_len).sum();
        let mut state = self.lock()?;
        state.require_writable()?;
        state.guards.can_record(operations.len())?;
        if bytes > self.options.max_active_bytes.saturating_sub(state.mem.bytes()) {
            return Err(Error::Busy("active memtable limit reached; flush before committing".into()));
        }
        self.commit_locked(&mut state, operations)
    }

    /// Captures a snapshot over `bounds` and registers a guard anchored at the
    /// current committed sequence. The guard authorizes one guarded commit and
    /// must be released explicitly when it is no longer needed.
    pub fn read_range(&self, bounds: &Bounds) -> Result<RangeRead> {
        bounds.validate()?;
        let mut state = self.lock()?;
        state.require_writable()?;
        let baseline = state.visible;
        let guard = state.guards.open(bounds.clone(), baseline)?;
        let snapshot = Snapshot {
            cutoff: baseline,
            epoch: state.catalog.epoch,
            mem: Arc::clone(&state.mem),
            tables: state.tables.clone(),
        };
        Ok(RangeRead { guard, baseline, snapshot })
    }

    /// Validates the guard against every commit recorded after its baseline and
    /// only then appends the batch. A conflict returns before any sequence is
    /// allocated or any WAL byte is written.
    pub fn commit_guarded(&self, guard: u64, operations: Vec<Mutation>) -> Result<GuardedOutcome> {
        Wal::validate(&operations)?;
        let bytes: usize = operations.iter().map(Mutation::encoded_len).sum();
        let mut state = self.lock()?;
        state.require_writable()?;
        if state.guards.conflicts(guard)? {
            return Ok(GuardedOutcome::Conflicted { guard });
        }
        // Capacity is refused before appending, so a busy guard window leaves
        // the WAL and the sequence space untouched.
        state.guards.can_record(operations.len())?;
        if bytes > self.options.max_active_bytes.saturating_sub(state.mem.bytes()) {
            return Err(Error::Busy("active memtable limit reached; flush before committing".into()));
        }
        let commit = self.commit_locked(&mut state, operations)?;
        Ok(GuardedOutcome::Committed {
            first: commit.first,
            last: commit.last,
        })
    }

    pub fn release_guard(&self, guard: u64) -> Result<()> {
        let mut state = self.lock()?;
        state.guards.release(guard)
    }

    fn commit_locked(&self, state: &mut State, operations: Vec<Mutation>) -> Result<Commit> {
        let stamp = state.wal.append(&operations, &self.observer);
        let stamp = match stamp {
            Ok(stamp) => stamp,
            Err(error) => {
                state.write_error = Some(error.to_string());
                return Err(error);
            }
        };
        Arc::make_mut(&mut state.mem).apply(stamp, operations.clone());
        state.visible = stamp.last;
        // Recording happens only after the synced frame and memtable apply, so
        // the conflict window exactly matches durable committed batches.
        state.guards.record(stamp, operations);
        Ok(Commit {
            first: stamp.first,
            last: stamp.last,
        })
    }

    pub fn flush(&self) -> Result<FlushReport> {
        let _maintenance = self.maintain()?;
        let mut state = self.lock()?;
        state.require_writable()?;
        let operations = state.mem.operations();
        if operations == 0 {
            return Ok(FlushReport {
                epoch: state.catalog.epoch,
                floor: state.catalog.floor,
                new_table: None,
                operations,
            });
        }

        let id = state.catalog.next_id;
        let next_id = id.checked_add(1).ok_or_else(|| invalid("table identity exhausted"))?;
        let frozen = state.mem.freeze();
        let table = Arc::new(table::build(&self.root, id, 0, &frozen, self.options.blocks())?);
        let floor = state.mem.high();
        let mut metadata = state.catalog.tables.clone();
        metadata.push(table.meta().clone());
        let prepared = (|| {
            let catalog = state.catalog.advance(next_id, floor, metadata)?;
            self.observer.notify(FaultPoint::FlushBuilt)?;
            Ok::<_, Error>(catalog)
        })();
        let catalog = match prepared {
            Ok(catalog) => catalog,
            Err(error) => {
                let _ = fs::remove_file(table::path(&self.root, id));
                return Err(error);
            }
        };
        self.install(&mut state, catalog)?;
        state.tables.push(table);
        state.mem = Arc::new(Memtable::default());

        Ok(FlushReport {
            epoch: state.catalog.epoch,
            floor: state.catalog.floor,
            new_table: Some(id),
            operations,
        })
    }

    pub fn compact(&self, level: u8, bounds: &Bounds) -> Result<Option<MergeReport>> {
        let _maintenance = self.maintain()?;
        let (plan, first_id) = {
            let state = self.lock()?;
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
            (plan, state.catalog.next_id)
        };

        let built = compaction::build(
            &self.root,
            first_id,
            plan,
            self.options.merge_keys,
            self.options.blocks(),
            &self.observer,
        )?;

        let mut state = match self.lock() {
            Ok(state) => state,
            Err(error) => {
                built.abort(&self.root);
                return Err(error);
            }
        };
        let ids = compaction::input_ids(&built.plan);
        let prepared = self.prepare_merge(&state, &built, first_id, &ids);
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
        first_id: u64,
        inputs: &BTreeSet<u64>,
    ) -> Result<Catalog> {
        state.require_writable()?;
        if built.plan.epoch != state.catalog.epoch
            || state.catalog.next_id != first_id
            || !inputs.iter().all(|id| state.tables.iter().any(|table| table.meta().id == *id))
        {
            return Err(Error::Stale("compaction inputs no longer match the manifest".into()));
        }
        let next_id = first_id
            .checked_add(built.tables.len() as u64)
            .ok_or_else(|| invalid("table identity exhausted"))?;
        let metadata = state
            .catalog
            .tables
            .iter()
            .filter(|meta| !inputs.contains(&meta.id))
            .cloned()
            .chain(built.tables.iter().map(|table| table.meta().clone()))
            .collect();
        state.catalog.advance(next_id, state.catalog.floor, metadata)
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
        recovery::audit(
            &self.root,
            &state.catalog,
            &state.mem,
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
