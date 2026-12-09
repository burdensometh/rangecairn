use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::compaction::{self, MergeReport};
use crate::mem::{Bounds, Key, Memtable, Mutation, Sequence};
use crate::recovery::{self, Catalog, OpenReport};
use crate::table::{self, BuildOptions, Table};
use crate::visibility::Snapshot;
use crate::wal::Wal;
use crate::{invalid, Error, Result};

use super::{FaultPoint, Observer};

/// How many times a compaction re-plans after losing its inputs to a
/// concurrent publication before reporting the conflict as stale.
const COMPACT_ATTEMPTS: usize = 8;

#[derive(Clone, Debug)]
pub struct Options {
    pub block_bytes: usize,
    pub merge_keys: usize,
    pub max_active_bytes: usize,
    pub max_merge_bytes: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            block_bytes: 32 * 1024,
            merge_keys: 2048,
            max_active_bytes: 64 * 1024 * 1024,
            max_merge_bytes: 256 * 1024 * 1024,
        }
    }
}

impl Options {
    fn validate(&self) -> Result<()> {
        self.blocks().validate()?;
        if self.merge_keys == 0 || self.max_active_bytes == 0 || self.max_merge_bytes == 0 {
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
    opened: OpenReport,
    _owner: File,
}

struct State {
    catalog: Catalog,
    /// High-water mark for table identities. Compactions reserve a contiguous
    /// range here before building outside the state lock, so two concurrent
    /// jobs can never select the same output names even when their key ranges
    /// are disjoint only at publication time.
    next_id: u64,
    /// Identities that belong to an in-flight build. Their files must survive
    /// collection even though they are not yet referenced by the manifest.
    building: BTreeSet<u64>,
    mem: Arc<Memtable>,
    tables: Vec<Arc<Table>>,
    retired: Vec<Retired>,
    wal: Wal,
    visible: Sequence,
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
        let next_id = recovered.catalog.next_id;
        let state = State {
            catalog: recovered.catalog,
            next_id,
            building: BTreeSet::new(),
            mem: Arc::new(recovered.mem),
            tables: recovered.tables,
            retired: Vec::new(),
            wal: recovered.wal,
            visible: recovered.report.replay.high,
            write_error: None,
        };
        Ok(Self {
            root,
            options,
            observer,
            state: Mutex::new(state),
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
        if bytes > self.options.max_active_bytes.saturating_sub(state.mem.bytes()) {
            return Err(Error::Busy("active memtable limit reached; flush before committing".into()));
        }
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

    pub fn flush(&self) -> Result<FlushReport> {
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

        // Flush holds the state lock across the build: the active memtable must
        // not accept commits that would be dropped when it is replaced, and the
        // README documents that foreground flush serializes writes. A merge
        // build runs the other side of this lock, so a long compaction never
        // stalls this flush.
        let id = state.next_id;
        let next_id = id.checked_add(1).ok_or_else(|| invalid("table identity exhausted"))?;
        let frozen = state.mem.freeze();
        let table = match table::build(&self.root, id, 0, &frozen, self.options.blocks()) {
            Ok(table) => Arc::new(table),
            Err(error) => return Err(error),
        };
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
        state.next_id = next_id;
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
        // Disjoint key ranges compact in parallel: each job plans, reads and
        // builds outside the state lock and only takes it to reserve output
        // identities and to publish. A job that planned against tables another
        // publication has already consumed is retried against the fresh
        // manifest, so two jobs whose scopes share a crossing file both reach a
        // result without either overwriting the other's output files.
        for attempt in 0..COMPACT_ATTEMPTS {
            let plan = {
                let state = self.lock()?;
                state.require_writable()?;
                compaction::select(
                    state.catalog.epoch,
                    level,
                    bounds,
                    &state.tables,
                    self.options.max_merge_bytes,
                )?
            };
            let Some(plan) = plan else {
                return Ok(None);
            };
            let captured = compaction::capture(plan, self.options.merge_keys, &self.observer)?;
            let count = captured.output_count();
            let inputs = compaction::input_ids(captured.plan());
            let first_id = {
                let mut state = self.lock()?;
                state.require_writable()?;
                let first_id = state.next_id;
                let next_id = first_id
                    .checked_add(count as u64)
                    .ok_or_else(|| invalid("table identity exhausted"))?;
                state.next_id = next_id;
                for slot in 0..count as u64 {
                    state.building.insert(first_id + slot);
                }
                first_id
            };

            let built = match compaction::build(
                &self.root,
                first_id,
                captured,
                self.options.blocks(),
                &self.observer,
            ) {
                Ok(built) => built,
                Err(error) => {
                    if let Ok(mut state) = self.lock() {
                        for slot in 0..count as u64 {
                            state.building.remove(&(first_id + slot));
                        }
                    }
                    return Err(error);
                }
            };

            let mut state = match self.lock() {
                Ok(state) => state,
                Err(error) => {
                    built.abort(&self.root);
                    return Err(error);
                }
            };
            for slot in 0..count as u64 {
                state.building.remove(&(first_id + slot));
            }
            let prepared = self.prepare_merge(&state, &built, &inputs);
            match prepared {
                Ok(catalog) => {
                    self.install(&mut state, catalog)?;
                    let report = built.report(state.catalog.epoch);
                    state.replace(&inputs, built.tables);
                    return Ok(Some(report));
                }
                Err(error) => {
                    built.abort(&self.root);
                    if !matches!(error, Error::Stale(_)) || attempt + 1 == COMPACT_ATTEMPTS {
                        return Err(error);
                    }
                }
            }
        }
        Err(Error::Stale("compaction could not settle against concurrent publication".into()))
    }

    fn prepare_merge(
        &self,
        state: &State,
        built: &compaction::Built,
        inputs: &BTreeSet<u64>,
    ) -> Result<Catalog> {
        state.require_writable()?;
        // Publication composes with any concurrent flush or disjoint merge: it
        // only drops this job's own inputs from the manifest and appends this
        // job's outputs. If another publication already consumed one of those
        // inputs, the job is reported stale and retried rather than writing
        // over the other job's files.
        if !inputs.iter().all(|id| state.tables.iter().any(|table| table.meta().id == *id)) {
            return Err(Error::Stale("compaction inputs no longer match the manifest".into()));
        }
        // A concurrent job may have published a destination table this job did
        // not select but whose span overlaps our outputs. Keeping both would
        // make the destination level overlap and the manifest invalid, so
        // re-plan instead of publishing a corrupt level.
        let destination = built.plan.destination;
        for output in &built.tables {
            let span = output.meta().span.clone();
            let clashing = state.catalog.tables.iter().any(|meta| {
                meta.level == destination
                    && !inputs.contains(&meta.id)
                    && meta.span.overlaps(&span)
            });
            if clashing {
                return Err(Error::Stale(
                    "a concurrent merge published an overlapping destination table".into(),
                ));
            }
        }
        let metadata = state
            .catalog
            .tables
            .iter()
            .filter(|meta| !inputs.contains(&meta.id))
            .cloned()
            .chain(built.tables.iter().map(|table| table.meta().clone()))
            .collect();
        state.catalog.advance(state.next_id, state.catalog.floor, metadata)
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
        let mut state = self.lock()?;
        state.require_writable()?;
        let reachable = state
            .tables
            .iter()
            .map(|table| table.meta().id)
            .chain(state.building.iter().copied())
            .chain(
                state
                    .retired
                    .iter()
                    .filter(|retired| retired.table.strong_count() > 0)
                    .map(|retired| retired.id),
            )
            .collect::<Vec<_>>();
        let removed = recovery::collect_guarding(&self.root, reachable, &state.building)?;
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
