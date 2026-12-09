use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::mem::{Key, Memtable, Mutation, Sequence, Value, Version};
use crate::table::{self, Table};
use crate::wal::Wal;
use crate::{corrupt, Error, Result};

use super::Catalog;

const AUDIT_BYTES: u64 = 192 * 1024 * 1024;
const LOOKUP_CHUNK: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditReport {
    pub epoch: u64,
    pub floor: Sequence,
    pub sequence: Sequence,
    pub complete_batches: u64,
    pub durable_points: u64,
    pub durable_ranges: u64,
    pub physical_range_fragments: u64,
    pub active_points: usize,
    pub active_ranges: usize,
    pub files: Vec<InventoryFile>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InventoryFile {
    pub name: String,
    pub kind: FileKind,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileKind {
    Manifest,
    Wal,
    Owner,
    LiveTable,
    RetiredTable,
    UnreferencedTable,
    Temporary,
    Foreign,
    NonFile,
}

impl FileKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Manifest => "manifest",
            Self::Wal => "wal",
            Self::Owner => "owner",
            Self::LiveTable => "live-table",
            Self::RetiredTable => "retired-table",
            Self::UnreferencedTable => "unreferenced-table",
            Self::Temporary => "temporary",
            Self::Foreign => "foreign",
            Self::NonFile => "non-file",
        }
    }
}

pub(crate) fn audit(
    root: &Path,
    catalog: &Catalog,
    active: &Memtable,
    tables: &[Arc<Table>],
    retired: &BTreeSet<u64>,
    sequence: Sequence,
    wal_valid_bytes: u64,
) -> Result<AuditReport> {
    let files = inventory(root, catalog, retired)?;
    check_budget(&files)?;

    // Replay the retained WAL into two logical views split along the published
    // durable floor: frames at or below it must be represented by the live
    // SSTs, frames above it by the active memtable. Compaction may drop or
    // clip physical SST records but must preserve every committed read.
    let mut durable_state = LogicalState::default();
    let mut active_state = LogicalState::default();
    let mut replayed_active = Memtable::default();
    let replay = Wal::inspect_bounded(root, Some(wal_valid_bytes), |stamp, mutations| {
        if stamp.last <= catalog.floor {
            durable_state.apply(stamp, mutations)?;
        } else if stamp.first > catalog.floor {
            active_state.apply(stamp, mutations.clone())?;
            replayed_active.apply(stamp, mutations);
        } else {
            return Err(corrupt("audit found a published floor inside a committed batch"));
        }
        Ok(())
    })?;
    if replay.high != sequence {
        return Err(corrupt("WAL prefix differs from the open writer state"));
    }

    let mut durable_points = 0u64;
    let mut fragments = 0u64;
    let mut seen = BTreeSet::new();
    let mut observed_ranges: BTreeMap<Sequence, ObservedRange> = BTreeMap::new();
    for table in tables {
        if !seen.insert(table.meta().id) {
            return Err(corrupt("same table is open twice"));
        }
        let physical = Table::open(&table::path(root, table.meta().id))?;
        if physical.meta() != table.meta() {
            return Err(corrupt(format!("live table {} was replaced", table.meta().id)));
        }
        let rows = physical.all()?;
        durable_points += rows.points.len() as u64;
        for point in rows.points {
            if point.version.sequence > catalog.floor {
                return Err(corrupt(format!(
                    "SST {} carries point sequence {} above the durable floor {}",
                    table.meta().id,
                    point.version.sequence,
                    catalog.floor
                )));
            }
        }
        for range in rows.intervals {
            observe_range(&mut observed_ranges, range, table.meta().id)?;
            fragments += 1;
        }
    }

    verify_range_fragments(&observed_ranges, &durable_state.ranges)?;
    verify_point_state(tables, catalog, &durable_state.points)?;
    validate_active(active, &replayed_active, &active_state)?;

    Ok(AuditReport {
        epoch: catalog.epoch,
        floor: catalog.floor,
        sequence,
        complete_batches: replay.replayed_batches,
        durable_points,
        durable_ranges: observed_ranges.len() as u64,
        physical_range_fragments: fragments,
        active_points: active.freeze().points.len(),
        active_ranges: active.freeze().intervals.len(),
        files,
    })
}

#[derive(Default)]
struct LogicalState {
    points: BTreeMap<Key, Option<Value>>,
    ranges: BTreeMap<Sequence, OriginalRange>,
}

#[derive(Clone)]
struct OriginalRange {
    start: Key,
    end: Key,
}

impl LogicalState {
    fn apply(&mut self, stamp: crate::mem::Stamp, mutations: Vec<Mutation>) -> Result<()> {
        for (index, mutation) in mutations.into_iter().enumerate() {
            let sequence = stamp.sequence_at(index);
            match mutation {
                Mutation::Put(key, value) => {
                    self.points.insert(key, Some(value));
                }
                Mutation::Delete(key) => {
                    self.points.insert(key, None);
                }
                Mutation::DeleteRange(start, end) => {
                    if self.ranges.insert(sequence, OriginalRange { start: start.clone(), end: end.clone() }).is_some() {
                        return Err(corrupt(format!(
                            "multiple WAL range operations at sequence {sequence}"
                        )));
                    }
                    // Mirror the read semantics: the tombstone hides every
                    // point key already present inside its half-open span.
                    // Later point writes reinsert the key, matching the rule
                    // that writes after a covering delete stay visible.
                    for (key, value) in self.points.range_mut(start..end) {
                        let _ = key;
                        *value = None;
                    }
                }
            }
        }
        Ok(())
    }
}

struct ObservedRange {
    fragments: BTreeMap<Key, Key>,
}

fn observe_range(
    observed: &mut BTreeMap<Sequence, ObservedRange>,
    range: crate::mem::Interval,
    table: u64,
) -> Result<()> {
    let entry = observed
        .entry(range.sequence)
        .or_insert_with(|| ObservedRange {
            fragments: BTreeMap::new(),
        });
    if entry.fragments.insert(range.start, range.end).is_some() {
        return Err(corrupt(format!(
            "repeated range fragment start for sequence {} in SST {table}",
            range.sequence
        )));
    }
    Ok(())
}

/// Every physical tombstone fragment must stay inside the original committed
/// range and must not overlap its siblings. Compaction may split or drop
/// fragments, so full spatial continuity is no longer required.
fn verify_range_fragments(
    observed: &BTreeMap<Sequence, ObservedRange>,
    expected: &BTreeMap<Sequence, OriginalRange>,
) -> Result<()> {
    for (sequence, observed) in observed {
        let original = expected
            .get(sequence)
            .ok_or_else(|| corrupt(format!("SST carries unknown range sequence {sequence}")))?;
        let mut last_end: Option<&Key> = None;
        for (start, end) in &observed.fragments {
            if start >= end || start < &original.start || end > &original.end {
                return Err(corrupt(format!(
                    "range sequence {sequence} has an invalid fragment extent"
                )));
            }
            if let Some(previous) = last_end {
                if start < previous {
                    return Err(corrupt(format!(
                        "range sequence {sequence} fragments overlap"
                    )));
                }
            }
            last_end = Some(end);
        }
    }
    Ok(())
}

/// Reconcile the durable point state against the WAL-derived logical state at
/// the durable floor. Reads resolve a point record against every covering
/// range tombstone, so a key with no durable point is legitimate while a
/// retained range still hides it. A visible mismatch means data was lost or a
/// deleted key was resurrected.
fn verify_point_state(
    tables: &[Arc<Table>],
    catalog: &Catalog,
    expected: &BTreeMap<Key, Option<Value>>,
) -> Result<()> {
    let keys: Vec<Key> = expected.keys().cloned().collect();
    for chunk in keys.chunks(LOOKUP_CHUNK) {
        let refs: Vec<&[u8]> = chunk.iter().map(Key::as_slice).collect();
        let mut points: Vec<Option<Version>> = vec![None; chunk.len()];
        let mut covering: Vec<Option<Sequence>> = vec![None; chunk.len()];
        for table in tables {
            table.lookup_points(&refs, catalog.floor, &mut points)?;
            table.lookup_ranges(&refs, catalog.floor, &mut covering)?;
        }
        for (index, key) in chunk.iter().enumerate() {
            let logical = expected.get(key).expect("chunk key comes from the map");
            // Mirror the read path: a point record is hidden only by a
            // tombstone whose sequence is strictly greater than its own.
            let durable = points[index]
                .as_ref()
                .filter(|version| covering[index].is_none_or(|seq| seq <= version.sequence))
                .and_then(|version| version.value.clone());
            match (logical, &durable) {
                (Some(expected_value), Some(actual)) if expected_value == actual => {}
                (None, None) => {}
                _ => {
                    return Err(corrupt(format!(
                        "durable SST state for key {} does not match the committed WAL",
                        hex_string(key)
                    )));
                }
            }
        }
    }
    Ok(())
}

fn validate_active(
    active: &Memtable,
    replayed: &Memtable,
    logical: &LogicalState,
) -> Result<()> {
    if active.operations() != replayed.operations() || active.high() != replayed.high() {
        return Err(corrupt("active generation differs from committed WAL tail"));
    }
    let actual = active.freeze();
    let expected = replayed.freeze();
    if actual.points != expected.points || actual.intervals != expected.intervals {
        return Err(corrupt("active records differ from committed WAL tail"));
    }

    // Every live key above the floor must read back from the active generation
    // exactly as the logical WAL replay predicts.
    let keys: Vec<Key> = logical.points.keys().cloned().collect();
    for chunk in keys.chunks(LOOKUP_CHUNK) {
        for key in chunk {
            let expected_value = logical.points.get(key).expect("key present in logical map");
            let covered = active.covering(key, active.high());
            let point = active
                .point(key, active.high())
                .filter(|version| covered.is_none_or(|seq| seq <= version.sequence));
            let actual_value = point.and_then(|version| version.value);
            match (expected_value, &actual_value) {
                (Some(expected), Some(actual)) if expected == actual => {}
                (None, None) => {}
                _ => {
                    return Err(corrupt(format!(
                        "active generation for key {} does not match the committed WAL",
                        hex_string(key)
                    )))
                }
            }
        }
    }
    Ok(())
}

fn check_budget(files: &[InventoryFile]) -> Result<()> {
    let mut counted = 0u64;
    for file in files {
        if !matches!(file.kind, FileKind::LiveTable | FileKind::Wal | FileKind::Manifest) {
            continue;
        }
        counted = counted.saturating_add(file.bytes);
        if counted > AUDIT_BYTES {
            return Err(Error::Busy("audit input exceeds 192 MiB".into()));
        }
    }
    Ok(())
}

pub(crate) fn inventory(
    root: &Path,
    catalog: &Catalog,
    retired: &BTreeSet<u64>,
) -> Result<Vec<InventoryFile>> {
    let mut result = Vec::new();
    let live: BTreeSet<_> = catalog.tables.iter().map(|table| table.id).collect();
    for item in fs::read_dir(root)? {
        let item = item?;
        let name = item.file_name().to_string_lossy().into_owned();
        let meta = fs::symlink_metadata(item.path())?;
        let kind = if meta.is_file() {
            role(&name, &live, retired)
        } else {
            FileKind::NonFile
        };
        result.push(InventoryFile {
            name,
            bytes: meta.len(),
            kind,
        });
    }
    result.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    Ok(result)
}

fn role(name: &str, live: &BTreeSet<u64>, retired: &BTreeSet<u64>) -> FileKind {
    match name {
        "MANIFEST" => FileKind::Manifest,
        "ACTIVE.wal" => FileKind::Wal,
        "OWNER" => FileKind::Owner,
        "MANIFEST.preparing" | "ACTIVE.wal.init" => FileKind::Temporary,
        _ => match table::id_from_name(name) {
            Some((_, true)) => FileKind::Temporary,
            Some((id, false)) if live.contains(&id) => FileKind::LiveTable,
            Some((id, false)) if retired.contains(&id) => FileKind::RetiredTable,
            Some((_, false)) => FileKind::UnreferencedTable,
            None => FileKind::Foreign,
        },
    }
}

fn hex_string(key: &[u8]) -> String {
    key.iter().map(|byte| format!("{byte:02x}")).collect()
}
