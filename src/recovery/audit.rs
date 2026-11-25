use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::mem::{Interval, Key, Memtable, Mutation, Point, Sequence, Value};
use crate::table::{self, Table};
use crate::wal::Wal;
use crate::{corrupt, Error, Result};

use super::{directory, Catalog};

const AUDIT_BYTES: u64 = 192 * 1024 * 1024;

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
) -> Result<AuditReport> {
    let persisted = directory::read_catalog(root)?;
    if persisted.encode()? != catalog.encode()? {
        return Err(corrupt("open catalog differs from the published manifest"));
    }
    let files = inventory(root, catalog, retired)?;
    check_budget(&files)?;
    let mut expected = Expected::default();
    let mut replayed_active = Memtable::default();
    let replay = Wal::inspect(root, |stamp, mutations| {
        if stamp.last <= catalog.floor {
            for (index, mutation) in mutations.into_iter().enumerate() {
                expected.add(stamp.sequence_at(index), mutation)?;
            }
        } else {
            if stamp.first <= catalog.floor {
                return Err(corrupt("audit found a published floor inside a committed batch"));
            }
            replayed_active.apply(stamp, mutations);
        }
        Ok(())
    })?;
    if replay.high != sequence || replay.discarded_bytes != 0 {
        return Err(corrupt("WAL prefix differs from the open writer state"));
    }
    validate_active(active, &replayed_active)?;

    let mut durable = Actual::default();
    let mut seen = BTreeSet::new();
    for table in tables {
        if !seen.insert(table.meta().id) {
            return Err(corrupt("same table is open twice"));
        }
        let physical = Table::open(&table::path(root, table.meta().id))?;
        if physical.meta() != table.meta() {
            return Err(corrupt(format!("live table {} was replaced", table.meta().id)));
        }
        let rows = physical.all()?;
        for point in rows.points {
            durable.add_point(point, table.meta().id, &mut expected)?;
        }
        for range in rows.intervals {
            durable.add_fragment(range, table.meta().id, &mut expected)?;
        }
    }
    expected.finish()?;

    let live = active.freeze();
    Ok(AuditReport {
        epoch: catalog.epoch,
        floor: catalog.floor,
        sequence,
        complete_batches: replay.replayed_batches,
        durable_points: durable.points,
        durable_ranges: durable.ranges,
        physical_range_fragments: durable.fragments,
        active_points: live.points.len(),
        active_ranges: live.intervals.len(),
        files,
    })
}

fn validate_active(active: &Memtable, replayed: &Memtable) -> Result<()> {
    if active.operations() != replayed.operations() || active.high() != replayed.high() {
        return Err(corrupt("active generation differs from committed WAL tail"));
    }
    let actual = active.freeze();
    let expected = replayed.freeze();
    if actual.points != expected.points || actual.intervals != expected.intervals {
        return Err(corrupt("active records differ from committed WAL tail"));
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
            kind,
            bytes: meta.len(),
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

#[derive(Default)]
struct Expected {
    points: BTreeMap<Sequence, ExpectedPoint>,
    ranges: BTreeMap<Sequence, RangeCoverage>,
}

struct ExpectedPoint {
    key: Key,
    value: Option<Value>,
}

struct RangeCoverage {
    start: Key,
    end: Key,
    fragments: BTreeMap<Key, Fragment>,
}

struct Fragment {
    end: Key,
    table: u64,
}

impl Expected {
    fn add(&mut self, sequence: Sequence, mutation: Mutation) -> Result<()> {
        match mutation {
            Mutation::Put(key, value) => {
                self.add_point(sequence, ExpectedPoint { key, value: Some(value) })
            }
            Mutation::Delete(key) => self.add_point(sequence, ExpectedPoint { key, value: None }),
            Mutation::DeleteRange(start, end) => {
                let previous = self.ranges.insert(sequence, RangeCoverage {
                    start,
                    end,
                    fragments: BTreeMap::new(),
                });
                if previous.is_some() || self.points.contains_key(&sequence) {
                    return Err(corrupt(format!("multiple WAL operations at sequence {sequence}")));
                }
                Ok(())
            }
        }
    }

    fn add_point(&mut self, sequence: Sequence, point: ExpectedPoint) -> Result<()> {
        let prior = self.points.insert(sequence, point);
        if prior.is_some() || self.ranges.contains_key(&sequence) {
            return Err(corrupt(format!("multiple WAL operations at sequence {sequence}")));
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        if let Some(sequence) = self.points.keys().next() {
            return Err(corrupt(format!("no live SST represents WAL point sequence {sequence}")));
        }
        for (sequence, coverage) in self.ranges {
            coverage.validate(sequence)?;
        }
        Ok(())
    }
}

impl RangeCoverage {
    fn insert(&mut self, range: Interval, table: u64) -> Result<bool> {
        if range.start < self.start || range.end > self.end {
            return Err(corrupt(format!(
                "SST {table} fragment of range sequence {} escapes the committed extent",
                range.sequence
            )));
        }
        let sequence = range.sequence;
        let first = self.fragments.is_empty();
        if let Some(previous) = self.fragments.insert(range.start, Fragment { end: range.end, table }) {
            return Err(corrupt(format!(
                "repeated range start for sequence {sequence} in SST {} and SST {table}",
                previous.table
            )));
        }
        Ok(first)
    }

    fn validate(self, sequence: Sequence) -> Result<()> {
        let mut next = self.start;
        let mut previous = None;
        for (start, fragment) in self.fragments {
            if start != next {
                let discrepancy = if start < next { "overlap" } else { "gap" };
                return Err(corrupt(format!(
                    "range sequence {sequence} has a {discrepancy} before SST {}",
                    fragment.table
                )));
            }
            next = fragment.end;
            previous = Some(fragment.table);
        }

        if next != self.end {
            return Err(corrupt(match previous {
                Some(table) => format!("range sequence {sequence} ends early in SST {table}"),
                None => format!("no live SST represents WAL range sequence {sequence}"),
            }));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Actual {
    points: u64,
    ranges: u64,
    fragments: u64,
}

impl Actual {
    fn add_point(&mut self, point: Point, table: u64, expected: &mut Expected) -> Result<()> {
        let sequence = point.version.sequence;
        let Some(original) = expected.points.remove(&sequence) else {
            return Err(corrupt(format!(
                "SST {table} has an unmatched or repeated point at sequence {sequence}"
            )));
        };
        if original.key != point.key || original.value != point.version.value {
            return Err(corrupt(format!("SST {table} point differs from WAL sequence {sequence}")));
        }
        self.points += 1;
        Ok(())
    }

    fn add_fragment(&mut self, range: Interval, table: u64, expected: &mut Expected) -> Result<()> {
        let coverage = expected.ranges.get_mut(&range.sequence).ok_or_else(|| {
            corrupt(format!("SST {table} contains an unmatched range at sequence {}", range.sequence))
        })?;
        if coverage.insert(range, table)? {
            self.ranges += 1;
        }
        self.fragments += 1;
        Ok(())
    }
}
