use std::cmp::Ordering;

use crate::mem::{Interval, Key, Sequence, Value, MAX_KEY};
use crate::{invalid, Result};

use super::Snapshot;

/// Why a key resolves the way it does inside one snapshot view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExplainStatus {
    /// No visible point write and no covering range delete exists.
    NeverSeen,
    /// The newest visible record for the key is a point delete.
    PointDeleted,
    /// A range delete newer than the newest point write hides the key.
    RangeDeleted,
    /// The newest visible point write holds a value.
    Visible,
}

impl ExplainStatus {
    pub fn name(self) -> &'static str {
        match self {
            Self::NeverSeen => "never-seen",
            Self::PointDeleted => "point-deleted",
            Self::RangeDeleted => "range-deleted",
            Self::Visible => "visible",
        }
    }
}

/// Where one explanatory record currently lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordLocation {
    /// Still in the active (unflushed) memtable.
    Active,
    /// Stored in the SST with this table id.
    Table(u64),
}

/// One write or delete in the sequence that decided the lookup result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplainRecord {
    pub sequence: Sequence,
    pub kind: ExplainRecordKind,
    pub location: RecordLocation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExplainRecordKind {
    /// A point put carrying a value.
    Put(Value),
    /// A point delete (tombstone for one key).
    PointDelete,
    /// A range delete fragment covering the queried key. All fragments of one
    /// committed deletion share the same `origin` range.
    RangeDelete {
        /// Physical extent of this fragment inside its SST or the memtable.
        fragment_start: Key,
        fragment_end: Key,
        /// Full extent of the range delete as originally committed.
        origin_start: Key,
        origin_end: Key,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplainReport {
    pub key: Key,
    pub cutoff: Sequence,
    pub status: ExplainStatus,
    pub value: Option<Value>,
    pub records: Vec<ExplainRecord>,
}

impl Snapshot {
    /// Explains how `key` resolves in this snapshot: the final status plus
    /// every visible write and delete that contributed to the decision, in
    /// commit sequence order.
    pub fn explain(&self, key: &[u8]) -> Result<ExplainReport> {
        if key.len() > MAX_KEY {
            return Err(invalid("key exceeds 1024 bytes"));
        }
        let mut records = Vec::new();
        collect_mem(&self.mem, key, self.cutoff, &mut records);
        for table in &self.tables {
            let location = RecordLocation::Table(table.meta().id);
            for version in table.point_history(key, self.cutoff)? {
                records.push(point(version, location));
            }
            for interval in table.covering_fragments(key, self.cutoff)? {
                records.push(range_record(interval, location));
            }
        }
        records.sort_unstable_by(compare_records);
        records.dedup();

        let newest_point = records
            .iter()
            .filter(|record| {
                matches!(
                    record.kind,
                    ExplainRecordKind::Put(_) | ExplainRecordKind::PointDelete
                )
            })
            .max_by_key(|record| record.sequence);
        let newest_range = records
            .iter()
            .filter(|record| matches!(record.kind, ExplainRecordKind::RangeDelete { .. }))
            .max_by_key(|record| record.sequence);

        let (status, value) = decide(newest_point, newest_range);
        Ok(ExplainReport {
            key: key.to_vec(),
            cutoff: self.cutoff,
            status,
            value,
            records,
        })
    }
}

fn decide(
    newest_point: Option<&ExplainRecord>,
    newest_range: Option<&ExplainRecord>,
) -> (ExplainStatus, Option<Value>) {
    let point_seq = newest_point.map(|record| record.sequence);
    let range_seq = newest_range.map(|record| record.sequence);
    match (newest_point, range_seq) {
        (_, Some(range)) if point_seq.is_none_or(|point| range > point) => {
            (ExplainStatus::RangeDeleted, None)
        }
        (Some(point), _) => match &point.kind {
            ExplainRecordKind::Put(value) => (ExplainStatus::Visible, Some(value.clone())),
            ExplainRecordKind::PointDelete => (ExplainStatus::PointDeleted, None),
            ExplainRecordKind::RangeDelete { .. } => unreachable!("point record cannot be a range"),
        },
        (None, None) => (ExplainStatus::NeverSeen, None),
        (None, Some(_)) => unreachable!("range branch handled above"),
    }
}

fn collect_mem(
    mem: &std::sync::Arc<crate::mem::Memtable>,
    key: &[u8],
    cutoff: Sequence,
    records: &mut Vec<ExplainRecord>,
) {
    let location = RecordLocation::Active;
    for version in mem.history(key, cutoff) {
        records.push(point(version, location));
    }
    for interval in mem.covering_intervals(key, cutoff) {
        records.push(range_record(interval, location));
    }
}

fn point(version: crate::mem::Version, location: RecordLocation) -> ExplainRecord {
    let kind = match version.value {
        Some(value) => ExplainRecordKind::Put(value),
        None => ExplainRecordKind::PointDelete,
    };
    ExplainRecord {
        sequence: version.sequence,
        kind,
        location,
    }
}

fn range_record(interval: Interval, location: RecordLocation) -> ExplainRecord {
    ExplainRecord {
        sequence: interval.sequence,
        kind: ExplainRecordKind::RangeDelete {
            fragment_start: interval.start,
            fragment_end: interval.end,
            origin_start: interval.origin_start,
            origin_end: interval.origin_end,
        },
        location,
    }
}

fn compare_records(left: &ExplainRecord, right: &ExplainRecord) -> Ordering {
    left.sequence
        .cmp(&right.sequence)
        .then_with(|| kind_rank(&left.kind).cmp(&kind_rank(&right.kind)))
        .then_with(|| location_rank(&left.location).cmp(&location_rank(&right.location)))
}

fn kind_rank(kind: &ExplainRecordKind) -> u8 {
    match kind {
        ExplainRecordKind::Put(_) => 0,
        ExplainRecordKind::PointDelete => 1,
        ExplainRecordKind::RangeDelete { .. } => 2,
    }
}

fn location_rank(location: &RecordLocation) -> u8 {
    match location {
        RecordLocation::Active => 0,
        RecordLocation::Table(_) => 1,
    }
}
