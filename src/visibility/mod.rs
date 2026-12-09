mod explain;
mod lookup;
mod sweep;

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::mem::{Bounds, Direction, Key, Memtable, Point, Row, Sequence, Version, MAX_KEY};
use crate::table::Table;
use crate::{corrupt, invalid, Result};

use sweep::Sweep;

pub use explain::{ExplainRecord, ExplainRecordKind, ExplainReport, ExplainStatus, RecordLocation};

pub(crate) const MAX_SCAN_ROWS: usize = 100_000;

#[derive(Clone)]
pub struct Snapshot {
    pub(crate) cutoff: Sequence,
    pub(crate) epoch: u64,
    pub(crate) mem: Arc<Memtable>,
    pub(crate) tables: Vec<Arc<Table>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scan {
    pub rows: Vec<Row>,
    pub more: bool,
}

impl Snapshot {
    pub fn sequence(&self) -> Sequence {
        self.cutoff
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn read(&self, key: &[u8]) -> Result<Option<Row>> {
        if key.len() > MAX_KEY {
            return Err(invalid("key exceeds 1024 bytes"));
        }
        let mut newest = self.mem.point(key, self.cutoff);
        for table in &self.tables {
            if let Some(version) = table.point(key, self.cutoff)? {
                update(&mut newest, version)?;
            }
        }
        let Some(version) = newest else {
            return Ok(None);
        };
        if version.value.is_none() {
            return Ok(None);
        }
        let mut covering = self.mem.covering(key, self.cutoff);
        for table in &self.tables {
            covering = covering.max(table.covering(key, self.cutoff)?);
        }
        if covering.is_some_and(|delete| delete > version.sequence) {
            return Ok(None);
        }
        Ok(version.row(key.to_vec()))
    }

    pub fn scan(&self, bounds: &Bounds, direction: Direction, limit: usize) -> Result<Scan> {
        bounds.validate()?;
        if limit == 0 || limit > MAX_SCAN_ROWS {
            return Err(invalid(format!("scan limit must be 1 through {MAX_SCAN_ROWS}")));
        }
        let mut result = Scan { rows: Vec::new(), more: false };
        if bounds.empty() {
            return Ok(result);
        }
        let mut points = BTreeMap::new();
        ingest(&mut points, self.mem.points(bounds, self.cutoff))?;
        let mut intervals = self.mem.intervals(bounds, self.cutoff);
        for table in &self.tables {
            ingest(&mut points, table.points(bounds, self.cutoff)?)?;
            intervals.extend(table.intervals(bounds, self.cutoff)?);
        }
        let mut sweep = Sweep::new(intervals, direction);
        let ordered: Box<dyn Iterator<Item = (Key, Version)>> = match direction {
            Direction::Forward => Box::new(points.into_iter()),
            Direction::Reverse => Box::new(points.into_iter().rev()),
        };
        for (key, version) in ordered {
            let covered = sweep.covering(&key).is_some_and(|sequence| sequence > version.sequence);
            if !covered {
                if let Some(row) = version.row(key) {
                    if result.rows.len() == limit {
                        result.more = true;
                        break;
                    }
                    result.rows.push(row);
                }
            }
        }
        Ok(result)
    }
}

fn ingest(target: &mut BTreeMap<Key, Version>, points: impl IntoIterator<Item = Point>) -> Result<()> {
    use std::collections::btree_map::Entry;
    for point in points {
        match target.entry(point.key) {
            Entry::Occupied(mut slot) => {
                let previous = slot.get();
                if previous.sequence == point.version.sequence && previous != &point.version {
                    return Err(corrupt("scan found conflicting duplicate point versions"));
                }
                if previous.sequence < point.version.sequence {
                    slot.insert(point.version);
                }
            }
            Entry::Vacant(slot) => {
                slot.insert(point.version);
            }
        }
    }
    Ok(())
}

fn update(slot: &mut Option<Version>, candidate: Version) -> Result<()> {
    if let Some(previous) = slot {
        if previous.sequence == candidate.sequence && *previous != candidate {
            return Err(corrupt("point read found conflicting duplicate versions"));
        }
        if previous.sequence >= candidate.sequence {
            return Ok(());
        }
    }
    *slot = Some(candidate);
    Ok(())
}
