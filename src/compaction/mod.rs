mod garbage;
mod partition;
mod report;
mod plan;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::engine::{FaultPoint, Observer};
use crate::mem::{Bounds, Frozen, Interval, Point};
use crate::table::{self, BuildOptions, Table};
use crate::{corrupt, invalid, Result};

pub(crate) use plan::Plan;
pub use report::{MergeCandidate, MergePreview, SelectionReason};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeReport {
    pub before_epoch: u64,
    pub published_epoch: u64,
    pub destination: u8,
    pub inputs: Vec<u64>,
    pub outputs: Vec<u64>,
    pub input_bytes: u64,
    pub output_bytes: u64,
    pub output_points: u64,
    pub output_ranges: u64,
}

pub(crate) struct Built {
    pub(crate) tables: Vec<Arc<Table>>,
    pub(crate) plan: Plan,
}

impl Built {
    pub(crate) fn report(&self, published_epoch: u64) -> MergeReport {
        MergeReport {
            before_epoch: self.plan.epoch,
            published_epoch,
            destination: self.plan.destination,
            inputs: self.plan.inputs.iter().map(|table| table.meta().id).collect(),
            outputs: self.tables.iter().map(|table| table.meta().id).collect(),
            input_bytes: self.plan.bytes,
            output_bytes: self.tables.iter().map(|table| table.meta().bytes).sum(),
            output_points: self.tables.iter().map(|table| table.meta().point_count).sum(),
            output_ranges: self.tables.iter().map(|table| table.meta().range_count).sum(),
        }
    }

    pub(crate) fn abort(self, dir: &Path) {
        remove_outputs(dir, &self.tables);
    }
}

pub(crate) fn select(
    epoch: u64,
    level: u8,
    scope: &Bounds,
    tables: &[Arc<Table>],
    work_limit: u64,
) -> Result<Option<Plan>> {
    Plan::select(epoch, level, scope, tables, work_limit)
}

pub(crate) fn build(
    dir: &Path,
    first_id: u64,
    plan: Plan,
    target_keys: usize,
    block: BuildOptions,
    safe: crate::mem::Sequence,
    outside: &[Arc<Table>],
    observer: &Observer,
) -> Result<Built> {
    observer.notify(FaultPoint::MergeCaptured)?;
    let raw = materialize(&plan)?;
    let floor = plan_floor(&plan);
    let mut records = garbage::filter(raw, safe, &plan.inputs, outside)?;
    preserve_floor_anchor(&mut records, &plan, outside, floor)?;
    if records.empty() {
        observer.notify(FaultPoint::MergeBuilt)?;
        return Ok(Built { tables: Vec::new(), plan });
    }
    let partitions = partition::split(records, target_keys)?;
    let mut tables = Vec::with_capacity(partitions.len());
    let result = (|| {
        for (slot, records) in partitions.iter().enumerate() {
            let id = first_id
                .checked_add(slot as u64)
                .filter(|id| *id < u64::MAX)
                .ok_or_else(|| invalid("table identity exhausted"))?;
            tables.push(Arc::new(table::build(dir, id, plan.destination, records, block)?));
        }
        validate_output(&tables)?;
        observer.notify(FaultPoint::MergeBuilt)?;
        Ok(())
    })();

    if let Err(error) = result {
        remove_outputs(dir, &tables);
        return Err(error);
    }

    Ok(Built { tables, plan })
}

fn plan_floor(plan: &Plan) -> crate::mem::Sequence {
    plan.inputs
        .iter()
        .map(|table| table.meta().last_seq)
        .max()
        .expect("compaction plan has at least one input")
}

/// The manifest requires some live table to reach the durable floor. When
/// garbage collection would remove every record carrying the floor sequence
/// and no untouched table reaches it either, keep one floor-sequence record so
/// the replacement output still anchors the floor. The retained record is a
/// genuinely committed operation, so reads stay unchanged.
fn preserve_floor_anchor(
    records: &mut Frozen,
    plan: &Plan,
    outside: &[Arc<Table>],
    floor: crate::mem::Sequence,
) -> Result<()> {
    let outside_reaches_floor = outside
        .iter()
        .any(|table| table.meta().last_seq == floor);
    if outside_reaches_floor {
        return Ok(());
    }
    let output_reaches_floor = records
        .points
        .iter()
        .any(|point| point.version.sequence == floor)
        || records
            .intervals
            .iter()
            .any(|interval| interval.sequence == floor);
    if output_reaches_floor {
        return Ok(());
    }
    let raw = materialize(plan)?;
    if let Some(anchor) = raw.points.into_iter().find(|point| point.version.sequence == floor) {
        records.points.push(anchor);
        records.points.sort_unstable_by(Point::compare);
        records.points.dedup();
        return Ok(());
    }
    if let Some(anchor) = raw.intervals.into_iter().find(|interval| interval.sequence == floor) {
        records.intervals.push(anchor);
        records.intervals.sort_unstable_by(Interval::compare);
        records.intervals.dedup();
    }
    Ok(())
}

fn materialize(plan: &Plan) -> Result<Frozen> {
    let mut output = Frozen::default();
    for table in &plan.inputs {
        let records = table.all()?;
        output.points.extend(records.points);
        output.intervals.extend(records.intervals);
    }
    output.points.sort_unstable_by(Point::compare);
    for pair in output.points.windows(2) {
        if pair[0].key == pair[1].key
            && pair[0].version.sequence == pair[1].version.sequence
            && pair[0].version != pair[1].version
        {
            return Err(corrupt("compaction encountered conflicting point records"));
        }
    }
    output.points.dedup();
    output.intervals.sort_unstable_by(Interval::compare);
    output.intervals.dedup();
    if output.empty() {
        return Err(corrupt("compaction inputs contain no data"));
    }
    Ok(output)
}

fn validate_output(tables: &[Arc<Table>]) -> Result<()> {
    if tables.is_empty() {
        return Err(corrupt("compaction produced no files"));
    }
    // Note: the highest input sequence need not survive — garbage collection is
    // allowed to drop a tombstone once nothing remains for it to hide. The
    // durable-floor invariant is enforced separately when the manifest advances.
    for pair in tables.windows(2) {
        if !pair[0].meta().span.before(&pair[1].meta().span) {
            return Err(corrupt("compaction produced overlapping outputs"));
        }
    }
    Ok(())
}

fn remove_outputs(dir: &Path, tables: &[Arc<Table>]) {
    for table in tables {
        let _ = fs::remove_file(table::path(dir, table.meta().id));
    }
}

pub(crate) fn input_ids(plan: &Plan) -> BTreeSet<u64> {
    plan.inputs.iter().map(|table| table.meta().id).collect()
}
