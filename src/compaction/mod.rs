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

pub(crate) struct Captured {
    partitions: Vec<Frozen>,
    plan: Plan,
}

pub(crate) fn capture(plan: Plan, target_keys: usize, observer: &Observer) -> Result<Captured> {
    observer.notify(FaultPoint::MergeCaptured)?;
    let records = materialize(&plan)?;
    let partitions = partition::split(records, target_keys)?;
    Ok(Captured { partitions, plan })
}

impl Captured {
    pub(crate) fn output_count(&self) -> usize {
        self.partitions.len()
    }

    pub(crate) fn plan(&self) -> &Plan {
        &self.plan
    }
}

pub(crate) fn build(
    dir: &Path,
    first_id: u64,
    captured: Captured,
    block: BuildOptions,
    observer: &Observer,
) -> Result<Built> {
    let plan = captured.plan;
    let partitions = captured.partitions;
    let mut tables = Vec::with_capacity(partitions.len());
    let result = (|| {
        for (slot, records) in partitions.iter().enumerate() {
            let id = first_id
                .checked_add(slot as u64)
                .filter(|id| *id < u64::MAX)
                .ok_or_else(|| invalid("table identity exhausted"))?;
            tables.push(Arc::new(table::build(dir, id, plan.destination, records, block)?));
        }
        validate_output(&plan, &tables)?;
        observer.notify(FaultPoint::MergeBuilt)?;
        Ok(())
    })();

    if let Err(error) = result {
        remove_outputs(dir, &tables);
        return Err(error);
    }

    Ok(Built { tables, plan })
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

fn validate_output(plan: &Plan, tables: &[Arc<Table>]) -> Result<()> {
    if tables.is_empty() {
        return Err(corrupt("compaction produced no files"));
    }
    let high = tables.iter().map(|table| table.meta().last_seq).max();
    let expected_high = plan.inputs.iter().map(|table| table.meta().last_seq).max();
    if high != expected_high {
        return Err(corrupt("compaction lost the highest sequence"));
    }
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
