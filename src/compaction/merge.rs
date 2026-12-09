use std::cmp::Ordering;
use std::path::Path;
use std::sync::Arc;

use crate::mem::{Interval, Key, Point};
use crate::table::{BlockCursor, BuildOptions, Table, Writer, MAX_TABLES};
use crate::{corrupt, invalid, Error, Result};

use super::Plan;

/// A streaming k-way merge of the compaction inputs. Rather than loading every
/// input record (and every value) into one `Frozen` buffer, this reads one
/// block per input at a time and writes output tables incrementally. Resident
/// state is one input block per table, the cut keys, the current output block,
/// and the interval fragments (keys only, never values).
pub(super) fn build_tables(
    dir: &Path,
    first_id: u64,
    plan: &Plan,
    target_keys: usize,
    block: BuildOptions,
) -> Result<Vec<Arc<Table>>> {
    if target_keys == 0 {
        return Err(invalid("target table keys must be positive"));
    }
    let cuts = cut_keys(&plan.inputs, target_keys)?;
    let mut fragments = interval_fragments(&plan.inputs, &cuts)?;
    let mut tables = Vec::new();
    let result = merge_points(dir, first_id, plan, &cuts, &mut fragments, block, &mut tables);
    if let Err(error) = result {
        super::remove_outputs(dir, &tables);
        return Err(error);
    }
    Ok(tables)
}

fn merge_points(
    dir: &Path,
    first_id: u64,
    plan: &Plan,
    cuts: &[Key],
    fragments: &mut [Vec<Interval>],
    block: BuildOptions,
    tables: &mut Vec<Arc<Table>>,
) -> Result<()> {
    let mut cursors: Vec<BlockCursor<Point>> =
        plan.inputs.iter().map(|table| table.point_blocks()).collect();
    let mut current: Option<Partition> = None;
    let mut next_partition = 0usize;
    let mut previous: Option<Point> = None;
    let mut produced = 0usize;

    while let Some(point) = next_point(&mut cursors)? {
        if let Some(prior) = &previous {
            if prior.key == point.key && prior.version.sequence == point.version.sequence {
                if prior.version != point.version {
                    return Err(corrupt("compaction encountered conflicting point records"));
                }
                continue;
            }
        }
        let index = cuts.partition_point(|cut| cut <= &point.key);
        if current.as_ref().map(|partition| partition.index) != Some(index) {
            if let Some(done) = current.take() {
                done.finish(fragments, tables)?;
            }
            while next_partition < index {
                emit_intervals_only(dir, first_id, plan.destination, next_partition, fragments, block, tables)?;
                next_partition += 1;
            }
            current = Some(Partition {
                index,
                writer: Writer::create(dir, table_id(first_id, tables.len())?, plan.destination, block)?,
            });
            next_partition = index + 1;
        }
        previous = Some(point.clone());
        current.as_mut().unwrap().writer.push_point(point)?;
        produced += 1;
    }

    if let Some(done) = current.take() {
        done.finish(fragments, tables)?;
    }
    while next_partition <= cuts.len() {
        emit_intervals_only(dir, first_id, plan.destination, next_partition, fragments, block, tables)?;
        next_partition += 1;
    }

    if produced == 0 && tables.is_empty() {
        return Err(corrupt("compaction inputs contain no data"));
    }
    Ok(())
}

struct Partition {
    index: usize,
    writer: Writer,
}

impl Partition {
    fn finish(self, fragments: &mut [Vec<Interval>], tables: &mut Vec<Arc<Table>>) -> Result<()> {
        let mut writer = self.writer;
        for interval in std::mem::take(&mut fragments[self.index]) {
            writer.push_interval(interval)?;
        }
        if let Some(table) = writer.finish()? {
            tables.push(Arc::new(table));
        }
        Ok(())
    }
}

fn emit_intervals_only(
    dir: &Path,
    first_id: u64,
    destination: u8,
    index: usize,
    fragments: &mut [Vec<Interval>],
    block: BuildOptions,
    tables: &mut Vec<Arc<Table>>,
) -> Result<()> {
    if fragments[index].is_empty() {
        return Ok(());
    }
    let id = table_id(first_id, tables.len())?;
    let mut writer = Writer::create(dir, id, destination, block)?;
    for interval in std::mem::take(&mut fragments[index]) {
        writer.push_interval(interval)?;
    }
    if let Some(table) = writer.finish()? {
        tables.push(Arc::new(table));
    }
    Ok(())
}

fn next_point(cursors: &mut [BlockCursor<Point>]) -> Result<Option<Point>> {
    for cursor in cursors.iter_mut() {
        cursor.ensure()?;
    }
    let mut best: Option<usize> = None;
    for (index, cursor) in cursors.iter().enumerate() {
        let Some(candidate) = cursor.current() else { continue };
        if best.is_none_or(|previous| {
            Point::compare(candidate, cursors[previous].current().unwrap()) == Ordering::Less
        }) {
            best = Some(index);
        }
    }
    match best {
        Some(index) => cursors[index].take(),
        None => Ok(None),
    }
}

fn table_id(first_id: u64, slot: usize) -> Result<u64> {
    first_id
        .checked_add(slot as u64)
        .filter(|id| *id < u64::MAX)
        .ok_or_else(|| invalid("table identity exhausted"))
}

fn cut_keys(inputs: &[Arc<Table>], target_keys: usize) -> Result<Vec<Key>> {
    let mut points: Vec<BlockCursor<Point>> =
        inputs.iter().map(|table| table.point_blocks()).collect();
    let mut ranges: Vec<BlockCursor<Interval>> =
        inputs.iter().map(|table| table.interval_blocks()).collect();
    let mut cuts = Vec::new();
    let mut unique = 0usize;
    let mut previous: Option<Key> = None;
    loop {
        let point = min_point_key(&mut points)?;
        let range = min_interval_start(&mut ranges)?;
        let (is_point, index, key) = match (point, range) {
            (Some(point), Some(range)) if point.1 <= range.1 => (true, point.0, point.1),
            (Some(_), Some(range)) => (false, range.0, range.1),
            (Some(point), None) => (true, point.0, point.1),
            (None, Some(range)) => (false, range.0, range.1),
            (None, None) => break,
        };
        if is_point {
            points[index].take()?;
        } else {
            ranges[index].take()?;
        }
        if previous.as_ref() == Some(&key) {
            continue;
        }
        if unique != 0 && unique % target_keys == 0 {
            cuts.push(key.clone());
        }
        unique += 1;
        previous = Some(key);
    }
    if cuts.len() >= MAX_TABLES {
        return Err(Error::Busy("merge would exceed the table count limit".into()));
    }
    Ok(cuts)
}

fn min_point_key(cursors: &mut [BlockCursor<Point>]) -> Result<Option<(usize, Key)>> {
    for cursor in cursors.iter_mut() {
        cursor.ensure()?;
    }
    let mut best: Option<usize> = None;
    for (index, cursor) in cursors.iter().enumerate() {
        let Some(candidate) = cursor.current() else { continue };
        if best.is_none_or(|previous| {
            Point::compare(candidate, cursors[previous].current().unwrap()) == Ordering::Less
        }) {
            best = Some(index);
        }
    }
    Ok(best.map(|index| (index, cursors[index].current().unwrap().key.clone())))
}

fn min_interval_start(cursors: &mut [BlockCursor<Interval>]) -> Result<Option<(usize, Key)>> {
    for cursor in cursors.iter_mut() {
        cursor.ensure()?;
    }
    let mut best: Option<usize> = None;
    for (index, cursor) in cursors.iter().enumerate() {
        let Some(candidate) = cursor.current() else { continue };
        let candidate_start = &candidate.start;
        if best.is_none_or(|previous| {
            let prior = cursors[previous].current().unwrap();
            match candidate_start.cmp(&prior.start) {
                Ordering::Less => true,
                Ordering::Equal => {
                    Interval::compare(candidate, prior) == Ordering::Less
                }
                Ordering::Greater => false,
            }
        }) {
            best = Some(index);
        }
    }
    Ok(best.map(|index| (index, cursors[index].current().unwrap().start.clone())))
}

fn interval_fragments(inputs: &[Arc<Table>], cuts: &[Key]) -> Result<Vec<Vec<Interval>>> {
    let mut fragments: Vec<Vec<Interval>> = (0..=cuts.len()).map(|_| Vec::new()).collect();
    for table in inputs {
        let mut cursor = table.interval_blocks();
        while let Some(interval) = cursor.take()? {
            let first = cuts.partition_point(|cut| cut <= &interval.start);
            let last = cuts.partition_point(|cut| cut < &interval.end);
            for index in first..=last {
                let lower = index.checked_sub(1).map(|previous| cuts[previous].as_slice());
                let upper = cuts.get(index).map(|cut| cut.as_slice());
                if let Some(fragment) = interval.clip(lower, upper) {
                    fragments[index].push(fragment);
                }
            }
        }
    }
    for partition in &mut fragments {
        partition.sort_unstable_by(Interval::compare);
        partition.dedup();
    }
    Ok(fragments)
}
