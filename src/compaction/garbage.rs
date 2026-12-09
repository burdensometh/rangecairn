use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::mem::{Bounds, Frozen, Interval, Key, Point, Sequence, Version};
use crate::table::Table;
use crate::Result;

/// Rewrite the merged compaction input, dropping records that no reader at or
/// below `safe` can observe anymore.
///
/// Point versions older than the newest one for their key are redundant once a
/// retained snapshot no longer needs them. A range tombstone only has to cover
/// the portions where it still hides a surviving point; the rest is reclaimed.
/// Tombstones that reach the bottom level with nothing left to hide disappear
/// entirely. Tables outside the compaction set (`outside`) can themselves
/// shadow records, which constrains what is allowed to be removed.
pub(crate) fn filter(
    mut records: Frozen,
    safe: Sequence,
    inputs: &[Arc<Table>],
    outside: &[Arc<Table>],
) -> Result<Frozen> {
    let input_ids: BTreeSet<u64> = inputs.iter().map(|table| table.meta().id).collect();
    debug_assert!(outside
        .iter()
        .all(|table| !input_ids.contains(&table.meta().id)));

    // First collapse point versions: only the newest visible version per key
    // can matter, and a version already shadowed by an untouched table is gone.
    let candidate_points = filter_points(&mut records.points, safe, outside)?;
    // Guard points include versions held by untouched tables: tombstone
    // fragments covering them must survive even when the merge itself carries
    // no point for that key.
    let guard_points = collect_guard_points(safe, &candidate_points, outside)?;
    // Reduce tombstones to the fragments that still hide a guard point.
    let intervals = filter_intervals(records.intervals, safe, outside, &guard_points)?;
    // Finally drop the candidate points hidden by a surviving tombstone
    // fragment or by a tombstone carried in an untouched table.
    let points = drop_covered_points(candidate_points, &intervals, outside, safe)?;
    Ok(Frozen { points, intervals })
}

/// Remove points whose newest version is hidden by either a retained input
/// tombstone fragment or a tombstone living in a table outside the merge.
fn drop_covered_points(
    points: Vec<Point>,
    intervals: &[Interval],
    outside: &[Arc<Table>],
    safe: Sequence,
) -> Result<Vec<Point>> {
    let mut kept = Vec::with_capacity(points.len());
    for point in points {
        let local_cover = intervals
            .iter()
            .filter(|interval| interval.covers(&point.key))
            .map(|interval| interval.sequence)
            .max();
        let outside_cover = outside_covering(outside, &point.key, safe)?;
        let cover = local_cover.max(outside_cover);
        if cover.is_some_and(|sequence| sequence > point.version.sequence) {
            continue;
        }
        kept.push(point);
    }
    Ok(kept)
}

/// Keep, per key, only the newest version visible at `safe` that is not already
/// shadowed by a newer version in a table outside the compaction set.
fn filter_points(
    points: &mut Vec<Point>,
    safe: Sequence,
    outside: &[Arc<Table>],
) -> Result<Vec<Point>> {
    points.sort_unstable_by(Point::compare);
    let mut grouped: BTreeMap<&[u8], Vec<&Point>> = BTreeMap::new();
    for point in points.iter() {
        grouped.entry(point.key.as_slice()).or_default().push(point);
    }

    let keys: Vec<&[u8]> = grouped.keys().copied().collect();
    let external = newest_outside_points(&keys, safe, outside)?;
    let mut surviving = Vec::new();
    for (key, versions) in grouped {
        let latest = versions
            .iter()
            .copied()
            .find(|point| point.version.sequence <= safe);
        let Some(point) = latest else {
            continue;
        };
        if let Some(shadow) = external.get(key) {
            if shadow.sequence >= point.version.sequence {
                continue;
            }
        }
        surviving.push(Point {
            key: key.to_vec(),
            version: point.version.clone(),
        });
    }
    surviving.sort_unstable_by(Point::compare);
    Ok(surviving)
}

fn newest_outside_points(
    keys: &[&[u8]],
    safe: Sequence,
    outside: &[Arc<Table>],
) -> Result<BTreeMap<Key, Version>> {
    let mut newest: Vec<Option<Version>> = vec![None; keys.len()];
    for table in outside {
        table.lookup_points(keys, safe, &mut newest)?;
    }
    let mut result = BTreeMap::new();
    for (key, version) in keys.iter().zip(newest) {
        if let Some(version) = version {
            result.insert(key.to_vec(), version);
        }
    }
    Ok(result)
}

/// Every point a tombstone might still have to hide: the points surviving in
/// the merge output plus the newest visible version of each key held by a
/// table the merge does not touch.
fn collect_guard_points(
    safe: Sequence,
    surviving: &[Point],
    outside: &[Arc<Table>],
) -> Result<Vec<Point>> {
    let mut guard: BTreeMap<Key, Point> = BTreeMap::new();
    for point in surviving {
        guard.insert(point.key.clone(), point.clone());
    }
    // Read every point version visible at `safe` from each untouched table.
    // An unbounded scan is the only layout-independent way to learn which keys
    // a retained tombstone may still need to cover.
    let universe = Bounds::default();
    for table in outside {
        for point in table.points(&universe, safe)? {
            match guard.entry(point.key.clone()) {
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    if point.version.sequence > slot.get().version.sequence {
                        slot.insert(point);
                    }
                }
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(point);
                }
            }
        }
    }
    let mut points: Vec<Point> = guard.into_values().collect();
    points.sort_unstable_by(Point::compare);
    Ok(points)
}

/// Reduce every tombstone to the spans where it still determines the visible
/// state at `safe`. A segment of an interval is needed only when a guard point
/// inside it has no newer covering tombstone, whether that tombstone is
/// carried by an outside table or by another input interval.
fn filter_intervals(
    intervals: Vec<Interval>,
    safe: Sequence,
    outside: &[Arc<Table>],
    guard_points: &[Point],
) -> Result<Vec<Interval>> {
    // Intervals newer than every retained snapshot are untouched: current and
    // future readers still need their full coverage.
    let (eligible, deferred): (Vec<Interval>, Vec<Interval>) = intervals
        .into_iter()
        .partition(|interval| interval.sequence <= safe);

    if eligible.is_empty() {
        let mut kept = deferred;
        kept.sort_unstable_by(Interval::compare);
        return Ok(kept);
    }

    let boundaries = segment_boundaries(&eligible);
    let mut kept: Vec<Interval> = Vec::new();
    for index in 0..boundaries.len().saturating_sub(1) {
        let start = boundaries[index].clone();
        let end = boundaries[index + 1].clone();
        let outside_cover = outside_covering(outside, &start, safe)?;

        // Highest-sequence input interval covering this open segment.
        let covering = eligible
            .iter()
            .filter(|interval| interval.start <= start && end <= interval.end)
            .map(|interval| interval.sequence)
            .max();
        let Some(sequence) = covering else {
            continue;
        };
        if outside_cover.is_some_and(|other| other >= sequence) {
            continue;
        }
        if !segment_guards_point(&start, &end, sequence, guard_points) {
            continue;
        }
        push_fragment(&mut kept, sequence, &start, &end);
    }

    kept.extend(deferred);
    merge_fragments(kept)
}

/// Collect the ordered, distinct cut points that partition the union of the
/// eligible intervals into disjoint open ranges.
fn segment_boundaries(intervals: &[Interval]) -> Vec<Key> {
    let mut boundaries: BTreeSet<Key> = BTreeSet::new();
    for interval in intervals {
        boundaries.insert(interval.start.clone());
        boundaries.insert(interval.end.clone());
    }
    boundaries.into_iter().collect()
}

fn outside_covering(
    outside: &[Arc<Table>],
    key: &[u8],
    safe: Sequence,
) -> Result<Option<Sequence>> {
    let mut best = None;
    for table in outside {
        best = best.max(table.covering(key, safe)?);
    }
    Ok(best)
}

/// A tombstone segment earns its space only while it hides a guard point that
/// would otherwise be visible. Guard points already represent the newest
/// version of each key across both the merge inputs and the untouched tables.
fn segment_guards_point(
    start: &[u8],
    end: &[u8],
    sequence: Sequence,
    guard_points: &[Point],
) -> bool {
    guard_points.iter().any(|point| {
        point.version.sequence < sequence
            && point.key.as_slice() >= start
            && point.key.as_slice() < end
    })
}

fn push_fragment(kept: &mut Vec<Interval>, sequence: Sequence, start: &[u8], end: &[u8]) {
    if let Some(previous) = kept.last_mut() {
        if previous.sequence == sequence && previous.end.as_slice() == start {
            previous.end = end.to_vec();
            return;
        }
    }
    kept.push(Interval {
        start: start.to_vec(),
        end: end.to_vec(),
        sequence,
    });
}

fn merge_fragments(mut intervals: Vec<Interval>) -> Result<Vec<Interval>> {
    intervals.sort_unstable_by(Interval::compare);
    intervals.dedup();
    let mut merged: Vec<Interval> = Vec::new();
    for interval in intervals {
        if let Some(previous) = merged.last_mut() {
            if previous.sequence == interval.sequence && previous.end == interval.start {
                previous.end = interval.end;
                continue;
            }
        }
        merged.push(interval);
    }
    Ok(merged)
}
