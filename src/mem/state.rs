use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use super::{Bounds, Interval, Key, Mutation, Point, Record, Sequence, Stamp, Version};

#[derive(Clone, Debug, Default)]
pub(crate) struct Memtable {
    keys: BTreeMap<Key, Vec<Version>>,
    intervals: BTreeMap<Key, Vec<Interval>>,
    operations: usize,
    bytes: usize,
    high: Sequence,
}

#[derive(Default)]
pub(crate) struct Frozen {
    pub(crate) points: Vec<Point>,
    pub(crate) intervals: Vec<Interval>,
}

impl Frozen {
    pub(crate) fn empty(&self) -> bool {
        self.points.is_empty() && self.intervals.is_empty()
    }

    pub(crate) fn items(&self) -> usize {
        self.points.len() + self.intervals.len()
    }
}

impl Memtable {
    pub(crate) fn apply(&mut self, stamp: Stamp, operations: Vec<Mutation>) {
        for (index, mutation) in operations.into_iter().enumerate() {
            self.bytes += mutation.encoded_len();
            self.operations += 1;
            let sequence = stamp.sequence_at(index);
            match Record::from_mutation(mutation, sequence) {
                Record::Point(point) => {
                    self.keys.entry(point.key).or_default().push(point.version);
                }
                Record::Interval(interval) => {
                    self.intervals
                        .entry(interval.start.clone())
                        .or_default()
                        .push(interval);
                }
            }
        }
        self.high = stamp.last;
    }

    pub(crate) fn operations(&self) -> usize {
        self.operations
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn high(&self) -> Sequence {
        self.high
    }

    /// Merge the immutable generations that make up the un-durable WAL tail. Layers must
    /// be supplied oldest-first: frozen flush generations (in flush order) followed by the
    /// writable active generation. Sequence ranges across layers are disjoint and ordered,
    /// so concatenating per-key version vectors yields the same logical memtable as replaying
    /// the committed WAL tail.
    pub(crate) fn merged(layers: &[&Arc<Memtable>]) -> Memtable {
        let mut merged = Memtable::default();
        for layer in layers {
            merged.operations += layer.operations;
            merged.bytes += layer.bytes;
            merged.high = merged.high.max(layer.high);
            for (key, versions) in &layer.keys {
                merged
                    .keys
                    .entry(key.clone())
                    .or_default()
                    .extend(versions.iter().cloned());
            }
            for (start, ranges) in &layer.intervals {
                merged
                    .intervals
                    .entry(start.clone())
                    .or_default()
                    .extend(ranges.iter().cloned());
            }
        }
        for versions in merged.keys.values_mut() {
            versions.sort_by_key(|version| version.sequence);
        }
        merged
    }

    pub(crate) fn point(&self, key: &[u8], cutoff: Sequence) -> Option<Version> {
        self.keys.get(key).and_then(|versions| visible(versions, cutoff)).cloned()
    }

    pub(crate) fn covering(&self, key: &[u8], cutoff: Sequence) -> Option<Sequence> {
        self.intervals
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .flat_map(|(_, ranges)| ranges)
            .filter(|range| range.sequence <= cutoff && range.covers(key))
            .map(|range| range.sequence)
            .max()
    }

    pub(crate) fn points(&self, bounds: &Bounds, cutoff: Sequence) -> Vec<Point> {
        if bounds.empty() {
            return Vec::new();
        }
        let start = bounds.start.as_deref().map_or(Bound::Unbounded, Bound::Included);
        let end = bounds.end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        self.keys
            .range::<[u8], _>((start, end))
            .filter_map(|(key, versions)| {
                visible(versions, cutoff).map(|version| Point {
                    key: key.clone(),
                    version: version.clone(),
                })
            })
            .collect()
    }

    pub(crate) fn intervals(&self, bounds: &Bounds, cutoff: Sequence) -> Vec<Interval> {
        let end = bounds.end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        self.intervals
            .range::<[u8], _>((Bound::Unbounded, end))
            .flat_map(|(_, ranges)| ranges)
            .filter(|range| {
                range.sequence <= cutoff && bounds.intersects(&range.start, &range.end, false)
            })
            .cloned()
            .collect()
    }

    pub(crate) fn freeze(&self) -> Frozen {
        let mut frozen = Frozen::default();
        for (key, versions) in &self.keys {
            frozen.points.extend(versions.iter().rev().map(|version| Point {
                key: key.clone(),
                version: version.clone(),
            }));
        }
        frozen.intervals.extend(self.intervals.values().flatten().cloned());
        frozen.intervals.sort_unstable_by(Interval::compare);
        frozen
    }
}

fn visible(versions: &[Version], cutoff: Sequence) -> Option<&Version> {
    let index = versions.partition_point(|version| version.sequence <= cutoff);
    index.checked_sub(1).map(|index| &versions[index])
}
