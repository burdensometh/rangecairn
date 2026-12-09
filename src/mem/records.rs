use std::cmp::Ordering;

use crate::{invalid, Result};

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;
pub type Sequence = u64;

pub(crate) const MAX_KEY: usize = 1024;
pub(crate) const MAX_VALUE: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Put(Key, Value),
    Delete(Key),
    DeleteRange(Key, Key),
}

impl Mutation {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Put(key, value) => {
                validate_key(key)?;
                if value.len() > MAX_VALUE {
                    return Err(invalid("value exceeds 1 MiB"));
                }
            }
            Self::Delete(key) => validate_key(key)?,
            Self::DeleteRange(start, end) => {
                validate_key(start)?;
                validate_key(end)?;
                if start >= end {
                    return Err(invalid("range deletion must have start < end"));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn encoded_len(&self) -> usize {
        match self {
            Self::Put(key, value) => 9 + key.len() + value.len(),
            Self::Delete(key) => 5 + key.len(),
            Self::DeleteRange(start, end) => 9 + start.len() + end.len(),
        }
    }
}

fn validate_key(key: &[u8]) -> Result<()> {
    if key.len() > MAX_KEY {
        return Err(invalid("key exceeds 1024 bytes"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Forward,
    Reverse,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bounds {
    pub start: Option<Key>,
    pub end: Option<Key>,
}

impl Bounds {
    pub fn new(start: Option<Key>, end: Option<Key>) -> Result<Self> {
        let bounds = Self { start, end };
        bounds.validate()?;
        Ok(bounds)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(start) = &self.start {
            validate_key(start)?;
        }
        if let Some(end) = &self.end {
            validate_key(end)?;
        }
        if let (Some(start), Some(end)) = (&self.start, &self.end) {
            if start > end {
                return Err(invalid("read range must have start <= end"));
            }
        }
        Ok(())
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.start.as_deref().is_none_or(|start| key >= start)
            && self.end.as_deref().is_none_or(|end| key < end)
    }

    pub(crate) fn intersects(&self, first: &[u8], last: &[u8], includes_last: bool) -> bool {
        let above_start = self.start.as_deref().is_none_or(|start| {
            last > start || (last == start && includes_last)
        });
        let below_end = self.end.as_deref().is_none_or(|end| first < end);
        above_start && below_end
    }

    pub(crate) fn empty(&self) -> bool {
        matches!((&self.start, &self.end), (Some(start), Some(end)) if start == end)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Key,
    pub value: Value,
    pub sequence: Sequence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    pub(crate) first: Sequence,
    pub(crate) last: Sequence,
}

impl Stamp {
    pub(crate) fn next(previous: Sequence, len: usize) -> Result<Self> {
        if len == 0 {
            return Err(invalid("empty commit"));
        }
        let first = previous
            .checked_add(1)
            .ok_or_else(|| invalid("sequence space exhausted"))?;
        let last = previous
            .checked_add(len as u64)
            .ok_or_else(|| invalid("sequence space exhausted"))?;
        Ok(Self { first, last })
    }

    pub(crate) fn sequence_at(self, index: usize) -> Sequence {
        self.first + index as u64
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Version {
    pub(crate) sequence: Sequence,
    pub(crate) value: Option<Value>,
}

impl Version {
    pub(crate) fn row(self, key: Key) -> Option<Row> {
        self.value.map(|value| Row {
            key,
            value,
            sequence: self.sequence,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Point {
    pub(crate) key: Key,
    pub(crate) version: Version,
}

impl Point {
    pub(crate) fn compare(left: &Self, right: &Self) -> Ordering {
        left.key
            .cmp(&right.key)
            .then_with(|| right.version.sequence.cmp(&left.version.sequence))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Interval {
    pub(crate) start: Key,
    pub(crate) end: Key,
    pub(crate) sequence: Sequence,
    // Original extent of the committed range delete. Compaction clips
    // `start..end` at output table boundaries but keeps these fields intact,
    // so every fragment of one deletion reports the same original interval.
    pub(crate) origin_start: Key,
    pub(crate) origin_end: Key,
}

impl Interval {
    pub(crate) fn new(start: Key, end: Key, sequence: Sequence) -> Self {
        Self {
            origin_start: start.clone(),
            origin_end: end.clone(),
            start,
            end,
            sequence,
        }
    }

    pub(crate) fn compare(left: &Self, right: &Self) -> Ordering {
        left.start
            .cmp(&right.start)
            .then_with(|| left.end.cmp(&right.end))
            .then_with(|| right.sequence.cmp(&left.sequence))
    }

    pub(crate) fn covers(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && key < self.end.as_slice()
    }

    pub(crate) fn clip(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Option<Self> {
        let start = lower.map_or(self.start.as_slice(), |key| key.max(&self.start));
        let end = upper.map_or(self.end.as_slice(), |key| key.min(&self.end));
        (start < end).then(|| Self {
            start: start.to_vec(),
            end: end.to_vec(),
            sequence: self.sequence,
            origin_start: self.origin_start.clone(),
            origin_end: self.origin_end.clone(),
        })
    }
}

pub(crate) enum Record {
    Point(Point),
    Interval(Interval),
}

impl Record {
    pub(crate) fn from_mutation(mutation: Mutation, sequence: Sequence) -> Self {
        match mutation {
            Mutation::Put(key, value) => Self::Point(Point {
                key,
                version: Version {
                    sequence,
                    value: Some(value),
                },
            }),
            Mutation::Delete(key) => Self::Point(Point {
                key,
                version: Version {
                    sequence,
                    value: None,
                },
            }),
            Mutation::DeleteRange(start, end) => Self::Interval(Interval::new(start, end, sequence)),
        }
    }
}
