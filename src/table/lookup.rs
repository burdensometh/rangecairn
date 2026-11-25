use crate::mem::{Interval, Point, Sequence, Version};
use crate::Result;

use super::format::IndexEntry;
use super::Table;

pub(super) struct Selection<'a> {
    keys: &'a [&'a [u8]],
    at: usize,
}

impl<'a> Selection<'a> {
    pub(super) fn new(keys: &'a [&'a [u8]]) -> Self {
        Self { keys, at: 0 }
    }

    pub(super) fn in_entry(&mut self, entry: &IndexEntry) -> std::ops::Range<usize> {
        let left = self.keys[self.at..].partition_point(|key| *key < entry.span.first.as_slice());
        self.at += left;
        let eligible = self.keys[self.at..].partition_point(|key| {
            *key < entry.span.last.as_slice()
                || (entry.span.includes_last && *key == entry.span.last.as_slice())
        });
        self.at..self.at + eligible
    }

    pub(super) fn exhausted(&self) -> bool {
        self.at == self.keys.len()
    }
}

impl Table {
    pub(crate) fn lookup_points(
        &self,
        keys: &[&[u8]],
        cutoff: Sequence,
        newest: &mut [Option<Version>],
    ) -> Result<()> {
        if keys.is_empty() || self.meta().first_seq > cutoff {
            return Ok(());
        }
        let mut selection = Selection::new(keys);
        for entry in self.point_entries() {
            let candidates = selection.in_entry(entry);
            if selection.exhausted() {
                break;
            }

            if !candidates.is_empty() && entry.first_seq <= cutoff {
                let rows = self.read::<Point>(entry)?;
                let mut cursor = 0;
                for index in candidates {
                    let key = keys[index];
                    cursor += rows[cursor..].partition_point(|point| point.key.as_slice() < key);
                    let relative = rows[cursor..].partition_point(|point| point.key.as_slice() == key);
                    let group = &rows[cursor..cursor + relative];
                    let first_visible = group.partition_point(|point| point.version.sequence > cutoff);
                    if let Some(point) = group.get(first_visible) {
                        super::reader::choose(&mut newest[index], point.version.clone())?;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn lookup_ranges(
        &self,
        keys: &[&[u8]],
        cutoff: Sequence,
        newest: &mut [Option<Sequence>],
    ) -> Result<()> {
        if keys.is_empty() || self.meta().first_seq > cutoff {
            return Ok(());
        }
        let first = self.interval_start(keys[0]);
        let mut selection = Selection::new(keys);
        for entry in &self.interval_entries()[first..] {
            let candidates = selection.in_entry(entry);
            if selection.exhausted() {
                break;
            }
            if candidates.is_empty() || entry.first_seq > cutoff {
                continue;
            }
            let rows = self.read::<Interval>(entry)?;
            let mut cursor = 0;
            let start = candidates.start;
            let end = candidates.end;
            for range in rows.into_iter().filter(|range| range.sequence <= cutoff) {
                cursor += keys[start + cursor..end]
                    .partition_point(|key| *key < range.start.as_slice());
                let start = start + cursor;
                let count = keys[start..end].partition_point(|key| *key < range.end.as_slice());
                for value in &mut newest[start..start + count] {
                    *value = (*value).max(Some(range.sequence));
                }
            }
        }
        Ok(())
    }
}
