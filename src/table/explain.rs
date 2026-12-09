use crate::mem::{Interval, Sequence, Version};
use crate::Result;

use super::Table;

impl Table {
    /// Every point version of `key` stored in this table with a sequence at
    /// or below `cutoff`, ordered from oldest to newest.
    pub(crate) fn point_history(&self, key: &[u8], cutoff: Sequence) -> Result<Vec<Version>> {
        if self.meta().first_seq > cutoff || !self.meta().span.contains(key) {
            return Ok(Vec::new());
        }
        let first = self.point_entries().partition_point(|entry| entry.span.last.as_slice() < key);
        let mut versions = Vec::new();
        for entry in self.point_entries()[first..]
            .iter()
            .take_while(|entry| entry.span.first.as_slice() <= key)
        {
            if entry.first_seq > cutoff {
                continue;
            }
            let rows = self.read::<crate::mem::Point>(entry)?;
            let start = rows.partition_point(|point| point.key.as_slice() < key);
            versions.extend(
                rows.into_iter()
                    .skip(start)
                    .take_while(|point| point.key.as_slice() == key)
                    .filter(|point| point.version.sequence <= cutoff)
                    .map(|point| point.version),
            );
        }
        versions.sort_unstable_by_key(|version| version.sequence);
        Ok(versions)
    }

    /// Every range fragment in this table that physically covers `key` and is
    /// visible at `cutoff`. Fragments from the same original deletion carry
    /// identical `origin_start`/`origin_end` bounds.
    pub(crate) fn covering_fragments(
        &self,
        key: &[u8],
        cutoff: Sequence,
    ) -> Result<Vec<Interval>> {
        if self.meta().first_seq > cutoff || !self.meta().span.contains(key) {
            return Ok(Vec::new());
        }
        let end = self.interval_entries().partition_point(|entry| entry.span.first.as_slice() <= key);
        let first = self.interval_start(key);
        let mut fragments = Vec::new();
        for entry in self.interval_entries().iter().take(end).skip(first) {
            if entry.first_seq > cutoff || !entry.span.contains(key) {
                continue;
            }
            fragments.extend(
                self.read::<Interval>(entry)?
                    .into_iter()
                    .filter(|range| range.sequence <= cutoff && range.covers(key)),
            );
        }
        Ok(fragments)
    }
}
