use std::collections::{BTreeMap, VecDeque};

use crate::mem::{Bounds, Mutation, Sequence, Stamp};
use crate::visibility::Snapshot;
use crate::{invalid, Error, Result};

/// Number of recorded mutations retained while at least one guard is open.
///
/// History is trimmed freely once every guard has been released. While a guard
/// exists the window must reach back past every guard baseline, so exhaustion
/// is reported as a retryable busy condition instead of silently dropping
/// evidence of a concurrent write.
const MAX_HISTORY_OPERATIONS: usize = 65_536;

/// A single committed batch retained for conflict evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HistoryBatch {
    pub(crate) stamp: Stamp,
    pub(crate) operations: Vec<Mutation>,
}

/// A read view over a key range plus the committed sequence it was taken at.
#[derive(Clone, Debug)]
pub(crate) struct Guard {
    pub(crate) bounds: Bounds,
    pub(crate) baseline: Sequence,
}

impl Guard {
    fn conflicts(&self, operation: &Mutation) -> bool {
        match operation {
            Mutation::Put(key, _) | Mutation::Delete(key) => self.bounds.contains(key),
            Mutation::DeleteRange(start, end) => self.bounds.intersects(start, end, false),
        }
    }
}

/// A guarded range read: the snapshot serves rows while the id authorizes a
/// later guarded commit.
pub struct RangeRead {
    pub guard: u64,
    pub baseline: Sequence,
    pub snapshot: Snapshot,
}

/// Outcome of a commit that had to validate a guarded range first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GuardedOutcome {
    Committed { first: Sequence, last: Sequence },
    Conflicted { guard: u64 },
}

#[derive(Debug)]
pub(crate) struct GuardSet {
    next_guard: u64,
    limit: usize,
    guards: BTreeMap<u64, Guard>,
    history: VecDeque<HistoryBatch>,
    history_operations: usize,
    history_limit: usize,
}

impl GuardSet {
    pub(crate) fn new(limit: usize) -> Self {
        Self::with_history_limit(limit, MAX_HISTORY_OPERATIONS)
    }

    fn with_history_limit(limit: usize, history_limit: usize) -> Self {
        Self {
            next_guard: 1,
            limit,
            guards: BTreeMap::new(),
            history: VecDeque::new(),
            history_operations: 0,
            history_limit,
        }
    }

    pub(crate) fn open(&mut self, bounds: Bounds, baseline: Sequence) -> Result<u64> {
        if self.guards.len() >= self.limit {
            return Err(Error::Busy("range guard limit reached".into()));
        }
        let id = self.next_guard;
        self.next_guard = self
            .next_guard
            .checked_add(1)
            .ok_or_else(|| invalid("range guard identity exhausted"))?;
        self.guards.insert(id, Guard { bounds, baseline });
        Ok(id)
    }

    pub(crate) fn release(&mut self, guard: u64) -> Result<()> {
        self.guards
            .remove(&guard)
            .map(|_| ())
            .ok_or_else(|| Error::Stale(format!("range guard {guard} unavailable")))?;
        while self.guards.is_empty() && self.history.len() > 1 {
            self.pop_front();
        }
        Ok(())
    }

    /// Returns true when any committed batch after the guard's baseline touched
    /// its guarded range.
    pub(crate) fn conflicts(&self, guard: u64) -> Result<bool> {
        let guard = self
            .guards
            .get(&guard)
            .ok_or_else(|| Error::Stale(format!("range guard {guard} unavailable")))?;
        for batch in &self.history {
            if batch.stamp.last <= guard.baseline {
                continue;
            }
            if batch
                .operations
                .iter()
                .any(|operation| guard.conflicts(operation))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Pre-flight capacity check performed before a WAL frame is appended.
    /// Returning here means nothing was durably written, so the database stays
    /// writable and the caller can release a guard and retry.
    pub(crate) fn can_record(&self, operations: usize) -> Result<()> {
        if !self.guards.is_empty()
            && self.history_operations.saturating_add(operations) > self.history_limit
        {
            return Err(Error::Busy(
                "conflict history limit reached while range guards are open; release a guard and retry".into(),
            ));
        }
        Ok(())
    }

    /// Retains a committed batch for future conflict checks. A failed append
    /// never reaches this path, so rejected requests leave no sequence trace.
    pub(crate) fn record(&mut self, stamp: Stamp, operations: Vec<Mutation>) {
        self.history_operations = self.history_operations.saturating_add(operations.len());
        self.history.push_back(HistoryBatch { stamp, operations });
        if self.guards.is_empty() {
            // No outstanding baseline can observe older batches.
            while self.history.len() > 1 {
                self.pop_front();
            }
        }
    }

    fn pop_front(&mut self) {
        if let Some(batch) = self.history.pop_front() {
            self.history_operations = self
                .history_operations
                .saturating_sub(batch.operations.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::Bounds;

    fn bounds(start: &[u8], end: &[u8]) -> Bounds {
        Bounds::new(Some(start.to_vec()), Some(end.to_vec())).unwrap()
    }

    fn stamp(first: u64, last: u64) -> Stamp {
        Stamp { first, last }
    }

    #[test]
    fn point_and_range_conflicts_follow_half_open_bounds() {
        let mut guards = GuardSet::new(4);
        let guard = guards.open(bounds(b"a", b"m"), 0).unwrap();

        // Key at the excluded upper endpoint is outside; lower endpoint is inside.
        assert!(!guards.conflicts(guard).unwrap());
        guards.record(stamp(1, 1), vec![Mutation::Put(b"m".to_vec(), vec![1])]);
        assert!(!guards.conflicts(guard).unwrap());
        guards.record(stamp(2, 2), vec![Mutation::Put(b"a".to_vec(), vec![1])]);
        assert!(guards.conflicts(guard).unwrap());
    }

    #[test]
    fn crossing_range_delete_conflicts_but_adjacent_span_does_not() {
        let mut guards = GuardSet::new(4);
        let guard = guards.open(bounds(b"c", b"e"), 0).unwrap();

        // Delete ending exactly at the lower endpoint does not intersect.
        guards.record(
            stamp(1, 1),
            vec![Mutation::DeleteRange(b"a".to_vec(), b"c".to_vec())],
        );
        assert!(!guards.conflicts(guard).unwrap());

        // Delete starting outside and crossing in does intersect.
        guards.record(
            stamp(2, 2),
            vec![Mutation::DeleteRange(b"b".to_vec(), b"d".to_vec())],
        );
        assert!(guards.conflicts(guard).unwrap());
    }

    #[test]
    fn insert_then_delete_still_marks_a_conflict() {
        let mut guards = GuardSet::new(4);
        let guard = guards.open(bounds(b"a", b"z"), 0).unwrap();
        guards.record(stamp(1, 1), vec![Mutation::Put(b"m".to_vec(), vec![9])]);
        guards.record(stamp(2, 2), vec![Mutation::Delete(b"m".to_vec())]);
        assert!(guards.conflicts(guard).unwrap());
    }

    #[test]
    fn capacity_refusal_is_retryable_after_release_and_keeps_history() {
        // Only three retained operations fit while a guard stays open.
        let mut guards = GuardSet::with_history_limit(2, 3);
        let guard = guards.open(bounds(b"a", b"z"), 0).unwrap();

        guards.record(stamp(1, 1), vec![Mutation::Put(b"a".to_vec(), vec![])]);
        guards.record(
            stamp(2, 2),
            vec![
                Mutation::Put(b"b".to_vec(), vec![]),
                Mutation::Put(b"c".to_vec(), vec![]),
            ],
        );
        // One more operation would exceed the window; the pre-flight refuses.
        assert!(matches!(guards.can_record(1), Err(Error::Busy(_))));

        // Releasing the guard drains history back to the newest batch, after
        // which recording the same size succeeds again.
        guards.release(guard).unwrap();
        assert_eq!(guards.history.len(), 1);
        guards.record(stamp(3, 3), vec![Mutation::Put(b"d".to_vec(), vec![])]);
        assert_eq!(guards.history.len(), 1);
    }

    #[test]
    fn batches_at_or_below_baseline_are_not_conflicts() {
        let mut guards = GuardSet::new(4);
        let guard = guards.open(bounds(b"a", b"z"), 5).unwrap();
        guards.record(stamp(4, 5), vec![Mutation::Put(b"a".to_vec(), vec![])]);
        assert!(!guards.conflicts(guard).unwrap());
        guards.record(stamp(6, 6), vec![Mutation::Put(b"a".to_vec(), vec![])]);
        assert!(guards.conflicts(guard).unwrap());
    }

    #[test]
    fn unknown_and_released_guards_are_stale() {
        let mut guards = GuardSet::new(2);
        let guard = guards.open(bounds(b"a", b"z"), 0).unwrap();
        assert!(matches!(guards.conflicts(guard + 99), Err(Error::Stale(_))));
        guards.release(guard).unwrap();
        assert!(matches!(guards.conflicts(guard), Err(Error::Stale(_))));
        assert!(matches!(guards.release(guard), Err(Error::Stale(_))));
    }
}
