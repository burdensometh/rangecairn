use crate::mem::{Bounds, Direction, Key, Row, MAX_KEY};
use crate::{invalid, Result};

use super::Snapshot;

/// Upper bound on the number of changed keys a single page may return.
pub const MAX_DIFF_CHANGES: usize = 100_000;

/// Visible keys pulled per underlying scan. `Snapshot::scan` materialises the
/// whole window before it truncates, so this matches its own row ceiling: a
/// page therefore costs one scan over the keys it must inspect, the same order
/// as a paging `scan` call, rather than re-reading the window many times.
const KEY_CHUNK: usize = super::MAX_SCAN_ROWS;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    /// The key is absent from the older snapshot and present in the newer one.
    Added,
    /// The key is present in both snapshots with different visible values.
    Modified,
    /// The key is present in the older snapshot and absent from the newer one.
    Deleted,
}

impl ChangeKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Modified => "modified",
            Self::Deleted => "deleted",
        }
    }
}

/// One key whose visible value differs between two snapshots.
///
/// `old` is the row exactly as it is visible in the older snapshot and `new`
/// the row exactly as it is visible in the newer snapshot. An absent key is
/// `None`; an empty value is a row with empty bytes. Value equality is decided
/// on the value bytes alone, so a delete followed by a rewrite of the same
/// value is not a change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub kind: ChangeKind,
    pub key: Key,
    pub old: Option<Row>,
    pub new: Option<Row>,
}

/// A page of changes over a fixed pair of snapshots.
///
/// `next` is the cursor to feed back as `after` for the following page. It is
/// exclusive: the next page considers only keys strictly greater than it. It
/// is `None` once the bounded key space has been exhausted. `more` is true
/// when the page stopped because it reached `limit` and further changes remain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiffPage {
    pub changes: Vec<Change>,
    pub next: Option<Key>,
    pub more: bool,
}

impl Snapshot {
    /// Enumerate keys inside `bounds` whose visible value differs between
    /// `self` (the older snapshot) and `other` (the newer snapshot).
    ///
    /// Both snapshots are immutable views, so every page computed against the
    /// same pair stays identical even while the database keeps committing or
    /// compacting. Paging feeds `DiffPage::next` back as `after`; concatenated
    /// pages report each changed key exactly once, in key order.
    ///
    /// `bounds.start` is inclusive and `bounds.end` exclusive. `after` is an
    /// exclusive lower cursor, so the first page uses `after = None`.
    pub fn diff(
        &self,
        other: &Snapshot,
        bounds: &Bounds,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<DiffPage> {
        bounds.validate()?;
        if limit == 0 || limit > MAX_DIFF_CHANGES {
            return Err(invalid(format!(
                "diff limit must be 1 through {MAX_DIFF_CHANGES}"
            )));
        }
        if let Some(after) = after {
            if after.len() > MAX_KEY {
                return Err(invalid("diff cursor exceeds 1024 bytes"));
            }
        }

        // The candidate keys are the union of keys *visible* in either
        // snapshot. A key hidden in a snapshot (by a tombstone or a covering
        // range deletion) is absent there; if it is visible on the other side
        // that side lists it and the change is detected, so a key invisible in
        // both snapshots — never a change — need not be visited.
        //
        // The cursor only moves forward, so enumeration starts at the later of
        // the interval's lower bound and the cursor. Where the cursor is the
        // effective lower bound it is exclusive; the reader drops the boundary
        // key that the inclusive scan reports first.
        let cursor = after.map(<[u8]>::to_vec);
        let (start, exclusive) = match (&bounds.start, &cursor) {
            // The cursor wins when it is the later (or equal) lower bound, and
            // always excludes itself. A strictly higher interval bound is
            // inclusive.
            (Some(bound), Some(cursor)) if bound <= cursor => (Some(cursor.clone()), true),
            (Some(bound), _) => (Some(bound.clone()), false),
            (None, Some(cursor)) => (Some(cursor.clone()), true),
            (None, None) => (None, false),
        };
        if let (Some(start), Some(end)) = (&start, &bounds.end) {
            if start >= end {
                return Ok(DiffPage { changes: Vec::new(), next: None, more: false });
            }
        }

        let old_reader = RowReader::new(self, start.clone(), bounds.end.clone(), exclusive);
        let newer_reader = RowReader::new(other, start, bounds.end.clone(), exclusive);
        let mut candidates = Merge::new(old_reader, newer_reader);

        let mut changes = Vec::new();
        while let Some((old, new)) = candidates.next()? {
            let key = match (&old, &new) {
                (Some(old), _) => old.key.clone(),
                (None, Some(new)) => new.key.clone(),
                (None, None) => continue,
            };
            let kind = match (&old, &new) {
                // Same visible bytes are not a change even if the underlying
                // sequence advanced (a delete then rewrite of the same value).
                (Some(old), Some(new)) if old.value == new.value => continue,
                (Some(_), Some(_)) => ChangeKind::Modified,
                (Some(_), None) => ChangeKind::Deleted,
                (None, Some(_)) => ChangeKind::Added,
                (None, None) => continue,
            };
            let cursor = key.clone();
            changes.push(Change { kind, key, old, new });
            if changes.len() == limit {
                // Only claim more work when a later key really does differ; an
                // unchanged tail must not force a pointless extra page.
                let mut more = false;
                while let Some((old, new)) = candidates.next()? {
                    if differs(&old, &new) {
                        more = true;
                        break;
                    }
                }
                return Ok(DiffPage {
                    changes,
                    next: more.then_some(cursor),
                    more,
                });
            }
        }
        Ok(DiffPage { changes, next: None, more: false })
    }
}

/// Whether the two visible rows (either may be absent) represent a change.
fn differs(old: &Option<Row>, new: &Option<Row>) -> bool {
    match (old, new) {
        (None, None) => false,
        (Some(old), Some(new)) => old.value != new.value,
        _ => true,
    }
}

/// Streams one snapshot's visible rows in ascending key order, in bounded
/// chunks. It uses `scan`, which yields exactly the visible rows — a point
/// hidden by a covering range deletion or that is merely a tombstone is
/// skipped — so the row for each key is the value that snapshot reports.
struct RowReader<'a> {
    snapshot: &'a Snapshot,
    start: Option<Key>,
    end: Option<Key>,
    buffer: Vec<Row>,
    at: usize,
    skip_first: bool,
    exhausted: bool,
}

impl<'a> RowReader<'a> {
    fn new(snapshot: &'a Snapshot, start: Option<Key>, end: Option<Key>, skip_first: bool) -> Self {
        Self {
            snapshot,
            start,
            end,
            buffer: Vec::new(),
            at: 0,
            skip_first,
            exhausted: false,
        }
    }

    fn fill(&mut self) -> Result<()> {
        while self.at >= self.buffer.len() && !self.exhausted {
            let window = Bounds::new(self.start.clone(), self.end.clone())?;
            if window.empty() {
                self.exhausted = true;
                break;
            }
            let page = self.snapshot.scan(&window, Direction::Forward, KEY_CHUNK)?;
            let mut rows = page.rows;
            if self.skip_first && rows.first().map(|row| row.key.as_slice()) == self.start.as_deref() {
                rows.remove(0);
            }
            if rows.is_empty() {
                self.exhausted = true;
                break;
            }
            self.start = rows.last().map(|row| row.key.clone());
            // The next chunk re-includes its lower bound; drop that repeat.
            self.skip_first = true;
            self.buffer = rows;
            self.at = 0;
            if !page.more {
                // No visible rows lie past this chunk.
                self.exhausted = true;
            }
        }
        Ok(())
    }
}

impl<'a> Iterator for RowReader<'a> {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Err(error) = self.fill() {
            self.exhausted = true;
            return Some(Err(error));
        }
        let row = self.buffer.get(self.at).cloned()?;
        self.at += 1;
        Some(Ok(row))
    }
}

/// Merges two ascending, duplicate-free visible-row streams into one stream of
/// `(older, newer)` pairs, advancing each side only as far as needed.
struct Merge<'a, 'b> {
    left: RowReader<'a>,
    right: RowReader<'b>,
    left_next: Option<Row>,
    right_next: Option<Row>,
    left_done: bool,
    right_done: bool,
}

impl<'a, 'b> Merge<'a, 'b> {
    fn new(left: RowReader<'a>, right: RowReader<'b>) -> Self {
        Self {
            left,
            right,
            left_next: None,
            right_next: None,
            left_done: false,
            right_done: false,
        }
    }

    fn load(&mut self) -> Result<()> {
        if !self.left_done && self.left_next.is_none() {
            match self.left.next() {
                Some(Ok(row)) => self.left_next = Some(row),
                Some(Err(error)) => return Err(error),
                None => self.left_done = true,
            }
        }
        if !self.right_done && self.right_next.is_none() {
            match self.right.next() {
                Some(Ok(row)) => self.right_next = Some(row),
                Some(Err(error)) => return Err(error),
                None => self.right_done = true,
            }
        }
        Ok(())
    }

    fn next(&mut self) -> Result<Option<(Option<Row>, Option<Row>)>> {
        self.load()?;
        let key = match (&self.left_next, &self.right_next) {
            (None, None) => return Ok(None),
            (Some(row), None) | (None, Some(row)) => row.key.clone(),
            (Some(left), Some(right)) => left.key.as_slice().min(right.key.as_slice()).to_vec(),
        };
        // Consume only the side(s) sitting on this key; any buffered row above
        // it stays in place for the next step.
        let left = if self.left_next.as_ref().is_some_and(|row| row.key == key) {
            self.left_next.take()
        } else {
            None
        };
        let right = if self.right_next.as_ref().is_some_and(|row| row.key == key) {
            self.right_next.take()
        } else {
            None
        };
        Ok(Some((left, right)))
    }
}
