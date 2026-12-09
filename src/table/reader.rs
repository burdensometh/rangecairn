use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::mem::{Bounds, Frozen, Interval, Point, Sequence, Version};
use crate::{corrupt, Result};

use super::block::{self, Entry};
use super::format::{Footer, Header, Index, IndexEntry, FOOTER_BYTES, HEADER_BYTES};
use super::TableMeta;

#[derive(Debug)]
pub(crate) struct Table {
    meta: TableMeta,
    index: Index,
    interval_prefix_max: Vec<usize>,
    file: File,
    block_reads: AtomicU64,
}

impl Table {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        if len < (HEADER_BYTES + FOOTER_BYTES) as u64 {
            return Err(corrupt(format!("SST {} missing header/footer", path.display())));
        }
        let mut header = [0; HEADER_BYTES];
        file.read_exact_at(&mut header, 0)?;
        let header = Header::decode(&header)?;
        let mut footer = [0; FOOTER_BYTES];
        file.read_exact_at(&mut footer, len - FOOTER_BYTES as u64)?;
        let footer = Footer::decode(&footer, len)?;
        let mut bytes = vec![0; footer.index_len()?];
        file.read_exact_at(&mut bytes, footer.index_at)?;
        let index = Index::decode(&bytes, &footer)?;
        let meta = index.summarize(&header, &footer)?;
        let interval_prefix_max = prefix_max_end(&index.intervals);
        Ok(Self {
            meta,
            index,
            interval_prefix_max,
            file,
            block_reads: AtomicU64::new(0),
        })
    }

    pub(crate) fn meta(&self) -> &TableMeta {
        &self.meta
    }

    pub(crate) fn block_reads(&self) -> u64 {
        self.block_reads.load(Ordering::Relaxed)
    }

    pub(crate) fn point(&self, key: &[u8], cutoff: Sequence) -> Result<Option<Version>> {
        if self.meta.first_seq > cutoff || !self.meta.span.contains(key) {
            return Ok(None);
        }
        let first = self.index.points.partition_point(|entry| entry.span.last.as_slice() < key);
        let mut newest = None;
        for entry in self.index.points[first..]
            .iter()
            .take_while(|entry| entry.span.first.as_slice() <= key)
        {
            if entry.first_seq > cutoff {
                continue;
            }
            let rows = self.read::<Point>(entry)?;
            let start = rows.partition_point(|point| point.key.as_slice() < key);
            if let Some(point) = rows
                .into_iter()
                .skip(start)
                .take_while(|point| point.key.as_slice() == key)
                .find(|point| point.version.sequence <= cutoff)
            {
                choose(&mut newest, point.version)?;
            }
        }
        Ok(newest)
    }

    pub(crate) fn covering(&self, key: &[u8], cutoff: Sequence) -> Result<Option<Sequence>> {
        if self.meta.first_seq > cutoff || !self.meta.span.contains(key) {
            return Ok(None);
        }
        let end = self.index.intervals.partition_point(|entry| entry.span.first.as_slice() <= key);
        let first = self.interval_start(key);
        let mut best = None;
        for entry in self.index.intervals.iter().take(end).skip(first) {
            if entry.first_seq > cutoff || !entry.span.contains(key) {
                continue;
            }
            for range in self.read::<Interval>(entry)? {
                if range.sequence <= cutoff && range.covers(key) {
                    best = best.max(Some(range.sequence));
                }
            }
        }
        Ok(best)
    }

    pub(crate) fn points(&self, bounds: &Bounds, cutoff: Sequence) -> Result<Vec<Point>> {
        if self.meta.first_seq > cutoff || !self.meta.span.intersects(bounds) {
            return Ok(Vec::new());
        }
        let start = bounds.start.as_deref().map_or(0, |key| {
            self.index.points.partition_point(|entry| entry.span.last.as_slice() < key)
        });
        let mut result = Vec::new();
        for entry in &self.index.points[start..] {
            if past_end(entry, bounds) {
                break;
            }
            if entry.first_seq <= cutoff {
                result.extend(
                    self.read::<Point>(entry)?
                        .into_iter()
                        .filter(|point| point.version.sequence <= cutoff && bounds.contains(&point.key)),
                );
            }
        }
        Ok(result)
    }

    pub(crate) fn intervals(&self, bounds: &Bounds, cutoff: Sequence) -> Result<Vec<Interval>> {
        if self.meta.first_seq > cutoff || !self.meta.span.intersects(bounds) {
            return Ok(Vec::new());
        }
        let first = bounds.start.as_deref().map_or(0, |key| self.interval_start(key));
        let mut result = Vec::new();
        for entry in &self.index.intervals[first..] {
            if past_end(entry, bounds) {
                break;
            }
            if entry.first_seq <= cutoff && entry.span.intersects(bounds) {
                result.extend(
                    self.read::<Interval>(entry)?
                        .into_iter()
                        .filter(|range| range.sequence <= cutoff && bounds.intersects(&range.start, &range.end, false)),
                );
            }
        }
        Ok(result)
    }

    pub(crate) fn all(&self) -> Result<Frozen> {
        let mut output = Frozen::default();
        for entry in &self.index.points {
            output.points.extend(self.read::<Point>(entry)?);
        }
        for entry in &self.index.intervals {
            output.intervals.extend(self.read::<Interval>(entry)?);
        }
        ensure_order(&output.points)?;
        ensure_order(&output.intervals)?;
        Ok(output)
    }

    pub(crate) fn point_blocks(&self) -> BlockCursor<'_, Point> {
        BlockCursor::new(self, &self.index.points)
    }

    pub(crate) fn interval_blocks(&self) -> BlockCursor<'_, Interval> {
        BlockCursor::new(self, &self.index.intervals)
    }

    pub(crate) fn verify(&self) -> Result<()> {
        let mut points = None;
        for entry in &self.index.points {
            verify_block::<Point>(self, entry, &mut points)?;
        }
        let mut intervals = None;
        for entry in &self.index.intervals {
            verify_block::<Interval>(self, entry, &mut intervals)?;
        }
        Ok(())
    }

    pub(super) fn point_entries(&self) -> &[IndexEntry] {
        &self.index.points
    }

    pub(super) fn interval_entries(&self) -> &[IndexEntry] {
        &self.index.intervals
    }

    pub(super) fn interval_start(&self, key: &[u8]) -> usize {
        self.interval_prefix_max.partition_point(|&index| {
            self.index.intervals[index].span.last.as_slice() <= key
        })
    }

    pub(super) fn read<T: Entry>(&self, entry: &IndexEntry) -> Result<Vec<T>> {
        let mut bytes = vec![0; entry.len];
        self.file.read_exact_at(&mut bytes, entry.offset)?;
        self.block_reads.fetch_add(1, Ordering::Relaxed);
        block::unpack(&bytes, entry)
            .map_err(|error| corrupt(format!("SST {}: {error}", self.meta.id)))
    }
}

fn past_end(entry: &IndexEntry, bounds: &Bounds) -> bool {
    bounds.end.as_deref().is_some_and(|end| entry.span.first.as_slice() >= end)
}

fn prefix_max_end(entries: &[IndexEntry]) -> Vec<usize> {
    let mut biggest = 0;
    let mut ends = Vec::with_capacity(entries.len());
    for (index, entry) in entries.iter().enumerate() {
        if entry.span.last > entries[biggest].span.last {
            biggest = index;
        }
        ends.push(biggest);
    }
    ends
}

pub(super) fn choose(slot: &mut Option<Version>, version: Version) -> Result<()> {
    if let Some(prior) = slot.as_ref() {
        if prior.sequence == version.sequence && prior != &version {
            return Err(corrupt("conflicting versions with the same sequence"));
        }
        if prior.sequence >= version.sequence {
            return Ok(());
        }
    }
    *slot = Some(version);
    Ok(())
}

fn ensure_order<T: Entry>(rows: &[T]) -> Result<()> {
    if rows.windows(2).any(|pair| !T::compare(&pair[0], &pair[1]).is_lt()) {
        return Err(corrupt("SST entries are out of order across blocks"));
    }
    Ok(())
}

/// Reads an SST's point or interval blocks one block at a time so a merge can
/// stream records without holding an entire input table in memory.
pub(crate) struct BlockCursor<'a, T: Entry> {
    table: &'a Table,
    entries: &'a [IndexEntry],
    next: usize,
    rows: Vec<T>,
    at: usize,
}

impl<'a, T: Entry + Clone> BlockCursor<'a, T> {
    fn new(table: &'a Table, entries: &'a [IndexEntry]) -> Self {
        Self {
            table,
            entries,
            next: 0,
            rows: Vec::new(),
            at: 0,
        }
    }

    /// Ensures a record is buffered, loading the next block if necessary.
    /// Returns whether a record is available.
    pub(crate) fn ensure(&mut self) -> Result<bool> {
        while self.at == self.rows.len() {
            if self.next == self.entries.len() {
                return Ok(false);
            }
            let entry = &self.entries[self.next];
            self.next += 1;
            self.rows = self.table.read::<T>(entry)?;
            self.at = 0;
        }
        Ok(true)
    }

    /// Returns the current buffered record without advancing.
    pub(crate) fn current(&self) -> Option<&T> {
        self.rows.get(self.at)
    }

    /// Moves the current record out and advances to the next one.
    pub(crate) fn take(&mut self) -> Result<Option<T>> {
        if self.ensure()? {
            let value = self.rows[self.at].clone();
            self.at += 1;
            Ok(Some(value))
        } else {
            Ok(None)
        }
    }
}

fn verify_block<T: Entry>(
    table: &Table,
    entry: &IndexEntry,
    previous: &mut Option<T>,
) -> Result<()> {
    let mut decoded = table.read::<T>(entry)?;
    let first = decoded.first().ok_or_else(|| corrupt("SST block is empty"))?;
    if previous.as_ref().is_some_and(|row| !T::compare(row, first).is_lt()) {
        return Err(corrupt("SST entries are out of order across blocks"));
    }
    *previous = decoded.pop();
    Ok(())
}
