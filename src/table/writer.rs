use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::mem::binary::checksum;
use crate::mem::{Frozen, Interval, Key, Point, Sequence};
use crate::{invalid, Result};
use super::block::{self, Entry};
use super::format::{valid_block_size, Footer, Header, Index, FOOTER_BYTES};
use super::{path, staged_name, Table, LEVELS};

#[derive(Clone, Copy)]
pub(crate) struct BuildOptions {
    pub(crate) block_target: usize,
}

impl BuildOptions {
    pub(crate) fn validate(self) -> Result<()> {
        if !valid_block_size(self.block_target) {
            return Err(invalid("SST block target must be from 512 bytes to 1 MiB"));
        }
        Ok(())
    }
}

pub(crate) fn build(
    dir: &Path,
    id: u64,
    level: u8,
    records: &Frozen,
    options: BuildOptions,
) -> Result<Table> {
    options.validate()?;
    if id == 0 || level >= LEVELS || records.empty() {
        return Err(invalid("invalid empty SST, level or identity"));
    }
    validate_order(&records.points)?;
    validate_order(&records.intervals)?;
    let staged = dir.join(staged_name(id));
    let live = path(dir, id);
    if live.exists() {
        return Err(invalid(format!("table {id} already exists")));
    }
    let file = OpenOptions::new().write(true).create_new(true).open(&staged)?;
    let result = write(file, id, level, records, options);
    if result.is_err() {
        let _ = fs::remove_file(&staged);
        result?;
    }

    if let Err(error) = fs::rename(&staged, &live) {
        let _ = fs::remove_file(&staged);
        return Err(error.into());
    }

    match Table::open(&live) {
        Ok(table) => Ok(table),
        Err(error) => {
            let _ = fs::remove_file(live);
            Err(error)
        }
    }
}

fn validate_order<T: Entry>(entries: &[T]) -> Result<()> {
    for pair in entries.windows(2) {
        if !T::compare(&pair[0], &pair[1]).is_lt() {
            return Err(invalid("unsorted or duplicate SST input records"));
        }
    }
    Ok(())
}

fn write(
    mut file: File,
    id: u64,
    level: u8,
    records: &Frozen,
    options: BuildOptions,
) -> Result<()> {
    let header = Header {
        id,
        level,
        block_target: options.block_target,
    }
    .encode();
    file.write_all(&header)?;
    let mut writer = Blocks {
        position: header.len() as u64,
        target: options.block_target,
        index: Index::new(),
        file,
    };
    writer.write(&records.points)?;
    writer.write(&records.intervals)?;
    writer.finish()
}

/// Incremental table builder used by compaction so that an output table can be
/// produced one record at a time without materializing the whole merge first.
/// Records are staged into a block buffer whose target is the configured block
/// size; only one block of input and one block of output are resident at once.
pub(crate) struct Writer {
    file: File,
    staged: PathBuf,
    live: PathBuf,
    position: u64,
    target: usize,
    index: Index,
    pending_points: Vec<Point>,
    pending_intervals: Vec<Interval>,
    pending_bytes: usize,
    last_point: Option<(Key, Sequence)>,
    last_interval: Option<Interval>,
    seen_interval: bool,
    finished: bool,
}

impl Writer {
    pub(crate) fn create(
        dir: &Path,
        id: u64,
        level: u8,
        options: BuildOptions,
    ) -> Result<Self> {
        options.validate()?;
        if id == 0 || level >= LEVELS {
            return Err(invalid("invalid empty SST, level or identity"));
        }
        let staged = dir.join(staged_name(id));
        let live = path(dir, id);
        if live.exists() {
            return Err(invalid(format!("table {id} already exists")));
        }
        let mut file = OpenOptions::new().write(true).create_new(true).open(&staged)?;
        let header = Header {
            id,
            level,
            block_target: options.block_target,
        }
        .encode();
        file.write_all(&header)?;
        Ok(Self {
            file,
            staged,
            live,
            position: header.len() as u64,
            target: options.block_target,
            index: Index::new(),
            pending_points: Vec::new(),
            pending_intervals: Vec::new(),
            pending_bytes: 9,
            last_point: None,
            last_interval: None,
            seen_interval: false,
            finished: false,
        })
    }

    pub(crate) fn push_point(&mut self, point: Point) -> Result<()> {
        if self.seen_interval {
            return Err(invalid("point record after an interval record"));
        }
        if let Some((previous_key, previous_seq)) = &self.last_point {
            // Matches `Point::compare`: keys ascend, then sequences descend.
            let order = previous_key
                .cmp(&point.key)
                .then_with(|| point.version.sequence.cmp(previous_seq));
            if !order.is_lt() {
                return Err(invalid("unsorted or duplicate SST input records"));
            }
        }
        let len = point.bytes();
        if !self.pending_points.is_empty() && self.pending_bytes + len > self.target {
            self.flush_points()?;
        }
        self.pending_bytes += len;
        self.last_point = Some((point.key.clone(), point.version.sequence));
        self.pending_points.push(point);
        Ok(())
    }

    pub(crate) fn push_interval(&mut self, interval: Interval) -> Result<()> {
        if !self.seen_interval {
            self.flush_points()?;
            self.seen_interval = true;
        }
        if let Some(previous) = &self.last_interval {
            if !Interval::compare(previous, &interval).is_lt() {
                return Err(invalid("unsorted or duplicate SST input records"));
            }
        }
        let len = interval.bytes();
        if !self.pending_intervals.is_empty() && self.pending_bytes + len > self.target {
            self.flush_intervals()?;
        }
        self.pending_bytes += len;
        self.last_interval = Some(interval.clone());
        self.pending_intervals.push(interval);
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Option<Table>> {
        self.flush_points()?;
        self.flush_intervals()?;
        if self.index.points.is_empty() && self.index.intervals.is_empty() {
            self.finished = true;
            let _ = fs::remove_file(&self.staged);
            return Ok(None);
        }
        let index = self.index.encode()?;
        let footer = Footer {
            index_at: self.position,
            bytes: self.position + index.len() as u64 + FOOTER_BYTES as u64,
            index_crc: checksum(&index),
        };
        self.file.write_all(&index)?;
        self.file.write_all(&footer.encode())?;
        self.file.sync_all()?;
        fs::rename(&self.staged, &self.live)?;
        self.finished = true;
        match Table::open(&self.live) {
            Ok(table) => Ok(Some(table)),
            Err(error) => {
                let _ = fs::remove_file(&self.live);
                Err(error)
            }
        }
    }

    fn flush_points(&mut self) -> Result<()> {
        if self.pending_points.is_empty() {
            return Ok(());
        }
        let points = std::mem::take(&mut self.pending_points);
        self.write_block(&points)?;
        self.pending_bytes = 9;
        Ok(())
    }

    fn flush_intervals(&mut self) -> Result<()> {
        if self.pending_intervals.is_empty() {
            return Ok(());
        }
        let intervals = std::mem::take(&mut self.pending_intervals);
        self.write_block(&intervals)?;
        self.pending_bytes = 9;
        Ok(())
    }

    fn write_block<T: Entry>(&mut self, rows: &[T]) -> Result<()> {
        let (bytes, entry) = block::pack(rows, self.position)?;
        self.file.write_all(&bytes)?;
        self.position += bytes.len() as u64;
        self.index.insert(entry);
        Ok(())
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        if !self.finished {
            let _ = fs::remove_file(&self.staged);
        }
    }
}

struct Blocks {
    position: u64,
    target: usize,
    index: Index,
    file: File,
}

impl Blocks {
    fn write<T: Entry>(&mut self, rows: &[T]) -> Result<()> {
        let mut start = 0;
        let mut bytes = 9;
        for (index, entry) in rows.iter().enumerate() {
            let len = entry.bytes();
            if index > start && bytes + len > self.target {
                self.block(&rows[start..index])?;
                start = index;
                bytes = 9;
            }
            bytes += len;
        }
        if start < rows.len() {
            self.block(&rows[start..])?;
        }
        Ok(())
    }

    fn block<T: Entry>(&mut self, rows: &[T]) -> Result<()> {
        let (bytes, entry) = block::pack(rows, self.position)?;
        self.file.write_all(&bytes)?;
        self.position += bytes.len() as u64;
        self.index.insert(entry);
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        let index = self.index.encode()?;
        let footer = Footer {
            index_at: self.position,
            bytes: self.position + index.len() as u64 + FOOTER_BYTES as u64,
            index_crc: checksum(&index),
        };
        self.file.write_all(&index)?;
        self.file.write_all(&footer.encode())?;
        self.file.sync_all()?;
        Ok(())
    }
}
