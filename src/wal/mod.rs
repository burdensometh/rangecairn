mod frames;
mod replay;
mod timeline;

pub use timeline::{WalBatch, WalTimeline};

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use crate::engine::{FaultPoint, Observer};
use crate::mem::{Mutation, Sequence, Stamp};
use crate::{invalid, Result};

pub use replay::ReplayReport;

const NAME: &str = "ACTIVE.wal";
const FILE_HEADER: &[u8; 16] = b"RCAIRN-WAL\x01\0\0\0\0\0";

pub(crate) struct Wal {
    file: File,
    high: Sequence,
    end: u64,
}

impl Wal {
    pub(crate) fn initialize(dir: &Path) -> Result<()> {
        let path = dir.join(NAME);
        if path.exists() {
            return Ok(());
        }
        let staged = dir.join("ACTIVE.wal.init");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&staged)?;
        file.write_all(FILE_HEADER)?;
        file.sync_all()?;
        fs::rename(staged, path)?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }

    pub(crate) fn open(
        dir: &Path,
        durable_floor: Sequence,
        apply: impl FnMut(Stamp, Vec<Mutation>) -> Result<()>,
    ) -> Result<(Self, ReplayReport)> {
        let mut file = OpenOptions::new().read(true).write(true).open(dir.join(NAME))?;
        let report = replay::read(&mut file, durable_floor, apply)?;
        if report.discarded_bytes > 0 {
            file.set_len(report.valid_bytes)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(report.valid_bytes))?;
        let wal = Self {
            file,
            high: report.high,
            end: report.valid_bytes,
        };
        Ok((wal, report))
    }

    pub(crate) fn append(
        &mut self,
        operations: &[Mutation],
        observer: &Observer,
    ) -> Result<Stamp> {
        let stamp = Stamp::next(self.high, operations.len())?;
        let frame = frames::PreparedFrame::new(stamp, operations)?;
        let frame_size = frame.len() as u64;
        let next_end = self
            .end
            .checked_add(frame_size)
            .ok_or_else(|| invalid("WAL position exhausted"))?;

        if observer.active() {
            let (first, final_part) = frame.payload.split_at(frame.payload.len() / 2);
            self.file.write_all(&frame.header)?;
            self.file.write_all(first)?;
            observer.notify(FaultPoint::WalPartialFrame)?;
            self.file.write_all(final_part)?;
        } else {
            self.file.write_all(&frame.header)?;
            self.file.write_all(&frame.payload)?;
        }
        observer.notify(FaultPoint::WalPrepared)?;
        self.file.write_all(&frame.footer)?;
        self.file.sync_data()?;
        observer.notify(FaultPoint::WalSynced)?;
        self.high = stamp.last;
        self.end = next_end;
        Ok(stamp)
    }

    /// Inspect at most `valid_bytes` of the WAL. The open writer uses this to
    /// ignore a torn final frame it has logically trimmed but not yet removed
    /// from the physical file.
    pub(crate) fn inspect_bounded(
        dir: &Path,
        valid_bytes: Option<u64>,
        apply: impl FnMut(Stamp, Vec<Mutation>) -> Result<()>,
    ) -> Result<ReplayReport> {
        let mut file = File::open(dir.join(NAME))?;
        replay::read_bounded(&mut file, 0, valid_bytes, apply)
    }

    pub(crate) fn validate(operations: &[Mutation]) -> Result<()> {
        frames::validate_operations(operations).map(|_| ())
    }

    pub(crate) fn timeline(
        dir: &Path,
        after: Sequence,
        limit: usize,
        floor: Sequence,
        high: Sequence,
    ) -> Result<WalTimeline> {
        timeline::list(dir, after, limit, floor, high)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.end
    }
}
