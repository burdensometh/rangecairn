use std::fs::File;
use std::os::unix::fs::FileExt;

use crate::mem::{Mutation, Sequence, Stamp};
use crate::{corrupt, Result};

use super::frames::{Header, FOOTER_BYTES, HEADER_BYTES};
use super::FILE_HEADER;

#[derive(Clone, Debug, Default)]
pub struct ReplayReport {
    pub high: Sequence,
    pub valid_bytes: u64,
    pub discarded_bytes: u64,
    pub skipped_batches: u64,
    pub replayed_batches: u64,
    pub replayed_operations: u64,
}

pub(crate) fn read(
    file: &mut File,
    floor: Sequence,
    mut apply: impl FnMut(Stamp, Vec<Mutation>) -> Result<()>,
) -> Result<ReplayReport> {
    read_events(file, floor, |stamp, operations, _, _| apply(stamp, operations))
}

pub(crate) fn read_bounded(
    file: &mut File,
    floor: Sequence,
    valid_bytes: Option<u64>,
    mut apply: impl FnMut(Stamp, Vec<Mutation>) -> Result<()>,
) -> Result<ReplayReport> {
    read_events_bounded(file, floor, valid_bytes, |stamp, operations, _, _| {
        apply(stamp, operations)
    })
}

pub(crate) fn read_events(
    file: &mut File,
    floor: Sequence,
    apply: impl FnMut(Stamp, Vec<Mutation>, u64, u64) -> Result<()>,
) -> Result<ReplayReport> {
    read_events_bounded(file, floor, None, apply)
}

fn read_events_bounded(
    file: &mut File,
    floor: Sequence,
    valid_bytes: Option<u64>,
    mut apply: impl FnMut(Stamp, Vec<Mutation>, u64, u64) -> Result<()>,
) -> Result<ReplayReport> {
    let physical_end = file.metadata()?.len();
    let end = valid_bytes.map_or(physical_end, |bound| bound.min(physical_end));
    check_header(file, end)?;
    let mut report = ReplayReport {
        valid_bytes: FILE_HEADER.len() as u64,
        ..ReplayReport::default()
    };

    while end - report.valid_bytes >= HEADER_BYTES as u64 {
        let offset = report.valid_bytes;
        let mut header = [0; HEADER_BYTES];
        file.read_exact_at(&mut header, offset)?;
        let header = Header::parse(&header).map_err(|err| at(offset, err))?;
        let span = (HEADER_BYTES + header.payload_bytes + FOOTER_BYTES) as u64;
        if end - offset < span {
            break;
        }
        let mut payload = vec![0; header.payload_bytes];
        file.read_exact_at(&mut payload, offset + HEADER_BYTES as u64)?;
        let mut footer = [0; FOOTER_BYTES];
        file.read_exact_at(
            &mut footer,
            offset + HEADER_BYTES as u64 + header.payload_bytes as u64,
        )?;
        header.parse_commit(&footer).map_err(|err| at(offset, err))?;
        let next = report.high.checked_add(1);
        if next != Some(header.stamp.first) {
            return Err(corrupt(format!("WAL offset {offset}: non-contiguous sequence")));
        }
        let operations = header.decode(&payload).map_err(|err| at(offset, err))?;
        if header.stamp.last <= floor {
            report.skipped_batches += 1;
        } else {
            if header.stamp.first <= floor {
                return Err(corrupt(format!(
                    "WAL offset {offset}: durable floor slices a commit"
                )));
            }
            report.replayed_operations += operations.len() as u64;
            report.replayed_batches += 1;
            apply(header.stamp, operations, offset, span)?;
        }
        report.high = header.stamp.last;
        report.valid_bytes += span;
    }
    if report.high < floor {
        return Err(corrupt("WAL ends below the durable floor"));
    }
    report.discarded_bytes = end - report.valid_bytes;
    Ok(report)
}

fn check_header(file: &mut File, end: u64) -> Result<()> {
    if end < FILE_HEADER.len() as u64 {
        return Err(corrupt("truncated WAL file header"));
    }
    let mut magic = [0; FILE_HEADER.len()];
    file.read_exact_at(&mut magic, 0)?;
    if &magic != FILE_HEADER {
        return Err(corrupt("unknown WAL file version"));
    }
    Ok(())
}

fn at(offset: u64, error: crate::Error) -> crate::Error {
    corrupt(format!("WAL frame at byte {offset}: {error}"))
}
