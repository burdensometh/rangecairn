use std::fs::File;
use std::path::Path;

use crate::mem::{Mutation, Sequence, Stamp};
use crate::{corrupt, invalid, Result};

use super::{replay, NAME};

const MAX_TIMELINE_ROWS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalTimeline {
    pub sequence: Sequence,
    pub durable_floor: Sequence,
    pub verified_bytes: u64,
    pub next: Option<Sequence>,
    pub batches: Vec<WalBatch>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalBatch {
    pub first: Sequence,
    pub last: Sequence,
    pub offset: u64,
    pub bytes: u64,
    pub flushed: bool,
    pub puts: usize,
    pub deletes: usize,
    pub ranges: usize,
}

pub(super) fn list(
    root: &Path,
    after: Sequence,
    limit: usize,
    floor: Sequence,
    high: Sequence,
) -> Result<WalTimeline> {
    if limit == 0 || limit > MAX_TIMELINE_ROWS {
        return Err(invalid("timeline limit must be 1 through 4096"));
    }
    if after > high {
        return Err(invalid("timeline start exceeds the latest committed sequence"));
    }
    let mut file = File::open(root.join(NAME))?;
    let mut batches = Vec::new();
    let mut more = false;
    let report = replay::read_events(&mut file, 0, |stamp, operations, offset, bytes| {
        if stamp.first <= floor && floor < stamp.last {
            return Err(corrupt("manifest floor bisects a committed WAL batch"));
        }
        if stamp.last > after {
            if batches.len() < limit {
                batches.push(summarize(stamp, &operations, offset, bytes, floor));
            } else {
                more = true;
            }
        }
        Ok(())
    })?;
    if report.high != high || report.discarded_bytes != 0 {
        return Err(corrupt("WAL timeline does not match the published writer state"));
    }
    let next = if more { batches.last().map(|batch| batch.last) } else { None };
    Ok(WalTimeline {
        sequence: high,
        durable_floor: floor,
        verified_bytes: report.valid_bytes,
        next,
        batches,
    })
}

fn summarize(stamp: Stamp, operations: &[Mutation], offset: u64, bytes: u64, floor: Sequence) -> WalBatch {
    let mut batch = WalBatch {
        first: stamp.first,
        last: stamp.last,
        offset,
        bytes,
        flushed: stamp.last <= floor,
        puts: 0,
        deletes: 0,
        ranges: 0,
    };
    for operation in operations {
        match operation {
            Mutation::Put(_, _) => batch.puts += 1,
            Mutation::Delete(_) => batch.deletes += 1,
            Mutation::DeleteRange(_, _) => batch.ranges += 1,
        }
    }
    batch
}
