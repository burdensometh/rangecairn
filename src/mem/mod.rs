pub(crate) mod binary;
mod records;
mod state;

pub use records::{Bounds, Direction, Key, Mutation, Row, Sequence, Value};
pub(crate) use records::{Interval, Point, Record, Stamp, Version, MAX_KEY, MAX_VALUE};
pub(crate) use state::{Frozen, Memtable};

pub(crate) const MAX_BATCH_OPERATIONS: usize = 16_384;
pub(crate) const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
