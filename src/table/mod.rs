mod block;
mod format;
mod lookup;
mod reader;
mod writer;

use std::cmp::Ordering;
use std::path::{Path, PathBuf};

use crate::mem::{Bounds, Key, Sequence};

pub(crate) use reader::{BlockCursor, Table};
pub(crate) use writer::{build, BuildOptions, Writer};

pub(crate) const LEVELS: u8 = 3;
pub(crate) const MAX_TABLES: usize = 16_384;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub(crate) first: Key,
    pub(crate) last: Key,
    pub(crate) includes_last: bool,
}

impl Span {
    pub(crate) fn point(first: Key, last: Key) -> Self {
        Self {
            first,
            last,
            includes_last: true,
        }
    }

    pub(crate) fn range(first: Key, end: Key) -> Self {
        Self {
            first,
            last: end,
            includes_last: false,
        }
    }

    pub(crate) fn overlaps(&self, other: &Self) -> bool {
        !self.before(other) && !other.before(self)
    }

    pub(crate) fn before(&self, other: &Self) -> bool {
        match self.last.cmp(&other.first) {
            Ordering::Less => true,
            Ordering::Equal => !self.includes_last,
            Ordering::Greater => false,
        }
    }

    pub(crate) fn extend(&mut self, other: &Self) {
        if other.first < self.first {
            self.first.clone_from(&other.first);
        }

        match other.last.cmp(&self.last) {
            Ordering::Greater => {
                self.last.clone_from(&other.last);
                self.includes_last = other.includes_last;
            }
            Ordering::Equal => self.includes_last |= other.includes_last,
            Ordering::Less => {}
        }
    }

    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        self.first.as_slice() <= key
            && (self.last.as_slice() > key
                || (self.last.as_slice() == key && self.includes_last))
    }

    pub(crate) fn intersects(&self, bounds: &Bounds) -> bool {
        bounds.intersects(&self.first, &self.last, self.includes_last)
    }

    pub(crate) fn valid(&self) -> bool {
        self.first < self.last || (self.first == self.last && self.includes_last)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableMeta {
    pub(crate) id: u64,
    pub(crate) level: u8,
    pub(crate) span: Span,
    pub(crate) first_seq: Sequence,
    pub(crate) last_seq: Sequence,
    pub(crate) point_count: u64,
    pub(crate) range_count: u64,
    pub(crate) bytes: u64,
    pub(crate) fingerprint: u32,
}

pub(crate) fn name(id: u64) -> String {
    format!("table-{id:020}.sst")
}

pub(crate) fn staged_name(id: u64) -> String {
    format!("{}.building", name(id))
}

pub(crate) fn id_from_name(name: &str) -> Option<(u64, bool)> {
    let (name, staging) = name
        .strip_suffix(".building")
        .map_or((name, false), |name| (name, true));
    let digits = name.strip_prefix("table-")?.strip_suffix(".sst")?;
    if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let id = digits.parse().ok()?;
    Some((id, staging))
}

pub(crate) fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(name(id))
}
