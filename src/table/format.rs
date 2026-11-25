use crate::mem::binary::{
    checked_payload, checksum, push_bytes, push_count, push_u32, push_u64, with_checksum, Decoder,
};
use crate::mem::{Sequence, MAX_KEY};
use crate::{corrupt, invalid, Result};

use super::{Span, TableMeta, LEVELS};

pub(crate) const HEADER_BYTES: usize = 32;
pub(crate) const FOOTER_BYTES: usize = 32;
pub(crate) const MAX_INDEX_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_BLOCK_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const MAX_BLOCKS: usize = 32_768;
const HEADER_MAGIC: &[u8; 8] = b"RCSTBL01";
const FOOTER_MAGIC: &[u8; 8] = b"RCSTEND1";
const INDEX_MAGIC: &[u8; 8] = b"RCSTIDX1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    Point,
    Interval,
}

impl Kind {
    pub(crate) fn code(self) -> u8 {
        match self {
            Self::Point => 1,
            Self::Interval => 2,
        }
    }

    fn decode(code: u8) -> Result<Self> {
        match code {
            1 => Ok(Self::Point),
            2 => Ok(Self::Interval),
            _ => Err(corrupt("unknown SST block kind")),
        }
    }
}

pub(crate) struct Header {
    pub(crate) id: u64,
    pub(crate) level: u8,
    pub(crate) block_target: usize,
}

impl Header {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_BYTES);
        out.extend_from_slice(HEADER_MAGIC);
        push_u64(&mut out, self.id);
        push_u32(&mut out, u32::from(self.level));
        push_u32(&mut out, self.block_target as u32);
        push_u32(&mut out, 0);
        with_checksum(out)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let payload = checked_payload(bytes, "SST header")?;
        let mut decoder = Decoder::new(payload, "SST header");
        decoder.expect(HEADER_MAGIC)?;
        let id = decoder.u64()?;
        let level = decoder.u32()?;
        let block_target = decoder.u32()? as usize;
        if decoder.u32()? != 0 || id == 0 || level >= u32::from(LEVELS) || !valid_block_size(block_target) {
            return Err(decoder.fail("unsupported header values"));
        }
        decoder.finish()?;
        Ok(Self {
            id,
            level: level as u8,
            block_target,
        })
    }
}

pub(crate) fn valid_block_size(target: usize) -> bool {
    (512..=1024 * 1024).contains(&target)
}

pub(crate) struct Footer {
    pub(crate) index_at: u64,
    pub(crate) bytes: u64,
    pub(crate) index_crc: u32,
}

impl Footer {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(FOOTER_BYTES);
        out.extend_from_slice(FOOTER_MAGIC);
        push_u64(&mut out, self.index_at);
        push_u64(&mut out, self.bytes);
        push_u32(&mut out, self.index_crc);
        with_checksum(out)
    }

    pub(crate) fn decode(bytes: &[u8], file_size: u64) -> Result<Self> {
        let payload = checked_payload(bytes, "SST footer")?;
        let mut decoder = Decoder::new(payload, "SST footer");
        decoder.expect(FOOTER_MAGIC)?;
        let index_at = decoder.u64()?;
        let bytes = decoder.u64()?;
        let index_crc = decoder.u32()?;
        if bytes != file_size || index_at < HEADER_BYTES as u64 || index_at > bytes - FOOTER_BYTES as u64 {
            return Err(decoder.fail("impossible index offset or size"));
        }
        decoder.finish()?;
        Ok(Self {
            index_at,
            bytes,
            index_crc,
        })
    }

    pub(crate) fn index_len(&self) -> Result<usize> {
        let length = self.bytes - FOOTER_BYTES as u64 - self.index_at;
        if length == 0 || length > MAX_INDEX_BYTES as u64 {
            return Err(corrupt("SST index outside size limits"));
        }
        Ok(length as usize)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexEntry {
    pub(crate) kind: Kind,
    pub(crate) offset: u64,
    pub(crate) len: usize,
    pub(crate) count: usize,
    pub(crate) span: Span,
    pub(crate) first_seq: Sequence,
    pub(crate) last_seq: Sequence,
    pub(crate) digest: u32,
}

#[derive(Debug)]
pub(crate) struct Index {
    pub(crate) points: Vec<IndexEntry>,
    pub(crate) intervals: Vec<IndexEntry>,
}

impl Index {
    pub(crate) fn new() -> Self {
        Self {
            points: Vec::new(),
            intervals: Vec::new(),
        }
    }

    pub(crate) fn entries(&self) -> impl Iterator<Item = &IndexEntry> {
        self.points.iter().chain(&self.intervals)
    }

    pub(crate) fn insert(&mut self, entry: IndexEntry) {
        match entry.kind {
            Kind::Point => self.points.push(entry),
            Kind::Interval => self.intervals.push(entry),
        }
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let count = self.points.len() + self.intervals.len();
        if count == 0 || count > MAX_BLOCKS {
            return Err(invalid("SST block count outside format limits"));
        }
        let mut out = Vec::new();
        out.extend_from_slice(INDEX_MAGIC);
        push_count(&mut out, count)?;
        for entry in self.entries() {
            out.push(entry.kind.code());
            push_u64(&mut out, entry.offset);
            push_count(&mut out, entry.len)?;
            push_count(&mut out, entry.count)?;
            push_bytes(&mut out, &entry.span.first)?;
            push_bytes(&mut out, &entry.span.last)?;
            push_u64(&mut out, entry.first_seq);
            push_u64(&mut out, entry.last_seq);
            push_u32(&mut out, entry.digest);
            if out.len() > MAX_INDEX_BYTES {
                return Err(invalid("SST index exceeds 16 MiB"));
            }
        }
        Ok(out)
    }

    pub(crate) fn decode(bytes: &[u8], footer: &Footer) -> Result<Self> {
        if checksum(bytes) != footer.index_crc {
            return Err(corrupt("SST index checksum mismatch"));
        }
        let mut decoder = Decoder::new(bytes, "SST index");
        decoder.expect(INDEX_MAGIC)?;
        let count = decoder.count(MAX_BLOCKS, 45)?;
        if count == 0 {
            return Err(decoder.fail("empty index"));
        }
        let mut index = Self::new();
        let mut expected_offset = HEADER_BYTES as u64;
        for _ in 0..count {
            let kind = Kind::decode(decoder.byte()?)?;
            let offset = decoder.u64()?;
            let len = decoder.u32()? as usize;
            let count = decoder.u32()? as usize;
            let first = decoder.bytes(MAX_KEY)?.to_vec();
            let last = decoder.bytes(MAX_KEY)?.to_vec();
            let first_seq = decoder.u64()?;
            let last_seq = decoder.u64()?;
            let digest = decoder.u32()?;
            let span = match kind {
                Kind::Point => Span::point(first, last),
                Kind::Interval => Span::range(first, last),
            };
            let end = offset
                .checked_add(len as u64)
                .ok_or_else(|| decoder.fail("block offset overflow"))?;
            if offset != expected_offset || end > footer.index_at || !(13..=MAX_BLOCK_BYTES).contains(&len)
                || count == 0 || count > (len - 9) / 13 || !span.valid() || first_seq == 0 || first_seq > last_seq
            {
                return Err(decoder.fail("invalid block directory entry"));
            }
            match kind {
                Kind::Point => {
                    if !index.intervals.is_empty()
                        || index.points.last().is_some_and(|entry| entry.span.last > span.first)
                    {
                        return Err(decoder.fail("point directory out of order"));
                    }
                }
                Kind::Interval => {
                    if index.intervals.last().is_some_and(|entry| entry.span.first > span.first) {
                        return Err(decoder.fail("interval directory out of order"));
                    }
                }
            }
            expected_offset = end;
            index.insert(IndexEntry {
                kind,
                offset,
                len,
                count,
                span,
                first_seq,
                last_seq,
                digest,
            });
        }
        decoder.finish()?;
        if expected_offset != footer.index_at {
            return Err(corrupt("gap before SST index"));
        }
        Ok(index)
    }

    pub(crate) fn summarize(&self, header: &Header, footer: &Footer) -> Result<TableMeta> {
        let mut all = self.entries();
        let first = all.next().ok_or_else(|| corrupt("empty SST index"))?;
        let mut span = first.span.clone();
        let mut first_seq = first.first_seq;
        let mut last_seq = first.last_seq;
        for entry in all {
            span.extend(&entry.span);
            first_seq = first_seq.min(entry.first_seq);
            last_seq = last_seq.max(entry.last_seq);
        }
        Ok(TableMeta {
            id: header.id,
            level: header.level,
            span,
            first_seq,
            last_seq,
            point_count: self.points.iter().map(|entry| entry.count as u64).sum(),
            range_count: self.intervals.iter().map(|entry| entry.count as u64).sum(),
            bytes: footer.bytes,
            fingerprint: footer.index_crc,
        })
    }
}
