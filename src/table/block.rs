use crate::mem::binary::{
    checked_payload, checksum, push_bytes, push_count, push_u64, with_checksum, Decoder,
};
use crate::mem::{Interval, Point, Sequence, Version, MAX_KEY, MAX_VALUE};
use crate::{corrupt, invalid, Result};

use super::format::{IndexEntry, Kind, MAX_BLOCK_BYTES};
use super::Span;

pub(super) trait Entry: Sized {
    const KIND: Kind;

    fn sequence(&self) -> Sequence;
    fn bytes(&self) -> usize;
    fn encode(&self, out: &mut Vec<u8>) -> Result<()>;
    fn decode(decoder: &mut Decoder<'_>) -> Result<Self>;
    fn span(entries: &[Self]) -> Span;
    fn compare(left: &Self, right: &Self) -> std::cmp::Ordering;
}

impl Entry for Point {
    const KIND: Kind = Kind::Point;

    fn sequence(&self) -> Sequence {
        self.version.sequence
    }

    fn bytes(&self) -> usize {
        13 + self.key.len() + self.version.value.as_ref().map_or(0, |value| 4 + value.len())
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        push_bytes(out, &self.key)?;
        push_u64(out, self.version.sequence);
        if let Some(value) = &self.version.value {
            out.push(1);
            push_bytes(out, value)?;
        } else {
            out.push(0);
        }
        Ok(())
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let key = decoder.bytes(MAX_KEY)?.to_vec();
        let sequence = decoder.u64()?;
        let value = match decoder.byte()? {
            0 => None,
            1 => Some(decoder.bytes(MAX_VALUE)?.to_vec()),
            _ => return Err(decoder.fail("unknown point status")),
        };
        Ok(Self {
            key,
            version: Version { sequence, value },
        })
    }

    fn span(entries: &[Self]) -> Span {
        Span::point(entries[0].key.clone(), entries[entries.len() - 1].key.clone())
    }

    fn compare(left: &Self, right: &Self) -> std::cmp::Ordering {
        Point::compare(left, right)
    }
}

impl Entry for Interval {
    const KIND: Kind = Kind::Interval;

    fn sequence(&self) -> Sequence {
        self.sequence
    }

    fn bytes(&self) -> usize {
        24 + self.start.len() + self.end.len() + self.origin_start.len() + self.origin_end.len()
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        push_bytes(out, &self.start)?;
        push_bytes(out, &self.end)?;
        push_bytes(out, &self.origin_start)?;
        push_bytes(out, &self.origin_end)?;
        push_u64(out, self.sequence);
        Ok(())
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let start = decoder.bytes(MAX_KEY)?.to_vec();
        let end = decoder.bytes(MAX_KEY)?.to_vec();
        let origin_start = decoder.bytes(MAX_KEY)?.to_vec();
        let origin_end = decoder.bytes(MAX_KEY)?.to_vec();
        let sequence = decoder.u64()?;
        if start >= end {
            return Err(decoder.fail("interval start >= end"));
        }
        if origin_start > start || origin_end < end || origin_start >= origin_end {
            return Err(decoder.fail("interval fragment escapes its original range"));
        }
        Ok(Self { start, end, sequence, origin_start, origin_end })
    }

    fn span(entries: &[Self]) -> Span {
        let largest_end = entries.iter().map(|entry| &entry.end).max().unwrap();
        Span::range(entries[0].start.clone(), largest_end.clone())
    }

    fn compare(left: &Self, right: &Self) -> std::cmp::Ordering {
        Interval::compare(left, right)
    }
}

pub(super) fn pack<T: Entry>(entries: &[T], offset: u64) -> Result<(Vec<u8>, IndexEntry)> {
    if entries.is_empty() {
        return Err(invalid("empty SST block"));
    }
    let mut out = Vec::new();
    out.push(T::KIND.code());
    push_count(&mut out, entries.len())?;
    for entry in entries {
        entry.encode(&mut out)?;
    }
    let bytes = with_checksum(out);
    if bytes.len() > MAX_BLOCK_BYTES {
        return Err(invalid("SST block exceeds format limit"));
    }
    let entry = summarize(entries, &bytes, offset);
    Ok((bytes, entry))
}

pub(super) fn unpack<T: Entry>(bytes: &[u8], entry: &IndexEntry) -> Result<Vec<T>> {
    if entry.kind != T::KIND || content_checksum(bytes) != entry.digest {
        return Err(corrupt(format!(
            "SST block at {} does not match its index checksum or kind",
            entry.offset
        )));
    }
    let payload = checked_payload(bytes, "SST block")?;
    let mut decoder = Decoder::new(payload, "SST block");
    if decoder.byte()? != T::KIND.code() {
        return Err(decoder.fail("incorrect block kind"));
    }
    let count = decoder.count(entry.count, 13)?;
    if count != entry.count {
        return Err(decoder.fail("block count differs from index"));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let row = T::decode(&mut decoder)?;
        if row.sequence() == 0 || entries.last().is_some_and(|prev| !T::compare(prev, &row).is_lt()) {
            return Err(decoder.fail("non-increasing block order or invalid sequence"));
        }
        entries.push(row);
    }
    decoder.finish()?;
    if summarize(&entries, bytes, entry.offset) != *entry {
        return Err(corrupt(format!("SST block at {} has different bounds", entry.offset)));
    }
    Ok(entries)
}

fn summarize<T: Entry>(entries: &[T], bytes: &[u8], offset: u64) -> IndexEntry {
    IndexEntry {
        kind: T::KIND,
        offset,
        len: bytes.len(),
        count: entries.len(),
        span: T::span(entries),
        first_seq: entries.iter().map(Entry::sequence).min().unwrap(),
        last_seq: entries.iter().map(Entry::sequence).max().unwrap(),
        digest: content_checksum(bytes),
    }
}

fn content_checksum(bytes: &[u8]) -> u32 {
    checksum(&bytes[..bytes.len() - 4])
}
