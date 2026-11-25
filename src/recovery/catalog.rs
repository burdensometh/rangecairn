use std::collections::BTreeSet;

use crate::mem::binary::{
    checked_payload, push_bytes, push_count, push_u32, push_u64, with_checksum, Decoder,
};
use crate::mem::{Sequence, MAX_KEY};
use crate::table::{Span, TableMeta, LEVELS, MAX_TABLES};
use crate::{corrupt, invalid, Result};

const MAGIC: &[u8; 8] = b"RCCATV01";
pub(super) const MAX_CATALOG_BYTES: usize = 32 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct Catalog {
    pub(crate) epoch: u64,
    pub(crate) floor: Sequence,
    pub(crate) next_id: u64,
    pub(crate) tables: Vec<TableMeta>,
}

impl Catalog {
    pub(crate) fn empty() -> Self {
        Self {
            epoch: 0,
            floor: 0,
            next_id: 1,
            tables: Vec::new(),
        }
    }

    pub(crate) fn advance(
        &self,
        next_id: u64,
        floor: Sequence,
        tables: Vec<TableMeta>,
    ) -> Result<Self> {
        if next_id < self.next_id || floor < self.floor {
            return Err(invalid("catalog identity or durable floor would move backward"));
        }
        let epoch = self.epoch.checked_add(1).ok_or_else(|| invalid("catalog epoch exhausted"))?;
        let result = Self {
            epoch,
            floor,
            next_id,
            tables,
        };
        result.validate()?;
        Ok(result)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        push_u64(&mut bytes, self.epoch);
        push_u64(&mut bytes, self.floor);
        push_u64(&mut bytes, self.next_id);
        push_count(&mut bytes, self.tables.len())?;
        for meta in &self.tables {
            encode_table(meta, &mut bytes)?;
            if bytes.len() > MAX_CATALOG_BYTES - 4 {
                return Err(invalid("manifest exceeds metadata limit"));
            }
        }
        Ok(with_checksum(bytes))
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = checked_payload(bytes, "manifest")?;
        let mut decoder = Decoder::new(bytes, "manifest");
        decoder.expect(MAGIC)?;
        let epoch = decoder.u64()?;
        let floor = decoder.u64()?;
        let next_id = decoder.u64()?;
        let table_count = decoder.count(MAX_TABLES, 62)?;
        let mut tables = Vec::with_capacity(table_count);
        for _ in 0..table_count {
            tables.push(decode_table(&mut decoder)?);
        }
        decoder.finish()?;
        let catalog = Self {
            epoch,
            floor,
            next_id,
            tables,
        };
        catalog.validate()?;
        Ok(catalog)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.next_id == 0 || self.tables.len() > MAX_TABLES {
            return Err(corrupt("manifest identity or table count exceeds format limits"));
        }
        if self.epoch == 0 && (self.floor != 0 || !self.tables.is_empty() || self.next_id != 1) {
            return Err(corrupt("nonempty manifest has bootstrap epoch"));
        }
        if (self.floor == 0) != self.tables.is_empty() {
            return Err(corrupt("manifest durable floor does not match empty state"));
        }
        let mut seen = BTreeSet::new();
        let mut high = 0;
        for meta in &self.tables {
            if meta.id == 0 || meta.id >= self.next_id || !seen.insert(meta.id) {
                return Err(corrupt(format!("invalid or duplicate table id {}", meta.id)));
            }
            if meta.level >= LEVELS
                || meta.first_seq == 0
                || meta.first_seq > meta.last_seq
                || meta.last_seq > self.floor
                || (meta.point_count == 0 && meta.range_count == 0)
                || !meta.span.valid()
                || meta.bytes < 64
            {
                return Err(corrupt(format!("invalid table metadata for {}", meta.id)));
            }
            high = high.max(meta.last_seq);
        }
        if high != self.floor {
            return Err(corrupt("manifest has no table reaching the durable floor"));
        }
        for level in 1..LEVELS {
            self.verify_level(level)?;
        }
        Ok(())
    }

    fn verify_level(&self, level: u8) -> Result<()> {
        let mut ordered: Vec<_> = self.tables.iter().filter(|meta| meta.level == level).collect();
        ordered.sort_unstable_by(|a, b| a.span.first.cmp(&b.span.first));
        for pair in ordered.windows(2) {
            if pair[0].span.overlaps(&pair[1].span) {
                return Err(corrupt(format!(
                    "level {level} has overlapping tables {} and {}",
                    pair[0].id, pair[1].id
                )));
            }
        }
        Ok(())
    }
}

fn encode_table(meta: &TableMeta, bytes: &mut Vec<u8>) -> Result<()> {
    push_u64(bytes, meta.id);
    bytes.push(meta.level);
    bytes.push(u8::from(meta.span.includes_last));
    push_bytes(bytes, &meta.span.first)?;
    push_bytes(bytes, &meta.span.last)?;
    push_u64(bytes, meta.first_seq);
    push_u64(bytes, meta.last_seq);
    push_u64(bytes, meta.point_count);
    push_u64(bytes, meta.range_count);
    push_u64(bytes, meta.bytes);
    push_u32(bytes, meta.fingerprint);
    Ok(())
}

fn decode_table(decoder: &mut Decoder<'_>) -> Result<TableMeta> {
    let id = decoder.u64()?;
    let level = decoder.byte()?;
    let includes_last = match decoder.byte()? {
        0 => false,
        1 => true,
        _ => return Err(decoder.fail("unknown end bound kind")),
    };
    let first = decoder.bytes(MAX_KEY)?.to_vec();
    let last = decoder.bytes(MAX_KEY)?.to_vec();
    let span = Span { first, last, includes_last };
    Ok(TableMeta {
        id,
        level,
        span,
        first_seq: decoder.u64()?,
        last_seq: decoder.u64()?,
        point_count: decoder.u64()?,
        range_count: decoder.u64()?,
        bytes: decoder.u64()?,
        fingerprint: decoder.u32()?,
    })
}
