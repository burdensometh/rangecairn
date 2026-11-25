use crate::mem::binary::{
    checked_payload, checksum, push_bytes, push_u32, push_u64, with_checksum, Decoder,
};
use crate::mem::{
    Mutation, Stamp, MAX_BATCH_BYTES, MAX_BATCH_OPERATIONS, MAX_KEY, MAX_VALUE,
};
use crate::{invalid, Result};

const START: &[u8; 4] = b"RCTX";
const COMMIT: &[u8; 4] = b"RCOK";
pub(crate) const HEADER_BYTES: usize = 32;
pub(crate) const FOOTER_BYTES: usize = 20;

pub(crate) struct PreparedFrame {
    pub(crate) header: Vec<u8>,
    pub(crate) payload: Vec<u8>,
    pub(crate) footer: Vec<u8>,
}

pub(crate) struct Header {
    pub(crate) stamp: Stamp,
    pub(crate) count: usize,
    pub(crate) payload_bytes: usize,
    pub(crate) digest: u32,
}

impl PreparedFrame {
    pub(crate) fn new(stamp: Stamp, operations: &[Mutation]) -> Result<Self> {
        let size = validate_operations(operations)?;
        let mut payload = Vec::with_capacity(size);
        for operation in operations {
            encode(&mut payload, operation)?;
        }
        let digest = checksum(&payload);
        let mut header = Vec::with_capacity(HEADER_BYTES);
        header.extend_from_slice(START);
        push_u32(&mut header, size as u32);
        push_u64(&mut header, stamp.first);
        push_u32(&mut header, operations.len() as u32);
        push_u32(&mut header, digest);
        push_u32(&mut header, 0);
        let header = with_checksum(header);

        let mut footer = Vec::with_capacity(FOOTER_BYTES);
        footer.extend_from_slice(COMMIT);
        push_u64(&mut footer, stamp.last);
        push_u32(&mut footer, digest);
        let footer = with_checksum(footer);
        Ok(Self {
            header,
            payload,
            footer,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.header.len() + self.payload.len() + self.footer.len()
    }
}

impl Header {
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self> {
        let bytes = checked_payload(bytes, "WAL frame header")?;
        let mut decoder = Decoder::new(bytes, "WAL frame header");
        decoder.expect(START)?;
        let payload_bytes = decoder.u32()? as usize;
        let first = decoder.u64()?;
        let count = decoder.u32()? as usize;
        let digest = decoder.u32()?;
        if decoder.u32()? != 0 {
            return Err(decoder.fail("unsupported frame flags"));
        }
        if count == 0
            || count > MAX_BATCH_OPERATIONS
            || payload_bytes < count * 5
            || payload_bytes > MAX_BATCH_BYTES
        {
            return Err(decoder.fail("invalid batch length"));
        }
        let previous = first
            .checked_sub(1)
            .ok_or_else(|| decoder.fail("sequence zero"))?;
        let stamp = Stamp::next(previous, count).map_err(|_| decoder.fail("sequence overflow"))?;
        decoder.finish()?;
        Ok(Self {
            stamp,
            count,
            payload_bytes,
            digest,
        })
    }

    pub(crate) fn parse_commit(&self, bytes: &[u8]) -> Result<()> {
        let payload = checked_payload(bytes, "WAL commit footer")?;
        let mut decoder = Decoder::new(payload, "WAL commit footer");
        decoder.expect(COMMIT)?;
        if decoder.u64()? != self.stamp.last || decoder.u32()? != self.digest {
            return Err(decoder.fail("commit footer belongs to a different frame"));
        }
        decoder.finish()
    }

    pub(crate) fn decode(&self, bytes: &[u8]) -> Result<Vec<Mutation>> {
        let mut decoder = Decoder::new(bytes, "WAL mutation payload");
        if checksum(bytes) != self.digest {
            return Err(decoder.fail("mutation checksum mismatch"));
        }
        let mut operations = Vec::with_capacity(self.count);
        for _ in 0..self.count {
            let operation = decode(&mut decoder)?;
            operation
                .validate()
                .map_err(|_| decoder.fail("invalid encoded mutation"))?;
            operations.push(operation);
        }
        decoder.finish()?;
        Ok(operations)
    }
}

pub(crate) fn validate_operations(operations: &[Mutation]) -> Result<usize> {
    if operations.is_empty() || operations.len() > MAX_BATCH_OPERATIONS {
        return Err(invalid("commit must contain 1 to 16384 operations"));
    }
    let mut size = 0usize;
    for operation in operations {
        operation.validate()?;
        size += operation.encoded_len();
        if size > MAX_BATCH_BYTES {
            return Err(invalid("encoded batch exceeds 16 MiB"));
        }
    }
    Ok(size)
}

fn encode(output: &mut Vec<u8>, operation: &Mutation) -> Result<()> {
    match operation {
        Mutation::Put(key, value) => {
            output.push(1);
            push_bytes(output, key)?;
            push_bytes(output, value)?;
        }
        Mutation::Delete(key) => {
            output.push(2);
            push_bytes(output, key)?;
        }
        Mutation::DeleteRange(start, end) => {
            output.push(3);
            push_bytes(output, start)?;
            push_bytes(output, end)?;
        }
    }
    Ok(())
}

fn decode(decoder: &mut Decoder<'_>) -> Result<Mutation> {
    let kind = decoder.byte()?;
    let key = decoder.bytes(MAX_KEY)?.to_vec();
    match kind {
        1 => Ok(Mutation::Put(key, decoder.bytes(MAX_VALUE)?.to_vec())),
        2 => Ok(Mutation::Delete(key)),
        3 => Ok(Mutation::DeleteRange(key, decoder.bytes(MAX_KEY)?.to_vec())),
        _ => Err(decoder.fail("unknown mutation kind")),
    }
}
