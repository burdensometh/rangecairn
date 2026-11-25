use crate::{corrupt, invalid, Result};

pub(crate) struct Decoder<'a> {
    bytes: &'a [u8],
    at: usize,
    label: &'static str,
}

impl<'a> Decoder<'a> {
    pub(crate) fn new(bytes: &'a [u8], label: &'static str) -> Self {
        Self {
            bytes,
            at: 0,
            label,
        }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.bytes.len() - self.at
    }

    pub(crate) fn take(&mut self, size: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(size)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| self.fail("truncated field"))?;
        let part = &self.bytes[self.at..end];
        self.at = end;
        Ok(part)
    }

    pub(crate) fn expect(&mut self, bytes: &[u8]) -> Result<()> {
        if self.take(bytes.len())? != bytes {
            return Err(self.fail("unexpected magic"));
        }
        Ok(())
    }

    pub(crate) fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub(crate) fn count(&mut self, max: usize, minimum_bytes: usize) -> Result<usize> {
        let count = self.u32()? as usize;
        if count > max || count.saturating_mul(minimum_bytes) > self.remaining() {
            return Err(self.fail("count exceeds remaining input or format limit"));
        }
        Ok(count)
    }

    pub(crate) fn bytes(&mut self, max: usize) -> Result<&'a [u8]> {
        let size = self.u32()? as usize;
        if size > max {
            return Err(self.fail("byte string exceeds format limit"));
        }
        self.take(size)
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.at != self.bytes.len() {
            return Err(self.fail("trailing bytes"));
        }
        Ok(())
    }

    pub(crate) fn fail(&self, message: &str) -> crate::Error {
        corrupt(format!("{} at byte {}: {message}", self.label, self.at))
    }
}

pub(crate) fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn push_count(out: &mut Vec<u8>, value: usize) -> Result<()> {
    let count = u32::try_from(value).map_err(|_| invalid("format count exceeds u32"))?;
    push_u32(out, count);
    Ok(())
}

pub(crate) fn push_bytes(out: &mut Vec<u8>, value: &[u8]) -> Result<()> {
    push_count(out, value.len())?;
    out.extend_from_slice(value);
    Ok(())
}

const CRC_POLYNOMIAL: u32 = 0xedb88320;

const fn crc_table() -> [u32; 256] {
    let mut entries = [0; 256];
    let mut index = 0;
    while index < entries.len() {
        let mut value = index as u32;
        let mut bit = 0;
        while bit < 8 {
            value = if value & 1 == 1 {
                (value >> 1) ^ CRC_POLYNOMIAL
            } else {
                value >> 1
            };
            bit += 1;
        }
        entries[index] = value;
        index += 1;
    }
    entries
}

static CRC_TABLE: [u32; 256] = crc_table();

pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    let mut value = !0u32;
    for byte in bytes {
        let index = ((value ^ u32::from(*byte)) & 0xff) as usize;
        value = (value >> 8) ^ CRC_TABLE[index];
    }
    !value
}

pub(crate) fn with_checksum(mut bytes: Vec<u8>) -> Vec<u8> {
    let digest = checksum(&bytes);
    push_u32(&mut bytes, digest);
    bytes
}

pub(crate) fn checked_payload<'a>(bytes: &'a [u8], label: &'static str) -> Result<&'a [u8]> {
    let payload_len = bytes
        .len()
        .checked_sub(4)
        .ok_or_else(|| corrupt(format!("{label}: missing checksum")))?;
    let (payload, tail) = bytes.split_at(payload_len);
    let expected = u32::from_le_bytes(tail.try_into().unwrap());
    if checksum(payload) != expected {
        return Err(corrupt(format!("{label}: checksum mismatch")));
    }
    Ok(payload)
}
