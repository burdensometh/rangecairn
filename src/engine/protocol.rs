use std::io::{self, BufRead, Write};

use crate::mem::{Bounds, Direction, Mutation, Row, MAX_BATCH_OPERATIONS, MAX_KEY, MAX_VALUE};
use crate::{invalid, Error, Result};

use super::tuning::{self, MaintenanceRequest};

pub(super) const MAX_REQUEST: usize = 36 * 1024 * 1024;
const HEX: &[u8; 16] = b"0123456789abcdef";

pub(super) enum Request {
    Ping,
    Batch(Vec<Mutation>),
    Get(Selector, Vec<u8>),
    Lookup(Selector, Vec<Vec<u8>>),
    Scan(Selector, Direction, Bounds, usize),
    Diff(Selector, Selector, Bounds, Option<Vec<u8>>, usize),
    Snapshot,
    Drop(u64),
    Flush,
    Compact(u8, Bounds),
    Plan(u8, Bounds),
    Audit,
    Inventory,
    Timeline(u64, usize),
    Maintenance(MaintenanceRequest),
    Collect,
    Status,
    Tables,
    Opened,
    Verify,
    Shutdown,
}

pub(super) enum Selector {
    Latest,
    Snapshot(u64),
}

impl Request {
    pub(super) fn parse(line: &str) -> Result<Self> {
        let mut parts = line.split_ascii_whitespace();
        let command = required(&mut parts, "command")?;
        let request = match command {
            "ping" => Self::Ping,
            "batch" => return Self::parse_batch(parts),
            "get" => Self::Get(selector(&mut parts)?, key(required(&mut parts, "key")?)?),
            "lookup" => {
                let view = selector(&mut parts)?;
                return Self::parse_lookup(view, parts);
            }
            "scan" => {
                let view = selector(&mut parts)?;
                let direction = match required(&mut parts, "direction")? {
                    "fwd" => Direction::Forward,
                    "rev" => Direction::Reverse,
                    _ => return Err(invalid("direction must be fwd or rev")),
                };
                let bounds = bounds(&mut parts)?;
                let limit = number(required(&mut parts, "limit")?, "limit")?;
                Self::Scan(view, direction, bounds, limit)
            }
            "diff" => {
                // diff OLD NEW LOWER UPPER AFTER LIMIT
                let old = selector(&mut parts)?;
                let new = selector(&mut parts)?;
                let bounds = bounds(&mut parts)?;
                let after = bound(required(&mut parts, "after cursor")?)?;
                let limit = number(required(&mut parts, "limit")?, "limit")?;
                Self::Diff(old, new, bounds, after, limit)
            }
            "snapshot" => Self::Snapshot,
            "drop" => Self::Drop(number(required(&mut parts, "snapshot")?, "snapshot")?),
            "flush" => Self::Flush,
            "compact" | "plan" => {
                let level = number(required(&mut parts, "level")?, "level")?;
                let scope = if let Some(lower) = parts.next() {
                    Bounds::new(bound(lower)?, bound(required(&mut parts, "upper bound")?)?)?
                } else {
                    Bounds::default()
                };
                if command == "compact" {
                    Self::Compact(level, scope)
                } else {
                    Self::Plan(level, scope)
                }
            }
            "collect" => Self::Collect,
            "status" => Self::Status,
            "tables" => Self::Tables,
            "opened" => Self::Opened,
            "verify" => Self::Verify,
            "audit" => Self::Audit,
            "inventory" => Self::Inventory,
            "timeline" => Self::Timeline(
                number(required(&mut parts, "after sequence")?, "after sequence")?,
                number(required(&mut parts, "limit")?, "limit")?,
            ),
            "maintenance" => Self::Maintenance(tuning::parse_request(parts.next())?),
            "shutdown" => Self::Shutdown,
            _ => return Err(invalid(format!("unknown command {command}"))),
        };
        if parts.next().is_some() {
            return Err(invalid("unexpected command arguments"));
        }
        Ok(request)
    }

    fn parse_lookup<'a>(view: Selector, parts: impl Iterator<Item = &'a str>) -> Result<Self> {
        let mut keys = Vec::new();
        for text in parts {
            if keys.len() >= 65_536 {
                return Err(invalid("too many lookup keys"));
            }
            keys.push(key(text)?);
        }
        if keys.is_empty() {
            return Err(invalid("lookup requires at least one key"));
        }
        Ok(Self::Lookup(view, keys))
    }

    fn parse_batch<'a>(parts: impl Iterator<Item = &'a str>) -> Result<Self> {
        let mut mutations = Vec::new();
        for text in parts {
            if mutations.len() >= MAX_BATCH_OPERATIONS {
                return Err(invalid("too many mutations"));
            }
            mutations.push(mutation(text)?);
        }
        if mutations.is_empty() {
            return Err(invalid("empty batch"));
        }
        Ok(Self::Batch(mutations))
    }
}

fn mutation(text: &str) -> Result<Mutation> {
    if let Some(pair) = text.strip_prefix('+') {
        let (left, right) = pair.split_once('=').ok_or_else(|| invalid("put requires +key=value"))?;
        return Ok(Mutation::Put(key(left)?, decode_hex(right, MAX_VALUE)?));
    }
    if let Some(text) = text.strip_prefix('-') {
        return Ok(Mutation::Delete(key(text)?));
    }
    if let Some(pair) = text.strip_prefix('~') {
        let (left, right) = pair.split_once(':').ok_or_else(|| invalid("range delete requires ~start:end"))?;
        return Ok(Mutation::DeleteRange(key(left)?, key(right)?));
    }
    Err(invalid("mutation must begin with +, - or ~"))
}

fn selector<'a>(parts: &mut impl Iterator<Item = &'a str>) -> Result<Selector> {
    let text = required(parts, "view")?;
    if text == "latest" {
        Ok(Selector::Latest)
    } else {
        Ok(Selector::Snapshot(number(text, "snapshot id")?))
    }
}

fn bounds<'a>(parts: &mut impl Iterator<Item = &'a str>) -> Result<Bounds> {
    let start = bound(required(parts, "lower bound")?)?;
    let end = bound(required(parts, "upper bound")?)?;
    Bounds::new(start, end)
}

fn bound(text: &str) -> Result<Option<Vec<u8>>> {
    if text == "-" {
        Ok(None)
    } else {
        key(text).map(Some)
    }
}

fn key(text: &str) -> Result<Vec<u8>> {
    decode_hex(text, MAX_KEY)
}

fn decode_hex(text: &str, limit: usize) -> Result<Vec<u8>> {
    if text == "." {
        return Ok(Vec::new());
    }
    let length = text.len();
    if length == 0 || length % 2 != 0 || length / 2 > limit {
        return Err(invalid("hex value has an invalid length"));
    }
    let mut decoded = Vec::with_capacity(length / 2);
    for pair in text.as_bytes().chunks_exact(2) {
        decoded.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Ok(decoded)
}

fn nibble(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(invalid("non-hexadecimal byte")),
    }
}

fn required<'a>(parts: &mut impl Iterator<Item = &'a str>, name: &str) -> Result<&'a str> {
    parts.next().ok_or_else(|| invalid(format!("missing {name}")))
}

pub(super) fn number<T: std::str::FromStr>(text: &str, name: &str) -> Result<T> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid(format!("invalid {name}")));
    }
    text.parse().map_err(|_| invalid(format!("invalid {name}")))
}

pub(super) fn write_row(output: &mut impl Write, row: Row, prefix: &str) -> Result<()> {
    write!(output, "{prefix}{} ", row.sequence)?;
    write_hex(output, &row.key)?;
    output.write_all(b" ")?;
    write_hex(output, &row.value)?;
    output.write_all(b"\n")?;
    Ok(())
}

/// `CHANGE <kind> <key> OLD <state> <seq> <value> NEW <state> <seq> <value>`
///
/// A state is `present` or `absent`; an absent side prints `-` for both the
/// sequence and the value so an empty value (`.` hex) stays unambiguous.
pub(super) fn write_change(
    output: &mut impl Write,
    change: crate::engine::Change,
) -> Result<()> {
    write!(output, "CHANGE {} ", change.kind.name())?;
    write_hex(output, &change.key)?;
    write_side(output, "OLD", change.old)?;
    write_side(output, "NEW", change.new)?;
    output.write_all(b"\n")?;
    Ok(())
}

fn write_side(output: &mut impl Write, label: &str, row: Option<Row>) -> Result<()> {
    write!(output, " {label} ")?;
    match row {
        Some(row) => {
            write!(output, "present {} ", row.sequence)?;
            write_hex(output, &row.value)
        }
        None => output.write_all(b"absent - -"),
    }?;
    Ok(())
}

pub(super) fn write_hex(output: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() {
        return output.write_all(b".");
    }
    let mut buffer = [0u8; 2048];
    for block in bytes.chunks(buffer.len() / 2) {
        for (index, &byte) in block.iter().enumerate() {
            buffer[index * 2] = HEX[usize::from(byte >> 4)];
            buffer[index * 2 + 1] = HEX[usize::from(byte & 0x0f)];
        }
        output.write_all(&buffer[..block.len() * 2])?;
    }
    Ok(())
}

pub(super) fn write_hex_str(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return ".".to_owned();
    }
    let mut text = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        text.push(HEX[usize::from(byte >> 4)] as char);
        text.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    text
}

pub(super) fn read_line(input: &mut impl BufRead, line: &mut Vec<u8>) -> Result<bool> {
    line.clear();
    loop {
        let bytes = input.fill_buf()?;
        if bytes.is_empty() {
            return if line.is_empty() {
                Ok(false)
            } else {
                Err(invalid("request ended before newline"))
            };
        }
        let end = bytes.iter().position(|byte| *byte == b'\n');
        let size = end.map_or(bytes.len(), |index| index + 1);
        if size > MAX_REQUEST.saturating_sub(line.len()) {
            return Err(invalid("request line exceeds protocol limit"));
        }
        line.extend_from_slice(&bytes[..size]);
        input.consume(size);
        if end.is_some() {
            return Ok(true);
        }
    }
}

pub(super) fn write_error(output: &mut impl Write, error: &Error) -> io::Result<()> {
    let mut message = error.to_string();
    message.retain(|character| !character.is_control());
    writeln!(output, "ERR {} {message}", error.kind())
}
