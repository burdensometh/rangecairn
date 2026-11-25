use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::mem::binary::checksum;
use crate::mem::Frozen;
use crate::{invalid, Result};

use super::block::{self, Entry};
use super::format::{valid_block_size, Footer, Header, Index, FOOTER_BYTES};
use super::{path, staged_name, Table, LEVELS};

#[derive(Clone, Copy)]
pub(crate) struct BuildOptions {
    pub(crate) block_target: usize,
}

impl BuildOptions {
    pub(crate) fn validate(self) -> Result<()> {
        if !valid_block_size(self.block_target) {
            return Err(invalid("SST block target must be from 512 bytes to 1 MiB"));
        }
        Ok(())
    }
}

pub(crate) fn build(
    dir: &Path,
    id: u64,
    level: u8,
    records: &Frozen,
    options: BuildOptions,
) -> Result<Table> {
    options.validate()?;
    if id == 0 || level >= LEVELS || records.empty() {
        return Err(invalid("invalid empty SST, level or identity"));
    }
    validate_order(&records.points)?;
    validate_order(&records.intervals)?;
    let staged = dir.join(staged_name(id));
    let live = path(dir, id);
    if live.exists() {
        return Err(invalid(format!("table {id} already exists")));
    }
    let file = OpenOptions::new().write(true).create_new(true).open(&staged)?;
    let result = write(file, id, level, records, options);
    if result.is_err() {
        let _ = fs::remove_file(&staged);
        result?;
    }

    if let Err(error) = fs::rename(&staged, &live) {
        let _ = fs::remove_file(&staged);
        return Err(error.into());
    }

    match Table::open(&live) {
        Ok(table) => Ok(table),
        Err(error) => {
            let _ = fs::remove_file(live);
            Err(error)
        }
    }
}

fn validate_order<T: Entry>(entries: &[T]) -> Result<()> {
    for pair in entries.windows(2) {
        if !T::compare(&pair[0], &pair[1]).is_lt() {
            return Err(invalid("unsorted or duplicate SST input records"));
        }
    }
    Ok(())
}

fn write(
    mut file: File,
    id: u64,
    level: u8,
    records: &Frozen,
    options: BuildOptions,
) -> Result<()> {
    let header = Header {
        id,
        level,
        block_target: options.block_target,
    }
    .encode();
    file.write_all(&header)?;
    let mut writer = Blocks {
        position: header.len() as u64,
        target: options.block_target,
        index: Index::new(),
        file,
    };
    writer.write(&records.points)?;
    writer.write(&records.intervals)?;
    writer.finish()
}

struct Blocks {
    position: u64,
    target: usize,
    index: Index,
    file: File,
}

impl Blocks {
    fn write<T: Entry>(&mut self, rows: &[T]) -> Result<()> {
        let mut start = 0;
        let mut bytes = 9;
        for (index, entry) in rows.iter().enumerate() {
            let len = entry.bytes();
            if index > start && bytes + len > self.target {
                self.block(&rows[start..index])?;
                start = index;
                bytes = 9;
            }
            bytes += len;
        }
        if start < rows.len() {
            self.block(&rows[start..])?;
        }
        Ok(())
    }

    fn block<T: Entry>(&mut self, rows: &[T]) -> Result<()> {
        let (bytes, entry) = block::pack(rows, self.position)?;
        self.file.write_all(&bytes)?;
        self.position += bytes.len() as u64;
        self.index.insert(entry);
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        let index = self.index.encode()?;
        let footer = Footer {
            index_at: self.position,
            bytes: self.position + index.len() as u64 + FOOTER_BYTES as u64,
            index_crc: checksum(&index),
        };
        self.file.write_all(&index)?;
        self.file.write_all(&footer.encode())?;
        self.file.sync_all()?;
        Ok(())
    }
}
