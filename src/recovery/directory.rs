use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::path::Path;

use crate::engine::{FaultPoint, Observer};
use crate::table;
use crate::wal::Wal;
use crate::{corrupt, Error, Result};

use super::catalog::{Catalog, MAX_CATALOG_BYTES};

pub(super) const CATALOG_NAME: &str = "MANIFEST";
const STAGED_CATALOG: &str = "MANIFEST.preparing";
const OWNER: &str = "OWNER";
const WAL_NAME: &str = "ACTIVE.wal";
const STAGED_WAL: &str = "ACTIVE.wal.init";

pub(super) fn lock(root: &Path) -> Result<File> {
    if !root.exists() {
        fs::create_dir_all(root)?;
        if let Some(parent) = root.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            sync_directory(parent)?;
        }
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(OWNER))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Busy(format!(
            "{} already has an open writer",
            root.display()
        ))),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

pub(super) fn bootstrap(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if table::id_from_name(name).is_some() {
            return Err(corrupt("SST files exist without a published manifest"));
        }
        if name == WAL_NAME && entry.metadata()?.len() != 16 {
            return Err(corrupt("nonempty WAL exists without a published manifest"));
        }
    }
    Wal::initialize(root)?;
    let (_wal, _) = Wal::open(root, 0, |_, _| Ok(()))?;
    publish(root, &Catalog::empty().encode()?, &Observer::default())
}

pub(super) fn read_catalog(root: &Path) -> Result<Catalog> {
    let file = File::open(root.join(CATALOG_NAME))?;
    let len = file.metadata()?.len();
    if len == 0 || len > MAX_CATALOG_BYTES as u64 {
        return Err(corrupt("manifest size exceeds format limits"));
    }
    let mut bytes = Vec::with_capacity(len as usize);
    file.take(MAX_CATALOG_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_CATALOG_BYTES {
        return Err(corrupt("manifest grew while being opened"));
    }
    Catalog::decode(&bytes)
}

pub(crate) fn publish(root: &Path, bytes: &[u8], observer: &Observer) -> Result<()> {
    let staging = root.join(STAGED_CATALOG);
    sync_directory(root)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&staging)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    observer.notify(FaultPoint::ManifestPrepared)?;
    fs::rename(staging, root.join(CATALOG_NAME))?;
    observer.notify(FaultPoint::ManifestRenamed)?;
    sync_directory(root)?;
    observer.notify(FaultPoint::ManifestSynced)?;
    Ok(())
}

pub(crate) fn collect(root: &Path, keep: impl IntoIterator<Item = u64>) -> Result<usize> {
    collect_guarding(root, keep, &BTreeSet::new())
}

/// Remove files not referenced by the manifest. `building` identities belong to
/// in-flight table builds; their staged and freshly renamed files must survive
/// even though the manifest does not yet mention them.
pub(crate) fn collect_guarding(
    root: &Path,
    keep: impl IntoIterator<Item = u64>,
    building: &BTreeSet<u64>,
) -> Result<usize> {
    let retained: BTreeSet<u64> = keep.into_iter().collect();
    let mut removed = 0;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(name) = name.to_str() {
            let unreferenced = match table::id_from_name(name) {
                Some((id, staging)) => {
                    !building.contains(&id) && (staging || !retained.contains(&id))
                }
                None => name == STAGED_CATALOG || name == STAGED_WAL,
            };
            if unreferenced && entry.file_type()?.is_file() {
                fs::remove_file(entry.path())?;
                removed += 1;
            }
        }
    }
    if removed > 0 {
        sync_directory(root)?;
    }
    Ok(removed)
}

pub(crate) fn sync_directory(root: &Path) -> Result<()> {
    File::open(root)?.sync_all()?;
    Ok(())
}
