mod audit;
mod catalog;

pub use audit::{AuditReport, FileKind, InventoryFile};
pub(crate) use audit::{audit, inventory};
mod directory;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use crate::engine::Observer;
use crate::mem::Memtable;
use crate::table::{self, Table};
use crate::wal::{ReplayReport, Wal};
use crate::{corrupt, Result};

pub(crate) use catalog::Catalog;
pub(crate) use directory::{collect, collect_guarding, publish, sync_directory};

pub(crate) struct Recovered {
    pub(crate) owner: File,
    pub(crate) catalog: Catalog,
    pub(crate) tables: Vec<Arc<Table>>,
    pub(crate) mem: Memtable,
    pub(crate) wal: Wal,
    pub(crate) report: OpenReport,
}

#[derive(Clone, Debug, Default)]
pub struct OpenReport {
    pub epoch: u64,
    pub durable_floor: u64,
    pub tables: usize,
    pub removed_orphans: usize,
    pub replay: ReplayReport,
}

pub(crate) fn open(root: &Path) -> Result<Recovered> {
    let owner = directory::lock(root)?;
    if !root.join(directory::CATALOG_NAME).exists() {
        directory::bootstrap(root)?;
    }
    let catalog = directory::read_catalog(root)?;
    let mut tables = Vec::with_capacity(catalog.tables.len());
    for metadata in &catalog.tables {
        let path = table::path(root, metadata.id);
        let opened = Table::open(&path).map_err(|err| {
            corrupt(format!(
                "catalog epoch {} references {}, which could not be opened: {err}",
                catalog.epoch,
                path.display()
            ))
        })?;
        if opened.meta() != metadata {
            return Err(corrupt(format!(
                "manifest metadata differs from SST {} contents",
                metadata.id
            )));
        }
        tables.push(Arc::new(opened));
    }

    let mut mem = Memtable::default();
    let (wal, replay) = Wal::open(root, catalog.floor, |stamp, mutations| {
        mem.apply(stamp, mutations);
        Ok(())
    })?;
    let removed_orphans = collect(root, catalog.tables.iter().map(|meta| meta.id))?;
    let report = OpenReport {
        epoch: catalog.epoch,
        durable_floor: catalog.floor,
        tables: catalog.tables.len(),
        removed_orphans,
        replay,
    };
    Ok(Recovered {
        owner,
        catalog,
        tables,
        mem,
        wal,
        report,
    })
}

pub(crate) fn install(root: &Path, catalog: &Catalog, observer: &Observer) -> Result<()> {
    catalog.validate()?;
    publish(root, &catalog.encode()?, observer)
}
