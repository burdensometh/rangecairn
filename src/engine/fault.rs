use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use crate::{invalid, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultPoint {
    WalPartialFrame,
    WalPrepared,
    WalSynced,
    FlushBuilt,
    MergeCaptured,
    MergeBuilt,
    ManifestPrepared,
    ManifestRenamed,
    ManifestSynced,
}

impl FaultPoint {
    pub const ALL: [Self; 9] = [
        Self::WalPartialFrame,
        Self::WalPrepared,
        Self::WalSynced,
        Self::FlushBuilt,
        Self::MergeCaptured,
        Self::MergeBuilt,
        Self::ManifestPrepared,
        Self::ManifestRenamed,
        Self::ManifestSynced,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::WalPartialFrame => "wal-partial-frame",
            Self::WalPrepared => "wal-prepared",
            Self::WalSynced => "wal-synced",
            Self::FlushBuilt => "flush-built",
            Self::MergeCaptured => "merge-captured",
            Self::MergeBuilt => "merge-built",
            Self::ManifestPrepared => "manifest-prepared",
            Self::ManifestRenamed => "manifest-renamed",
            Self::ManifestSynced => "manifest-synced",
        }
    }
}

impl fmt::Display for FaultPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for FaultPoint {
    type Err = crate::Error;

    fn from_str(name: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|point| point.name() == name)
            .ok_or_else(|| invalid(format!("unknown fault point {name}")))
    }
}

type Callback = dyn Fn(FaultPoint) -> Result<()> + Send + Sync;

#[derive(Clone, Default)]
pub struct Observer(Option<Arc<Callback>>);

impl Observer {
    pub fn new(callback: impl Fn(FaultPoint) -> Result<()> + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(callback)))
    }

    pub(crate) fn active(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn notify(&self, point: FaultPoint) -> Result<()> {
        if let Some(observer) = &self.0 {
            observer(point)?;
        }
        Ok(())
    }
}
