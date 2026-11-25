use std::collections::BTreeSet;

use crate::mem::{Bounds, Key};
use crate::table::Table;

use super::Plan;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionReason {
    Requested,
    OverlappingSource,
    OverlappingDestination,
}

impl SelectionReason {
    pub fn name(self) -> &'static str {
        match self {
            Self::Requested => "requested",
            Self::OverlappingSource => "overlapping-source",
            Self::OverlappingDestination => "overlapping-destination",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeCandidate {
    pub id: u64,
    pub level: u8,
    pub bytes: u64,
    pub first: Key,
    pub last: Key,
    pub includes_last: bool,
    pub reason: SelectionReason,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergePreview {
    pub epoch: u64,
    pub source: u8,
    pub destination: u8,
    pub input_bytes: u64,
    pub work_limit: u64,
    pub inputs: Vec<MergeCandidate>,
    pub unaffected: Vec<u64>,
}

impl MergePreview {
    pub(crate) fn new(
        epoch: u64,
        source: u8,
        scope: &Bounds,
        catalog: impl Iterator<Item = u64>,
        plan: Option<&Plan>,
        work_limit: u64,
    ) -> Self {
        let mut preview = Self {
            epoch,
            source,
            destination: source + 1,
            input_bytes: 0,
            work_limit,
            inputs: Vec::new(),
            unaffected: Vec::new(),
        };
        if let Some(plan) = plan {
            preview.input_bytes = plan.bytes;
            preview.inputs.extend(plan.inputs.iter().map(|table| candidate(table, source, scope)));
        }
        let selected: BTreeSet<_> = preview.inputs.iter().map(|entry| entry.id).collect();
        preview.unaffected.extend(catalog.filter(|id| !selected.contains(id)));
        preview.unaffected.sort_unstable();
        preview
    }
}

fn candidate(table: &Table, source: u8, scope: &Bounds) -> MergeCandidate {
    let info = table.meta();
    let reason = if info.level != source {
        SelectionReason::OverlappingDestination
    } else if info.span.intersects(scope) {
        SelectionReason::Requested
    } else {
        SelectionReason::OverlappingSource
    };
    MergeCandidate {
        id: info.id,
        level: info.level,
        bytes: info.bytes,
        first: info.span.first.clone(),
        last: info.span.last.clone(),
        includes_last: info.span.includes_last,
        reason,
    }
}
