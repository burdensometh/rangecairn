use std::collections::BTreeSet;
use std::sync::Arc;

use crate::mem::Bounds;
use crate::table::{Span, Table, LEVELS};
use crate::{invalid, Error, Result};

pub(crate) struct Plan {
    pub(crate) epoch: u64,
    pub(crate) destination: u8,
    pub(crate) inputs: Vec<Arc<Table>>,
    pub(crate) bytes: u64,
}

impl Plan {
    pub(crate) fn select(
        epoch: u64,
        source: u8,
        scope: &Bounds,
        available: &[Arc<Table>],
        work_limit: u64,
    ) -> Result<Option<Self>> {
        if source >= LEVELS - 1 {
            return Err(invalid("source level must be 0 or 1"));
        }
        scope.validate()?;
        if scope.empty() {
            return Ok(None);
        }
        let destination = source + 1;
        let mut candidates: Vec<_> = available
            .iter()
            .filter(|table| matches!(table.meta().level, level if level == source || level == destination))
            .collect();
        candidates.sort_unstable_by_key(|table| table.meta().id);
        let mut selector = Closure::default();
        for table in &candidates {
            let meta = table.meta();
            if meta.level == source && meta.span.intersects(scope) {
                selector.add(&meta.span, meta.id);
            }
        }
        if selector.ids.is_empty() {
            return Ok(None);
        }
        // Only destination files must join the closure, and only because the
        // destination level has to stay non-overlapping. Sibling source files
        // that merely overlap the envelope are deliberately *not* captured:
        // two disjoint scoped compactions therefore select disjoint source
        // sets and can run side by side instead of one absorbing the other.
        // A destination file that spans both scopes is still shared; the
        // engine serializes that job at publication and retries it, so both
        // still advance.
        loop {
            let previous = selector.ids.len();
            for table in &candidates {
                let meta = table.meta();
                if meta.level == destination
                    && !selector.ids.contains(&meta.id)
                    && selector.intersects(&meta.span)
                {
                    selector.add(&meta.span, meta.id);
                }
            }
            if previous == selector.ids.len() {
                break;
            }
        }

        let inputs: Vec<_> = candidates
            .into_iter()
            .filter(|table| selector.ids.contains(&table.meta().id))
            .cloned()
            .collect();
        let bytes = inputs.iter().try_fold(0u64, |total, table| {
            total
                .checked_add(table.meta().bytes)
                .filter(|bytes| *bytes <= work_limit)
                .ok_or_else(|| Error::Busy("compaction inputs exceed working byte limit".into()))
        })?;
        Ok(Some(Self {
            epoch,
            destination,
            inputs,
            bytes,
        }))
    }
}

#[derive(Default)]
struct Closure {
    ids: BTreeSet<u64>,
    envelope: Option<Span>,
}

impl Closure {
    fn add(&mut self, span: &Span, id: u64) {
        self.ids.insert(id);
        if let Some(envelope) = self.envelope.as_mut() {
            envelope.extend(span);
        } else {
            self.envelope = Some(span.clone());
        }
    }

    fn intersects(&self, span: &Span) -> bool {
        self.envelope.as_ref().is_some_and(|envelope| envelope.overlaps(span))
    }
}
