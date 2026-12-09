use crate::mem::{Key, Row, Sequence, Version, MAX_KEY};
use crate::{invalid, Result};

use super::Snapshot;

const MAX_LOOKUP_KEYS: usize = 65_536;

impl Snapshot {
    pub fn lookup(&self, input: &[Key]) -> Result<Vec<Option<Row>>> {
        if input.len() > MAX_LOOKUP_KEYS {
            return Err(invalid("lookup accepts at most 65536 keys"));
        }
        if input.iter().any(|key| key.len() > MAX_KEY) {
            return Err(invalid("lookup key exceeds 1024 bytes"));
        }
        let layout = Layout::new(input);
        let keys: Vec<_> = layout.groups.iter().map(|group| group.key).collect();
        let mut newest: Vec<Option<Version>> = vec![None; keys.len()];
        let mut covering: Vec<Option<Sequence>> = vec![None; keys.len()];
        for mem in &self.mems {
            for (slot, key) in newest.iter_mut().zip(keys.iter()) {
                if let Some(version) = mem.point(key, self.cutoff) {
                    super::update(slot, version)?;
                }
            }
            for (slot, key) in covering.iter_mut().zip(keys.iter()) {
                *slot = (*slot).max(mem.covering(key, self.cutoff));
            }
        }

        for table in &self.tables {
            table.lookup_points(&keys, self.cutoff, &mut newest)?;
            table.lookup_ranges(&keys, self.cutoff, &mut covering)?;
        }
        let output = layout.restore(newest, covering);
        Ok(output)
    }
}

struct Layout<'a> {
    groups: Vec<Group<'a>>,
    positions: Vec<usize>,
}

struct Group<'a> {
    key: &'a [u8],
    start: usize,
    end: usize,
}

impl<'a> Layout<'a> {
    fn new(keys: &'a [Key]) -> Self {
        let mut positions: Vec<_> = (0..keys.len()).collect();
        positions.sort_unstable_by(|left, right| keys[*left].cmp(&keys[*right]));
        let mut groups = Vec::new();
        let mut start = 0;
        while start < positions.len() {
            let key = keys[positions[start]].as_slice();
            let count = positions[start..].partition_point(|index| keys[*index].as_slice() == key);
            let end = start + count;
            groups.push(Group { key, start, end });
            start = end;
        }
        Self { groups, positions }
    }

    fn restore(self, versions: Vec<Option<Version>>, covering: Vec<Option<Sequence>>) -> Vec<Option<Row>> {
        let mut results = vec![None; self.positions.len()];
        for ((group, version), coverage) in self.groups.into_iter().zip(versions).zip(covering) {
            let picked = version
                .filter(|version| coverage.is_none_or(|sequence| sequence <= version.sequence))
                .and_then(|version| version.row(group.key.to_vec()));
            if let Some(row) = picked {
                let mut positions = self.positions[group.start..group.end].iter();
                let first = *positions.next().unwrap();
                for &index in positions {
                    results[index] = Some(row.clone());
                }
                results[first] = Some(row);
            }
        }
        results
    }
}
