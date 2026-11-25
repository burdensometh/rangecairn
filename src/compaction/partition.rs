use crate::mem::{Frozen, Interval, Key};
use crate::table::MAX_TABLES;
use crate::{invalid, Error, Result};

pub(super) fn split(records: Frozen, target_keys: usize) -> Result<Vec<Frozen>> {
    if target_keys == 0 {
        return Err(invalid("target table keys must be positive"));
    }
    let cuts = cuts_for(&records, target_keys);
    if cuts.len() >= MAX_TABLES {
        return Err(Error::Busy("merge would exceed the table count limit".into()));
    }
    let mut output: Vec<_> = (0..=cuts.len()).map(|_| Frozen::default()).collect();
    for point in records.points {
        let partition = cuts.partition_point(|cut| cut <= &point.key);
        output[partition].points.push(point);
    }
    scatter_ranges(records.intervals, &cuts, &mut output);
    output.retain(|partition| !partition.empty());
    Ok(output)
}

fn cuts_for(records: &Frozen, target_keys: usize) -> Vec<Key> {
    let mut point_keys = records.points.iter().map(|record| &record.key).peekable();
    let mut range_keys = records.intervals.iter().map(|record| &record.start).peekable();
    let mut previous: Option<&Key> = None;
    let mut unique = 0;
    let mut cuts = Vec::new();
    loop {
        let key = match (point_keys.peek(), range_keys.peek()) {
            (Some(left), Some(right)) if left <= right => point_keys.next(),
            (Some(_), Some(_)) | (None, Some(_)) => range_keys.next(),
            (Some(_), None) => point_keys.next(),
            (None, None) => break,
        };
        if previous == key {
            continue;
        }

        if unique != 0 && unique % target_keys == 0 {
            cuts.push(key.unwrap().clone());
        }
        unique += 1;
        previous = key;
    }
    cuts
}

fn scatter_ranges(ranges: Vec<Interval>, cuts: &[Key], partitions: &mut [Frozen]) {
    for interval in ranges {
        let first = cuts.partition_point(|cut| cut <= &interval.start);
        let last = cuts.partition_point(|cut| cut < &interval.end);
        for (index, partition) in partitions.iter_mut().enumerate().take(last + 1).skip(first) {
            let lower = index.checked_sub(1).map(|previous| cuts[previous].as_slice());
            let upper = cuts.get(index).map(Vec::as_slice);
            if let Some(fragment) = interval.clip(lower, upper) {
                partition.intervals.push(fragment);
            }
        }
    }

    for partition in partitions {
        partition.intervals.sort_unstable_by(Interval::compare);
        partition.intervals.dedup();
    }
}
