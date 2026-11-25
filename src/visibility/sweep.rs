use std::collections::BinaryHeap;

use crate::mem::{Direction, Interval, Sequence};

pub(super) struct Sweep {
    direction: Direction,
    intervals: Vec<Interval>,
    cursor: usize,
    active: BinaryHeap<(Sequence, usize)>,
}

impl Sweep {
    pub(super) fn new(mut intervals: Vec<Interval>, direction: Direction) -> Self {
        match direction {
            Direction::Forward => intervals.sort_unstable_by(|left, right| left.start.cmp(&right.start)),
            Direction::Reverse => intervals.sort_unstable_by(|left, right| right.end.cmp(&left.end)),
        };
        Self {
            direction,
            intervals,
            cursor: 0,
            active: BinaryHeap::new(),
        }
    }

    pub(super) fn covering(&mut self, key: &[u8]) -> Option<Sequence> {
        while let Some(range) = self.intervals.get(self.cursor) {
            let eligible = match self.direction {
                Direction::Forward => range.start.as_slice() <= key,
                Direction::Reverse => range.end.as_slice() > key,
            };
            if !eligible {
                break;
            }
            self.active.push((range.sequence, self.cursor));
            self.cursor += 1;
        }
        while let Some(&(sequence, index)) = self.active.peek() {
            if self.intervals[index].covers(key) {
                return Some(sequence);
            }
            self.active.pop();
        }
        None
    }
}
