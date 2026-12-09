use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use rangecairn::engine::{Database, GuardedOutcome, Options};
use rangecairn::mem::{Bounds, Direction, Mutation};
use rangecairn::Error;

static ID: AtomicU64 = AtomicU64::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::var_os("RANGECAIRN_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        fs::create_dir_all(&root).unwrap();
        loop {
            let id = ID.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!("rangecairn-guard-{}-{id}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("{error}"),
            }
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put(key.to_vec(), value.to_vec())
}

fn delete(key: &[u8]) -> Mutation {
    Mutation::Delete(key.to_vec())
}

fn range(start: &[u8], end: &[u8]) -> Mutation {
    Mutation::DeleteRange(start.to_vec(), end.to_vec())
}

fn bounds(start: &[u8], end: &[u8]) -> Bounds {
    Bounds::new(Some(start.to_vec()), Some(end.to_vec())).unwrap()
}

#[test]
fn untouched_range_commits_even_when_other_keys_change() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    db.commit(vec![put(b"a", b"1"), put(b"b", b"2"), put(b"c", b"3")])
        .unwrap();

    let read = db.read_range(&bounds(b"a", b"c")).unwrap();
    assert_eq!(read.baseline, 3);
    assert_eq!(
        read.snapshot
            .scan(&bounds(b"a", b"c"), Direction::Forward, 10)
            .unwrap()
            .rows
            .len(),
        2
    );

    // A write completely outside the guarded range must not block the write-back.
    db.commit(vec![put(b"z", b"9")]).unwrap();
    let outcome = db
        .commit_guarded(read.guard, vec![put(b"a", b"updated")])
        .unwrap();
    assert_eq!(outcome, GuardedOutcome::Committed { first: 5, last: 5 });
    assert_eq!(
        db.snapshot().unwrap().read(b"a").unwrap().unwrap().value,
        b"updated"
    );
}

#[test]
fn inserted_then_deleted_key_inside_range_still_conflicts() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    let read = db.read_range(&bounds(b"a", b"z")).unwrap();

    // Insert and then remove a key: the visible contents match the baseline,
    // but the range experienced an intervening write and must conflict.
    db.commit(vec![put(b"m", b"temp")]).unwrap();
    db.commit(vec![delete(b"m")]).unwrap();
    let outcome = db
        .commit_guarded(read.guard, vec![put(b"a", b"writeback")])
        .unwrap();
    assert_eq!(outcome, GuardedOutcome::Conflicted { guard: read.guard });

    // The conflict consumed no sequence: the next batch starts right after the
    // two concurrent commits.
    let commit = db.commit(vec![put(b"q", b"after")]).unwrap();
    assert_eq!(commit.first, 3);
}

#[test]
fn delete_range_crossing_into_the_guarded_span_conflicts() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    db.commit(vec![
        put(b"a", b"1"),
        put(b"b", b"2"),
        put(b"c", b"3"),
        put(b"d", b"4"),
    ])
    .unwrap();

    // A delete strictly below the guarded span is irrelevant.
    let below = db.read_range(&bounds(b"c", b"e")).unwrap();
    db.commit(vec![range(b"a", b"c")]).unwrap();
    assert_eq!(
        db.commit_guarded(below.guard, vec![put(b"c", b"ok")])
            .unwrap(),
        GuardedOutcome::Committed { first: 6, last: 6 }
    );
    db.release_guard(below.guard).unwrap();

    // A delete starting outside but crossing into the span must conflict.
    let crossed = db.read_range(&bounds(b"c", b"e")).unwrap();
    db.commit(vec![range(b"b", b"d")]).unwrap();
    assert_eq!(
        db.commit_guarded(crossed.guard, vec![put(b"c", b"stale")])
            .unwrap(),
        GuardedOutcome::Conflicted {
            guard: crossed.guard
        }
    );

    // An adjacent delete ending exactly at the lower endpoint does not intersect.
    let adjacent = db.read_range(&bounds(b"d", b"e")).unwrap();
    db.commit(vec![range(b"a", b"d")]).unwrap();
    assert!(matches!(
        db.commit_guarded(adjacent.guard, vec![put(b"d", b"fine")])
            .unwrap(),
        GuardedOutcome::Committed { .. }
    ));
}

#[test]
fn conflict_skips_the_sequence_space_and_keeps_later_commits_intact() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    let first = db.read_range(&bounds(b"a", b"z")).unwrap();
    let second = db.read_range(&bounds(b"a", b"z")).unwrap();

    db.commit(vec![put(b"a", b"concurrent")]).unwrap();

    // Both stale guards report conflicts, and neither allocates a sequence.
    for guard in [first.guard, second.guard] {
        assert_eq!(
            db.commit_guarded(guard, vec![put(b"b", b"x")]).unwrap(),
            GuardedOutcome::Conflicted { guard }
        );
    }
    let status = db.status().unwrap();
    assert_eq!(status.sequence, 1);

    // Re-reading gives a fresh baseline that commits cleanly.
    let fresh = db.read_range(&bounds(b"a", b"z")).unwrap();
    let commit = db
        .commit_guarded(fresh.guard, vec![put(b"b", b"now")])
        .unwrap();
    assert_eq!(commit, GuardedOutcome::Committed { first: 2, last: 2 });
    assert_eq!(
        db.snapshot().unwrap().read(b"b").unwrap().unwrap().value,
        b"now"
    );
}

#[test]
fn guarded_writes_remain_fully_readable_after_reopen() {
    let root = Scratch::new();
    let guard;
    {
        let db = Database::open(&root.0, Options::default()).unwrap();
        db.commit(vec![put(b"a", b"old"), put(b"b", b"keep")])
            .unwrap();
        let read = db.read_range(&bounds(b"a", b"c")).unwrap();
        guard = read.guard;
        let outcome = db
            .commit_guarded(guard, vec![put(b"a", b"new"), put(b"c", b"added")])
            .unwrap();
        assert!(matches!(outcome, GuardedOutcome::Committed { .. }));
        db.flush().unwrap();
    }

    let reopened = Database::open(&root.0, Options::default()).unwrap();
    assert_eq!(reopened.opened().replay.replayed_batches, 0);
    let snapshot = reopened.snapshot().unwrap();
    assert_eq!(snapshot.read(b"a").unwrap().unwrap().value, b"new");
    assert_eq!(snapshot.read(b"b").unwrap().unwrap().value, b"keep");
    assert_eq!(snapshot.read(b"c").unwrap().unwrap().value, b"added");

    // Process-local guards do not survive a restart.
    assert!(matches!(
        reopened.commit_guarded(guard, vec![put(b"a", b"late")]),
        Err(Error::Stale(_))
    ));
    assert!(matches!(
        reopened.release_guard(guard),
        Err(Error::Stale(_))
    ));

    // Reopened history starts fresh: current writes act as the new baseline.
    let read = reopened.read_range(&bounds(b"a", b"z")).unwrap();
    assert!(matches!(
        reopened
            .commit_guarded(read.guard, vec![put(b"d", b"durable")])
            .unwrap(),
        GuardedOutcome::Committed { .. }
    ));
}

#[test]
fn point_writes_on_range_boundaries_follow_half_open_semantics() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    db.commit(vec![put(b"a", b"1"), put(b"m", b"2")]).unwrap();
    let read = db.read_range(&bounds(b"a", b"m")).unwrap();

    // Upper endpoint is excluded, so writing exactly at m is outside the range.
    db.commit(vec![put(b"m", b"outside")]).unwrap();
    assert!(matches!(
        db.commit_guarded(read.guard, vec![put(b"a", b"a2")])
            .unwrap(),
        GuardedOutcome::Committed { .. }
    ));

    // Lower endpoint is included.
    let read = db.read_range(&bounds(b"a", b"m")).unwrap();
    db.commit(vec![put(b"a", b"touched")]).unwrap();
    assert_eq!(
        db.commit_guarded(read.guard, vec![put(b"b", b"b2")])
            .unwrap(),
        GuardedOutcome::Conflicted { guard: read.guard }
    );
}

#[test]
fn released_guard_cannot_commit_and_history_is_reclaimed() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    let read = db.read_range(&bounds(b"a", b"z")).unwrap();
    db.release_guard(read.guard).unwrap();

    assert!(matches!(
        db.commit_guarded(read.guard, vec![put(b"a", b"x")]),
        Err(Error::Stale(_))
    ));
    assert!(matches!(db.release_guard(read.guard), Err(Error::Stale(_))));

    // Releasing twice and unknown ids are both stale.
    assert!(matches!(db.release_guard(9_999), Err(Error::Stale(_))));
}

#[test]
fn history_capacity_refusal_leaves_database_writable_and_sequences_intact() {
    let root = Scratch::new();
    let db = Database::open(&root.0, Options::default()).unwrap();
    // The retained-history window while a guard is open is 65 536 operations.
    let read = db.read_range(&bounds(b"a", b"z")).unwrap();
    let span = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut committed = 0u64;
    let mut key = 0u64;
    let result = loop {
        let ops: Vec<Mutation> = span
            .iter()
            .map(|_| {
                key += 1;
                let name = format!("k{key:08}");
                put(name.as_bytes(), b"v")
            })
            .collect();
        match db.commit(ops.clone()) {
            Ok(_) => committed += ops.len() as u64,
            Err(error) => break Err(error),
        }
        if committed > 70_000 {
            break Ok(());
        }
    };
    // The window must refuse before overflowing, not accept an unbounded history.
    let busy = result.expect_err("expected the conflict history window to fill");
    assert!(matches!(busy, Error::Busy(_)), "{busy:?}");

    let before = db.status().unwrap();
    assert_eq!(before.sequence, committed);
    assert!(
        before.writable,
        "a pre-flight refusal must not poison the writer"
    );

    // Releasing the guard drains the retained history and commits work again.
    db.release_guard(read.guard).unwrap();
    let next = db.commit(vec![put(b"after", b"ok")]).unwrap();
    assert_eq!(
        next.first,
        committed + 1,
        "the refusal consumed no sequence"
    );
    assert!(db.status().unwrap().writable);
}

#[test]
fn guard_limit_is_enforced_and_flush_does_not_invalidate_guards() {
    let root = Scratch::new();
    let limited = Database::open(
        std::path::Path::new(&root.0).join("limited"),
        Options {
            max_guards: 2,
            ..Options::default()
        },
    )
    .unwrap();
    let first = limited.read_range(&bounds(b"a", b"z")).unwrap();
    let second = limited.read_range(&bounds(b"a", b"z")).unwrap();
    assert!(matches!(
        limited.read_range(&bounds(b"a", b"z")),
        Err(Error::Busy(_))
    ));
    limited.release_guard(first.guard).unwrap();

    // A committed write followed by a flush still conflicts with the open guard:
    // conflict evidence lives in process history, not only the memtable.
    limited.commit(vec![put(b"a", b"before flush")]).unwrap();
    limited.flush().unwrap();
    assert_eq!(
        limited
            .commit_guarded(second.guard, vec![put(b"b", b"x")])
            .unwrap(),
        GuardedOutcome::Conflicted {
            guard: second.guard
        }
    );

    // A guard opened after the flush uses the new baseline and commits cleanly.
    let fresh = limited.read_range(&bounds(b"a", b"z")).unwrap();
    assert!(matches!(
        limited
            .commit_guarded(fresh.guard, vec![put(b"b", b"y")])
            .unwrap(),
        GuardedOutcome::Committed { .. }
    ));
}
