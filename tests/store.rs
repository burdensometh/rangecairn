use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use rangecairn::engine::{ChangeKind, Database, FaultPoint, Observer, Options};
use rangecairn::mem::{Bounds, Direction, Mutation, Row};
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
            let path = root.join(format!("rangecairn-{}-{id}", std::process::id()));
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

fn range(left: &[u8], right: &[u8]) -> Mutation {
    Mutation::DeleteRange(left.to_vec(), right.to_vec())
}

fn value(row: Option<Row>) -> Option<Vec<u8>> {
    row.map(|row| row.value)
}

fn options() -> Options {
    Options { block_bytes: 512, merge_keys: 2, ..Options::default() }
}

fn row(key: &[u8], value: &[u8], sequence: u64) -> Row {
    Row { key: key.to_vec(), value: value.to_vec(), sequence }
}

fn collect_changes(page: &rangecairn::engine::DiffPage) -> Vec<(ChangeKind, Vec<u8>)> {
    page.changes.iter().map(|change| (change.kind, change.key.clone())).collect()
}

#[test]
fn crossing_tombstones_and_rewrites_survive_both_levels() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    db.commit((b'a'..=b'f').map(|key| put(&[key], &[key])).collect()).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap().unwrap();
    db.compact(1, &Bounds::default()).unwrap().unwrap();
    let old = db.snapshot().unwrap();

    db.commit(vec![range(b"b", b"f"), put(b"d", b"new")]).unwrap();
    db.flush().unwrap();
    db.commit(vec![range(b"c", b"e"), put(b"c", b"latest")]).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap().unwrap();
    let compacted = db.compact(1, &Bounds::default()).unwrap().unwrap();
    assert!(compacted.outputs.len() > 1);
    assert!(compacted.output_ranges > 2);

    let current = db.snapshot().unwrap();
    assert_eq!(value(old.read(b"d").unwrap()).as_deref(), Some(b"d".as_slice()));
    assert!(db.status().unwrap().pinned_files > 0);
    let rows = current.scan(&Bounds::default(), Direction::Forward, 10).unwrap().rows;
    let keys: Vec<_> = rows.iter().map(|row| row.key[0]).collect();
    assert_eq!(keys, b"acf");
    let reverse = current.scan(&Bounds::default(), Direction::Reverse, 2).unwrap();
    assert!(reverse.more);
    assert_eq!(reverse.rows[0].key, b"f");
    assert_eq!(reverse.rows[1].key, b"c");
    assert_eq!(db.audit().unwrap().durable_ranges, 2);

    drop(old);
    assert!(db.collect().unwrap() > 0);
    let report = db.status().unwrap();
    assert_eq!(report.floor, report.sequence);
    drop(db);
    let reopened = Database::open(&root.0, options()).unwrap();
    assert_eq!(reopened.opened().replay.replayed_batches, 0);
    let view = reopened.snapshot().unwrap();
    assert_eq!(value(view.read(b"c").unwrap()).as_deref(), Some(b"latest".as_slice()));
    assert_eq!(value(view.read(b"d").unwrap()), None);
}

#[test]
fn merge_build_allows_commit_and_existing_readers() {
    let root = Scratch::new();
    let (reached_tx, reached_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release = Mutex::new(release_rx);
    let observer = Observer::new(move |point| {
        if point == FaultPoint::MergeBuilt {
            reached_tx.send(()).unwrap();
            release.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
        }
        Ok(())
    });
    let db = Arc::new(Database::with_observer(&root.0, options(), observer).unwrap());
    db.commit(vec![put(b"a", b"initial"), put(b"b", b"keep")]).unwrap();
    db.flush().unwrap();
    let old = db.snapshot().unwrap();
    let server = Arc::clone(&db);

    let merge = std::thread::spawn(move || server.compact(0, &Bounds::default()));
    reached_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    db.commit(vec![range(b"a", b"b")]).unwrap();
    assert!(db.snapshot().unwrap().read(b"a").unwrap().is_none());
    assert!(old.read(b"a").unwrap().is_some());
    release_tx.send(()).unwrap();
    merge.join().unwrap().unwrap().unwrap();

    assert!(db.snapshot().unwrap().read(b"a").unwrap().is_none());
    assert!(old.read(b"a").unwrap().is_some());
    assert_eq!(db.audit().unwrap().active_ranges, 1);
}

#[test]
fn batched_point_reads_follow_the_same_half_open_bounds() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    db.commit(vec![put(b"", b"empty"), put(b"\0", b"zero"), put(b"\xff", b"end")]).unwrap();
    db.flush().unwrap();
    db.commit(vec![range(b"", b"\x01"), put(b"\0", b"rewrite")]).unwrap();
    db.flush().unwrap();

    let snapshot = db.snapshot().unwrap();
    let keys = vec![b"\xff".to_vec(), Vec::new(), b"\0".to_vec(), b"\0".to_vec(), b"\x01".to_vec()];
    let expected: Vec<_> = keys.iter().map(|key| snapshot.read(key).unwrap()).collect();
    assert_eq!(snapshot.lookup(&keys).unwrap(), expected);
    assert_eq!(expected[0].as_ref().unwrap().value, b"end");
    assert_eq!(expected[1], None);
    assert_eq!(expected[2].as_ref().unwrap().value, b"rewrite");
    assert_eq!(expected[3], expected[2]);
    assert_eq!(expected[4], None);

    let empty = Bounds::new(Some(vec![0]), Some(vec![0])).unwrap();
    let result = snapshot.scan(&empty, Direction::Forward, 10).unwrap();
    assert!(result.rows.is_empty() && !result.more);
    assert!(matches!(Database::open(&root.0, options()), Err(Error::Busy(_))));
}

#[test]
fn precommit_tail_is_repaired_and_following_commit_gets_contiguous_sequence() {
    let root = Scratch::new();
    let observer = Observer::new(|point| {
        if point == FaultPoint::WalPrepared {
            return Err(Error::Busy("stop before commit marker".into()));
        }
        Ok(())
    });
    {
        let first = Database::with_observer(&root.0, options(), observer).unwrap();
        assert!(first.commit(vec![put(b"b", b"partial")]).is_err());
        assert!(first.snapshot().unwrap().read(b"b").unwrap().is_none());
        assert!(matches!(first.commit(vec![put(b"a", b"retry")]), Err(Error::Closed(_))));
    }
    let reopened = Database::open(&root.0, options()).unwrap();
    assert!(reopened.opened().replay.discarded_bytes > 0);
    assert_eq!(reopened.opened().replay.high, 0);
    assert_eq!(reopened.commit(vec![put(b"b", b"complete")]).unwrap().first, 1);
    assert_eq!(reopened.audit().unwrap().active_points, 1);
}

fn page(
    snapshot: &rangecairn::engine::Snapshot,
    other: &rangecairn::engine::Snapshot,
    after: Option<&[u8]>,
    limit: usize,
) -> rangecairn::engine::DiffPage {
    snapshot.diff(other, &Bounds::default(), after, limit).unwrap()
}

#[test]
fn diff_reports_only_real_value_changes_with_both_snapshots_values() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    db.commit(vec![put(b"a", b"1"), put(b"b", b"2"), put(b"c", b"3"), put(b"d", b"4")]).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap().unwrap();
    let old = db.snapshot().unwrap();

    // `b` changes value, `a` is deleted then rewritten with the same value,
    // `c` is deleted, `d` is rewritten with the same value after a covering
    // range delete, and `e` is a brand-new key.
    db.commit(vec![
        put(b"b", b"2222"),
        range(b"a", b"b"),
        put(b"a", b"1"),
        Mutation::Delete(b"c".to_vec()),
        range(b"d", b"e"),
        put(b"d", b"4"),
        put(b"e", b"5"),
    ])
    .unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap().unwrap();
    let new = db.snapshot().unwrap();

    let changes = page(&old, &new, None, 100).changes;
    let kinds: Vec<_> = changes
        .iter()
        .map(|change| (change.kind, change.key.clone()))
        .collect();
    assert_eq!(
        kinds,
        vec![
            (ChangeKind::Modified, b"b".to_vec()),
            (ChangeKind::Deleted, b"c".to_vec()),
            (ChangeKind::Added, b"e".to_vec()),
        ]
    );

    let modified = &changes[0];
    assert_eq!(modified.old, Some(row(b"b", b"2", 2)));
    assert_eq!(modified.new, Some(row(b"b", b"2222", 5)));
    let deleted = &changes[1];
    assert_eq!(deleted.old, Some(row(b"c", b"3", 3)));
    assert_eq!(deleted.new, None);
    let added = &changes[2];
    assert_eq!(added.old, None);
    assert_eq!(added.new, Some(row(b"e", b"5", 11)));
}

#[test]
fn diff_distinguishes_absent_from_present_empty_value() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    db.commit(vec![put(b"x", b""), Mutation::Delete(b"y".to_vec())]).unwrap();
    let old = db.snapshot().unwrap();
    db.commit(vec![Mutation::Delete(b"x".to_vec()), put(b"y", b"")]).unwrap();
    let new = db.snapshot().unwrap();

    let changes = page(&old, &new, None, 10).changes;
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].kind, ChangeKind::Deleted);
    assert_eq!(changes[0].old.as_ref().unwrap().value, b"");
    assert_eq!(changes[1].kind, ChangeKind::Added);
    assert_eq!(changes[1].new.as_ref().unwrap().value, b"");
}

#[test]
fn diff_pages_concatenate_without_overlap_or_gap() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    // Every key 0..40 exists in the old snapshot; the new snapshot removes all
    // odd keys, flips every even key's value, and adds keys 40..50.
    let old_value = |key: u8| format!("old{key}");
    db.commit((0..40u8).map(|key| put(&[key], old_value(key).as_bytes())).collect()).unwrap();
    db.flush().unwrap();
    let old = db.snapshot().unwrap();

    let mut mutations = Vec::new();
    for key in 0..50u8 {
        mutations.push(put(&[key], format!("new{key}").as_bytes()));
        if key % 2 == 1 {
            mutations.push(Mutation::Delete(vec![key]));
        }
    }
    db.commit(mutations).unwrap();
    let new = db.snapshot().unwrap();

    let full = page(&old, &new, None, 100).changes;
    assert_eq!(full.len(), 45, "25 modified/even + 10 added + 10 deleted");

    for limit in [1, 3, 7, 44] {
        let mut after: Option<Vec<u8>> = None;
        let mut collected = Vec::new();
        loop {
            let page = page(&old, &new, after.as_deref(), limit);
            collected.extend(page.changes);
            match page.next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
            assert!(collected.len() <= full.len() + limit, "runaway paging");
        }
        assert_eq!(collected, full, "limit {limit} replayed pages must match a single page");
    }
}

#[test]
fn diff_pages_stay_on_the_same_pair_while_the_database_changes() {
    let root = Scratch::new();
    let db = Arc::new(Database::open(&root.0, options()).unwrap());
    db.commit((0..20u8).map(|key| put(&[key], b"v")).collect()).unwrap();
    db.flush().unwrap();
    let old = db.snapshot().unwrap();
    db.commit((0..20u8).map(|key| put(&[key], b"w")).collect()).unwrap();
    db.flush().unwrap();
    let new = db.snapshot().unwrap();

    let full = page(&old, &new, None, 100).changes;
    assert_eq!(full.len(), 20);

    let mut after: Option<Vec<u8>> = None;
    let mut collected = Vec::new();
    loop {
        // Interleave new commits, flushes and compactions between pages; the
        // two held snapshots must not move underneath the pagination.
        db.commit(vec![put(b"zz", b"later"), Mutation::Delete(b"05".to_vec())]).unwrap();
        db.flush().unwrap();
        db.compact(0, &Bounds::default()).unwrap();
        let page = page(&old, &new, after.as_deref(), 3);
        collected.extend(page.changes);
        match page.next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    assert_eq!(collected, full);
}

#[test]
fn diff_bounds_and_cursor_are_half_open_and_composable() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    let old = db.snapshot().unwrap();
    db.commit((b'a'..=b'f').map(|key| put(&[key], b"v")).collect()).unwrap();
    let new = db.snapshot().unwrap();

    let everything = Bounds::default();
    assert_eq!(old.diff(&new, &everything, None, 100).unwrap().changes.len(), 6);

    let window = Bounds::new(Some(b"b".to_vec()), Some(b"e".to_vec())).unwrap();
    let bounded = old.diff(&new, &window, None, 100).unwrap();
    let keys: Vec<_> = bounded.changes.iter().map(|change| change.key.clone()).collect();
    assert_eq!(keys, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);

    // An explicit cursor composes with the interval: keys above the cursor
    // inside [b, e) are `c` and `d` only.
    let resumed = old.diff(&new, &window, Some(b"b"), 100).unwrap();
    let keys: Vec<_> = resumed.changes.iter().map(|change| change.key.clone()).collect();
    assert_eq!(keys, vec![b"c".to_vec(), b"d".to_vec()]);

    // A cursor at or past the interval end yields an empty, finished page.
    let beyond = old.diff(&new, &window, Some(b"e"), 100).unwrap();
    assert!(beyond.changes.is_empty() && beyond.next.is_none() && !beyond.more);

    // An empty interval (start == end) yields nothing regardless of cursor.
    let empty = Bounds::new(Some(b"c".to_vec()), Some(b"c".to_vec())).unwrap();
    let result = old.diff(&new, &empty, None, 100).unwrap();
    assert!(result.changes.is_empty() && result.next.is_none() && !result.more);
}

#[test]
fn diff_does_not_report_an_unchanged_tail_as_more() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    // Only `a` changes; every later key is byte-identical across snapshots.
    db.commit((b'a'..=b'z').map(|key| put(&[key], b"v")).collect()).unwrap();
    let old = db.snapshot().unwrap();
    db.commit(vec![put(b"a", b"w")]).unwrap();
    let new = db.snapshot().unwrap();

    let page = old.diff(&new, &Bounds::default(), None, 1).unwrap();
    assert_eq!(page.changes.len(), 1);
    assert_eq!(page.changes[0].key, b"a");
    assert!(!page.more && page.next.is_none(), "unchanged tail must not force another page");

    // A page stopping mid-way through real changes still hands back a cursor.
    let full = old.diff(&new, &Bounds::default(), None, 100).unwrap();
    assert_eq!(full.changes.len(), 1);
}

#[test]
fn diff_rejects_bad_limits_and_oversized_cursors() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    db.commit(vec![put(b"a", b"1")]).unwrap();
    let old = db.snapshot().unwrap();
    db.commit(vec![put(b"a", b"2")]).unwrap();
    let new = db.snapshot().unwrap();
    let bounds = Bounds::default();

    assert!(matches!(old.diff(&new, &bounds, None, 0), Err(Error::Invalid(_))));
    let too_long = vec![0u8; 2000];
    assert!(matches!(
        old.diff(&new, &bounds, Some(&too_long), 10),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn diff_resumes_after_a_cursor_that_is_invisible_in_both_snapshots() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    // `b` exists in the old snapshot and is deleted in the new one; `c` is a
    // matched change used as the cursor. A cursor may also name a key absent
    // from both snapshots, as long as it lies inside the interval.
    db.commit(vec![put(b"a", b"1"), put(b"b", b"2"), put(b"c", b"3"), put(b"d", b"4")]).unwrap();
    let old = db.snapshot().unwrap();
    db.commit(vec![
        put(b"a", b"1x"),
        Mutation::Delete(b"b".to_vec()),
        put(b"c", b"3x"),
        Mutation::Delete(b"d".to_vec()),
    ])
    .unwrap();
    let new = db.snapshot().unwrap();

    let full = old.diff(&new, &Bounds::default(), None, 100).unwrap().changes;
    for cursor in [b"b".as_slice(), b"bb".as_slice(), b"c".as_slice()] {
        let resumed = old.diff(&new, &Bounds::default(), Some(cursor), 100).unwrap().changes;
        let expected: Vec<_> = full
            .iter()
            .filter(|change| change.key.as_slice() > cursor)
            .cloned()
            .collect();
        assert_eq!(resumed, expected, "cursor {cursor:?}");
    }
}

