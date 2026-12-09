use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use rangecairn::engine::{
    Database, ExplainRecordKind, ExplainStatus, FaultPoint, Observer, Options, RecordLocation,
};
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

fn point_delete(key: &[u8]) -> Mutation {
    Mutation::Delete(key.to_vec())
}

#[test]
fn explain_classifies_every_outcome_and_lists_the_deciding_sequence() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();

    let untouched = db.snapshot().unwrap().explain(b"z").unwrap();
    assert_eq!(untouched.status, ExplainStatus::NeverSeen);
    assert!(untouched.records.is_empty());

    db.commit(vec![put(b"a", b"one"), put(b"b", b"two"), put(b"m", b"mid")]).unwrap();
    db.flush().unwrap();
    // Point delete a; range delete b..n covering b and m; rewrite b afterwards.
    db.commit(vec![
        point_delete(b"a"),
        range(b"b", b"n"),
        put(b"b", b"three"),
    ])
    .unwrap();

    let view = db.snapshot().unwrap();

    let point = view.explain(b"a").unwrap();
    assert_eq!(point.status, ExplainStatus::PointDeleted);
    assert_eq!(point.records.len(), 2);
    assert_eq!(point.records[0].sequence, 1);
    assert!(matches!(point.records[0].kind, ExplainRecordKind::Put(_)));
    assert_eq!(point.records[1].sequence, 4);
    assert!(matches!(point.records[1].kind, ExplainRecordKind::PointDelete));
    assert!(point.records.iter().map(|record| record.sequence).is_sorted());

    // The range delete at seq 5 precedes the put at seq 6, so b stays visible,
    // and the deciding sequence lists all three events in commit order.
    let rewritten = view.explain(b"b").unwrap();
    assert_eq!(rewritten.status, ExplainStatus::Visible);
    assert_eq!(rewritten.value.as_deref(), Some(b"three".as_slice()));
    let sequences: Vec<_> = rewritten.records.iter().map(|record| record.sequence).collect();
    assert_eq!(sequences, vec![2, 5, 6]);
    assert!(matches!(rewritten.records[1].kind, ExplainRecordKind::RangeDelete { .. }));

    // m is inside b..n and has no later write, so the range delete wins.
    let hidden = view.explain(b"m").unwrap();
    assert_eq!(hidden.status, ExplainStatus::RangeDeleted);
    assert_eq!(hidden.records.len(), 2);
    match &hidden.records[1].kind {
        ExplainRecordKind::RangeDelete {
            origin_start, origin_end, ..
        } => {
            assert_eq!(origin_start.as_slice(), b"b");
            assert_eq!(origin_end.as_slice(), b"n");
        }
        other => panic!("expected range delete, got {other:?}"),
    }

    // The exclusive upper endpoint is not covered and was never written.
    assert_eq!(view.explain(b"n").unwrap().status, ExplainStatus::NeverSeen);
}

#[test]
fn explain_fragments_share_one_origin_after_compaction_and_snapshots_differ() {
    let root = Scratch::new();
    let db = Database::open(&root.0, options()).unwrap();
    db.commit((b'a'..=b'f').map(|key| put(&[key], &[key])).collect()).unwrap();
    let before = db.snapshot().unwrap();
    db.flush().unwrap();
    db.commit(vec![range(b"b", b"f"), put(b"d", b"new")]).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap().unwrap();
    let report = db.compact(1, &Bounds::default()).unwrap().unwrap();
    assert!(report.outputs.len() > 1, "range delete must be split across files");

    let view = db.snapshot().unwrap();

    // Every fragment of the single range delete reports the same origin.
    let mut origins = Vec::new();
    let mut fragments = Vec::new();
    for key in [b"b".as_slice(), b"c", b"d", b"e"] {
        let report = view.explain(key).unwrap();
        let range = report
            .records
            .iter()
            .find_map(|record| match &record.kind {
                ExplainRecordKind::RangeDelete {
                    fragment_start,
                    fragment_end,
                    origin_start,
                    origin_end,
                } => Some((
                    fragment_start.clone(),
                    fragment_end.clone(),
                    origin_start.clone(),
                    origin_end.clone(),
                    record.location,
                )),
                _ => None,
            })
            .unwrap();
        fragments.push((range.0.clone(), range.1.clone(), range.4));
        origins.push((range.2, range.3));
    }
    assert!(origins.windows(2).all(|pair| pair[0] == pair[1]));
    assert_eq!(origins[0].0.as_slice(), b"b");
    assert_eq!(origins[0].1.as_slice(), b"f");

    // The physical fragments differ and live in more than one table.
    let tables: std::collections::BTreeSet<_> = fragments
        .iter()
        .filter_map(|(_, _, location)| match location {
            RecordLocation::Table(id) => Some(*id),
            RecordLocation::Active => None,
        })
        .collect();
    assert!(tables.len() > 1);
    assert!(fragments.windows(2).any(|pair| pair[0].0 != pair[1].0 || pair[0].1 != pair[1].1));

    // d was rewritten after the range delete and remains visible.
    let d = view.explain(b"d").unwrap();
    assert_eq!(d.status, ExplainStatus::Visible);
    assert_eq!(d.value.as_deref(), Some(b"new".as_slice()));

    // b was only covered and stays deleted.
    assert_eq!(view.explain(b"b").unwrap().status, ExplainStatus::RangeDeleted);

    // The pre-delete snapshot keeps its own answer for the same key.
    let old_d = before.explain(b"d").unwrap();
    assert_eq!(old_d.status, ExplainStatus::Visible);
    assert_eq!(old_d.value.as_deref(), Some(b"d".as_slice()));
    assert_eq!(old_d.records.len(), 1);
    assert!(old_d.cutoff < d.cutoff);
}
