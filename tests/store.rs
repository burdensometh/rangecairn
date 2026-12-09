use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use rangecairn::engine::{Database, FaultPoint, Observer, Options};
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

/// Two disjoint key ranges compact at the same time. The merge of the lower
/// range is gated after its inputs are captured; while it is paused the upper
/// range compacts to completion. Both must publish, neither may unlink the
/// other's outputs, and a reader holding the pre-merge snapshot must keep
/// seeing the original rows throughout. A later crossing range delete must not
/// let either job overwrite the other's product, and a reopen must still serve
/// the published data.
#[test]
fn disjoint_scoped_compactions_run_side_by_side() {
    let root = Scratch::new();
    let (lower_reached_tx, lower_reached_rx) = mpsc::channel::<()>();
    let (lower_release_tx, lower_release_rx) = mpsc::channel::<()>();
    let lower_release = Mutex::new(lower_release_rx);
    // Gate only the first merge that reaches MergeBuilt, i.e. the lower-range
    // job, and only once.
    let gated = AtomicU64::new(0);
    let observer = Observer::new(move |point| {
        if point == FaultPoint::MergeBuilt && gated.swap(1, Ordering::AcqRel) == 0 {
            lower_reached_tx.send(()).unwrap();
            lower_release.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
        }
        Ok(())
    });
    let db = Arc::new(Database::with_observer(&root.0, options(), observer).unwrap());

    // Seed two clearly disjoint bands as separate L0 files.
    db.commit((b'a'..=b'd').map(|k| put(&[k], &[k])).collect()).unwrap();
    db.flush().unwrap();
    db.commit((b'w'..=b'z').map(|k| put(&[k], &[k])).collect()).unwrap();
    db.flush().unwrap();
    let old = db.snapshot().unwrap();

    // Run the lower band in a worker that pretends to be the long task. The
    // upper band compacts on the main thread and must finish first.
    let lower = Arc::clone(&db);
    let lower_scope = Bounds::new(Some(b"a".to_vec()), Some(b"e".to_vec())).unwrap();
    let long_task = std::thread::spawn(move || lower.compact(0, &lower_scope));
    lower_reached_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // The long lower job is parked after capture. Commit new data and flush
    // while it is in flight: this must not be lost or blocked by the parked
    // merge, and any files it wrote must not be collected.
    db.commit(vec![put(b"b", b"beta")]).unwrap();
    db.flush().unwrap();

    let upper_scope = Bounds::new(Some(b"v".to_vec()), Some(b"~".to_vec())).unwrap();
    let upper = db.compact(0, &upper_scope).unwrap();
    assert!(upper.is_some(), "upper disjoint merge made no progress");

    // Release the parked lower merge; both products must now be live.
    lower_release_tx.send(()).unwrap();
    let lower_report = long_task.join().unwrap().unwrap().unwrap();
    let upper_report = upper.unwrap();
    assert_ne!(lower_report.outputs, upper_report.outputs, "shared output ids");

    // The pre-merge snapshot is unchanged and still readable.
    assert_eq!(value(old.read(b"b").unwrap()).as_deref(), Some(b"b".as_slice()));
    assert_eq!(value(old.read(b"y").unwrap()).as_deref(), Some(b"y".as_slice()));

    // A crossing range delete now spans both bands' key spaces; the latest
    // view must honour it, and later writes inside the span must show through.
    db.commit(vec![range(b"c", b"x"), put(b"d", b"delta")]).unwrap();
    db.flush().unwrap();
    let view = db.snapshot().unwrap();
    assert_eq!(value(view.read(b"b").unwrap()).as_deref(), Some(b"beta".as_slice()));
    assert_eq!(value(view.read(b"d").unwrap()).as_deref(), Some(b"delta".as_slice()));
    assert_eq!(value(view.read(b"x").unwrap()).as_deref(), Some(b"x".as_slice()));
    assert_eq!(value(view.read(b"w").unwrap()), None);
    assert_eq!(value(view.read(b"m").unwrap()), None);
    assert_eq!(value(view.read(b"z").unwrap()).as_deref(), Some(b"z".as_slice()));

    // Verify every live SST is intact, and reopen sees committed state.
    db.verify().unwrap();
    let audited = db.audit().unwrap();
    assert_eq!(audited.active_ranges, 0);
    assert_eq!(audited.durable_ranges, 1);
    drop(old);
    db.collect().unwrap();
    drop(db);
    let reopened = Database::open(&root.0, options()).unwrap();
    let view = reopened.snapshot().unwrap();
    assert_eq!(value(view.read(b"b").unwrap()).as_deref(), Some(b"beta".as_slice()));
    assert_eq!(value(view.read(b"z").unwrap()).as_deref(), Some(b"z".as_slice()));
    assert_eq!(value(view.read(b"q").unwrap()), None);
}

/// A range deletion that crosses both bands puts one tombstone table in the
/// shared middle. Two scoped compactions then overlap on that single source
/// file: one publishes it, the other must re-plan rather than overwrite the
/// first job's outputs. Whatever the interleaving, both calls return without
/// error, no output identity is used twice, and the durable state stays
/// verifiable and correct after a reopen.
#[test]
fn crossing_range_delete_does_not_let_scoped_merges_clobber() {
    let root = Scratch::new();
    let db = Arc::new(Database::open(&root.0, options()).unwrap());
    db.commit((b'a'..=b'd').map(|k| put(&[k], &[k])).collect()).unwrap();
    db.flush().unwrap();
    db.commit((b'w'..=b'z').map(|k| put(&[k], &[k])).collect()).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap().unwrap();

    // One crossing batch: a tombstone c..x plus a later put at d that must
    // survive the tombstone. It flushes to a single L0 span touching both
    // bands.
    db.commit(vec![range(b"c", b"x"), put(b"d", b"delta"), put(b"b", b"beta")]).unwrap();
    db.flush().unwrap();

    let lower_scope = Bounds::new(Some(b"a".to_vec()), Some(b"e".to_vec())).unwrap();
    let upper_scope = Bounds::new(Some(b"v".to_vec()), Some(b"~".to_vec())).unwrap();
    let left = Arc::clone(&db);
    let right = Arc::clone(&db);
    let lower = std::thread::spawn(move || left.compact(0, &lower_scope));
    let upper = std::thread::spawn(move || right.compact(0, &upper_scope));
    let lower = lower.join().unwrap();
    let upper = upper.join().unwrap();
    assert!(matches!(lower, Ok(_)) && matches!(upper, Ok(_)), "a scoped merge errored");

    // Any merge that did publish owns a distinct set of output identities.
    let mut outputs = Vec::new();
    for report in [lower.unwrap(), upper.unwrap()].into_iter().flatten() {
        outputs.extend(report.outputs);
    }
    let mut unique = outputs.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(outputs.len(), unique.len(), "two jobs wrote the same output id");

    // Every live file verifies and the crossing tombstone still hides old data
    // while later writes show through.
    db.verify().unwrap();
    let view = db.snapshot().unwrap();
    assert_eq!(value(view.read(b"a").unwrap()).as_deref(), Some(b"a".as_slice()));
    assert_eq!(value(view.read(b"b").unwrap()).as_deref(), Some(b"beta".as_slice()));
    assert_eq!(value(view.read(b"d").unwrap()).as_deref(), Some(b"delta".as_slice()));
    assert_eq!(value(view.read(b"c").unwrap()), None);
    assert_eq!(value(view.read(b"w").unwrap()), None);
    assert_eq!(value(view.read(b"x").unwrap()).as_deref(), Some(b"x".as_slice()));
    assert_eq!(value(view.read(b"z").unwrap()).as_deref(), Some(b"z".as_slice()));

    // Reopening reconstructs the same published state from the manifest and
    // removes nothing that a live table still points at.
    drop(view);
    drop(db);
    let reopened = Database::open(&root.0, options()).unwrap();
    let view = reopened.snapshot().unwrap();
    assert_eq!(value(view.read(b"d").unwrap()).as_deref(), Some(b"delta".as_slice()));
    assert_eq!(value(view.read(b"w").unwrap()), None);
    assert_eq!(value(view.read(b"x").unwrap()).as_deref(), Some(b"x".as_slice()));
}

/// Force both scoped compactions to finish building before either publishes,
/// so they hold replacement tables derived from a shared crossing L0 file at
/// the same time. A single file whose span bridges both scopes necessarily
/// joins the two jobs, so one may legitimately absorb the other; what must
/// never happen is a clobbered output, a compiled-but-unowned file left
/// referenced, or a corrupt manifest. At least one job publishes, neither
/// errors, and output identities stay disjoint.
#[test]
fn simultaneous_crossing_merges_do_not_clobber() {
    let root = Scratch::new();
    let armed = Arc::new(AtomicU64::new(0));
    let arrivals = Arc::new(AtomicU64::new(0));
    let (arrive_tx, arrive_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release = Arc::new(Mutex::new(release_rx));
    let observer = {
        let armed = Arc::clone(&armed);
        let arrivals = Arc::clone(&arrivals);
        Observer::new(move |point| {
            if point == FaultPoint::MergeBuilt
                && armed.load(Ordering::Acquire) == 1
                && arrivals.fetch_add(1, Ordering::AcqRel) < 2
            {
                arrive_tx.send(()).unwrap();
                release.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
            }
            Ok(())
        })
    };
    let db = Arc::new(Database::with_observer(&root.0, options(), observer).unwrap());
    // Each band gets its own non-overlapping file. A separate L0 file holds the
    // crossing tombstone c..x plus an interior write, so its span straddles the
    // seam both scopes touch but neither scope owns wholesale.
    db.commit((b'a'..=b'd').map(|k| put(&[k], &[k])).collect()).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap();
    db.commit((b'e'..=b'f').map(|k| put(&[k], &[k])).collect()).unwrap();
    db.flush().unwrap();
    db.compact(0, &Bounds::default()).unwrap();
    db.commit(vec![range(b"c", b"x"), put(b"d", b"delta")]).unwrap();
    db.flush().unwrap();

    // Each scope owns a private band file and shares only the crossing one.
    let lower_scope = Bounds::new(Some(b"a".to_vec()), Some(b"d".to_vec())).unwrap();
    let upper_scope = Bounds::new(Some(b"e".to_vec()), Some(b"f".to_vec())).unwrap();
    armed.store(1, Ordering::Release);
    let left = Arc::clone(&db);
    let right = Arc::clone(&db);
    let lower = std::thread::spawn(move || left.compact(0, &lower_scope));
    let upper = std::thread::spawn(move || right.compact(0, &upper_scope));

    // Wait until both jobs have built their replacement tables, then release
    // every waiter so publication races under the state lock.
    arrive_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    arrive_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    release_tx.send(()).unwrap();
    release_tx.send(()).unwrap();

    let lower = lower.join().unwrap();
    let upper = upper.join().unwrap();
    assert!(matches!(lower, Ok(_)), "lower scoped merge errored");
    assert!(matches!(upper, Ok(_)), "upper scoped merge errored");
    let mut published = 0;
    let mut outputs: Vec<u64> = Vec::new();
    for report in [lower.unwrap(), upper.unwrap()].into_iter().flatten() {
        published += 1;
        outputs.extend(report.outputs);
    }
    assert!(published > 0, "neither scoped merge published");
    let mut unique = outputs.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(outputs.len(), unique.len(), "output identities collided");

    db.verify().unwrap();
    let view = db.snapshot().unwrap();
    assert_eq!(value(view.read(b"a").unwrap()).as_deref(), Some(b"a".as_slice()));
    assert_eq!(value(view.read(b"b").unwrap()).as_deref(), Some(b"b".as_slice()));
    assert_eq!(value(view.read(b"c").unwrap()), None);
    assert_eq!(value(view.read(b"d").unwrap()).as_deref(), Some(b"delta".as_slice()));
    assert_eq!(value(view.read(b"e").unwrap()), None);
    assert_eq!(value(view.read(b"f").unwrap()), None);
}
