use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use rangecairn::engine::{Database, FaultPoint, Observer, Options};
use rangecairn::mem::{Direction, Mutation};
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
            let path = root.join(format!("rangecairn-s17-{}-{id}", std::process::id()));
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

fn small_options() -> Options {
    Options { block_bytes: 512, merge_keys: 2, ..Options::default() }
}

fn wait_channel<T: Send>(rx: &mpsc::Receiver<T>, label: &str) -> T {
    rx.recv_timeout(Duration::from_secs(15))
        .unwrap_or_else(|error| panic!("timed out waiting for {label}: {error}"))
}

/// A gate that blocks the first FlushBuilt notification until the test releases it.
fn first_flush_gate() -> (
    Observer,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (arrived_tx, arrived_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release = Mutex::new(release_rx);
    let fired = AtomicBool::new(false);
    let observer = Observer::new(move |point| {
        if point == FaultPoint::FlushBuilt && !fired.swap(true, Ordering::AcqRel) {
            arrived_tx.send(()).unwrap();
            release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .expect("flush gate release");
        }
        Ok(())
    });
    (observer, arrived_rx, release_tx)
}

#[test]
fn commits_keep_flowing_while_a_generation_is_flushing() {
    let root = Scratch::new();
    let (observer, arrived, release) = first_flush_gate();
    let db = Arc::new(Database::with_observer(&root.0, small_options(), observer).unwrap());
    db.commit(vec![put(b"a", b"1")]).unwrap();

    let flush_db = Arc::clone(&db);
    let flush = std::thread::spawn(move || flush_db.flush());
    wait_channel(&arrived, "first flush built");

    // The flush thread is parked inside the fault gate. A small write on another thread
    // must complete promptly instead of waiting for the flush to finish.
    let (write_tx, write_rx) = mpsc::channel::<(Result<(), String>, Duration)>();
    let writer_db = Arc::clone(&db);
    let writer = std::thread::spawn(move || {
        let started = Instant::now();
        let result = writer_db
            .commit(vec![put(b"b", b"2"), put(b"c", b"3")])
            .map(|_| ())
            .map_err(|error| error.to_string());
        let elapsed = started.elapsed();
        write_tx.send((result, elapsed)).unwrap();
    });
    let (result, elapsed) = write_rx.recv_timeout(Duration::from_secs(5)).expect("write blocked on flush");
    result.unwrap();
    assert!(elapsed < Duration::from_secs(5), "write took {elapsed:?} while flush was gated");
    writer.join().unwrap();

    // The in-flight snapshot already sees writes that landed after the frozen generation.
    let live = db.snapshot().unwrap();
    assert_eq!(live.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(live.read(b"b").unwrap().unwrap().value, b"2");
    assert_eq!(live.read(b"c").unwrap().unwrap().value, b"3");
    assert_eq!(db.backlog().unwrap().pending_generations, 1);

    release.send(()).unwrap();
    let report = flush.join().unwrap().unwrap();
    assert_eq!(report.new_table, Some(1));
    assert_eq!(report.operations, 1);
    assert_eq!(db.status().unwrap().pending_generations, 0);
    assert_eq!(db.status().unwrap().floor, 1);

    // Drain the generation holding b/c, then reopen: every acknowledged write survives.
    let report = db.flush().unwrap();
    assert_eq!(report.floor, 3);
    drop(db);
    let reopened = Database::open(&root.0, small_options()).unwrap();
    assert_eq!(reopened.opened().replay.replayed_batches, 0);
    let view = reopened.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(view.read(b"b").unwrap().unwrap().value, b"2");
    assert_eq!(view.read(b"c").unwrap().unwrap().value, b"3");
    assert!(reopened.audit().unwrap().active_points == 0);
}

#[test]
fn backpressure_rejects_with_retry_hint_and_drains() {
    let root = Scratch::new();
    let options = Options {
        block_bytes: 512,
        merge_keys: 2,
        max_active_bytes: 36,
        retry_after_ms: 50,
        ..Options::default()
    };
    let (observer, arrived, release) = first_flush_gate();
    let db = Arc::new(Database::with_observer(&root.0, options.clone(), observer).unwrap());
    // The initial batch encodes 11 bytes and is frozen into generation 1 while gated.
    db.commit(vec![put(b"a", b"1")]).unwrap();

    let flush_db = Arc::clone(&db);
    let flush = std::thread::spawn(move || flush_db.flush());
    wait_channel(&arrived, "gated flush");

    // Each kN put encodes 12 bytes. With a 36-byte active budget the fresh active table
    // admits k0..k2 (36 bytes) and rejects k3 with a retry hint.
    let mut rejected: Option<Error> = None;
    for index in 0..8u8 {
        let key = format!("k{index}").into_bytes();
        match db.commit(vec![Mutation::Put(key, b"v".to_vec())]) {
            Ok(_) => {}
            Err(error) => {
                assert!(matches!(error, Error::Busy(_)), "expected busy backpressure, got {error:?}");
                assert_eq!(error.retry_after_ms(), Some(50), "missing retry hint: {error}");
                assert!(error.to_string().contains("retry-after=50ms"), "hint not wire-readable: {error}");
                rejected = Some(error);
                break;
            }
        }
    }
    let rejected = rejected.expect("backlog cap never triggered");
    assert_eq!(rejected.retry_after_ms(), Some(50));
    assert_eq!(db.backlog().unwrap().pending_generations, 1);

    // Honour the advertised hint, then let the gated generation publish and drain the
    // active generation so capacity returns.
    std::thread::sleep(Duration::from_millis(50));
    release.send(()).unwrap();
    flush.join().unwrap().unwrap();
    db.flush().unwrap();

    // The rejected k3 write is retried successfully once the backlog has drained; sequence
    // space stays contiguous (the rejected attempt never reached the WAL).
    let commit = db.commit(vec![put(b"k3", b"late")]).unwrap();
    assert_eq!(commit.first, 5);
    assert_eq!(commit.last, 5);
    db.flush().unwrap();

    drop(db);
    let reopened = Database::open(&root.0, options).unwrap();
    assert_eq!(reopened.opened().replay.replayed_batches, 0);
    let view = reopened.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(view.read(b"k3").unwrap().unwrap().value, b"late");
    for index in 0..3u8 {
        let key = format!("k{index}").into_bytes();
        assert_eq!(view.read(&key).unwrap().unwrap().value, b"v", "k{index} lost");
    }
    assert!(reopened.audit().is_ok());
}

#[test]
fn pending_generation_count_cap_reports_retry_hint() {
    let root = Scratch::new();
    let options = Options {
        block_bytes: 512,
        merge_keys: 2,
        max_pending_generations: 1,
        retry_after_ms: 12,
        ..Options::default()
    };
    let (observer, arrived, release) = first_flush_gate();
    let db = Arc::new(Database::with_observer(&root.0, options, observer).unwrap());
    db.commit(vec![put(b"a", b"1")]).unwrap();

    let flush_db = Arc::clone(&db);
    let flush = std::thread::spawn(move || flush_db.flush());
    wait_channel(&arrived, "gated flush");

    // One generation is already pending: the depth cap rejects further writes with a hint.
    let error = db
        .commit(vec![put(b"b", b"2")])
        .expect_err("generation cap should reject");
    assert!(matches!(error, Error::Busy(_)));
    assert_eq!(error.retry_after_ms(), Some(12));

    release.send(()).unwrap();
    flush.join().unwrap().unwrap();
    db.commit(vec![put(b"b", b"2")]).unwrap();
    db.flush().unwrap();

    drop(db);
    let reopened = Database::open(&root.0, small_options()).unwrap();
    let view = reopened.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(view.read(b"b").unwrap().unwrap().value, b"2");
}

#[test]
fn out_of_order_builds_publish_in_freeze_order_and_snapshots_stay_stable() {
    let root = Scratch::new();
    let (first_built_tx, first_built_rx) = mpsc::channel::<()>();
    let (second_built_tx, second_built_rx) = mpsc::channel::<()>();
    let (release_first_tx, release_first_rx) = mpsc::channel::<()>();
    let (release_second_tx, release_second_rx) = mpsc::channel::<()>();
    let release_first = Mutex::new(release_first_rx);
    let release_second = Mutex::new(release_second_rx);
    let stage = AtomicU64::new(0);
    let observer = Observer::new(move |point| {
        if point != FaultPoint::FlushBuilt {
            return Ok(());
        }
        let which = stage.fetch_add(1, Ordering::AcqRel);
        if which == 0 {
            first_built_tx.send(()).unwrap();
            release_first
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .expect("release first");
        } else if which == 1 {
            second_built_tx.send(()).unwrap();
            release_second
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .expect("release second");
        }
        Ok(())
    });

    let db = Arc::new(Database::with_observer(&root.0, small_options(), observer).unwrap());
    db.commit(vec![put(b"a", b"1"), put(b"b", b"2")]).unwrap();

    let db1 = Arc::clone(&db);
    let flush1 = std::thread::spawn(move || db1.flush());
    wait_channel(&first_built_rx, "generation 1 built");

    // A snapshot at sequence 2 must keep seeing the original two rows even after the
    // second generation commits and the flushes complete.
    let old_snapshot = db.snapshot().unwrap();
    assert_eq!(old_snapshot.sequence(), 2);
    assert_eq!(old_snapshot.read(b"a").unwrap().unwrap().value, b"1");

    db.commit(vec![put(b"c", b"3"), put(b"a", b"new")]).unwrap();
    let latest_during = db.snapshot().unwrap();
    assert_eq!(latest_during.sequence(), 4);
    assert_eq!(latest_during.read(b"a").unwrap().unwrap().value, b"new");
    assert_eq!(latest_during.read(b"c").unwrap().unwrap().value, b"3");
    assert_eq!(old_snapshot.read(b"a").unwrap().unwrap().value, b"1");
    assert!(old_snapshot.read(b"c").unwrap().is_none());

    let db2 = Arc::clone(&db);
    let flush2 = std::thread::spawn(move || db2.flush());
    wait_channel(&second_built_rx, "generation 2 built");

    // Let generation 2 finish building first and reach the ordered-publication barrier.
    release_second_tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let backlog = db.backlog().unwrap();
        if backlog.pending_generations == 2 && backlog.flush_watermark == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "generations did not queue: {backlog:?}");
        std::thread::sleep(Duration::from_millis(10));
    }

    // Release the older generation last: completion order is reversed, publication must
    // still advance the floor through generation 1 then 2.
    release_first_tx.send(()).unwrap();
    let report1 = flush1.join().unwrap().unwrap();
    let report2 = flush2.join().unwrap().unwrap();
    assert_eq!(report1.floor, 2);
    assert_eq!(report1.new_table, Some(1));
    assert_eq!(report2.floor, 4);
    assert_eq!(report2.new_table, Some(2));

    let status = db.status().unwrap();
    assert_eq!(status.floor, 4);
    assert_eq!(status.sequence, 4);
    assert_eq!(status.pending_generations, 0);
    db.audit().unwrap();

    // Both cross-sections still read exactly their own values after publication.
    let latest = db.snapshot().unwrap();
    assert_eq!(latest.read(b"a").unwrap().unwrap().value, b"new");
    assert_eq!(latest.read(b"b").unwrap().unwrap().value, b"2");
    assert_eq!(latest.read(b"c").unwrap().unwrap().value, b"3");
    assert_eq!(old_snapshot.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(old_snapshot.read(b"b").unwrap().unwrap().value, b"2");
    assert!(old_snapshot.read(b"c").unwrap().is_none());
    let scan = old_snapshot.scan(&Default::default(), Direction::Forward, 10).unwrap();
    let keys: Vec<Vec<u8>> = scan.rows.into_iter().map(|row| row.key).collect();
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);

    drop(db);
    let reopened = Database::open(&root.0, small_options()).unwrap();
    assert_eq!(reopened.opened().replay.replayed_batches, 0);
    let view = reopened.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"new");
    assert_eq!(view.read(b"b").unwrap().unwrap().value, b"2");
    assert_eq!(view.read(b"c").unwrap().unwrap().value, b"3");
    assert!(reopened.audit().unwrap().durable_points >= 4);
}

#[test]
fn failed_generation_is_rebuilt_by_next_flush_and_nothing_is_lost() {
    let root = Scratch::new();
    let fail_first = AtomicBool::new(true);
    let observer = Observer::new(move |point| {
        if point == FaultPoint::FlushBuilt && fail_first.swap(false, Ordering::AcqRel) {
            return Err(Error::Busy("injected generation failure".into()));
        }
        Ok(())
    });
    let db = Database::with_observer(&root.0, small_options(), observer).unwrap();
    db.commit(vec![put(b"a", b"1")]).unwrap();

    let error = db.flush().unwrap_err();
    assert!(matches!(error, Error::Busy(_)), "expected generation failure, got {error:?}");
    assert!(error.to_string().contains("injected generation failure"));

    // A build-phase failure does not poison the writer: acknowledged writes keep landing.
    db.commit(vec![put(b"b", b"2")]).unwrap();

    // The next flush retries the failed head generation, then flushes the active table.
    let report = db.flush().unwrap();
    assert_eq!(report.floor, 2);
    assert_eq!(db.status().unwrap().pending_generations, 0);
    db.audit().unwrap();

    drop(db);
    let reopened = Database::open(&root.0, small_options()).unwrap();
    assert_eq!(reopened.opened().replay.replayed_batches, 0);
    let view = reopened.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(view.read(b"b").unwrap().unwrap().value, b"2");
}

#[test]
fn failed_flush_then_drop_reopens_wal_tail_without_skipping() {
    // An in-process generation failure abandons the unpublished generation; dropping the
    // database and reopening must replay every acknowledged WAL frame, so no write is
    // skipped even though the flush never published a manifest floor.
    let root = Scratch::new();
    let observer = Observer::new(|point| {
        if point == FaultPoint::FlushBuilt {
            return Err(Error::Busy("flush generation disk fault".into()));
        }
        Ok(())
    });
    {
        let db = Database::with_observer(&root.0, small_options(), observer).unwrap();
        db.commit(vec![put(b"a", b"1"), put(b"b", b"2")]).unwrap();
        assert!(db.flush().is_err());
        // The writer is dropped without a successful flush or retry.
        drop(db);
    }

    let reopened = Database::open(&root.0, small_options()).unwrap();
    assert_eq!(reopened.opened().epoch, 0);
    assert_eq!(reopened.opened().durable_floor, 0);
    assert_eq!(reopened.opened().tables, 0);
    assert_eq!(reopened.opened().replay.replayed_operations, 2);
    assert_eq!(reopened.opened().replay.high, 2);
    let view = reopened.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(view.read(b"b").unwrap().unwrap().value, b"2");
    // Sequence space stays contiguous after the repaired tail.
    let commit = reopened.commit(vec![put(b"c", b"3")]).unwrap();
    assert_eq!(commit.first, 3);
    assert_eq!(commit.last, 3);
    reopened.flush().unwrap();
    drop(reopened);
    let again = Database::open(&root.0, small_options()).unwrap();
    assert_eq!(again.opened().replay.replayed_batches, 0);
    let view = again.snapshot().unwrap();
    assert_eq!(view.read(b"a").unwrap().unwrap().value, b"1");
    assert_eq!(view.read(b"b").unwrap().unwrap().value, b"2");
    assert_eq!(view.read(b"c").unwrap().unwrap().value, b"3");
}
