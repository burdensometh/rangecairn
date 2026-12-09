use std::collections::BTreeMap;

use rangecairn::engine::{ChangeKind, Database, Options};
use rangecairn::mem::{Bounds, Direction, Mutation, Row};

fn random(seed: &mut u64) -> u64 {
    // xorshift64*
    let mut x = *seed;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *seed = x;
    x.wrapping_mul(0x2545_f491_4f6c_dd1d)
}

fn brute(snapshot: &rangecairn::engine::Snapshot) -> BTreeMap<Vec<u8>, Vec<u8>> {
    snapshot
        .scan(&Bounds::default(), Direction::Forward, 100_000)
        .unwrap()
        .rows
        .into_iter()
        .map(|row: Row| (row.key, row.value))
        .collect()
}

#[test]
fn diff_matches_a_brute_force_snapshot_comparison() {
    let root = temp_root("diff-fuzz");
    let db = Database::open(&root, Options { block_bytes: 512, merge_keys: 2, ..Options::default() })
        .unwrap();

    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut step = 0;
    for round in 0..12 {
        // Build an arbitrarily messy old snapshot with range deletes, rewrites
        // and flushes/compactions spread through the history.
        let mut batch = Vec::new();
        for _ in 0..8 {
            match random(&mut seed) % 4 {
                0 => {
                    let key = (random(&mut seed) % 16) as u8;
                    let value = (random(&mut seed) % 16) as u8;
                    batch.push(Mutation::Put(vec![key], vec![value]));
                }
                1 => {
                    let key = (random(&mut seed) % 16) as u8;
                    batch.push(Mutation::Delete(vec![key]));
                }
                2 => {
                    let a = (random(&mut seed) % 16) as u8;
                    let b = (random(&mut seed) % 16) as u8;
                    let (a, b) = if a < b { (a, b) } else { (b, a) };
                    if a != b {
                        batch.push(Mutation::DeleteRange(vec![a], vec![b]));
                    }
                }
                _ => {
                    let key = (random(&mut seed) % 16) as u8;
                    let value = (random(&mut seed) % 16) as u8;
                    batch.push(Mutation::Put(vec![key], vec![value]));
                }
            }
        }
        if !batch.is_empty() {
            db.commit(batch).unwrap();
        }
        step += 1;
        if step % 2 == 0 {
            db.flush().unwrap();
            db.compact(0, &Bounds::default()).unwrap();
        }
        let old = db.snapshot().unwrap();

        // Apply a second round of the same kind of noise to form the new view.
        let mut batch = Vec::new();
        for _ in 0..8 {
            match random(&mut seed) % 4 {
                0 => batch.push(Mutation::Put(vec![(random(&mut seed) % 16) as u8], vec![(random(&mut seed) % 16) as u8])),
                1 => batch.push(Mutation::Delete(vec![(random(&mut seed) % 16) as u8])),
                2 => {
                    let a = (random(&mut seed) % 16) as u8;
                    let b = (random(&mut seed) % 16) as u8;
                    let (a, b) = if a < b { (a, b) } else { (b, a) };
                    if a != b {
                        batch.push(Mutation::DeleteRange(vec![a], vec![b]));
                    }
                }
                _ => batch.push(Mutation::Put(vec![(random(&mut seed) % 16) as u8], vec![(random(&mut seed) % 16) as u8])),
            }
        }
        if !batch.is_empty() {
            db.commit(batch).unwrap();
        }
        step += 1;
        if step % 2 == 0 {
            db.flush().unwrap();
            db.compact(0, &Bounds::default()).unwrap();
        }
        let new = db.snapshot().unwrap();

        let old_rows = brute(&old);
        let new_rows = brute(&new);
        let mut expected = Vec::new();
        for key in 0u8..16 {
            let key = vec![key];
            match (old_rows.get(&key), new_rows.get(&key)) {
                (Some(a), Some(b)) if a != b => expected.push((ChangeKind::Modified, key)),
                (Some(_), None) => expected.push((ChangeKind::Deleted, key)),
                (None, Some(_)) => expected.push((ChangeKind::Added, key)),
                _ => {}
            }
        }

        for limit in [1, 2, 5, 100] {
            let mut after: Option<Vec<u8>> = None;
            let mut seen = Vec::new();
            loop {
                let page = old.diff(&new, &Bounds::default(), after.as_deref(), limit).unwrap();
                for change in &page.changes {
                    // Old and new values must each be exactly what their own
                    // snapshot reports.
                    assert_eq!(
                        change.old.as_ref().map(|row| row.value.clone()),
                        old_rows.get(&change.key).cloned()
                    );
                    assert_eq!(
                        change.new.as_ref().map(|row| row.value.clone()),
                        new_rows.get(&change.key).cloned()
                    );
                    seen.push((change.kind, change.key.clone()));
                }
                match page.next {
                    Some(cursor) => after = Some(cursor),
                    None => break,
                }
            }
            assert_eq!(seen, expected, "round {round} limit {limit}");
        }
    }
    let _ = std::fs::remove_dir_all(&root);
}

fn temp_root(label: &str) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static ID: AtomicU64 = AtomicU64::new(0);
    let base = std::env::var_os("RANGECAIRN_TEST_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    std::fs::create_dir_all(&base).unwrap();
    let path = base.join(format!(
        "rangecairn-{label}-{}-{}",
        std::process::id(),
        ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).unwrap();
    path
}
