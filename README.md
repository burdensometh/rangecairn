# RangeCairn

RangeCairn is a single-writer ordered byte-key database for Linux. It stores atomic batches in a write-ahead log, freezes committed operations into indexed SSTs, and publishes three LSM levels through a checksummed manifest. Multiple loopback clients can hold and read different committed snapshots while compaction builds replacement tables.

Keys are ordered lexicographically by unsigned byte. A delete range covers its lower endpoint and excludes its upper endpoint. It hides earlier point records in that span. Later writes to a covered key are visible. A batch assigns consecutive sequence numbers in its listed order and becomes visible at its final sequence, so a delete followed by a put has the opposite result to a put followed by a covering delete. An empty key or value is supported.

## Linux quick start

```sh
cargo build --locked --offline
target/debug/rangecairn serve var/example --addr 127.0.0.1:8073 --merge-keys 2
```

In a second terminal, connect to the address printed after READY.

```sh
target/debug/rangecairn request 127.0.0.1:8073 batch +61=41 +62=42 +63=43
target/debug/rangecairn request 127.0.0.1:8073 snapshot
target/debug/rangecairn request 127.0.0.1:8073 batch '~61:63' +62=6e6577
target/debug/rangecairn request 127.0.0.1:8073 flush
target/debug/rangecairn request 127.0.0.1:8073 compact 0
target/debug/rangecairn request 127.0.0.1:8073 scan latest fwd - - 10
target/debug/rangecairn request 127.0.0.1:8073 scan 1 rev - - 10
target/debug/rangecairn request 127.0.0.1:8073 drop 1
target/debug/rangecairn request 127.0.0.1:8073 collect
target/debug/rangecairn request 127.0.0.1:8073 shutdown
```

The latest scan returns the rewritten b and original c. The snapshot retains all three original rows. The first flush writes a single L0 file. Compaction selects the next level's overlapping inputs, clips tombstones at output boundaries, and publishes all replacement tables in one manifest update. Explicit collection reclaims retired tables once the last reader releases them.

## Explaining a lookup

A plain `get` only reports a value or a miss, which cannot distinguish a key that was never written from one removed by a point delete or a covering range delete. `explain VIEW KEY` resolves that against one snapshot:

```sh
rangecairn request 127.0.0.1:8073 explain latest 62
# OK explain range-deleted 10 2 .
# EVENT 2 put table-00000000000000000006 42
# EVENT 7 range-delete table-00000000000000000006 fragment 62:63 origin 62:66
```

The header gives the status, the snapshot's cutoff sequence, the number of contributing events and the current value (`.` when none). Each `EVENT` is one visible write or delete in commit sequence order with its current location (`active` or the containing table). Point events are `put` (with value) or `point-delete`; a range event reports both the physical `fragment` stored in that table and the `origin` range as originally committed.

Compaction clips one range delete into as many fragments as output tables it crosses. The original extent is stored alongside every fragment, so explaining any covered key returns the same deletion and its original interval even after the fragments land in different files or the process has restarted. Comparing `explain` on `latest` and on an older snapshot id shows why the same key resolved differently at each cutoff: a write committed after a snapshot never appears in that snapshot's event list, and a value rewritten after a delete is visible while the pre-delete snapshot keeps its earlier value.


## Commands

| Request | Arguments and result |
| --- | --- |
| batch | One or more `+key=value`, `-key`, or `~start:end` operations. Returns first and last sequences. |
| get | `VIEW KEY`. Returns one row or missing. |
| explain | `VIEW KEY`. Classifies a key as `never-seen`, `point-deleted`, `range-deleted` or `visible` and lists every visible put and delete that decided the result, in sequence order. |
| lookup | `VIEW KEY [KEY ...]`. Returns one result for each input, preserving order and duplicates. |
| scan | `VIEW fwd|rev LOWER UPPER LIMIT`. Returns rows in scan order and a flag for additional visible rows. |
| snapshot | Returns a process-local snapshot ID, committed sequence, and manifest generation. |
| drop | Releases the supplied snapshot ID. |
| flush | Writes the current active generation and advances the durable floor. |
| plan / compact | `LEVEL [LOWER UPPER]`. Previews or runs promotion from level 0 or 1. The requested scope selects seed files. The final selection includes overlapping files needed to publish a complete destination view. |
| collect | Removes unreferenced table files that have no active readers. |
| status / opened | Returns current writer state or the initial recovery counts. |
| tables / inventory | Returns logical table metadata or physical directory entries and their roles. |
| timeline | `AFTER LIMIT`. Lists verified committed batches after a sequence with file offsets, operation counts, and flush status. |
| verify / audit | Checks live SSTs or reconciles all live SST and active operations against the retained WAL. Audit caps total input at 192 MiB. |
| maintenance | `status\|wake\|pause\|resume`. Optional worker controlled by `--maintain`. Pause lets an in-flight action finish. |
| shutdown | Stops the loopback service. |

Use `latest` or a numeric snapshot ID for VIEW. Encode keys and values with hexadecimal digits and use `.` for empty bytes. Use `-` for an unbounded scan or compaction bound. The `stream IP:PORT` client reads one request per stdin line and retains the same connection across replies. The Rust library exposes the database, mutations and snapshot reads directly.

The service binds loopback and uses an exclusive OS file lock on OWNER. It accepts independent clients on the same host. Database directories should be dedicated to the engine. Foreground flush serializes writes. A merge builds outside the state lock and leaves the current generation available. Manual flush and merge support resource limits. Optional background maintenance uses thresholds specified as `--maintain default` or `--maintain BYTES,L0,L1,collect`.

## Persistence and failure controls

`ACTIVE.wal` has a versioned file header and a sequence of frames with separately checked header, payload and commit marker. The writer syncs a complete frame before returning success. Recovery trims an incomplete final frame and rejects a damaged complete frame. A complete marker that survives an interruption can be recovered even when the client lost its response. The current WAL retains flushed history for physical audits.

Each SST has independently checked point and interval blocks, a block index and a footer. The manifest binds file identities, directory checksums, coverage and the highest fully flushed batch. Publication syncs output names, syncs a temporary manifest, renames it and syncs the directory. On startup, verified live files take precedence and unreferenced staged or retired files can be removed. The `check DIR` command takes the writer lock and goes through normal recovery before checking referenced blocks.

Run `rangecairn fault-points` for the supported process cut points. `serve DIR --crash POINT` exits the service with code 93 on that point. `serve DIR --gate POINT` writes `gate.POINT.arrived` in DIR and waits for `gate.POINT.release`. Use a fresh gate directory or remove the specific markers before reusing it. These faults exercise process exits and ordered filesystem calls. The tests model process interruption on a live filesystem.

## Reproduce

Rust 1.90.0 or newer on Linux, with Python 3 for the external process driver. Rust dependencies are all in the standard library.

```sh
mkdir -p var/tests
RANGECAIRN_TEST_ROOT="$PWD/var/tests" cargo test --locked --offline
cargo build --locked --offline
python3 scripts/blackbox.py --bin target/debug/rangecairn --work var
```

The fixture and driver assert partial range coverage, later writes, promotion into both levels, retained old readers and physical WAL/archive accounting. The driver uses separate service and client processes and confirms the service exit code before reopening the same directory.
