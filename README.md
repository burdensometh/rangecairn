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

## Commands

| Request | Arguments and result |
| --- | --- |
| batch | One or more `+key=value`, `-key`, or `~start:end` operations. Returns first and last sequences. |
| get | `VIEW KEY`. Returns one row or missing. |
| lookup | `VIEW KEY [KEY ...]`. Returns one result for each input, preserving order and duplicates. |
| scan | `VIEW fwd|rev LOWER UPPER LIMIT`. Returns rows in scan order and a flag for additional visible rows. |
| diff | `OLD NEW LOWER UPPER AFTER LIMIT`. Pages the keys whose visible value differs between two snapshots, reporting each key's kind plus its old and new row as the snapshots report them. |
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

A diff fixes two snapshots when it starts: pass both snapshot IDs together and keep reusing them, while `AFTER` (exclusive) carries the page cursor from one reply to the next. `LOWER` is inclusive, `UPPER` exclusive, and both may be `-`. Each page replies `OK diff COUNT old=SEQ new=SEQ next=CURSOR more=FLAG` and then one line per changed key: `CHANGE KIND KEY OLD present SEQ VALUE NEW present SEQ VALUE`, where either side may instead read `absent - -`. Kinds are `added`, `modified` and `deleted`; the old and new values are exactly each snapshot's own visible row, so a missing key differs from a present empty value. A key is reported only when its visible value bytes differ, so a delete followed by a rewrite of the same value is not reported. Because the pair is held, later commits, flushes and compactions cannot move the answers, and concatenating pages yields every changed key once in order without gaps. `more` is set only when a later key genuinely differs; when it is `0`, `next` is `-` and the range is finished. Release both snapshots with `drop` when done.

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
