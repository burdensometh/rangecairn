#!/usr/bin/env python3
"""End-to-end checks for pipelined flush behavior (S17).

Drives the real server and client processes:
  A. writes keep flowing through a gated flush; the backlog cap returns a parseable
     retry-after hint; draining and reopening preserve every acknowledged write;
  B. a process exit at flush-built leaves the unpublished generation in the WAL and the
     orphaned SST for recovery, with no acknowledged write skipped;
  C. two flush generations overlap and finish out of order; publication still follows
     freeze order and snapshots/readers stay consistent.
"""

import argparse
import contextlib
import os
from pathlib import Path
import re
import selectors
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
CRASH = 93
RETRY_RE = re.compile(r"retry-after=(\d+)")


def require(condition, description):
    if not condition:
        raise AssertionError(description)


def fields(line):
    return dict(part.split("=", 1) for part in line.split() if "=" in part)


def run_client(binary, address, *command, timeout=20):
    return subprocess.run(
        [str(binary), "request", address, *command],
        text=True, capture_output=True, timeout=timeout,
    )


def client(binary, address, command, expected=0, timeout=20):
    result = run_client(binary, address, *command.split(), timeout=timeout)
    require(result.returncode == expected,
           (command, result.returncode, result.stdout, result.stderr))
    return result.stdout.splitlines()


def ready(process):
    with selectors.DefaultSelector() as watch:
        watch.register(process.stdout, selectors.EVENT_READ)
        require(watch.select(10), "server did not announce readiness")
    line = process.stdout.readline().strip()
    require(line.startswith("READY "), (line, process.poll()))
    return line.split()[1]


def await_marker(marker, timeout=15):
    deadline = time.monotonic() + timeout
    while not marker.is_file():
        require(time.monotonic() < deadline, f"gate never reached: {marker}")
        time.sleep(0.01)


@contextlib.contextmanager
def service(binary, root, *extra):
    log = tempfile.TemporaryFile(mode="w+t")
    process = subprocess.Popen(
        [str(binary), "serve", str(root), "--block-bytes", "512", "--merge-keys", "2", *extra],
        text=True, stdout=subprocess.PIPE, stderr=log,
    )
    try:
        address = ready(process)
        yield process, address
        if process.poll() is None:
            run_client(binary, address, "shutdown")
            require(process.wait(10) == 0, "unclean server shutdown")
    except BaseException:
        log.seek(0)
        print(log.read(), end="", flush=True)
        raise
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(10)
        process.stdout.close()
        log.close()


def scan_rows(lines):
    rows = []
    for line in lines[1:]:
        if line.startswith("ROW "):
            parts = line.split()
            rows.append((parts[2], parts[3]))
    return rows


def scenario_backpressure(binary, work):
    root = work / "backpressure"
    root.mkdir(parents=True, exist_ok=True)
    with service(binary, root, "--active-bytes", "36", "--retry-after-ms", "100",
                 "--gate", "flush-built") as (process, address):
        client(binary, address, "batch +61=41")  # a=A, sequence 1, encoded 11 bytes

        flush_proc = subprocess.Popen(
            [str(binary), "request", address, "flush"],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        marker = root / "gate.flush-built.arrived"
        await_marker(marker)
        require(marker.read_text().strip() == "flush-built", "wrong gate point")

        # While the generation is parked, the frozen layer is still readable.
        require(client(binary, address, "get latest 61") == ["OK row 1 61 41"],
                "frozen generation must remain readable during flush")
        backlog = fields(client(binary, address, "backlog")[0])
        require(backlog["pending_gens"] == "1" and backlog["pending_bytes"] != "0", backlog)

        # k0..k2 (12 encoded bytes each) fit the 36-byte active budget; k3 is rejected
        # with a retry hint even though the flush is still blocked.
        hint_ms = None
        admitted = 0
        started = time.monotonic()
        for index in range(6):
            key = f"6b3{index:x}"  # 'k0'..'k5'
            result = run_client(binary, address, "batch", f"+{key}=76")  # value 'v'
            if result.returncode == 0:
                admitted += 1
                continue
            require(result.returncode == 2, (index, result.returncode, result.stderr))
            match = RETRY_RE.search(result.stdout)
            require(match is not None, f"backpressure reply lacks retry-after: {result.stdout!r}")
            hint_ms = int(match.group(1))
            require("busy" in result.stdout.splitlines()[0], result.stdout)
            break
        elapsed = time.monotonic() - started
        require(hint_ms == 100, f"unexpected retry hint {hint_ms}")
        require(admitted == 3, f"expected 3 admitted k writes, got {admitted}")
        require(elapsed < 10, f"writes waited on the gated flush for {elapsed:.2f}s")

        # Release the gate; the parked flush completes and its client returns.
        (root / "gate.flush-built.release").touch()
        out, err = flush_proc.communicate(timeout=20)
        require(flush_proc.returncode == 0, (flush_proc.returncode, out, err))
        require(out.splitlines()[0].startswith("OK flush ") and "table=1" in out, out)

        # Drain the active generation holding k0..k2, then retry the rejected k3.
        client(binary, address, "flush")
        time.sleep(hint_ms / 1000.0)
        reply = client(binary, address, "batch +6b33=6c617465")  # k3 = 'late'
        require(reply == ["OK commit 5 5"], reply)
        client(binary, address, "flush")

        status = fields(client(binary, address, "status")[0])
        require(status["floor"] == status["sequence"] == "5", status)
        require(status["pending_gens"] == "0", status)
        rows = scan_rows(client(binary, address, "scan latest fwd - - 20"))
        expected = [("61", "41"), ("6b30", "76"), ("6b31", "76"),
                    ("6b32", "76"), ("6b33", "6c617465")]
        require(rows == expected, (rows, expected))

    # Reopen: everything acknowledged before the crash-free run is durable.
    with service(binary, root) as (_, address):
        opened = fields(client(binary, address, "opened")[0])
        require(opened["replayed_batches"] == "0", opened)
        rows = scan_rows(client(binary, address, "scan latest fwd - - 20"))
        require(rows == expected, ("reopen", rows))
        require(client(binary, address, "verify")[0].startswith("OK verify"), "verify failed")
    print("gated flush accepts writes, retry-after hint, drain and reopen: OK")


def scenario_crash_flush_built(binary, work):
    root = work / "crash-flush-built"
    root.mkdir(parents=True, exist_ok=True)
    with service(binary, root) as (_, address):
        client(binary, address, "batch +61=41 +62=42")
        client(binary, address, "flush")  # generation 1 published, floor 2

    # Crash the process inside the flush-built point of the next generation.
    process = subprocess.Popen(
        [str(binary), "serve", str(root), "--block-bytes", "512", "--merge-keys", "2",
         "--crash", "flush-built"],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    try:
        address = ready(process)
        client(binary, address, "batch +63=43 +64=44")  # sequences 3-4, synced WAL
        client(binary, address, "flush", expected=1)  # server exits 93, client sees EOF
        require(process.wait(15) == CRASH, "flush-built crash did not exit the server")
        tables = sorted(p.name for p in root.glob("table-*.sst"))
        # table-1 is the previously published generation; table-2 is the crashed one,
        # materialized but never referenced by the manifest.
        require("table-00000000000000000002.sst" in tables, f"crashed generation table missing: {tables}")
        require("table-00000000000000000001.sst" in tables, f"published table missing: {tables}")
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(10)
        process.stdout.close()

    with service(binary, root) as (_, address):
        opened = fields(client(binary, address, "opened")[0])
        require(opened["floor"] == "2" and opened["tables"] == "1", opened)
        require(opened["replayed_ops"] == "2" and int(opened["orphans"]) >= 1, opened)
        rows = scan_rows(client(binary, address, "scan latest fwd - - 20"))
        require(rows == [("61", "41"), ("62", "42"), ("63", "43"), ("64", "44")], rows)
        require(client(binary, address, "batch +65=45") == ["OK commit 5 5"],
                "sequence not contiguous after flush crash recovery")
        client(binary, address, "audit")
    print("process exit at flush-built recovers WAL tail and sweeps orphan: OK")


def scenario_out_of_order(binary, work):
    root = work / "out-of-order"
    root.mkdir(parents=True, exist_ok=True)
    with service(binary, root, "--gate", "flush-built") as (_, address):
        client(binary, address, "batch +61=41 +62=42")  # sequences 1-2

        flush1 = subprocess.Popen(
            [str(binary), "request", address, "flush"],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        marker = root / "gate.flush-built.arrived"
        await_marker(marker)

        client(binary, address, "batch +63=43")  # sequence 3 lands in the new active gen
        require(client(binary, address, "get latest 63") == ["OK row 3 63 43"],
                "write after freeze must be visible while gen1 is gated")
        require(client(binary, address, "get latest 61")[0].endswith(" 61 41"),
                "frozen gen1 value must be visible")

        # Second flush overlaps the gated first one; its build finishes immediately (the
        # CLI gate fires only once) and it waits behind generation 1 for publication.
        flush2 = subprocess.Popen(
            [str(binary), "request", address, "flush"],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        deadline = time.monotonic() + 10
        while True:
            backlog = fields(client(binary, address, "backlog")[0])
            if backlog["pending_gens"] == "2" and backlog["flush_watermark"] == "0":
                break
            require(time.monotonic() < deadline, f"pipeline never queued two gens: {backlog}")
            time.sleep(0.02)

        snapshot = client(binary, address, "snapshot")[0].split()[2]
        require(client(binary, address, f"get {snapshot} 61")[0].endswith(" 61 41"),
                "snapshot during overlap must see gen1")
        require(client(binary, address, f"get {snapshot} 63")[0].endswith(" 63 43"),
                "snapshot during overlap must see active gen")

        # Release the older generation first; publication order must remain freeze order.
        (root / "gate.flush-built.release").touch()
        out1, err1 = flush1.communicate(timeout=20)
        out2, err2 = flush2.communicate(timeout=20)
        require(flush1.returncode == 0, (flush1.returncode, out1, err1))
        require(flush2.returncode == 0, (flush2.returncode, out2, err2))
        require("floor=2" in out1 and "table=1" in out1, out1)
        require("floor=3" in out2 and "table=2" in out2, out2)

        status = fields(client(binary, address, "status")[0])
        require(status["floor"] == "3" and status["sequence"] == "3", status)
        require(status["pending_gens"] == "0", status)
        rows = scan_rows(client(binary, address, "scan latest fwd - - 20"))
        require(rows == [("61", "41"), ("62", "42"), ("63", "43")], rows)
        old_rows = scan_rows(client(binary, address, f"scan {snapshot} fwd - - 20"))
        require(old_rows == [("61", "41"), ("62", "42"), ("63", "43")], old_rows)
        client(binary, address, f"drop {snapshot}")
        client(binary, address, "audit")

    with service(binary, root) as (_, address):
        opened = fields(client(binary, address, "opened")[0])
        require(opened["replayed_batches"] == "0" and opened["floor"] == "3", opened)
        rows = scan_rows(client(binary, address, "scan latest fwd - - 20"))
        require(rows == [("61", "41"), ("62", "42"), ("63", "43")], ("reopen", rows))
    print("overlapping flushes publish in order with stable snapshots and reopen: OK")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=Path, default=ROOT / "target" / "debug" / "rangecairn")
    parser.add_argument("--work", type=Path, default=ROOT / "var")
    args = parser.parse_args()
    binary = args.bin.resolve(strict=True)
    args.work.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="flush-s17-", dir=args.work.resolve()) as work:
        work = Path(work)
        scenario_backpressure(binary, work)
        scenario_crash_flush_built(binary, work)
        scenario_out_of_order(binary, work)


if __name__ == "__main__":
    if os.name != "posix":
        raise SystemExit("run in the Linux build image")
    main()
