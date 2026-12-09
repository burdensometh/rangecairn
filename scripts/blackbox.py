#!/usr/bin/env python3
"""Exercise the built server through independent client processes."""

import argparse
import concurrent.futures
import contextlib
import os
from pathlib import Path
import selectors
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
CRASH = 93


def require(condition, description):
    if not condition:
        raise AssertionError(description)


def fields(line):
    return dict(part.split("=", 1) for part in line.split() if "=" in part)


def client(binary, address, command, expected=0):
    result = subprocess.run(
        [str(binary), "request", address, *command.split()],
        text=True, capture_output=True, timeout=20,
    )
    require(result.returncode == expected, (command, result.returncode, result.stdout, result.stderr))
    return result.stdout.splitlines()


def ready(process):
    with selectors.DefaultSelector() as watch:
        watch.register(process.stdout, selectors.EVENT_READ)
        require(watch.select(10), "server did not announce readiness")
    line = process.stdout.readline().strip()
    require(line.startswith("READY "), (line, process.poll()))
    return line.split()[1]


@contextlib.contextmanager
def service(binary, root, *extra):
    with tempfile.TemporaryFile(mode="w+t") as log:
        process = subprocess.Popen(
            [str(binary), "serve", str(root), "--block-bytes", "512", "--merge-keys", "2", *extra],
            text=True, stdout=subprocess.PIPE, stderr=log,
        )
        try:
            address = ready(process)
            yield process, address
            if process.poll() is None:
                client(binary, address, "shutdown")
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


def scan(rows):
    return [(line.split()[2], line.split()[3]) for line in rows[1:]]


def changes(rows):
    """Parse CHANGE lines into (kind, key, old_state, old_value, new_state, new_value).

    States are `present` or `absent`; a present side carries its sequence and
    value hex, while an absent side prints `-` for each. Keeping both the state
    and the value makes an empty value (`.`) distinct from an absent key.
    """
    parsed = []
    for line in rows:
        parts = line.split()
        require(parts[0] == "CHANGE", line)
        parsed.append(
            (parts[1], parts[2], parts[4], parts[6], parts[8], parts[10])
        )
    return parsed


def diff_snapshots(binary, root):
    with service(binary, root) as (_, address):
        client(binary, address, "batch +61=41 +62=42 +63=43 +64=44")
        client(binary, address, "flush")
        old = client(binary, address, "snapshot")[0].split()[2]
        # Change 62, delete 63, add 65, and rewrite 64 with the same value
        # after a covering range delete: the rewrite must not be reported.
        client(binary, address, "batch +65=45 +62=4242 -63 ~64:65 +64=44")
        client(binary, address, "flush")
        new = client(binary, address, "snapshot")[0].split()[2]

        full = client(binary, address, f"diff {old} {new} - - - 20")
        full_header, full_rows = fields(full[0]), changes(full[1:])
        require(full_header["old"] == "4" and full_header["new"] == "9", full_header)
        require(len(full_rows) == 3 and full_header["next"] == "-", full)
        require(
            full_rows
            == [
                ("modified", "62", "present", "42", "present", "4242"),
                ("deleted", "63", "present", "43", "absent", "-"),
                ("added", "65", "absent", "-", "present", "45"),
            ],
            full_rows,
        )

        # Replaying the same pair one change per page must reproduce the full
        # list exactly, with an exclusive cursor and no duplicate keys.
        after, collected = "-", []
        while True:
            page = client(binary, address, f"diff {old} {new} - - {after} 1")
            header = fields(page[0])
            collected.extend(changes(page[1:]))
            if header["next"] == "-":
                require(header["more"] == "0", header)
                break
            after = header["next"]
        require(collected == full_rows, collected)

        # A bounded request sees only keys inside [62, 65).
        bounded = changes(client(binary, address, f"diff {old} {new} 62 65 - 20")[1:])
        require(
            bounded
            == [
                ("modified", "62", "present", "42", "present", "4242"),
                ("deleted", "63", "present", "43", "absent", "-"),
            ],
            bounded,
        )

        # Later writes and compactions do not disturb held snapshot IDs.
        client(binary, address, "compact 0")
        client(binary, address, "batch +62=6f74686572 +66=46")
        client(binary, address, "flush")
        client(binary, address, "compact 0")
        require(changes(client(binary, address, f"diff {old} {new} - - - 20")[1:]) == full_rows, "held pair")
        client(binary, address, f"drop {old}")
        client(binary, address, f"drop {new}")
    with service(binary, root) as (_, address):
        require(client(binary, address, "get latest 62")[0].endswith(" 62 6f74686572"), "persisted")


def fixture(binary, root):
    spec = ROOT / "fixtures" / "crossing.txt"
    expected_file = ROOT / "fixtures" / "crossing.expected"
    expected = [
        tuple(line.split()) for line in expected_file.read_text().splitlines()
        if line and not line.startswith("#")
    ]
    with service(binary, root) as (_, address):
        answers = {}
        for command in spec.read_text().splitlines():
            if command and not command.startswith("#"):
                answers[command] = client(binary, address, command)
        require(scan(answers["scan latest fwd - - 20"]) == expected, answers)
        reverse = answers["scan latest rev - - 2"]
        require(scan(reverse) == expected[::-1][:2] and reverse[0].endswith(" 1"), reverse)
        audit = fields(answers["audit"][0])
        require(audit["durable_ranges"] == "2" and int(audit["fragments"]) > 2, audit)
        status = fields(client(binary, address, "status")[0])
        require(int(status["l2"]) > 1 and status["floor"] == status["sequence"], status)
        result = subprocess.run(
            [str(binary), "stream", address],
            input="lookup latest 66 62 63 61 63\nstatus\n", text=True,
            capture_output=True, timeout=10,
        )
        require(result.returncode == 0 and "ROW missing" in result.stdout, result)
        require(result.stdout.splitlines()[-1].startswith("OK status "), result)
        timeline = client(binary, address, "timeline 0 1")
        require(fields(timeline[0])["next"] == "6" and timeline[1].split()[1:3] == ["1", "6"], timeline)
        rest = client(binary, address, "timeline 6 10")
        require(fields(rest[0])["next"] == "-" and len(rest) == 3, rest)
    with service(binary, root) as (_, address):
        opened = fields(client(binary, address, "opened")[0])
        require(opened["replayed_batches"] == "0", opened)
        require(scan(client(binary, address, "scan latest fwd - - 20")) == expected, "fixture reopen")
        require(client(binary, address, "verify")[0].startswith("OK verify"), "SST verification")


def await_marker(marker):
    timeout = time.monotonic() + 10
    while not marker.is_file():
        require(time.monotonic() < timeout, f"gate never reached: {marker}")
        time.sleep(0.01)


def simultaneous(binary, root):
    with service(binary, root, "--gate", "merge-built") as (_, address):
        client(binary, address, "batch +61=41 +62=42 +63=43 +64=44")
        client(binary, address, "flush")
        token = client(binary, address, "snapshot")[0].split()[2]
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                compaction = pool.submit(client, binary, address, "compact 0")
                release = root / "gate.merge-built.release"
                try:
                    marker = root / "gate.merge-built.arrived"
                    await_marker(marker)
                    require(marker.read_text().strip() == "merge-built", "wrong gate")
                    client(binary, address, "batch ~61:64 +62=6e6577")
                    require(client(binary, address, "get latest 61") == ["OK missing"], "latest should hide a")
                    require(client(binary, address, f"get {token} 61")[0].endswith(" 61 41"), "old a during merge")
                finally:
                    release.touch()
                require("destination=1" in compaction.result(10)[0], "merge did not publish")
            state = fields(client(binary, address, "status")[0])
            require(int(state["pinned"]) > 0 and state["active_ops"] == "2", state)
            require(client(binary, address, "collect") == ["OK collect 0"], "old file unlinked early")
            require(
                scan(client(binary, address, f"scan {token} rev - - 10"))
                == [("64", "44"), ("63", "43"), ("62", "42"), ("61", "41")],
                "old read changed during publication",
            )
        finally:
            client(binary, address, f"drop {token}")
        require(client(binary, address, "collect") == ["OK collect 1"], "file not reclaimed")
        require(scan(client(binary, address, "scan latest fwd - - 10")) == [("62", "6e6577"), ("64", "44")], "latest read")
    with service(binary, root) as (_, address):
        opened = fields(client(binary, address, "opened")[0])
        require(opened["replayed_ops"] == "2" and opened["floor"] == "4", opened)


def crash_wal(binary, root, point, committed):
    with service(binary, root) as (_, address):
        client(binary, address, "batch +61=41 +62=42")
        client(binary, address, "flush")
    path = root / "ACTIVE.wal"
    before = path.stat().st_size
    with service(binary, root, "--crash", point) as (process, address):
        client(binary, address, "batch ~61:64 +62=6e6577 +63=43", expected=1)
        require(process.wait(10) == CRASH, "fault did not exit the actual server process")
        require(path.stat().st_size > before, "fault point wrote no WAL bytes")
    with service(binary, root) as (_, address):
        opened = fields(client(binary, address, "opened")[0])
        if committed:
            require(opened["replayed_ops"] == "3" and opened["discarded_bytes"] == "0", opened)
            expected = [("62", "6e6577"), ("63", "43")]
        else:
            require(opened["replayed_ops"] == "0" and int(opened["discarded_bytes"]) > 0, opened)
            require(path.stat().st_size == before, "partial frame was not truncated")
            expected = [("61", "41"), ("62", "42")]
        require(scan(client(binary, address, "scan latest fwd - - 10")) == expected, opened)
        next_sequence = "6" if committed else "3"
        require(client(binary, address, "batch +64=44") == [f"OK commit {next_sequence} {next_sequence}"], "noncontiguous append")


def crash_manifest(binary, root, point, published):
    with service(binary, root, "--crash", point) as (process, address):
        client(binary, address, "batch +61=41 +62=42 ~61:62")
        client(binary, address, "flush", expected=1)
        require(process.wait(10) == CRASH, "manifest fault did not exit")
        require(len(list(root.glob("table-*.sst"))) == 1, "no actual table materialized")
    with service(binary, root) as (_, address):
        report = fields(client(binary, address, "opened")[0])
        if published:
            require(report["floor"] == "3" and report["tables"] == "1" and report["replayed_ops"] == "0", report)
        else:
            require(report["floor"] == "0" and report["tables"] == "0" and report["replayed_ops"] == "3", report)
            require(int(report["orphans"]) >= 1 and not list(root.glob("table-*.sst")), report)
        require(scan(client(binary, address, "scan latest fwd - - 10")) == [("62", "42")], report)
        client(binary, address, "audit")


def maintenance(binary, root):
    with service(binary, root, "--maintain", "1,2,2,keep") as (_, address):
        client(binary, address, "maintenance pause")
        client(binary, address, "batch +61=41")
        require(fields(client(binary, address, "status")[0])["active_ops"] == "1", "paused worker flushed")
        reply = client(binary, address, "maintenance resume")
        require(fields(reply[0])["paused"] == "0", reply)
        cutoff = time.monotonic() + 10
        while True:
            progress = fields(client(binary, address, "maintenance status")[0])
            if int(progress["flushes"]) == 1:
                break
            require(time.monotonic() < cutoff, progress)
            time.sleep(0.01)
        require(fields(client(binary, address, "status")[0])["floor"] == "1", "background flush never published")
        require(client(binary, address, "get latest 61") == ["OK row 1 61 41"], "maintenance lost a row")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", type=Path, default=ROOT / "target" / "debug" / "rangecairn")
    parser.add_argument("--work", type=Path, default=ROOT / "var")
    args = parser.parse_args()
    binary = args.bin.resolve(strict=True)
    args.work.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="blackbox-", dir=args.work.resolve()) as work:
        root = Path(work)
        fixture(binary, root / "fixture")
        print("cross-file fixture, both levels, reverse scan and reopen: OK")
        simultaneous(binary, root / "live")
        print("separate readers and writer during gated merge: OK")
        crash_wal(binary, root / "partial", "wal-partial-frame", False)
        crash_wal(binary, root / "prepared-wal", "wal-prepared", False)
        crash_wal(binary, root / "synced-wal", "wal-synced", True)
        print("actual process exits mid-frame, before marker and after fsync: OK")
        crash_manifest(binary, root / "prepared-manifest", "manifest-prepared", False)
        crash_manifest(binary, root / "synced-manifest", "manifest-synced", True)
        print("manifest publication and orphan recovery: OK")
        maintenance(binary, root / "maintenance")
        print("background maintenance pause, resume and durable flush: OK")
        diff_snapshots(binary, root / "diff")
        print("paged snapshot diff honouring values, deletions and cursors: OK")


if __name__ == "__main__":
    if os.name != "posix":
        raise SystemExit("run in the Linux build image")
    main()
