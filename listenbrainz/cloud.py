"""Bounded sessions with compressed, verified SQLite checkpoints on private storage."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import uuid

from lb_etl.io import GIB, MIB, CapacityError, atomic_json, writer_lock


ROOT = Path(__file__).resolve().parent
NAME = re.compile(r"checkpoint-[0-9a-f]{32}")


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(MIB), b""):
            result.update(block)
    return result.hexdigest()


def records(store):
    result = []
    for marker in Path(store).glob("checkpoint-*.json"):
        if not NAME.fullmatch(marker.stem) or marker.stat().st_size > 16384:
            continue
        try:
            item = json.loads(marker.read_text(encoding="utf-8"))
            if item["id"] != marker.stem or item["file"] != marker.stem + ".sqlite3.gz":
                continue
            if not isinstance(item["created_at_utc"], str) or item.get("version") != 1:
                continue
            if any(not isinstance(item[k], int) or item[k] <= 0 for k in ("bytes", "database_bytes")):
                continue
            if any(not re.fullmatch(r"[0-9a-f]{64}", item[k]) for k in ("sha256", "database_sha256")):
                continue
            result.append(item)
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return sorted(result, key=lambda r: r["created_at_utc"], reverse=True)


def check_space(folder, growth, reserve=5 * GIB):
    if shutil.disk_usage(folder).free < growth + reserve:
        raise CapacityError("Not enough space for a checkpoint plus the free-space reserve")


def snapshot(state, store, max_store_bytes=4 * GIB):
    """Online backup: never copy a live SQLite file or its rollback journal."""
    state, store = Path(state).resolve(), Path(store).resolve()
    if store == state or store.is_relative_to(state):
        raise ValueError("Checkpoint storage must be outside the active state directory")
    database = state / "state.sqlite3"
    if not database.is_file():
        raise FileNotFoundError(database)
    store.mkdir(parents=True, exist_ok=True)
    used = sum(p.stat().st_size for p in store.rglob("*") if p.is_file())
    needed = database.stat().st_size + MIB
    if used + needed > max_store_bytes:
        raise CapacityError("Checkpoint store budget reached; previous checkpoints are preserved")
    check_space(store, needed)
    token = "checkpoint-" + uuid.uuid4().hex
    packed = store / (token + ".sqlite3.gz")
    marker = store / (token + ".json")
    with TemporaryDirectory(prefix="lb-checkpoint-") as scratch:
        check_space(scratch, needed)
        copy = Path(scratch) / "snapshot.sqlite3"
        deadline = time.monotonic() + 90

        def progress(status, remaining, total):
            if time.monotonic() > deadline:
                raise TimeoutError("SQLite backup exceeded 90 seconds; previous checkpoint is preserved")

        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=5)) as source:
            with closing(sqlite3.connect(copy)) as target:
                source.backup(target, pages=128, progress=progress, sleep=0.05)
                if target.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise ValueError("SQLite backup did not pass quick_check")
                checked = target.execute("SELECT COUNT(*) FROM users WHERE status!='pending'").fetchone()[0]
        try:
            with copy.open("rb") as source, gzip.open(packed, "wb", compresslevel=3) as target:
                shutil.copyfileobj(source, target, MIB)
            item = {"version": 1, "id": token, "file": packed.name,
                    "created_at_utc": datetime.now(timezone.utc).isoformat(),
                    "bytes": packed.stat().st_size, "sha256": digest(packed),
                    "database_bytes": copy.stat().st_size, "database_sha256": digest(copy),
                    "profiles_checked": checked, "scope": "Database, cursors and provenance; excludes HTTP cache and derived exports"}
            atomic_json(marker, item)
            atomic_json(store / "LATEST_CHECKPOINT.json", item)
        except BaseException:
            if not marker.exists():
                packed.unlink(missing_ok=True)
            raise
    # Keep the new checkpoint and one previous generation. Ignore unrelated files.
    for old in records(store)[2:]:
        (store / old["file"]).unlink(missing_ok=True)
        (store / (old["id"] + ".json")).unlink(missing_ok=True)
    return item


def restore(store, state, max_database_bytes=2 * GIB):
    """Try newest verified checkpoint, then previous; never overwrite a live DB."""
    state, store = Path(state).resolve(), Path(store).resolve()
    with writer_lock(state):
        if (state / "state.sqlite3").exists():
            raise FileExistsError("State already exists; resume it instead of restoring over it")
        for item in records(store):
            packed = store / item["file"]
            stage = state / ("restore-" + uuid.uuid4().hex + ".sqlite3")
            try:
                if not 0 < item["database_bytes"] <= max_database_bytes:
                    raise ValueError("Checkpoint database exceeds restore limit")
                check_space(state, item["database_bytes"])
                if packed.stat().st_size != item["bytes"] or digest(packed) != item["sha256"]:
                    raise ValueError("Compressed checkpoint checksum mismatch")
                total = 0
                with gzip.open(packed, "rb") as source, stage.open("xb") as target:
                    for block in iter(lambda: source.read(MIB), b""):
                        total += len(block)
                        if total > item["database_bytes"]:
                            raise ValueError("Restored database exceeds declared size")
                        target.write(block)
                if total != item["database_bytes"] or digest(stage) != item["database_sha256"]:
                    raise ValueError("Database checksum mismatch")
                with closing(sqlite3.connect(stage)) as database:
                    if database.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                        raise ValueError("Restored database failed quick_check")
                    # Exports are reproducible from retained tables, and are not in
                    # this compact backup. Do not retain pointers to absent files.
                    with database:
                        database.execute("DELETE FROM meta WHERE key IN ('published_manifest','export_attempt')")
                    row = database.execute("SELECT value FROM meta WHERE key='plan'").fetchone()
                    plan = json.loads(row[0]) if row else None
                os.replace(stage, state / "state.sqlite3")
                if plan:
                    atomic_json(state / "source-plan.json", plan)
                return item
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error):
                stage.unlink(missing_ok=True)
        raise ValueError("No valid checkpoint could be restored; existing backups were preserved")


def stop_child(child):
    if child.poll() is None:
        if os.name == "nt":
            child.terminate()
        else:
            child.send_signal(signal.SIGINT)
        try:
            child.wait(timeout=60)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def ready(state):
    database = Path(state) / "state.sqlite3"
    if not database.is_file():
        return False
    try:
        with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as connection:
            return connection.execute("SELECT 1 FROM meta WHERE key='plan'").fetchone() is not None
    except sqlite3.Error:
        return False


def run_session(state, store, *, hours=4, interval=180, max_store_bytes=4 * GIB,
                command=None):
    """Run interactively on a VM; periodic private backup and bounded retries."""
    state, store = Path(state).resolve(), Path(store).resolve()
    if hours <= 0 or interval <= 0:
        raise ValueError("Session duration and checkpoint interval must be positive")
    state.mkdir(parents=True, exist_ok=True)
    if not (state / "state.sqlite3").exists() and records(store):
        restore(store, state)
    # A separate lock protects the supervisor; the pipeline owns writer.lock.
    with writer_lock(state / ".cloud-session"):
        deadline, due, retries, child = time.monotonic() + hours * 3600, 0, 0, None
        command = command or [sys.executable, "-X", "utf8", "-B", str(ROOT / "pipeline.py"), "run", "--state", str(state)]
        try:
            while time.monotonic() < deadline:
                if child is None:
                    child = subprocess.Popen(command, cwd=ROOT)
                now = time.monotonic()
                if now >= due and ready(state):
                    item = snapshot(state, store, max_store_bytes)
                    print(json.dumps({"checkpoint": item["id"], "profiles_checked": item["profiles_checked"],
                                      "compressed_mib": round(item["bytes"] / MIB, 2)}, ensure_ascii=False), flush=True)
                    progress = state / "progress.json"
                    if progress.exists():
                        print(progress.read_text(encoding="utf-8"), flush=True)
                    due = time.monotonic() + interval
                code = child.poll()
                if code is not None:
                    if code != 2 or retries >= 12:
                        return code
                    retries += 1
                    print("Temporary source/network error; waiting 300 seconds before resume", flush=True)
                    end_wait = min(deadline, time.monotonic() + 300)
                    while time.monotonic() < end_wait:
                        time.sleep(min(5, max(0, end_wait - time.monotonic())))
                    child = None
                    continue
                time.sleep(min(5, max(0, deadline - time.monotonic())))
            return 0  # Bounded session; consult progress for dataset completion.
        finally:
            if child is not None:
                stop_child(child)
            if ready(state):
                snapshot(state, store, max_store_bytes)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["snapshot", "restore", "run"])
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--hours", type=float, default=4)
    parser.add_argument("--interval", type=float, default=180)
    args = parser.parse_args(argv)
    if args.command == "run":
        return run_session(args.state, args.store, hours=args.hours, interval=args.interval)
    result = snapshot(args.state, args.store) if args.command == "snapshot" else restore(args.store, args.state)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
