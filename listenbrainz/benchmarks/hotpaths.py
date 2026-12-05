"""Bounded, offline benchmark. Reads --state without changing its files or DB."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
import statistics
import sys
import tempfile
import time

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lb_etl.io import Budget
from lb_etl.scan import candidate_rows, normalize


def legacy_inventory(root):
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def measure(call, count):
    samples = []
    result = None
    for _ in range(count):
        start = time.perf_counter()
        result = call()
        samples.append(time.perf_counter() - start)
    return result, statistics.median(samples)


def inventory(root, *, immutable):
    budget = Budget(root)
    old_bytes, old_time = measure(lambda: legacy_inventory(root), 3)
    new_bytes, new_time = measure(budget.used, 3)
    if immutable:
        assert old_bytes == new_bytes
    return {"legacy_bytes": old_bytes, "optimized_bytes": new_bytes,
            "legacy_seconds": old_time, "optimized_seconds": new_time,
            "speedup": old_time / new_time,
            "same_tree_asserted": immutable,
            "note": "A live writer may change sizes between the sequential measurements" if not immutable else "Static fixture; exact byte equality checked"}


def selection(all_selected=False):
    users = {7: "fixture"}
    ids = pa.array(list(users), type=pa.int64())
    rows = [{"user_id": 7 if all_selected or i % 100 == 0 else i + 1000,
             "listened_at": 1_600_000_000 + i, "created": 1_600_000_100 + i,
             "recording_msid": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
             "recording_mbid": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
             "recording_name": "Fixture bài hát", "artist_name": "Fixture artist",
             "release_name": "Fixture release", "release_mbid": None,
             "artist_credit_mbids": [], "artist_credit_id": 123}
            for i in range(2000)]
    batch = pa.RecordBatch.from_pylist(rows)

    def legacy():
        selected = [(row, i) for i, row in enumerate(batch.to_pylist()) if row["user_id"] in users]
        return [r for r, _ in selected], [i for _, i in selected]

    old_rows, old_offsets = legacy()
    new_rows, new_offsets = candidate_rows(batch, ids)
    if new_offsets is None:
        new_offsets = list(range(batch.num_rows))
    assert old_rows == new_rows and old_offsets == new_offsets
    old_events = [normalize(row, "fixture", "fixture.parquet", 0, i)
                  for row, i in zip(old_rows, old_offsets, strict=True)]
    new_events = [normalize(row, "fixture", "fixture.parquet", 0, i)
                  for row, i in zip(new_rows, new_offsets, strict=True)]
    assert old_events == new_events
    # Warm both paths before the timed section; never time network or SQLite.
    legacy()
    candidate_rows(batch, ids)
    _, old_time = measure(legacy, 15)
    _, new_time = measure(lambda: candidate_rows(batch, ids), 15)
    return {"source_rows": batch.num_rows, "selected_rows": len(new_rows),
            "legacy_python_rows": batch.num_rows, "optimized_python_rows": len(new_rows),
            "legacy_seconds": old_time, "optimized_seconds": new_time,
            "speedup": old_time / new_time, "events_and_source_offsets_identical": True,
            "event_digest": hashlib.sha256(json.dumps(new_events, ensure_ascii=False).encode()).hexdigest()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, help="Optional existing state directory; read-only measurement")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.state and not args.state.is_dir():
        parser.error("--state must already exist")
    result = {"measured_at_utc": datetime.now(timezone.utc).isoformat(),
              "python": platform.python_version(), "platform": platform.system(),
              "pyarrow": pa.__version__, "external_network_used": False,
              "scope": "Stage microbenchmarks, not an end-to-end runtime estimate"}
    with tempfile.TemporaryDirectory(prefix="listenbrainz-bench-") as folder:
        root = Path(folder).resolve()
        assert root.parent == Path(tempfile.gettempdir()).resolve()
        for i in range(5000):
            target = root / str(i % 32) / f"{i}.json"
            target.parent.mkdir(exist_ok=True)
            target.write_bytes(b"x" * 128)
        result["inventory_fixture_5000_files"] = inventory(root, immutable=True)
    if args.state:
        result["inventory_live_state"] = inventory(args.state.resolve(), immutable=False)
    result["selection_1_percent"] = selection()
    result["selection_100_percent"] = selection(all_selected=True)
    encoded = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded, encoding="utf-8")
    print(encoded, end="")


if __name__ == "__main__":
    main()
