"""Compare optimized ingestion against the original loop, including provenance."""

import json
import os
from pathlib import Path
import sqlite3
import stat
from types import SimpleNamespace
from unittest import mock

import pyarrow as pa

from lb_etl import io, scan
from lb_etl.io import Budget, CapacityError, Http, MIB
from lb_etl.state import State
from test_pipeline import SONG2, Isolated, event


def original_commit(state, member, group, number, rows, users, cursor):
    """Frozen pre-optimization algorithm as a regression oracle."""
    key = (member["header_offset"], group, number)
    with state.transaction(64 * MIB):
        if not state.db.execute("SELECT 1 FROM batches WHERE member_offset=? AND row_group=? AND batch=?", key).fetchone():
            added = 0
            for ordinal, row in enumerate(rows, start=number * scan.BATCH_SIZE):
                name = users.get(row["user_id"])
                if name is None:
                    continue
                identity, value, encoded = scan.normalize(row, name, member["name"], group, ordinal)
                inserted = state.db.execute("INSERT OR IGNORE INTO listens VALUES (?,?,?,?,?)", (identity, row["user_id"], value["listened_at"], value["recording_mbid"], encoded))
                added += inserted.rowcount
                if value["recording_mbid"]:
                    state.db.execute("INSERT OR IGNORE INTO recordings(mbid) VALUES (?)", (value["recording_mbid"],))
            state.db.execute("INSERT INTO batches VALUES (?,?,?,?)", (*key, len(rows)))
            state.set("listens_stored_count", state.get("listens_stored_count", 0) + added)
            state.bump_revision()
        state.set("scan_cursor", cursor)


class VectorizedTests(Isolated):
    def test_inventory_is_exact_and_never_reuses_stale_size(self):
        folder = self.root / "nested" / "deep"
        folder.mkdir(parents=True)
        (folder / "x.part").write_bytes(b"x" * 1234)
        (self.root / ".hidden").write_bytes(b"x" * 17)
        expected = sum(p.stat().st_size for p in self.root.rglob("*") if p.is_file())
        self.assertEqual(self.budget.used(), expected)
        (folder / "x.part").write_bytes(b"x" * 5678)
        self.assertEqual(self.budget.used(), expected + 5678 - 1234)
        self.budget.max_bytes = self.budget.used() + 100
        (folder / "new-file").write_bytes(b"x" * 101)
        with self.assertRaises(CapacityError):
            self.budget.check()

    def test_inventory_refuses_links_and_reparse_points(self):
        for info in [SimpleNamespace(st_mode=stat.S_IFLNK, st_file_attributes=0),
                     SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=1024)]:
            entry = mock.Mock()
            entry.stat.return_value = info
            with mock.patch.object(io.stat, "FILE_ATTRIBUTE_REPARSE_POINT", 1024, create=True), mock.patch.object(io.os, "scandir") as walk:
                walk.return_value.__enter__.return_value = iter([entry])
                with self.assertRaisesRegex(ValueError, "symlinks or reparse"):
                    self.budget.used()

    def test_prune_keeps_newest_cache_and_unrelated_files(self):
        folder = self.root / "http-cache"
        folder.mkdir()
        for name, size, stamp in [("old.json", 100, 100), ("middle.json", 200, 200), ("new.json", 300, 300)]:
            path = folder / name
            path.write_bytes(b"x" * size)
            os.utime(path, (stamp, stamp))
        (folder / "notes.txt").write_text("unrelated")
        http = Http(self.root, self.budget)
        self.addCleanup(http.session.close)
        http.prune_cache(max_bytes=350)
        self.assertFalse((folder / "old.json").exists())
        self.assertFalse((folder / "middle.json").exists())
        self.assertEqual((folder / "new.json").stat().st_size, 300)
        self.assertEqual((folder / "notes.txt").read_text(), "unrelated")

    def test_vectorized_and_original_ingestion_have_identical_rows_and_cursor(self):
        second = self.root / "optimized"
        other = State(second, Budget(second, 512 * MIB, 0))
        self.addCleanup(other.close)
        rows = [event(user=3), event(user=2), event(user=None), event(user=2, mid=SONG2),
                event(1_500_000_001, user=4), event(1_500_000_002, mid=None, user=2)]
        rows[1]["recording_name"] = "Bài hát - live"
        batch = pa.RecordBatch.from_pylist(rows)
        users = {2: "fixture-user", 4: "other-user"}
        ids = pa.array(sorted(users), type=pa.int64())
        member = {"header_offset": 512, "name": "fixture/member.parquet"}
        cursor = {"tar_offset": 512, "group": 2, "batch": 4}
        original_commit(self.state, member, 2, 3, batch.to_pylist(), users, cursor)
        selected, offsets = scan.candidate_rows(batch, ids)
        self.assertEqual(offsets, [1, 3, 4, 5])
        scan.commit_batch(other, member, 2, 3, selected, users, cursor, source_rows=batch.num_rows, row_offsets=offsets)
        # Repeat the batch and include a duplicate event in a subsequent batch.
        for number in (3, 4):
            original_commit(self.state, member, 2, number, batch.to_pylist(), users, cursor)
            scan.commit_batch(other, member, 2, number, selected, users, cursor, source_rows=batch.num_rows, row_offsets=offsets)
        for table, order in [("listens", "event_key"), ("recordings", "mbid"), ("batches", "member_offset,row_group,batch")]:
            left = [tuple(r) for r in self.state.db.execute(f"SELECT * FROM {table} ORDER BY {order}")]
            right = [tuple(r) for r in other.db.execute(f"SELECT * FROM {table} ORDER BY {order}")]
            self.assertEqual(left, right, table)
        for key in ("scan_cursor", "listens_stored_count", "data_revision"):
            self.assertEqual(self.state.get(key), other.get(key), key)
        self.assertEqual(other.get("listens_stored_count"), 3)
        heard = [json.loads(r[0]) for r in other.db.execute("SELECT data FROM listens ORDER BY listened_at,user_id")]
        self.assertEqual(sorted(x["source"]["row"] for x in heard), [6001, 6004, 6005])
        self.assertEqual(other.db.execute("SELECT source_rows FROM batches LIMIT 1").fetchone()[0], 6)

    def test_all_none_and_non_int64_paths_preserve_lookup_semantics(self):
        batch = pa.RecordBatch.from_pylist([event(user=2), event(1_500_000_001, user=2)])
        rows, offsets = scan.candidate_rows(batch, pa.array([2], type=pa.int64()))
        self.assertEqual(rows, batch.to_pylist())
        self.assertIsNone(offsets)
        self.assertEqual(scan.candidate_rows(batch, pa.array([], type=pa.int64())), ([], []))
        strings = pa.RecordBatch.from_pylist([{**event(), "user_id": "2"}])
        rows, offsets = scan.candidate_rows(strings, pa.array([2], type=pa.int64()))
        self.assertEqual(rows, strings.to_pylist())
        self.assertIsNone(offsets)
        scan.commit_batch(self.state, {"header_offset": 0, "name": "fixture"}, 0, 0, rows, {2: "fixture-user"}, {})
        self.assertEqual(self.state.get("listens_stored_count"), 0)

    def test_invalid_source_offsets_cannot_commit(self):
        member = {"header_offset": 0, "name": "fixture"}
        for offsets in ([1, 0], [0, 0], [0, 2], [0, True]):
            with self.assertRaises(ValueError):
                scan.commit_batch(self.state, member, 0, 0, [event(), event()], {2: "fixture-user"}, {}, source_rows=2, row_offsets=offsets)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0)
        self.assertIsNone(self.state.get("scan_cursor"))

    def test_bulk_insert_failure_rolls_back_events_batch_and_cursor(self):
        with self.state.db:
            self.state.db.execute("CREATE TRIGGER fixture_fail BEFORE INSERT ON recordings BEGIN SELECT RAISE(ABORT,'fixture bulk failure'); END")
        member = {"header_offset": 0, "name": "fixture"}
        cursor = {"tar_offset": 0, "group": 0, "batch": 1}
        with self.assertRaises(sqlite3.IntegrityError):
            scan.commit_batch(self.state, member, 0, 0, [event()], {2: "fixture-user"}, cursor)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 0)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0)
        self.assertIsNone(self.state.get("scan_cursor"))
        with self.state.db:
            self.state.db.execute("DROP TRIGGER fixture_fail")
        scan.commit_batch(self.state, member, 0, 0, [event()], {2: "fixture-user"}, cursor)
        self.assertEqual(self.state.get("listens_stored_count"), 1)
        self.assertEqual(self.state.get("scan_cursor"), cursor)
