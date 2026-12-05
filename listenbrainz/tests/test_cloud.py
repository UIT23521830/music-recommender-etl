"""Checkpoint integrity, fallback, retention, and an interrupted local session."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
from unittest import mock

import cloud
from lb_etl.io import CapacityError, GIB
from test_pipeline import Isolated


class CloudCheckpointTests(Isolated):
    def setUp(self):
        super().setUp()
        self.store = self.root / "private-backups"
        self.active = self.root / "active"
        self.active.mkdir()
        # The existing isolated State uses self.root, keeping backups outside it
        # by using a separate child directory for the source database.
        self.state.close()
        from lb_etl.state import State
        from lb_etl.io import Budget, MIB
        self.state = State(self.active, Budget(self.active, 512 * MIB, 0))
        self.eligible()
        with self.state.transaction():
            self.state.set("plan", {"fixture": True})
            self.state.set("scan_cursor", {"tar_offset": 1234, "group": 2, "batch": 3})

    def test_online_roundtrip_preserves_rows_cursors_and_discards_export_pointers(self):
        with self.state.transaction():
            self.state.set("published_manifest", "exports/old/manifest.json")
            self.state.set("export_attempt", {"token": "old"})
        (self.active / "http-cache").mkdir()
        (self.active / "http-cache" / "not-needed.json").write_text("fixture")
        before = [tuple(r) for r in self.state.db.execute("SELECT * FROM users")]
        item = cloud.snapshot(self.active, self.store)
        destination = self.root / "restored"
        self.assertEqual(cloud.restore(self.store, destination)["id"], item["id"])
        with closing(sqlite3.connect(destination / "state.sqlite3")) as c:
            self.assertEqual(c.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(c.execute("SELECT * FROM users").fetchall(), before)
            self.assertEqual(json.loads(c.execute("SELECT value FROM meta WHERE key='scan_cursor'").fetchone()[0]), {"tar_offset": 1234, "group": 2, "batch": 3})
            self.assertEqual(c.execute("SELECT COUNT(*) FROM meta WHERE key IN ('published_manifest','export_attempt')").fetchone()[0], 0)
        self.assertFalse((destination / "http-cache").exists())
        self.assertEqual(json.loads((destination / "source-plan.json").read_text()), {"fixture": True})
        with self.assertRaises(FileExistsError):
            cloud.restore(self.store, destination)

    def test_corrupt_latest_falls_back_and_retains_only_two_generations(self):
        cloud.snapshot(self.active, self.store)
        previous = cloud.snapshot(self.active, self.store)
        latest = cloud.snapshot(self.active, self.store)
        self.assertEqual(len(cloud.records(self.store)), 2)
        (self.store / latest["file"]).write_bytes(b"corrupted fixture")
        result = cloud.restore(self.store, self.root / "restored")
        self.assertEqual(result["id"], previous["id"])
        self.assertTrue((self.active / "state.sqlite3").exists())

    def test_store_limit_preserves_previous_checkpoint(self):
        original = cloud.snapshot(self.active, self.store)
        with self.assertRaises(CapacityError):
            cloud.snapshot(self.active, self.store, max_store_bytes=1)
        self.assertEqual(cloud.records(self.store)[0]["id"], original["id"])

    def test_failed_manifest_write_keeps_previous_and_removes_partial_archive(self):
        original = cloud.snapshot(self.active, self.store)
        with mock.patch.object(cloud, "atomic_json", side_effect=OSError("fixture storage interrupted")):
            with self.assertRaises(OSError):
                cloud.snapshot(self.active, self.store)
        self.assertEqual(len(list(self.store.glob("*.sqlite3.gz"))), 1)
        self.assertEqual(cloud.restore(self.store, self.root / "restored")["id"], original["id"])

    def test_unsafe_manifest_and_oversized_restore_are_rejected(self):
        original = cloud.snapshot(self.active, self.store)
        with self.assertRaises(ValueError):
            cloud.restore(self.store, self.root / "too-small", max_database_bytes=1)
        path = self.store / (original["id"] + ".json")
        original["file"] = "../outside.sqlite3.gz"
        path.write_text(json.dumps(original))
        self.assertEqual(cloud.records(self.store), [])
        with self.assertRaises(ValueError):
            cloud.restore(self.store, self.root / "unsafe")

    def test_bounded_session_stops_its_child_and_saves_checkpoint(self):
        command = [sys.executable, "-c", "import time; time.sleep(60)"]
        self.assertTrue(cloud.ready(self.active))
        code = cloud.run_session(self.active, self.store, hours=0.0001, interval=180, command=command)
        self.assertEqual(code, 0)
        self.assertTrue(cloud.records(self.store))
        cloud.restore(self.store, self.root / "restored")
