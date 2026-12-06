"""Cross-platform checkpoint transfer with private local fixtures, not a live Kaggle account."""

from contextlib import closing
import gzip
import json
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from unittest import mock
import zipfile

import cloud
import kaggle_ui
from lb_etl.io import atomic_json
from test_pipeline import Isolated


class KaggleResumeTests(Isolated):
    def setUp(self):
        super().setUp()
        self.active = self.root / "kaggle-vm"
        self.inputs = self.root / "kaggle-input"
        self.store = self.root / "kaggle-working/listenbrainz-etl/checkpoints"
        self.eligible()
        with self.state.db:
            self.state.set("plan", {"fixture": True, "source_revision": "keep-this"})
            self.state.set("scan_cursor", {"tar_offset": 12345, "group": 2, "batch": 3})
            self.state.set("fixture_cursor", 1)
            self.state.db.execute("CREATE TABLE fixture_events(id INTEGER PRIMARY KEY)")
            self.state.db.execute("INSERT INTO fixture_events VALUES (1)")

    def snapshot_input(self, name, when):
        folder = self.inputs / name
        # Source DB is at root, so snapshot outside it first, then copy the pair.
        with TemporaryDirectory() as scratch:
            item = cloud.snapshot(self.root, Path(scratch) / "colab-checkpoints")
            folder.mkdir(parents=True, exist_ok=True)
            for filename in (item["file"], item["id"] + ".json"):
                shutil.copyfile(Path(scratch) / "colab-checkpoints" / filename, folder / filename)
        item["created_at_utc"] = when
        atomic_json(folder / (item["id"] + ".json"), item)
        return item

    @staticmethod
    def cursor(state):
        with closing(sqlite3.connect(Path(state) / "state.sqlite3")) as db:
            return json.loads(db.execute("SELECT value FROM meta WHERE key='fixture_cursor'").fetchone()[0])

    @staticmethod
    def advance(state, steps):
        with closing(sqlite3.connect(Path(state) / "state.sqlite3")) as db:
            for _ in range(steps):
                cursor = json.loads(db.execute("SELECT value FROM meta WHERE key='fixture_cursor'").fetchone()[0]) + 1
                with db:
                    db.execute("INSERT INTO fixture_events VALUES (?)", (cursor,))
                    db.execute("UPDATE meta SET value=? WHERE key='fixture_cursor'", (json.dumps(cursor),))

    def test_newest_pair_across_inputs_wins_and_input_stays_unchanged(self):
        self.snapshot_input("old", "2026-01-01T00:00:00+00:00")
        self.advance(self.root, 2)
        newest = self.snapshot_input("new", "2026-01-02T00:00:00+00:00")
        before = {str(p): cloud.digest(p) for p in self.inputs.rglob("*") if p.is_file()}
        selected = kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertEqual(selected["id"], newest["id"])
        self.assertEqual(self.cursor(self.active), 3)
        with closing(sqlite3.connect(self.active / "state.sqlite3")) as db:
            self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='scan_cursor'").fetchone()[0]),
                             {"tar_offset": 12345, "group": 2, "batch": 3})
        self.assertEqual(before, {str(p): cloud.digest(p) for p in self.inputs.rglob("*") if p.is_file()})
        self.assertTrue(cloud.records(self.store))

    def test_corrupt_newest_falls_back_to_next_global_candidate(self):
        self.snapshot_input("old", "2026-01-01T00:00:00+00:00")
        self.advance(self.root, 1)
        middle = self.snapshot_input("middle", "2026-01-02T00:00:00+00:00")
        self.advance(self.root, 1)
        newest = self.snapshot_input("new", "2026-01-03T00:00:00+00:00")
        (self.inputs / "new" / newest["file"]).write_bytes(b"damaged fixture")
        selected = kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertEqual(selected["id"], middle["id"])
        self.assertEqual(self.cursor(self.active), 2)

    def test_zip_input_is_verified_and_resumes(self):
        item = self.snapshot_input("source", "2026-01-02T00:00:00+00:00")
        bundle_dir = self.root / "zip-input"
        cloud.bundle(self.inputs / "source", bundle_dir / "checkpoint-colab.zip")
        selected = kaggle_ui.prepare_store(self.active, self.store, bundle_dir)
        self.assertEqual(selected["id"], item["id"])
        self.assertEqual(self.cursor(self.active), 1)

    def test_missing_input_and_unsafe_zip_never_start_from_scratch(self):
        with self.assertRaises(ValueError):
            kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.inputs.mkdir()
        with zipfile.ZipFile(self.inputs / "checkpoint-unsafe.zip", "w") as archive:
            archive.writestr("../outside.json", "{}")
            archive.writestr("outside.gz", "fixture")
        with self.assertRaises(ValueError):
            kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertFalse((self.active / "state.sqlite3").exists())

    def test_checkpoint_without_frozen_plan_is_rejected_before_publication(self):
        with self.state.db:
            self.state.db.execute("DELETE FROM meta WHERE key='plan'")
        self.snapshot_input("invalid", "2026-01-01T00:00:00+00:00")
        with self.assertRaises(ValueError):
            kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertFalse((self.active / "state.sqlite3").exists())

    def test_rerun_keeps_existing_vm_database(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.advance(self.active, 3)
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertEqual(self.cursor(self.active), 4)

    def test_transfer_to_second_vm_continues_without_duplicate_events(self):
        self.snapshot_input("colab", "2026-01-01T00:00:00+00:00")
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.advance(self.active, 3)
        cloud.snapshot(self.active, self.store)
        cloud.bundle(self.store, self.store.parent / "checkpoint-latest.zip")
        second_vm = self.root / "next-kaggle-vm"
        second_store = self.root / "next-output/checkpoints"
        kaggle_ui.prepare_store(second_vm, second_store, self.store.parent)
        self.assertEqual(self.cursor(second_vm), 4)
        self.advance(second_vm, 2)
        with closing(sqlite3.connect(second_vm / "state.sqlite3")) as db:
            self.assertEqual(db.execute("SELECT id FROM fixture_events ORDER BY id").fetchall(), [(n,) for n in range(1, 7)])

    def test_bundle_fallback_and_failed_replacement_keep_previous_zip(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        good = cloud.records(self.store)[0]
        bad = cloud.snapshot(self.active, self.store)
        (self.store / bad["file"]).write_bytes(b"broken")
        output = self.store.parent / "checkpoint-latest.zip"
        packed = cloud.bundle(self.store, output)
        self.assertEqual(packed["id"], good["id"])
        before = cloud.digest(output)
        with mock.patch.object(cloud.zipfile.ZipFile, "write", side_effect=OSError("fixture copy interrupted")), self.assertRaises(OSError):
            cloud.bundle(self.store, output)
        self.assertEqual(cloud.digest(output), before)
        self.assertEqual(list(output.parent.glob("*.part")), [])

    def test_notebook_runs_bounded_batch_with_separate_save_and_report_timers(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        notebook = json.loads((cloud.ROOT / "notebooks/listenbrainz_kaggle.ipynb").read_text(encoding="utf-8"))
        cells = ["".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"]
        self.assertEqual(len(cells), 3)
        for cell in cells:
            compile(cell, "kaggle-notebook", "exec")
        self.assertNotIn("google.colab", "".join(cells))
        self.assertNotIn("ck_live_", "".join(cells))
        with mock.patch.object(cloud, "run_session", return_value=2) as run:
            namespace = {"KAGGLE_READY": True, "STATE": self.active, "STORE": self.store, "kaggle_ui": kaggle_ui}
            exec(cells[-1], namespace)
        self.assertEqual(namespace["SESSION_EXIT_CODE"], 2)
        self.assertEqual(run.call_args.kwargs["hours"], 10)
        self.assertEqual(run.call_args.kwargs["interval"], 180)
        self.assertEqual(run.call_args.kwargs["progress_interval"], 600)
        summary = json.loads((self.store.parent / "KAGGLE_SESSION.json").read_text())
        self.assertFalse(summary["dataset_complete"])
        self.assertIsNotNone(summary["checkpoint_id"])
        self.assertIn("until Kaggle", summary["durability"])

    def test_collector_error_returns_failure_but_keeps_reusable_output(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        with mock.patch.object(cloud, "run_session", side_effect=OSError("fixture interrupted source")):
            code = kaggle_ui.run(self.active, self.store)
        self.assertEqual(code, 1)
        self.assertTrue((self.store.parent / "checkpoint-latest.zip").is_file())
        self.assertIn("fixture interrupted source", json.loads((self.store.parent / "KAGGLE_SESSION.json").read_text())["last_error"])

    def test_kaggle_session_limit_cannot_exceed_safe_batch_window(self):
        with mock.patch.object(cloud, "run_session") as launch:
            for hours in (None, 0, -1, 11, float("nan"), float("inf")):
                with self.subTest(hours=hours), self.assertRaises(ValueError):
                    kaggle_ui.run(self.active, self.store, hours=hours)
            launch.assert_not_called()

    def test_bundle_cli_accepts_checkpoint_store_without_a_state_argument(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        output = self.root / "transfer/checkpoint-latest.zip"
        self.assertEqual(cloud.main(["bundle", "--store", str(self.inputs / "source"), "--bundle-output", str(output)]), 0)
        self.assertTrue(output.is_file())

    def test_bad_timestamp_cannot_hide_a_valid_pair_in_the_same_directory(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        bad = self.snapshot_input("source", "z-invalid-timestamp")
        selected = kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertNotEqual(selected["id"], bad["id"])
        self.assertEqual(self.cursor(self.active), 1)

    def test_no_free_space_keeps_previous_transfer_zip_and_checkpoint_pairs(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        output = self.store.parent / "checkpoint-latest.zip"
        cloud.bundle(self.store, output)
        before = cloud.digest(output)
        with mock.patch.object(cloud, "check_space", side_effect=cloud.CapacityError("fixture disk full")), self.assertRaises(cloud.CapacityError):
            cloud.bundle(self.store, output)
        self.assertEqual(cloud.digest(output), before)
        self.assertTrue(cloud.records(self.store))

    def test_bundle_never_deletes_another_owners_partial_file(self):
        self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        output = self.root / "transfer/checkpoint-latest.zip"
        output.parent.mkdir()
        partial = output.with_name(output.name + ".fixed.part")
        partial.write_bytes(b"another owner")
        with mock.patch.object(cloud.uuid, "uuid4", return_value=mock.Mock(hex="fixed")), self.assertRaises(FileExistsError):
            cloud.bundle(self.inputs / "source", output)
        self.assertEqual(partial.read_bytes(), b"another owner")

    def test_empty_input_preflight_stops_before_git_or_package_downloads(self):
        notebook = json.loads((cloud.ROOT / "notebooks/listenbrainz_kaggle.ipynb").read_text(encoding="utf-8"))
        first = next("".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code")
        self.inputs.mkdir()
        portable = first.replace("Path('/kaggle/input')", f"Path({str(self.inputs)!r})")
        with mock.patch("subprocess.run") as launch, mock.patch("subprocess.check_output") as output, self.assertRaisesRegex(ValueError, "Edit"):
            exec(portable, {})
        launch.assert_not_called()
        output.assert_not_called()
        self.assertFalse((self.active / "state.sqlite3").exists())

    def test_unrecognized_input_names_are_reported_without_reading_their_contents(self):
        self.inputs.mkdir()
        (self.inputs / "wrong-name.txt").write_text("fixture contents must not be printed")
        with self.assertRaises(ValueError) as failure:
            kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertIn("wrong-name.txt", str(failure.exception))
        self.assertIn("Edit", str(failure.exception))
        self.assertNotIn("fixture contents", str(failure.exception))
        self.assertFalse((self.active / "state.sqlite3").exists())

    def expand_input(self, folder, item):
        packed = folder / item["file"]
        raw = folder / item["file"][:-3] / "snapshot.sqlite3"
        raw.parent.mkdir()
        with gzip.open(packed, "rb") as source, raw.open("wb") as target:
            shutil.copyfileobj(source, target)
        packed.unlink()
        return raw

    def test_kaggle_expanded_gzip_preserves_input_cursor_and_provenance(self):
        item = self.snapshot_input("datasets/hoangzy/music-checkpoint", "2026-01-01T00:00:00+00:00")
        folder = self.inputs / "datasets/hoangzy/music-checkpoint"
        raw = self.expand_input(folder, item)
        before = cloud.digest(raw)
        selected = kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertEqual(selected["id"], item["id"])
        self.assertEqual(self.cursor(self.active), 1)
        self.assertEqual(cloud.digest(raw), before)
        info = json.loads((self.store.parent / "KAGGLE_IMPORT.json").read_text())
        self.assertEqual(info["input_transport"], "expanded")
        self.assertEqual(info["source_checkpoint_id"], item["id"])
        self.assertFalse(info["original_compressed_bytes_verified"])

    def test_expanded_database_wrong_hash_is_rejected_without_starting(self):
        item = self.snapshot_input("source", "2026-01-01T00:00:00+00:00")
        raw = self.expand_input(self.inputs / "source", item)
        with raw.open("r+b") as stream:
            stream.seek(100)
            stream.write(b"X")
        with self.assertRaises(ValueError):
            kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertFalse((self.active / "state.sqlite3").exists())

    def test_bad_expanded_newest_falls_back_to_older_verified_pair(self):
        old = self.snapshot_input("old", "2026-01-01T00:00:00+00:00")
        new = self.snapshot_input("new", "2026-01-02T00:00:00+00:00")
        raw = self.expand_input(self.inputs / "new", new)
        raw.write_bytes(b"truncated")
        selected = kaggle_ui.prepare_store(self.active, self.store, self.inputs)
        self.assertEqual(selected["id"], old["id"])
