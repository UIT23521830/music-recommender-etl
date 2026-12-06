"""Cloud UI, independently timed saves, and recovery after a simulated VM loss."""
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
from unittest import mock
import zipfile

import cloud
import colab_ui
from lb_etl import export
from lb_etl.io import Budget, MIB, atomic_json
from lb_etl.state import State
from test_pipeline import Isolated
import test_pipeline as fixtures


WRITER = '''
import json, os, sqlite3, sys, time
from pathlib import Path
root=Path(sys.argv[1]); steps=int(sys.argv[2])
(root/'fixture-child.pid').write_text(str(os.getpid()))
db=sqlite3.connect(root/'state.sqlite3',timeout=5)
db.execute('PRAGMA synchronous=FULL')
db.execute('CREATE TABLE IF NOT EXISTS fixture_events(id INTEGER PRIMARY KEY)')
for _ in range(steps):
    row=db.execute("SELECT value FROM meta WHERE key='fixture_cursor'").fetchone()
    cursor=json.loads(row[0]) if row else 0
    with db:
        db.execute('INSERT INTO fixture_events VALUES (?)',(cursor+1,))
        db.execute("INSERT INTO users(name,seed_count,status) VALUES (?,2,'fixture_done')",('fixture-'+str(cursor+1),))
        db.execute("INSERT OR REPLACE INTO meta VALUES ('fixture_cursor',?)",(json.dumps(cursor+1),))
    time.sleep(0.04)
db.close()
'''


class ColabResumeTests(Isolated):
    def setUp(self):
        super().setUp()
        self.active = self.root / "vm"
        self.store = self.root / "private-drive"
        self.state.close()
        self.state = State(self.active, Budget(self.active, 512 * MIB, 0))
        self.eligible()
        with self.state.db:
            self.state.set("plan", {"fixture": True})
            self.state.set("scan_cursor", {"tar_offset": 12345, "group": 2, "batch": 3})

    def bundle(self):
        origin = self.root / "original-checkpoints"
        item = cloud.snapshot(self.active, origin)
        bundle = self.root / "checkpoint.zip"
        with zipfile.ZipFile(bundle, "w", compression=zipfile.ZIP_STORED) as z:
            for name in (item["file"], item["id"] + ".json"):
                z.write(origin / name, name)
        return bundle, item

    def test_two_file_bundle_import_and_existing_store_are_idempotent(self):
        bundle, item = self.bundle()
        result = cloud.import_bundle(bundle, self.store)
        self.assertEqual(result, item)
        cloud.restore(self.store, self.root / "restored")
        with closing(sqlite3.connect(self.root / "restored/state.sqlite3")) as db:
            cursor = json.loads(db.execute("SELECT value FROM meta WHERE key='scan_cursor'").fetchone()[0])
            self.assertEqual(cursor, {"tar_offset": 12345, "group": 2, "batch": 3})
        before = cloud.digest(self.store / item["file"])
        with self.assertRaises(FileExistsError):
            cloud.import_bundle(bundle, self.store)
        self.assertEqual(cloud.digest(self.store / item["file"]), before)

    def test_invalid_zip_members_and_forged_lengths_never_publish(self):
        bundle, item = self.bundle()
        with zipfile.ZipFile(bundle) as original:
            body = original.read(item["file"])
            marker = original.read(item["id"] + ".json")
        for mode in ("traversal", "extra", "length", "digest"):
            bad = self.root / f"{mode}.zip"
            changed = json.loads(marker)
            if mode == "length":
                changed["bytes"] += 1
            if mode == "digest":
                changed["sha256"] = "0" * 64
            with zipfile.ZipFile(bad, "w") as z:
                z.writestr(item["id"] + ".json", json.dumps(changed))
                z.writestr("../outside.gz" if mode == "traversal" else item["file"], body)
                if mode == "extra":
                    z.writestr("unrelated.txt", "fixture")
            with self.assertRaises(ValueError):
                cloud.import_bundle(bad, self.store)
            self.assertEqual(cloud.records(self.store), [])

    def test_failed_drive_readback_preserves_last_good_checkpoint(self):
        original = cloud.snapshot(self.active, self.store)
        real_digest = cloud.digest
        def broken(path):
            return "0" * 64 if str(path).endswith(".part") else real_digest(path)
        with mock.patch.object(cloud, "digest", side_effect=broken), self.assertRaisesRegex(ValueError, "read-back"):
            cloud.snapshot(self.active, self.store)
        self.assertEqual(cloud.records(self.store)[0]["id"], original["id"])
        self.assertEqual(list(self.store.glob("*.part")), [])
        self.assertEqual(cloud.restore(self.store, self.root / "recovered")["id"], original["id"])

    def test_failed_import_copy_does_not_publish_or_delete_existing_partial(self):
        bundle, item = self.bundle()
        real_digest = cloud.digest
        def broken(path):
            return "0" * 64 if str(path).endswith(".part") else real_digest(path)
        with mock.patch.object(cloud, "digest", side_effect=broken), self.assertRaisesRegex(ValueError, "read-back"):
            cloud.import_bundle(bundle, self.store)
        self.assertEqual(cloud.records(self.store), [])
        self.assertEqual(list(self.store.glob("*.part")), [])
        partial = self.store / (item["file"] + ".part")
        partial.write_bytes(b"another owner")
        with self.assertRaises(FileExistsError):
            cloud.import_bundle(bundle, self.store)
        self.assertEqual(partial.read_bytes(), b"another owner")

    def test_backup_and_report_continue_during_network_cooldown(self):
        now = [0.0]
        saved, reports = [], []
        def save(*args):
            saved.append(now[0])
            return {"id": "fixture", "bytes": 123, "profiles_checked": 1}
        def report(*args, **kwargs):
            reports.append((now[0], kwargs["event"]))
        failed, finished = mock.Mock(), mock.Mock()
        failed.poll.return_value = 2
        finished.poll.return_value = 0
        with mock.patch.object(cloud.time, "monotonic", side_effect=lambda: now[0]), \
             mock.patch.object(cloud.time, "sleep", side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)), \
             mock.patch.object(cloud, "snapshot", side_effect=save), \
             mock.patch.object(cloud, "report_progress", side_effect=report), \
             mock.patch.object(cloud, "stop_child"), \
             mock.patch.object(cloud.subprocess, "Popen", side_effect=[failed, finished]) as launch:
            code = cloud.run_session(self.active, self.store, hours=0.1, interval=60, progress_interval=120)
        self.assertEqual(code, 0)
        self.assertEqual(launch.call_count, 2)
        self.assertTrue({60.0, 120.0, 180.0, 240.0}.issubset(saved))
        self.assertIn((120.0, "progress"), reports)
        self.assertIn((240.0, "progress"), reports)

    def test_keyboard_interrupt_saves_a_final_restorable_checkpoint(self):
        child = mock.Mock()
        child.poll.return_value = None
        with mock.patch.object(cloud.subprocess, "Popen", return_value=child), \
             mock.patch.object(cloud, "stop_child") as stop, \
             mock.patch.object(cloud.time, "sleep", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            cloud.run_session(self.active, self.store, interval=180, progress_interval=600)
        stop.assert_called_once_with(child)
        self.assertEqual(len(cloud.records(self.store)), 2)
        cloud.restore(self.store, self.root / "after-stop")

    def test_final_save_error_cannot_be_reported_as_success(self):
        first = cloud.snapshot(self.active, self.store)
        child = mock.Mock()
        child.poll.return_value = 0
        with mock.patch.object(cloud.subprocess, "Popen", return_value=child), \
             mock.patch.object(cloud, "stop_child"), \
             mock.patch.object(cloud, "snapshot", side_effect=[first, OSError("fixture Drive offline")]), \
             mock.patch.object(cloud, "report_progress") as report, self.assertRaises(OSError):
            cloud.run_session(self.active, self.store)
        self.assertEqual(report.call_args.kwargs["session_code"], 1)
        self.assertEqual(cloud.records(self.store)[0]["id"], first["id"])

    def test_first_upload_is_automatic_and_new_cloud_backup_wins(self):
        bundle, item = self.bundle()
        empty_vm = self.root / "new-vm"
        upload = mock.Mock(return_value={"checkpoint-colab.zip": bundle.read_bytes()})
        colab_ui.prepare_store(empty_vm, self.store, upload)
        upload.assert_called_once()
        current = cloud.snapshot(self.active, self.store)
        upload.reset_mock()
        result = colab_ui.prepare_store(empty_vm, self.store, upload)
        upload.assert_not_called()
        self.assertEqual(result["id"], current["id"])

    def test_notebook_compiles_and_launches_separate_save_report_intervals(self):
        notebook = json.loads((cloud.ROOT / "notebooks/listenbrainz_colab.ipynb").read_text(encoding="utf-8"))
        cells = ["".join(c["source"]) for c in notebook["cells"] if c["cell_type"] == "code"]
        self.assertEqual(len(cells), 3)
        for cell in cells:
            compile(cell, "colab-notebook", "exec")
        self.assertNotIn("ck_live_", "".join(cells))
        self.assertNotIn("LOCAL_RUN_STOPPED = False", "".join(cells))
        with mock.patch.object(cloud, "run_session", return_value=0) as run, \
             mock.patch.object(colab_ui, "save_completed_results"):
            namespace = {"DRIVE_READY": True, "STATE": self.active, "STORE": self.store, "colab_ui": colab_ui}
            exec(cells[-1], namespace)
            self.assertEqual(namespace["SESSION_EXIT_CODE"], 0)
        self.assertEqual(run.call_args.kwargs["interval"], 180)
        self.assertEqual(run.call_args.kwargs["progress_interval"], 600)
        self.assertIsNone(run.call_args.kwargs["hours"])

    def test_cancelled_initial_upload_cannot_start_an_empty_collection(self):
        with self.assertRaises(ValueError):
            colab_ui.prepare_store(self.root / "empty-vm", self.store, lambda: {})
        with mock.patch.object(cloud, "run_session") as launch, self.assertRaises(ValueError):
            colab_ui.run(self.root / "empty-vm", self.store)
        launch.assert_not_called()

    def test_unmounted_drive_stops_and_never_writes_to_a_fake_mount(self):
        item = cloud.snapshot(self.active, self.store)
        healthy = [True]
        def guard():
            if not healthy[0]:
                raise OSError("fixture Drive unmounted")
        def sleep(seconds):
            healthy[0] = False
        child = mock.Mock()
        child.poll.return_value = None
        with mock.patch.object(cloud.subprocess, "Popen", return_value=child), \
             mock.patch.object(cloud, "stop_child") as stop, \
             mock.patch.object(cloud.time, "sleep", side_effect=sleep), \
             mock.patch.object(cloud, "report_progress") as report, self.assertRaises(OSError):
            cloud.run_session(self.active, self.store, interval=0.001, storage_check=guard)
        stop.assert_called_once_with(child)
        self.assertFalse(report.call_args.kwargs["persist"])
        self.assertTrue(cloud.records(self.store))
        cloud.restore(self.store, self.root / "after-unmount")

    def test_output_copy_is_verified_idempotent_and_repairs_partial_copy(self):
        fixtures.ExportTests.fixture_dataset(self)
        export.publish(self.state)
        output = colab_ui.save_completed_results(self.active, self.store)
        self.assertTrue((output / "manifest.json").is_file())
        self.assertEqual(colab_ui.save_completed_results(self.active, self.store), output)
        (output / "listens.jsonl").write_text("corrupt fixture")
        self.assertEqual(colab_ui.save_completed_results(self.active, self.store), output)
        export.check_manifest(output / "manifest.json")
        self.assertEqual(len(list((self.store.parent / "results").iterdir())), 2)

    def test_abrupt_vm_loss_restores_nonzero_cursor_and_continues_without_duplicates(self):
        self.state.close()
        self.state = None
        runner = self.root / "fixture_runner.py"
        writer = self.root / "fixture_writer.py"
        writer.write_text(WRITER, encoding="utf-8")
        runner.write_text("import sys\nfrom pathlib import Path\nsys.path.insert(0,sys.argv[1])\nimport cloud\nclass ExternalWork:\n def poll(self): return None\ncloud.subprocess.Popen=lambda *a,**k:ExternalWork()\ncloud.run_session(Path(sys.argv[2]),Path(sys.argv[3]),hours=1,interval=0.25,progress_interval=600,command=['fixture-writer-owned-by-test'])\n", encoding="utf-8")
        log = (self.root / "fixture.log").open("w", encoding="utf-8")
        worker = subprocess.Popen([sys.executable, "-X", "utf8", "-B", str(writer), str(self.active), "2000"], stdout=log, stderr=subprocess.STDOUT)
        parent = subprocess.Popen([sys.executable, "-X", "utf8", "-B", str(runner), str(cloud.ROOT),
                                   str(self.active), str(self.store), str(writer)], stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 25
            captured = False
            while time.monotonic() < deadline:
                saved = cloud.records(self.store)
                if len(saved) >= 2 and saved[0]["profiles_checked"] > 1:
                    captured = True
                    break
                if parent.poll() is not None:
                    self.fail((self.root / "fixture.log").read_text(encoding="utf-8"))
                time.sleep(0.1)
            self.assertTrue(captured, "No periodic checkpoint within deadline")
            # Kill both processes, matching a lost VM rather than a graceful stop.
            parent.kill()
            parent.wait(timeout=10)
            worker.kill()
            worker.wait(timeout=10)
            time.sleep(0.2)
            assert self.active.resolve().is_relative_to(self.root.resolve())
            for attempt in range(50):
                try:
                    shutil.rmtree(self.active)
                    break
                except PermissionError:
                    if attempt == 49:
                        raise
                    time.sleep(0.1)
            cloud.restore(self.store, self.active)
            with closing(sqlite3.connect(self.active / "state.sqlite3")) as db:
                start = json.loads(db.execute("SELECT value FROM meta WHERE key='fixture_cursor'").fetchone()[0])
                self.assertGreater(start, 0)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM fixture_events").fetchone()[0], start)
            subprocess.run([sys.executable, "-X", "utf8", "-B", str(writer), str(self.active), "3"], check=True, timeout=10)
            with closing(sqlite3.connect(self.active / "state.sqlite3")) as db:
                cursor = json.loads(db.execute("SELECT value FROM meta WHERE key='fixture_cursor'").fetchone()[0])
                self.assertEqual(cursor, start + 3)
                self.assertEqual(db.execute("SELECT COUNT(*) FROM fixture_events").fetchone()[0], start + 3)
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait(timeout=10)
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=10)
            log.close()
