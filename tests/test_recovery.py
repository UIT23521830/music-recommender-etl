from collections import Counter
from contextlib import ExitStack, closing, redirect_stdout
from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock
import hashlib
import sqlite3
import tarfile

import requests
import zstandard

import catalog
import export as exporter
import scan


RECORDING = "11111111-1111-4111-8111-111111111111"
ARTIST = "22222222-2222-4222-8222-222222222222"
PERSON = "demo-user-with-a-synthetic-id"


def range_result(start, timestamps):
    offset = start + 512
    events = [(PERSON, timestamp, RECORDING, ARTIST, "", "complete", "0", start) for timestamp in timestamps]
    return offset, 1024, '"fixture-etag"', offset - 1, 512, Counter(histories=1, profiles=1), events


class RecoveryTest(TestCase):
    def setUp(self):
        stack = self.enterContext(ExitStack())
        root = Path(stack.enter_context(TemporaryDirectory()))
        self.output = root / "outputs"
        stack.enter_context(mock.patch.object(scan, "DATA", root))
        stack.enter_context(mock.patch.object(scan, "PILOT", root / "legacy"))
        stack.enter_context(mock.patch.object(exporter, "PILOT", root / "legacy"))
        stack.enter_context(mock.patch.object(scan, "ARCHIVES", "0"))
        for module in (scan, catalog, exporter):
            stack.enter_context(mock.patch.object(module, "require_space"))
        stack.enter_context(mock.patch.object(catalog.shutil, "disk_usage", return_value=mock.Mock(free=16 * catalog.GIB)))
        stack.enter_context(redirect_stdout(StringIO()))

    def state(self, db):
        offset = db.execute("SELECT next_offset FROM archives").fetchone()[0]
        ranges = db.execute("SELECT COUNT(*) FROM ranges").fetchone()[0]
        events = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        return offset, ranges, events

    def batch(self, db):
        return scan.run_scan(db, {}, {RECORDING}, {ARTIST}, 1, None, ("complete",), False)

    def test_network_failure_resumes_at_last_committed_offset(self):
        with closing(scan.connect()) as db:
            scan.configure(db, "catalog-fixture", "profiles-fixture", ("complete",))
            with mock.patch.object(scan.time, "sleep"), mock.patch.object(scan, "scan_range", side_effect=[
                range_result(0, [100]), requests.Timeout("fixture timeout"),
                requests.Timeout("fixture timeout"), requests.Timeout("fixture timeout"),
            ]) as broken:
                with self.assertRaises(scan.PendingRangesError):
                    self.batch(db)
            self.assertEqual([call.args[2] for call in broken.call_args_list], [0, 512, 512, 512])
            self.assertEqual(self.state(db), (512, 1, 1))
            self.assertIn("fixture timeout", db.execute("SELECT last_error FROM archives").fetchone()[0])

        with closing(scan.connect()) as resumed:
            with mock.patch.object(scan, "scan_range", return_value=range_result(512, [100, 101])) as healthy:
                status = self.batch(resumed)
            healthy.assert_called_once()
            self.assertEqual(healthy.call_args.args[2:5], (512, 1024, '"fixture-etag"'))
            self.assertEqual(status["finished_archives"], 1)
            self.assertEqual(self.state(resumed), (1024, 2, 2))
            self.assertIsNone(resumed.execute("SELECT last_error FROM archives").fetchone()[0])
            with mock.patch.object(scan, "scan_range") as completed:
                self.batch(resumed)
            completed.assert_not_called()

    def test_failed_database_transaction_rolls_back_events_and_offset(self):
        with closing(scan.connect()) as db:
            scan.configure(db, "catalog-fixture", "profiles-fixture", ("complete",))
            db.execute("""CREATE TRIGGER fixture_crash BEFORE INSERT ON ranges
                BEGIN SELECT RAISE(ABORT, 'fixture failure during range commit'); END""")
            with self.assertRaises(sqlite3.IntegrityError):
                scan.commit_range(db, "complete", "0", 0, range_result(0, [100]))
            self.assertEqual(self.state(db), (0, 0, 0))
            db.execute("DROP TRIGGER fixture_crash")
            scan.commit_range(db, "complete", "0", 0, range_result(0, [100]))
            with self.assertRaisesRegex(RuntimeError, "Stale checkpoint"):
                scan.commit_range(db, "complete", "0", 0, range_result(0, [101]))
            self.assertEqual(self.state(db), (512, 1, 1))

    def test_streamed_tar_commits_only_the_complete_member(self):
        uuid = "01111111-1111-4111-8111-111111111111"
        user = hashlib.sha256(scan.IDENTITY_NAMESPACE + uuid.encode("ascii")).hexdigest()
        line = f"100\t{ARTIST}\t\t{RECORDING}\n".encode("ascii")
        payload = zstandard.ZstdCompressor().compress(line)
        body = BytesIO()
        with tarfile.open(fileobj=body, mode="w") as tar:
            member = tarfile.TarInfo(f"01/{uuid}.txt.zst")
            member.size = len(payload)
            tar.addfile(member, BytesIO(payload))
        data = body.getvalue()

        response = requests.Response()
        response.status_code = 206
        response.headers.update({"Content-Range": f"bytes 0-1023/{len(data)}", "ETag": '"fixture-etag"'})
        response.raw = BytesIO(data[:1024])
        people = {user: [30, "VN", "female"]}
        matcher = scan.make_matcher({RECORDING}, {ARTIST})
        with mock.patch.object(scan.requests, "get", return_value=response) as get:
            result = scan.scan_range("complete", "0", 0, None, None, 0, people, matcher, {RECORDING}, {ARTIST}, 1024)
        self.assertEqual(get.call_args.kwargs["headers"]["Range"], "bytes=0-1023")
        self.assertEqual(result[:3], (1024, len(data), '"fixture-etag"'))
        self.assertEqual(result[-1], [(user, 100, RECORDING, ARTIST, "", "complete", "0", 0)])

        changed = requests.Response()
        changed.status_code = 200
        changed.raw = BytesIO()
        with mock.patch.object(scan.requests, "get", return_value=changed) as get:
            with self.assertRaisesRegex(ValueError, "Archive validator no longer matches"):
                scan.scan_range("complete", "0", 1024, len(data), '"fixture-etag"', 0, people, matcher, {RECORDING}, {ARTIST}, 1024)
        self.assertEqual(get.call_args.kwargs["headers"]["If-Range"], '"fixture-etag"')

    def test_export_detects_mixed_files_and_rebuilds_from_db(self):
        catalogue = {
            "sources": {}, "summary": {"works_with_vie": 0}, "artists": {},
            "tracks": {RECORDING: {"recording_mbid": RECORDING, "recording_title": "Demo song", "artist_credit": "Demo artist"}},
        }
        people = {"source": {}, "rows": {PERSON: [30, "VN", "female"]}}
        with closing(scan.connect()) as db:
            scan.configure(db, "catalog-fixture", "profiles-fixture", ("complete",))
            scan.commit_range(db, "complete", "0", 0, range_result(0, [100, 100]))
            exporter.export(db, catalogue, people, self.output)
            self.assertEqual(exporter.check_export(self.output)["listens"], 1)
            (self.output / exporter.USERS_FILE).write_text("{}", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
                exporter.check_export(self.output)
            exporter.export(db, catalogue, people, self.output)
            self.assertEqual(exporter.check_export(self.output)["listens"], 1)

    def test_single_writer_lock_is_released(self):
        with scan.run_lock():
            with self.assertRaisesRegex(RuntimeError, "Another pipeline process"), scan.run_lock():
                self.fail("The state directory allowed a second writer")
        with scan.run_lock():
            pass
