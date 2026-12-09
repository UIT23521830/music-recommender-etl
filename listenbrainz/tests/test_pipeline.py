"""Synthetic fault fixtures only. No real network calls or changes to pilot data."""

from collections import Counter
from datetime import datetime, timezone
from io import BytesIO
import json
import hashlib
import os
from pathlib import Path
import re
import sqlite3
import tarfile
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import pyarrow as pa
import pyarrow.parquet as pq
import requests
import zstandard

from lb_etl import dump, export, metadata, profiles, scan
from lb_etl.io import Budget, CapacityError, Http, MIB, SourceChanged, atomic_json, fetch_bytes, writer_lock
from lb_etl.state import State
import pipeline


ARTIST = "22222222-2222-4222-8222-222222222222"
SONG1 = "11111111-1111-4111-8111-111111111111"
SONG2 = "33333333-3333-4333-8333-333333333333"
MSID = "44444444-4444-4444-8444-444444444444"
RELEASE = "55555555-5555-4555-8555-555555555555"
SOURCE = {"url": "https://offline-test.invalid/source.tar", "etag": '"fixture-v1"', "last_modified": "Mon, 01 Jan 2024 00:00:00 GMT"}


def response(status=200, body=b"{}", headers=None, url=SOURCE["url"]):
    value = requests.Response()
    value.status_code, value.url, value.raw = status, url, BytesIO(body)
    value.headers.update(headers or {})
    return value


def event(at=1_500_000_000, mid=SONG1, user=2):
    return {"listened_at": datetime.fromtimestamp(at, timezone.utc), "created": datetime.fromtimestamp(at + 10, timezone.utc),
            "user_id": user, "recording_msid": MSID, "recording_name": "Song A" if mid == SONG1 else "Song B",
            "recording_mbid": mid, "artist_name": "Fixture Artist", "artist_credit_id": 5,
            "release_name": "Fixture Album", "release_mbid": RELEASE, "artist_credit_mbids": [ARTIST]}


def tar_fixture(rows=None, long_name=False, row_group_size=2):
    schema = pa.schema([
        ("listened_at", pa.timestamp("ms")), ("created", pa.timestamp("ms")), ("user_id", pa.int64()),
        ("recording_msid", pa.string()), ("artist_name", pa.string()), ("artist_credit_id", pa.int64()),
        ("release_name", pa.string()), ("release_mbid", pa.string()), ("recording_name", pa.string()),
        ("recording_mbid", pa.string()), ("artist_credit_mbids", pa.list_(pa.string()))])
    sink = BytesIO()
    pq.write_table(pa.Table.from_pylist(rows or [event(), event(1_500_000_001), event(1_500_000_002), event(1_500_000_003, user=3)], schema=schema), sink, row_group_size=row_group_size)
    target = BytesIO()
    name = ("fixture/" + "x" * 150 + "/0.parquet") if long_name else "fixture/0.parquet"
    with tarfile.open(fileobj=target, mode="w", format=tarfile.PAX_FORMAT) as archive:
        member = tarfile.TarInfo(name)
        member.size = len(sink.getvalue())
        archive.addfile(member, BytesIO(sink.getvalue()))
    return target.getvalue(), name


class Isolated(TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory(prefix="listenbrainz-etl-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.budget = Budget(self.root, 512 * MIB, 0)
        self.state = State(self.root, self.budget)
        self.addCleanup(lambda: self.state.close() if self.state else None)

    def eligible(self):
        data = {"user_id": "fixture-user", "age": 21, "gender": "male", "country": "VN", "listenbrainz_numeric_id": 2, "sources": [{"fixture": True}]}
        with self.state.db:
            self.state.db.execute("INSERT OR REPLACE INTO users VALUES (?,?,?,?,?)", ("fixture-user", 2, "eligible", 2, json.dumps(data)))

    def remote(self, body):
        http = Http(self.root, self.budget)
        self.addCleanup(http.session.close)
        session = mock.Mock()

        def get(url, params=None, headers=None, **kwargs):
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", headers["Range"])
            begin, end = map(int, match.groups())
            return response(206, body[begin:end + 1], {"Content-Range": f"bytes {begin}-{end}/{len(body)}", "ETag": SOURCE["etag"], "Last-Modified": SOURCE["last_modified"]}, url)

        session.get.side_effect = get
        http.session = session
        return http, {**SOURCE, "bytes": len(body)}


class TransportTests(Isolated):
    def test_cli_network_failure_preserves_state_and_releases_lock(self):
        self.state.close()
        self.state = None
        plan = {"sources": {"listens": {"url": "https://offline-test.invalid/fixture"}}}
        with mock.patch.object(pipeline, "ensure_plan", return_value=plan), mock.patch.object(pipeline, "run", side_effect=requests.Timeout("fixture CLI timeout")):
            code = pipeline.main(["run", "--state", str(self.root)])
        self.assertEqual(code, 2)
        progress = json.loads((self.root / "progress.json").read_text())
        self.assertEqual(progress["status"], "failed")
        self.assertIn("Timeout", progress["last_error"])
        with writer_lock(self.root):
            pass

    def test_exhausted_429_still_honors_server_cooldown(self):
        session = mock.Mock()
        session.get.return_value = response(429, headers={"Retry-After": "120"})
        with mock.patch("lb_etl.io.time.sleep") as sleep, self.assertRaises(requests.HTTPError):
            fetch_bytes(session, SOURCE["url"], attempts=1)
        self.assertGreaterEqual(sum(c.args[0] for c in sleep.call_args_list), 120)

    def test_retry_after_and_transport_failures(self):
        session = mock.Mock()
        session.get.side_effect = [response(429, headers={"Retry-After": "120"}), requests.Timeout("fixture timeout"), requests.ConnectionError("fixture disconnect"), response(body=b'{"ok":true}')]
        with mock.patch("lb_etl.io.time.sleep") as sleep:
            body, _ = fetch_bytes(session, SOURCE["url"])
        self.assertEqual(json.loads(body), {"ok": True})
        self.assertEqual(session.get.call_count, 4)
        self.assertGreaterEqual(sum(c.args[0] for c in sleep.call_args_list), 120)

    def test_feedback_download_resumes_partial_and_checks_digest(self):
        body = b"fixture-feedback-content" * 100
        http, source = self.remote(body)
        original = http.session.get.side_effect

        def get(url, **kwargs):
            if url.endswith(".sha256"):
                return response(body=hashlib.sha256(body).hexdigest().encode(), url=url)
            return original(url, **kwargs)

        http.session.get.side_effect = get
        partial = self.root / "feedback-source.tar.part"
        partial.write_bytes(body[:123])
        with mock.patch("lb_etl.io.time.sleep"):
            path, digest = dump.download_feedback(http, source, self.root)
        self.assertEqual(path.read_bytes(), body)
        self.assertEqual(digest, hashlib.sha256(body).hexdigest())
        ranges = [c.kwargs["headers"]["Range"] for c in http.session.get.call_args_list if c.kwargs.get("headers", {}).get("Range")]
        self.assertEqual(ranges, [f"bytes=123-{len(body)-1}"])
        self.assertFalse(partial.exists())

    def test_short_range_retried_before_return(self):
        session = mock.Mock()
        session.get.side_effect = [response(body=b"a"), response(body=b"ab")]
        with mock.patch("lb_etl.io.time.sleep"):
            body, _ = fetch_bytes(session, SOURCE["url"], expected_length=2)
        self.assertEqual(body, b"ab")
        self.assertEqual(session.get.call_count, 2)

    def test_permanent_http_error_not_retried(self):
        session = mock.Mock()
        session.get.return_value = response(404)
        with mock.patch("lb_etl.io.time.sleep"), self.assertRaises(requests.HTTPError):
            fetch_bytes(session, SOURCE["url"])
        self.assertEqual(session.get.call_count, 1)

    def test_changed_validator_and_ignored_range_rejected(self):
        http, source = self.remote(b"x" * 1024)
        http.session.get.side_effect = None
        http.session.get.return_value = response(200, b"x" * 1024)
        with self.assertRaises(SourceChanged):
            dump.range_bytes(http, source, 0, 512)
        http.session.get.return_value = response(206, b"x" * 512, {"Content-Range": "bytes 0-511/1024", "ETag": '"different"'})
        with self.assertRaises(SourceChanged):
            dump.range_bytes(http, source, 0, 512)
        self.assertIsNone(self.state.get("scan_cursor"))

    def test_corrupt_cache_recovered_and_replayed(self):
        http = Http(self.root, self.budget)
        self.addCleanup(http.session.close)
        http.session = mock.Mock()
        http.session.get.side_effect = lambda *a, **k: response(body=b'{"ok":true}')
        first, source = http.cached(SOURCE["url"])
        cache = next((self.root / "http-cache").glob("*.json"))
        cache.write_text("{broken", encoding="utf-8")
        with mock.patch("lb_etl.io.time.sleep"):
            second, _ = http.cached(SOURCE["url"])
            third, _ = http.cached(SOURCE["url"])
        self.assertEqual(first, second)
        self.assertEqual(second, third)
        self.assertEqual(http.session.get.call_count, 2)

    def test_atomic_write_reserves_temporary_file_space(self):
        small = self.root / "small-budget"
        budget = Budget(small, 1024, 0)
        target = small / "good.json"
        atomic_json(target, {"old": "x" * 600}, budget)
        before = target.read_bytes()
        with self.assertRaises(CapacityError):
            atomic_json(target, {"new": "x" * 600}, budget)
        self.assertEqual(target.read_bytes(), before)
        self.assertFalse(list(small.glob("*.tmp")))

    def test_windows_reader_sharing_lock_is_retried(self):
        target = self.root / "progress.json"
        actual = os.replace
        attempts = 0

        def replace(source, destination):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise PermissionError("synthetic short-lived Windows reader lock")
            return actual(source, destination)

        with mock.patch("lb_etl.io.os.replace", side_effect=replace), mock.patch("lb_etl.io.time.sleep"):
            atomic_json(target, {"state": "running"}, self.budget)
        self.assertEqual(attempts, 3)
        self.assertEqual(json.loads(target.read_text())["state"], "running")

    def test_single_writer_and_release(self):
        with writer_lock(self.root):
            with self.assertRaises(RuntimeError):
                with writer_lock(self.root):
                    self.fail("Second writer acquired the lock")
        with writer_lock(self.root):
            pass


class ScanTests(Isolated):
    def test_progress_reports_disk_limits_and_database_cap_can_be_raised(self):
        self.state.progress(force=True, phase="test", status="running")
        value = json.loads((self.root / "progress.json").read_text())
        self.assertEqual(value["state_limit_bytes"], self.budget.max_bytes)
        self.assertGreater(value["disk_free_bytes"], 0)
        self.assertGreater(value["state_bytes"], 0)
        self.state.close()
        self.state = State(self.root, self.budget, max_db_bytes=64 * MIB)
        pages = self.state.db.execute("PRAGMA max_page_count").fetchone()[0]
        page_size = self.state.db.execute("PRAGMA page_size").fetchone()[0]
        self.assertEqual(pages * page_size, 64 * MIB)
    def test_pax_tar_member_and_remote_parquet(self):
        body, name = tar_fixture(long_name=True)
        http, source = self.remote(body)
        with mock.patch("lb_etl.io.time.sleep"):
            member = dump.next_member(http, source, 0)
            self.assertEqual(member["name"], name)
            with dump.RangeFile(http, source, member["data_offset"], member["size"]) as remote:
                file = pq.ParquetFile(remote)
                self.assertEqual(file.metadata.num_rows, 4)
                self.assertEqual(file.metadata.num_row_groups, 2)

    def test_batch_crash_rolls_back_events_and_cursor(self):
        self.eligible()
        member = {"name": "fixture/0.parquet", "header_offset": 0}
        cursor = {"tar_offset": 0, "group": 0, "batch": 1}
        with self.state.db:
            self.state.db.execute("CREATE TRIGGER synthetic_failure BEFORE INSERT ON batches BEGIN SELECT RAISE(ABORT,'synthetic failure before checkpoint commit'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            scan.commit_batch(self.state, member, 0, 0, [event()], {2: "fixture-user"}, cursor)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 0)
        self.assertIsNone(self.state.get("scan_cursor"))
        with self.state.db:
            self.state.db.execute("DROP TRIGGER synthetic_failure")
        scan.commit_batch(self.state, member, 0, 0, [event(), event(1_500_000_001)], {2: "fixture-user"}, cursor)
        scan.commit_batch(self.state, member, 0, 0, [event(), event(1_500_000_001)], {2: "fixture-user"}, cursor)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 2)
        self.assertEqual(self.state.get("listens_stored_count"), 2)

    def test_reopen_and_resume_full_tar_without_duplicates(self):
        self.eligible()
        body, _ = tar_fixture()
        http, source = self.remote(body)
        with mock.patch("lb_etl.io.time.sleep"):
            self.assertFalse(scan.scan(self.state, http, source, max_batches=1))
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 2)
        self.state.close()
        self.state = State(self.root, self.budget)
        with mock.patch("lb_etl.io.time.sleep"):
            self.assertTrue(scan.scan(self.state, http, source))
            self.assertTrue(scan.scan(self.state, http, source))
        self.assertTrue(self.state.get("scan_done"))
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 3)
        self.assertEqual(self.state.get("listens_stored_count"), 3)

    def test_feedback_seed_cursor_is_idempotent(self):
        lines = b'\n'.join(json.dumps(r).encode() for r in [{"user_name": "fixture-a", "feedback": 1}, {"user_name": "fixture-a", "feedback": 1}, {"user_name": "fixture-b", "feedback": 1}]) + b'\n'
        body = BytesIO()
        with tarfile.open(fileobj=body, mode="w") as archive:
            # Unknown-size streaming frames with a window above 128 KiB expose
            # a decoder-limit bug that tiny, known-size fixtures did not detect.
            padding = tarfile.TarInfo("fixture/COPYING")
            padding.size = 2 * MIB
            archive.addfile(padding, BytesIO(b"x" * padding.size))
            member = tarfile.TarInfo("fixture/lbdump/feedback/listens/2026/data.json")
            member.size = len(lines)
            archive.addfile(member, BytesIO(lines))
        path = self.root / "feedback-source.tar.zst"
        compressed = zstandard.ZstdCompressor(write_content_size=False).compress(body.getvalue())
        self.assertGreater(zstandard.get_frame_parameters(compressed).window_size, 128 * 1024)
        path.write_bytes(compressed)
        with mock.patch.object(profiles, "download_feedback", return_value=(path, "fixture-checksum")):
            self.assertFalse(profiles.seed_users(self.state, None, {}, max_lines=2))
            self.assertEqual(self.state.get("feedback_seed_cursor"), 2)
            self.assertTrue(profiles.seed_users(self.state, None, {}))
        values = {r["name"]: r["seed_count"] for r in self.state.db.execute("SELECT * FROM users")}
        self.assertEqual(values, {"fixture-a": 2, "fixture-b": 1})
        self.assertFalse(path.exists())


class MetadataTests(Isolated):
    def test_feedback_owner_conflict_stops_without_completing_user(self):
        with self.state.db:
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-pending',2)")
        html = f'<table class="profileinfo"><tr><th>Age:</th><td>22</td></tr><tr><th>Gender:</th><td>Male</td></tr><tr><th>Location:</th><td><a href="/area/{ARTIST}">Fixture Country</a></td></tr></table>'
        http = mock.Mock()
        source = {"url": "fixture", "fetched_at_utc": "2026-01-01T00:00:00+00:00"}
        http.cached.side_effect = [(x, source) for x in (
            html, {"payload": {"count": 1000}}, {"id": ARTIST, "iso-3166-1-codes": ["VN"]},
            {"user": {"name": "fixture-pending", "id": 2}},
            {"total_count": 1, "feedback": [{"user_id": "someone-else", "score": 1, "recording_mbid": SONG1, "recording_msid": MSID, "created": 100}]})]
        with self.assertRaisesRegex(ValueError, "Feedback owner"):
            profiles.prepare_profiles(self.state, http)
        self.assertEqual(self.state.db.execute("SELECT status FROM users").fetchone()[0], "pending")
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM feedback").fetchone()[0], 0)

    def test_profile_transport_failure_leaves_user_pending(self):
        with self.state.db:
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-pending',2)")
        http = mock.Mock()
        http.cached.side_effect = requests.Timeout("synthetic timeout")
        with self.assertRaises(requests.Timeout):
            profiles.prepare_profiles(self.state, http)
        self.assertEqual(self.state.db.execute("SELECT status FROM users").fetchone()[0], "pending")
        self.assertIsNone(self.state.get("profiles_done"))

    def test_redirect_updates_foreign_keys_without_inventing_source_id(self):
        self.eligible()
        old = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
        raw = event(mid=old)
        raw["recording_name"] = "Song A"
        scan.commit_batch(self.state, {"header_offset": 0, "name": "fixture/0.parquet"}, 0, 0, [raw], {2: "fixture-user"}, {"tar_offset": 1024, "group": 0, "batch": 0})
        with self.state.db:
            self.state.db.execute("INSERT INTO feedback VALUES (?,?,?,?,?,?,?)", ("fixture-user", old, old, MSID, 1, 100, json.dumps({"source": {"fixture": True}})))
        data = {"recording_mbid": SONG1, "title": "Song A", "artist_mbids": []}
        http = mock.Mock()
        with mock.patch.object(metadata, "recording", return_value=data):
            metadata.enrich(self.state, http)
        listen = self.state.db.execute("SELECT recording_mbid,data FROM listens").fetchone()
        self.assertEqual(listen["recording_mbid"], SONG1)
        self.assertEqual(json.loads(listen["data"])["source_recording_mbid"], old)
        self.assertEqual(self.state.db.execute("SELECT recording_mbid FROM feedback").fetchone()[0], SONG1)
        self.assertEqual(self.state.db.execute("SELECT status FROM recordings WHERE mbid=?", (old,)).fetchone()[0], "redirect")

    def test_artist_type_and_date_precision(self):
        http = mock.Mock()
        http.cached.return_value = ({"id": ARTIST, "name": "Fixture Group", "type": "Group", "country": "VN", "life-span": {"begin": "2001"}}, {"url": "https://offline-test.invalid/artist"})
        group = metadata.artist(http, ARTIST, wikidata=False)
        self.assertEqual(group["field_status"]["gender"], "not_applicable")
        self.assertEqual(group["formed_date"], "2001")
        self.assertEqual(group["formed_date_precision"], "year")
        self.assertIsNone(group["birth_date"])

    def test_wikidata_identifier_conflict_never_fills_birth(self):
        http = mock.Mock()
        raw = {"id": ARTIST, "name": "Fixture Person", "type": "Person", "country": "VN", "relations": [{"type": "wikidata", "url": {"resource": "https://www.wikidata.org/wiki/Q123"}}]}
        wrong = {"claims": {"P434": [{"rank": "normal", "mainsnak": {"snaktype": "value", "datavalue": {"value": SONG1}}}]}}
        http.cached.side_effect = [(raw, {"url": "fixture-mb"}), ({"entities": {"Q123": wrong}}, {"url": "fixture-wd"})]
        result = metadata.artist(http, ARTIST)
        self.assertIsNone(result["birth_date"])
        self.assertEqual(result["wikidata_join_status"], "identifier_conflict_no_supplement_applied")

    def test_profile_layout_change_is_an_error(self):
        with self.assertRaises(ValueError):
            profiles.parse_profile("<html><title>Temporarily unavailable</title></html>", "https://offline-test.invalid/user")


class ExportTests(Isolated):
    def fixture_dataset(self):
        self.eligible()
        with self.state.db:
            self.state.db.execute("INSERT INTO artists VALUES (?,?,?)", (ARTIST, "done", json.dumps({"artist_mbid": ARTIST, "name": "Fixture Artist", "type": "Person", "country": "VN", "core_complete": True})))
            for mid, name in ((SONG1, "Song A"), (SONG2, "Song B")):
                record = {"recording_mbid": mid, "title": name, "artist_credit": "Fixture Artist", "artist_mbids": [ARTIST], "genres": ["pop"], "tags": ["pop"], "duration_ms": 200000, "release_mbid": RELEASE, "release_name": "Fixture Album", "release_date": "2020-01-01", "metadata_complete": True, "release_relation_verified": True}
                self.state.db.execute("INSERT INTO recordings VALUES (?,?,?)", (mid, "done", json.dumps(record)))
                self.state.db.execute("INSERT INTO feedback VALUES (?,?,?,?,?,?,?)", ("fixture-user", mid, mid, MSID, 1, 1_500_000_000, json.dumps({"source": {"fixture": True}})))
            self.state.set("scan_done", True)
            self.state.set("profiles_done", True)
            self.state.set("metadata_done", True)
            self.state.set("plan", {"fixture": True})
        rows = [event(1_500_000_000 + i * 86400, SONG1 if i % 2 == 0 else SONG2) for i in range(501)]
        scan.commit_batch(self.state, {"header_offset": 0, "name": "fixture/0.parquet"}, 0, 0, rows, {2: "fixture-user"}, {"tar_offset": 1024, "group": 0, "batch": 0})

    def test_export_accepts_equivalent_state_path_spellings(self):
        alias = self.root / "path-alias"
        alias.mkdir()
        self.state.close()
        self.state = State(alias / "..", self.budget)
        self.assertEqual(self.state.root, self.root.resolve())
        self.fixture_dataset()
        result = export.publish(self.state)
        self.assertEqual(result["users_qualified"], 1)
        self.assertEqual(result["files"]["listens.jsonl"]["rows"], 501)

    def test_qualified_export_hash_check_and_repeat(self):
        self.fixture_dataset()
        result = export.publish(self.state)
        self.assertEqual(result["users_qualified"], 1)
        self.assertEqual(result["files"]["listens.jsonl"]["rows"], 501)
        self.assertEqual(result["files"]["feedback.jsonl"]["rows"], 2)
        self.assertEqual(export.publish(self.state), result)
        self.assertEqual(self.state.view["status"], "complete")
        path = self.root / self.state.get("published_manifest")
        with (path.parent / "listens.jsonl").open("ab") as stream:
            stream.write(b'{}\n')
        with self.assertRaises(ValueError):
            export.check_manifest(path)

    def test_failed_publication_preserves_previous_generation(self):
        self.fixture_dataset()
        export.publish(self.state)
        old_pointer = (self.root / "LATEST.json").read_bytes()
        old_manifest = self.root / self.state.get("published_manifest")
        actual = export.atomic_json

        def broken(path, *args, **kwargs):
            if path.name == "LATEST.json":
                raise OSError("synthetic failure before publishing pointer")
            return actual(path, *args, **kwargs)

        with mock.patch.object(export, "atomic_json", side_effect=broken), self.assertRaises(OSError):
            export.publish(self.state, force=True)
        self.assertEqual((self.root / "LATEST.json").read_bytes(), old_pointer)
        self.assertEqual(export.check_manifest(old_manifest)["users_qualified"], 1)

    def test_incomplete_scan_cannot_be_published_as_final(self):
        with self.assertRaises(ValueError):
            export.publish(self.state)

    def test_incomplete_metadata_is_preserved_but_not_qualified(self):
        self.fixture_dataset()
        with self.state.db:
            self.state.db.execute("UPDATE recordings SET data=json_set(data,'$.metadata_complete',json('false'),'$.genres',json('[]')) WHERE mbid=?", (SONG2,))
        result = export.publish(self.state)
        self.assertEqual(result["users_qualified"], 0)
        self.assertEqual(result["files"]["listens.jsonl"]["rows"], 0)
        self.assertEqual(result["files"]["listens-all-mapped.jsonl"]["rows"], 501)
        self.assertGreater(result["listen_quality_counts"]["metadata_incomplete"], 0)
