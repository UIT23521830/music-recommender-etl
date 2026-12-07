"""Real process-termination and local HTTP integration checks, using synthetic data."""

from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import threading
import time
from unittest import mock
from urllib.parse import urlsplit

import requests
import zstandard

import pipeline
from lb_etl import export, scan
from lb_etl.io import Budget, MIB, atomic_json, writer_lock
from lb_etl.state import State
from test_pipeline import ARTIST, SONG1, SONG2, MSID, RELEASE, Isolated, event, tar_fixture
import test_pipeline as fixtures


ROOT = Path(__file__).resolve().parents[1]


class RecoveryReviewTests(Isolated):
    def test_powershell_wrapper_retries_only_temporary_errors(self):
        if os.name != "nt":
            self.skipTest("PowerShell wrapper behavior is a Windows integration check")
        for label, codes, expected_calls, expected_exit in (
            ("temporary-then-ok", [2, 0], 2, 0),
            ("capacity", [4], 1, 4),
            ("retry-limit", [2, 2], 2, 2),
        ):
            with self.subTest(case=label):
                capture = self.root / (label + ".txt")
                script = self.root / (label + ".ps1")
                quote = lambda p: "'" + str(p).replace("'", "''") + "'"
                script.write_text(
                    "$global:fixtureCalls=0\n"
                    f"$global:fixtureCodes=@({','.join(map(str,codes))})\n"
                    "function global:python {\n"
                    f" [System.IO.File]::AppendAllText({quote(capture)}, (($args -join '|') + [Environment]::NewLine))\n"
                    " $global:LASTEXITCODE=$global:fixtureCodes[[Math]::Min($global:fixtureCalls,$global:fixtureCodes.Count-1)]\n"
                    " $global:fixtureCalls++\n}\n"
                    f"& {quote(ROOT/'run.ps1')} -StateDir {quote(self.root/'fixture state')} -ResumeOnNetwork -RetrySeconds 1 -MaxRestarts 1 -PipelineArgs @('--max-profiles','1')\n"
                    "exit $LASTEXITCODE\n", encoding="utf-8-sig")
                result = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script)], capture_output=True, timeout=20, creationflags=subprocess.CREATE_NO_WINDOW)
                self.assertEqual(result.returncode, expected_exit, result.stderr.decode(errors="replace"))
                calls = capture.read_text().splitlines()
                self.assertEqual(len(calls), expected_calls)
                self.assertTrue(all("--max-profiles|1" in c for c in calls), calls)

    def test_os_termination_rolls_back_transaction_and_releases_lock(self):
        with self.state.db:
            self.state.set("scan_cursor", {"tar_offset": 0, "group": 0, "batch": 0})
        self.state.close()
        self.state = None
        ready = self.root / "child-transaction-ready"
        child_code = '''
import sys,time,json
from pathlib import Path
from lb_etl.io import Budget,MIB,writer_lock
from lb_etl.state import State
root=Path(sys.argv[1])
with writer_lock(root):
 state=State(root,Budget(root,512*MIB,0))
 with state.transaction():
  state.db.execute("INSERT INTO listens VALUES ('uncommitted',2,100,NULL,'{}')")
  state.set('scan_cursor',{'tar_offset':99999,'group':9,'batch':9})
  (root/'child-transaction-ready').write_text('ready',encoding='utf-8')
  while True: time.sleep(1)
'''
        flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        child = subprocess.Popen([sys.executable, "-X", "utf8", "-B", "-c", child_code, str(self.root)], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, creationflags=flags)
        try:
            deadline = time.monotonic() + 15
            while not ready.exists() and child.poll() is None and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertTrue(ready.exists(), "Fault child did not reach the uncommitted transaction")
            child.kill()  # Exact process created by this test; no unrelated process is touched.
            child.wait(timeout=10)
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=10)
        with writer_lock(self.root):
            self.state = State(self.root, self.budget)
        self.assertEqual(self.state.db.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 0)
        self.assertEqual(self.state.get("scan_cursor")["tar_offset"], 0)
        cursor = {"tar_offset": 0, "group": 0, "batch": 1}
        for _ in range(2):
            scan.commit_batch(self.state, {"header_offset": 0, "name": "fixture/0.parquet"}, 0, 0, [event()], {2: "fixture-user"}, cursor)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM listens").fetchone()[0], 1)

    def test_large_order_queries_use_indexes_without_temp_files(self):
        queries = [
            ("SELECT data FROM listens WHERE user_id=? ORDER BY listened_at", (2,)),
            ("SELECT user_id,data FROM listens ORDER BY user_id,listened_at,event_key", ()),
            ("SELECT * FROM feedback WHERE name=? AND score=1 ORDER BY recording_mbid,created DESC", ("fixture-user",)),
            ("SELECT mbid FROM recordings WHERE status='pending' ORDER BY mbid LIMIT 1", ()),
        ]
        for query, parameters in queries:
            details = [r[3] for r in self.state.db.execute("EXPLAIN QUERY PLAN " + query, parameters)]
            self.assertFalse(any("TEMP B-TREE" in d for d in details), details)
        self.assertEqual(self.state.db.execute("PRAGMA temp_store").fetchone()[0], 2)

    def test_empty_manifest_cannot_pass_verification(self):
        target = self.root / "manifest.json"
        atomic_json(target, {"version": 2, "files": {}, "users_qualified": 0})
        with self.assertRaises(ValueError):
            export.check_manifest(target)


class PublicationReviewTests(Isolated):
    fixture_dataset = fixtures.ExportTests.fixture_dataset

    def test_resume_after_directory_rename_does_not_duplicate_export(self):
        self.fixture_dataset()
        actual = export.atomic_json

        def fail_pointer(path, *args, **kwargs):
            if path.name == "LATEST.json":
                raise OSError("synthetic interruption after generation rename")
            return actual(path, *args, **kwargs)

        with mock.patch.object(export, "atomic_json", side_effect=fail_pointer), self.assertRaises(OSError):
            export.publish(self.state)
        self.assertIsNotNone(self.state.get("export_attempt"))
        before = [p.name for p in (self.root / "exports").iterdir()]
        self.assertEqual(len(before), 1)
        result = export.publish(self.state)
        self.assertEqual(result["users_qualified"], 1)
        self.assertEqual(before, [p.name for p in (self.root / "exports").iterdir()])
        self.assertIsNone(self.state.get("export_attempt"))

    def test_resume_after_latest_pointer_before_db_commit(self):
        self.fixture_dataset()
        actual = self.state.set

        def fail_commit(key, value):
            if key == "published_manifest":
                raise OSError("synthetic interruption before publication DB commit")
            return actual(key, value)

        with mock.patch.object(self.state, "set", side_effect=fail_commit), self.assertRaises(OSError):
            export.publish(self.state)
        self.assertTrue((self.root / "LATEST.json").exists())
        self.state.close()
        self.state = State(self.root, self.budget)
        result = export.publish(self.state)
        self.assertEqual(result["files"]["listens.jsonl"]["rows"], 501)
        self.assertEqual(len(list((self.root / "exports").iterdir())), 1)


class LocalHttpIntegrationTests(Isolated):
    MODE = None
    INCLUDE_HATES = False
    SCOPE = 'user'
    SELECTION = 'listen-threshold'

    def test_complete_pipeline_over_http_resume_retry_and_no_repeat(self):
        self.state.close()
        self.state = None
        listens, _ = tar_fixture([event(1_500_000_000 + i * 86400, SONG1 if self.SCOPE == 'user-recording' or i % 2 == 0 else SONG2) for i in range(501)])
        json_lines = b'\n'.join(json.dumps({"user_name": "fixture-user", "feedback": 1}).encode() for _ in range(2)) + b'\n'
        output = BytesIO()
        with tarfile.open(fileobj=output, mode="w") as archive:
            member = tarfile.TarInfo("fixture/data.json")
            member.size = len(json_lines)
            archive.addfile(member, BytesIO(json_lines))
        feedback = zstandard.ZstdCompressor().compress(output.getvalue())
        counts = {}
        include_hates = self.INCLUDE_HATES

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                self.do_GET()

            def do_GET(self):
                path = urlsplit(self.path).path
                counts[path] = counts.get(path, 0) + 1
                status, headers = 200, {}
                if path in ("/listens.tar", "/feedback.tar.zst"):
                    body = listens if path == "/listens.tar" else feedback
                    headers.update({"ETag": '"integration-fixture"', "Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT"})
                    if self.headers.get("Range"):
                        begin, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
                        headers["Content-Range"] = f"bytes {begin}-{end}/{len(body)}"
                        body, status = body[begin:end + 1], 206
                elif path == "/feedback.tar.zst.sha256":
                    body = hashlib.sha256(feedback).hexdigest().encode()
                elif path.endswith("/listen-count"):
                    body = {"payload": {"count": 501}}
                elif path == "/musicbrainz.org/user/fixture-user":
                    body = f'<table class="profileinfo"><tr><th>Age:</th><td>21</td></tr><tr><th>Gender:</th><td>Male</td></tr><tr><th>Location:</th><td><a href="https://musicbrainz.org/area/{ARTIST}">Fixture</a></td></tr></table>'.encode()
                elif "/area/" in path:
                    body = {"id": ARTIST, "iso-3166-1-codes": ["VN"]}
                elif path.endswith("/stats/"):
                    body = {"user": {"name": "fixture-user", "id": 2}}
                elif path.endswith("/get-feedback"):
                    if 'score=-1' in self.path:
                        body = {'total_count':1,'feedback':[{'user_id':'fixture-user','recording_mbid':SONG2,'recording_msid':MSID,'score':-1,'created':1_600_000_000}]}
                    else:
                        body = {"total_count": 2, "feedback": [{"user_id": "fixture-user", "recording_mbid": mid, "recording_msid": MSID, "score": 1, "created": 1_500_000_000} for mid in (SONG1, SONG2)]}
                        if include_hates and 'score=' not in self.path:
                            body['feedback'].append({'user_id':'fixture-user','recording_mbid':SONG2,'recording_msid':MSID,'score':-1,'created':1_600_000_000})
                            body['total_count'] = 3
                elif "/recording/" in path:
                    mid = path.split("/")[-1]
                    if mid == SONG2 and counts[path] == 1:
                        body, status, headers = b"synthetic temporary failure", 503, {"Retry-After": "0"}
                    else:
                        body = {"id": mid, "title": "Song A" if mid == SONG1 else "Song B", "length": 200000, "artist-credit": [{"name": "Fixture Artist", "artist": {"id": ARTIST, "name": "Fixture Artist"}}], "genres": [{"name": "pop", "count": 1}], "tags": [{"name": "pop", "count": 1}], "releases": [{"id": RELEASE, "date": "2020-01-01"}]}
                elif "/release/" in path:
                    body = {"id": RELEASE, "title": "Fixture Album", "date": "2020-01-01", "media": [{"tracks": [{"recording": {"id": mid, "length": 200000}} for mid in (SONG1, SONG2)]}]}
                elif "/artist/" in path:
                    body = {"id": ARTIST, "name": "Fixture Artist", "type": "Person", "country": "VN", "gender": "Male", "life-span": {"begin": "1990-01-01"}, "aliases": [{"name": "Fixture Alias"}], "genres": [{"name": "pop", "count": 1}], "tags": [{"name": "pop", "count": 1}]}
                else:
                    body, status = b"unknown fixture route", 404
                if isinstance(body, dict):
                    body = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                for key, value in headers.items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        original_send = requests.adapters.HTTPAdapter.send

        def local_send(adapter, request, *args, **kwargs):
            parsed = urlsplit(request.url)
            if parsed.hostname != "127.0.0.1":
                request.url = base + "/" + parsed.netloc + parsed.path + (("?" + parsed.query) if parsed.query else "")
            # Direct local fixture connection even when host proxy environment exists.
            kwargs["proxies"] = {}
            return original_send(adapter, request, *args, **kwargs)

        args = ["run", "--state", str(self.root), "--listens-url", base + "/listens.tar", "--feedback-url", base + "/feedback.tar.zst"]
        if self.MODE:
            # Regression for the previous per-user policy remains explicit.
            args += ['--mode', self.MODE, '--listen-scope', self.SCOPE,'--selection-rule',self.SELECTION]
        if self.INCLUDE_HATES:
            args += ['--include-hates']
        try:
            with mock.patch.object(requests.adapters.HTTPAdapter, "send", new=local_send), mock.patch("lb_etl.io.pause"):
                self.assertEqual(pipeline.main(args + ["--max-batches", "1"]), 0)
                self.assertEqual(json.loads((self.root / "progress.json").read_text())["status"], "bounded_stop")
                self.assertEqual(pipeline.main(args), 0)
                pointer = json.loads((self.root / "LATEST.json").read_text())
                result = export.check_manifest(self.root / pointer["manifest"])
                self.assertEqual(result["users_qualified"], 1)
                self.assertEqual(result["files"]["listens.jsonl"]["rows"], 501)
                self.assertEqual(counts[f"/musicbrainz.org/ws/2/recording/{SONG2}"], 2)
                before = dict(counts)
                self.assertEqual(pipeline.main(args), 0)
                self.assertEqual(before, counts)
                self.assertEqual(len(list((self.root / "exports").iterdir())), 1)
                self.assertFalse((self.root / "feedback-source.tar.zst").exists())
                if self.INCLUDE_HATES:
                    self.assertEqual(result['version'],4)
                    self.assertEqual(result['files']['hates.jsonl']['rows'],1)
                    self.assertEqual(result['files']['feedback.jsonl']['rows'],3)
                    self.assertEqual(result['files']['listens-hated.jsonl']['rows'],0)
                if self.MODE == 'interactions':
                    self.assertFalse(any('/musicbrainz.org/user/' in p or '/area/' in p or '/release/' in p for p in counts))
                    self.assertEqual(result['collection_mode'], 'interactions')
                    if self.SELECTION == 'love-or-frequent':
                        self.assertEqual(result['version'],4 if self.INCLUDE_HATES else 3)
                        self.assertEqual(result['files']['preferences.jsonl']['rows'],2)
                        self.assertEqual(result['flag_documentation'],'README.md')
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


class InteractionHttpIntegrationTests(LocalHttpIntegrationTests):
    MODE = 'interactions'


class PairHttpIntegrationTests(LocalHttpIntegrationTests):
    MODE = 'interactions'
    SCOPE = 'user-recording'


class PreferenceHttpIntegrationTests(LocalHttpIntegrationTests):
    MODE = 'interactions'
    SCOPE = 'user-recording'
    SELECTION = 'love-or-frequent'


class LoveHateHttpIntegrationTests(PreferenceHttpIntegrationTests):
    INCLUDE_HATES = True


class DemographicLoveHateHttpIntegrationTests(LoveHateHttpIntegrationTests):
    MODE = 'demographic'
