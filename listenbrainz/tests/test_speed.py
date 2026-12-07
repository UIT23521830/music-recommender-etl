"""Fewer API calls while preserving feedback fields, evidence and page commits."""

import json
import uuid
from unittest import mock

import pipeline
from lb_etl import profiles
from lb_etl.io import Http, UnexpectedResponse
from test_pipeline import ARTIST, MSID, Isolated


class CollectionSpeedTests(Isolated):
    def test_missing_demographics_does_not_request_count_or_feedback(self):
        with self.state.transaction():
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-pending',2)")
        http = mock.Mock()
        http.cached.return_value = ('<table class="profileinfo"></table>', {"url": "fixture", "fetched_at_utc": "2026-01-01T00:00:00+00:00"})
        self.assertFalse(profiles.prepare_profiles(self.state, http, max_users=1))
        self.assertEqual(http.cached.call_count, 1)
        self.assertIn("musicbrainz.org/user/fixture-pending", http.cached.call_args.args[0])
        self.assertEqual(self.state.db.execute("SELECT status FROM users").fetchone()[0], "ineligible")

    def test_feedback_resume_skips_committed_thousand_item_page(self):
        name = "fixture-pending"
        first = [{"user_id": name, "recording_mbid": str(uuid.UUID(int=i + 1)),
                  "recording_msid": MSID, "score": 1, "created": 100 + i} for i in range(1000)]
        last = [{**first[0], "recording_mbid": str(uuid.UUID(int=i + 1)), "created": 100 + i} for i in range(1000, 1002)]
        source = {"url": "fixture-page", "fetched_at_utc": "2026-01-01T00:00:00+00:00"}
        previous_evidence = json.dumps({**first[0], "track_metadata": {"title": "previous richer evidence"}, "source": {"url": "previous"}})
        with self.state.transaction():
            self.state.db.execute("INSERT INTO feedback VALUES (?,?,?,?,?,?,?)", (name, "mbid:" + first[0]["recording_mbid"], first[0]["recording_mbid"], MSID, 1, 100, previous_evidence))
        http = mock.Mock()
        http.cached.side_effect = [({"feedback": first, "total_count": 1002}, source), UnexpectedResponse("fixture non-JSON")]
        with self.assertRaises(UnexpectedResponse):
            profiles.collect_feedback(self.state, http, name, 2, {"sources": []})
        self.assertEqual(self.state.get("feedback_cursor:" + name)["offset"], 1000)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM feedback").fetchone()[0], 1000)
        self.assertEqual(self.state.db.execute("SELECT data FROM feedback WHERE ident=?", ("mbid:" + first[0]["recording_mbid"],)).fetchone()[0], previous_evidence)
        http.cached.reset_mock(side_effect=True)
        http.cached.return_value = ({"feedback": last, "total_count": 1002}, source)
        data = {"sources": []}
        self.assertEqual(profiles.collect_feedback(self.state, http, name, 2, data), 1002)
        self.assertEqual(http.cached.call_count, 1)
        params = http.cached.call_args.args[1]
        self.assertEqual(params, {"score": 1, "count": 1000, "offset": 1000, "metadata": "false"})
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM feedback").fetchone()[0], 1002)
        self.assertEqual(data["distinct_loved_recordings_with_mbid"], 1002)
        self.assertEqual(len(data["sources"]), 2)

    def test_feedback_owner_error_rolls_back_rows_and_page_cursor(self):
        http = mock.Mock()
        row = {"user_id": "fixture-pending", "recording_mbid": ARTIST, "recording_msid": MSID, "score": 1, "created": 100}
        http.cached.return_value = ({"feedback": [row, {**row, "user_id": "wrong-owner"}], "total_count": 2}, {"url": "fixture"})
        with self.assertRaisesRegex(ValueError, "Feedback owner"):
            profiles.collect_feedback(self.state, http, "fixture-pending", 2, {"sources": []})
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM feedback").fetchone()[0], 0)
        self.assertIsNone(self.state.get("feedback_cursor:fixture-pending"))

    def test_non_json_success_response_is_retryable_and_not_cached(self):
        http = Http(self.root, self.budget)
        self.addCleanup(http.session.close)
        url = "https://offline-test.invalid/feedback"
        source = {"url": url, "status": 200, "fetched_at_utc": "2026-01-01T00:00:00+00:00"}
        with mock.patch('lb_etl.io.pause') as wait, mock.patch.object(http, "bytes", side_effect=[(b'<html>Temporary response</html>', source), (b'{"ok":true}', source)]) as fetch:
            self.assertEqual(http.cached(url)[0], {"ok": True})
            self.assertEqual(http.cached(url)[0], {"ok": True})
            self.assertEqual(fetch.call_count, 2)
            self.assertEqual(wait.call_args.args[0],5)
            self.assertEqual(http.representation_retries,1)
            cached=json.loads(next((self.root/'http-cache').glob('*.json')).read_text(encoding='utf-8'))
            self.assertEqual(cached['data'],{'ok':True})
