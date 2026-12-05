"""Recover from a cached HTTP-200 verification page without skipping accounts."""

import json
from unittest import mock

import pipeline
from lb_etl import profiles
from lb_etl.io import Http, atomic_json, sha
from test_pipeline import Isolated


CHALLENGE = """<!doctype html><html><head>
<title>Verifying your browser</title></head><body>
<p>Verifying your browser, please wait…</p>
<noscript>JavaScript is required to access this page.</noscript>
</body></html>"""


class ProfileVerificationTests(Isolated):
    def http(self):
        value = Http(self.root, self.budget, self.state.progress)
        self.addCleanup(value.session.close)
        return value

    def cached(self, url, data, method="GET"):
        source = {"url": url, "method": method, "status": 200,
                  "fetched_at_utc": "2026-12-05T08:00:48+00:00"}
        path = self.root / "http-cache" / (sha((method + " " + url).encode()) + ".json")
        atomic_json(path, {"url": url, "source": source, "data": data}, self.budget)
        return path

    def test_challenge_is_retryable_and_not_missing_demographics(self):
        with self.assertRaises(profiles.ProfileAccessTemporarilyUnavailable) as caught:
            profiles.parse_profile(CHALLENGE, "https://musicbrainz.org/user/fixture-pending")
        self.assertEqual(pipeline.failure(caught.exception), 2)
        self.assertIn("account remains pending", str(caught.exception))

    def test_cached_challenge_resume_preserves_completed_users(self):
        self.eligible()
        with self.state.transaction():
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-pending',2)")
        previous = tuple(self.state.db.execute("SELECT * FROM users WHERE name='fixture-user'").fetchone())
        url = "https://musicbrainz.org/user/fixture-pending"
        count_cache = self.cached("https://api.listenbrainz.org/1/user/fixture-pending/listen-count", {"payload": {"count": 1000}})
        challenge_cache = self.cached(url, CHALLENGE)
        other_cache = self.cached("https://musicbrainz.org/user/another-fixture", "unrelated response")
        http = self.http()
        with mock.patch.object(http, "bytes", side_effect=AssertionError("Cached attempt must not use the network")):
            with self.assertRaises(profiles.ProfileAccessTemporarilyUnavailable) as caught:
                profiles.prepare_profiles(self.state, http)
        self.assertEqual(pipeline.failure(caught.exception, self.state), 2)
        self.assertFalse(challenge_cache.exists())
        self.assertTrue(count_cache.exists())
        self.assertTrue(other_cache.exists())
        self.assertEqual(self.state.db.execute("SELECT status FROM users WHERE name='fixture-pending'").fetchone()[0], "pending")
        self.assertEqual(tuple(self.state.db.execute("SELECT * FROM users WHERE name='fixture-user'").fetchone()), previous)
        self.assertIsNone(self.state.get("profiles_done"))

        # After normal access returns, the same pending user is requested again.
        # A genuine profile without public demographics is then ineligible.
        body = b'<html><title>Fixture - MusicBrainz</title><table class="profileinfo"><tr><th>Member since:</th><td>2020</td></tr></table></html>'
        source = {"url": url, "method": "GET", "status": 200,
                  "fetched_at_utc": "2026-12-05T09:00:00+00:00"}
        with mock.patch.object(http, "bytes", return_value=(body, source)) as fetch:
            self.assertTrue(profiles.prepare_profiles(self.state, http))
        self.assertEqual(fetch.call_count, 1)
        fetch.assert_called_with(url, None, method="GET", max_bytes=1_000_000)
        user = self.state.db.execute("SELECT status,data FROM users WHERE name='fixture-pending'").fetchone()
        self.assertEqual(user[0], "ineligible")
        self.assertEqual(json.loads(user[1])["reason"], "public_demographic_field_missing")
        self.assertEqual(tuple(self.state.db.execute("SELECT * FROM users WHERE name='fixture-user'").fetchone()), previous)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM users").fetchone()[0], 2)
        self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM feedback").fetchone()[0], 0)
        self.assertTrue(profiles.prepare_profiles(self.state, http))
        self.assertEqual(fetch.call_count, 1)

    def test_new_challenge_is_discarded_and_user_still_pending(self):
        with self.state.transaction():
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-pending',2)")
        url = "https://musicbrainz.org/user/fixture-pending"
        self.cached("https://api.listenbrainz.org/1/user/fixture-pending/listen-count", {"payload": {"count": 1000}})
        http = self.http()
        source = {"url": url, "method": "GET", "status": 200, "fetched_at_utc": "2026-12-05T09:00:00+00:00"}
        with mock.patch.object(http, "bytes", return_value=(CHALLENGE.encode(), source)):
            with self.assertRaises(profiles.ProfileAccessTemporarilyUnavailable):
                profiles.prepare_profiles(self.state, http)
        self.assertFalse((self.root / "http-cache" / (sha(("GET " + url).encode()) + ".json")).exists())
        self.assertEqual(self.state.db.execute("SELECT status FROM users").fetchone()[0], "pending")

    def test_unknown_layout_still_requires_review(self):
        with self.assertRaises(ValueError):
            profiles.parse_profile("<html><title>Unexpected layout</title></html>", "https://musicbrainz.org/user/fixture")

    def test_invalidation_is_scoped_to_method_and_query(self):
        url = "https://musicbrainz.org/user/fixture"
        target = self.cached(url, CHALLENGE)
        post = self.cached(url, "different method", method="POST")
        query = self.cached(url + "?a=1", "different query")
        http = self.http()
        http.invalidate_cached(url)
        http.invalidate_cached(url)  # Already absent is safe.
        self.assertFalse(target.exists())
        self.assertTrue(post.exists())
        self.assertTrue(query.exists())
