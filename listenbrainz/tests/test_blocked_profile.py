"""A source-hidden spam account is unavailable, not a site-wide schema failure."""
from unittest import mock

from lb_etl import profiles
from test_pipeline import Isolated


def blocked(name):
    return f'<html><title>Editor - MusicBrainz</title><div id="page"><h1>{name}</h1><h2>Blocked spam account</h2><p>This user was blocked and their profile is hidden because they were deemed to be spamming.</p></div></html>'


class BlockedProfileTests(Isolated):
    def test_hidden_account_is_recorded_and_next_user_still_processed(self):
        with self.state.db:
            self.state.db.executemany("INSERT INTO users(name,seed_count) VALUES (?,2)", [("a-blocked",), ("b-normal",)])
        http = mock.Mock()
        def cached(url, **kwargs):
            body = blocked("a-blocked") if url.endswith("a-blocked") else '<table class="profileinfo"></table>'
            return body, {"url": url, "fetched_at_utc": "2026-12-07T00:00:00+00:00"}
        http.cached.side_effect = cached
        self.assertTrue(profiles.prepare_profiles(self.state, http))
        self.assertEqual(dict(self.state.db.execute("SELECT name,status FROM users")), {"a-blocked": "unavailable", "b-normal": "ineligible"})
        import json
        data = json.loads(self.state.db.execute("SELECT data FROM users WHERE name='a-blocked'").fetchone()[0])
        self.assertEqual(data["reason"], "musicbrainz_blocked_spam_account")
        self.assertTrue(data["sources"])
        self.assertNotIn("age", data)

    def test_wrong_account_identity_still_raises_layout_error(self):
        with self.assertRaises(ValueError):
            profiles.parse_profile(blocked("someone-else"), "https://musicbrainz.org/user/expected")

    def test_unknown_missing_table_still_raises_with_url_and_title(self):
        with self.assertRaisesRegex(ValueError, "title='unexpected'"):
            profiles.parse_profile('<title>Unexpected</title><div id="page"><h1>fixture</h1></div>', "https://musicbrainz.org/user/fixture")

    def test_known_verification_is_never_treated_as_unavailable_account(self):
        with self.assertRaises(profiles.ProfileAccessTemporarilyUnavailable):
            profiles.parse_profile('<title>Verifying your browser</title>' + blocked("fixture"), "https://musicbrainz.org/user/fixture")
