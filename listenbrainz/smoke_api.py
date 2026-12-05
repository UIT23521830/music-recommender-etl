"""Bounded live API check for an explicitly selected public account and recording."""

import argparse
import json
from pathlib import Path

from lb_etl.io import Budget, Http, MIB, atomic_json, utcnow, writer_lock
from lb_etl.metadata import artist, recording
from lb_etl.profiles import prepare_profiles, valid_id
from lb_etl.state import State


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user", required=True)
    parser.add_argument("--recording-mbid", required=True)
    parser.add_argument("--state", type=Path, default=Path(__file__).resolve().parent / "test-results" / "api-smoke")
    args = parser.parse_args()
    mid = valid_id(args.recording_mbid)
    if not mid:
        parser.error("Invalid recording MBID")
    with writer_lock(args.state):
        budget = Budget(args.state, 128 * MIB)
        state = State(args.state, budget)
        http = Http(args.state, budget, state.progress)
        try:
            with state.transaction(8 * MIB):
                # A probe seed, not an assertion about the number of dump rows.
                state.db.execute("INSERT OR IGNORE INTO users(name,seed_count) VALUES (?,2)", (args.user,))
            prepare_profiles(state, http)
            user = state.db.execute("SELECT * FROM users WHERE name=?", (args.user,)).fetchone()
            track = recording(http, state, mid, release_limit=3)
            artists = [artist(http, aid) for aid in track.get("artist_mbids", [])]
            passed = user["status"] == "eligible" and track.get("metadata_complete") and all(a["core_complete"] for a in artists)
            report = {"checked_at_utc": utcnow(), "passed": bool(passed),
                      "scope": "Real public API responses for one explicitly selected account and recording; no claim of a full dump scan",
                      "profile": json.loads(user["data"]), "numeric_id": user["numeric_id"],
                      "recording": track, "artists": artists, "network_bytes_this_command": http.network_bytes}
            atomic_json(args.state / "live-api-results.json", report, budget)
            print(json.dumps({"passed": bool(passed), "profile_status": user["status"], "numeric_id": user["numeric_id"],
                              "distinct_real_loves_with_mbid": report["profile"].get("distinct_loved_recordings_with_mbid"),
                              "recording_title": track.get("title"), "recording_complete": track.get("metadata_complete"),
                              "artist_count": len(artists), "network_bytes": http.network_bytes}, ensure_ascii=False, indent=2))
            return 0 if passed else 1
        finally:
            http.session.close()
            state.close()


if __name__ == "__main__":
    raise SystemExit(main())
