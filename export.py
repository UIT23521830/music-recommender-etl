"""Verify candidate recordings and export the dataset from committed ranges."""

from collections import Counter
from contextlib import closing
from datetime import UTC, datetime
import argparse
import hashlib
import json
from pathlib import Path
import re
import time

import orjson
import requests

from catalog import (
    DATA, OUTPUTS, PILOT, USER_AGENT, candidate_artist_ids, effective_catalog,
    read_json, read_optional_json, recording_metadata, require_space, write_json,
)
from scan import IDENTITY_NAMESPACE, configure_inputs, connect, run_lock


MB_API = "https://musicbrainz.org/ws/2/recording"
VIETNAMESE_MARK = re.compile(r"[ăđơưảạấầẩẫậắằẳẵặẻẽẹếềểễệỉĩịỏọốồổỗộớờởỡợủụứừửữựỳỷỹỵ]", re.I)
SPOKEN = re.compile(r"\b(?:spoken word|interview|talk|pháp thoại|giảng pháp|thuyết pháp|phỏng vấn|audiobook)\b", re.I)
EXCLUDED = {"74306efc-33f9-4dd6-b0dd-527d1b7885a1", "01a39cfb-a945-46eb-9fcf-bc9dfa100b87"}
REVIEWED_EXCLUSIONS = {
    "930606f4-5bf9-4a32-8299-034300e8cdc3": {
        "title": "Mother and Son",
        "artist": "Trans-Siberian Orchestra",
        "reason": "The album credits Vietnamese dialogue. The language tag alone does not establish a Vietnamese song.",
        "source_url": "https://www.trans-siberian.com/products/night-castle",
    },
}
CATALOG_FILE = "catalog-nhac-viet.json"
USERS_FILE = "nguoi-nghe-nhac-viet.json"
SUMMARY_FILE = "tong-hop.json"


def classify(row, artists):
    linked = {}
    for relation in row.get("relations") or []:
        work = relation.get("work")
        if relation["type"] == "performance" and work and "vie" in (work.get("languages") or []):
            linked[work["id"]] = work["title"]
    if linked:
        return "musicbrainz_work_lyrics_language_vie", linked
    title = row.get("title") or ""
    credit_ids = recording_metadata(row).get("artist_mbids", [])
    if VIETNAMESE_MARK.search(title) and set(credit_ids) & artists and not SPOKEN.search(title):
        return "vietnamese_title_and_artist_credit", {}
    return None, {}


def store_review(db, requested, row, artists):
    method, works = classify(row, artists)
    details = {
        "recording_mbid": requested,
        "recording_title": row["title"],
        "match_method": method,
        "works": works,
        "source_url": f"https://musicbrainz.org/recording/{row['id']}",
        **recording_metadata(row),
    }
    if row["id"] != requested:
        details["redirects_to_recording_mbid"] = row["id"]
    db.execute(
        "INSERT OR REPLACE INTO recording_review VALUES (?, ?, ?, ?)",
        (requested, "qualified" if method else "metadata_only", json.dumps(details, ensure_ascii=False), details["source_url"]),
    )


def verify(db, tracks, artists, max_batches):
    require_space()
    checked = {key for (key,) in db.execute("SELECT recording FROM recording_review")}
    unresolved = [
        key for (key,) in db.execute("""
            SELECT recording FROM events WHERE recording NOT IN (SELECT recording FROM recording_review)
            GROUP BY recording ORDER BY COUNT(DISTINCT user) DESC, recording
        """)
        if key not in EXCLUDED and key not in REVIEWED_EXCLUSIONS and (key not in tracks or not tracks[key].get("artist_credit"))
    ]
    old_users = Counter()
    for _, events in read_optional_json(PILOT / "mlhd_vn_checkpoint.json").get("candidates", {}).values():
        old_users.update({event["recording_mbid"] for event in events})
    prior = [
        key for key, _ in old_users.most_common()
        if key not in checked and key not in EXCLUDED and key not in REVIEWED_EXCLUSIONS
        and (key not in tracks or not tracks[key].get("artist_credit"))
    ]
    catalog_missing = [
        key for key in tracks
        if not tracks[key].get("artist_credit") and key not in checked and key not in REVIEWED_EXCLUSIONS
    ]
    queued = list(dict.fromkeys(unresolved + prior + catalog_missing))
    print(f"MusicBrainz verification queue: {len(unresolved):,} heard IDs, {len(queued):,} total IDs.", flush=True)
    failures = 0
    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        for start in range(0, min(len(queued), max_batches * 24), 24):
            require_space()
            batch = queued[start:start + 24]
            query = " OR ".join(f"rid:{key}" for key in batch)
            try:
                response = session.get(MB_API + "/", params={"query": query, "fmt": "json", "limit": 100}, timeout=(10, 25))
                response.raise_for_status()
                found = {row["id"]: row for row in response.json()["recordings"] if row["id"] in batch}
                with db:
                    for key, row in found.items():
                        store_review(db, key, row, artists)
                    for key in set(batch) - found.keys():
                        db.execute("INSERT OR IGNORE INTO recording_review VALUES (?, 'lookup_pending', NULL, ?)", (key, response.url))
                failures = 0
            except (requests.RequestException, ValueError, KeyError) as error:
                failures += 1
                print(f"MusicBrainz batch deferred: {type(error).__name__}: {str(error)[:160]}", flush=True)
                if failures >= 3:
                    break
            finally:
                time.sleep(1.1)
        redirect_ids = db.execute("""
            SELECT r.recording FROM recording_review AS r
            JOIN events AS e ON e.recording=r.recording
            WHERE r.status='lookup_pending' GROUP BY r.recording
            ORDER BY COUNT(DISTINCT e.user) DESC, r.recording LIMIT ?
        """, (min(150, max_batches * 3),)).fetchall()
        for (key,) in redirect_ids:
            try:
                response = session.get(
                    f"{MB_API}/{key}", params={"inc": "work-rels+artist-credits+isrcs", "fmt": "json"}, timeout=(10, 25)
                )
                with db:
                    if response.status_code == 404:
                        db.execute("UPDATE recording_review SET status='not_found', source=? WHERE recording=?", (response.url, key))
                    else:
                        response.raise_for_status()
                        store_review(db, key, response.json(), artists)
            except (requests.RequestException, ValueError, KeyError) as error:
                print(f"MusicBrainz redirect check deferred: {type(error).__name__}", flush=True)
                if isinstance(error, requests.exceptions.HTTPError) and error.response.status_code in (429, 503):
                    break
            finally:
                time.sleep(1.1)


def export(db, catalogue, profiles, destination=OUTPUTS):
    require_space()
    destination.mkdir(parents=True, exist_ok=True)
    tracks = catalogue["tracks"].copy()
    artists_for_search = candidate_artist_ids(catalogue)
    for key, status, payload in db.execute("SELECT recording, status, metadata FROM recording_review"):
        if payload is None:
            continue
        row = json.loads(payload)
        if key in tracks:
            tracks[key] = {**{field: value for field, value in row.items() if value}, **tracks[key]}
        elif status == "qualified" and (row["works"] or set(row.get("artist_mbids", [])) & artists_for_search):
            tracks[key] = row
    for key in EXCLUDED | REVIEWED_EXCLUSIONS.keys():
        tracks.pop(key, None)

    state = read_optional_json(PILOT / "mlhd_vn_checkpoint.json")
    limits = dict(state.get("tasks", ()))
    archives = {
        (kind, prefix): {"file": url.rsplit("/", 1)[-1], "url": url, "size_bytes": size, "next_byte_offset": offset,
                         "finished": size is not None and offset == size, "last_error": error}
        for kind, prefix, url, size, offset, error in db.execute(
            "SELECT kind,prefix,url,size,next_offset,last_error FROM archives ORDER BY kind,prefix"
        )
    }
    compared = sum(
        archives.get(("complete", prefix), {}).get("next_byte_offset", 0) >= offset for prefix, offset in limits.items()
    )
    users = {}
    pilot_users = set()
    heard_tracks = set()
    unresolved_tracks = set()
    seen = set()
    counts = Counter()

    def rows():
        yield from db.execute(
            "SELECT user,timestamp,recording,artists,release,kind,prefix,range_start FROM events ORDER BY user,timestamp,recording"
        )
        if compared == len(limits):
            return
        for uuid, (_, events) in state["candidates"].items():
            if archives.get(("complete", uuid[0]), {}).get("next_byte_offset", 0) >= limits[uuid[0]]:
                continue
            user = hashlib.sha256(IDENTITY_NAMESPACE + uuid.encode("ascii")).hexdigest()
            if user not in profiles["rows"]:
                continue
            for event in events:
                yield (
                    user, event["listened_at_unix"], event["recording_mbid"],
                    ",".join(event["artist_mbids"]), event["release_mbid"],
                    "pilot_checkpoint", uuid[0], 0,
                )

    for user, timestamp, key, artists, release, kind, prefix, start in rows():
        identity = user, timestamp, key
        if identity in seen:
            continue
        seen.add(identity)
        if key in REVIEWED_EXCLUSIONS:
            counts["events_excluded_by_recording_review"] += 1
            continue
        if key not in tracks:
            counts["excluded_or_unverified_events"] += 1
            unresolved_tracks.add(key)
            continue
        track = tracks[key]
        release_date = track.get("first_release_date_musicbrainz")
        if release_date and re.match(r"^[0-9]{4}", release_date):
            if datetime.fromtimestamp(timestamp, UTC).year < int(release_date[:4]):
                counts["events_before_recorded_release_year"] += 1
                continue
        if user not in users:
            age, country, gender = profiles["rows"][user]
            users[user] = {
                "user_id": "mlhd_" + user[:24], "age": age, "country": country, "gender": gender, "listens": [],
            }
        users[user]["listens"].append({
            "recording_mbid": key, "listened_at_unix": timestamp,
            "artist_mbids": artists.split(",") if artists else [], "release_mbid": release or None,
        })
        heard_tracks.add(key)
        counts["listens"] += 1
        if kind == "complete" and start < limits.get(prefix, 0):
            pilot_users.add(user)
        elif kind == "pilot_checkpoint":
            counts["additional_listens_from_saved_pilot"] += 1

    for row in users.values():
        row["listens"].sort(key=lambda event: (event["listened_at_unix"], event["recording_mbid"]))
        row["matched_listen_count"] = len(row["listens"])
        row["distinct_recording_count"] = len({event["recording_mbid"] for event in row["listens"]})
    stats = db.execute("""
        SELECT COUNT(*), COALESCE(SUM(network_bytes),0), COALESCE(SUM(histories),0), COALESCE(SUM(profiles),0) FROM ranges
    """).fetchone()
    review_counts = dict(db.execute("SELECT status,COUNT(*) FROM recording_review GROUP BY status"))
    summary = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "catalogue_recordings": len(tracks),
        "works_with_vie_in_source": catalogue["summary"]["works_with_vie"],
        "artist_ids_for_candidate_search": len(artists_for_search),
        "listened_recordings": len(heard_tracks),
        "catalogue_evidence_counts": dict(Counter(row.get("match_method") or "previous_review" for row in tracks.values())),
        "complete_users": len(users),
        "country_vn_users": sum(row["country"] == "VN" for row in users.values()),
        "users_by_min_distinct_recordings": {
            str(n): sum(row["distinct_recording_count"] >= n for row in users.values()) for n in (1, 3, 5, 10, 21)
        },
        "ranges_committed": stats[0],
        "network_bytes_in_committed_ranges": stats[1],
        "archive_bytes_processed": sum(a["next_byte_offset"] for a in archives.values()),
        "archive_bytes_total": sum(a["size_bytes"] for a in archives.values()) if archives and all(a["size_bytes"] for a in archives.values()) else None,
        "history_files_processed": stats[2],
        "history_files_with_complete_profiles": stats[3],
        "complete_archives_finished": sum(a["finished"] for key, a in archives.items() if key[0] == "complete"),
        "partial_archives_finished": sum(a["finished"] for key, a in archives.items() if key[0] == "partial"),
        "pilot_archive_slices_completed": compared,
        "eligible_users_in_pilot_slices_scanned": len(pilot_users),
        "review_status_counts": review_counts,
        "heard_ids_outside_catalogue": len(unresolved_tracks),
        **dict(counts),
    }
    catalog_hash = write_json(destination / CATALOG_FILE, {
        "sources": catalogue["sources"], "recordings": [tracks[key] for key in sorted(tracks)],
    })
    users_hash = write_json(destination / USERS_FILE, {
        "sources": {
            "demographics": profiles["source"], "histories": "https://musicbrainz.org/doc/MLHD%2B",
            "recordings": CATALOG_FILE,
        },
        "summary": summary, "users": list(users.values()),
    })
    manifest = {
        "summary": summary,
        "archives": list(archives.values()),
        "catalog_sources": catalogue["sources"],
        "reviewed_exclusions": REVIEWED_EXCLUSIONS,
        "artifacts_sha256": {CATALOG_FILE: catalog_hash, USERS_FILE: users_hash},
    }
    checked = check_export(destination, manifest)
    write_json(destination / SUMMARY_FILE, manifest)
    print(json.dumps(summary, ensure_ascii=False), flush=True)
    return checked


def check_export(destination, manifest=None):
    if manifest is None:
        manifest = read_json(destination / SUMMARY_FILE)
    published = manifest.get("artifacts_sha256", {})
    if set(published) != {CATALOG_FILE, USERS_FILE}:
        raise ValueError("The export has no compatible manifest. Run the export step again.")
    datasets = {}
    for name, expected_hash in published.items():
        content = (destination / name).read_bytes()
        if hashlib.sha256(content).hexdigest() != expected_hash:
            raise ValueError(f"Checksum mismatch for {name}. Run the export step again.")
        datasets[name] = orjson.loads(content)

    tracks = datasets[CATALOG_FILE]["recordings"]
    listeners = datasets[USERS_FILE]["users"]
    track_ids = {track["recording_mbid"] for track in tracks}
    user_ids = {listener["user_id"] for listener in listeners}
    if len(track_ids) != len(tracks) or len(user_ids) != len(listeners):
        raise ValueError("Duplicate recording or listener ID in the export.")

    heard = set()
    listens = 0
    for listener in listeners:
        if any(not listener.get(field) for field in ("age", "gender", "country")):
            raise ValueError("Missing required demographics in the listener export.")
        events = {(event["listened_at_unix"], event["recording_mbid"]) for event in listener["listens"]}
        recordings = {recording for _, recording in events}
        if len(events) != len(listener["listens"]) or not recordings <= track_ids or not events:
            raise ValueError("Empty or duplicate listens, or a missing catalogue link.")
        if len(events) != listener["matched_listen_count"] or len(recordings) != listener["distinct_recording_count"]:
            raise ValueError("Inconsistent listen counts in the listener export.")
        listens += len(events)
        heard.update(recordings)

    summary = manifest["summary"]
    observed = {
        "catalogue_recordings": len(tracks), "complete_users": len(listeners),
        "country_vn_users": sum(listener["country"] == "VN" for listener in listeners),
        "listened_recordings": len(heard), "listens": listens,
    }
    if summary != datasets[USERS_FILE]["summary"] or any(summary[key] != value for key, value in observed.items()):
        raise ValueError("Summary counts do not match the published data.")
    return observed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-batches", type=int, default=0)
    parser.add_argument("--output-dir", type=Path, default=OUTPUTS)
    args = parser.parse_args()
    with run_lock(), closing(connect()) as db:
        catalogue = effective_catalog()
        profiles = read_json(DATA / "profiles-complete.json")
        configure_inputs(db, catalogue, profiles, ())
        if args.verify_batches:
            verify(db, catalogue["tracks"], candidate_artist_ids(catalogue), args.verify_batches)
        with db:
            db.execute("BEGIN")
            export(db, catalogue, profiles, args.output_dir)


if __name__ == "__main__":
    main()
