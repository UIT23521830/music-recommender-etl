"""Extract Vietnamese works and recordings from a pinned MusicBrainz dump."""

from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
import hashlib
import json
import os
import shutil
import tarfile

import orjson
import requests


ROOT = Path(__file__).resolve().parent
STATE = Path(os.environ.get("MLHD_PIPELINE_HOME", ROOT)).resolve()
PILOT = ROOT.parent / "work" if STATE == ROOT else STATE / "legacy"
DATA = STATE / "data"
OUTPUTS = STATE / "outputs"
BASE = os.environ.get(
    "MLHD_MUSICBRAINZ_DUMP_URL",
    "https://data.metabrainz.org/pub/musicbrainz/data/json-dumps/20261114-001001/",
).rstrip("/") + "/"
USER_AGENT = "VietnameseMusicRecommenderResearch/1.0"
GIB = 1024**3
MIN_FREE = 8 * GIB
UNKNOWN_ARTIST = "125ec42a-7229-4250-afc5-e057484327fe"


def require_space():
    if shutil.disk_usage(DATA if DATA.exists() else STATE).free < MIN_FREE:
        raise OSError("Less than 8 GiB free. Scan stopped before starting the next operation.")


def read_json(path):
    return orjson.loads(path.read_bytes())


def read_optional_json(path):
    return read_json(path) if path.is_file() else {}


def write_json(path, value):
    require_space()
    if shutil.disk_usage(path.parent).free < MIN_FREE:
        raise OSError(f"Less than 8 GiB free on the output volume: {path.parent}")
    content = orjson.dumps(value, option=orjson.OPT_INDENT_2) + b"\n"
    temporary = path.with_suffix(".tmp")
    temporary.write_bytes(content)
    temporary.replace(path)
    return hashlib.sha256(content).hexdigest()


class HashingReader:
    def __init__(self, stream, limit):
        self.stream = stream
        self.limit = limit
        self.digest = hashlib.sha256()
        self.bytes_read = 0

    def read(self, size):
        block = self.stream.read(size)
        self.digest.update(block)
        self.bytes_read += len(block)
        if self.bytes_read > self.limit:
            raise ValueError("Source exceeded its declared byte limit")
        return block


def read_dump(name, consume, max_bytes):
    require_space()
    with requests.Session() as session:
        session.headers.update({"User-Agent": USER_AGENT, "Accept-Encoding": "identity"})
        checksums = session.get(BASE + "SHA256SUMS", timeout=(10, 40))
        checksums.raise_for_status()
        expected = next(
            digest for digest, filename in (line.split(maxsplit=1) for line in checksums.text.splitlines())
            if filename.lstrip("*") == name + ".tar.xz"
        )
        url = BASE + name + ".tar.xz"
        with session.get(url, stream=True, timeout=(15, 75)) as response:
            response.raise_for_status()
            size = int(response.headers["Content-Length"])
            if size <= 0 or size > max_bytes:
                raise ValueError(f"Unexpected compressed size for {name}: {size}")
            source = HashingReader(response.raw, size)
            found = False
            with tarfile.open(fileobj=source, mode="r|xz", bufsize=2**18) as archive:
                for member in archive:
                    if member.isfile() and member.name == "mbdump/" + name:
                        with archive.extractfile(member) as rows:
                            consume(rows)
                        found = True
            while source.read(2**20):
                pass
            if not found or source.bytes_read != size or source.digest.hexdigest() != expected:
                raise ValueError(f"Failed to validate {name} download")
    return {"url": url, "bytes_read": size, "sha256": expected, "consumed_at_utc": datetime.now(UTC).isoformat()}


def ensure_work_data():
    path = DATA / "musicbrainz-works-vie.json"
    if path.exists():
        return read_json(path)
    works = {}
    linked = {}

    def collect(rows):
        for index, line in enumerate(rows, start=1):
            if b'"vie"' in line:
                row = orjson.loads(line)
                languages = row.get("languages") or []
                if "vie" in languages:
                    works[row["id"]] = row["title"]
                    for relation in row.get("relations") or []:
                        recording = relation.get("recording")
                        if relation.get("type") != "performance" or not recording:
                            continue
                        item = linked.setdefault(recording["id"], {
                            "recording_mbid": recording["id"],
                            "recording_title": recording["title"],
                            "works": {},
                            "work_relations": {},
                            "match_method": "musicbrainz_work_lyrics_language_vie",
                        })
                        item["works"][row["id"]] = row["title"]
                        item["work_relations"][row["id"]] = {
                            "languages": languages,
                            "attributes": relation.get("attributes") or [],
                        }
            if index % 750_000 == 0:
                print(f"MusicBrainz works: {index:,} read, {len(works):,} works with Vietnamese lyrics.", flush=True)

    source = read_dump("work", collect, GIB)
    result = {"source": source, "works": works, "tracks": linked}
    write_json(path, result)
    return result


def recording_metadata(row):
    credits = row.get("artist-credit") or []
    metadata = {
        "artist_credit": "".join((c.get("name") or "") + (c.get("joinphrase") or "") for c in credits),
        "artist_mbids": [c["artist"]["id"] for c in credits if (c.get("artist") or {}).get("id")],
        "first_release_date_musicbrainz": row.get("first-release-date") or None,
        "duration_ms": row.get("length"),
        "isrcs": row.get("isrcs") or [],
        "is_video": row.get("video"),
    }
    return {key: value for key, value in metadata.items() if value is not None and value != "" and value != []}


def initial_catalog():
    work_data = ensure_work_data()
    tracks = work_data["tracks"]
    artists = read_optional_json(PILOT / "mlhd_vn_artists.json")
    state = read_optional_json(PILOT / "mlhd_vn_checkpoint.json")
    older_tracks = state.get("verified_additions", {}) | read_optional_json(PILOT / "mlhd_vn_review_tracks.json")
    if STATE == ROOT:
        previous_sample = read_optional_json(ROOT.parent / "outputs" / "mlhd-nhac-viet-50-users.json")
        for key, track in previous_sample.get("tracks", {}).items():
            older_tracks.setdefault(key, track)
    for key, record in older_tracks.items():
        tracks[key] = record | tracks.get(key, {})
    editions = set()

    def enrich(rows):
        for line in rows:
            row = orjson.loads(line)
            key = row["id"]
            for relation in row.get("relations") or []:
                work = relation.get("work")
                if relation.get("type") != "performance" or not work or "vie" not in (work.get("languages") or []):
                    continue
                item = tracks.setdefault(key, {
                    "recording_mbid": key, "recording_title": row["title"], "works": {},
                    "work_relations": {}, "match_method": "musicbrainz_work_lyrics_language_vie",
                })
                item["works"][work["id"]] = work["title"]
            if key in tracks:
                tracks[key].update(recording_metadata(row))
                editions.add(key)

    source = read_dump("recording", enrich, 128 * 1024**2)
    for key, details in read_json(PILOT / "mlhd_final_track_metadata.json").items():
        if key in tracks:
            for field, value in details.items():
                if value:
                    tracks[key].setdefault(field, value)
    for ambiguous in ("74306efc-33f9-4dd6-b0dd-527d1b7885a1", "01a39cfb-a945-46eb-9fcf-bc9dfa100b87"):
        tracks.pop(ambiguous, None)
    for track in tracks.values():
        track.setdefault("source_url", "https://musicbrainz.org/recording/" + track["recording_mbid"])
        for artist in track.get("artist_mbids", []):
            if track.get("match_method") == "musicbrainz_work_lyrics_language_vie":
                artists.setdefault(artist, track.get("artist_credit", ""))
    return {
        "sources": {"work": work_data["source"], "recording": source},
        "summary": {
            "works_with_vie": len(work_data["works"]),
            "recordings": len(tracks),
            "recording_dump_matches": len(editions),
            "artist_ids_for_candidate_search": len(artists),
        },
        "artists": artists,
        "tracks": tracks,
    }


def effective_catalog():
    catalogue = read_json(DATA / "catalog-base.json")
    additions_path = DATA / "artists-vn.json"
    if additions_path.exists():
        additions = read_json(additions_path)
        catalogue["artists"].update(additions["artists"])
        catalogue["sources"]["artist_search"] = {
            key: value for key, value in additions.items() if key != "artists"
        }
    catalogue["summary"]["artist_ids_for_candidate_search"] = len(catalogue["artists"])
    return catalogue


def candidate_artist_ids(catalogue):
    return catalogue["artists"].keys() - {UNKNOWN_ARTIST}


def main():
    DATA.mkdir(parents=True, exist_ok=True)
    out = DATA / "catalog-base.json"
    if out.exists():
        print(json.dumps(read_json(out)["summary"], ensure_ascii=False), flush=True)
        return
    result = initial_catalog()
    write_json(out, result)
    print(json.dumps(result["summary"], ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
