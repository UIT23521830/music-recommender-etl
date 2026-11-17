"""Scan MLHD+ in bounded ranges and commit matches and progress together."""

from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
import argparse
import csv
import hashlib
import json
import re
import sqlite3
import tarfile
import time

import ahocorasick
import orjson
import requests
import urllib3
import zstandard

from catalog import (
    DATA, PILOT, UNKNOWN_ARTIST, USER_AGENT, candidate_artist_ids,
    effective_catalog, read_json, read_optional_json, require_space, write_json,
)


PROFILE_URL = "https://www.dropbox.com/s/o9neria6clsyhmj/MLHD_demographics.csv?dl=1"
ARCHIVE_BASE = "https://data.metabrainz.org/pub/musicbrainz/listenbrainz/mlhd/"
ARCHIVES = "048c159d26ae37bf"
CHUNK = 256 * 1024**2
PROFILE_LIMIT = 100 * 1024**2
DB_LIMIT = 2 * 1024**3
IDENTITY_NAMESPACE = b"MLHD-Vietnamese-music-research-v1:"
CONTENT_RANGE = re.compile(r"bytes (\d+)-(\d+)/(\d+)")
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


class PendingRangesError(RuntimeError):
    """The batch stopped with an uncommitted range."""


def retryable(error):
    if isinstance(error, requests.HTTPError):
        return error.response is not None and error.response.status_code in {408, 429, 500, 502, 503, 504}
    return isinstance(error, (
        requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError,
        urllib3.exceptions.ProtocolError, urllib3.exceptions.ReadTimeoutError,
    ))


def profiles():
    path = DATA / "profiles-complete.json"
    if path.exists():
        return read_json(path)
    rows = {}
    seen = set()
    repeated = set()
    digest = hashlib.sha256()
    total = 0
    with requests.get(PROFILE_URL, stream=True, timeout=(15, 60)) as response:
        response.raise_for_status()

        def lines():
            nonlocal total
            for line in response.raw:
                total += len(line)
                if total > PROFILE_LIMIT:
                    raise ValueError("Unexpected MLHD profile download size")
                digest.update(line)
                yield line.decode("utf-8-sig")

        for row in csv.DictReader(lines(), delimiter="\t"):
            user, age, country, gender = (row[key].strip() for key in ("uuid", "age", "country", "gender"))
            if user in seen:
                repeated.add(user)
            seen.add(user)
            if not UUID.fullmatch(user) or not age.isascii() or not age.isdigit() or not 1 <= int(age) <= 120:
                continue
            if not re.fullmatch("[A-Z]{2}", country) or country == "NA" or gender not in {"f", "m"}:
                continue
            key = hashlib.sha256(IDENTITY_NAMESPACE + user.encode("ascii")).hexdigest()
            rows[key] = [int(age), "NA" if country == "NB" else country, {"f": "female", "m": "male"}[gender]]
    length = response.headers.get("Content-Length")
    if length and int(length) != total:
        raise ValueError("The MLHD profile transfer was incomplete")
    for user in repeated:
        rows.pop(hashlib.sha256(IDENTITY_NAMESPACE + user.encode()).hexdigest(), None)
    if len(rows) < 100_000:
        raise ValueError("The number of complete profiles is unexpectedly low")
    result = {"source": {"url": PROFILE_URL, "bytes_read": total, "sha256": digest.hexdigest()}, "rows": rows}
    write_json(path, result)
    return result


def make_matcher(tracks, artists):
    matcher = ahocorasick.Automaton()
    for key in tracks:
        matcher.add_word("\t" + key + "\n", key)
    for key in artists:
        matcher.add_word("\t" + key, key)
        matcher.add_word("," + key, key)
    matcher.make_automaton()
    return matcher


def matching_lines(source, matcher, tracks, artists):
    tail = b""
    while block := source.read(2**20):
        block = tail + block
        end = block.rfind(b"\n") + 1
        tail = block[end:]
        if len(tail) > 65_536:
            raise ValueError("Unexpected long line in a listening history")
        if end:
            yield from parse_listens(block[:end], matcher, tracks, artists)
    if tail:
        yield from parse_listens(tail + b"\n", matcher, tracks, artists)


def parse_listens(data, matcher, tracks, artists):
    text = data.decode("ascii")
    previous_end = -1
    for end, key in matcher.iter(text):
        if end <= previous_end:
            continue
        start = text.rfind("\n", 0, end - len(key)) + 1
        stop = end if text[end] == "\n" else text.find("\n", end + 1)
        timestamp, artist_credit, release, recording = text[start:stop].rstrip("\r").split("\t")
        artist_ids = artist_credit.split(",")
        if recording in tracks or any(artist in artists for artist in artist_ids):
            yield int(timestamp), recording, artist_credit, release
        previous_end = stop


def scan_range(kind, prefix, start, known_size, validator, limit, people, matcher, tracks, artists, chunk_bytes=CHUNK):
    url = ARCHIVE_BASE + f"mlhdplus-{kind}-{prefix}.tar"
    request_end = start + chunk_bytes - 1
    if limit:
        request_end = min(request_end, limit - 1)
    counts = Counter()
    events = []
    last_end = 0
    next_offset = None
    range_end = None
    headers = {"Range": f"bytes={start}-{request_end}", "Accept-Encoding": "identity", "User-Agent": USER_AGENT}
    if validator:
        headers["If-Range"] = validator
    with requests.get(url, headers=headers, stream=True, timeout=(20, 100)) as response:
        response.raise_for_status()
        content = CONTENT_RANGE.fullmatch(response.headers.get("Content-Range", ""))
        if response.status_code != 206 or content is None:
            if validator and response.status_code == 200:
                raise ValueError(f"Archive validator no longer matches at {start}: {url}")
            raise RuntimeError(f"The server did not return the requested range: {url}")
        range_start, range_end, size = map(int, content.groups())
        if range_start != start or range_end != min(request_end, size - 1):
            raise RuntimeError(f"Unexpected Content-Range: {content[0]}")
        etag = response.headers.get("ETag", "")
        current_validator = etag if etag and not etag.startswith("W/") else response.headers.get("Last-Modified")
        if not current_validator:
            raise ValueError(f"Archive supplied neither a strong ETag nor Last-Modified: {url}")
        if (known_size and known_size != size) or (validator and validator != current_validator):
            raise ValueError(f"Archive changed after scanning started: {url}")
        length = range_end - start + 1
        reaches_eof = range_end == size - 1
        with tarfile.open(fileobj=response.raw, mode="r|", bufsize=256 * 1024) as archive:
            while last_end + 512 <= length:
                try:
                    member = archive.next()
                except tarfile.ReadError as error:
                    if not reaches_eof and last_end and "unexpected end" in str(error).lower():
                        next_offset = start + last_end
                        break
                    raise
                if member is None:
                    if not reaches_eof and size - (start + last_end) > 10_240:
                        raise ValueError(f"Unexpected tar end at {start + last_end} in {url}")
                    break
                member_end = member.offset_data + ((member.size + 511) // 512) * 512
                if member_end > length:
                    next_offset = start + member.offset
                    break
                last_end = member_end
                if not member.isfile() or not member.name.endswith(".txt.zst"):
                    continue
                uuid = Path(member.name).name.removesuffix(".txt.zst")
                if not UUID.fullmatch(uuid) or not uuid.startswith(prefix):
                    raise ValueError(f"Invalid history name in {url}")
                counts["histories"] += 1
                user = hashlib.sha256(IDENTITY_NAMESPACE + uuid.encode("ascii")).hexdigest()
                if user not in people:
                    continue
                counts["profiles"] += 1
                with archive.extractfile(member) as compressed:
                    with zstandard.ZstdDecompressor().stream_reader(compressed) as history:
                        for timestamp, recording, credit, release in matching_lines(history, matcher, tracks, artists):
                            if kind == "partial" and recording not in tracks:
                                continue
                            events.append((user, timestamp, recording, credit, release, kind, prefix, start))
            else:
                if not reaches_eof:
                    next_offset = start + last_end
        bytes_read = response.raw.tell()
    if next_offset is None:
        next_offset = size
    if next_offset <= start:
        raise RuntimeError(f"Range did not advance for {url} at {start}")
    return next_offset, size, current_validator, range_end, bytes_read, counts, events


@contextmanager
def run_lock():
    DATA.mkdir(parents=True, exist_ok=True)
    require_space()
    with closing(sqlite3.connect(DATA / "scan-lock.sqlite3", timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise RuntimeError("Another pipeline process is using this state directory.") from error
            raise
        yield


def connect():
    require_space()
    db = sqlite3.connect(DATA / "progress.sqlite3")
    db.execute("PRAGMA busy_timeout = 10000")
    db.execute("PRAGMA journal_mode = DELETE")
    db.execute(f"PRAGMA max_page_count = {DB_LIMIT // db.execute('PRAGMA page_size').fetchone()[0]}")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE IF NOT EXISTS archives (
            kind TEXT, prefix TEXT, url TEXT, size INTEGER, validator TEXT,
            next_offset INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            PRIMARY KEY(kind, prefix)
        );
        CREATE TABLE IF NOT EXISTS ranges (
            kind TEXT, prefix TEXT, start INTEGER, next_offset INTEGER, requested_end INTEGER,
            network_bytes INTEGER, histories INTEGER, profiles INTEGER, matched_rows INTEGER,
            completed_at_utc TEXT,
            PRIMARY KEY(kind, prefix, start)
        );
        CREATE TABLE IF NOT EXISTS events (
            user TEXT, timestamp INTEGER, recording TEXT, artists TEXT, release TEXT,
            kind TEXT, prefix TEXT, range_start INTEGER,
            PRIMARY KEY(user, timestamp, recording)
        );
        CREATE TABLE IF NOT EXISTS recording_review (
            recording TEXT PRIMARY KEY, status TEXT NOT NULL, metadata TEXT, source TEXT
        );
    """)
    return db


def configure(db, catalog_digest, profile_digest, kinds):
    with db:
        for name, digest in (("catalog_sha256", catalog_digest), ("profiles_sha256", profile_digest)):
            existing = db.execute("SELECT value FROM meta WHERE key = ?", (name,)).fetchone()
            if existing and existing[0] != digest:
                raise ValueError(f"{name} changed. A new catalogue or profile set needs a separate scan state.")
            db.execute("INSERT OR IGNORE INTO meta VALUES (?, ?)", (name, digest))
        for kind in kinds:
            db.executemany(
                "INSERT OR IGNORE INTO archives(kind, prefix, url) VALUES (?, ?, ?)",
                [(kind, prefix, ARCHIVE_BASE + f"mlhdplus-{kind}-{prefix}.tar") for prefix in ARCHIVES],
            )


def configure_inputs(db, catalogue, people, kinds):
    compiled = orjson.dumps(catalogue, option=orjson.OPT_SORT_KEYS)
    configure(db, hashlib.sha256(compiled).hexdigest(), people["source"]["sha256"], kinds)


def commit_range(db, kind, prefix, start, result):
    offset, size, validator, end, received, counts, rows = result
    if not start < offset <= min(end + 1, size):
        raise ValueError(f"Invalid checkpoint {offset} for {kind}/{prefix} at {start}")
    with db:
        updated = db.execute("""
            UPDATE archives SET size=?, validator=?, next_offset=?, last_error=NULL
            WHERE kind=? AND prefix=? AND next_offset=?
        """, (size, validator, offset, kind, prefix, start))
        if updated.rowcount != 1:
            raise RuntimeError(f"Stale checkpoint for {kind}/{prefix} at {start}. Reload state before retrying.")
        db.executemany("""
            INSERT INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(user, timestamp, recording) DO NOTHING
        """, rows)
        db.execute("INSERT INTO ranges VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
            kind, prefix, start, offset, end, received, counts["histories"], counts["profiles"],
            len(rows), datetime.now(UTC).isoformat(),
        ))


def remove_unknown_artist_candidates(db, tracks):
    if db.execute("SELECT 1 FROM meta WHERE key='excluded_unknown_artist'").fetchone():
        return
    with db:
        db.execute("CREATE TEMP TABLE known_recordings(recording TEXT PRIMARY KEY)")
        db.executemany("INSERT INTO known_recordings VALUES (?)", [(track,) for track in tracks])
        removed = db.execute("""
            DELETE FROM events WHERE artists=?
            AND recording NOT IN (SELECT recording FROM known_recordings)
        """, (UNKNOWN_ARTIST,)).rowcount
        db.execute("DROP TABLE known_recordings")
        db.execute("INSERT INTO meta VALUES ('excluded_unknown_artist', ?)", (UNKNOWN_ARTIST,))
    if removed:
        print(f"Removed {removed:,} events from the generic [unknown] artist candidate group.", flush=True)


def update_progress(db):
    archives = []
    for row in db.execute("""
        SELECT kind, prefix, url, size, validator, next_offset, last_error
        FROM archives ORDER BY kind, prefix
    """):
        kind, prefix, url, size, validator, offset, error = row
        completed, received, histories, profiles_found = db.execute("""
            SELECT COUNT(*), COALESCE(SUM(network_bytes),0), COALESCE(SUM(histories),0), COALESCE(SUM(profiles),0)
            FROM ranges WHERE kind=? AND prefix=?
        """, (kind, prefix)).fetchone()
        archives.append({
            "kind": kind, "file": url.rsplit("/", 1)[-1], "url": url, "size_bytes": size,
            "next_byte_offset": offset, "validator": validator,
            "finished": size is not None and offset == size, "last_error": error,
            "committed_ranges": completed, "received_bytes_in_committed_ranges": received,
            "histories": histories, "complete_profiles_in_histories": profiles_found,
        })
    result = {
        "updated_at_utc": datetime.now(UTC).isoformat(),
        "archives": archives,
        "ranges": sum(a["committed_ranges"] for a in archives),
        "finished_archives": sum(a["finished"] for a in archives),
        "received_bytes_in_committed_ranges": sum(a["received_bytes_in_committed_ranges"] for a in archives),
        "archive_bytes_processed": sum(a["next_byte_offset"] for a in archives),
        "archive_bytes_total": sum(a["size_bytes"] for a in archives) if archives and all(a["size_bytes"] for a in archives) else None,
        "candidate_events": db.execute("SELECT COUNT(*) FROM events").fetchone()[0],
        "candidate_users": db.execute("SELECT COUNT(DISTINCT user) FROM events").fetchone()[0],
    }
    write_json(DATA / "tien-do.json", result)
    return result


def run_scan(db, people, tracks, artists, workers, max_ranges, kinds, pilot_only, chunk_bytes=CHUNK):
    matcher = make_matcher(tracks, artists)
    limits = dict(read_optional_json(PILOT / "mlhd_vn_checkpoint.json").get("tasks", ()))
    if pilot_only and not limits:
        raise ValueError("--pilot-only requires the legacy pilot checkpoint.")
    queue = [
        (kind, prefix, start, size, validator)
        for kind, prefix, start, size, validator in db.execute(
            "SELECT kind, prefix, next_offset, size, validator FROM archives ORDER BY kind, next_offset, prefix"
        )
        if kind in kinds and (size is None or start < size)
        and (not pilot_only or (kind == "complete" and start < limits.get(prefix, 0)))
    ]
    failures = []
    started = 0
    committed = 0
    with ThreadPoolExecutor(max_workers=workers) as executor:
        pending = {}

        def submit(task, retries):
            kind, prefix, start, size, validator = task
            limit = limits.get(prefix, 0) if kind == "complete" and start < limits.get(prefix, 0) else 0
            future = executor.submit(
                scan_range, kind, prefix, start, size, validator, limit, people, matcher, tracks, artists, chunk_bytes
            )
            pending[future] = task, retries

        while queue or pending:
            require_space()
            while queue and not failures and len(pending) < workers and (max_ranges is None or started < max_ranges):
                submit(queue.pop(0), 0)
                started += 1
            if not pending:
                break
            completed = wait(pending, return_when=FIRST_COMPLETED).done
            for future in completed:
                task, retries = pending.pop(future)
                kind, prefix, start, _, _ = task
                try:
                    result = future.result()
                except Exception as error:
                    if not failures and retries < 2 and retryable(error):
                        print(f"Retry {kind}/{prefix} at {start}: {type(error).__name__}: {error}", flush=True)
                        time.sleep(1 + retries)
                        submit(task, retries + 1)
                        continue
                    with db:
                        db.execute("UPDATE archives SET last_error=? WHERE kind=? AND prefix=?", (str(error), kind, prefix))
                    failures.append((kind, prefix, start))
                    print(f"Pending {kind}/{prefix} at {start}: {error}", flush=True)
                    continue
                require_space()
                commit_range(db, kind, prefix, start, result)
                committed += 1
                offset, size, validator, _, _, counts, rows = result
                print(
                    f"{kind}/{prefix} {offset/1024**2:,.0f}/{size/1024**2:,.0f} MiB | "
                    f"{counts['profiles']:,} complete profiles | {len(rows):,} candidate events",
                    flush=True,
                )
                if offset < size and (not pilot_only or offset < limits.get(prefix, 0)):
                    queue.append((kind, prefix, offset, size, validator))
                if committed % 12 == 0 or offset == size:
                    update_progress(db)
    result = update_progress(db)
    print(json.dumps({key: value for key, value in result.items() if key != "archives"}), flush=True)
    if failures:
        raise PendingRangesError(f"Stopped on {len(failures)} failed range(s). Run the same command to resume.")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--chunk-mib", type=int, default=CHUNK // 1024**2)
    parser.add_argument("--max-ranges", type=int)
    parser.add_argument("--pilot-only", action="store_true")
    parser.add_argument("--partial", action="store_true", help="Also scan the partial archives for validated recording IDs")
    args = parser.parse_args()
    if not 1 <= args.workers <= 16 or not 8 <= args.chunk_mib <= 256 or (args.max_ranges is not None and args.max_ranges < 1):
        parser.error("Use 1–16 workers, 8–256 MiB per range, and a positive --max-ranges")
    if args.pilot_only and args.partial:
        parser.error("The pilot contained only complete archives")
    kinds = ["complete", "partial"] if args.partial else ["complete"]
    with run_lock():
        catalogue = effective_catalog()
        people = profiles()
        with closing(connect()) as db:
            configure_inputs(db, catalogue, people, kinds)
            remove_unknown_artist_candidates(db, catalogue["tracks"])
            run_scan(db, people["rows"], set(catalogue["tracks"]), candidate_artist_ids(catalogue),
                     args.workers, args.max_ranges, kinds, args.pilot_only, args.chunk_mib * 1024**2)


if __name__ == "__main__":
    main()
