"""Publish a checked generation last; preserve the previous published dataset on error."""

from collections import Counter
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import shutil
import uuid
import re

from .io import MIB, atomic_json, utcnow
from .metadata import match_listen


TABLES = ("users", "users-all-candidates", "listens", "listens-all-mapped", "feedback", "recordings", "artists")


class JsonLines:
    def __init__(self, path, budget):
        self.path, self.budget = path, budget
        self.stream = path.open("wb", buffering=0)
        self.buffer = bytearray()
        self.digest = hashlib.sha256()
        self.rows = 0

    def add(self, value):
        line = (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        if self.buffer and len(self.buffer) + len(line) > MIB:
            self.flush()
        if len(line) > 4 * MIB:
            raise ValueError("Export row exceeds 4 MiB")
        self.buffer.extend(line)
        self.rows += 1

    def flush(self):
        if self.buffer:
            self.budget.check(len(self.buffer))
            remaining = memoryview(self.buffer)
            while remaining:
                written = self.stream.write(remaining)
                if not written:
                    raise OSError("Export write made no progress")
                remaining = remaining[written:]
            del remaining
            self.digest.update(self.buffer)
            self.buffer.clear()

    def close(self):
        if self.stream.closed:
            return
        self.flush()
        os.fsync(self.stream.fileno())
        self.stream.close()


def check_manifest(path, expected_signature=None):
    path = Path(path).resolve()
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if manifest.get("version") != 2 or set(manifest.get("files", {})) != {name + ".jsonl" for name in TABLES}:
        raise ValueError("Export manifest is incomplete or has an unsupported version")
    if expected_signature is not None and manifest.get("input_signature") != expected_signature:
        raise ValueError("Export input revision differs; use export --rebuild for changed input")
    for name, expected in manifest["files"].items():
        file = (path.parent / name).resolve()
        if file.parent != path.parent:
            raise ValueError("Manifest path leaves the export directory")
        digest, rows = hashlib.sha256(), 0
        with file.open("rb") as stream:
            for line in stream:
                digest.update(line)
                value = json.loads(line)
                if not isinstance(value, dict):
                    raise ValueError("Export contains a non-object row")
                rows += 1
        if digest.hexdigest() != expected["sha256"] or rows != expected["rows"] or file.stat().st_size != expected["bytes"]:
            raise ValueError(f"Export checksum/count mismatch: {name}")
    if manifest["files"]["users.jsonl"]["rows"] != manifest["users_qualified"]:
        raise ValueError("Qualified user count differs from users.jsonl")
    return manifest


def generation_paths(state, token):
    if not re.fullmatch(r"[0-9a-f]{32}", token):
        raise ValueError("Invalid owned export generation token")
    parent = (state.root / "exports").resolve()
    paths = [parent / (".building-" + token), parent / token]
    if any(p.resolve().parent != parent or p.is_symlink() for p in paths):
        raise ValueError("Export generation path leaves the intended directory")
    return paths


def finish_publication(state, manifest_path, result):
    relative = manifest_path.relative_to(state.root).as_posix()
    atomic_json(state.root / "LATEST.json", {"manifest": relative}, state.budget)
    with state.transaction(256 * 1024):
        state.set("published_manifest", relative)
        state.set("export_attempt", None)
    state.snapshot("complete", status="complete", users_qualified=result["users_qualified"], published_manifest=relative, last_error=None)
    return result


def recover_attempt(state, signature):
    attempt = state.get("export_attempt")
    if not attempt:
        return None
    building, final = generation_paths(state, attempt["token"])
    candidate = final if final.exists() else building
    if candidate.exists() and attempt.get("input_signature") == signature:
        try:
            result = check_manifest(candidate / "manifest.json", signature)
        except (OSError, ValueError, KeyError):
            result = None
        if result is not None:
            if candidate == building:
                os.replace(building, final)
            return finish_publication(state, final / "manifest.json", result)
    # Delete only an owned, unfinished attempt, never the published dataset.
    published = state.get("published_manifest")
    pointer = state.root / "LATEST.json"
    latest = json.loads(pointer.read_text(encoding="utf-8")).get("manifest") if pointer.exists() else None
    for path in (building, final):
        relative = (path / "manifest.json").relative_to(state.root).as_posix()
        if path.exists():
            if relative in (published, latest):
                raise ValueError("An attempted export is published but invalid; refusing to delete it")
            shutil.rmtree(path)
    with state.transaction(256 * 1024):
        state.set("export_attempt", None)
    return None


def publish(state, force=False):
    if not state.get("scan_done") or not state.get("metadata_done") or not state.get("profiles_done"):
        raise ValueError("Full scan and metadata tasks must finish before publishing a final dataset")
    signature = state.input_signature()
    recovered = recover_attempt(state, signature)
    if recovered is not None:
        return recovered
    previous = state.get("published_manifest")
    pointer = state.root / "LATEST.json"
    if pointer.exists() and not force:
        previous = json.loads(pointer.read_text(encoding="utf-8"))["manifest"]
    if previous and not force:
        target = (state.root / previous).resolve()
        if not target.is_relative_to((state.root / "exports").resolve()):
            raise ValueError("Published export pointer leaves the state directory")
        result = check_manifest(target, signature)
        return finish_publication(state, target, result)
    state.snapshot("export", status="running")

    @lru_cache(maxsize=512)
    def get_artist(mid):
        row = state.db.execute("SELECT data FROM artists WHERE mbid=? AND status='done'", (mid,)).fetchone()
        return json.loads(row[0]) if row else {}

    @lru_cache(maxsize=512)
    def get_record(mid):
        row = state.db.execute("SELECT data FROM recordings WHERE mbid=? AND status='done'", (mid,)).fetchone()
        return json.loads(row[0]) if row else {}

    def complete_record(rec):
        return rec.get("metadata_complete") and bool(rec.get("artist_mbids")) and all(get_artist(a).get("core_complete") for a in rec["artist_mbids"])

    def quality(listen):
        mid = listen.get("recording_mbid")
        if not mid:
            return "unmapped"
        rec = get_record(mid)
        if not rec or rec.get("lookup_status") == "not_found":
            return "recording_not_found"
        if not match_listen(listen, rec):
            return "mapping_metadata_conflict"
        fields = ("user_id", "recording_mbid", "recording_msid", "listened_at", "track_name", "artist_name", "release_name")
        if any(listen.get(f) is None or listen.get(f) == "" for f in fields):
            return "listen_field_missing"
        return "complete" if complete_record(rec) else "metadata_incomplete"

    def complete_feedback(name):
        selected = None
        for row in state.db.execute("SELECT * FROM feedback WHERE name=? AND score=1 ORDER BY recording_mbid,created DESC", (name,)):
            mid = row["recording_mbid"]
            if mid == selected:
                continue
            rec = get_record(mid)
            if mid and row["recording_msid"] and row["created"] is not None and complete_record(rec):
                selected = mid
                yield {"user_id": name, "recording_mbid": mid, "recording_msid": row["recording_msid"],
                       "score": 1, "created": row["created"], "source": json.loads(row["data"])["source"]}

    profiles, qualified = [], set()
    for user in state.db.execute("SELECT * FROM users WHERE status='eligible' ORDER BY numeric_id"):
        profile = json.loads(user["data"])
        counts, raw_first, raw_last, first, last = Counter(), None, None, None, None
        for row in state.db.execute("SELECT data FROM listens WHERE user_id=? ORDER BY listened_at", (user["numeric_id"],)):
            listen = json.loads(row[0])
            status = quality(listen)
            counts[status] += 1
            at = listen["listened_at"]
            raw_first = at if raw_first is None else min(raw_first, at)
            raw_last = at if raw_last is None else max(raw_last, at)
            if status == "complete":
                first = at if first is None else min(first, at)
                last = at if last is None else max(last, at)
        love_count = sum(1 for _ in complete_feedback(user["name"]))
        span = (last - first) / 86400 if first is not None else 0
        demographics = profile.get("age") is not None and bool(profile.get("gender")) and bool(profile.get("country")) and profile.get("listenbrainz_numeric_id") == user["numeric_id"]
        passed = bool(demographics and counts["complete"] > 500 and span > 60 and love_count >= 2)
        stats = {"listen_quality_counts": dict(counts), "complete_listens": counts["complete"],
                        "complete_history_span_days": span, "distinct_complete_loved_recordings": love_count,
                        "qualified": passed, "snapshot_history_scanned": True,
                        "span_definition": "UTC first-to-last retained listen, not distinct active days",
                        "age_semantics": "Public age at profile observation, not age at historical listening time"}
        profiles.append((user["name"], stats))
        if passed:
            qualified.add(user["numeric_id"])
        state.progress(current_user=user["name"], users_qualified=len(qualified))

    exports = state.root / "exports"
    exports.mkdir(exist_ok=True)
    token = uuid.uuid4().hex
    building, final = generation_paths(state, token)
    with state.transaction(256 * 1024):
        state.set("export_attempt", {"token": token, "input_signature": signature})
    writers = {}
    totals = Counter()
    try:
        building.mkdir()
        for name in TABLES:
            writers[name] = JsonLines(building / (name + ".jsonl"), state.budget)
        for name, stats in profiles:
            profile = {**json.loads(state.db.execute("SELECT data FROM users WHERE name=?", (name,)).fetchone()[0]), **stats}
            writers["users-all-candidates"].add(profile)
            if profile["qualified"]:
                writers["users"].add(profile)
        for row in state.db.execute("SELECT user_id,data FROM listens ORDER BY user_id,listened_at,event_key"):
            listen = json.loads(row["data"])
            status = quality(listen)
            totals[status] += 1
            if listen.get("recording_mbid"):
                writers["listens-all-mapped"].add({**listen, "quality_status": status})
            if row["user_id"] in qualified and status == "complete":
                writers["listens"].add(listen)
            if sum(totals.values()) % 2000 == 0:
                state.progress(exported_listens=sum(totals.values()))
        for name, stats in profiles:
            if stats["qualified"]:
                for item in complete_feedback(name):
                    writers["feedback"].add(item)
        for table in ("recordings", "artists"):
            for row in state.db.execute(f"SELECT data FROM {table} WHERE status='done' ORDER BY mbid"):
                writers[table].add(json.loads(row[0]))
        for writer in writers.values():
            writer.close()
        manifest = {"created_at_utc": utcnow(), "version": 2,
                    "input_signature": signature,
                    "scope": "Pinned public full listens snapshot; public profiles and feedback separately timestamped",
                    "source_plan": state.get("plan"), "feedback_source_sha256": state.get("feedback_source_sha256"),
                    "all_source_members_scanned": True, "users_qualified": len(qualified),
                    "listen_quality_counts": dict(totals),
                    "strict_user_rules": "public age/gender/country, >500 complete listens, >60-day retained span, >=2 distinct complete loved recordings",
                    "all_mapped_semantics": "Source-mapped candidate listens of profile/love-eligible users, including rows flagged incomplete or conflicting; use listens.jsonl for the strict dataset",
                    "verification_limit": "Spark can contain canonical mapped names; matching metadata is not independent audio verification. Full archive SHA-256 is not claimed for selective range reads.",
                    "files": {w.path.name: {"rows": w.rows, "sha256": w.digest.hexdigest(), "bytes": w.path.stat().st_size} for w in writers.values()}}
        atomic_json(building / "manifest.json", manifest, state.budget)
        check_manifest(building / "manifest.json", signature)
        os.replace(building, final)
        return finish_publication(state, final / "manifest.json", manifest)
    except BaseException:
        for writer in writers.values():
            if not writer.stream.closed:
                writer.stream.close()
        if building.exists() and building.resolve().parent == exports.resolve() and building.name == ".building-" + token:
            shutil.rmtree(building)  # Exact owned, unpublished generation; previous export is untouched.
        raise
