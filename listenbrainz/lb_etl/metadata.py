"""Verify recording/release membership and preserve unknown metadata explicitly."""

from datetime import date
import json
import re
import unicodedata

import requests

from .io import MIB
from .profiles import MB, valid_id


RECORD_FIELDS = ("recording_mbid", "title", "artist_credit", "artist_mbids", "genres", "tags", "duration_ms", "release_mbid", "release_name", "release_date")


def norm(value):
    return " ".join(re.findall(r"\w+", unicodedata.normalize("NFKC", value or "").casefold()))


def full_date(value):
    try:
        return isinstance(value, str) and len(value) == 10 and bool(date.fromisoformat(value))
    except ValueError:
        return False


def not_found(error):
    return error.response is not None and error.response.status_code in (404, 410)


def recording(http, state, requested, release_limit=10):
    try:
        raw, source = http.cached(f"{MB}/recording/{requested}", {"fmt": "json", "inc": "artist-credits+releases+genres+tags+isrcs"})
    except requests.HTTPError as error:
        if not not_found(error):
            raise
        return {"recording_mbid": requested, "metadata_complete": False, "missing_fields": ["musicbrainz_recording"], "lookup_status": "not_found"}
    canonical = valid_id(raw.get("id"))
    if not canonical:
        raise ValueError("Invalid recording response identity")
    credits = raw.get("artist-credit") or []
    artist_ids = [c["artist"]["id"] for c in credits if c.get("artist")]
    value = {"recording_mbid": canonical, "requested_recording_mbid": requested, "title": raw.get("title"),
             "artist_credit": "".join(c.get("name", "") + c.get("joinphrase", "") for c in credits),
             "artist_mbids": artist_ids, "artist_credit_parts": credits,
             "genres": [g["name"] for g in raw.get("genres", []) if g.get("count", 0) > 0],
             "tags": [g["name"] for g in raw.get("tags", []) if g.get("count", 0) > 0],
             "duration_ms": raw.get("length"), "isrcs": raw.get("isrcs", []),
             "first_release_date": raw.get("first-release-date"), "sources": [source],
             "genre_entity_type": "recording", "release_relation_verified": False}
    # Prefer the source release, then other real releases named by MusicBrainz.
    source_ids = state.db.execute("SELECT DISTINCT json_extract(data,'$.source_release_mbid') FROM listens WHERE recording_mbid=? LIMIT 30", (requested,)).fetchall()
    candidates = [r[0] for r in source_ids if valid_id(r[0])]
    releases = sorted(raw.get("releases", []), key=lambda r: (not full_date(r.get("date")), r.get("date") or "9999"))
    candidates = list(dict.fromkeys(candidates + [r["id"] for r in releases]))
    value["release_candidates_available"] = len(candidates)
    value["release_candidates_checked"] = 0
    value["release_search_limited"] = len(candidates) > release_limit
    fallback = None
    for release_id in candidates[:release_limit]:
        try:
            release, release_source = http.cached(f"{MB}/release/{release_id}", {"fmt": "json", "inc": "recordings+artist-credits"})
        except requests.HTTPError as error:
            if not not_found(error):
                raise
            continue
        except ValueError as error:
            if "Refusing response larger" not in str(error):
                raise
            value.setdefault("release_warnings", []).append({"release_mbid": release_id, "reason": "response_exceeds_limit"})
            continue
        value["release_candidates_checked"] += 1
        matches = [t for medium in release.get("media", []) for t in medium.get("tracks", []) if (t.get("recording") or {}).get("id") == canonical]
        if not matches:
            continue
        selected = {"release_mbid": release["id"], "release_name": release.get("title"),
                    "release_date": release.get("date"), "release_relation_verified": True,
                    "release_source": release_source}
        if value.get("duration_ms") is None:
            length = (matches[0].get("recording") or {}).get("length") or matches[0].get("length")
            if length:
                value["duration_ms"] = length
                value["duration_source"] = release_source
        fallback = fallback or selected
        if full_date(selected["release_date"]):
            fallback = selected
            break
    if fallback:
        value.update(fallback)
        value["sources"].append(fallback["release_source"])
    value["release_date_precision"] = {4: "year", 7: "month", 10: "day"}.get(len(value.get("release_date") or ""), "unknown")
    missing = [f for f in RECORD_FIELDS if not value.get(f)]
    if value.get("release_date") and not full_date(value["release_date"]):
        missing.append("release_date_full_day_precision")
    if not value["release_relation_verified"]:
        missing.append("verified_recording_release_membership")
    value["missing_fields"] = missing
    value["metadata_complete"] = not missing
    return value


def wd_values(entity, prop):
    rows = [r for r in entity.get("claims", {}).get(prop, []) if r.get("rank") != "deprecated" and r.get("mainsnak", {}).get("snaktype") == "value"]
    preferred = [r for r in rows if r.get("rank") == "preferred"]
    return [r["mainsnak"]["datavalue"]["value"] for r in preferred or rows]


def artist(http, mid, wikidata=True):
    try:
        raw, source = http.cached(f"{MB}/artist/{mid}", {"fmt": "json", "inc": "aliases+genres+tags+url-rels"})
    except requests.HTTPError as error:
        if not not_found(error):
            raise
        return {"artist_mbid": mid, "core_complete": False, "lookup_status": "not_found"}
    life, kind = raw.get("life-span") or {}, raw.get("type")
    value = {"artist_mbid": mid, "canonical_artist_mbid": raw["id"], "name": raw.get("name"), "type": kind,
             "country": raw.get("country"), "area": raw.get("area"), "gender": raw.get("gender"),
             "aliases": raw.get("aliases", []), "life_span": life,
             "birth_date": life.get("begin") if kind == "Person" else None,
             "formed_date": life.get("begin") if kind in ("Group", "Orchestra", "Choir") else None,
             "genres": [g["name"] for g in raw.get("genres", []) if g.get("count", 0) > 0],
             "tags": [g["name"] for g in raw.get("tags", []) if g.get("count", 0) > 0],
             "sources": [source], "field_sources": {"musicbrainz_fields": source},
             "country_semantics": "primary artist area, not verified citizenship"}
    needs_wd = kind == "Person" and not value["birth_date"] or not value["genres"] or not value["aliases"]
    qids = list(dict.fromkeys(q for r in raw.get("relations", []) if r.get("type") == "wikidata" for q in re.findall(r"/wiki/(Q\d+)$", (r.get("url") or {}).get("resource", ""))))
    if wikidata and needs_wd and len(qids) == 1:
        qid = qids[0]
        try:
            response, wd_source = http.cached(f"https://www.wikidata.org/wiki/Special:EntityData/{qid}.json")
            entity = response["entities"][qid]
            if mid in wd_values(entity, "P434") or raw["id"] in wd_values(entity, "P434"):
                value["wikidata_id"] = qid
                value["sources"].append(wd_source)
                if kind == "Person" and not value["birth_date"]:
                    dates = set()
                    for x in wd_values(entity, "P569"):
                        if x.get("precision", 0) >= 9 and x.get("calendarmodel", "").endswith("/Q1985727") and re.match(r"^\+\d{4}-\d{2}-\d{2}T", x.get("time", "")):
                            dates.add(x["time"][1:{9: 5, 10: 8}.get(x["precision"], 11)])
                    if len(dates) == 1:
                        value["birth_date"] = dates.pop()
                        value["field_sources"]["birth_date"] = {**wd_source, "property": "P569"}
                    elif len(dates) > 1:
                        value["birth_date_conflicts"] = sorted(dates)
                if not value["genres"]:
                    genres = []
                    for x in wd_values(entity, "P136"):
                        gid = x.get("id", "")
                        if re.fullmatch(r"Q\d+", gid):
                            item, item_source = http.cached(f"https://www.wikidata.org/wiki/Special:EntityData/{gid}.json")
                            label = (item["entities"][gid].get("labels", {}).get("en") or {}).get("value")
                            if label:
                                genres.append(label)
                                value["sources"].append(item_source)
                    if genres:
                        value["genres"] = list(dict.fromkeys(genres))
                        value["field_sources"]["genres"] = {**wd_source, "property": "P136"}
                if not value["aliases"]:
                    value["aliases"] = [{"name": a["value"], "locale": lang} for lang, aliases in entity.get("aliases", {}).items() for a in aliases]
                    if value["aliases"]:
                        value["field_sources"]["aliases"] = wd_source
            else:
                value["wikidata_join_status"] = "identifier_conflict_no_supplement_applied"
        except requests.HTTPError as error:
            if not not_found(error):
                raise
            value["wikidata_join_status"] = "not_found"
    for field in ("birth_date", "formed_date"):
        value[field + "_precision"] = {4: "year", 7: "month", 10: "day"}.get(len(value.get(field) or ""), "unknown")
    value["core_complete"] = all(value.get(k) for k in ("artist_mbid", "name", "type", "country"))
    value["field_status"] = {
        "gender": "known" if value.get("gender") else "unknown" if kind == "Person" else "not_applicable",
        "birth_date": "known" if value["birth_date"] else "unknown" if kind == "Person" else "not_applicable",
        "formed_date": "known" if value["formed_date"] else "unknown" if kind in ("Group", "Orchestra", "Choir") else "not_applicable",
    }
    return value


def enrich(state, http, max_items=None, release_limit=10, wikidata=True):
    if state.get("metadata_done"):
        return True
    handled = 0
    for table in ("recordings", "artists"):
        state.snapshot(table, status="running")
        while row := state.db.execute(f"SELECT mbid FROM {table} WHERE status='pending' ORDER BY mbid LIMIT 1").fetchone():
            requested = row["mbid"]
            state.progress(force=True, current_mbid=requested)
            data = recording(http, state, requested, release_limit) if table == "recordings" else artist(http, requested, wikidata)
            canonical = data.get("recording_mbid", requested) if table == "recordings" else requested
            with state.transaction(16 * MIB):
                if canonical != requested:
                    state.db.execute("INSERT INTO recordings VALUES (?,?,?) ON CONFLICT(mbid) DO UPDATE SET status=excluded.status,data=excluded.data", (canonical, "done", json.dumps(data, ensure_ascii=False)))
                    state.db.execute("UPDATE recordings SET status='redirect',data=? WHERE mbid=?", (json.dumps({"canonical_id": canonical}), requested))
                    state.db.execute("UPDATE listens SET recording_mbid=?,data=json_set(data,'$.recording_mbid',?) WHERE recording_mbid=?", (canonical, canonical, requested))
                    state.db.execute("UPDATE feedback SET recording_mbid=? WHERE recording_mbid=?", (canonical, requested))
                else:
                    state.db.execute(f"UPDATE {table} SET status='done',data=? WHERE mbid=?", (json.dumps(data, ensure_ascii=False), requested))
                if table == "recordings":
                    state.db.executemany("INSERT OR IGNORE INTO artists(mbid) VALUES (?)", [(mid,) for mid in data.get("artist_mbids", [])])
                state.bump_revision()
            http.prune_cache()
            state.snapshot(table)
            handled += 1
            if max_items and handled >= max_items:
                state.snapshot(table, status="bounded_stop")
                return False
    with state.transaction(8 * MIB):
        state.set("metadata_done", True)
    return True


def match_listen(listen, record):
    if norm(listen.get("track_name")) != norm(record.get("title")):
        return False
    ids = listen.get("source_artist_mbids") or []
    if ids:
        return set(ids) == set(record.get("artist_mbids") or [])
    return bool(norm(listen.get("artist_name"))) and norm(listen["artist_name"]) == norm(record.get("artist_credit"))
