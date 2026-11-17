"""Gather MusicBrainz artist IDs to use for candidate discovery."""

import time

import requests

from catalog import DATA, USER_AGENT, read_json, require_space, write_json


API = "https://musicbrainz.org/ws/2/artist/"
QUERIES = ("country:VN AND type:person", "country:VN AND type:group", "country:VN AND -type:person AND -type:group")


def main():
    DATA.mkdir(parents=True, exist_ok=True)
    result_path = DATA / "artists-vn.json"
    if result_path.exists():
        return
    cache = DATA / "artist-pages.json"
    pages = read_json(cache) if cache.exists() else {}
    artists = {}
    failed = []
    with requests.Session() as client:
        client.headers["User-Agent"] = USER_AGENT + " (https://help.openai.com/)"
        for query in QUERIES:
            offset = 0
            while True:
                require_space()
                key = f"{query} / offset={offset}"
                if key not in pages:
                    response = None
                    for attempt in range(3):
                        try:
                            response = client.get(API, params={"query": query, "fmt": "json", "limit": 100, "offset": offset}, timeout=(12, 28))
                            response.raise_for_status()
                            payload = response.json()
                            returned = payload["artists"]
                            if payload["offset"] != offset or not isinstance(returned, list):
                                raise ValueError("Unexpected MusicBrainz page")
                            pages[key] = {
                                "url": response.url, "count": payload["count"], "rows": len(returned),
                                "artists": {row["id"]: row["name"] for row in returned if row.get("country") == "VN"},
                            }
                            write_json(cache, pages)
                            time.sleep(1.15)
                            break
                        except (requests.RequestException, ValueError, KeyError) as error:
                            print(f"Artist page {key}: {str(error)[:190]}", flush=True)
                            time.sleep(2 ** (attempt + 1))
                    if key not in pages:
                        failed.append(key)
                        break
                page = pages[key]
                artists.update(page["artists"])
                offset += page["rows"]
                print(f"Artist search {offset:,}/{page['count']:,}; {len(artists):,} unique candidate artists.", flush=True)
                if not page["rows"] or offset >= page["count"]:
                    break
    if failed:
        raise RuntimeError(f"Artist search stopped at {failed[0]}. Rerun to reuse the cached pages.")
    write_json(result_path, {
        "source": API, "artists": artists, "failed_pages": failed,
        "pages": {key: {field: value for field, value in page.items() if field != "artists"} for key, page in pages.items()},
    })
    cache.unlink(missing_ok=True)
    print(f"Compiled {len(artists):,} artist IDs; {len(failed)} queries with missing pages.", flush=True)


if __name__ == "__main__":
    main()
