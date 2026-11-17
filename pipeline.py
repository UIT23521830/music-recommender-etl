"""Run or resume the Vietnamese music pipeline, or validate an export."""

from contextlib import closing
from itertools import count
from pathlib import Path
import argparse
import json
import logging
import sys

import artists
import catalog
import export as exporter
import scan


LOG = logging.getLogger("mlhd.pipeline")


def publish(db, catalogue, people, args):
    if args.verify_batches:
        exporter.verify(db, catalogue["tracks"], catalog.candidate_artist_ids(catalogue), args.verify_batches)
    with db:
        db.execute("BEGIN")
        checked = exporter.export(db, catalogue, people, args.output_dir)
    LOG.info("Validated export at %s: %s", args.output_dir, json.dumps(checked))


def run(args):
    kinds = ("complete", "partial") if args.include_partial else ("complete",)
    with scan.run_lock():
        catalog.main()
        if args.discover_artists:
            artists.main()
        catalogue = catalog.effective_catalog()
        failed_pages = catalogue["sources"].get("artist_search", {}).get("failed_pages", [])
        if failed_pages:
            LOG.warning("Existing artist snapshot has %s missing pages. It is retained for resume compatibility.", len(failed_pages))
        people = scan.profiles()
        with closing(scan.connect()) as db:
            scan.configure_inputs(db, catalogue, people, kinds)
            scan.remove_unknown_artist_candidates(db, catalogue["tracks"])
            for batch in count(1):
                LOG.info("Scanning batch %s (up to %s ranges)", batch, args.ranges_per_batch)
                status = scan.run_scan(
                    db, people["rows"], set(catalogue["tracks"]), catalog.candidate_artist_ids(catalogue),
                    args.workers, args.ranges_per_batch, kinds, False, args.chunk_mib * 1024**2,
                )
                publish(db, catalogue, people, args)
                if all(a["finished"] for a in status["archives"] if a["kind"] in kinds):
                    LOG.info("Scan complete for: %s", ", ".join(kinds))
                    return
                if args.max_batches == batch:
                    LOG.info("Batch limit reached. Run the same command to resume from the saved checkpoints.")
                    return


def export_saved(args):
    if not (catalog.DATA / "progress.sqlite3").is_file():
        raise FileNotFoundError("No persisted scan to export. Run the scan first.")
    with scan.run_lock(), closing(scan.connect()) as db:
        catalogue = catalog.effective_catalog()
        people = catalog.read_json(catalog.DATA / "profiles-complete.json")
        scan.configure_inputs(db, catalogue, people, ())
        publish(db, catalogue, people, args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    scan_command = subcommands.add_parser("run", help="Prepare sources, scan in batches, and export")
    scan_command.add_argument("--workers", type=int, choices=range(1, 17), default=8, metavar="1-16")
    scan_command.add_argument("--chunk-mib", type=int, choices=range(8, 257), default=128, metavar="8-256")
    scan_command.add_argument("--ranges-per-batch", type=int, choices=range(1, 257), default=32, metavar="1-256")
    scan_command.add_argument("--max-batches", type=int, help="Pause after this many successful batches")
    scan_command.add_argument("--include-partial", action="store_true", help="Also scan the partial archive group")
    scan_command.add_argument("--discover-artists", action="store_true", help="Build an optional artist-search snapshot before scanning")
    scan_command.set_defaults(action=run)
    export_command = subcommands.add_parser("export", help="Rebuild the JSON files from saved rows")
    export_command.set_defaults(action=export_saved)
    check_command = subcommands.add_parser("check", help="Check file hashes, keys, and totals in an export")
    for command in (scan_command, export_command, check_command):
        command.add_argument("--output-dir", type=Path, default=catalog.OUTPUTS)
    for command in (scan_command, export_command):
        command.add_argument("--verify-batches", type=int, default=0, help="Optional MusicBrainz API enrichment budget")

    args = parser.parse_args()
    if getattr(args, "max_batches", None) is not None and args.max_batches < 1:
        parser.error("--max-batches must be positive")
    if getattr(args, "verify_batches", 0) < 0:
        parser.error("--verify-batches cannot be negative")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)

    try:
        if args.command == "check":
            print(json.dumps(exporter.check_export(args.output_dir)))
        else:
            args.action(args)
    except KeyboardInterrupt:
        LOG.warning("Interrupted. Committed ranges can be resumed.")
        return 130
    except Exception:
        LOG.exception("Pipeline failed. Fix the reported error and rerun using the same state directory.")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
