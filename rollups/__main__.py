import argparse
import json
import os
import sys
import threading
import time
from pathlib import Path

from . import archive
from .metric import iso, timestamp
from .store import Influx
from .worker import STREAM_TRAFFIC, Worker, state_db


def emit(value):
    print(json.dumps(value, sort_keys=True), flush=True)


def export_pending(store, directory, destination, now):
    """Keep network filesystem I/O outside the rollup lock and correction loop."""
    name = store.prefix + "-production"
    try:
        if os.getenv("ROLLUP_ARCHIVE_CONFIGURED") != "yes" or destination != "/archive":
            raise ValueError("automatic archive requires an explicit host mount at /archive")
        while True:
            with state_db(directory, name) as db:
                state = Worker(store, db, "production", "live").checkpoint
                enrolled = state["first_hour"]
                cursor = state.get("next_archive", enrolled)
                month = iso(cursor)[:7]
                end = archive.midnight(archive.dates(month)[1])
                if end > state["next_day"]:
                    return
            marker = Path(destination) / ".lighthouse-archive"
            if marker.is_symlink() or not marker.is_file():
                raise ValueError("off-site archive marker missing")
            emit(archive.create(store, destination, month, enrolled, now))
            if not marker.is_file() or marker.is_symlink():
                raise ValueError("off-site archive marker disappeared")
            with state_db(directory, name) as db:
                worker = Worker(store, db, "production", "live")
                if (worker.checkpoint["first_hour"] != enrolled or
                        worker.checkpoint.get("next_archive", enrolled) != cursor or
                        worker.checkpoint["next_day"] < end):
                    raise ValueError("archive checkpoint changed during export")
                worker.save(next_archive=end)
    except Exception as exc:
        print(f"monthly archive failed: {exc}", file=sys.stderr, flush=True)


def main():
    parser = argparse.ArgumentParser(description="Misty hourly, daily and portable monthly statistics")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    tick = commands.add_parser("tick")
    tick.add_argument("--as-of", type=timestamp, help="fixed UTC clock for a disposable database")
    export = commands.add_parser("archive")
    export.add_argument("month")
    export.add_argument("destination", type=Path)
    check = commands.add_parser("verify")
    check.add_argument("directory", type=Path)
    args = parser.parse_args()
    if args.command == "verify":
        emit(archive.verify(args.directory))
        return
    environment = os.getenv("ROLLUP_STREAM", "pilot")
    if environment not in STREAM_TRAFFIC:
        raise ValueError("ROLLUP_STREAM must be one of " + ", ".join(STREAM_TRAFFIC))
    traffic = STREAM_TRAFFIC[environment]
    store = Influx()
    since = os.getenv("ROLLUP_SINCE_UTC")
    since = timestamp(since) if since else None
    directory = os.getenv("ROLLUP_STATE_DIR", "/state")
    interval = int(os.getenv("ROLLUP_INTERVAL_SECONDS", "900"))
    if interval < 1:
        raise ValueError("interval must be positive")
    if getattr(args, "as_of", None) is not None and store.prefix == "lighthouse":
        raise ValueError("fixed clocks require disposable databases under a separate prefix")
    exporter = None
    while True:
        try:
            with state_db(directory, store.prefix + "-" + environment) as db:
                worker = Worker(store, db, environment, traffic)
                now = time.time_ns() if getattr(args, "as_of", None) is None else args.as_of
                if args.command != "archive":
                    emit(worker.tick(now, since))
            if args.command == "archive":
                if not worker.daily or "first_hour" not in worker.checkpoint:
                    raise ValueError("archive requires an enrolled production stream")
                emit(archive.create(store, args.destination, args.month, worker.checkpoint["first_hour"], now))
                return
            destination = os.getenv("ROLLUP_ARCHIVE_DIR")
            if worker.daily and destination and args.command == "serve" and (not exporter or not exporter.is_alive()):
                exporter = threading.Thread(target=export_pending, args=(store, directory, destination, now), daemon=True)
                exporter.start()
        except Exception as exc:
            if args.command != "serve":
                raise
            print(f"rollup tick failed: {exc}", file=sys.stderr, flush=True)
        if args.command != "serve":
            return
        time.sleep(interval)


if __name__ == "__main__":
    main()
