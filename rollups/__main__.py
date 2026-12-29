import argparse
import json
import os
import sys
import time
from pathlib import Path

from . import archive
from .metric import iso, timestamp
from .store import Influx
from .worker import STREAM_TRAFFIC, Worker, state_db


def emit(value):
    print(json.dumps(value, sort_keys=True), flush=True)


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
    while True:
        try:
            with state_db(directory, store.prefix + "-" + environment) as db:
                worker = Worker(store, db, environment, traffic)
                now = time.time_ns() if getattr(args, "as_of", None) is None else args.as_of
                if args.command == "archive":
                    if not worker.daily or "first_hour" not in worker.checkpoint:
                        raise ValueError("archive requires an enrolled production stream")
                    emit(archive.create(store, args.destination, args.month, worker.checkpoint["first_hour"], now))
                    return
                emit(worker.tick(now, since))
                destination = os.getenv("ROLLUP_ARCHIVE_DIR")
                if worker.daily and destination and args.command == "serve":
                    enrolled = worker.checkpoint["first_hour"]
                    cursor = worker.checkpoint.get("next_archive", enrolled)
                    month = iso(cursor)[:7]
                    end = archive.midnight(archive.dates(month)[1])
                    while end <= worker.checkpoint["next_day"]:
                        emit(archive.create(store, destination, month, enrolled, now))
                        worker.save(next_archive=end)
                        month = iso(end)[:7]
                        end = archive.midnight(archive.dates(month)[1])
        except Exception as exc:
            if args.command != "serve":
                raise
            print(f"rollup tick failed: {exc}", file=sys.stderr, flush=True)
        if args.command != "serve":
            return
        time.sleep(interval)


if __name__ == "__main__":
    main()
