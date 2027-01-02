"""Portable monthly archive. Verification uses only files in the copied month directory."""
import calendar
import csv
import fcntl
import hashlib
import json
import os
import re
import tempfile
from datetime import date, timedelta
from pathlib import Path

from .metric import VERSION, iso, timestamp

COLUMNS = ("day", "producer", "observed", "affected", "unknown_outcome", "complete_hours",
           "expected_hours", "partial", "metric_version")
DEFINITIONS = Path(__file__).with_name("definitions")


def dates(month):
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month):
        raise ValueError("expected month YYYY-MM")
    start = date.fromisoformat(month + "-01")
    end = start + timedelta(days=calendar.monthrange(start.year, start.month)[1])
    return start, end


def midnight(day):
    return timestamp(day.isoformat() + "T00:00:00Z")


def archive_cursor(state):
    """Only the first export can begin partway through a month."""
    first = state["first_hour"]
    if "next_archive" not in state:
        return first
    cursor = state["next_archive"]
    if (type(cursor) is not int or not first < cursor <= state["next_day"] or
            cursor != midnight(dates(iso(cursor)[:7])[0])):
        raise ValueError("invalid archive cursor")
    return cursor


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def validate(rows, month, first, versions):
    begin, end = dates(month)
    if not begin <= first < end:
        raise ValueError("first expected date is outside the month")
    days = [(first + timedelta(days=i)).isoformat() for i in range((end - first).days)]
    if [r["day"] for r in rows] != days:
        raise ValueError("month has missing, duplicate, unordered or unexpected service days")
    result = {k: 0 for k in COLUMNS[2:7]}
    for row in rows:
        if row["producer"] != "misty" or row["metric_version"] not in versions:
            raise ValueError("unrecognized service or metric")
        values = {k: int(row[k]) for k in result}
        if (min(values.values()) < 0 or values["affected"] + values["unknown_outcome"] > values["observed"]
                or values["expected_hours"] != 24 or values["complete_hours"] > 24):
            raise ValueError("invalid daily counts")
        if row["partial"] != str(values["complete_hours"] < 24).lower():
            raise ValueError("daily coverage inconsistent with partial flag")
        for key, count in values.items():
            result[key] += count
    return result


def verify(directory):
    directory = Path(directory)
    manifest = json.loads((directory / "manifest.json").read_text())
    month = manifest["month"]
    dates(month)
    if manifest.get("format_version") != 1:
        raise ValueError("unknown archive format")
    versions = manifest["metric_versions"]
    if not versions or any(not re.fullmatch(r"[a-z0-9_.-]+", v) for v in versions):
        raise ValueError("invalid metric version in archive")
    files = {"daily.csv"} | {v + ".txt" for v in versions}
    if (set(manifest["sha256"]) != files or {p.name for p in directory.iterdir()} != files | {"manifest.json"}):
        raise ValueError("unexpected archive inventory")
    if any(sha(directory / f) != manifest["sha256"][f] for f in files):
        raise ValueError("archive checksum mismatch")
    with (directory / "daily.csv").open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != list(COLUMNS):
            raise ValueError("unexpected daily CSV columns")
        rows = list(reader)
    counts = validate(rows, month, date.fromisoformat(manifest["first_expected_day"]), versions)
    if len(rows) != manifest["row_count"] or {r["metric_version"] for r in rows} != set(versions):
        raise ValueError("archive manifest differs from daily rows")
    return dict(month=month, row_count=len(rows), **counts)


def create(store, destination, month, enrolled, as_of):
    begin, end = dates(month)
    first = max(begin, date.fromisoformat(iso(enrolled)[:10]))
    if as_of < midnight(end):
        raise ValueError("the UTC month is still open")
    if first >= end:
        raise ValueError("month precedes enrollment")
    rows = []
    for r in store.read_days(midnight(first), midnight(end)):
        day = iso(timestamp(r["time"]))[:10]
        if midnight(date.fromisoformat(day)) != timestamp(r["time"]):
            raise ValueError("daily row is not aligned to UTC midnight")
        rows.append({k: day if k == "day" else str(r[k]).lower() if k == "partial" else r[k] for k in COLUMNS})
    versions = sorted({r["metric_version"] for r in rows})
    validate(rows, month, first, {VERSION})
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    target = destination / month
    with (destination / ".archive.lock").open("a") as lock, tempfile.TemporaryDirectory(dir=destination) as tmp:
        fcntl.flock(lock, fcntl.LOCK_EX)
        stage = Path(tmp) / month
        stage.mkdir()
        with (stage / "daily.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        for version in versions:
            name = version + ".txt"
            (stage / name).write_bytes((DEFINITIONS / name).read_bytes())
        manifest = dict(format_version=1, month=month, first_expected_day=first.isoformat(), row_count=len(rows),
                        metric_versions=versions, sha256={p.name: sha(p) for p in sorted(stage.iterdir())})
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        verify(stage)
        if target.exists():
            result = verify(target)
            if json.loads((target / "manifest.json").read_text()) != manifest:
                raise ValueError(f"existing archive differs for {month}")
            return result
        for path in stage.iterdir():
            with path.open("rb") as handle:
                os.fsync(handle.fileno())
        sync_dir(stage)
        stage.rename(target)
        sync_dir(destination)
        return verify(target)


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
