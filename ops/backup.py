"""Stream a cold Lighthouse recovery point and keep two verified UTC days."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PARTS = ("core", "intake", "rollups", "definitions")
MAGIC = "LIGHTHOUSE-SHA256.json"
BACKUP_NAME = re.compile(r"lighthouse-\d{4}-\d{2}-\d{2}\.tar\Z")
CHUNK = 1024 * 1024
STREAMS = ("pilot", "staging", "production")
HOUR = 3600 * 10**9
DAY = 24 * HOUR
STREAM_TIMEOUT = 600
SERVICE_TIMEOUT = 75
LEDGER = "intake/intake.sqlite3"
DEFINITION = "definitions/misty.voice_loss.v1.txt"
WAL_INDEX_VERSION = 3007000
# SQLite can trim a reused WAL mid-frame at the current or original
# intake journal_size_limit. Check the remaining frame salts in both cases.
WAL_REUSE_LIMITS = (1024**2, 4 * 1024**2)


class DigestReader:
    def __init__(self, stream):
        self.stream = stream
        self.digest = hashlib.sha256()

    def read(self, size=CHUNK):
        block = self.stream.read(size)
        self.digest.update(block)
        return block


def stream(root, output):
    hashes = {}
    with tarfile.open(fileobj=output, mode="w|") as archive:
        for part in PARTS:
            parent = root / part
            if not parent.is_dir() or parent.is_symlink():
                raise ValueError(f"missing snapshot directory: {part}")
            for path in sorted(parent.rglob("*")):
                if path.is_symlink() or not (path.is_file() or path.is_dir()):
                    raise ValueError(f"unexpected snapshot entry in {part}")
                if path.is_dir():
                    continue
                name = path.relative_to(root).as_posix()
                info = tarfile.TarInfo(name)
                info.size = path.stat().st_size
                info.mode = 0o600
                with path.open("rb") as fp:
                    reader = DigestReader(fp)
                    archive.addfile(info, reader)
                    hashes[name] = reader.digest.hexdigest()
        require_files(hashes)
        payload = json.dumps(hashes, sort_keys=True).encode()
        info = tarfile.TarInfo(MAGIC)
        info.size = len(payload)
        archive.addfile(info, io.BytesIO(payload))


def require_files(hashes):
    required = ("core/lighthouse/", "intake/", "definitions/")
    if any(not any(k.startswith(p) for k in hashes) for p in required):
        raise ValueError("snapshot lacks the Core node, intake ledger or metric definitions")


def copy_member(archive, name, destination):
    with archive.extractfile(name) as source, destination.open("xb") as target:
        shutil.copyfileobj(source, target, CHUNK)


def check_wal(db, path, archive, names):
    # SQLite stops replay at the first bad frame, even on a nominally
    # successful open. Check the recovered commit against the cold WAL.
    busy, frames, copied = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
    if busy or frames < 0 or frames != copied:
        raise ValueError("incomplete intake ledger WAL recovery")
    if LEDGER + "-shm" in names:
        # SQLite's wal-index header records iVersion and mxFrame in the
        # source machine's byte order. Never install this transient index.
        with archive.extractfile(LEDGER + "-shm") as source:
            header = source.read(100)
        order = "little" if int.from_bytes(header[:4], "little") == WAL_INDEX_VERSION else "big"
        if (len(header) != 100 or int.from_bytes(header[:4], order) != WAL_INDEX_VERSION or
                header[12] != 1 or header[:48] != header[48:96]):
            raise ValueError("invalid intake ledger WAL index")
        indexed = int.from_bytes(header[16:20], order)
        if indexed != frames:
            # Persistent-WAL builds can truncate the WAL on clean close and
            # leave both index headers intact. Require every frame to have
            # reached the main database (nBackfill) and its page count to match.
            if (frames or path.stat().st_size or indexed != int.from_bytes(header[96:100], order) or
                    db.execute("PRAGMA page_count").fetchone()[0] != int.from_bytes(header[20:24], order)):
                raise ValueError("intake ledger WAL disagrees with its cold index")
    if path.stat().st_size:
        page_size, = db.execute("PRAGMA page_size").fetchone()
        frame_size = 24 + page_size
        end = 32 + frames * frame_size
        size = path.stat().st_size
        if not frames or end > size:
            raise ValueError("unreadable intake ledger WAL")
        if LEDGER + "-shm" in names:
            # Equal frame counts can belong to different commits. SQLite
            # copies the salts verbatim, but stores the final frame's two
            # big-endian checksums in the index machine's native byte order.
            with path.open("rb") as wal:
                wal.seek(end - frame_size + 8)
                commit = wal.read(16)
            checksum = b"".join(int.from_bytes(header[i:i + 4], order).to_bytes(4, "big") for i in (24, 28))
            if commit != header[32:40] + checksum:
                raise ValueError("intake ledger WAL commit disagrees with its cold index")
        if end < size:
            if (size - end) % frame_size and size not in WAL_REUSE_LIMITS:
                raise ValueError("truncated intake ledger WAL tail")
            # A reused WAL can retain frames from older generations. One
            # damaged frame can also end SQLite recovery before later commits.
            # Check the salt of every remaining frame, even without an index.
            with path.open("rb") as wal:
                wal.seek(16)
                salt = wal.read(8)
                for offset in range(end, size, frame_size):
                    wal.seek(offset + 8)
                    tail = wal.read(8)
                    if len(tail) != 8 or tail == salt:
                        raise ValueError("incomplete intake ledger WAL tail")


def pending_fields(pending, accepted, identity, *, compact):
    # Only the receiver has the full checkout. The cold stream container
    # mounts this script alone and never opens the source ledger.
    from intake.events import (RAW_INTS, RAW_TEXT, TAGS, TEXT, TIMELINE_INTS, BadInput,
                               observation_identity, scalar, timeline_eligible, validate_traffic)

    if pending is None:
        return None
    try:
        fields = json.loads(pending)
    except (ValueError, RecursionError) as exc:
        raise ValueError("invalid intake ledger outbox JSON") from exc
    required = set(TAGS) | {"component", "operation", "event_name", "traffic"}
    if (not isinstance(fields, dict) or type(fields.get("accepted_ns")) is not int or
            fields.pop("accepted_ns") != accepted or not required <= fields.keys()):
        raise ValueError("invalid intake ledger outbox record")
    allowed = set(TAGS) | TEXT | TIMELINE_INTS
    if not compact:
        allowed |= RAW_INTS | RAW_TEXT
    if fields.keys() - allowed:
        raise ValueError("invalid intake ledger outbox fields")
    try:
        for key, value in fields.items():
            field = "intValue" if type(value) is int else "stringValue"
            scalar(key, {field: value})
        validate_traffic(fields, fields["traffic"])
    except BadInput as exc:
        raise ValueError("invalid intake ledger outbox value") from exc
    if compact and not timeline_eligible(fields):
        raise ValueError("ineligible intake ledger outbox timeline record")
    if observation_identity(fields) != identity:
        raise ValueError("intake ledger outbox identity mismatch")
    return fields


def check_observations(db):
    from intake.events import (MAX_SOURCE_LEAD, RAW_INTS, RAW_TEXT, RAW_WINDOW, TIMELINE_WINDOW,
                               observation_digest, timeline_digest)

    raw_only = RAW_INTS | RAW_TEXT
    columns = {r[1]: r[5] for r in db.execute("PRAGMA table_info(observations)")}
    paused = db.execute("SELECT paused FROM pressure LIMIT 2").fetchall()
    if columns.get("identity") != 1 or paused not in ([(0,)], [(1,)]):
        raise ValueError("invalid intake ledger state")
    # Seven- and eight-column ledgers predate the compact checksum.
    invalid = """typeof(identity)!='blob' OR length(identity)!=32
        OR typeof(digest)!='blob' OR length(digest)!=32
        OR typeof(source_ns)!='integer' OR typeof(accepted_ns)!='integer'
        OR source_ns<0 OR accepted_ns<0 OR source_ns-accepted_ns>?
        OR source_ns<=accepted_ns-? OR (raw IS NOT NULL AND source_ns<=accepted_ns-?)
        OR missed NOT IN (0,1) OR missed IS NULL OR (missed=1 AND timeline IS NOT NULL)
        OR (raw IS NOT NULL AND typeof(raw)!='text')
        OR (timeline IS NOT NULL AND typeof(timeline)!='text')"""
    if "timeline_required" in columns:
        invalid += " OR timeline_required NOT IN (0,1) OR (timeline_required=0 AND timeline IS NOT NULL)"
    checksum = "timeline_digest" if "timeline_digest" in columns else "X''"
    if "timeline_digest" in columns:
        invalid += " OR (timeline IS NULL AND timeline_digest IS NOT NULL AND timeline_digest!=X'')"
    # Pending deliveries can expire between reservation and the cold backup.
    if db.execute(f"SELECT 1 FROM observations WHERE {invalid} LIMIT 1",
                  (MAX_SOURCE_LEAD, TIMELINE_WINDOW, RAW_WINDOW)).fetchone():
        raise ValueError("invalid intake ledger observation")
    # SQLite integrity_check cannot detect an unreadable pending delivery.
    for identity, digest, stamp, accepted, raw, timeline, saved in db.execute(f"""
            SELECT identity,digest,source_ns,accepted_ns,raw,timeline,{checksum} FROM observations
            WHERE raw IS NOT NULL OR timeline IS NOT NULL"""):
        full = pending_fields(raw, accepted, identity, compact=False)
        compact = pending_fields(timeline, accepted, identity, compact=True)
        if compact is not None and saved != b"" and saved != timeline_digest(stamp, timeline):
            raise ValueError("intake ledger outbox timeline digest mismatch")
        # Both ledger versions hash the original observation before adding
        # accepted_ns. A compact payload alone cannot reproduce that digest.
        if full is not None:
            if observation_digest(stamp, full) != digest:
                raise ValueError("intake ledger outbox digest mismatch")
            if compact is not None and compact != {k: v for k, v in full.items() if k not in raw_only}:
                raise ValueError("intake ledger outbox tiers disagree")


def check_ledger(archive, names, directory, scratch):
    if LEDGER not in names:
        raise ValueError("missing intake ledger")
    wal = LEDGER + "-wal"
    if LEDGER + "-journal" in names or (LEDGER + "-shm" in names and wal not in names):
        raise ValueError("unexpected intake ledger journal or missing WAL")
    size = archive.getmember(LEDGER).size
    wal_size = archive.getmember(wal).size if wal in names else 0
    # During recovery the private copy can grow by at most the WAL payload.
    if not size or size + 2 * wal_size > scratch:
        raise ValueError("invalid intake ledger size or insufficient verification space")
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        path = Path(tmp) / "intake.sqlite3"
        copy_member(archive, LEDGER, path)
        if wal in names:
            copy_member(archive, wal, Path(tmp) / "intake.sqlite3-wal")
        try:
            with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True)) as db:
                # Exclusive locking rebuilds the index in memory. Immutable
                # mode would silently ignore committed WAL-only changes.
                db.execute("PRAGMA locking_mode=EXCLUSIVE")
                if db.execute("PRAGMA journal_mode").fetchone() != ("wal",):
                    raise ValueError("unexpected intake ledger journal mode")
                if wal in names:
                    check_wal(db, Path(tmp) / "intake.sqlite3-wal", archive, names)
                if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ValueError("intake ledger integrity check failed")
                check_observations(db)
        except sqlite3.Error as exc:
            raise ValueError("unreadable intake ledger") from exc


def check_cursor(db):
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ValueError("cursor integrity check failed")
    state = dict(db.execute("SELECT key,ns FROM progress"))
    first, hour, day = (state.get(k) for k in ("first_hour", "next_hour", "next_day"))
    if (any(type(n) is not int or n < 0 for n in (first, hour, day)) or
            first % HOUR or hour % HOUR or day % DAY or hour < first or not first // DAY * DAY <= day <= hour):
        raise ValueError("inconsistent enrollment cursor")
    # Late IDs were added after trace and revision history. A failed first
    # scan may create empty tables before committing their counts.
    history = {"trace_count", "head_count"} & state.keys()
    if (history or "late_count" in state) and (len(history) != 2 or "evidence_count" not in state):
        raise ValueError("incomplete cursor history checkpoint")
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for table, key in (("evidence", "evidence_count"), ("trace_refs", "trace_count"),
                       ("hourly_heads", "head_count"), ("late_ids", "late_count")):
        if key not in state and table not in tables:
            continue
        expected = state.get(key, 0)
        if (type(expected) is not int or table not in tables or
                db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] != expected):
            raise ValueError(f"cursor {table} count mismatch")
    if "evidence_count" in state:
        if db.execute("""SELECT 1 FROM evidence WHERE
                typeof(fingerprint)!='blob' OR length(fingerprint)!=32
                OR typeof(hour)!='integer' OR hour<0 OR hour%?!=0
                OR (owner IS NOT NULL AND (typeof(owner)!='blob' OR length(owner)!=32)) LIMIT 1""",
                      (HOUR,)).fetchone():
            raise ValueError("invalid cursor evidence")
    if history:
        if db.execute("""SELECT 1 FROM trace_refs WHERE
                typeof(trace)!='blob' OR length(trace)!=32 OR typeof(ref)!='blob' OR length(ref)!=32
                OR typeof(accepted_ns)!='integer' OR accepted_ns<0
                OR typeof(hour)!='integer' OR hour<0 OR hour%?!=0 LIMIT 1""", (HOUR,)).fetchone():
            raise ValueError("invalid cursor trace association")
        if db.execute("""SELECT 1 FROM hourly_heads WHERE
                typeof(hour)!='integer' OR hour<0 OR hour%?!=0
                OR typeof(revision)!='integer' OR revision<=0
                OR typeof(digest)!='blob' OR length(digest)!=32 LIMIT 1""", (HOUR,)).fetchone():
            raise ValueError("invalid cursor hourly revision")
    if "late_count" in state:
        if db.execute("""SELECT 1 FROM late_ids WHERE
                typeof(hour)!='integer' OR hour<? OR hour%?!=0
                OR typeof(event)!='blob' OR length(event)!=32 LIMIT 1""", (first, HOUR)).fetchone():
            raise ValueError("invalid cursor late receipt")
    return {"first_hour": first, "next_hour": hour, "next_day": day}


def check_candidate(path, stream, scratch):
    """Check the cold ledger, enrolled cursor and definition before rotating."""
    if stream not in STREAMS:
        raise ValueError("unknown enrollment")
    name = f"rollups/lighthouse-{stream}.sqlite"
    with tarfile.open(path, "r:") as archive:
        names = set(archive.getnames())
        expected = (ROOT / "rollups" / DEFINITION).read_bytes()
        if not expected or DEFINITION not in names or archive.getmember(DEFINITION).size != len(expected):
            raise ValueError("missing or invalid metric definition")
        with archive.extractfile(DEFINITION) as source:
            if source.read() != expected:
                raise ValueError("metric definition differs from receiver")
        if name not in names:
            raise ValueError(f"missing {stream} cursor")
        if any(n.startswith(name + "-") for n in names):
            raise ValueError("unexpected SQLite journal in cold cursor snapshot")
        size = archive.getmember(name).size
        if not 0 < size <= scratch:
            raise ValueError("invalid cursor size or insufficient verification space")
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            cursor = Path(tmp) / "cursor.sqlite"
            copy_member(archive, name, cursor)
            try:
                with closing(sqlite3.connect(cursor.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
                    progress = check_cursor(db)
            except sqlite3.Error as exc:
                raise ValueError("unreadable enrollment cursor") from exc
        check_ledger(archive, names, path.parent, scratch)
    return progress


def inspect(path, output=None):
    hashes = {}
    manifest = None
    with path.open("rb") as fp:
        if fp.seek(0, os.SEEK_END) < 1024 or fp.seek(-1024, os.SEEK_END) < 0 or fp.read() != bytes(1024):
            raise ValueError("incomplete end of archive")
    with tarfile.open(path, "r:") as archive:
        for member in archive:
            name = member.name
            if not member.isfile() or name in hashes or manifest is not None:
                raise ValueError("unexpected archive entry")
            with archive.extractfile(member) as source:
                if name == MAGIC:
                    if member.size > 64 * 1024 * 1024:
                        raise ValueError("manifest is too large")
                    manifest = json.load(source)
                    continue
                parts = PurePosixPath(name).parts
                if len(parts) < 2 or parts[0] not in PARTS or ".." in parts or PurePosixPath(name).as_posix() != name:
                    raise ValueError("unexpected archive path")
                reader = DigestReader(source)
                if output:
                    target = output / name
                    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                    with target.open("xb") as dst:
                        shutil.copyfileobj(reader, dst, CHUNK)
                else:
                    while reader.read():
                        pass
                hashes[name] = reader.digest.hexdigest()
    require_files(hashes)
    if hashes != manifest:
        raise ValueError("recovery point checksum mismatch")
    return len(hashes)


@contextmanager
def exclusive(path):
    with path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def fsync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def receive(directory, budget, source, day, stream):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with exclusive(directory / ".lighthouse-backup.lock"):
        # A candidate belongs to this one receiver. A crash may leave it behind.
        candidate = directory / ".lighthouse-candidate.tar"
        with candidate.open("wb") as dst:
            existing = sum(p.stat().st_size for p in directory.iterdir() if p.is_file() and p != candidate)
            available = min(budget - existing, shutil.disk_usage(directory).free)
            try:
                for block in iter(lambda: source.read(CHUNK), b""):
                    available -= len(block)
                    if available < 0:
                        raise ValueError("candidate exceeds available backup budget")
                    dst.write(block)
                dst.flush()
                os.fsync(dst.fileno())
            except BaseException:
                candidate.unlink(missing_ok=True)
                raise
        try:
            count = inspect(candidate)
            progress = check_candidate(candidate, stream, available)
            final = directory / ("lighthouse-" + day + ".tar")
            candidate.replace(final)
            fsync_directory(directory)
        finally:
            candidate.unlink(missing_ok=True)
        points = sorted(p for p in directory.iterdir() if BACKUP_NAME.fullmatch(p.name))
        for old in points[:-2]:
            old.unlink()
        fsync_directory(directory)
        return {"latest": final.name, "verified_files": count, "bytes": final.stat().st_size,
                "stream": stream, "progress": progress}


def restore(archive, destination):
    if destination.exists() or destination.is_symlink():
        raise ValueError("choose a new recovery directory")
    with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
        target = Path(staging) / "verified"
        target.mkdir(mode=0o700)
        for part in PARTS:
            (target / part).mkdir(mode=0o700)
        count = inspect(archive, target)
        # Match verification. Let SQLite rebuild its machine-local WAL index
        # from the restored database and WAL on the first writable open.
        index = target / (LEDGER + "-shm")
        if index.exists():
            index.unlink()
            count -= 1
        # Core's pinned image runs as uid 1500. Restore into a private staging tree.
        if sys.platform.startswith("linux") and os.geteuid() == 0:
            core = target / "core"
            for path in [core, *core.rglob("*")]:
                os.chown(path, 1500, 1500)
        target.rename(destination)
    return {"restored_files": count, "directory": str(destination)}


def snapshot():
    files = ["compose.yaml", "compose.rollups.yaml", "compose.backup.yaml"]
    if os.getenv("LIGHTHOUSE_HOST_FILE"):
        files.append(os.environ["LIGHTHOUSE_HOST_FILE"])
    compose = ["docker", "compose", *(arg for file in files for arg in ("-f", str(ROOT / file))), "--profile", "*"]
    state = ROOT / ".lighthouse"
    state.mkdir(mode=0o700, exist_ok=True)
    with exclusive(state / ".backup.lock"):
        names = subprocess.check_output([*compose, "ps", "--services", "--status", "running"],
                                        text=True, timeout=30).split()
        order = ("rollup-production", "rollup-staging", "rollup-pilot", "intake", "collector", "influx-writer", "influxdb")
        running = [s for s in order if s in names]
        if "influxdb" not in running:
            raise RuntimeError("expected a running Lighthouse Core")
        stopped = []
        try:
            for service in running:
                stopped.append(service)
                subprocess.run([*compose, "stop", "-t", "45", service], check=True, stdout=sys.stderr,
                               timeout=SERVICE_TIMEOUT)
            subprocess.run([*compose, "run", "--rm", "-T", "--no-deps", "backup-stream"],
                           check=True, timeout=STREAM_TIMEOUT)
        finally:
            failed = []
            for service in reversed(stopped):
                try:
                    result = subprocess.run([*compose, "start", service], stdout=sys.stderr,
                                            timeout=SERVICE_TIMEOUT)
                    if result.returncode:
                        failed.append(service)
                except (OSError, subprocess.TimeoutExpired):
                    failed.append(service)
            if failed:
                raise RuntimeError("restart required for: " + ", ".join(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("source", help="quiesce this Compose project, stream backup to stdout, then restart")
    actions.add_parser("stream", help="inside the read-only backup container")
    dest = actions.add_parser("receive", help="run on the budgeted local NVIDIA filesystem")
    dest.add_argument("directory", type=Path)
    dest.add_argument("--budget-bytes", type=int, required=True)
    dest.add_argument("--stream", choices=STREAMS, required=True, help="required enrolled rollup cursor")
    verify = actions.add_parser("verify")
    verify.add_argument("archive", type=Path)
    recover = actions.add_parser("restore")
    recover.add_argument("archive", type=Path)
    recover.add_argument("destination", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if args.action == "source":
        # A broken SSH session must still reach the local restart loop.
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        snapshot()
    elif args.action == "stream":
        # Terminate a blocked tar writer even if the Docker client disappears.
        signal.alarm(STREAM_TIMEOUT - 30)
        stream(Path("/snapshot"), sys.stdout.buffer)
    elif args.action == "receive":
        print(json.dumps(receive(args.directory, args.budget_bytes, sys.stdin.buffer,
                                 datetime.now(timezone.utc).date().isoformat(), args.stream)))
    elif args.action == "verify":
        print(json.dumps({"verified_files": inspect(args.archive)}))
    else:
        print(json.dumps(restore(args.archive, args.destination)))


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    main()
