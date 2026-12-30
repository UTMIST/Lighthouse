"""Stream a cold Lighthouse recovery point and keep two verified UTC days."""
import argparse
from contextlib import contextmanager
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


def check_cursor(path, stream, scratch):
    """Check the cold per-stream checkpoint in the candidate before rotating."""
    if stream not in STREAMS:
        raise ValueError("unknown enrollment")
    name = f"rollups/lighthouse-{stream}.sqlite"
    with tarfile.open(path, "r:") as archive:
        names = set(archive.getnames())
        if not {"intake/intake.sqlite3", "definitions/misty.voice_loss.v1.txt"} <= names:
            raise ValueError("missing intake ledger or metric definition")
        if name not in names:
            raise ValueError(f"missing {stream} cursor")
        if any(n.startswith(name + "-") for n in names):
            raise ValueError("unexpected SQLite journal in cold cursor snapshot")
        size = archive.getmember(name).size
        if not 0 < size <= min(CHUNK, scratch):
            raise ValueError("invalid cursor size or insufficient verification space")
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            cursor = Path(tmp) / "cursor.sqlite"
            with archive.extractfile(name) as source:
                cursor.write_bytes(source.read())
            try:
                db = sqlite3.connect(cursor.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
                try:
                    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                        raise ValueError("cursor integrity check failed")
                    state = dict(db.execute("SELECT key,ns FROM progress"))
                finally:
                    db.close()
            except sqlite3.Error as exc:
                raise ValueError("unreadable enrollment cursor") from exc
    first, hour, day = (state.get(k) for k in ("first_hour", "next_hour", "next_day"))
    if (any(type(n) is not int or n < 0 for n in (first, hour, day)) or
            first % HOUR or hour % HOUR or day % DAY or hour < first or not first // DAY * DAY <= day <= hour):
        raise ValueError("inconsistent enrollment cursor")
    return {"first_hour": first, "next_hour": hour, "next_day": day}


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
            progress = check_cursor(candidate, stream, available)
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
    main()
