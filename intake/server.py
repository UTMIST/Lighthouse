"""Authenticate, normalize and durably deliver OTLP/HTTP JSON logs."""

from collections import deque
import hashlib
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from urllib import parse

from delivery import send
from events import BadInput, MAX_RECORDS, envelope, records, uint
from ledger import Ledger, OutboxCorruption

MAX_BYTES = 512 * 1024
STATE = Path("/var/lib/lighthouse")
TIER_URLS = {"raw": "http://collector:4318/v1/logs", "timeline": "http://collector:4319/v1/logs"}


class Intake:
    def __init__(self):
        self.registry = json.loads(Path("/run/secrets/producer-registry").read_text())
        self.ledger = Ledger(STATE / "intake.sqlite3")
        self.rate = int(os.getenv("LIGHTHOUSE_RECORDS_PER_MINUTE", "6000"))
        if self.rate < MAX_RECORDS:
            raise ValueError(f"intake limit must allow batches of {MAX_RECORDS}")
        self.usage = {}
        self.rate_lock = threading.Lock()
        self.export_lock = threading.Lock()
        self.last_status = None

    def pressure(self):
        used = []
        for directory in (STATE, "/var/lib/influxdb3/data"):
            data = os.statvfs(directory)
            used.append(100 * (1 - data.f_bavail / data.f_blocks))
        status = self.ledger.pressure(max(used))
        if status != self.last_status:
            print(f"Storage pressure {status} ({max(used):.1f}% used)", flush=True)
            self.last_status = status
        return status

    def authenticate(self, header):
        scheme, _, token = (header or "").partition(" ")
        if scheme.lower() == "bearer" and token:
            identity = self.registry.get(hashlib.sha256(token.encode()).hexdigest())
            if identity:
                return identity
        raise BadInput("producer credential required", 401)

    def producer(self, headers):
        credentials = headers.get_all("Authorization", [])
        if len(credentials) != 1:
            raise BadInput("one producer credential required", 401)
        identity = self.authenticate(credentials[0])
        # This is a destination assertion only. Producer and environment
        # continue to come exclusively from the credential registry.
        expected = [identity["environment"]] if identity["producer"] == "misty" else []
        if headers.get_all("X-Lighthouse-Environment", []) != expected:
            raise BadInput("producer scope mismatch", 403)
        return identity

    def admit(self, identity, count):
        key = identity["producer"], identity["environment"]
        now = time.monotonic()
        with self.rate_lock:
            usage = self.usage.setdefault(key, deque())
            while usage and usage[0][0] <= now - 60:
                usage.popleft()
            if sum(n for _, n in usage) + count > self.rate:
                raise BadInput("producer rate exceeded", 429)
            usage.append((now, count))

    def deliver(self, logs=None):
        # Persist before waiting behind a slow exporter. The drain barrier must
        # see the original arrival, including while another batch is in flight.
        started = self.ledger.clock()
        keys = self.ledger.reserve(logs) if logs is not None else None
        with self.export_lock:
            failed = False
            full = False
            corruption = None
            for tier in ("timeline", "raw"):
                try:
                    batch = self.ledger.pending(tier, keys)
                except OutboxCorruption as exc:
                    # Keep the damaged batch queued and try the other tier.
                    corruption = exc
                    continue
                if not batch:
                    continue
                full |= len(batch) == MAX_RECORDS
                payload = envelope((stamp, json.loads(fields)) for _, stamp, fields in batch)
                try:
                    send(TIER_URLS[tier], json.dumps(payload).encode())
                except (OSError, HTTPException):
                    # Preserve the failed tier for retry. Raw and timeline have
                    # separate lifetimes and neither should block the other.
                    failed = True
                    continue
                self.ledger.delivered(tier, [k for k, _, _ in batch])
            if corruption is not None:
                raise corruption
            if failed:
                raise OSError("unconfirmed storage write")
            if keys is not None:
                self.ledger.confirm(keys, started)
            return full

    def retry(self):
        while True:
            try:
                self.ledger.clean()
                self.pressure()
                if self.deliver():
                    # A full retry batch may have more behind it.
                    time.sleep(0.25)
                    continue
            except (OSError, ValueError, HTTPException, sqlite3.Error) as exc:
                print(f"Pending intake delivery will retry ({type(exc).__name__})", flush=True)
            time.sleep(5)


class Handler(BaseHTTPRequestHandler):
    # Leave access logs free of producer credentials, request bodies and URLs.
    def log_message(self, fmt, *args):
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def reply(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if code in (429, 503):
            self.send_header("Retry-After", "5")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        route = parse.urlparse(self.path)
        if route.path == "/health":
            try:
                pressure = self.server.intake.pressure()
                self.reply(200, {"storage": pressure})
            except (OSError, sqlite3.Error):
                self.reply(503, {"error": "storage unavailable"})
        elif route.path == "/internal/drain":
            try:
                values = parse.parse_qs(route.query).get("through_ns", [])
                if len(values) != 1:
                    raise BadInput("through_ns is required")
                through = uint(values[0], "through_ns")
                self.reply(200, self.server.intake.ledger.drain(through))
            except BadInput as exc:
                self.reply(exc.code, {"error": str(exc)})
            except sqlite3.Error:
                self.reply(503, {"error": "ledger unavailable"})
        else:
            self.reply(404, {"error": "unknown endpoint"})

    def do_POST(self):
        intake = self.server.intake
        try:
            if self.path != "/v1/logs":
                raise BadInput("unknown endpoint", 404)
            identity = intake.producer(self.headers)
            if self.headers.get_content_type() != "application/json" or self.headers.get("Content-Encoding", "identity") != "identity":
                raise BadInput("expected uncompressed OTLP/HTTP JSON", 415)
            sizes = self.headers.get_all("Content-Length", [])
            if len(sizes) != 1 or self.headers.get("Transfer-Encoding"):
                raise BadInput("a single Content-Length is required", 411)
            length = uint(sizes[0], "Content-Length")
            if length > MAX_BYTES:
                raise BadInput("request too large", 413)
            if intake.pressure() == "paused":
                raise BadInput("storage pressure", 503)
            logs = records(json.loads(self.rfile.read(length)), identity, time.time_ns())
            intake.admit(identity, len(logs))
            intake.deliver(logs)
            self.reply(200, {})
        except BadInput as exc:
            self.reply(exc.code, {"error": str(exc)})
        except (ValueError, UnicodeError, RecursionError):
            self.reply(400, {"error": "invalid JSON"})
        except (OSError, HTTPException, sqlite3.Error):
            self.reply(503, {"error": "delivery unavailable"})


class Server(ThreadingHTTPServer):
    # Bound request threads, including connections stalled before authentication.
    workers = threading.BoundedSemaphore(12)

    def process_request(self, sock, address):
        if not self.workers.acquire(blocking=False):
            sock.close()
            return
        try:
            super().process_request(sock, address)
        except BaseException:
            self.workers.release()
            raise

    def process_request_thread(self, sock, address):
        try:
            super().process_request_thread(sock, address)
        finally:
            self.workers.release()


if __name__ == "__main__":
    os.umask(0o077)
    server = Server(("0.0.0.0", 4318), Handler)
    server.intake = Intake()
    threading.Thread(target=server.intake.retry, daemon=True).start()
    server.serve_forever()
