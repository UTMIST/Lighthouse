#!/usr/bin/env python3
"""Test real Linux filesystem pressure and HTTP admission in a disposable pilot."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path(__file__).resolve().parent.parent
BUDGET = Path("/var/lib/influxdb3/data")


def inside():
    sys.path.insert(0, "/app")
    from events import DAY, envelope
    from server import Handler, Intake, Server, TIER_URLS

    registry = Path("/run/secrets/producer-registry")
    registry.parent.mkdir(parents=True)
    registry.write_text(json.dumps({hashlib.sha256(b"fixture").hexdigest(): {
        "producer": "quota-check", "environment": "pilot"}}))
    app = Intake()

    class Sink(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(self.server.status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args):
            pass

    sink = ThreadingHTTPServer(("127.0.0.1", 0), Sink)
    sink.status = 200
    for tier in TIER_URLS:
        TIER_URLS[tier] = f"http://127.0.0.1:{sink.server_port}/v1/logs"
    threading.Thread(target=sink.serve_forever, daemon=True).start()
    server = Server(("127.0.0.1", 0), Handler)
    server.intake = app
    threading.Thread(target=server.serve_forever, daemon=True).start()
    point = {"event_id": "quota-case", "component": "intake", "operation": "check",
             "event_name": "start", "traffic": "synthetic"}
    body = json.dumps(envelope([(time.time_ns(), point)])).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{server.server_port}/v1/logs", body,
                                  {"Content-Type": "application/json", "Authorization": "Bearer fixture"})

    def post():
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                return resp.status
        except urllib.error.HTTPError as err:
            return err.code

    # Allocate physical tmpfs pages on a real 8 MiB hard-limited filesystem.
    with (BUDGET / "fill").open("w+b") as allocation:
        allocation.write(b"x" * (6 * 1024 * 1024))
        allocation.flush()
        assert app.pressure() == "warning"
        allocation.write(b"x" * (1024 * 1024))
        allocation.flush()
        assert app.pressure() == "paused" and post() == 503
        server.intake = app = Intake()
        allocation.truncate(6 * 1024 * 1024)
        assert app.pressure() == "paused" and post() == 503
        allocation.truncate(5 * 1024 * 1024)
        assert app.pressure() == "ok"
        sink.status = 503
        assert post() == 503
        through = time.time_ns()
        pending = app.ledger.drain(through)
        assert pending["pending"] == 1
        sink.status = 200
        server.intake = app = Intake()
        app.deliver()
        assert app.ledger.drain(through)["pending"] == 0
        assert post() == 200
        assert app.ledger.db.execute("SELECT accepted_ns FROM observations").fetchone()[0] == pending["oldest_pending_ns"]
    print("8 MiB filesystem: warned at 75%, refused at 87.5%, stayed paused at 75% "
          "after restart, resumed at 62.5%. Outbox recovered a downstream 503 with original arrival.")

    # Fill the *ledger* filesystem with actual delivered rows, then age them
    # out. Never truncate the ledger, WAL or an unrelated file to resume.
    ledger = app.ledger
    stamp = time.time_ns() - DAY
    for batch in range(2000):
        keys = ledger.reserve([(stamp, dict(point, producer="quota-check", environment="pilot",
                                            event_id=f"load-{batch}-{i}")) for i in range(256)])
        for tier in TIER_URLS:
            ledger.delivered(tier, keys)
        if app.pressure() == "paused":
            break
    assert app.pressure() == "paused" and post() == 503
    ledger.clock = lambda: stamp + 7 * DAY
    for _ in range(1000):
        ledger.clean()
        if app.pressure() == "ok":
            break
    assert app.pressure() == "ok" and post() == 200
    print("64 MiB ledger: expiry and incremental reclamation resumed HTTP admission.")


if __name__ == "__main__":
    if sys.argv[1:] == ["--inside"]:
        inside()
    else:
        subprocess.run(["docker", "run", "--rm", "--network", "none",
                        "--tmpfs", "/var/lib/lighthouse:rw,size=64m",
                        "--tmpfs", "/var/lib/influxdb3/data:rw,size=8m",
                        "-v", str(ROOT / "intake") + ":/app:ro",
                        "-v", str(Path(__file__).resolve()) + ":/check.py:ro",
                        "python:3.13-alpine", "python", "-Bu", "/check.py", "--inside"], check=True)
