"""Check Misty relay batches against intake, restart and staging evidence rules."""

from contextlib import closing, contextmanager
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Lock, Thread
import time
from urllib.parse import parse_qs, urlsplit

# Misty supplies sanitized OTLP/JSON batches over stdin. The isolated
# interpreter loads Lighthouse code from this checkout only.
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "intake"), str(ROOT)]
from events import timeline_eligible  # noqa: E402
from ledger import Ledger  # noqa: E402
from rollups.metric import iso, timestamp  # noqa: E402
from rollups.test_rollups import MemoryStore  # noqa: E402
from rollups.worker import Worker, state_db  # noqa: E402
from server import Handler, Intake, Server, TIER_URLS  # noqa: E402
import store  # noqa: E402


class Core(BaseHTTPRequestHandler):
    """Confirm raw writes while returning HTTP 200 in place of a timeline commit."""

    def log_message(self, *args):
        pass

    def do_POST(self):
        target = urlsplit(self.path)
        params = parse_qs(target.query)
        assert target.path == "/api/v3/write_lp"
        assert params["accept_partial"] == ["false"]
        assert params["precision"] == ["nanosecond"]
        assert self.headers["Authorization"] == "Bearer internal"
        tier = params["db"][0].removeprefix("lighthouse_")
        points = self.rfile.read(int(self.headers["Content-Length"])).splitlines()
        if self.server.failed and tier == "timeline":
            self.send_response(200)
            self.end_headers()
            return
        self.server.points[tier].extend(points)
        self.send_response(204)
        self.end_headers()


class Fixture(Intake):
    def __init__(self, path):
        self.registry = {
            hashlib.sha256(b"fixture").hexdigest(): {
                "producer": "misty",
                "environment": "staging",
            }
        }
        self.ledger = Ledger(path)
        self.export_lock = Lock()
        self.rate_lock = Lock()
        self.rate = 6000
        self.usage = {}

    def pressure(self):
        return "ok"


@contextmanager
def serve(handler, server=ThreadingHTTPServer):
    with server(("127.0.0.1", 0), handler) as instance:
        thread = Thread(target=instance.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield instance
        finally:
            instance.shutdown()
            thread.join()


def post(intake, body, environment="staging"):
    with closing(HTTPConnection("127.0.0.1", intake.server_port, timeout=5)) as conn:
        conn.request(
            "POST",
            "/v1/logs",
            body,
            {
                "Content-Type": "application/json",
                "X-Lighthouse-Environment": environment,
                "Authorization": "Bearer fixture",
            },
        )
        with conn.getresponse() as reply:
            reply.read()
            return reply.status


def exercise(directory, bodies, intake, core):
    path = directory / "outbox.sqlite"
    core.points = {"timeline": [], "raw": []}
    core.failed = True
    intake.intake = Fixture(path)
    with closing(intake.intake.ledger.db):
        assert post(intake, bodies[0], "production") == 403
        assert not intake.intake.usage
        for body in bodies:
            assert post(intake, body) == 503
        assert len(core.points["raw"]) == 9 and not core.points["timeline"]
        ledger = intake.intake.ledger
        barrier = ledger.drain(time.time_ns())
        assert barrier["pending"] == 9 and not ledger.pending("raw")

    intake.intake = Fixture(path)
    with closing(intake.intake.ledger.db):
        ledger = intake.intake.ledger
        assert ledger.drain(time.time_ns()) == barrier
        rows = [
            dict(json.loads(data), time=iso(ns))
            for _, ns, data in ledger.pending("timeline")
        ]
        core.failed = False
        intake.intake.deliver()
        assert ledger.drain(time.time_ns())["pending"] == 0
        for body in bodies:
            assert post(intake, body) == 200
        for points in core.points.values():
            assert len(points) == len(rows) == 9
            for row in rows:
                (point,) = (p for p in points if row["event_id"].encode() in p)
                assert f"accepted_ns={row['accepted_ns']}i".encode() in point
                assert b"producer=misty,environment=staging," in point
        assert any(r["event_name"] == "link.send_acknowledged" for r in rows)

    (start,) = (r for r in rows if r["event_name"] == "capture.started")
    backend = MemoryStore()
    backend.events = rows
    with state_db(directory, "staging") as state:
        worker = Worker(backend, state, "staging", "synthetic")
        worker.tick(time.time_ns(), since=timestamp(start["time"]))
        worker.tick(time.time_ns())
    (total,) = (
        row
        for row in backend.tables["workload_hours"].values()
        if row["kind"] == "total" and row["observed"]
    )
    assert (total["observed"], total["affected"], total["unknown_outcome"]) == (1, 1, 0)
    assert total["coverage_complete"] is False
    assert "service_days" not in backend.tables

    # The producer includes a reference only on capture.started. A valid
    # drain cannot disprove a previous loss if that trace-only event vanishes.
    (loss,) = (r for r in rows if r["event_name"] == "capture.voice_lost")
    assert loss["trace_id"] == start["trace_id"] and "support_ref" not in loss
    backend.events = [r for r in rows if r is not loss]
    with state_db(directory, "staging") as state:
        worker = Worker(backend, state, "staging", "synthetic")
        try:
            worker.tick(time.time_ns())
        except RuntimeError as error:
            assert "missing retained timeline evidence" in str(error)
        else:
            raise AssertionError("Lost outcome accepted after a worker restart")
        backend.events = rows
        worker.tick(time.time_ns())
    assert [
        row
        for row in backend.tables["workload_hours"].values()
        if row["kind"] == "total" and row["observed"]
    ] == [total]


if __name__ == "__main__":
    assert Path(store.__file__).resolve() == ROOT / "intake/store.py"
    for name in sys.argv[1:]:
        assert timeline_eligible({"producer": "misty", "event_name": name}), name
    assert timeline_eligible(
        {"producer": "misty", "event_name": "admitted", "dropped_before": 1}
    )
    with (
        TemporaryDirectory() as folder,
        serve(Core) as core,
        serve(store.Handler) as writer,
        serve(Handler, Server) as intake,
    ):
        # Bypass only the synchronous internal Collector in the offline fixture.
        store.CORE = f"http://127.0.0.1:{core.server_port}"
        writer.token = "internal"
        for tier in TIER_URLS:
            TIER_URLS[tier] = f"http://127.0.0.1:{writer.server_port}/{tier}/v1/logs"
        exercise(Path(folder), sys.stdin.buffer.read().splitlines(), intake, core)
