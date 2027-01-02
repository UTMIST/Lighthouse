"""Replay the relay's sanitized batches through disposable native Lighthouse processes."""

from contextlib import ExitStack, closing, contextmanager
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "intake"), str(ROOT)]
from pilot.misty_ingest import Fixture, post, serve  # noqa: E402
from rollups.metric import timestamp  # noqa: E402
from rollups.store import Influx  # noqa: E402
from rollups.worker import Worker, state_db  # noqa: E402
from server import Handler, Server, TIER_URLS  # noqa: E402
import store  # noqa: E402

HOST = "127.0.0.1"


def address():
    with socket.socket() as sock:
        sock.bind((HOST, 0))
        return f"{HOST}:{sock.getsockname()[1]}"


@contextmanager
def running(directory, command, endpoints):
    # Core can print its initial configuration. Never stream credentials to CI.
    child = subprocess.Popen(
        command,
        cwd=directory,
        env={"HOME": str(directory)},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for endpoint in endpoints:
            port = int(endpoint.split(":")[1])
            for _ in range(200):
                try:
                    with socket.create_connection((HOST, port), timeout=0.1):
                        break
                except OSError:
                    if child.poll() is not None:
                        raise RuntimeError(
                            f"{command[0]} exited during startup"
                        ) from None
                    time.sleep(0.05)
            else:
                raise TimeoutError(f"{command[0]} did not start")
        yield
    finally:
        child.terminate()
        try:
            child.wait(10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def start_core(stack, directory, binary, intake):
    bind = address()
    token = "apiv3_" + secrets.token_urlsafe(48)
    admin = directory / "admin.json"
    admin.write_text(json.dumps({"name": "_admin", "token": token}))
    token_file = directory / "rollup-token"
    token_file.write_text(token)
    stack.enter_context(
        running(
            directory,
            [
                binary,
                "serve",
                "--node-id=lighthouse-check",
                "--object-store=memory",
                "--disable-package-management",
                "--admin-token-file",
                admin,
                "--http-bind",
                bind,
            ],
            [bind],
        )
    )
    store.CORE = "http://" + bind
    os.environ.update(
        INFLUX_URL=store.CORE,
        INFLUX_TOKEN_FILE=str(token_file),
        INTAKE_URL=f"http://{HOST}:{intake.server_port}",
    )
    db = Influx()
    for tier in ("raw", "timeline", "hourly", "daily"):
        data = json.dumps({"db": "lighthouse_" + tier}).encode()
        db.request("/api/v3/configure/database", data, "application/json")
    return db


def start_collector(stack, directory, binary, writer):
    config = (ROOT / "collector/config.yaml").read_text()
    writer_address = f"{HOST}:{writer.server_port}"
    assert config.count("influx-writer:8080") == 2
    config = config.replace("influx-writer:8080", writer_address)
    listeners = []
    for tier, port in (("raw", 4318), ("timeline", 4319)):
        bind = address()
        listeners.append(bind)
        config = config.replace(f"0.0.0.0:{port}", bind)
        TIER_URLS[tier] = f"http://{bind}/v1/logs"
    assert "0.0.0.0" not in config
    path = directory / "collector.yaml"
    path.write_text(config)
    command = [binary, "--config", path, "--set=service.telemetry.metrics.level=none"]
    stack.enter_context(running(directory, command, listeners))


def check(directory, intake, writer, db, bodies):
    path = directory / "ledger.sqlite"
    writer.token = "unprovisioned"
    intake.intake = Fixture(path)
    with closing(intake.intake.ledger.db):
        assert post(intake, bodies[0]) == 503
        ledger = intake.intake.ledger
        pending = ledger.pending("timeline")
        assert pending and len(pending) == len(ledger.pending("raw"))
        arrivals = [json.loads(data) for _, _, data in pending]
        reserved = {row["event_id"]: row["accepted_ns"] for row in arrivals}
        assert len(reserved) == len(pending)
        assert ledger.drain(time.time_ns())["pending"] == len(arrivals)

    writer.token = db.token
    intake.intake = Fixture(path)
    with closing(intake.intake.ledger.db):
        intake.intake.deliver()
        # Replay can also deliver pending observations. Prove that reopening
        # the ledger alone recovered the failed batch in both storage tiers.
        for tier in ("raw", "timeline"):
            assert not intake.intake.ledger.pending(tier), (
                f"{tier} still pending after restart"
            )
            stored = db.query(tier, "SELECT event_id, accepted_ns FROM logs")
            assert len(stored) == len(reserved)
            assert {row["event_id"]: row["accepted_ns"] for row in stored} == reserved
        for body in bodies:
            assert post(intake, body) == 200
        cutoff = time.time_ns()
        assert db.drained_through(cutoff) == cutoff
        assert not intake.intake.ledger.pending("raw")
        raw, timeline = (
            db.query(tier, "SELECT * FROM logs ORDER BY event_id")
            for tier in ("raw", "timeline")
        )
        assert len(raw) == len(timeline) == 9
        expected = {row["event_id"]: row["accepted_ns"] for row in raw}
        assert len(expected) == len(raw)
        assert {row["event_id"]: row["accepted_ns"] for row in timeline} == expected
        assert reserved.items() <= expected.items()
        assert all(
            (row["producer"], row["environment"], row["traffic"])
            == ("misty", "staging", "synthetic")
            for row in raw + timeline
        )
        (start,) = (row for row in timeline if row.get("support_ref"))
        assert start["event_name"] == "capture.started"
        assert start["support_ref"].endswith(start["trace_id"][-16:])
        events = {
            row["event_name"]
            for row in timeline
            if row["trace_id"] == start["trace_id"]
        }
        assert {"capture.voice_lost", "capture.drained", "link.posted"} <= events
        for _ in range(2):
            with state_db(directory, "staging") as state:
                Worker(db, state, "staging", "synthetic").tick(
                    time.time_ns(), since=timestamp(start["time"])
                )
        (total,) = db.query(
            "hourly",
            "SELECT observed, affected, unknown_outcome, coverage_complete "
            "FROM workload_hours WHERE kind='total' AND observed>0",
        )
        assert total == {
            "observed": 1,
            "affected": 1,
            "unknown_outcome": 0,
            "coverage_complete": False,
        }
        assert not db.columns("daily", "service_days")


if __name__ == "__main__":
    _, collector_binary, core_binary = sys.argv
    batches = sys.stdin.buffer.read().splitlines()
    with TemporaryDirectory() as folder, ExitStack() as stack:
        root = Path(folder)
        server = stack.enter_context(serve(Handler, Server))
        writer = stack.enter_context(serve(store.Handler))
        backend = start_core(stack, root, core_binary, server)
        start_collector(stack, root, collector_binary, writer)
        check(root, server, writer, backend, batches)
    print("Verified native Lighthouse storage, restart, replay and staging totals.")
