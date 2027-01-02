"""Exercise query-time retention on a private, disposable local InfluxDB 3 Core node."""
import json
import math
import os
import secrets
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen

from pilot.replay import fixtures
from . import archive
from .metric import CORRECTION, DAY, HOUR, INTERESTING, SECOND, VERSION, iso
from .store import Influx, Point
from .worker import Worker, latest_revisions, state_db, total_row


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def archive_check(store, tmp, now):
    month = iso(now - 90 * DAY)[:7]
    start, end = map(archive.midnight, archive.dates(month))
    fields = dict(observed=3, affected=1, unknown_outcome=0, complete_hours=24, expected_hours=24,
                  partial=False, metric_version=VERSION)
    points = [Point("service_days", {"producer": "misty"}, dict(fields), day) for day in range(start, end, DAY)]
    points[-1].fields.update(partial=True, complete_hours=23)
    store.write("daily", points)
    store.write("hourly", [Point("history_probe", {"producer": "misty"}, {"observed": 3}, start)])
    assert store.query("hourly", "SELECT count(*) AS n FROM history_probe")[0]["n"] == 0
    output = tmp / "portable"
    counts = archive.create(store, output, month, start, now)
    assert counts["observed"] == 3 * len(points) and counts["affected"] == len(points)
    assert counts["complete_hours"] == 24 * len(points) - 1
    assert archive.create(store, output, month, start, now) == counts
    independent = subprocess.check_output([sys.executable, "-m", "rollups", "verify", str(output / month)], text=True)
    assert json.loads(independent) == counts
    print("Archived and independently verified " + json.dumps(counts), flush=True)


def check(store, tmp):
    now = time.time_ns()
    midnight = (now // DAY - 1) * DAY
    start = midnight - 500_000
    hour = midnight - HOUR
    deadline = midnight + CORRECTION
    # A minute-based database retention puts these recordings just inside the cutoff.
    # Their timestamp then genuinely ages out while the test is running.
    retain_minutes = math.ceil((now - start) / (60 * SECOND)) + 1
    tiers = {"raw": "1h", "timeline": f"{retain_minutes}m", "hourly": "30d", "daily": "none"}
    for tier, retention in tiers.items():
        config = {"db": f"check_{tier}"}
        if retention != "none":
            config["retention_period"] = retention
        body = json.dumps(config).encode()
        store.request("/api/v3/configure/database", body, "application/json")
    anchor = datetime.fromtimestamp(midnight // SECOND, timezone.utc)
    _, cases = fixtures(anchor, ["retry", "interrupted", "delayed"])
    events = []
    for case, batch in cases.items():
        markers = []
        for log in batch:
            attrs = {a["key"]: next(iter(a["value"].values())) for a in log["attributes"]}
            if attrs["event_name"] in INTERESTING:
                markers.append((int(log["timeUnixNano"]), dict(attrs, trace_id=log["traceId"])))
        baseline = next(t for t, a in markers if a["event_name"] == "capture.started")
        for t, a in markers:
            ns = start + t - baseline
            tags = dict(producer="misty", environment="production", event_id=a["event_id"])
            fields = dict(event_name=a["event_name"], operation=a["operation"], support_ref=a["support_ref"],
                          deployment=case, traffic="live",
                          trace_id=a["trace_id"], dropped_before=0,
                          accepted_ns=deadline - SECOND if a["event_name"] == "capture.voice_lost" else ns)
            events.append(Point("logs", tags, fields, ns))
    marker = Point("logs", dict(events[0].tags, event_id="live-raw-control"),
                   dict(events[0].fields, accepted_ns=now), now)
    store.write("raw", [marker])
    store.write("raw", events)
    store.write("timeline", events)
    store.write("timeline", events)
    assert store.query("raw", "SELECT count(*) AS n FROM logs")[0]["n"] == 1
    assert store.query("timeline", "SELECT count(*) AS n FROM logs")[0]["n"] == len(events)
    # Inputs arrive synchronously in this isolated database, so its drain barrier is known.
    store.drained_through = lambda through: through
    with state_db(tmp, "check") as db:
        w = Worker(store, db, "production", "live")
        w.tick(deadline - 2 * SECOND, hour)
        def result():
            rows = store.read_hours(hour, midnight, w.scope)
            return total_row(latest_revisions(rows)[hour])
        provisional = result()
        assert (provisional["observed"], provisional["affected"], provisional["final"]) == (3, 0, False)
        late = Point("logs", dict(events[0].tags, event_id="after-cutoff"),
                     dict(events[0].fields, event_name="capture.voice_lost", accepted_ns=deadline + SECOND), midnight)
        store.write("timeline", [late])
        w.tick(deadline + HOUR, hour)
        w.tick(deadline + HOUR, hour)
        final = result()
        assert (final["observed"], final["affected"], final["unknown_outcome"], final["final"]) == (3, 1, 0, True)
        assert store.read_hours(hour, midnight, w.scope, "late_arrivals")[0]["late_count"] == 1
        rows = store.read_days(midnight - DAY, midnight)
        assert len(rows) == 1 and rows[0]["observed"] == 3 and rows[0]["affected"] == 1 and rows[0]["partial"]
        print(json.dumps({"midnight": iso(midnight), "raw_visible": 1, "timeline_visible": len(events),
                          "daily": rows[0], "effective_windows": tiers}), flush=True)
        expiry = max(p.ns for p in events + [late]) + retain_minutes * 60 * SECOND
        archive_check(store, tmp, now)
        while time.time_ns() < expiry + SECOND:
            time.sleep(min(5, (expiry + SECOND - time.time_ns()) / SECOND))
        assert store.query("timeline", "SELECT count(*) AS n FROM logs")[0]["n"] == 0
        assert result() == final
        assert store.read_days(midnight - DAY, midnight) == rows
        print("Timeline expired. Final hourly and daily counts remain 1 affected in 3 observed.", flush=True)


def main():
    with tempfile.TemporaryDirectory() as work:
        tmp = Path(work)
        token = "apiv3_" + secrets.token_urlsafe(48)
        (tmp / "token").write_text(token)
        admin = tmp / "admin.json"
        admin.write_text(json.dumps({"name": "_admin", "token": token}))
        admin.chmod(0o444)
        container = docker("run", "--rm", "-d", "--memory=1g", "--cpus=1", "-p", "127.0.0.1::8181",
                           "--mount", f"type=bind,source={admin},target=/run/admin.json,readonly",
                           "influxdb:3.12.3-core", "influxdb3", "serve", "--node-id=retention-check",
                           "--admin-token-file=/run/admin.json", "--object-store=memory")
        try:
            port = docker("port", container, "8181/tcp").split(":")[-1]
            url = "http://127.0.0.1:" + port
            for attempt in range(60):
                try:
                    ready = Request(url + "/health", headers={"Authorization": "Bearer " + token})
                    with urlopen(ready, timeout=1) as response:
                        response.read()
                    break
                except OSError:
                    if attempt == 59:
                        raise
                    time.sleep(1)
            os.environ.update(INFLUX_TOKEN_FILE=str(tmp / "token"), INFLUX_URL=url, ROLLUP_DATABASE_PREFIX="check")
            check(Influx(), tmp)
        finally:
            docker("stop", "-t", "1", container)


if __name__ == "__main__":
    main()
