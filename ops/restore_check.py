"""Run a three-day rotation and boot recovered Core history in a disposable local instance."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .backup import PARTS, receive, restore, stream
from rollups.worker import state_db

IMAGE = "influxdb:3.12.3-core"
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "intake"))
from ledger import Ledger


@contextmanager
def core(directory, admin, token):
    def docker(*args):
        return subprocess.check_output(["docker", *args], text=True).strip()
    cid = docker("run", "-d", "--memory=1g", "--cpus=1", "--cap-drop=ALL",
                 "--security-opt=no-new-privileges", "--user", f"{directory.stat().st_uid}:{directory.stat().st_gid}",
                 "-p", "127.0.0.1::8181", "-v", f"{directory}:/data", "-v", f"{admin}:/admin:ro",
                 IMAGE, "influxdb3", "serve", "--node-id=lighthouse", "--object-store=file",
                 "--data-dir=/data", "--disable-package-management", "--admin-token-file=/admin")
    try:
        port = docker("port", cid, "8181/tcp").split(":")[-1]
        def request(route, body=None, content_type="application/json"):
            headers = {"Authorization": "Bearer " + token, "Content-Type": content_type}
            req = Request("http://127.0.0.1:" + port + route, data=body, headers=headers)
            with urlopen(req, timeout=10) as response:
                return response.read()
        for attempt in range(45):
            try:
                request("/health")
                break
            except OSError:
                if attempt == 44 or docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
                    logs = subprocess.run(["docker", "logs", "--tail", "12", cid], capture_output=True, text=True)
                    raise RuntimeError((logs.stdout + logs.stderr).replace(token, "[redacted]")[-2400:])
                time.sleep(1)
        yield request
    finally:
        docker("stop", "-t", "30", cid)
        docker("rm", "-v", cid)


def run():
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        token = "apiv3_" + secrets.token_urlsafe(48)
        admin = tmp / "admin.json"
        admin.write_text(json.dumps({"name": "_admin", "token": token}))
        admin.chmod(0o444)
        src = tmp / "primary"
        for part in PARTS:
            (src / part).mkdir(parents=True)
        definition = "misty.voice_loss.v1.txt"
        shutil.copyfile(ROOT / "rollups/definitions" / definition, src / "definitions" / definition)
        ledger = Ledger(src / "intake/intake.sqlite3")
        try:
            ledger.reserve([(time.time_ns(), dict(producer="misty", environment="pilot", traffic="synthetic",
                                                  event_id="rehearsal", event_name="start",
                                                  component="test", operation="check"))])
            pending = {tier: ledger.pending(tier) for tier in ("raw", "timeline")}
        finally:
            ledger.db.close()
        cutoff = datetime.now(timezone.utc) - timedelta(days=45)
        ns = int(cutoff.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()) * 10**9
        with state_db(src / "rollups", "lighthouse-production") as db:
            db.executemany("INSERT INTO progress VALUES(?,?)",
                           [("first_hour", ns), ("next_hour", ns + 86400 * 10**9), ("next_day", ns + 86400 * 10**9)])
        with core(src / "core", admin, token) as request:
            for tier, retention in (("hourly", "30d"), ("daily", None)):
                payload = {"db": "lighthouse_" + tier}
                if retention:
                    payload["retention_period"] = retention
                request("/api/v3/configure/database", json.dumps(payload).encode())
            fields = 'observed=3i,affected=1i,unknown_outcome=0i,expected_hours=24i,complete_hours=0i,partial=true,metric_version="misty.voice_loss.v1"'
            for tier, table in (("hourly","workload_hours"),("daily","service_days")):
                request("/api/v3/write_lp?db=lighthouse_" + tier + "&precision=nanosecond",
                        f"{table},producer=misty {fields} {ns}".encode(), "text/plain")
        dest = tmp / "nvidia"
        for day in ("2026-01-01","2026-01-02","2026-01-03"):
            with tempfile.TemporaryFile() as wire:
                stream(src, wire)
                wire.seek(0)
                recovery = receive(dest, 64 * 1024**2, wire, day, "production")
        if len(list(dest.glob("*.tar"))) != 2:
            raise RuntimeError("rotation did not keep the latest two recovery points")
        restored = tmp / "isolated"
        restore(dest / recovery["latest"], restored)
        if (restored / "definitions" / definition).read_bytes() != (src / "definitions" / definition).read_bytes():
            raise RuntimeError("definition mismatch")
        ledger = Ledger(restored / "intake/intake.sqlite3")
        try:
            for tier, rows in pending.items():
                if len(rows) != 1 or ledger.pending(tier) != rows:
                    raise RuntimeError("restored intake outbox mismatch")
        finally:
            ledger.db.close()
        with core(restored / "core", admin, token) as request:
            def sql(tier, q):
                return json.loads(request("/api/v3/query_sql?" + urlencode(
                    {"db": "lighthouse_" + tier, "q": q, "format":"json"})))
            if sql("hourly", "SELECT count(*) AS n FROM workload_hours") != [{"n": 0}]:
                raise RuntimeError("expected expired hourly history")
            rows = sql("daily", "SELECT observed,affected,partial,complete_hours,expected_hours,metric_version FROM service_days")
            if rows != [{"observed":3, "affected":1, "partial":True, "complete_hours":0,
                         "expected_hours":24, "metric_version":"misty.voice_loss.v1"}]:
                raise RuntimeError("unexpected restored daily counts")
            print(json.dumps({"rotations":3, "verified_files":recovery["verified_files"],
                              "archive_bytes":recovery["bytes"], "expired_hourly_rows":0, "restored":rows}))


if __name__ == "__main__":
    run()
