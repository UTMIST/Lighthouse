#!/usr/bin/env python3
"""Measure native expiry on temporary storage with a disposable Core instance."""

import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def experiment(name, secret_path, token):
    docker("run", "--detach", "--rm", "--name", name, "--publish", "127.0.0.1::8181",
           "--tmpfs", "/var/lib/influxdb3/data:rw,size=64m,uid=1500,gid=1500",
           "-v", f"{secret_path}:/run/secrets/offline-admin:ro", "influxdb:3.12.3-core",
           "influxdb3", "serve", "--node-id=expiry", "--object-store=file",
           "--data-dir=/var/lib/influxdb3/data", "--admin-token-file=/run/secrets/offline-admin",
           "--wal-flush-interval=100ms", "--wal-files-per-snapshot=1",
           "--snapshotted-wal-files-to-keep=0", "--retention-check-interval=2s")
    try:
        base = "http://" + docker("port", name, "8181/tcp")

        def call(path, body=None):
            data = json.dumps(body).encode() if isinstance(body, dict) else body
            req = urllib.request.Request(base + path, data, {"Authorization": "Bearer " + token,
                                           "Content-Type": "application/json" if isinstance(body, dict) else "text/plain"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                raw = resp.read()
                return json.loads(raw) if raw.strip() else None

        def size():
            return int(docker("exec", name, "du", "-sk", "/var/lib/influxdb3/data").split()[0]) * 1024

        for attempt in range(60):
            try:
                call("/api/v3/configure/database?format=json")
                break
            except OSError:
                if attempt == 59:
                    raise
                time.sleep(0.2)
        for tier, retention in (("raw", "1h"), ("timeline", "2h"), ("daily", None)):
            obj = {"db": tier}
            if retention:
                obj["retention_period"] = retention
            call("/api/v3/configure/database", obj)
        initial = size()
        now = time.time_ns()
        first = now - (3600 - 7) * 10**9
        second = now - (7200 - 12) * 10**9
        batch = [f'checks,event_id=e{i} count=1i,detail="{secrets.token_hex(64)}" {first+i}' for i in range(1024)]
        for tier in ("raw", "timeline"):
            rows = batch if tier == "raw" else [batch[0], f"checks,event_id=older count=1i {second}"]
            call(f"/api/v3/write_lp?db={tier}&precision=nanosecond&accept_partial=false",
                 "\n".join(rows).encode())
        call("/api/v3/write_lp?db=daily&precision=nanosecond", f"checks,service=pilot observed=1024i {second}".encode())

        def counts():
            return tuple(call("/api/v3/query_sql", {"db": tier, "format": "json",
                              "q": "SELECT count(*) AS n FROM checks"})[0]["n"]
                         for tier in ("raw", "timeline", "daily"))

        assert counts() == (1024, 2, 1)
        before = size()
        time.sleep(max(0, (now - time.time_ns()) / 1e9 + 8))
        assert counts() == (0, 2, 1)
        after_raw = size()
        time.sleep(max(0, (now - time.time_ns()) / 1e9 + 16))
        assert counts() == (0, 1, 1)
        print(f"Real Core counts (raw/timeline/daily): 1024/2/1 → 0/2/1 → 0/1/1. "
              f"Allocated data-directory bytes: initial {initial}, after writes {before}, "
              f"after raw expiry {after_raw}, after timeline expiry {size()}.")
    finally:
        docker("stop", "--timeout", "4", name)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="lighthouse-expiry-") as workspace:
        path = Path(workspace) / "offline-admin.json"
        token = "apiv3_" + secrets.token_urlsafe(32)
        path.write_text(json.dumps({"name": "_admin", "token": token}))
        path.chmod(0o444)
        experiment("lighthouse-expiry-" + secrets.token_hex(6), path, token)
