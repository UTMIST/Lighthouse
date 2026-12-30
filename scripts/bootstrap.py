#!/usr/bin/env python3
"""Start the isolated Core/Collector pilot and create its retention tiers."""

import fcntl
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "intake"))
from events import RAW_INTS, RAW_TEXT, TAGS, TEXT, TIMELINE_INTS

SECRETS = ROOT / ".lighthouse" / "secrets"
BASE = "http://127.0.0.1:" + os.getenv("LIGHTHOUSE_INFLUX_PORT", "18181")
TIERS = {"raw": "48h", "timeline": "7d", "hourly": "30d", "daily": "none"}
EXPECTED = {"raw": "48h0m0s", "timeline": "168h0m0s", "hourly": "720h0m0s", "daily": "0s"}


def save(name, value, mounted=False):
    # Mounted secrets must also work with rootless upstream images on Linux.
    # The enclosing host directory is accessible only to the bootstrap owner.
    with tempfile.NamedTemporaryFile(dir=SECRETS, delete=False, mode="w") as dst:
        dst.write(value)
        dst.flush()
        os.fsync(dst.fileno())
        os.fchmod(dst.fileno(), 0o444 if mounted else 0o600)
    os.replace(dst.name, SECRETS / name)


def load(name):
    return (SECRETS / name).read_text().strip()


def request(path, token, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(BASE + path, data, {
        "Authorization": "Bearer " + token, "Content-Type": "application/json",
        "Accept": "application/json",
    })
    with urllib.request.urlopen(req, timeout=8) as resp:
        body = resp.read()
        return json.loads(body) if body.strip() else None


def create(path, token, obj):
    try:
        request(path, token, obj)
    except urllib.error.HTTPError as err:
        body = err.read().decode(errors="replace")
        if err.code not in (400, 409, 422) or "already exists" not in body.lower():
            raise RuntimeError(f"{path} returned {err.code}: {body[:300]}") from None


def compose(*args):
    cmd = ["docker", "compose", "-f", str(ROOT / "compose.yaml")]
    if os.getenv("LIGHTHOUSE_HOST_FILE"):
        cmd.extend(["-f", os.environ["LIGHTHOUSE_HOST_FILE"]])
    subprocess.run([*cmd, *args], check=True, cwd=ROOT)


def credential_check(token_name):
    try:
        request("/api/v3/configure/database?format=json", load(token_name))
    except urllib.error.HTTPError as err:
        if err.code not in (401, 403):
            raise
        raise RuntimeError(
            f"The saved {token_name} is no longer authorized. Check the restored Core "
            "catalog or the token revocation before provisioning a replacement.") from None


def provision_service_tokens(admin):
    seen = {admin}
    for name in ("collector-token", "mcp-token", "rollup-token"):
        if not (SECRETS / name).exists():
            response = request("/api/v3/configure/token/named_admin", admin,
                               {"token_name": "lighthouse-" + name})
            save(name, response["token"], mounted=True)
        token = load(name)
        if not token or token in seen:
            raise RuntimeError(f"{name} must be a separate named Core credential")
        seen.add(token)
        credential_check(name)


def bootstrap():
    if not (SECRETS / "offline-admin.json").exists():
        if (SECRETS / "influx-token").exists():
            token = load("influx-token")
        else:
            token = "apiv3_" + secrets.token_urlsafe(48)
            save("influx-token", token)
        save("offline-admin.json", json.dumps({"name": "_admin", "token": token}), mounted=True)
    token = json.loads(load("offline-admin.json"))["token"]
    if not (SECRETS / "influx-token").exists():
        save("influx-token", token)
    if load("influx-token") != token:
        raise RuntimeError("Local operator token and offline admin file disagree")
    if not (SECRETS / "misty-pilot-token").exists():
        save("misty-pilot-token", secrets.token_urlsafe(32))
    if not (SECRETS / "producers.json").exists():
        digest = hashlib.sha256(load("misty-pilot-token").encode()).hexdigest()
        save("producers.json", json.dumps({digest: {"producer": "misty", "environment": "pilot"}}),
             mounted=True)

    compose("up", "-d", "influxdb")
    for attempt in range(60):
        try:
            request("/api/v3/configure/database?format=json", token)
            break
        except (OSError, TimeoutError) as err:
            if isinstance(err, urllib.error.HTTPError) or attempt == 59:
                raise
            time.sleep(1)

    provision_service_tokens(token)

    for tier, retention in TIERS.items():
        db = "lighthouse_" + tier
        database = {"db": db}
        if retention != "none":
            database["retention_period"] = retention
        create("/api/v3/configure/database", token, database)
        policies = request("/api/v3/query_influxql", token,
                           {"db": db, "q": "SHOW RETENTION POLICIES", "format": "json"})
        if len(policies) != 1 or policies[0]["duration"] != EXPECTED[tier]:
            raise RuntimeError(f"{db} has a different retention period than {retention}")
        if tier in {"raw", "timeline"}:
            fields = {field: "utf8" for field in TEXT}
            fields.update({key: "int64" for key in TIMELINE_INTS | {"accepted_ns"}})
            if tier == "raw":
                fields.update({key: "int64" for key in RAW_INTS})
                fields.update({key: "utf8" for key in RAW_TEXT})
            create("/api/v3/configure/table", token, {
                "db": db, "table": "logs", "tags": list(TAGS),
                "fields": [{"name": k, "type": v} for k, v in sorted(fields.items())],
            })
    compose("up", "-d", "collector", "intake")
    health = "http://127.0.0.1:" + os.getenv("LIGHTHOUSE_INTAKE_PORT", "14318") + "/health"
    for attempt in range(30):
        try:
            with urllib.request.urlopen(health, timeout=2) as resp:
                if json.load(resp).get("storage") in {"ok", "warning", "paused"}:
                    break
        except (OSError, ValueError):
            pass
        time.sleep(1)
    else:
        raise RuntimeError("Intake did not become ready on its loopback port")
    print("Core retention tiers, Collector and bearer-authenticated intake configured.")


if __name__ == "__main__":
    os.umask(0o077)
    SECRETS.mkdir(mode=0o700, parents=True, exist_ok=True)
    SECRETS.chmod(0o700)
    with (SECRETS / ".bootstrap.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        bootstrap()
