#!/usr/bin/env python3
"""Exercise the running local pilot with isolated, synthetic log records."""

import copy
import json
import os
from pathlib import Path
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
SECRETS = ROOT / ".lighthouse" / "secrets"


def send(url, token=None, data=None):
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if url.endswith("/v1/logs"):
        headers["X-Lighthouse-Environment"] = "pilot"
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(url, None if data is None else json.dumps(data).encode(), headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode(errors="replace")


def main():
    intake = "http://127.0.0.1:" + os.getenv("LIGHTHOUSE_INTAKE_PORT", "14318")
    core = "http://127.0.0.1:" + os.getenv("LIGHTHOUSE_INFLUX_PORT", "18181")
    producer = (SECRETS / "misty-pilot-token").read_text().strip()
    admin = (SECRETS / "influx-token").read_text().strip()
    marker = "intake-check-" + secrets.token_hex(6)
    now = time.time_ns()

    def observation(suffix, name, stamp):
        fields = {"event_id": marker + suffix, "event_name": name, "component": marker,
                  "operation": "intake.check", "traffic": "synthetic",
                  "producer": "spoof", "environment": "spoof", "unsafe_text": "private fixture text"}
        attrs = [{"key": k, "value": {"stringValue": v}} for k, v in fields.items()]
        attrs.append({"key": "elapsed_ms", "value": {"intValue": "73"}})
        return {"timeUnixNano": str(stamp), "attributes": attrs, "severityNumber": 13,
                "severityText": "warn",
                "body": {"stringValue": "private fixture text"}}

    logs = [observation("-a", "start", now), observation("-b", "end", now),
            observation("-late", "end", now - 3 * 86400 * 10**9),
            observation("-debug", "debug.progress", now)]
    body = {"resourceLogs": [{"resource": {"attributes": [
        {"key": "private_resource", "value": {"stringValue": "private fixture text"}}
    ]}, "scopeLogs": [{"logRecords": logs}]}]}

    def stored(tier):
        code, rows = send(core + "/api/v3/query_sql", admin,
                          {"db": "lighthouse_" + tier, "format": "json",
                           "q": f"SELECT * FROM logs WHERE component='{marker}'"})
        assert code == 200, (tier, code, rows)
        return rows

    assert send(intake + "/v1/logs", "invalid", body)[0] == 401
    response = send(intake + "/v1/logs", producer, body)
    assert response[0] == 200, response
    before = stored("timeline")
    assert send(intake + "/v1/logs", producer, body)[0] == 200
    after = stored("timeline")
    raw = stored("raw")
    expected = {marker + "-a", marker + "-b", marker + "-late"}
    assert {row["event_id"] for row in after} == expected and len(after) == 3, after
    assert {row["event_id"] for row in raw} == {marker + "-a", marker + "-b", marker + "-debug"}
    assert all(row["producer"] == "misty" and row["environment"] == "pilot" for row in after)
    assert all(row["elapsed_ms"] == 73 for row in raw)
    assert all(row["severity_number"] == 13 and row["severity_text"] == "WARN" for row in raw)
    assert all("elapsed_ms" not in row for row in after)
    assert all("severity_number" not in row and "severity_text" not in row for row in after)
    assert {r["event_id"]: r["accepted_ns"] for r in before} == {r["event_id"]: r["accepted_ns"] for r in after}
    assert not any(term in json.dumps(raw) for term in ("unsafe_text", "private_resource", "private fixture text"))
    conflict = copy.deepcopy(body)
    conflict["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]["timeUnixNano"] = str(now + 1)
    assert send(intake + "/v1/logs", producer, conflict)[0] == 409
    code, status = send(intake + "/internal/drain?through_ns=" + str(time.time_ns()))
    assert code == 200 and status["pending"] == 0, status
    assert send(core + "/api/v3/query_sql", data={"db": "lighthouse_raw", "q": "SELECT 1"})[0] == 401
    print("Verified producer authentication, scoped retries/conflicts, redaction, first arrival, "
          "same-timestamp events, raw/debug/late tier routing, drain status and private Core auth.")


if __name__ == "__main__":
    main()
