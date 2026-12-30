"""InfluxDB 3 SQL reads and atomic, idempotently addressed line protocol writes."""
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .metric import DAY, INTERESTING, iso

PAGE = 2048


def string(value):
    return "'" + value.replace("'", "''") + "'"


def tag(value):
    if not value or any(ord(ch) < 32 for ch in value):
        raise ValueError("empty tag or unexpected control character")
    return value.replace("\\", "\\\\").replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")


def literal(value):
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, int):
        return str(value) + "i"
    if not isinstance(value, str) or any(ord(ch) < 32 for ch in value):
        raise ValueError("unsupported field value")
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


@dataclass
class Point:
    table: str
    tags: dict
    fields: dict
    ns: int


def line(point):
    table, tags, fields, ns = point.table, point.tags, point.fields, point.ns
    tags_text = ",".join(f"{k}={tag(v)}" for k, v in sorted(tags.items()))
    fields_text = ",".join(f"{k}={literal(v)}" for k, v in sorted(fields.items()))
    return f"{table},{tags_text} {fields_text} {ns}"


class Influx:
    def __init__(self):
        self.url = os.getenv("INFLUX_URL", "http://influxdb:8181").rstrip("/")
        self.intake = os.getenv("INTAKE_URL", "http://intake:4318").rstrip("/")
        self.prefix = os.getenv("ROLLUP_DATABASE_PREFIX", "lighthouse")
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,40}", self.prefix):
            raise ValueError("invalid database prefix")
        self.token = Path(os.getenv("INFLUX_TOKEN_FILE", "/run/secrets/influx-token")).read_text().strip()

    def request(self, path, payload, content_type, expected=200):
        request = Request(self.url + path, data=payload,
                          headers={"Authorization": "Bearer " + self.token, "Content-Type": content_type})
        try:
            with urlopen(request, timeout=90) as response:
                if response.status != expected:
                    raise RuntimeError(f"unexpected Core HTTP status {response.status}")
                return response.read()
        except HTTPError as error:
            reason = error.read(1200).decode(errors="replace")
            raise RuntimeError(f"InfluxDB HTTP {error.code}: {reason}") from error

    def query(self, tier, sql):
        body = json.dumps({"db": f"{self.prefix}_{tier}", "q": sql, "format": "json"}).encode()
        rows = json.loads(self.request("/api/v3/query_sql", body, "application/json"))
        if not isinstance(rows, list):
            raise ValueError("unexpected SQL result")
        return rows

    def columns(self, tier, table):
        rows = self.query(tier, "SELECT column_name FROM information_schema.columns "
                          "WHERE table_schema='iox' AND table_name=" + string(table))
        return {row["column_name"] for row in rows}

    def write(self, tier, points):
        params = urlencode({"db": f"{self.prefix}_{tier}", "precision": "nanosecond", "accept_partial": "false"})
        self.request("/api/v3/write_lp?" + params, "\n".join(line(p) for p in points).encode(),
                     "text/plain; charset=utf-8", expected=204)

    def drained_through(self, through_ns):
        url = self.intake + "/internal/drain?" + urlencode({"through_ns": through_ns})
        with urlopen(url, timeout=10) as response:
            status = json.load(response)
        pending, oldest = status["pending"], status["oldest_pending_ns"]
        if type(pending) is not int or pending < 0:
            raise ValueError("invalid intake drain count")
        if pending == 0 and oldest is None:
            return through_ns
        if pending > 0 and type(oldest) is int and 0 <= oldest <= through_ns:
            return oldest - 1
        raise ValueError("inconsistent intake drain watermark")

    def timeline(self, start, end, scope):
        cols = self.columns("timeline", "logs")
        # Bootstrap pre-creates this schema, even before the first receipt.
        # An unavailable column is different from a nullable field on one event.
        needed = {"time", "event_id", "producer", "environment", "traffic", "accepted_ns",
                  "event_name", "support_ref", "trace_id", "deployment", "dropped_before"}
        if needed - cols:
            raise RuntimeError("unexpected timeline schema, missing " + str(sorted(needed - cols)))
        events = ",".join(string(name) for name in sorted(INTERESTING))
        select = "SELECT " + ",".join(f'"{field}"' for field in sorted(needed)) + " FROM logs WHERE "
        select += scope + " AND (event_name IN (" + events + ") OR dropped_before > 0)"
        while start < end:
            stop = min(start + DAY, end)
            base = f"{select} AND time >= {string(iso(start))} AND time < {string(iso(stop))}"
            cursor = ""
            while True:
                rows = self.query("timeline", f"{base}{cursor} ORDER BY time,event_id LIMIT {PAGE}")
                yield from rows
                if len(rows) < PAGE:
                    break
                last = rows[-1]
                t, event_id = string(last["time"]), string(last["event_id"])
                cursor = f" AND (time > {t} OR (time = {t} AND event_id > {event_id}))"
            start = stop

    def read_hours(self, start, end, scope, table="workload_hours"):
        if table not in {"workload_hours", "coverage_hours", "late_arrivals"}:
            raise ValueError("unknown hourly table")
        if not self.columns("hourly", table):
            return []
        return list(self.periods("hourly", table, start, end, scope))

    def read_days(self, start, end):
        if not self.columns("daily", "service_days"):
            return []
        return list(self.periods("daily", "service_days", start, end, "producer='misty'"))

    def periods(self, tier, table, start, end, scope):
        while start < end:
            stop = min(start + DAY, end)
            yield from self.query(tier, f'SELECT * FROM "{table}" WHERE {scope} '
                                  f"AND time >= {string(iso(start))} AND time < {string(iso(stop))} ORDER BY time")
            start = stop
