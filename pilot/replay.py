#!/usr/bin/env python3
"""Replay the versioned Misty recording fixture through Lighthouse OTLP/HTTP."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[1]
FIXTURE_EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc)
CASES = ("retry", "interrupted", "delayed", "restart")


def utc_timestamp(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.utcoffset() is None:
        raise ValueError("include a UTC offset or Z in the anchor")
    return dt.astimezone(timezone.utc)


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def synthetic_id(anchor, kind, original):
    # Misty's fixture uses the same source IDs at every anchor. Give each new
    # synthetic run a namespace while keeping exact retries byte-for-byte stable.
    return digest(f"{anchor.isoformat()}|{kind}|{original}")[:32]


def fixtures(anchor, cases):
    by_case = {}
    references = {}
    rows = [json.loads(line) for line in Path(__file__).with_name("misty-recordings.jsonl").read_text().splitlines()]
    for row in rows:
        event, case = row["record"], row["case"]
        if case in cases and event["event_name"] == "capture.started":
            start = anchor + (utc_timestamp(event["ts"]) - FIXTURE_EPOCH)
            trace = synthetic_id(anchor, "trace", event["trace_id"])
            references[case] = f"{start:%Y-%m-%d}-{trace[:12]}"
    for row in rows:
        case = row["case"]
        if case not in cases:
            continue
        event = row["record"].copy()
        when = anchor + (utc_timestamp(event["ts"]) - FIXTURE_EPOCH)
        event["ts"] = when.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        trace_id = synthetic_id(anchor, "trace", event["trace_id"])
        event["trace_id"] = trace_id
        reference = references[case]
        if "event_id" in event:
            event_id = synthetic_id(anchor, "event", event["event_id"])
        else:
            canonical = json.dumps(event, sort_keys=True, separators=(",", ":"), allow_nan=False)
            event_id = digest(canonical)
        attrs = {
            "event_id": event_id, "support_ref": reference, "component": row["component"],
            "event_name": event["event_name"], "operation": event.get("operation", "recording"),
            "deployment": "pilot-fixture", "traffic": "synthetic",
            "dropped_before": event["dropped_before"],
        }
        if "result" in event:
            attrs["outcome"] = event["result"]
        for field in ("elapsed_ms", "attempt", "queue_depth"):
            if field in event:
                attrs[field] = event[field]
        if "parent_span_id" in event:
            attrs["parent_span_id"] = event["parent_span_id"]
        if "link_span_id" in event:
            attrs["link_span_id"] = event["link_span_id"]
            attrs["link_trace_id"] = synthetic_id(anchor, "trace", event["link_trace_id"])
        log = {
            "timeUnixNano": str(int(when.timestamp()) * 1_000_000_000 + when.microsecond * 1000),
            "traceId": trace_id, "spanId": event["span_id"],
            "attributes": [{"key": key, "value": ({"intValue": str(val)} if isinstance(val, int)
                                                  else {"stringValue": val})} for key, val in attrs.items()],
        }
        by_case.setdefault(case, []).append(log)
    return references, by_case


class NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def send(logs, token, url):
    target = urlsplit(url)
    if target.scheme != "https" and not (target.scheme == "http" and target.hostname in {"127.0.0.1", "::1", "localhost"}):
        raise ValueError("intake requires HTTPS outside loopback")
    data = {"resourceLogs": [{"scopeLogs": [{"scope": {"name": "lighthouse.misty.fixture"}, "logRecords": logs}]}]}
    req = Request(url, data=json.dumps(data).encode(), headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/json",
        "X-Lighthouse-Environment": "pilot"})
    with build_opener(NoRedirects()).open(req, timeout=15) as response:
        payload = json.loads(response.read() or b"{}")
        if int(payload.get("partialSuccess", {}).get("rejectedLogRecords", 0)):
            raise RuntimeError("intake reported partial acceptance")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--anchor", type=utc_timestamp, help="reuse the exact anchor to replay the same events")
    p.add_argument("--case", action="append", choices=CASES, help="default: retry, interrupted, delayed")
    p.add_argument("--url", default="http://127.0.0.1:14318/v1/logs")
    p.add_argument("--token-file", type=Path, default=ROOT / ".lighthouse/secrets/misty-pilot-token")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    anchor = args.anchor or (datetime.now(timezone.utc) - timedelta(minutes=2)).replace(microsecond=0)
    refs, batches = fixtures(anchor, args.case or CASES[:3])
    if not args.dry_run:
        token = args.token_file.read_text().strip()
        for logs in batches.values():
            try:
                send(logs, token, args.url)
            except HTTPError as exc:
                p.exit(1, f"Intake returned HTTP {exc.code}. Retry with --anchor {anchor.isoformat()}.\n")
    print(json.dumps({"anchor": anchor.isoformat(), "references": refs,
                      "submitted": 0 if args.dry_run else sum(map(len, batches.values()))}, indent=2))


if __name__ == "__main__":
    main()
