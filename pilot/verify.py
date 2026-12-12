"""Replay Misty's four cases twice, then investigate via the upstream MCP server."""
import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import time

from replay import CASES, fixtures, send, utc_timestamp

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "gateway"))
from probe import COMPOSE, run_probe


def query(db, sql):
    result, ok = asyncio.run(asyncio.wait_for(run_probe(COMPOSE, "query_sql", {"db": db, "q": sql}), 90))
    if not ok or not result.get("ok") or result["metadata"]["completeness"] != "complete":
        raise RuntimeError(f"Incomplete MCP query: {result}")
    return result["rows"]


def verify(anchor, token, url):
    refs, batches = fixtures(anchor, CASES)
    ids = {a["value"]["stringValue"] for batch in batches.values() for event in batch
           for a in event["attributes"] if a["key"] == "event_id"}
    window = f"time >= '{anchor.isoformat()}' AND time < '{(anchor + timedelta(minutes=2)).isoformat()}'"
    scope = f"producer='misty' AND environment='pilot' AND {window}"
    subset = ",".join(f"'{ref}'" for ref in refs.values())
    statement = f"SELECT event_id, accepted_ns FROM logs WHERE {scope} AND support_ref IN ({subset}) LIMIT 500"
    prior = {}
    for attempt in range(2):
        for logs in batches.values():
            send(logs, token, url)
        for db in ("lighthouse_raw", "lighthouse_timeline"):
            end = time.monotonic() + 90
            while True:
                rows = query(db, statement)
                if len(rows) >= len(ids) or time.monotonic() > end:
                    break
                time.sleep(2)
            accepted = {r["event_id"]: r["accepted_ns"] for r in rows}
            if len(rows) != len(ids) or accepted.keys() != ids or any(v is None for v in accepted.values()):
                raise RuntimeError(f"{db} returned {len(rows)} rows for {len(ids)} unique fixture events")
            if attempt and prior[db] != accepted:
                raise RuntimeError("first arrival changed on replay")
            prior[db] = accepted

    def investigate(ref):
        start_day = ref[:10]
        day = datetime.fromisoformat(start_day).replace(tzinfo=timezone.utc)
        match = query("lighthouse_timeline", f"SELECT time,trace_id FROM logs WHERE producer='misty' "
                      f"AND environment='pilot' AND time >= '{day.isoformat()}' "
                      f"AND time < '{(day + timedelta(days=1)).isoformat()}' AND support_ref='{ref}' "
                      "AND event_name='capture.started' LIMIT 2")
        if len(match) != 1:
            raise RuntimeError(f"reference {ref} did not identify exactly one recording start")
        start = utc_timestamp(match[0]["time"] if match[0]["time"].endswith("Z") or "+" in match[0]["time"]
                              else match[0]["time"] + "Z")
        trace = match[0]["trace_id"]
        return query("lighthouse_timeline", f"SELECT time,event_id,event_name,operation,component,deployment,"
                     f"trace_id,span_id FROM logs WHERE producer='misty' AND environment='pilot' "
                     f"AND trace_id='{trace}' AND time >= '{(start - timedelta(minutes=1)).isoformat()}' "
                     f"AND time < '{(start + timedelta(minutes=5)).isoformat()}' ORDER BY time,event_id LIMIT 500")

    expected = {"capture.voice_lost", "stop.drain_disconnected", "save.confirmed", "link.posted"}
    evidence = [r for r in investigate(refs["interrupted"]) if r["event_name"] in expected]
    if {r["event_name"] for r in evidence} != expected:
        raise RuntimeError("interrupted recording lacks required observations")
    restart = [r["event_name"] for r in investigate(refs["restart"]) if r["operation"] == "meeting.finalize"]
    if "start" not in restart or "end" in restart:
        raise RuntimeError("restart case does not have an open finalization span")
    return {"anchor": anchor.isoformat(), "references": refs, "submissions_per_pass": sum(map(len,batches.values())),
            "unique_per_tier": len(ids), "first_arrival_stable": True, "interrupted_evidence": evidence,
            "restart_finalization": "unknown", "producer_coverage": "unknown"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--anchor", type=utc_timestamp)
    parser.add_argument("--url", default="http://127.0.0.1:14318/v1/logs")
    parser.add_argument("--token-file", type=Path, default=ROOT / ".lighthouse/secrets/misty-pilot-token")
    args = parser.parse_args()
    start = args.anchor or (datetime.now(timezone.utc).replace(minute=0,second=0,microsecond=0) - timedelta(minutes=5))
    print(json.dumps(verify(start, args.token_file.read_text().strip(), args.url), indent=2))
