"""Map the Collector's sanitized OTLP JSON to typed fields in Core's native API."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from http.client import HTTPException

from delivery import send
from events import RAW_INTS, RAW_TEXT, SYMBOL, TAGS, TEXT, TIMELINE_INTS, array, uint, BadInput

CORE = "http://influxdb:8181"
TIERS = {"/raw/v1/logs": "raw", "/timeline/v1/logs": "timeline"}


def line(stamp, attrs, tier):
    tags, fields = {}, {}
    allowed_ints = TIMELINE_INTS | {"accepted_ns"}
    allowed_text = TEXT
    if tier == "raw":
        allowed_ints |= RAW_INTS
        allowed_text = TEXT | RAW_TEXT
    for attr in attrs:
        key, val = attr["key"], attr["value"]
        if key in TAGS or key in allowed_text:
            word = val["stringValue"]
            if not SYMBOL.fullmatch(word):
                raise ValueError("unsafe symbol")
            if key in TAGS:
                tags[key] = word
            else:
                fields[key] = '"' + word + '"'
        elif key in allowed_ints:
            fields[key] = str(uint(val["intValue"], key)) + "i"
        else:
            raise ValueError("unknown field")
    if set(tags) != set(TAGS) or "accepted_ns" not in fields:
        raise ValueError("missing point identity")
    dims = ",".join(k + "=" + tags[k] for k in TAGS)
    values = ",".join(k + "=" + v for k, v in fields.items())
    return f"logs,{dims} {values} {uint(stamp, 'timeUnixNano')}"


def lines(payload, tier):
    result = []
    for resource in array(payload, "resourceLogs"):
        for scope in array(resource, "scopeLogs"):
            for log in array(scope, "logRecords"):
                result.append(line(log["timeUnixNano"], array(log, "attributes"), tier))
    if not result:
        raise ValueError("empty batch")
    return "\n".join(result).encode()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_POST(self):
        tier = TIERS.get(self.path)
        if not tier:
            self.send_error(404)
            return
        try:
            length = int(self.headers["Content-Length"])
            if not 0 < length <= 2 * 1024 * 1024:
                raise ValueError("invalid size")
            data = lines(json.loads(self.rfile.read(length)), tier)
        except (ValueError, TypeError, KeyError, BadInput):
            self.send_error(400, "invalid internal log")
            return
        url = f"{CORE}/api/v3/write_lp?db=lighthouse_{tier}&precision=nanosecond&accept_partial=false"
        try:
            send(url, data, core_token=self.server.token)
        except (OSError, HTTPException):
            self.send_error(503, "Core write failed")
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    server.token = Path("/run/secrets/collector-token").read_text().strip()
    server.serve_forever()
