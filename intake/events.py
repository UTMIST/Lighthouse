"""Lighthouse's bounded OTLP/HTTP JSON log projection."""

import hashlib
import json
import re

NS = 1_000_000_000
DAY = 86400 * NS
RAW_WINDOW = 2 * DAY
TIMELINE_WINDOW = 7 * DAY
MAX_SOURCE_LEAD = 60 * NS
MAX_RECORDS = 256
TAGS = ("producer", "environment", "event_id")
TEXT = {
    "component", "operation", "event_name", "deployment", "traffic", "outcome",
    "support_ref", "trace_id", "span_id", "parent_span_id", "link_trace_id",
    "link_span_id", "job_id", "cluster",
}
RAW_INTS = {"elapsed_ms", "attempt", "queue_depth", "severity_number"}
RAW_TEXT = {"severity_text"}
SEVERITY = re.compile(r"(TRACE|DEBUG|INFO|WARN|ERROR|FATAL)[234]?\Z")
TIMELINE_INTS = {"dropped_before"}
# Frozen original policy. The ledger uses this set as evidence when replaying
# older rows that predate durable tier selection. Keep later additions separate.
TIMELINE_NAMES = {
    "start", "end", "record.saved_requested", "record.pdf_requested",
    "capture.started", "capture.stop_requested", "capture.voice_lost", "capture.drained",
    "stop.request", "stop.drain_confirmed", "stop.drain_disconnected", "stop.response",
    "pdf.posting", "pdf.posted", "save.pending", "save.confirmed", "link.pending",
    "link.posted", "telemetry.heartbeat", "telemetry.dropped", "telemetry.export_failed",
}
# Preserve the original shared policy. Only Misty enrolls the additional recording
# transitions, including negative outcomes and acknowledgments of individual steps.
MISTY_TIMELINE_NAMES = TIMELINE_NAMES | {
    "stop.error", "stop.drain_timed_out", "stop.drain_unknown",
    "capture.start_denied", "capture.start_failed", "capture.empty_channel",
    "capture.stream_lost", "capture.moved", "capture.drain_error", "capture.end_signal_error",
    "save.accepted", "save.failed", "save.uncertain", "save.unavailable",
    "link.acknowledged", "link.send_acknowledged", "link.failed", "link.uncertain",
    "link.not_attempted", "link.disabled", "pdf.error", "pdf.uncertain", "notice.error",
}
SYMBOL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:\-]{0,127}\Z")
IDS = {"trace_id": 32, "link_trace_id": 32, "span_id": 16, "parent_span_id": 16, "link_span_id": 16}


class BadInput(Exception):
    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code


def uint(value, name):
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise BadInput(f"invalid {name}")
    digits = str(value)
    if not re.fullmatch(r"[0-9]{1,19}", digits) or int(digits) > 2**63 - 1:
        raise BadInput(f"invalid {name}")
    return int(digits)


def array(obj, key):
    if not isinstance(obj, dict) or not isinstance(obj.get(key), list):
        raise BadInput(f"invalid {key}")
    return obj[key]


def scalar(key, value):
    if not isinstance(value, dict):
        raise BadInput(f"invalid {key}")
    if key in RAW_INTS | TIMELINE_INTS:
        number = uint(value.get("intValue"), key)
        if key == "severity_number" and number > 24:
            raise BadInput("invalid severity number")
        return number
    word = value.get("stringValue")
    if not isinstance(word, str) or not SYMBOL.fullmatch(word):
        raise BadInput(f"invalid {key}")
    if key == "severity_text" and not SEVERITY.fullmatch(word):
        raise BadInput("invalid severity text")
    if key in IDS:
        if not re.fullmatch(f"[a-fA-F0-9]{{{IDS[key]}}}", word) or not int(word, 16):
            raise BadInput(f"invalid {key}")
        word = word.lower()
    return word


def timeline_eligible(fields):
    if fields["producer"] == "misty":
        # Coverage is evaluated after the raw tier has expired. Any Misty
        # receipt can report a gap, including a normally raw-only workflow mark.
        return fields["event_name"] in MISTY_TIMELINE_NAMES or fields.get("dropped_before", 0) > 0
    return fields["event_name"] in TIMELINE_NAMES


def observation_identity(fields):
    key = [fields[k] for k in TAGS]
    return hashlib.sha256(json.dumps(key).encode()).digest()


def observation_digest(stamp, fields):
    # The original ledger hashes the normalized fields before adding accepted_ns.
    wire = json.dumps([stamp, fields], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(wire.encode()).digest()


def timeline_digest(stamp, payload):
    # The serialized compact record includes the original acceptance time.
    return hashlib.sha256(f"{stamp}:{payload}".encode()).digest()


def validate_traffic(identity, traffic):
    if identity["producer"] == "misty":
        environment = identity["environment"]
        required = {"staging": "synthetic", "production": "live"}.get(environment)
        if required and traffic != required:
            raise BadInput(f"Misty {environment} requires explicit {required} traffic", 422)
    if traffic not in (None, "live", "synthetic"):
        raise BadInput("invalid traffic")


def pending_object(pending):
    if not isinstance(pending, str):
        raise ValueError("invalid intake ledger outbox record")
    try:
        fields = json.loads(pending)
    except (ValueError, RecursionError) as exc:
        raise ValueError("invalid intake ledger outbox JSON") from exc
    if not isinstance(fields, dict):
        raise ValueError("invalid intake ledger outbox record")
    return fields


def pending_fields(pending, stamp, accepted, identity, *, compact):
    """Validate a queued record before retry or cold backup rotation."""
    if pending is None:
        return None
    fields = pending_object(pending)
    window = TIMELINE_WINDOW if compact else RAW_WINDOW
    if (type(stamp) is not int or type(accepted) is not int or min(stamp, accepted) < 0 or
            not accepted - window < stamp <= accepted + MAX_SOURCE_LEAD):
        raise ValueError("invalid intake ledger outbox time")
    required = set(TAGS) | {"component", "operation", "event_name", "traffic"}
    if (type(fields.get("accepted_ns")) is not int or
            fields.pop("accepted_ns") != accepted or not required <= fields.keys()):
        raise ValueError("invalid intake ledger outbox record")
    allowed = set(TAGS) | TEXT | TIMELINE_INTS
    if not compact:
        allowed |= RAW_INTS | RAW_TEXT
    if fields.keys() - allowed:
        raise ValueError("invalid intake ledger outbox fields")
    try:
        for key, value in fields.items():
            field = "intValue" if type(value) is int else "stringValue"
            scalar(key, {field: value})
        validate_traffic(fields, fields["traffic"])
    except BadInput as exc:
        raise ValueError("invalid intake ledger outbox value") from exc
    if compact and not timeline_eligible(fields):
        raise ValueError("ineligible intake ledger outbox timeline record")
    if observation_identity(fields) != identity:
        raise ValueError("intake ledger outbox identity mismatch")
    return fields


def project(log, identity, now):
    if not isinstance(log, dict):
        raise BadInput("invalid log record")
    stamp = uint(log.get("timeUnixNano"), "timeUnixNano")
    if stamp <= now - TIMELINE_WINDOW or stamp > now + MAX_SOURCE_LEAD:
        raise BadInput("source timestamp outside accepted window", 422)
    fields = {}
    for item in array(log, "attributes"):
        if not isinstance(item, dict) or not isinstance(item.get("key"), str):
            raise BadInput("invalid attribute")
        key = item["key"]
        if key not in TEXT | RAW_TEXT | RAW_INTS | TIMELINE_INTS | {"event_id"}:
            continue
        if key in fields:
            raise BadInput("duplicate attribute")
        fields[key] = scalar(key, item.get("value"))
    if "severityNumber" in log:
        fields["severity_number"] = scalar("severity_number", {"intValue": log["severityNumber"]})
    severity = log.get("severityText")
    if isinstance(severity, str) and SEVERITY.fullmatch(severity.upper()):
        fields["severity_text"] = severity.upper()
    for otlp_key, key in (("traceId", "trace_id"), ("spanId", "span_id")):
        if otlp_key in log:
            val = scalar(key, {"stringValue": log[otlp_key]})
            if fields.get(key, val) != val:
                raise BadInput(f"conflicting {key}")
            fields[key] = val
    if not {"event_id", "component", "operation", "event_name"} <= fields.keys():
        raise BadInput("missing event_id, component, operation, or event_name")
    validate_traffic(identity, fields.get("traffic"))
    fields.setdefault("traffic", "live")
    fields.update(identity)
    if stamp <= now - RAW_WINDOW and not timeline_eligible(fields):
        raise BadInput("raw-only observation has expired", 422)
    return stamp, fields


def records(payload, identity, now):
    result = []
    for resource in array(payload, "resourceLogs"):
        for scope in array(resource, "scopeLogs"):
            for log in array(scope, "logRecords"):
                if len(result) >= MAX_RECORDS:
                    raise BadInput("too many log records", 413)
                result.append(project(log, identity, now))
    if not result:
        raise BadInput("empty batch")
    return result


def envelope(rows):
    logs = []
    for stamp, fields in rows:
        attributes = []
        for key, val in fields.items():
            value = {"intValue": str(val)} if isinstance(val, int) else {"stringValue": val}
            attributes.append({"key": key, "value": value})
        logs.append({"timeUnixNano": str(stamp), "attributes": attributes})
    return {"resourceLogs": [{"scopeLogs": [{"logRecords": logs}]}]}
