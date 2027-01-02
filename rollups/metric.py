"""Misty recording cohorts. All boundaries use integer Unix nanoseconds in UTC."""
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json

SECOND = 10**9
HOUR = 3600 * SECOND
DAY = 24 * HOUR
CORRECTION = 6 * DAY
TIMELINE = 7 * DAY
TRACE_WINDOW = 2 * TIMELINE
MAX_SOURCE_CLOCK_LEAD = 60 * SECOND  # Matches intake's source timestamp tolerance.
VERSION = "misty.voice_loss.v1"
OPERATION = "recording"
START = "capture.started"
LOSS = {"capture.voice_lost"}
DRAINED = "capture.drained"
GAPS = {"telemetry.dropped", "telemetry.export_failed"}
INTERESTING = {START, DRAINED} | LOSS | GAPS


def timestamp(value):
    """Parse RFC3339 UTC with nanosecond precision, including Core's offset-free UTC JSON."""
    value = value.removesuffix("Z").removesuffix("+00:00")
    base, _, fraction = value.partition(".")
    if fraction and (not fraction.isdigit() or len(fraction) > 9):
        raise ValueError("expected a UTC timestamp with at most nine fractional digits")
    seconds = datetime.strptime(base.replace(" ", "T"), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    return int(seconds.timestamp()) * SECOND + int(fraction.ljust(9, "0") or 0)


def iso(ns):
    seconds, nanos = divmod(ns, SECOND)
    prefix = datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{prefix}.{nanos:09}Z"


@dataclass
class Counts:
    observed: int = 0
    affected: int = 0
    unknown_outcome: int = 0

    def include(self, lost, unknown):
        self.observed += 1
        self.affected += int(lost)
        self.unknown_outcome += int(unknown)


class Cohorts:
    def __init__(self, rows, as_of):
        self.evidence = {}
        self.hours = None
        self.start_evidence = defaultdict(dict)
        self.late_starts = defaultdict(set)
        self.outcomes = defaultdict(list)
        self.gaps = set()
        self.trace_refs = defaultdict(dict)
        self.trace_only = defaultdict(list)
        for row in rows:
            accepted = int(row["accepted_ns"])
            source = timestamp(row["time"])
            if accepted > as_of:
                continue
            event = row["event_name"]
            ref = row.get("support_ref")
            trace = row.get("trace_id")
            hour = source // HOUR * HOUR
            timely = accepted <= hour + HOUR + CORRECTION
            recording = row["operation"] == OPERATION
            start = recording and event == START
            gap = event in GAPS or int(row.get("dropped_before") or 0) > 0 or (start and not ref)
            # Any Misty operation can carry a drop report. Only recording
            # markers may establish a start, a trace association or an outcome.
            if timely and gap:
                self.gaps.add(hour)
            if not recording and not (timely and gap):
                continue
            ref_hash = hashlib.sha256(ref.encode()).digest() if ref else None
            owner = ref_hash if start and timely else None
            identity = [source, accepted, row["event_id"], row["operation"], event, ref, trace,
                        row.get("deployment"), row.get("dropped_before")]
            fingerprint = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).digest()
            self.evidence[fingerprint] = (hour, owner)
            if not recording:
                continue
            trace_hash = hashlib.sha256(trace.encode()).digest() if trace else None
            if ref and trace:
                self.associate(trace_hash, ref_hash, accepted, hour)
            if event == START:
                if not ref:
                    continue
                if not timely:
                    self.late_starts[hour].add(row["event_id"])
                    continue
                # A correction can move the cohort earlier. The original
                # observation must still exist until its own retention cutoff.
                candidates = self.start_evidence[hour]
                key = (source, row["event_id"], row.get("deployment") or "unknown", owner)
                if ref not in candidates or key < candidates[ref]:
                    candidates[ref] = key
            if event in LOSS or event == DRAINED:
                outcome = (source, accepted, event, row["event_id"])
                if ref:
                    self.outcomes[ref].append(outcome)
                elif trace:
                    self.trace_refs.setdefault(trace_hash, {})
                    self.trace_only[trace_hash].append(outcome)

    def associate(self, trace, ref, accepted, hour):
        # Both time bounds must be satisfied by the same receipt. A later
        # link cannot borrow the acceptance time of an expired association.
        hours = self.trace_refs[trace].setdefault(ref, {})
        hours[hour] = min(accepted, hours.get(hour, accepted))

    def resolve(self, owners, frozen):
        # Resolve starts only after the query ends. An hour can begin to
        # expire during the scan, freezing its previous aggregate.
        starts = {}
        for hour, candidates in self.start_evidence.items():
            for ref, key in candidates.items():
                ref_hash = key[3]
                owner = owners.get(ref_hash)
                if (owner is not None and owner < hour) or (hour in frozen and owner != hour):
                    continue
                if ref_hash not in starts or key < starts[ref_hash][1]:
                    starts[ref_hash] = (ref, key)
        for trace, outcomes in self.trace_only.items():
            refs = self.trace_refs[trace]
            candidates = defaultdict(dict)
            for ref_hash in refs:
                if ref_hash in starts:
                    ref, key = starts[ref_hash]
                    deadline = key[0] // HOUR * HOUR + HOUR + CORRECTION
                    candidates[deadline][ref_hash] = ref
            # Count up to two matches per start hour. An older reference
            # without a retained start can still make this join ambiguous.
            for deadline, targets in candidates.items():
                visible = (ref for ref, hours in refs.items()
                           if any(arrival <= deadline and hour >= deadline - TRACE_WINDOW
                                  for hour, arrival in hours.items()))
                first = next(visible, None)
                if first in targets and next(visible, None) is None:
                    self.outcomes[targets[first]].extend(outcomes)
        self.hours = defaultdict(list)
        for ref, (start, _, deployment, _) in starts.values():
            hour = start // HOUR * HOUR
            self.hours[hour].append((ref, start, deployment))

    def hour(self, hour):
        if self.hours is None:
            self.resolve({}, {})
        deadline = hour + HOUR + CORRECTION
        total, groups, late = Counts(), defaultdict(Counts), self.late_starts[hour].copy()
        for ref, start, deployment in self.hours.get(hour, ()):
            seen = set()
            for source, accepted_ns, event, event_id in self.outcomes[ref]:
                if source >= start:
                    if accepted_ns <= deadline:
                        seen.add(event)
                    else:
                        late.add(event_id)
            lost = bool(seen & LOSS)
            unknown = not lost and DRAINED not in seen
            total.include(lost, unknown)
            groups[deployment].include(lost, unknown)
        return asdict(total), {key: asdict(value) for key, value in groups.items()}, late


def summarize(hours):
    totals = {key: 0 for key in asdict(Counts())}
    complete = 0
    for row in hours:
        for key in totals:
            totals[key] += row[key]
        complete += int(row["coverage_complete"])
    return dict(totals, complete_hours=complete, expected_hours=24, partial=complete != 24,
                metric_version=VERSION)
