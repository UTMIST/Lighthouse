"""Misty recording cohorts. All boundaries use integer Unix nanoseconds in UTC."""
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

SECOND = 10**9
HOUR = 3600 * SECOND
DAY = 24 * HOUR
CORRECTION = 6 * DAY
TIMELINE = 7 * DAY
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
        self.starts = {}
        self.start_evidence = defaultdict(set)
        self.late_starts = defaultdict(set)
        self.outcomes = defaultdict(list)
        self.gaps = set()
        trace_refs = defaultdict(dict)
        trace_only = []
        for row in rows:
            accepted = int(row["accepted_ns"])
            source = timestamp(row["time"])
            if accepted > as_of:
                continue
            event = row["event_name"]
            ref = row.get("support_ref")
            trace = row.get("trace_id")
            if ref and trace:
                # After two distinct references have arrived, this trace is
                # ambiguous at every later cutoff. Keep the earliest two even
                # when Core returns events out of acceptance order.
                refs = trace_refs[trace]
                refs[ref] = min(accepted, refs.get(ref, accepted))
                if len(refs) > 2:
                    del refs[max(refs, key=refs.get)]
            if event in GAPS or int(row.get("dropped_before") or 0) > 0:
                self.gaps.add(source // HOUR * HOUR)
            if event == START:
                if not ref:
                    self.gaps.add(source // HOUR * HOUR)
                    continue
                hour = source // HOUR * HOUR
                if accepted > hour + HOUR + CORRECTION:
                    self.late_starts[hour].add(row["event_id"])
                    continue
                # A correction can move the cohort earlier. The original
                # observation must still exist until its own retention cutoff.
                self.start_evidence[hour].add(ref)
                key = (source, row["event_id"], row.get("deployment") or "unknown")
                if ref not in self.starts or key < self.starts[ref]:
                    self.starts[ref] = key
            if event in LOSS or event == DRAINED:
                outcome = (source, accepted, event, row["event_id"])
                if ref:
                    self.outcomes[ref].append(outcome)
                elif trace:
                    trace_only.append((trace, outcome))
        for trace, outcome in trace_only:
            refs = trace_refs[trace]
            for ref in refs:
                if ref not in self.starts:
                    continue
                start = self.starts[ref][0]
                deadline = start // HOUR * HOUR + HOUR + CORRECTION
                visible = [key for key, arrival in refs.items() if arrival <= deadline]
                if visible == [ref]:
                    self.outcomes[ref].append(outcome)
        self.hours = defaultdict(list)
        for ref, (start, _, deployment) in self.starts.items():
            hour = start // HOUR * HOUR
            self.hours[hour].append((ref, start, deployment))

    def hour(self, hour):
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
        return asdict(total), {key: asdict(value) for key, value in groups.items()}, len(late)


def summarize(hours):
    totals = {key: 0 for key in asdict(Counts())}
    complete = 0
    for row in hours:
        for key in totals:
            totals[key] += row[key]
        complete += int(row["coverage_complete"])
    return dict(totals, complete_hours=complete, expected_hours=24, partial=complete != 24,
                metric_version=VERSION)
