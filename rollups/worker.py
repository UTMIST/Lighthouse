import fcntl
import hashlib
import json
import sqlite3
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

from .archive import archive_cursor
from .metric import (CORRECTION, DAY, HOUR, MAX_SOURCE_CLOCK_LEAD, OPERATION, TIMELINE, TRACE_WINDOW, VERSION,
                     Cohorts, iso, summarize, timestamp)
from .store import Point, string

COUNT_KEYS = ("observed", "affected", "unknown_outcome")
REVISION_FIELDS = COUNT_KEYS + ("coverage_complete", "coverage_reason", "final", "metric_version")
STREAM_TRAFFIC = {"pilot": "synthetic", "staging": "synthetic", "production": "live"}
TRACE_TABLE = """CREATE TABLE IF NOT EXISTS trace_refs(
    trace BLOB NOT NULL, ref BLOB NOT NULL, accepted_ns INTEGER NOT NULL,
    hour INTEGER NOT NULL, PRIMARY KEY(trace,ref,hour)) WITHOUT ROWID"""


def enrollment(state):
    first, hour, day = (state.get(k) for k in ("first_hour", "next_hour", "next_day"))
    if (any(type(n) is not int or n < 0 for n in (first, hour, day)) or
            first % HOUR or hour % HOUR or day % DAY or hour < first or not first // DAY * DAY <= day <= hour):
        raise ValueError("inconsistent enrollment cursor")
    return first, hour, day


def revision_digest(fields, deployments):
    canonical = json.dumps([fields, deployments], sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


def validate_revision(group):
    """Validate the complete latest group, including previously finalized totals."""
    total = total_row(group)
    reason = total.get("coverage_reason")
    if (total.get("deployment") != "all" or total.get("producer") != "misty" or
            total.get("environment") not in STREAM_TRAFFIC or
            total.get("traffic") != STREAM_TRAFFIC[total["environment"]] or
            total.get("operation") != OPERATION or total.get("metric") != VERSION or
            total.get("metric_version") != VERSION or
            reason not in ("unknown", "verified", "reported_gap", "inputs_expired") or
            total.get("coverage_complete") is not (reason == "verified") or
            type(total.get("final")) is not bool or reason == "inputs_expired" and not total["final"]):
        raise RuntimeError("invalid hourly revision metadata")
    shared = ("producer", "environment", "traffic", "operation", "metric", "metric_version",
              "coverage_reason", "digest")
    deployments = {}
    for row in group:
        if (any(row.get(k) != total.get(k) for k in shared) or
                row.get("coverage_complete") is not total["coverage_complete"] or
                row.get("final") is not total["final"]):
            raise RuntimeError("inconsistent hourly revision metadata")
        if (any(type(row.get(k)) is not int or row[k] < 0 for k in COUNT_KEYS) or
                row["affected"] + row["unknown_outcome"] > row["observed"]):
            raise RuntimeError("invalid hourly revision counts")
        if row is total:
            continue
        name = row.get("deployment")
        if row.get("kind") != "deployment" or not isinstance(name, str) or not name or name in deployments:
            raise RuntimeError("invalid hourly revision deployment")
        deployments[name] = {k: row[k] for k in COUNT_KEYS}
    if any(total[k] != sum(counts[k] for counts in deployments.values()) for k in COUNT_KEYS):
        raise RuntimeError("hourly revision total differs from deployment counts")
    fields = {k: total[k] for k in REVISION_FIELDS}
    if total.get("digest") != revision_digest(fields, deployments):
        raise RuntimeError("hourly revision digest mismatch")


def latest_revisions(rows):
    """A complete revision's total and all of its deployments are written in one request."""
    revisions = {}
    for row in rows:
        hour, rev = timestamp(row["time"]), row.get("revision")
        if (hour % HOUR or not isinstance(rev, str) or len(rev) != 16 or
                not rev.isascii() or not rev.isdecimal() or int(rev) == 0):
            raise RuntimeError("invalid hourly revision identity")
        if hour not in revisions or rev > revisions[hour][0]:
            revisions[hour] = (rev, [])
        if rev == revisions[hour][0]:
            revisions[hour][1].append(row)
    for _, group in revisions.values():
        validate_revision(group)
    return {hour: group for hour, (_, group) in revisions.items()}


def total_row(group):
    rows = [r for r in group if r.get("kind") == "total"]
    if len(rows) != 1:
        raise RuntimeError("incomplete hourly revision")
    return rows[0]


@contextmanager
def state_db(directory, stream):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / (stream + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        db = sqlite3.connect(directory / (stream + ".sqlite"))
        try:
            db.execute("CREATE TABLE IF NOT EXISTS progress(key TEXT PRIMARY KEY, ns INTEGER NOT NULL)")
            yield db
            db.commit()
        finally:
            db.close()


class Worker:
    def __init__(self, store, state, environment, traffic):
        if environment not in STREAM_TRAFFIC or traffic != STREAM_TRAFFIC[environment]:
            raise ValueError("unsupported Misty environment and traffic combination")
        self.store = store
        self.state = state
        self.daily = environment == "production"
        self.tags = {"producer": "misty", "environment": environment, "traffic": traffic}
        self.scope = " AND ".join(k + "=" + string(v) for k, v in self.tags.items())
        self.metric_tags = dict(self.tags, metric=VERSION, operation=OPERATION)
        self.publications = []
        self.checkpoint = dict(self.state.execute("SELECT key, ns FROM progress"))
        if self.checkpoint:
            enrollment(self.checkpoint)
            if self.daily:
                # Catch-up must not make a future archive position look valid.
                archive_cursor(self.checkpoint)

    def save(self, **kwargs):
        for name, value in kwargs.items():
            self.state.execute("INSERT INTO progress VALUES(?,?) ON CONFLICT(key) DO UPDATE SET ns=excluded.ns",
                               (name, value))
        self.state.commit()
        self.checkpoint.update(kwargs)

    def remember_heads(self, rows):
        self.state.executemany("""
            INSERT INTO hourly_heads VALUES(?,?,?) ON CONFLICT(hour) DO UPDATE SET
            revision=excluded.revision,digest=excluded.digest WHERE revision!=excluded.revision""",
            ((hour, int(revision), bytes.fromhex(digest)) for hour, revision, digest in rows))

    def check_history(self, groups, read_start, cohorts, scan):
        # A progress-only or evidence-only cursor acquires history tables on the
        # first scan. Never silently rebuild a missing checkpoint thereafter.
        if (("head_count" in self.checkpoint) != ("trace_count" in self.checkpoint) or
                "late_count" in self.checkpoint and "head_count" not in self.checkpoint or
                "head_count" in self.checkpoint and "evidence_count" not in self.checkpoint):
            raise RuntimeError("incomplete rollup history checkpoint")
        if "head_count" not in self.checkpoint:
            self.state.execute("""CREATE TABLE IF NOT EXISTS hourly_heads(
                hour INTEGER PRIMARY KEY, revision INTEGER NOT NULL, digest BLOB NOT NULL)""")
            self.state.execute(TRACE_TABLE)
        if "late_count" not in self.checkpoint:
            self.state.execute("""CREATE TABLE IF NOT EXISTS late_ids(
                hour INTEGER NOT NULL, event BLOB NOT NULL, PRIMARY KEY(hour,event)) WITHOUT ROWID""")
        head_count, = self.state.execute("SELECT count(*) FROM hourly_heads").fetchone()
        trace_count, = self.state.execute("SELECT count(*) FROM trace_refs").fetchone()
        late_count, = self.state.execute("SELECT count(*) FROM late_ids").fetchone()
        if (head_count != self.checkpoint.get("head_count", 0) or
                trace_count != self.checkpoint.get("trace_count", 0) or
                late_count != self.checkpoint.get("late_count", 0)):
            raise RuntimeError("rollup history differs from its checkpoint")
        # A higher complete revision can be the result of a lost write
        # acknowledgement. An older or changed one cannot prove prior counts.
        heads = {hour: total_row(group) for hour, group in groups.items()}
        for hour, revision, digest in self.state.execute("SELECT * FROM hourly_heads WHERE hour>=?", (read_start,)):
            row = heads.get(hour)
            if (row is None or int(row["revision"]) < revision or
                    int(row["revision"]) == revision and row["digest"] != digest.hex()):
                raise RuntimeError(f"missing or changed hourly revision for {iso(hour)}")
        self.state.execute("DELETE FROM hourly_heads WHERE hour<?", (read_start,))
        self.remember_heads((h, row["revision"], row["digest"]) for h, row in heads.items())

        # A delayed tick must see the same conflicts as an on-time tick.
        # Keep all links the oldest observable cohort could still use.
        oldest_deadline = scan + HOUR + CORRECTION
        self.state.execute("DELETE FROM trace_refs WHERE hour<?", (oldest_deadline - TRACE_WINDOW,))
        # Older draft cursors combined different source hours for a pair.
        # Never invent a link between two clocks or discard an expired one.
        key = [r[1] for r in self.state.execute("PRAGMA table_info(trace_refs)") if r[5]]
        if key == ["trace", "ref"]:
            for trace, ref, accepted, hour in self.state.execute("SELECT * FROM trace_refs"):
                links = cohorts.trace_refs.get(trace, {}).get(ref, {})
                if hour not in links or accepted not in links.values():
                    raise RuntimeError("cannot rebuild trace history without the original timeline")
            # The history transaction rolls back if evidence verification fails.
            self.state.execute("DROP TABLE trace_refs")
            self.state.execute(TRACE_TABLE)
        elif key != ["trace", "ref", "hour"]:
            raise RuntimeError("unexpected trace history schema")
        prior = {}
        for trace, ref, accepted, hour in self.state.execute("SELECT * FROM trace_refs"):
            if trace in cohorts.trace_refs:
                prior[trace, ref, hour] = accepted
                cohorts.associate(trace, ref, accepted, hour)

        def additions():
            for trace, refs in cohorts.trace_refs.items():
                for ref, hours in refs.items():
                    for hour, accepted in hours.items():
                        if prior.get((trace, ref, hour)) != accepted:
                            yield trace, ref, accepted, hour

        self.state.executemany("INSERT OR REPLACE INTO trace_refs VALUES(?,?,?,?)", additions())

    def check_evidence(self, records, cutoff, frozen, pending_cutoff):
        # A legacy cursor contains progress only. Once enrolled, never replace
        # a missing or truncated evidence table with an empty baseline.
        legacy = "evidence_count" not in self.checkpoint
        if legacy:
            self.state.execute("""
                CREATE TABLE IF NOT EXISTS evidence(
                    fingerprint BLOB PRIMARY KEY, hour INTEGER NOT NULL, owner BLOB
                ) WITHOUT ROWID""")
        elif self.state.execute("SELECT count(*) FROM evidence").fetchone()[0] != self.checkpoint["evidence_count"]:
            raise RuntimeError("rollup evidence count differs from its checkpoint")
        # First acceptance is immutable, but delivery can occur in any order.
        # Set inclusion allows delayed or corrective rows without allowing one
        # lost receipt to be replaced by another with the same aggregate count.
        active = {owner for _, owner in records.values() if owner is not None}
        retained = self.state.execute("SELECT fingerprint,hour,owner FROM evidence WHERE hour>?", (cutoff,))
        for fingerprint, hour, owner in retained:
            if records.pop(fingerprint, None) != (hour, owner):
                raise RuntimeError(f"missing retained timeline evidence for {iso(hour)}")
        # Only an existing aggregate can own an expired reference. The
        # previous tick may have saved its evidence but failed to publish.
        # A retry may already be reserved but not yet visible. Retire
        # owners only through the day reached by the pre-scan drain barrier,
        # with two timeline windows as a hard limit during prolonged outages.
        day = (pending_cutoff - TIMELINE) // DAY * DAY
        owners = {}
        # Newest first so a retained retry also keeps its earlier owner
        # after both starts leave the timeline on different UTC days.
        expired = self.state.execute("""
            SELECT fingerprint,hour,owner FROM evidence WHERE hour<=? AND hour>? AND owner IS NOT NULL
            ORDER BY hour DESC
        """, (cutoff, cutoff - TIMELINE))
        orphaned = []
        for key, hour, owner in expired:
            if frozen.get(hour) and (hour >= day or owner in active):
                active.add(owner)
                owners[owner] = hour
            else:
                orphaned.append((key,))
        # On the first upgraded scan only the surviving tail can identify
        # starts represented in a legacy hourly aggregate.
        if legacy:
            for hour, owner in records.values():
                if owner is not None and hour >= day and frozen.get(hour):
                    owners[owner] = min(owners.get(owner, hour), hour)
        # A failed correction can checkpoint new starts alongside previously
        # counted ones. If those cannot all belong to the published total,
        # guessing which reference moved would corrupt a later cohort.
        for hour, claimed in Counter(owners.values()).items():
            if claimed > frozen[hour]:
                raise RuntimeError(f"ambiguous recording ownership for {iso(hour)}")
        self.state.executemany("DELETE FROM evidence WHERE fingerprint=?", orphaned)
        self.state.execute("DELETE FROM evidence WHERE hour<=? AND (owner IS NULL OR hour<=?)",
                           (cutoff, cutoff - TIMELINE))
        # A frozen revision cannot acquire a newly delivered start.
        self.state.executemany("INSERT INTO evidence VALUES(?,?,?)",
                               ((key, hour, owner) for key, (hour, owner) in records.items()
                                if hour > cutoff or (owner is not None and hour >= day and
                                                     (hour not in frozen or legacy and frozen[hour]))))
        return owners

    def checkpoint_scan(self, results, earliest_hour, next_hour, cutoff):
        # An outstanding reservation can move a recording and its late
        # outcomes to an earlier hour. Recompute provisional associations
        # while the full hour is visible. At expiry retain unseen IDs but
        # let a surviving retry correct an uncommitted reassignment.
        self.state.execute("DELETE FROM late_ids WHERE hour<?", (earliest_hour,))
        assignments = {hashlib.sha256(event.encode()).digest(): hour
                       for hour, (_, _, late) in results.items() for event in late}
        pending = self.state.execute("SELECT hour,event FROM late_ids WHERE hour>=?", (next_hour,))
        stale = [(hour, event) for hour, event in pending
                 if assignments.get(event, hour if hour <= cutoff else None) != hour]
        self.state.executemany("DELETE FROM late_ids WHERE hour=? AND event=?", stale)
        self.state.executemany("INSERT OR IGNORE INTO late_ids VALUES(?,?)",
                               ((hour, event) for event, hour in assignments.items()))
        counts = dict(self.state.execute("SELECT hour,count(*) FROM late_ids GROUP BY hour"))
        # Commit before publishing. A lost Core acknowledgement must still
        # leave the inputs of an ambiguously committed revision protected.
        self.save(evidence_count=self.state.execute("SELECT count(*) FROM evidence").fetchone()[0],
                  trace_count=self.state.execute("SELECT count(*) FROM trace_refs").fetchone()[0],
                  head_count=self.state.execute("SELECT count(*) FROM hourly_heads").fetchone()[0],
                  late_count=sum(counts.values()))
        return counts

    def publish_late(self, counts, scan):
        if not counts:
            return
        # Retry even when the timeline has expired. A legacy count may
        # include IDs already expired at upgrade, so keep it as a floor.
        scope = self.scope + " AND metric=" + string(VERSION) + " AND operation=" + string(OPERATION)
        rows = self.store.read_hours(min(counts), max(counts) + HOUR, scope, "late_arrivals")
        published = {timestamp(row["time"]): row["late_count"] for row in rows}
        points = [Point("late_arrivals", self.metric_tags, {"late_count": count}, hour)
                  for hour, count in counts.items() if count > published.get(hour, 0)]
        if points:
            self.store.write("hourly", points)
        if min(counts) < scan:
            self.state.execute("DELETE FROM late_ids WHERE hour<?", (scan,))
            self.save(late_count=self.state.execute("SELECT count(*) FROM late_ids").fetchone()[0])

    def publish(self, hour, group, total, deployments, coverage, reason, final):
        fields = dict(total, coverage_complete=coverage, coverage_reason=reason, final=final, metric_version=VERSION)
        digest = revision_digest(fields, deployments)
        if group and total_row(group)["digest"] == digest:
            return group
        number = int(group[0]["revision"]) + 1 if group else 1
        revision = f"{number:016d}"
        tags = dict(self.metric_tags, revision=revision)
        entries = [("total", "all", fields)]
        entries.extend(("deployment", name, dict(fields, **counts)) for name, counts in sorted(deployments.items()))
        rows, lines = [], []
        for kind, deployment, values in entries:
            dimensions = dict(tags, kind=kind, deployment=deployment)
            data = dict(values, digest=digest)
            rows.append(dict(data, **dimensions, time=iso(hour)))
            lines.append(Point("workload_hours", dimensions, data, hour))
        self.publications.extend(lines)
        if len(self.publications) >= 1000:
            self.flush()
        return rows

    def flush(self):
        if self.publications:
            points, self.publications = self.publications, []
            self.store.write("hourly", points)
            self.remember_heads((p.ns, p.tags["revision"], p.fields["digest"])
                                for p in points if p.tags["kind"] == "total")
            self.save(head_count=self.state.execute("SELECT count(*) FROM hourly_heads").fetchone()[0])

    def read_revisions(self, start, end):
        scope = self.scope + " AND metric=" + string(VERSION)
        return latest_revisions(self.store.read_hours(start, end, scope))

    def daily_inputs(self, day, earliest, groups):
        # Read back even revisions just written in this tick. Permanent daily
        # counts must come from complete, confirmed hourly data in Core.
        start, end = max(day, earliest), day + DAY
        if start >= end:
            return []
        persisted = self.read_revisions(start, end)
        inputs = []
        for hour in range(start, end, HOUR):
            if hour not in persisted:
                raise RuntimeError(f"missing finalized hour {iso(hour)}")
            actual, expected = total_row(persisted[hour]), total_row(groups[hour])
            if not actual["final"] or any(actual[k] != expected[k] for k in ("revision", "digest")):
                raise RuntimeError(f"changed finalized hour {iso(hour)}")
            inputs.append(actual)
        return inputs

    def read_day(self, day):
        rows = self.store.read_days(day, day + DAY)
        if not rows:
            return None
        row = rows[0]
        if (len(rows) != 1 or row.get("producer") != "misty" or row.get("metric_version") != VERSION or
                not isinstance(row.get("time"), str) or timestamp(row["time"]) != day or
                any(type(row.get(k)) is not int or row[k] < 0 for k in (*COUNT_KEYS, "complete_hours", "expected_hours")) or
                row["affected"] + row["unknown_outcome"] > row["observed"] or
                row["expected_hours"] != 24 or row["complete_hours"] > 24 or
                row.get("partial") is not (row["complete_hours"] < 24)):
            raise RuntimeError(f"invalid daily result for {iso(day)}")
        return row

    def tick(self, now, since=None):
        # Retention advances during enrollment, daily reads and the intake
        # drain as well as during the timeline query.
        started = time.monotonic_ns()
        current = now // HOUR * HOUR
        if "first_hour" not in self.checkpoint:
            first = (since if since is not None else current) // HOUR * HOUR
            if first < 0:
                raise ValueError("enrollment precedes the Unix epoch")
            if first > current:
                raise ValueError("enrollment begins in the future")
            if self.store.has_history(self.scope, self.daily):
                raise RuntimeError("missing enrollment cursor for an existing rollup stream")
            self.save(first_hour=first, next_hour=first, next_day=first // DAY * DAY)
        first, next_hour = self.checkpoint["first_hour"], self.checkpoint["next_hour"]
        if since is not None and since // HOUR * HOUR != first:
            raise ValueError("enrollment already exists with a different first hour")
        if current < first:
            raise ValueError("clock precedes enrollment")
        if next_hour > current:
            raise ValueError("enrollment cursor ahead of current hour")
        if self.daily and self.checkpoint["next_day"] > first // DAY * DAY:
            previous = self.checkpoint["next_day"] - DAY
            if self.read_day(previous) is None:
                raise RuntimeError(f"missing committed daily result for {iso(previous)}")
        # Below the 30-day boundary the daily reader records missing hours directly.
        earliest_hour = max(first, ((now - 30 * DAY) // HOUR + 1) * HOUR)
        scan = max(first, (now - TIMELINE) // HOUR * HOUR)
        # Establish the drain barrier before reading timelines. New observations subsequently
        # accepted have a later arrival than every closed deadline for this tick.
        pending_cutoff = now
        if next_hour + HOUR + CORRECTION <= now:
            pending_cutoff = self.store.drained_through(now)
        rows = self.store.timeline(max(scan, now - TIMELINE + 1), now + MAX_SOURCE_CLOCK_LEAD + 1, self.scope)
        cohorts = Cohorts(rows, now)
        scanned_at = now + (time.monotonic_ns() - started)
        # A delayed job can resume across Core's query file limit using short disjoint ranges.
        groups = {}
        # Include frozen owners still needed by a retry across UTC midnight.
        read_start = max(earliest_hour, min(next_hour, scan - TIMELINE,
                                            self.checkpoint["next_day"] if self.daily else scan))
        for start in range(read_start, current, DAY):
            groups.update(self.read_revisions(start, min(start + DAY, current)))
        # Validate retained inputs before publishing any revision. An empty
        # result from a recreated table cannot disprove a previous observation.
        for hour in range(read_start, min(current, next_hour), HOUR):
            if hour not in groups or not total_row(groups[hour])["final"]:
                raise RuntimeError(f"missing finalized hour {iso(hour)}")
        for hour, group in groups.items():
            prior = total_row(group)
            if prior["final"] or hour <= scanned_at - TIMELINE:
                continue
            if (prior["observed"] > len(cohorts.start_evidence[hour]) or
                    prior["coverage_reason"] == "reported_gap" and hour not in cohorts.gaps):
                raise RuntimeError(f"missing retained timeline evidence for {iso(hour)}")
        cutoff = scanned_at - TIMELINE
        frozen = {h: total_row(group)["observed"] for h, group in groups.items() if h <= cutoff}
        next_hour = max(next_hour, earliest_hour)
        hours = range(max(earliest_hour, min(scan, next_hour)), current, HOUR)
        with self.state:
            self.check_history(groups, read_start, cohorts, scan)
            owners = self.check_evidence(cohorts.evidence, cutoff, frozen, pending_cutoff)
            cohorts.resolve(owners, frozen)
            results = {hour: cohorts.hour(hour) for hour in hours}
            late_counts = self.checkpoint_scan(results, earliest_hour, next_hour, cutoff)
        cover = {timestamp(r["time"]): r for r in self.store.read_hours(scan, current, self.scope, "coverage_hours")}
        for hour, (total, deployments, _) in results.items():
            group = groups.get(hour, [])
            prior = total_row(group) if group else {}
            if not prior.get("final"):
                expired = hour <= scanned_at - TIMELINE
                deadline = hour + HOUR + CORRECTION
                final = expired or deadline <= pending_cutoff and deadline <= now
                attestation = cover.get(hour, {})
                complete = (not expired and hour not in cohorts.gaps and
                            all(attestation.get(k) is True for k in ("producer_continuous", "pipeline_continuous", "no_drops")))
                reason = "verified" if complete else "unknown"
                if hour in cohorts.gaps:
                    reason = "reported_gap"
                if expired:
                    # The retained slice of an expired hour would silently lower the prior counts.
                    # Keep its last full provisional observation and force incomplete coverage.
                    reason = "inputs_expired"
                    if prior:
                        total = {k: prior[k] for k in COUNT_KEYS}
                        deployments = {r["deployment"]: {k: r[k] for k in COUNT_KEYS}
                                       for r in group if r["kind"] == "deployment"}
                groups[hour] = self.publish(hour, group, total, deployments, complete, reason, final)
            if hour == next_hour and total_row(groups[hour])["final"]:
                next_hour += HOUR
        self.flush()
        # Only confirmed final cohorts have stable assignments. Keep other
        # late IDs in the cursor while the pre-scan drain blocks closure.
        self.publish_late({h: n for h, n in late_counts.items() if h < next_hour}, scan)
        self.save(next_hour=next_hour)
        if self.daily:
            day = self.checkpoint["next_day"]
            while day + DAY <= next_hour:
                summary = summarize(self.daily_inputs(day, earliest_hour, groups))
                stored = self.read_day(day)
                # If an outage outlived hourly retention, the already committed daily row
                # is the authoritative record. The cursor may have lagged that commit.
                inputs_retained = max(day, first) >= earliest_hour
                if stored is None:
                    self.store.write("daily", [Point("service_days", {"producer": "misty"}, summary, day)])
                    stored = self.read_day(day)
                    inputs_retained = True
                if stored is None or inputs_retained and any(stored[k] != v for k, v in summary.items()):
                    raise RuntimeError(f"immutable daily result differs for {iso(day)}")
                day += DAY
                self.save(next_day=day)
        return {"stream": self.tags, "next_hour": iso(next_hour), "next_day": iso(self.checkpoint["next_day"]),
                "enrolled": iso(first), "evidence_count": self.checkpoint["evidence_count"],
                "trace_count": self.checkpoint["trace_count"], "head_count": self.checkpoint["head_count"],
                "late_count": self.checkpoint["late_count"]}
