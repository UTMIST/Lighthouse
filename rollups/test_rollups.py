from contextlib import closing
import copy
from email.message import Message
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from rollups import archive
from rollups.__main__ import main
from rollups.metric import CORRECTION, DAY, HOUR, SECOND, TIMELINE, Cohorts, iso, timestamp
from rollups.store import Influx, Point
from rollups.worker import Worker, latest_revisions, state_db, total_row


def in_scope(row, scope):
    return all(f"{key}='{row[key]}'" in scope for key in ("producer", "environment", "traffic"))


class MemoryStore:
    prefix = "disposable"

    def __init__(self):
        self.events = []
        self.tables = {}
        self.pending = None
        self.barriers = []

    def drained_through(self, through_ns):
        self.barriers.append(through_ns)
        return through_ns if self.pending is None else min(through_ns, self.pending - 1)

    def timeline(self, start, end, scope):
        return [r for r in self.events if in_scope(r, scope)
                and start <= timestamp(r["time"]) < end]

    def write(self, tier, points):
        for p in points:
            self.tables.setdefault(p.table, {})[p.ns, tuple(sorted(p.tags.items()))] = dict(p.tags, **p.fields,
                                                                                              time=iso(p.ns))

    def bounded(self, table, start, end):
        return [v for (ns, _), v in sorted(self.tables.get(table, {}).items()) if start <= ns < end]

    def has_history(self, scope, daily):
        return (any(in_scope(r, scope) for r in self.tables.get("workload_hours", {}).values()) or
                daily and bool(self.tables.get("service_days")))

    def read_hours(self, start, end, scope, table="workload_hours"):
        return [r for r in self.bounded(table, start, end) if in_scope(r, scope)]

    def read_days(self, start, end):
        return self.bounded("service_days", start, end)


def event(ref, name, source, arrived=None, deployment="first", traffic="live", trace=None, id=None,
          producer="misty", environment=None, operation="recording"):
    environment = environment or ("pilot" if traffic == "synthetic" else "production")
    return dict(support_ref=ref, trace_id=trace or ref, event_id=id or str((ref, name, source)), event_name=name,
                deployment=deployment, operation=operation, time=iso(source), accepted_ns=source if arrived is None else arrived,
                producer=producer, environment=environment, traffic=traffic)


class RollupTest(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.day = timestamp("2026-02-28T00:00:00Z")
        self.hour = self.day + 23 * HOUR
        self.deadline = self.hour + HOUR + CORRECTION

    def tick(self, now, stream="production", since=None):
        with state_db(self.temp.name, stream) as state:
            w = Worker(self.store, state, stream, "live" if stream == "production" else "synthetic")
            return w.tick(now, self.day if since is None else since)

    def latest(self, hour, stream="production"):
        traffic = "live" if stream == "production" else "synthetic"
        scope = f"producer='misty' AND environment='{stream}' AND traffic='{traffic}'"
        rows = self.store.read_hours(hour, hour + HOUR, scope)
        return total_row(latest_revisions(rows)[hour])

    def test_missing_timeline_cannot_replace_provisional_loss_or_advance_cursor(self):
        for stream, traffic in (("production", "live"), ("staging", "synthetic")):
            tags = dict(producer="misty", environment=stream, traffic=traffic)
            self.store.events = [event("incident", "capture.started", self.hour, **tags),
                                 event("incident", "capture.voice_lost", self.hour + 1, **tags)]
            proof = dict(producer_continuous=True, pipeline_continuous=True, no_drops=True)
            self.store.write("hourly", [Point("coverage_hours", tags, proof, self.hour)])
            self.tick(self.deadline - 1, stream)
            prior = self.latest(self.hour, stream)
            self.assertEqual((prior["observed"], prior["affected"], prior["final"]), (1, 1, False))
            with state_db(self.temp.name, stream) as db:
                before = dict(db.execute("SELECT * FROM progress"))
            reader = Influx.__new__(Influx)
            for columns in (set(), {"time", "event_id", "producer", "environment", "traffic",
                                    "accepted_ns", "event_name"}):
                with patch.object(reader, "columns", return_value=columns), \
                     patch.object(self.store, "timeline", reader.timeline), \
                     self.assertRaisesRegex(RuntimeError, "timeline schema"):
                    self.tick(self.deadline, stream)
                self.assertEqual(prior, self.latest(self.hour, stream))
                self.assertFalse(self.store.read_days(self.day, self.day + DAY))
                with state_db(self.temp.name, stream) as db:
                    self.assertEqual(before, dict(db.execute("SELECT * FROM progress")))
        self.tick(self.deadline, "staging")
        self.assertEqual(self.latest(self.hour, "staging")["affected"], 1)

    def test_write_requires_the_core_no_content_acknowledgement(self):
        store = Influx.__new__(Influx)
        store.url, store.token, store.prefix = "http://localhost", "fake", "sample"
        point = Point("workload_hours", {"producer": "misty"}, {"observed": 1}, self.hour)
        with patch("rollups.store.urlopen") as send:
            response = send.return_value.__enter__.return_value
            response.headers = Message()
            response.status = 200
            response.read.return_value = b'{"error":"unavailable"}'
            with self.assertRaisesRegex(RuntimeError, "Core HTTP"):
                store.write("hourly", [point])
            response.status = 204
            response.read.return_value = b""
            store.write("hourly", [point])

    def test_empty_recreated_timeline_cannot_replace_retained_starts(self):
        self.store.events = [event("r", "capture.started", self.hour),
                             event("r", "capture.voice_lost", self.hour + 1)]
        self.tick(self.deadline - 1)
        prior = self.latest(self.hour)
        self.store.events.clear()
        with self.assertRaisesRegex(RuntimeError, "retained timeline evidence"):
            self.tick(self.deadline)
        self.assertEqual(self.latest(self.hour), prior)
        self.assertFalse(self.store.read_days(self.day, self.day + DAY))
        self.tick(self.hour + TIMELINE + 1)
        total = self.latest(self.hour)
        self.assertEqual((total["observed"], total["affected"], total["coverage_reason"]),
                         (1, 1, "inputs_expired"))

    def test_missing_outcome_or_substituted_reference_cannot_finalize_or_advance(self):
        events = [event("r", "capture.started", self.hour, trace="t"),
                  event(None, "capture.voice_lost", self.hour + HOUR, trace="t"),
                  event(None, "capture.drained", self.hour + HOUR + 1, trace="t")]
        self.store.events = events
        self.tick(self.deadline - 1)
        original = self.latest(self.hour)
        self.assertEqual(original["affected"], 1)
        with state_db(self.temp.name, "production") as db:
            progress = dict(db.execute("SELECT * FROM progress"))
        for changed in ([events[0], events[2]], [events[0], events[1]],
                        [dict(events[0], support_ref="other"), *events[1:]],
                        [events[0], dict(events[1], trace_id="changed"), events[2]]):
            self.store.events = changed
            with self.subTest(changed=changed), self.assertRaisesRegex(RuntimeError, "retained timeline evidence"):
                self.tick(self.deadline)
            self.assertEqual(self.latest(self.hour), original)
            self.assertFalse(self.store.read_days(self.day, self.day + DAY))
            with state_db(self.temp.name, "production") as db:
                self.assertEqual(dict(db.execute("SELECT * FROM progress")), progress)
        # Deliveries with an older first-acceptance time may appear out of order.
        self.store.events = events + [event("second", "capture.started", self.hour + 1)]
        self.tick(self.deadline)
        row, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual((row["observed"], row["affected"]), (2, 1))

    def test_ambiguous_publish_does_not_forget_the_retained_inputs(self):
        self.store.events = [event("r", "capture.started", self.hour)]
        with patch.object(self.store, "write", side_effect=OSError), self.assertRaises(OSError):
            self.tick(self.deadline - 1)
        self.store.events.clear()
        with self.assertRaisesRegex(RuntimeError, "retained timeline evidence"):
            self.tick(self.deadline)
        self.assertFalse(self.store.tables)

    def test_expired_earliest_start_keeps_ownership_through_last_hour_of_utc_day(self):
        ref = "2026-02-28-" + "2" * 16
        self.store.events = [event(ref, "capture.started", self.day + 1),
                             event(ref, "capture.started", self.hour, deployment="retry"),
                             event(None, "capture.voice_lost", self.hour + 1, trace=ref)]
        self.tick(self.deadline - HOUR // 4)
        self.assertEqual(self.latest(self.day)["affected"], 1)
        self.assertEqual(self.latest(self.hour)["observed"], 0)
        self.tick(self.deadline + HOUR // 4)
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual((daily["observed"], daily["affected"]), (1, 1))
        self.assertEqual(self.latest(self.hour)["observed"], 0)
        result = self.tick(self.day + TIMELINE + DAY)
        self.assertEqual(result["evidence_count"], 0)

    def test_cross_midnight_retry_keeps_earliest_owner_even_when_delivery_is_pending(self):
        for stream, traffic in (("production", "live"), ("staging", "synthetic")):
            tags = dict(environment=stream, traffic=traffic)
            first, second = self.day + DAY - 1, self.hour + DAY
            ref = "2026-02-28-" + "a" * 16
            retry = event(ref, "capture.started", second, self.deadline + 1, **tags)
            self.store.events = [event(ref, "capture.started", first, **tags)]
            self.tick(self.deadline, stream)
            # Exercise both a visible retry and a reservation held past the
            # end of the first start's source day.
            if stream == "staging":
                self.store.events.append(retry)
            else:
                self.store.pending = retry["accepted_ns"]
            self.tick(self.deadline + DAY + 1, stream)
            if self.store.pending:
                self.assertFalse(self.latest(second, stream)["final"])
                self.store.pending = None
                self.store.events.append(retry)
            self.tick(self.deadline + DAY + 2, stream)
            self.assertEqual(self.latest(self.hour, stream)["observed"], 1)
            self.assertEqual(self.latest(second, stream)["observed"], 0)
        self.assertEqual([r["observed"] for r in self.store.read_days(self.day, self.day + 2 * DAY)], [1, 0])

    def test_expired_midnight_retry_cannot_claim_an_unrelated_recording(self):
        midnight = self.day + DAY
        later = self.hour + DAY
        for stream, traffic in (("production", "live"), ("staging", "synthetic")):
            tags = dict(environment=stream, traffic=traffic)
            self.store.events = [event("a", "capture.started", midnight - SECOND, **tags),
                                 event("a", "capture.started", midnight + 1, **tags),
                                 event("b", "capture.started", midnight + 2, **tags),
                                 event("c", "capture.started", later, **tags),
                                 event("c", "capture.voice_lost", later + SECOND, midnight + TIMELINE, **tags)]
            self.tick(self.hour + DAY, stream)
            self.tick(self.deadline + HOUR, stream)
            # Neither start for A is visible. B owns the only recording
            # counted in the second hour, even after restarting the worker.
            self.tick(midnight + TIMELINE + SECOND, stream)
            self.tick(midnight + TIMELINE + HOUR, stream)
            self.assertEqual([self.latest(h, stream)["observed"] for h in (self.hour, midnight)], [1, 1])
            self.assertEqual(self.latest(later, stream)["affected"], 1)
            result = self.tick(midnight + TIMELINE + DAY, stream)
            self.assertEqual(result["evidence_count"], 0)
        self.assertEqual([r["affected"] for r in self.store.read_days(self.day, midnight + DAY)], [0, 1])

    def test_expiry_cannot_turn_an_ambiguous_trace_into_a_voice_loss(self):
        later = self.day + DAY
        for stream, traffic in (("staging", "synthetic"), ("production", "live")):
            tags = dict(environment=stream, traffic=traffic, trace="a" * 32)
            self.store.events = [event("old", "capture.started", self.day + 1, **tags),
                                 event("new", "capture.started", later + 1, **tags),
                                 event(None, "capture.voice_lost", later + 2, **tags)]
            self.tick(self.deadline - HOUR // 4, stream)
            self.assertEqual(self.latest(later, stream)["unknown_outcome"], 1)
            self.tick(self.deadline + HOUR, stream)
            final = self.latest(later, stream)
            self.assertEqual((final["affected"], final["unknown_outcome"], final["final"]), (0, 1, True))
            self.assertEqual(self.tick(later + 2 * TIMELINE + DAY, stream)["trace_count"], 0)

    def test_trace_window_includes_boundary_hour_even_after_delayed_restart(self):
        later = self.hour + TIMELINE
        deadline = self.day + 2 * TIMELINE
        for stream, traffic, delay in (("staging", "synthetic", 0), ("production", "live", 22 * HOUR)):
            tags = dict(environment=stream, traffic=traffic, trace="a" * 32)
            self.store.events = [event("old", "capture.started", self.day + 1, **tags),
                                 event("new", "capture.started", later + 1, **tags),
                                 event(None, "capture.voice_lost", later + 2, **tags)]
            self.tick(self.day + DAY, stream)
            self.tick(deadline - HOUR, stream)
            self.tick(deadline + delay, stream)
            final = self.latest(later, stream)
            self.assertEqual((final["affected"], final["unknown_outcome"], final["final"]), (0, 1, True))
        daily, = self.store.read_days(later // DAY * DAY, later + HOUR)
        self.assertEqual((daily["affected"], daily["unknown_outcome"]), (0, 1))

    def test_late_trace_link_cannot_extend_an_expired_conflict(self):
        later = self.day + 8 * DAY
        deadline = later + HOUR + CORRECTION
        for stream, traffic in (("production", "live"), ("staging", "synthetic")):
            tags = dict(environment=stream, traffic=traffic, trace="shared")
            self.store.events = [event("old", "capture.started", self.day + SECOND, **tags),
                                 event("new", "capture.started", later + SECOND, **tags),
                                 event(None, "capture.voice_lost", later + 2 * SECOND, **tags),
                                 event("old", "capture.drained", later + 3 * SECOND, deadline + SECOND, **tags)]
            for now in (self.day + HOUR, self.day + TIMELINE - HOUR, deadline - HOUR):
                self.tick(now, stream)
            if stream == "production":
                self.tick(deadline, stream)
            self.tick(deadline + 2 * SECOND, stream)
            final = self.latest(later, stream)
            self.assertEqual((final["affected"], final["unknown_outcome"], final["final"]), (1, 0, True))

    def test_trace_retry_retains_first_acceptance_per_source_hour(self):
        later = self.day + TIMELINE + DAY
        for trace in ("retry", "control"):
            self.store.events.extend([
                event("old-" + trace, "capture.started", self.day + 1, trace=trace),
                event("new-" + trace, "capture.started", later + 1, trace=trace, deployment=trace),
                event(None, "capture.voice_lost", later + 2, trace=trace, id="loss-" + trace),
            ])
        self.tick(self.day + HOUR)
        self.store.events.append(event("old-retry", "capture.started", self.hour + 1, trace="retry"))
        self.tick(self.day + DAY)
        with state_db(self.temp.name, "production") as db:
            rows = db.execute("SELECT accepted_ns,hour FROM trace_refs ORDER BY hour").fetchall()
        self.assertEqual(rows, [(self.day + 1, self.day)] * 2 + [(self.hour + 1, self.hour)])
        # The control falls outside the newer start's deadline window by one hour.
        # Only the repeated association should still prevent the join.
        self.tick(later + HOUR + CORRECTION)
        rows = self.store.bounded("workload_hours", later, later + HOUR)
        self.assertEqual({r["deployment"]: r["affected"] for r in rows if r["kind"] == "deployment"},
                         {"retry": 0, "control": 1})

    def test_pair_cursor_upgrade_requires_the_original_links(self):
        later = self.day + TIMELINE
        self.store.events = [event("a", "capture.started", self.day, trace="shared"),
                             event("a", "capture.drained", self.day + HOUR, trace="shared")]
        self.tick(self.day + 2 * HOUR)
        with state_db(self.temp.name, "production") as db:
            db.execute("ALTER TABLE trace_refs RENAME TO sample")
            db.execute("""CREATE TABLE trace_refs(trace BLOB, ref BLOB, accepted_ns INTEGER,
                          hour INTEGER, PRIMARY KEY(trace,ref)) WITHOUT ROWID""")
            db.execute("INSERT INTO trace_refs SELECT trace,ref,min(accepted_ns),max(hour) FROM sample GROUP BY trace,ref")
            db.execute("UPDATE progress SET ns=1 WHERE key='trace_count'")
            db.execute("DROP TABLE sample")
            before = list(db.iterdump())
        # The most recent marker remains visible, but an older acceptance
        # cannot be assigned to it. A failed migration must be reversible.
        with self.assertRaisesRegex(RuntimeError, "trace history"):
            self.tick(later + SECOND)
        with state_db(self.temp.name, "production") as db:
            self.assertEqual(list(db.iterdump()), before)
        self.assertEqual(self.tick(self.day + 3 * HOUR)["trace_count"], 2)
        self.assertEqual(self.tick(later + SECOND)["trace_count"], 2)

    def test_third_trace_reference_still_conflicts_after_earlier_links_expire(self):
        later = self.day + 9 * DAY
        self.store.events = [event(str(day), "capture.started", self.day + day * DAY + 1, trace="shared")
                             for day in (0, 1, 2, 9)]
        self.store.events.append(event(None, "capture.voice_lost", later + 2, trace="shared"))
        self.assertEqual(self.tick(self.day + 3 * DAY)["trace_count"], 3)
        self.tick(later + HOUR)
        self.tick(later + HOUR + CORRECTION)
        final = self.latest(later)
        self.assertEqual((final["affected"], final["unknown_outcome"], final["final"]), (0, 1, True))
        self.assertEqual(self.tick(later + 2 * TIMELINE + DAY)["trace_count"], 0)

    def test_first_scan_during_partial_expiry_keeps_the_visible_start_owner(self):
        ref = "2026-02-28-" + "3" * 16
        self.store.events = [event(ref, "capture.started", self.day + HOUR // 2),
                             event(ref, "capture.started", self.hour, deployment="retry"),
                             event(None, "capture.voice_lost", self.hour + 1, trace=ref)]
        # At first recovery, half past midnight still falls within retention.
        # A pending write keeps the last hour open past the first start's expiry.
        self.store.pending = self.deadline
        self.tick(self.deadline + HOUR // 4)
        self.assertEqual(self.latest(self.day)["observed"], 1)
        self.assertFalse(self.latest(self.hour)["final"])
        self.store.pending = None
        self.tick(self.deadline + HOUR)
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual((daily["observed"], daily["affected"]), (1, 1))
        self.assertTrue(daily["partial"])

    def test_earlier_delivery_during_expiry_cannot_move_work_to_a_frozen_hour(self):
        for stream, traffic in (("production", "live"), ("staging", "synthetic")):
            tags = dict(environment=stream, traffic=traffic)
            self.store.events = [event("other", "capture.started", self.day + 1, **tags),
                                 event("r", "capture.started", self.hour, **tags),
                                 event(None, "capture.voice_lost", self.hour + 1, trace="r", **tags)]
            self.store.pending = self.day + CORRECTION + HOUR
            self.tick(self.deadline - HOUR // 4, stream)
            self.store.events.append(event("r", "capture.started", self.day + HOUR // 2, self.store.pending, **tags))
            self.tick(self.deadline + HOUR // 4, stream)
            self.store.pending = None
            self.store.events.append(event("new", "capture.started", self.hour + 2, self.deadline, **tags))
            self.tick(self.deadline + HOUR, stream)
            self.assertEqual(self.latest(self.day, stream)["observed"], 1)
            later = self.latest(self.hour, stream)
            self.assertEqual((later["observed"], later["affected"]), (2, 1))
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual((daily["observed"], daily["affected"], daily["partial"]), (3, 1, True))

    def test_unpublished_expired_start_cannot_suppress_surviving_retry(self):
        self.store.events = [event("r", "capture.started", self.day),
                             event("r", "capture.started", self.hour),
                             event(None, "capture.voice_lost", self.hour + 1, trace="r")]
        with patch.object(self.store, "write", side_effect=OSError), self.assertRaises(OSError):
            self.tick(self.deadline - HOUR // 4)
        self.tick(self.deadline + HOUR)
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual((daily["observed"], daily["affected"], daily["partial"]), (1, 1, True))

    def test_repeated_starts_in_nonempty_hours_keep_their_first_owner(self):
        self.store.events = [event(ref, "capture.started", self.day + hour * HOUR)
                             for hour in range(4) for ref in ("repeated", f"new-{hour}")]
        self.tick(self.deadline - HOUR // 4)
        for hour in range(5):
            self.tick(self.deadline + hour * HOUR)
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual(daily["observed"], 5)

    def test_failed_move_into_nonempty_hour_stops_if_original_owners_are_ambiguous(self):
        self.store.events = [event("a", "capture.started", self.day + 1),
                             event("b", "capture.started", self.hour)]
        self.store.pending = self.day + CORRECTION + HOUR
        self.tick(self.deadline - HOUR)
        self.store.events.append(event("b", "capture.started", self.day + 2, self.store.pending))
        self.store.pending = None
        with patch.object(self.store, "write", side_effect=OSError), self.assertRaises(OSError):
            self.tick(self.deadline - HOUR // 4)
        with state_db(self.temp.name, "production") as db:
            before = list(db.iterdump())
        with self.assertRaisesRegex(RuntimeError, "ambiguous recording ownership"):
            self.tick(self.deadline + HOUR)
        with state_db(self.temp.name, "production") as db:
            self.assertEqual(list(db.iterdump()), before)
        self.assertFalse(self.store.read_days(self.day, self.day + DAY))

    def test_expiry_during_drain_prevents_verified_partial_hour(self):
        for stream, traffic, prior in (("production", "live", False), ("staging", "synthetic", True)):
            tags = dict(producer="misty", environment=stream, traffic=traffic)
            proof = dict(producer_continuous=True, pipeline_continuous=True, no_drops=True)
            self.store.write("hourly", [Point("coverage_hours", tags, proof, self.day)])
            self.store.events = [event("early", "capture.started", self.day, **tags),
                                 event("tail", "capture.started", self.day + HOUR // 2, **tags)]
            if prior:
                self.tick(self.day + DAY, stream)
            elapsed = 0

            def slow_drain(now):
                nonlocal elapsed
                elapsed += 2 * SECOND
                self.store.events.pop(0)  # Core expires the first start during the drain.
                return now

            with patch.object(self.store, "drained_through", side_effect=slow_drain), \
                    patch("rollups.worker.time.monotonic_ns", side_effect=lambda: elapsed):
                self.tick(self.day + TIMELINE - SECOND, stream)
            final = self.latest(self.day, stream)
            self.assertEqual((final["observed"], final["coverage_reason"], final["final"]),
                             (2 if prior else 1, "inputs_expired", True))

    def test_scan_crossing_retention_boundary_preserves_previous_owner(self):
        self.store.events = [event("r", "capture.started", self.day + 1),
                             event("r", "capture.started", self.day + 2 * HOUR)]
        self.store.pending = self.day + 1
        self.tick(self.deadline - HOUR // 4)
        self.store.pending = None
        # Core evaluates its source cutoff after the worker sampled the clock.
        self.store.events.pop(0)
        with patch("rollups.worker.time.monotonic_ns", side_effect=[0, 100]):
            self.tick(self.deadline - 1)
        self.tick(self.deadline + HOUR)
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual(daily["observed"], 1)

    def test_upgrade_during_partial_expiry_seeds_owner_from_visible_tail(self):
        self.store.events = [event("r", "capture.started", self.day + HOUR // 2),
                             event("r", "capture.started", self.hour)]
        self.tick(self.deadline - HOUR // 4)
        with state_db(self.temp.name, "production") as db:
            db.execute("DROP TABLE evidence")
            db.execute("DROP TABLE trace_refs")
            db.execute("DROP TABLE hourly_heads")
            db.execute("DROP TABLE late_ids")
            db.execute("DELETE FROM progress WHERE key IN ('evidence_count','head_count','trace_count','late_count')")
        self.store.pending = self.deadline
        self.tick(self.deadline + HOUR // 4)
        self.store.pending = None
        self.tick(self.deadline + HOUR)
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual(daily["observed"], 1)

    def test_late_gaps_never_override_coverage_and_other_operations_cannot_create_work(self):
        tags = dict(producer="misty", environment="production", traffic="live")
        proof = dict(producer_continuous=True, pipeline_continuous=True, no_drops=True)
        for h in (self.hour, self.hour - HOUR):
            self.store.write("hourly", [Point("coverage_hours", tags, proof, h)])
        self.store.events = [
            event("valid", "capture.started", self.hour),
            event("valid", "capture.voice_lost", self.hour + 1, operation="auth"),
            event("wrong", "capture.started", self.hour, operation="answer"),
            event(None, "telemetry.dropped", self.hour, self.deadline + 1),
            event(None, "capture.started", self.hour, self.deadline + 1),
            dict(event(None, "admitted", self.hour, self.deadline + 1, operation="auth"), dropped_before=1),
            event(None, "telemetry.export_failed", self.hour - HOUR, self.deadline - HOUR),
        ]
        self.tick(self.deadline + 2)
        row = self.latest(self.hour)
        self.assertEqual((row["observed"], row["affected"], row["unknown_outcome"]), (1, 0, 1))
        self.assertEqual(row["coverage_reason"], "verified")
        self.assertEqual(self.latest(self.hour - HOUR)["coverage_reason"], "reported_gap")

    def test_daily_catchup_cannot_hide_a_future_archive_position(self):
        self.tick(self.day)
        with state_db(self.temp.name, "production") as db:
            db.execute("INSERT INTO progress VALUES('next_archive',?)", (self.day + DAY,))
        with self.assertRaisesRegex(ValueError, "invalid archive cursor"):
            self.tick(self.deadline)
        self.assertFalse(self.store.tables)
        with state_db(self.temp.name, "production") as db:
            self.assertEqual(dict(db.execute("SELECT * FROM progress"))["next_day"], self.day)

    def test_invalid_progress_cannot_publish_outside_enrollment(self):
        with self.assertRaisesRegex(ValueError, "Unix epoch"):
            self.tick(self.day, since=-1)
        self.tick(self.day)
        for key, offset in (("next_day", -DAY), ("next_day", -HOUR), ("next_day", DAY),
                            ("next_hour", -HOUR), ("next_hour", 1), ("next_hour", 8 * DAY),
                            ("first_hour", -1)):
            with self.subTest(key=key, offset=offset):
                with state_db(self.temp.name, "production") as db:
                    db.execute("UPDATE progress SET ns=? WHERE key=?", (self.day + offset, key))
                with self.assertRaisesRegex(ValueError, "enrollment cursor"):
                    self.tick(self.deadline)
                self.assertFalse(self.store.tables)
                with state_db(self.temp.name, "production") as db:
                    db.execute("UPDATE progress SET ns=? WHERE key=?", (self.day, key))
        self.tick(self.deadline)
        self.assertEqual(len(self.store.tables["service_days"]), 1)

    def test_legacy_cursor_gains_proofs_and_missing_state_cannot_reenroll_over_history(self):
        with state_db(self.temp.name, "production") as db:
            db.executemany("INSERT INTO progress VALUES(?,?)",
                           [(key, self.day) for key in ("first_hour", "next_hour", "next_day")])
        self.store.events = [event("r", "capture.started", self.hour)]
        self.assertEqual(self.tick(self.deadline - 1)["evidence_count"], 1)
        with state_db(self.temp.name, "production") as db:
            db.execute("DELETE FROM evidence")
        with self.assertRaisesRegex(RuntimeError, "evidence count"):
            self.tick(self.deadline)
        with tempfile.TemporaryDirectory() as tmp, state_db(tmp, "production") as db:
            with self.assertRaisesRegex(RuntimeError, "missing enrollment"):
                Worker(self.store, db, "production", "live").tick(self.deadline)
            self.assertEqual(db.execute("SELECT count(*) FROM progress").fetchone(), (0,))

    def test_earlier_start_can_move_cohort_without_invalidating_original_evidence(self):
        self.store.events = [event("r", "capture.started", self.hour)]
        self.tick(self.deadline - 2 * HOUR)
        self.store.events.append(event("r", "capture.started", self.hour - 1, self.deadline - HOUR))
        self.tick(self.deadline)
        self.assertEqual(self.latest(self.hour)["observed"], 0)
        self.assertEqual(self.latest(self.hour - HOUR)["observed"], 1)

    def test_missing_gap_report_cannot_upgrade_coverage(self):
        tags = dict(producer="misty", environment="staging", traffic="synthetic")
        proof = dict(producer_continuous=True, pipeline_continuous=True, no_drops=True)
        self.store.write("hourly", [Point("coverage_hours", tags, proof, self.hour)])
        self.store.events = [event(None, "telemetry.dropped", self.hour, **tags)]
        self.tick(self.deadline - 1, "staging")
        self.store.events.clear()
        with self.assertRaisesRegex(RuntimeError, "retained timeline evidence"):
            self.tick(self.deadline, "staging")
        self.assertEqual(self.latest(self.hour, "staging")["coverage_reason"], "reported_gap")

    def test_lost_final_hour_cannot_be_regenerated_as_an_empty_hour(self):
        self.tick(self.deadline - 1)
        self.store.tables.pop("workload_hours")
        with self.assertRaisesRegex(RuntimeError, "missing finalized hour"):
            self.tick(self.deadline)
        self.assertFalse(self.store.read_days(self.day, self.day + DAY))

    def test_complete_provisional_rollback_cannot_erase_a_loss_after_expiry(self):
        self.store.events = [event("r", "capture.started", self.hour),
                             event("r", "capture.drained", self.hour + 1),
                             event("r", "capture.voice_lost", self.hour + 2, self.deadline - 1)]
        self.tick(self.deadline - 2)
        self.tick(self.deadline - 1)
        revision = self.latest(self.hour)["revision"]
        table = self.store.tables["workload_hours"]
        removed = {k: v for k, v in table.items() if k[0] == self.hour and v["revision"] == revision}
        for key in removed:
            del table[key]
        self.assertEqual(self.latest(self.hour)["affected"], 0)
        with self.assertRaisesRegex(RuntimeError, "changed hourly revision"):
            self.tick(self.hour + TIMELINE + HOUR)
        self.assertFalse(self.store.read_days(self.day, self.day + DAY))
        table.update(removed)
        self.tick(self.hour + TIMELINE + HOUR)
        self.assertEqual(self.store.read_days(self.day, self.day + DAY)[0]["affected"], 1)

    def test_newer_revision_after_an_interrupted_acknowledgement_is_recoverable(self):
        self.store.events = [event("r", "capture.started", self.hour)]
        self.tick(self.deadline - 2)
        self.store.events.append(event("r", "capture.voice_lost", self.hour + 1))
        write = self.store.write

        def lost_ack(tier, points):
            write(tier, points)
            raise OSError("disconnected after commit")

        with patch.object(self.store, "write", side_effect=lost_ack), self.assertRaises(OSError):
            self.tick(self.deadline - 1)
        self.tick(self.hour + TIMELINE + HOUR)
        self.assertEqual(self.store.read_days(self.day, self.day + DAY)[0]["affected"], 1)

    def test_existing_evidence_cursor_gains_bounded_history_and_detects_loss(self):
        self.store.events = [event(str(i), "capture.started", self.hour + i, trace="shared") for i in range(10)]
        self.tick(self.deadline - 2)
        with state_db(self.temp.name, "production") as db:
            db.execute("DROP TABLE trace_refs")
            db.execute("DROP TABLE hourly_heads")
            db.execute("DROP TABLE late_ids")
            db.execute("DELETE FROM progress WHERE key IN ('head_count','trace_count','late_count')")
        info = self.tick(self.deadline - 1)
        self.assertEqual(info["trace_count"], 10)
        self.assertGreater(info["head_count"], 0)
        with state_db(self.temp.name, "production") as db:
            db.execute("DELETE FROM trace_refs")
        with self.assertRaisesRegex(RuntimeError, "history differs"):
            self.tick(self.deadline)

    def test_damaged_final_cannot_contribute_to_a_permanent_day(self):
        hour = self.day
        self.store.events = [event("r", "capture.started", hour),
                             event("r", "capture.voice_lost", hour + 1)]
        self.tick(hour + HOUR + CORRECTION)
        original = copy.deepcopy(self.store.tables["workload_hours"])
        for change in ("total", "missing_deployment", "deployment_name", "deployment_digest", "metadata", "both"):
            rows = self.store.tables["workload_hours"] = copy.deepcopy(original)
            for key, row in list(rows.items()):
                if key[0] != hour:
                    continue
                if change == "both" or change == "total" and row["kind"] == "total":
                    row["affected"] = 0
                if row["kind"] == "deployment":
                    if change == "missing_deployment":
                        del rows[key]
                    elif change == "deployment_name":
                        row["deployment"] = "other"
                    elif change == "deployment_digest":
                        row["digest"] = "0" * 64
                    elif change == "metadata":
                        row["coverage_complete"] = True
            with self.subTest(change=change), self.assertRaisesRegex(RuntimeError, "hourly revision"):
                self.tick(self.deadline)
            self.assertFalse(self.store.read_days(self.day, self.day + DAY))
        self.store.tables["workload_hours"] = original
        self.tick(self.deadline)
        self.assertEqual(self.store.read_days(self.day, self.day + DAY)[0]["affected"], 1)

    def test_rejects_incomplete_or_duplicate_latest_revision_but_allows_deployment_changes(self):
        self.store.events = [event("r", "capture.started", self.hour + 1, deployment="old")]
        self.tick(self.deadline - 1)
        self.store.events.append(event("r", "capture.started", self.hour, self.deadline, deployment="all"))
        self.tick(self.deadline)
        rows = self.store.bounded("workload_hours", self.hour, self.hour + HOUR)
        latest = latest_revisions(rows)[self.hour]
        total, = (row for row in latest if row["kind"] == "total")
        deployment, = (row for row in latest if row["kind"] == "deployment")
        self.assertEqual((deployment["deployment"], deployment["observed"]), ("all", 1))
        # An earlier revision's obsolete deployment is not a member of the latest.
        for invalid in ([deployment], [total], [*latest, deployment], [*latest, total],
                        [total, dict(deployment, observed=True)], [total, dict(deployment, affected=-1)],
                        [dict(total, revision="9"), deployment], [total, dict(deployment, kind="extra")]):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(RuntimeError, "hourly revision"):
                latest_revisions(invalid)
        self.assertEqual(latest_revisions(list(reversed(rows)))[self.hour], list(reversed(latest)))

    def test_daily_reads_back_an_acknowledged_final_before_advancing(self):
        self.store.events = [event("r", "capture.started", self.hour)]
        write = self.store.write

        def incomplete_write(tier, points):
            write(tier, [p for p in points if p.tags.get("kind") != "deployment"])

        with patch.object(self.store, "write", side_effect=incomplete_write), \
             self.assertRaisesRegex(RuntimeError, "hourly revision"):
            self.tick(self.deadline)
        self.assertFalse(self.store.read_days(self.day, self.day + DAY))
        with state_db(self.temp.name, "production") as db:
            self.assertEqual(dict(db.execute("SELECT * FROM progress"))["next_day"], self.day)

    def test_timeline_query_preserves_trace_links_from_other_recording_markers(self):
        reader = Influx.__new__(Influx)
        rows = [event("a", "capture.started", self.hour, trace="shared"),
                event("b", "capture.stop_requested", self.hour + 1, trace="shared"),
                event(None, "capture.voice_lost", self.hour + 2, trace="shared"),
                event("c", "capture.started", self.hour, trace="start", deployment="second"),
                event("c", "link.posted", self.hour + 1, trace="linked"),
                event(None, "capture.voice_lost", self.hour + 2, trace="linked", id="linked-loss")]
        columns = [*rows[0], "dropped_before"]
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.execute("CREATE TABLE logs(" + ",".join(columns) + ")")
            db.executemany("INSERT INTO logs VALUES(" + ",".join("?" for _ in columns) + ")",
                           ([row.get(key) for key in columns] for row in rows))
            with patch.object(reader, "columns", return_value=set(columns)), \
                    patch.object(reader, "query", side_effect=lambda tier, sql: [dict(r) for r in db.execute(sql)]), \
                    patch.object(self.store, "timeline", reader.timeline):
                self.tick(self.deadline)
        groups = self.store.bounded("workload_hours", self.hour, self.hour + HOUR)
        self.assertEqual({r["deployment"]: (r["affected"], r["unknown_outcome"])
                          for r in groups if r["kind"] == "deployment"}, {"first": (0, 1), "second": (1, 0)})

    def test_empty_initialized_timeline_is_a_valid_result(self):
        reader = Influx.__new__(Influx)
        columns = {"time", "event_id", "producer", "environment", "traffic", "accepted_ns",
                   "event_name", "operation", "support_ref", "trace_id", "deployment", "dropped_before"}
        with patch.object(reader, "columns", return_value=columns), \
             patch.object(reader, "query", return_value=[]) as query, \
             patch.object(self.store, "timeline", reader.timeline):
            self.tick(self.deadline)
            self.assertTrue(query.called)
        self.assertEqual(self.latest(self.hour)["observed"], 0)
        self.assertFalse(self.latest(self.hour)["coverage_complete"])

    def test_only_explicit_stream_pairs_are_enrolled(self):
        with state_db(self.temp.name, "invalid") as state:
            for environment, traffic in (("staging", "live"), ("production", "synthetic"),
                                         ("pilot", "live"), ("dev", "synthetic")):
                with self.subTest(environment=environment, traffic=traffic), self.assertRaises(ValueError):
                    Worker(self.store, state, environment, traffic)
            self.assertEqual(list(state.execute("SELECT key FROM progress")), [])

    def test_staging_is_an_independent_synthetic_hourly_stream(self):
        events = [event("same", "capture.started", self.hour, environment="staging", traffic="synthetic"),
                  event("same", "capture.drained", self.hour + 1, environment="staging", traffic="synthetic")]
        for producer, environment, traffic in (("misty", "pilot", "synthetic"), ("misty", "staging", "live"),
                                                ("misty", "production", "live"), ("other", "staging", "synthetic")):
            scope = dict(producer=producer, environment=environment, traffic=traffic)
            events += [event("same", "capture.voice_lost", self.hour + 2, **scope),
                       event("unrelated", "capture.started", self.hour, **scope)]
        self.store.events = events
        proof = {"producer_continuous": True, "pipeline_continuous": True, "no_drops": True}
        tags = {"producer": "misty", "environment": "pilot", "traffic": "synthetic"}
        self.store.write("hourly", [Point("coverage_hours", tags, proof, self.hour)])
        self.tick(self.deadline, "production")
        self.tick(self.deadline, "pilot")
        prior = copy.deepcopy(self.store.tables)
        with patch.object(self.store, "read_days", side_effect=AssertionError("unexpected daily read")):
            self.tick(self.deadline, "staging")
            self.tick(self.deadline, "staging")
        row = self.latest(self.hour, "staging")
        self.assertTrue(self.latest(self.hour, "pilot")["coverage_complete"])
        self.assertFalse(row["coverage_complete"])
        self.assertEqual((1, 0, 0, True), tuple(row[k] for k in ("observed", "affected", "unknown_outcome", "final")))
        self.assertEqual(self.store.tables["service_days"], prior["service_days"])
        other = {k: v for k, v in self.store.tables["workload_hours"].items() if v["environment"] != "staging"}
        self.assertEqual(other, prior["workload_hours"])

    def test_staging_cli_reopens_its_own_cursor_and_refuses_archive(self):
        def run(stream, since, *args):
            env = {"ROLLUP_STREAM": stream, "ROLLUP_STATE_DIR": self.temp.name,
                   "ROLLUP_SINCE_UTC": iso(since) if since is not None else ""}
            with patch.dict(os.environ, env, clear=True), patch("sys.argv", ["rollups", *args]), \
                 patch("rollups.__main__.Influx", return_value=self.store), patch("rollups.__main__.emit") as emit:
                main()
                return emit.call_args.args[0]

        tick = ("tick", "--as-of", iso(self.deadline))
        with self.assertRaisesRegex(ValueError, "ROLLUP_STREAM"):
            run("staging/live", None, *tick)
        run("production", self.day, *tick)
        run("pilot", self.day + HOUR, *tick)
        first = run("staging", self.hour, *tick)
        self.assertEqual(first["stream"], {"producer": "misty", "environment": "staging", "traffic": "synthetic"})
        self.assertEqual(first["enrolled"], iso(self.hour))
        self.assertEqual(run("staging", None, *tick), first)
        self.assertEqual(run("pilot", None, *tick)["enrolled"], iso(self.day + HOUR))
        self.assertEqual(run("production", None, *tick)["enrolled"], iso(self.day))
        with self.assertRaisesRegex(ValueError, "different first hour"):
            run("staging", self.day, *tick)
        with self.assertRaisesRegex(ValueError, "production"):
            run("staging", None, "archive", "2026-02", self.temp.name)

    def test_cross_midnight_retries_late_first_arrival_and_archive(self):
        start = self.hour + HOUR - 1
        self.store.events = [
            event("r1", "capture.started", start), event("r2", "capture.started", start),
            event("r3", "capture.started", start, deployment="second"),
            event("r1", "capture.drained", start + HOUR),
            event("r2", "capture.voice_lost", start + 1, self.deadline),
            event("r3", "capture.drained", start + 2),
            event("r1", "capture.voice_lost", start + DAY, self.deadline + 1),
            event("fixture", "capture.started", start, traffic="synthetic"),
        ]
        self.store.events.extend(copy.deepcopy(self.store.events))
        self.tick(self.deadline - 1)
        provisional = self.latest(self.hour)
        self.assertEqual((3, 0, 1, False), tuple(provisional[k] for k in ("observed", "affected", "unknown_outcome", "final")))
        self.tick(self.deadline + HOUR)
        final = self.latest(self.hour)
        self.assertEqual((3, 1, 0, True), tuple(final[k] for k in ("observed", "affected", "unknown_outcome", "final")))
        self.assertGreater(final["revision"], provisional["revision"])
        scope = "producer='misty' AND environment='production' AND traffic='live'"
        late = self.store.read_hours(self.hour, self.hour + HOUR, scope, "late_arrivals")
        self.assertEqual(1, late[0]["late_count"])
        days = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual([(3, 1, True)], [(r["observed"], r["affected"], r["partial"]) for r in days])
        before = copy.deepcopy(self.store.tables)
        self.tick(self.deadline + HOUR)
        self.assertEqual(before, self.store.tables)
        self.tick(self.deadline + HOUR, "pilot")
        self.assertEqual(1, self.latest(self.hour, "pilot")["observed"])
        self.assertEqual(days, self.store.read_days(self.day, self.day + DAY))
        out = Path(self.temp.name) / "offsite"
        summary = archive.create(self.store, out, "2026-02", self.day, self.deadline)
        self.assertEqual((1, 3, 1), (summary["row_count"], summary["observed"], summary["affected"]))
        self.assertEqual(summary, archive.create(self.store, out, "2026-02", self.day, self.deadline))
        self.assertEqual(summary, archive.verify(out / "2026-02"))
        with (out / "2026-02/daily.csv").open("a") as f:
            f.write("corrupt")
        with self.assertRaisesRegex(ValueError, "checksum"):
            archive.verify(out / "2026-02")
        with self.assertRaisesRegex(ValueError, "checksum"):
            archive.create(self.store, out, "2026-02", self.day, self.deadline)

    def test_pending_earlier_start_can_reassign_a_late_outcome_without_counting_it_twice(self):
        first, retry = self.day, self.day + HOUR
        deadline = first + HOUR + CORRECTION
        self.store.pending = deadline
        self.store.events = [event("r", "capture.started", retry),
                             event(None, "capture.voice_lost", retry + 1, deadline + HOUR + 1, trace="r")]
        self.tick(deadline + 2 * HOUR)
        self.assertFalse(self.latest(retry)["final"])
        self.store.events.append(event("r", "capture.started", first, deadline))
        self.store.pending = None
        self.tick(deadline + 3 * HOUR)
        self.tick(self.day + TIMELINE + DAY)
        rows = self.store.bounded("late_arrivals", self.day, self.day + DAY)
        self.assertEqual([(timestamp(r["time"]), r["late_count"]) for r in rows], [(first, 1)])
        daily, = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual((daily["observed"], daily["affected"], daily["unknown_outcome"]), (1, 0, 1))

    def test_late_reassignment_recovers_interrupted_correction_across_expiry_per_stream(self):
        first, retry = self.day, self.day + HOUR
        deadline = first + HOUR + CORRECTION
        write = self.store.write
        for stream, traffic, committed in (("production", "live", False), ("staging", "synthetic", True)):
            tags = dict(environment=stream, traffic=traffic)
            self.store.pending = deadline
            self.store.events = [event("other", "capture.started", first, deadline + 1, **tags),
                                 event("r", "capture.started", retry, **tags),
                                 event(None, "capture.voice_lost", retry + 1, deadline + HOUR + 1,
                                       trace="r", **tags)]
            self.tick(deadline + 2 * HOUR, stream)
            self.store.events.append(event("r", "capture.started", first, deadline, **tags))
            self.store.pending = None

            def interrupted(tier, points):
                if committed:
                    write(tier, points)
                raise OSError("interrupted correction")

            with patch.object(self.store, "write", side_effect=interrupted), self.assertRaises(OSError):
                self.tick(deadline + 3 * HOUR, stream)
            self.tick(first + TIMELINE + HOUR // 2, stream)
            self.tick(first + TIMELINE + DAY, stream)
            self.assertEqual(self.latest(first, stream)["observed"], int(committed))
            self.assertEqual(self.latest(retry, stream)["observed"], int(not committed))
            rows = self.store.bounded("late_arrivals", first, first + DAY)
            counts = {timestamp(r["time"]): r["late_count"] for r in rows if r["environment"] == stream}
            self.assertEqual(counts, {first: 2} if committed else {first: 1, retry: 1})

    def test_pending_late_start_and_outcome_survive_until_expiry_closes_the_hour(self):
        self.store.pending = self.deadline
        self.store.events = [event("r", "capture.started", self.hour),
                             event("other", "capture.started", self.hour + 1, self.deadline + 1),
                             event(None, "capture.voice_lost", self.hour + 2, self.deadline + 2, trace="r")]
        self.assertEqual(self.tick(self.deadline + HOUR)["late_count"], 2)
        self.assertFalse(self.latest(self.hour)["final"])
        self.assertFalse(self.store.bounded("late_arrivals", self.hour, self.hour + HOUR))
        self.assertEqual(self.tick(self.hour + TIMELINE + HOUR)["late_count"], 0)
        row, = self.store.bounded("late_arrivals", self.hour, self.hour + HOUR)
        self.assertEqual(row["late_count"], 2)
        self.assertEqual(self.latest(self.hour)["coverage_reason"], "inputs_expired")

    def test_late_ids_survive_partial_expiry_restarts_and_duplicate_delivery(self):
        expiry = self.hour + TIMELINE
        tail = self.hour + 3 * HOUR // 4
        self.store.events = [event("r", "capture.started", tail),
                             event("early", "capture.started", self.hour + 1, self.deadline + 1),
                             event("late", "capture.started", tail, expiry + HOUR // 4),
                             event(None, "capture.voice_lost", tail + 1, expiry + HOUR // 4, trace="r")]
        self.tick(self.deadline + HOUR)
        final = self.latest(self.hour)
        daily = self.store.read_days(self.day, self.day + DAY)
        self.assertTrue(final["final"])
        self.assertEqual(self.store.bounded("late_arrivals", self.hour, self.hour + HOUR)[0]["late_count"], 1)
        # The first late receipt is gone when the other two become visible.
        self.store.events.extend(copy.deepcopy(self.store.events))
        for now in (expiry + HOUR // 3, expiry + HOUR // 2):
            info = self.tick(now)
            row, = self.store.bounded("late_arrivals", self.hour, self.hour + HOUR)
            self.assertEqual(row["late_count"], 3)
            self.assertEqual(info["late_count"], 3)
        self.assertEqual(self.tick(expiry + HOUR)["late_count"], 0)
        self.assertEqual(self.latest(self.hour), final)
        self.assertEqual(self.store.read_days(self.day, self.day + DAY), daily)

    def test_late_write_retries_after_full_expiry_with_or_without_ack(self):
        expiry = self.hour + TIMELINE
        write = self.store.write
        for stream, traffic, committed in (("production", "live", False), ("staging", "synthetic", True)):
            self.tick(self.deadline, stream)
            self.store.events = [event("late", "capture.started", self.hour + 1, self.deadline + 1,
                                       environment=stream, traffic=traffic)]

            def disconnect(tier, points):
                if points[0].table != "late_arrivals":
                    return write(tier, points)
                if committed:
                    write(tier, points)
                raise OSError("disconnected")

            with patch.object(self.store, "write", side_effect=disconnect), self.assertRaises(OSError):
                self.tick(self.deadline + HOUR, stream)
            self.tick(expiry + HOUR, stream)
            rows = self.store.bounded("late_arrivals", self.hour, self.hour + HOUR)
            self.assertEqual([r["late_count"] for r in rows if r["environment"] == stream], [1])
            self.assertEqual(self.tick(expiry + HOUR, stream)["late_count"], 0)

    def test_failed_late_writes_are_bounded_by_hourly_retention(self):
        for offset in (0, 30 * DAY):
            self.store.events.append(event("late", "capture.started", self.hour + offset,
                                           self.deadline + offset + 1))
            with patch.object(self.store, "write", side_effect=OSError), self.assertRaises(OSError):
                self.tick(self.deadline + offset + HOUR)
            with state_db(self.temp.name, "production") as db:
                self.assertEqual(list(db.execute("SELECT hour FROM late_ids")), [(self.hour + offset,)])
                self.assertEqual(dict(db.execute("SELECT * FROM progress"))["late_count"], 1)

    def test_legacy_late_count_is_a_floor_and_damaged_checkpoint_stops_the_tick(self):
        expiry = self.hour + TIMELINE
        self.store.events = [event("a", "capture.started", self.hour, self.deadline + 1),
                             event("b", "capture.started", self.hour + HOUR // 2, self.deadline + 2)]
        self.tick(self.deadline + HOUR)
        with state_db(self.temp.name, "production") as db:
            db.execute("DROP TABLE late_ids")
            db.execute("DELETE FROM progress WHERE key='late_count'")
        # Only one of the two previously counted IDs survives the upgrade.
        self.assertEqual(self.tick(expiry + HOUR // 4)["late_count"], 1)
        row, = self.store.bounded("late_arrivals", self.hour, self.hour + HOUR)
        self.assertEqual(row["late_count"], 2)
        with state_db(self.temp.name, "production") as db:
            db.execute("DELETE FROM late_ids")
        with self.assertRaisesRegex(RuntimeError, "history differs"):
            self.tick(expiry + HOUR)

    def test_first_arrival_on_cutoff_with_fast_producer_clock(self):
        self.store.events = [event("r", "capture.started", self.hour),
                             event("r", "capture.voice_lost", self.deadline + 10, self.deadline)]
        self.tick(self.deadline)
        self.assertEqual((1, True), (self.latest(self.hour)["affected"], self.latest(self.hour)["final"]))

    def test_pending_barrier_and_missed_recovery_preserve_partial(self):
        self.store.events = [event("r", "capture.started", self.hour + 20)]
        self.tick(self.deadline - 1)
        self.store.pending = self.deadline
        self.tick(self.deadline + HOUR)
        self.assertFalse(self.latest(self.hour)["final"])
        self.assertTrue(self.latest(self.hour - HOUR)["final"])
        self.assertFalse(self.store.read_days(self.day, self.day + DAY))
        self.assertIn(self.deadline + HOUR, self.store.barriers)
        self.store.events.clear()
        self.tick(self.hour + TIMELINE + 1)
        final = self.latest(self.hour)
        self.assertTrue(final["final"])
        self.assertEqual((1, 0, 1, False, "inputs_expired"), tuple(final[k] for k in
                         ("observed", "affected", "unknown_outcome", "coverage_complete", "coverage_reason")))
        self.assertTrue(self.store.read_days(self.day, self.day + DAY)[0]["partial"])

    def test_coverage_requires_independent_proof_and_reported_gaps_override(self):
        tags = {"producer": "misty", "environment": "production", "traffic": "live"}
        proof = {"producer_continuous": True, "pipeline_continuous": True, "no_drops": True}
        for i in range(24):
            self.store.write("hourly", [Point("coverage_hours", tags, proof, self.day + i * HOUR)])
        self.store.events = [event(None, "telemetry.dropped", self.hour)]
        # Capture earliest hours while their input is retained.
        for i in range(24):
            self.tick(self.day + (i + 1) * HOUR + CORRECTION)
        daily = self.store.read_days(self.day, self.day + DAY)[0]
        self.assertEqual((23, 24, True), (daily["complete_hours"], daily["expected_hours"], daily["partial"]))
        self.assertEqual("reported_gap", self.latest(self.hour)["coverage_reason"])

    def test_missing_hours_and_expired_counts_remain_explicit(self):
        self.tick(self.day + DAY + 31 * DAY)
        daily = self.store.read_days(self.day, self.day + DAY)
        self.assertEqual(1, len(daily))
        self.assertEqual((0, 0, 24, True), tuple(daily[0][k] for k in ("observed", "complete_hours", "expected_hours", "partial")))
        scope = "producer='misty' AND environment='production' AND traffic='live'"
        self.assertEqual([], self.store.read_hours(self.day, self.day + DAY, scope))

    def test_staging_workflow_drop_overrides_positive_coverage_attestation(self):
        tags = {"producer": "misty", "environment": "staging", "traffic": "synthetic"}
        proof = {"producer_continuous": True, "pipeline_continuous": True, "no_drops": True}
        self.store.write("hourly", [Point("coverage_hours", tags, proof, self.hour)])
        self.store.events = [
            event("r", "capture.started", self.hour, **tags),
            dict(event(None, "admitted", self.hour + 1, **tags), operation="answer", dropped_before=7),
        ]
        self.tick(self.deadline, "staging")
        row = self.latest(self.hour, "staging")
        self.assertEqual((1, False, "reported_gap", True),
                         (row["observed"], row["coverage_complete"], row["coverage_reason"], row["final"]))

    def test_partial_hour_can_still_have_surviving_observations(self):
        self.store.events = [event("r", "capture.started", self.hour + HOUR - 1)]
        self.tick(self.hour + TIMELINE + HOUR // 2, since=self.hour)
        row = self.latest(self.hour)
        self.assertEqual((1, False, "inputs_expired"), (row["observed"], row["coverage_complete"], row["coverage_reason"]))

    def test_trace_join_duplicate_starts_and_unrelated_ends(self):
        rows = [
            event("r", "capture.started", self.hour + HOUR + 1, deployment="later", trace="t"),
            event("r", "capture.started", self.hour, trace="t"),
            event(None, "capture.voice_lost", self.hour + HOUR, trace="t"),
            event("r2", "capture.started", self.hour, trace="ambiguous"),
            event("r3", "capture.started", self.hour, trace="ambiguous"),
            event(None, "capture.drained", self.hour + 1, trace="ambiguous"),
            event("r3", "link.posted", self.hour + 1),
        ]
        cohorts = Cohorts(reversed(rows), self.deadline)
        counts, groups, late = cohorts.hour(self.hour)
        self.assertEqual({"observed": 3, "affected": 1, "unknown_outcome": 2}, counts)
        self.assertEqual({"first": counts}, groups)
        self.assertEqual(set(), late)
        self.assertEqual(0, cohorts.hour(self.hour + HOUR)[0]["observed"])

    def test_daily_cursor_needs_a_valid_committed_row_even_after_hourly_expiry(self):
        self.tick(self.deadline)
        with state_db(self.temp.name, "production") as db:
            db.execute("UPDATE progress SET ns=? WHERE key='next_day'", (self.day,))
        self.store.tables.pop("workload_hours")
        row, = self.store.read_days(self.day, self.day + DAY)
        original = row.copy()
        for change in (dict(affected=99), dict(observed=True), dict(unknown_outcome=-1),
                       dict(complete_hours=25), dict(partial=False), dict(metric_version="other")):
            row.update(change)
            with self.subTest(change=change), self.assertRaisesRegex(RuntimeError, "invalid daily"):
                self.tick(self.day + 40 * DAY)
            row.update(original)
            with state_db(self.temp.name, "production") as db:
                self.assertEqual(dict(db.execute("SELECT * FROM progress"))["next_day"], self.day)

    def test_missing_daily_commit_cannot_advance_or_silently_skip_a_day(self):
        write = self.store.write
        with patch.object(self.store, "write", side_effect=lambda tier, points:
                          write(tier, points) if tier != "daily" else None), self.assertRaisesRegex(RuntimeError, "daily"):
            self.tick(self.deadline)
        self.tick(self.deadline)
        self.store.tables.pop("service_days")
        with self.assertRaisesRegex(RuntimeError, "missing committed daily"):
            self.tick(self.deadline + DAY)
        self.assertFalse(self.store.read_days(self.day + DAY, self.day + 2 * DAY))

    def test_resume_after_daily_commit_and_hourly_expiry(self):
        self.store.events = [event("r", "capture.started", self.hour)]
        self.tick(self.deadline)
        expected = self.store.read_days(self.day, self.day + DAY)
        self.store.tables.pop("workload_hours")
        with state_db(self.temp.name, "production") as db:
            db.execute("UPDATE progress SET ns=? WHERE key='next_day'", (self.day,))
        self.tick(self.day + 40 * DAY)
        self.assertEqual(expected, self.store.read_days(self.day, self.day + DAY))

    def test_late_start_cannot_displace_a_counted_cohort(self):
        rows = [event("r", "capture.started", self.hour, self.deadline + 1),
                event("r", "capture.started", self.hour + HOUR, self.deadline)]
        cohorts = Cohorts(rows, self.deadline + HOUR)
        self.assertEqual((0, 1), (cohorts.hour(self.hour)[0]["observed"], len(cohorts.hour(self.hour)[2])))
        self.assertEqual(1, cohorts.hour(self.hour + HOUR)[0]["observed"])

    def test_delayed_first_tick_cannot_change_a_trace_join_with_late_evidence(self):
        self.store.events = [
            event("early", "capture.started", self.hour, trace="a"),
            event(None, "capture.voice_lost", self.hour + 1, trace="a"),
            event("conflict", "capture.started", self.hour + 2, self.deadline + 1, trace="a"),
            event("other", "capture.started", self.hour, trace="b", deployment="second"),
            event(None, "capture.voice_lost", self.hour + 1, trace="c"),
            # The only association between "c" and "other" arrived after correction closed.
            event("other", "capture.drained", self.hour + 2, self.deadline + 1, trace="c"),
        ]
        self.tick(self.deadline + 2)
        row = self.latest(self.hour)
        self.assertEqual((2, 1, 1, True),
                         (row["observed"], row["affected"], row["unknown_outcome"], row["final"]))
        groups = self.store.bounded("workload_hours", self.hour, self.hour + HOUR)
        self.assertEqual({"first": 1, "second": 0},
                         {r["deployment"]: r["affected"] for r in groups if r["kind"] == "deployment"})
        self.assertEqual(2, self.store.bounded("late_arrivals", self.hour, self.hour + HOUR)[0]["late_count"])

    def test_trace_ambiguity_uses_each_start_deadline_inclusive_in_any_order(self):
        later = self.hour + HOUR
        for arrival, affected in ((self.deadline, 0), (self.deadline + 1, 1)):
            rows = [
                event("first", "capture.started", self.hour, trace="t"),
                event("second", "capture.started", later, arrival, trace="t"),
                event("third", "capture.started", later + 1, self.deadline + 2, trace="t"),
                event(None, "capture.voice_lost", later + 2, trace="t"),
            ]
            for ordered in (rows, reversed(rows)):
                cohorts = Cohorts(ordered, self.deadline + HOUR)
                self.assertEqual(affected, cohorts.hour(self.hour)[0]["affected"])
                self.assertEqual({"observed": 2, "affected": 0, "unknown_outcome": 2},
                                 cohorts.hour(later)[0])

    def test_archive_refuses_missing_day(self):
        with self.assertRaisesRegex(ValueError, "missing"):
            archive.create(self.store, self.temp.name, "2026-02", self.day - DAY, self.deadline)


if __name__ == "__main__":
    unittest.main()
