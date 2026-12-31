"""Regression tests for scoped acceptance, conflict atomicity and coverage gaps."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from events import BadInput, DAY, MISTY_TIMELINE_NAMES, NS, envelope, records
from ledger import Ledger

# Pinned recording_events from UTMIST/Misty@860dd08, packages/auth/platform_auth/telemetry_contract.json.
RECORDING_MARKERS = """
    stop.request stop.response stop.error stop.drain_confirmed stop.drain_timed_out
    stop.drain_disconnected stop.drain_unknown record.saved_requested record.pdf_requested
    capture.started capture.start_denied capture.start_failed capture.stop_requested
    capture.empty_channel capture.voice_lost capture.stream_lost capture.moved capture.drained
    capture.drain_error capture.end_signal_error save.confirmed save.pending save.accepted
    save.failed save.uncertain save.unavailable link.acknowledged link.send_acknowledged
    link.posted link.failed link.uncertain link.pending link.not_attempted link.disabled
    pdf.posting pdf.posted pdf.error pdf.uncertain notice.error
""".split()


class Acceptance(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.now = 2_000_000_000 * NS
        self.ledger = Ledger(Path(self.tmp.name) / "ledger", clock=lambda: self.now)
        self.addCleanup(self.ledger.db.close)
        self.identity = {"producer": "misty", "environment": "pilot"}

    def row(self, event_id, name="start", age=0, identity=None):
        batch = envelope([(self.now - age, {"event_id": event_id, "event_name": name,
                           "component": "fixture", "operation": "recording", "elapsed_ms": 13})])
        return records(batch, identity or self.identity, self.now)[0]

    def test_all_misty_recording_markers_reach_compact_timeline_after_raw_expiry(self):
        shared = {"start", "end", "telemetry.heartbeat", "telemetry.dropped", "telemetry.export_failed"}
        self.assertEqual(MISTY_TIMELINE_NAMES, shared | set(RECORDING_MARKERS))
        rows = [self.row(name, name, age=7 * DAY - 1) for name in RECORDING_MARKERS]
        self.ledger.reserve(rows)
        self.ledger.reserve(rows)
        self.assertEqual(self.ledger.pending("raw"), [])
        retained = [json.loads(data) for _, _, data in self.ledger.pending("timeline")]
        self.assertCountEqual([r["event_name"] for r in retained], RECORDING_MARKERS)
        self.assertTrue(all("elapsed_ms" not in r for r in retained))
        self.now += 1
        self.assertEqual(self.ledger.pending("timeline"), [])
        with self.assertRaises(BadInput) as expired:
            self.row("late", "link.failed", age=7 * DAY)
        self.assertEqual(expired.exception.code, 422)

    def test_retention_expansion_excludes_unknown_events_and_other_producers(self):
        other = {"producer": "other", "environment": "pilot"}
        rows = [self.row("a", "link.failed"), self.row("b", "link.debug"),
                self.row("c", "link.failed", identity=other)]
        self.ledger.reserve(rows)
        self.assertEqual(len(self.ledger.pending("raw")), 3)
        self.assertEqual([json.loads(data)["event_id"] for _, _, data in self.ledger.pending("timeline")], ["a"])
        self.now += 2 * DAY
        self.assertEqual(self.ledger.pending("raw"), [])
        self.assertEqual(len(self.ledger.pending("timeline")), 1)
        for name, identity in (("link.failed", other), ("link.debug", self.identity)):
            with self.assertRaises(BadInput) as expired:
                self.row("d", name, age=2 * DAY, identity=identity)
            self.assertEqual(expired.exception.code, 422)

    def test_replay_does_not_promote_pre_upgrade_raw_only_rows(self):
        row = self.row("legacy", "save.failed")
        with patch("ledger.timeline_eligible", return_value=False):
            self.ledger.reserve([row])
        self.now += NS
        self.ledger.reserve([row])
        self.assertEqual(self.ledger.pending("timeline"), [])
        self.assertEqual(json.loads(self.ledger.pending("raw")[0][2])["accepted_ns"], self.now - NS)

    def test_only_positive_misty_drop_reports_extend_workflow_mark_retention(self):
        staging = {"producer": "misty", "environment": "staging"}
        other = dict(staging, producer="other")
        mark = dict(component="discord-bot", operation="answer", event_name="admitted",
                    traffic="synthetic", elapsed_ms=13, dropped_before=7)
        batch = envelope([(self.now, dict(mark, event_id="gap")),
                          (self.now, dict(mark, event_id="clean", dropped_before=0))])
        for identity in (staging, other):
            self.ledger.reserve(records(batch, identity, self.now))
        self.assertEqual(len(self.ledger.pending("raw")), 4)
        self.now += 2 * DAY
        self.assertEqual(self.ledger.pending("raw"), [])
        late = envelope([(self.now - 2 * DAY, dict(mark, event_id="late"))])
        with self.assertRaises(BadInput):
            records(late, other, self.now)
        self.ledger.reserve(records(late, staging, self.now))
        retained = [json.loads(data) for _, _, data in self.ledger.pending("timeline")]
        self.assertCountEqual([r["event_id"] for r in retained], ["gap", "late"])
        self.assertTrue(all(r["producer"] == "misty" and r["dropped_before"] == 7 and
                            "elapsed_ms" not in r for r in retained))
        self.now += 5 * DAY
        self.assertEqual(self.ledger.pending("timeline"), [])

    def test_misty_staging_requires_explicit_synthetic_traffic_for_whole_batch(self):
        staging = {"producer": "misty", "environment": "staging"}
        attrs = {"event_name": "capture.started", "operation": "recording", "component": "discord-bot",
                 "producer": "other", "environment": "production"}
        valid = (self.now, dict(attrs, traffic="synthetic", event_id="a"))
        for fields in ({}, {"traffic": "live"}, {"traffic": "member"}, {"traffic": "Synthetic"}):
            with self.subTest(fields=fields):
                batch = envelope([valid, (self.now, dict(attrs, event_id="b", **fields))])
                with self.assertRaises(BadInput):
                    self.ledger.reserve(records(batch, staging, self.now))
                self.assertFalse(self.ledger.pending("timeline"))
                self.assertFalse(self.ledger.pending("raw"))
        self.ledger.reserve(records(envelope([valid]), staging, self.now))
        production = {"producer": "misty", "environment": "production"}
        live = (self.now, dict(attrs, traffic="live", event_id="a"))
        self.ledger.reserve(records(envelope([live]), production, self.now))
        rows = [json.loads(data) for _, _, data in self.ledger.pending("timeline")]
        self.assertCountEqual([(r["producer"], r["environment"], r["traffic"]) for r in rows],
                              [("misty", "staging", "synthetic"), ("misty", "production", "live")])

    def test_misty_production_requires_explicit_live_traffic_for_whole_batch(self):
        production = {"producer": "misty", "environment": "production"}
        attrs = dict(event_name="capture.started", operation="recording", component="discord-bot",
                     producer="other", environment="pilot")
        valid = (self.now, dict(attrs, traffic="live", event_id="a"))
        for traffic in (None, "synthetic", "Live", "member", "background"):
            fields = {} if traffic is None else {"traffic": traffic}
            with self.subTest(traffic=traffic):
                batch = envelope([valid, (self.now, dict(attrs, event_id="b", **fields))])
                with self.assertRaises(BadInput) as error:
                    self.ledger.reserve(records(batch, production, self.now))
                self.assertEqual(error.exception.code, 422)
                self.assertFalse(self.ledger.pending("timeline"))
                self.assertFalse(self.ledger.pending("raw"))
        self.ledger.reserve(records(envelope([valid]), production, self.now))
        for tier in ("raw", "timeline"):
            row = json.loads(self.ledger.pending(tier)[0][2])
            self.assertEqual((row["producer"], row["environment"], row["traffic"]),
                             ("misty", "production", "live"))
        for scope in (self.identity, dict(production, producer="other")):
            self.assertEqual(self.row("legacy", identity=scope)[1]["traffic"], "live")

    def test_batch_conflict_rolls_back_other_new_records(self):
        self.ledger.reserve([self.row("a")])
        with self.assertRaises(BadInput) as conflict:
            self.ledger.reserve([self.row("b"), self.row("a", "end")])
        self.assertEqual(conflict.exception.code, 409)
        self.assertEqual(len(self.ledger.pending("timeline")), 1)

    def test_scope_authoritative_and_first_arrival_immutable(self):
        first = self.row("a")
        self.ledger.reserve([first])
        self.now += NS
        self.ledger.reserve([first, self.row("a", "end", identity={**self.identity, "environment": "dev"})])
        rows = [json.loads(data) for _, _, data in self.ledger.pending("timeline")]
        self.assertEqual({r["environment"]: r["accepted_ns"] for r in rows},
                         {"pilot": self.now - NS, "dev": self.now})

    def test_expired_source_cannot_clear_undelivered_coverage(self):
        self.ledger.reserve([self.row("a", age=7 * DAY - NS)])
        self.now += 2 * NS
        self.ledger.clean()
        self.assertEqual(self.ledger.pending("timeline"), [])
        self.assertEqual(self.ledger.drain(self.now)["pending"], 1)
        self.assertEqual(self.ledger.db.execute("SELECT raw,timeline FROM observations").fetchone(),
                         (None, None))

    def test_project_standard_severity_and_discard_body(self):
        payload = envelope([(self.now, {"event_id": "a", "event_name": "start",
                           "component": "test", "operation": "check", "producer": "forged"})])
        log = payload["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
        log.update(body={"stringValue": "private"}, severityText="warn", severityNumber=13)
        self.ledger.reserve(records(payload, self.identity, self.now))
        raw = json.loads(self.ledger.pending("raw")[0][2])
        timeline = json.loads(self.ledger.pending("timeline")[0][2])
        self.assertEqual((raw["traffic"], raw["producer"], raw["severity_number"], raw["severity_text"]),
                         ("live", "misty", 13, "WARN"))
        self.assertNotIn("body", raw)
        self.assertNotIn("severity_number", timeline)
        self.assertNotIn("severity_text", timeline)

    def test_scope_token_rotation_and_revocation(self):
        sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
        import bootstrap
        import producer
        directory = Path(self.tmp.name)
        (directory / "producers.json").write_text("{}")
        with patch.object(bootstrap, "SECRETS", directory), patch.object(producer, "SECRETS", directory), \
             patch.object(producer, "compose"), patch("builtins.print"):
            producer.change("add", "misty", "dev")
            first = json.loads((directory / "producers.json").read_text())
            producer.change("add", "misty", "dev")
            self.assertEqual(json.loads((directory / "producers.json").read_text()), first)
            producer.change("rotate", "misty", "dev")
            second = json.loads((directory / "producers.json").read_text())
            self.assertTrue(set(first).isdisjoint(second))
            producer.change("revoke", "misty", "dev")
            self.assertEqual(json.loads((directory / "producers.json").read_text()), {})


if __name__ == "__main__":
    unittest.main()
