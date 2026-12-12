"""Regression tests for scoped acceptance, conflict atomicity and coverage gaps."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from events import BadInput, DAY, NS, envelope, records
from ledger import Ledger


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
