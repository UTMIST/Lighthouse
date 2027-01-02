"""Exercise real SQLite page allocation and the maintenance upgrade offline."""
from contextlib import closing, redirect_stderr
import io
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from events import DAY
from ledger import Ledger
from ops.upgrade_ledger import upgrade


class Recovery(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "intake.sqlite3"
        self.now = 100 * DAY

    def open(self):
        ledger = Ledger(self.path, clock=lambda: self.now)
        self.addCleanup(ledger.db.close)
        return ledger

    def row(self, key):
        return self.now, dict(producer="misty", environment="pilot", event_name="start",
                              event_id=str(key), component="discord-bot", operation="recording",
                              traffic="synthetic", trace_id="a" * 32)

    def test_paused_ledger_reclaims_allocated_blocks_and_preserves_gap(self):
        ledger = self.open()
        self.assertTrue(ledger.incremental)
        for batch in range(20):
            keys = ledger.reserve([self.row(batch * 256 + j) for j in range(256)])
            for tier in ("timeline", "raw"):
                ledger.delivered(tier, keys)
        ledger.reserve([self.row("missed")])
        self.now += DAY
        survivor = self.row("survivor")
        ledger.reserve([survivor])

        def allocated():
            return sum(p.stat().st_blocks * 512 for p in self.path.parent.iterdir())

        peak = allocated()
        self.assertGreater(peak, 1024**2)
        self.assertEqual(ledger.pressure(90), "paused")
        ledger.db.close()
        ledger = self.open()
        self.assertEqual(ledger.pressure(75), "paused")
        self.now += 6 * DAY
        for _ in range(20):
            ledger.clean()
        self.assertLess(allocated(), peak // 2)
        self.assertEqual(ledger.pressure(90 * allocated() / peak), "ok")
        self.assertEqual(ledger.drain(self.now), {"pending": 2, "oldest_pending_ns": 100 * DAY})
        ledger.reserve([survivor])
        self.assertEqual(len(ledger.pending("timeline")), 1)
        self.assertFalse(ledger.pending("raw"))
        self.assertEqual(ledger.db.execute("PRAGMA integrity_check").fetchall(), [("ok",)])

    def test_expiry_and_drain_skip_delivered_history(self):
        ledger = self.open()
        with ledger.db:
            ledger.db.executemany("INSERT INTO observations(identity,digest,source_ns,accepted_ns) VALUES(?,?,?,?)",
                                  ((i.to_bytes(32, "big"), bytes(32), self.now - 4 * DAY, self.now)
                                   for i in range(10000)))
        ledger.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        # A full historical scan needs well over 10,000 VM instructions.
        ledger.db.set_progress_handler(lambda: 1, 10000)
        try:
            ledger.clean()
            self.assertEqual(ledger.drain(self.now)["pending"], 0)
        finally:
            ledger.db.set_progress_handler(None, 0)

    def test_rollback_cannot_erase_proof_of_a_missing_compact_delivery(self):
        ledger = self.open()
        ledger.reserve([self.row("orphan")])
        with ledger.db as db:
            db.execute("UPDATE observations SET timeline=NULL")
        db.close()
        with self.assertRaisesRegex(ValueError, "missing timeline"):
            upgrade(self.path, legacy_columns=True)
        self.assertEqual(self.open().drain(self.now)["pending"], 1)

    def test_rollback_preserves_outbox_allows_old_insert_and_reopens(self):
        ledger = self.open()
        ledger.reserve([self.row("pending")])
        ledger.pressure(90)
        before = ledger.db.execute("SELECT * FROM observations").fetchone()
        ledger.db.close()
        upgrade(self.path, legacy_columns=True)
        self.assertIn("already", upgrade(self.path, legacy_columns=True))
        with closing(sqlite3.connect(self.path)) as db, db:
            self.assertEqual(db.execute("SELECT * FROM observations").fetchone(), before[:7])
            db.execute("INSERT INTO observations VALUES(?,?,?,?,?,?,0)",
                       (bytes(32), bytes(32), self.now, self.now, None, None))
        ledger = self.open()
        self.assertEqual(ledger.pressure(75), "paused")
        self.assertEqual(ledger.pending("timeline")[0][0], before[0])
        self.assertEqual(ledger.db.execute("SELECT COUNT(*) FROM observations WHERE timeline_required IS NULL")
                         .fetchone(), (2,))

    def test_eight_column_upgrade_does_not_certify_preexisting_compact_payloads(self):
        ledger = self.open()
        ledger.reserve([self.row("old")])
        pending = ledger.pending("timeline")
        ledger.db.execute("DROP INDEX orphan_timeline")
        ledger.db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
        ledger.db.close()
        ledger = self.open()
        self.assertEqual(pending, ledger.pending("timeline"))
        self.assertEqual(ledger.db.execute("SELECT timeline_digest FROM observations").fetchone(), (b"",))
        ledger.reserve([self.row("old"), self.row("new")])
        sizes = sorted(len(r[0]) for r in ledger.db.execute("SELECT timeline_digest FROM observations"))
        self.assertEqual(sizes, [0, 32])
        before = ledger.pending("timeline")
        ledger.db.close()
        upgrade(self.path, legacy_columns=True)
        ledger = self.open()
        self.assertEqual(before, ledger.pending("timeline"))
        self.assertEqual(ledger.db.execute("SELECT DISTINCT timeline_digest FROM observations").fetchall(), [(b"",)])

    def test_upgrade_requires_idle_valid_ledger_and_scratch_space(self):
        with self.assertRaises(FileNotFoundError):
            upgrade(self.path)
        ledger = self.open()
        ledger.reserve([self.row("pending")])
        ledger.pressure(90)
        before = ledger.pending("timeline")
        ledger.db.executescript("PRAGMA auto_vacuum=NONE; VACUUM;")
        ledger.db.close()
        with redirect_stderr(io.StringIO()) as warning:
            ledger = self.open()
        self.assertIn("offline ledger upgrade", warning.getvalue())
        self.assertFalse(ledger.incremental)
        with self.assertRaises(sqlite3.OperationalError):
            upgrade(self.path)
        ledger.db.close()
        with patch("ops.upgrade_ledger.shutil.disk_usage") as usage:
            usage.return_value.free = 1
            with self.assertRaisesRegex(ValueError, "scratch space"):
                upgrade(self.path)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA auto_vacuum").fetchone(), (0,))
        upgrade(self.path)
        self.assertIn("already", upgrade(self.path))
        ledger = self.open()
        self.assertTrue(ledger.incremental)
        self.assertEqual(ledger.pending("timeline"), before)
        self.assertEqual(ledger.pressure(75), "paused")
        self.assertEqual(ledger.drain(self.now)["oldest_pending_ns"], self.now)
