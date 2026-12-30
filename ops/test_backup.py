import io
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from ops.backup import PARTS, STREAM_TIMEOUT, receive, restore, snapshot, stream
from rollups.worker import state_db


class RotationTest(unittest.TestCase):
    def test_timeout_restarts_all_services_even_if_another_restart_times_out(self):
        with tempfile.TemporaryDirectory() as tmp, patch("ops.backup.ROOT", Path(tmp)), \
             patch("subprocess.check_output", return_value="rollup-staging intake influxdb"), \
             patch("subprocess.run") as run:
            def invoke(cmd, **kwargs):
                self.assertGreater(kwargs["timeout"], 0)
                if cmd[-1] == "backup-stream":
                    self.assertEqual(kwargs["timeout"], STREAM_TIMEOUT)
                    raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])
                if cmd[-2:] == ["start", "influxdb"]:
                    raise subprocess.TimeoutExpired(cmd, kwargs["timeout"])
                return subprocess.CompletedProcess(cmd, 0)

            run.side_effect = invoke
            with self.assertRaisesRegex(RuntimeError, "restart required for: influxdb"):
                snapshot()
            self.assertEqual([c.args[0][-2:] for c in run.call_args_list[-3:]],
                             [["start", "influxdb"], ["start", "intake"], ["start", "rollup-staging"]])

    def test_snapshot_stops_and_restores_staging_when_backup_fails(self):
        running = "rollup-staging\nintake\ninfluxdb\n"
        with tempfile.TemporaryDirectory() as tmp, patch("ops.backup.ROOT", Path(tmp)), \
             patch("subprocess.check_output", return_value=running), patch("subprocess.run") as run:
            run.return_value.returncode = 0

            def invoke(cmd, **kwargs):
                if cmd[-1] == "backup-stream":
                    raise RuntimeError("backup failed")
                return run.return_value

            run.side_effect = invoke
            with self.assertRaisesRegex(RuntimeError, "backup failed"):
                snapshot()
            commands = [call.args[0] for call in run.call_args_list]
            self.assertEqual([cmd[-4:] for cmd in commands[:3]],
                             [["stop", "-t", "45", name] for name in ("rollup-staging", "intake", "influxdb")])
            self.assertEqual([cmd[-2:] for cmd in commands[4:]],
                             [["start", name] for name in ("influxdb", "intake", "rollup-staging")])

    def test_rotates_only_after_verified_candidate(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "source"
            dest = Path(tmp) / "backup"
            for part in PARTS:
                (src / part).mkdir(parents=True)
            (src / "core/lighthouse").mkdir()
            (src / "core/lighthouse/state").write_bytes(b"test checkpoint")
            (src / "intake/intake.sqlite3").write_bytes(b"test ledger")
            definition = "definitions/misty.voice_loss.v1.txt"
            (src / definition).write_bytes(b"test definition")
            progress = [("first_hour", 0), ("next_day", 0), ("next_hour", 3600 * 10**9)]
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.executemany("INSERT INTO progress VALUES(?,?)", progress)
            archive = io.BytesIO()
            stream(src, archive)
            data = archive.getvalue()
            for day in ("2026-01-01", "2026-01-02"):
                receive(dest, 4 * len(data), io.BytesIO(data), day, "staging")
            for candidate, limit in ((data.replace(b"test ledger", b"lost ledger"), 4 * len(data)),
                                     (data, 2 * len(data)), (data[:1024], 4 * len(data))):
                with self.assertRaises(ValueError):
                    receive(dest, limit, io.BytesIO(candidate), "2026-01-03", "staging")
                self.assertEqual(len(list(dest.glob("*.tar"))), 2)
            with self.assertRaisesRegex(ValueError, "missing production cursor"):
                receive(dest, 4 * len(data), io.BytesIO(data), "2026-01-03", "production")
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("UPDATE progress SET ns=1 WHERE key='next_hour'")
            cursor = src / "rollups/lighthouse-staging.sqlite"
            for value in (cursor.read_bytes(), b"not a database", None):
                if value is None:
                    cursor.unlink()
                else:
                    cursor.write_bytes(value)
                bad = io.BytesIO()
                stream(src, bad)
                with self.assertRaisesRegex(ValueError, "cursor"):
                    receive(dest, 4 * len(data), io.BytesIO(bad.getvalue()), "2026-01-03", "staging")
                self.assertEqual(sorted(p.name[-6:] for p in dest.glob("*.tar")), ["01.tar", "02.tar"])
                self.assertFalse((dest / ".lighthouse-candidate.tar").exists())
            result = receive(dest, 4 * len(data), io.BytesIO(data), "2026-01-03", "staging")
            self.assertEqual(result["progress"], dict(progress))
            self.assertEqual(sorted(p.name[-6:] for p in dest.glob("*.tar")), ["02.tar", "03.tar"])
            output = Path(tmp) / "recovered"
            restore(dest / "lighthouse-2026-01-03.tar", output)
            self.assertEqual((output / "core/lighthouse/state").read_bytes(), b"test checkpoint")
            self.assertEqual((output / "intake/intake.sqlite3").read_bytes(), b"test ledger")
            self.assertEqual((output / definition).read_bytes(), b"test definition")
            cursor = output / "rollups/lighthouse-staging.sqlite"
            db = sqlite3.connect(cursor.as_uri() + "?mode=ro", uri=True)
            try:
                self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
                self.assertEqual(db.execute("SELECT key, ns FROM progress ORDER BY key").fetchall(), progress)
            finally:
                db.close()
            with self.assertRaises(ValueError):
                restore(dest / "lighthouse-2026-01-03.tar", output)
