import io
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from ops.backup import PARTS, receive, restore, snapshot, stream
from rollups.worker import state_db


class RotationTest(unittest.TestCase):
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
            (src / "definitions/metric.txt").write_bytes(b"test definition")
            progress = [("first_hour", 0), ("next_hour", 3600 * 10**9)]
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.executemany("INSERT INTO progress VALUES(?,?)", progress)
            archive = io.BytesIO()
            stream(src, archive)
            data = archive.getvalue()
            for day in ("2026-01-01", "2026-01-02"):
                receive(dest, 4 * len(data), io.BytesIO(data), day)
            for candidate, limit in ((data.replace(b"test ledger", b"lost ledger"), 4 * len(data)),
                                     (data, 2 * len(data)), (data[:1024], 4 * len(data))):
                with self.assertRaises(ValueError):
                    receive(dest, limit, io.BytesIO(candidate), "2026-01-03")
                self.assertEqual(len(list(dest.glob("*.tar"))), 2)
            receive(dest, 4 * len(data), io.BytesIO(data), "2026-01-03")
            self.assertEqual(sorted(p.name[-6:] for p in dest.glob("*.tar")), ["02.tar", "03.tar"])
            output = Path(tmp) / "recovered"
            restore(dest / "lighthouse-2026-01-03.tar", output)
            self.assertEqual((output / "core/lighthouse/state").read_bytes(), b"test checkpoint")
            self.assertEqual((output / "intake/intake.sqlite3").read_bytes(), b"test ledger")
            self.assertEqual((output / "definitions/metric.txt").read_bytes(), b"test definition")
            cursor = output / "rollups/lighthouse-staging.sqlite"
            db = sqlite3.connect(cursor.as_uri() + "?mode=ro", uri=True)
            try:
                self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
                self.assertEqual(db.execute("SELECT key, ns FROM progress ORDER BY key").fetchall(), progress)
            finally:
                db.close()
            with self.assertRaises(ValueError):
                restore(dest / "lighthouse-2026-01-03.tar", output)
