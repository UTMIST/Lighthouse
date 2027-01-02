import fcntl
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from rollups import archive
from rollups.__main__ import export_pending
from rollups.metric import DAY, VERSION, iso, timestamp
from rollups.worker import state_db


class ArchiveRecovery(unittest.TestCase):
    def test_invalid_archive_position_cannot_silently_skip_closed_months(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = timestamp("2026-02-28T12:00:00Z")
            through = timestamp("2026-04-01T00:00:00Z")
            store = Mock(prefix="disposable")
            for position in (first, through - DAY, through + 30 * DAY):
                with state_db(tmp, "disposable-production") as db:
                    db.executemany("INSERT OR REPLACE INTO progress VALUES(?,?)",
                                   [("first_hour", first), ("next_hour", through),
                                    ("next_day", through), ("next_archive", position)])
                with self.subTest(position=position), patch.dict("os.environ", ROLLUP_ARCHIVE_CONFIGURED="yes"), \
                        patch("rollups.__main__.Path") as path, patch("builtins.print") as report:
                    export_pending(store, tmp, "/archive", through)
                    report.assert_called_once()
                    self.assertIn("invalid archive cursor", report.call_args.args[0])
                    path.assert_not_called()
            store.read_days.assert_not_called()

    def test_automatic_copy_requires_configured_mount_and_keeps_checkpoint_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            day = timestamp("2026-02-28T00:00:00Z")
            out = Path(tmp) / "offsite"
            out.mkdir()
            marker = out / ".lighthouse-archive"
            store = Mock(prefix="disposable")
            store.read_days.return_value = [dict(time=iso(day), producer="misty", observed=1, affected=0,
                                                 unknown_outcome=0, complete_hours=24, expected_hours=24,
                                                 partial=False, metric_version=VERSION)]
            stream = "disposable-production"
            with state_db(tmp, stream) as db:
                db.executemany("INSERT INTO progress VALUES(?,?)",
                               [("first_hour", day), ("next_hour", day + DAY), ("next_day", day + DAY)])

            def export(configured="yes"):
                with patch.dict("os.environ", {"ROLLUP_ARCHIVE_CONFIGURED": configured}), \
                        patch("rollups.__main__.Path", return_value=out), patch("builtins.print"):
                    export_pending(store, tmp, "/archive", day + DAY)
                with state_db(tmp, stream) as db:
                    return dict(db.execute("SELECT key,ns FROM progress")).get("next_archive")

            self.assertIsNone(export())
            marker.touch()
            self.assertIsNone(export(""))
            store.read_days.assert_not_called()
            create = archive.create

            def copy(store, destination, *args):
                # A blocked remote filesystem must leave corrections free to run.
                with (Path(tmp) / (stream + ".lock")).open("a") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return create(store, out, *args)

            def lost_mount(*args):
                result = copy(*args)
                marker.unlink()
                return result

            with patch.object(archive, "create", side_effect=lost_mount):
                self.assertIsNone(export())
            self.assertEqual(archive.verify(out / "2026-02")["observed"], 1)
            marker.touch()
            with patch.object(archive, "create", side_effect=copy):
                self.assertEqual(export(), day + DAY)
                self.assertEqual(export(), day + DAY)
            self.assertEqual(store.read_days.call_count, 2)
