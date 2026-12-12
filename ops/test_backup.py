import io
from pathlib import Path
import tempfile
import unittest

from ops.backup import PARTS, receive, restore, stream


class RotationTest(unittest.TestCase):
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
            with self.assertRaises(ValueError):
                restore(dest / "lighthouse-2026-01-03.tar", output)
