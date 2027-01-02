import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from ops.backup import CHUNK, DEFINITION, HOUR, LEDGER, PARTS, ROOT, STREAM_TIMEOUT, receive, restore, snapshot, stream
from rollups.metric import CORRECTION
from rollups.test_rollups import MemoryStore, event
from rollups.worker import Worker, state_db

sys.path.insert(0, str(ROOT / "intake"))
from ledger import Ledger

PROGRESS = [("first_hour", 0), ("next_day", 0), ("next_hour", 3600 * 10**9)]


def source(tmp):
    src = Path(tmp) / "source"
    for part in PARTS:
        (src / part).mkdir(parents=True)
    (src / "core/lighthouse").mkdir()
    (src / "core/lighthouse/state").write_bytes(b"test checkpoint")
    Ledger(src / LEDGER).db.close()
    shutil.copyfile(ROOT / "rollups" / DEFINITION, src / DEFINITION)
    with state_db(src / "rollups", "lighthouse-staging") as db:
        db.executemany("INSERT INTO progress VALUES(?,?)", PROGRESS)
    return src


def candidate(src):
    archive = io.BytesIO()
    stream(src, archive)
    archive.seek(0)
    return archive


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

    def test_rejects_new_checksums_over_unusable_ledger_and_altered_definition(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            for day in ("2026-01-01", "2026-01-02"):
                receive(dest, 8 * CHUNK, candidate(src), day, "staging")
            retained = {p.name: p.read_bytes() for p in dest.glob("*.tar")}
            unrelated = Path(tmp) / "wrong.sqlite"
            db = sqlite3.connect(unrelated)
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("CREATE TABLE rehearsal(event_id TEXT)")
            db.close()
            for name, bad, error in ((LEDGER, b"", "ledger"), (LEDGER, b"not SQLite", "ledger"),
                                     (LEDGER, unrelated.read_bytes(), "ledger"), (DEFINITION, b"", "definition"),
                                     (DEFINITION, b"x" * (src / DEFINITION).stat().st_size, "definition")):
                with self.subTest(name=name, size=len(bad)):
                    original = (src / name).read_bytes()
                    (src / name).write_bytes(bad)
                    for day in ("2026-01-02", "2026-01-03"):
                        with self.assertRaisesRegex(ValueError, error):
                            receive(dest, 8 * CHUNK, candidate(src), day, "staging")
                    self.assertEqual({p.name: p.read_bytes() for p in dest.glob("*.tar")}, retained)
                    (src / name).write_bytes(original)
            ledger = Ledger(src / LEDGER)
            try:
                ledger.reserve([(ledger.clock(), dict(producer="misty", environment="pilot", traffic="synthetic",
                                                      event_id="retry", event_name="start",
                                                      component="test", operation="check"))])
                for invalid in ("{", "{}"):
                    with ledger.db:
                        ledger.db.execute("UPDATE observations SET raw=?", (invalid,))
                    with self.assertRaisesRegex(ValueError, "ledger outbox"):
                        receive(dest, 8 * CHUNK, candidate(src), "2026-01-03", "staging")
            finally:
                ledger.db.close()
            self.assertEqual({p.name: p.read_bytes() for p in dest.glob("*.tar")}, retained)

    def test_pending_payloads_must_match_the_reservation(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            ledger = Ledger(src / LEDGER)
            try:
                ledger.reserve([(ledger.clock(), dict(producer="misty", environment="pilot", traffic="synthetic",
                                                     event_id="retry", event_name="start", elapsed_ms=14,
                                                     component="test", operation="check", dropped_before=2))])
                raw, timeline, digest = ledger.db.execute("SELECT raw,timeline,timeline_digest FROM observations").fetchone()
                # Either tier can be acknowledged first. The compact tier omits
                # elapsed_ms, so its identity survives without the full digest.
                def set_pending(full, compact):
                    with ledger.db:
                        ledger.db.execute("UPDATE observations SET raw=?, timeline=?, timeline_digest=?",
                                          (full, compact, digest if compact else None))

                for pair in ((raw, timeline), (None, timeline), (raw, None)):
                    set_pending(*pair)
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
                compact_fields = json.loads(timeline)
                missing_traffic = json.dumps({k: v for k, v in compact_fields.items() if k != "traffic"})
                missing_gap = json.dumps({k: v for k, v in compact_fields.items() if k != "dropped_before"})
                for full, compact in ((json.dumps(dict(json.loads(raw), operation="other")), None),
                                      (None, json.dumps(dict(json.loads(timeline), event_id="other"))),
                                      (raw, json.dumps(dict(compact_fields, operation="other"))),
                                      (raw, raw), (None, raw), (raw, missing_gap),
                                      (raw, missing_traffic), (None, missing_traffic),
                                      (None, json.dumps(dict(compact_fields, dropped_before="2"))),
                                      (None, json.dumps(dict(compact_fields, dropped_before=-1))),
                                      (None, json.dumps(dict(compact_fields, deployment="invalid symbol"))),
                                      (None, json.dumps(dict(compact_fields, unexpected="other")))):
                    set_pending(full, compact)
                    with self.subTest(full=full is not None, compact=compact), self.assertRaisesRegex(ValueError, "ledger outbox"):
                        receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            finally:
                ledger.db.close()
            self.assertEqual([p.name for p in dest.glob("*.tar")], ["lighthouse-2026-01-01.tar"])

    def test_pending_timeline_has_its_own_checksum_until_delivery_or_expiry(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            ledger = Ledger(src / LEDGER)
            try:
                now = ledger.clock()
                fields = dict(producer="misty", environment="staging", traffic="synthetic",
                              component="discord-bot", operation="recording", event_id="event",
                              event_name="capture.voice_lost", elapsed_ms=1)
                keys = ledger.reserve([(now, fields)])
                ledger.delivered("raw", keys)
                data, checksum = ledger.db.execute("SELECT timeline,timeline_digest FROM observations").fetchone()
                self.assertEqual(len(checksum), 32)
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
                for payload, digest in ((data.replace("voice_lost", "drained"), checksum),
                                        (data, bytes(32)), (data, None)):
                    with ledger.db:
                        ledger.db.execute("UPDATE observations SET timeline=?,timeline_digest=?", (payload, digest))
                    with self.assertRaisesRegex(sqlite3.DatabaseError, "digest"):
                        ledger.pending("timeline")
                    with self.assertRaisesRegex(ValueError, "timeline digest"):
                        receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                with ledger.db:
                    ledger.db.execute("UPDATE observations SET timeline=?,timeline_digest=?", (data, checksum))
                ledger.delivered("timeline", keys)
                self.assertEqual(ledger.db.execute("SELECT timeline,timeline_digest FROM observations").fetchone(),
                                 (None, None))
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                ledger.reserve([(now, dict(fields, event_id="missed"))])
                ledger.clock = lambda: now + 7 * 86400 * 10**9
                ledger.clean()
                self.assertEqual(ledger.db.execute("SELECT timeline,timeline_digest,missed FROM observations").fetchall(),
                                 [(None, None, 1)])
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-03", "staging")
            finally:
                ledger.db.close()

    def test_legacy_compact_gap_and_acceptance_must_survive_rotation(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            now = 1_800_000_000 * 10**9
            ledger = Ledger(src / LEDGER, clock=lambda: now)
            try:
                fields = dict(producer="misty", environment="staging", traffic="synthetic",
                              component="discord-bot", operation="answer", event_id="gap",
                              event_name="admitted", dropped_before=2, elapsed_ms=4)
                keys = ledger.reserve([(now, fields)])
                ledger.delivered("raw", keys)
                ledger.db.execute("DROP INDEX orphan_timeline")
                ledger.db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
                data, = ledger.db.execute("SELECT timeline FROM observations").fetchone()
                original = json.loads(data)
                for day in ("2026-01-01", "2026-01-02"):
                    receive(dest, 8 * CHUNK, candidate(src), day, "staging")
                retained = {p.name: p.read_bytes() for p in dest.glob("*.tar")}
                # A valid legacy queue has no independent compact checksum.
                # Losing the drop report would silently erase the coverage gap.
                for changes in ({"dropped_before": 0}, {"traffic": "live"},
                                {"accepted_ns": float(now)}, {"trace_id": "0" * 32}):
                    with ledger.db:
                        ledger.db.execute("UPDATE observations SET timeline=?",
                                          (json.dumps(dict(original, **changes)),))
                    for day in ("2026-01-02", "2026-01-03", "2026-01-04"):
                        with self.subTest(changes=changes, day=day), self.assertRaisesRegex(ValueError, "outbox"):
                            receive(dest, 8 * CHUNK, candidate(src), day, "staging")
                    self.assertEqual({p.name: p.read_bytes() for p in dest.glob("*.tar")}, retained)
            finally:
                ledger.db.close()

    def test_validate_retention_at_acceptance_not_at_backup_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            second = 10**9
            day = 86400 * second
            now = 100 * day
            ledger = Ledger(src / LEDGER, clock=lambda: now)
            try:
                fields = dict(producer="misty", environment="production", traffic="live",
                              component="test", operation="recording", event_id="start", event_name="start")
                ledger.reserve([(now - 7 * day + 1, fields), (now + 60 * second, dict(fields, event_id="next"))])
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
                for stamp in (now - 7 * day, now + 60 * second + 1, -1):
                    with ledger.db:
                        ledger.db.execute("UPDATE observations SET source_ns=? WHERE raw IS NULL", (stamp,))
                    with self.assertRaisesRegex(ValueError, "ledger observation"):
                        receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                with ledger.db:
                    ledger.db.execute("UPDATE observations SET source_ns=? WHERE raw IS NULL", (now - 7 * day + 1,))
                    ledger.db.execute("UPDATE observations SET source_ns=? WHERE raw IS NOT NULL", (now - 2 * day,))
                with self.assertRaisesRegex(ValueError, "ledger observation"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            finally:
                ledger.db.close()

    def test_checks_committed_wal_state_and_restores_pending_observations(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            active = Path(tmp) / "active"
            ledger = Ledger(active)
            try:
                ledger.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                now = ledger.clock()
                ledger.reserve([(now, dict(producer="misty", environment="pilot", traffic="synthetic",
                                           event_id="retry", event_name="start", component="test", operation="check"))])
                for suffix in ("", "-wal", "-shm"):
                    shutil.copyfile(Path(tmp) / ("active" + suffix), src / (LEDGER + suffix))
                result = receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
                restored = Path(tmp) / "recovered"
                restore(dest / result["latest"], restored)
                self.assertFalse((restored / (LEDGER + "-shm")).exists())
                recovered = Ledger(restored / LEDGER)
                try:
                    for tier in ("raw", "timeline"):
                        self.assertEqual(recovered.pending(tier), ledger.pending(tier))
                        self.assertEqual(len(recovered.pending(tier)), 1)
                finally:
                    recovered.db.close()
                wal = src / (LEDGER + "-wal")
                valid = wal.read_bytes()
                wire = candidate(src)
                limit = 2 * len(wire.getvalue()) + (src / LEDGER).stat().st_size + 2 * len(valid) - 1
                with self.assertRaisesRegex(ValueError, "insufficient verification space"):
                    receive(dest, limit, wire, "2026-01-02", "staging")
                for bad in (b"", b"garbage", valid[:-1], valid[:-1] + bytes([valid[-1] ^ 1])):
                    wal.write_bytes(bad)
                    with self.assertRaisesRegex(ValueError, "ledger"):
                        receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                (src / (LEDGER + "-shm")).unlink()
                wal.write_bytes(valid + valid[32:64])
                with self.assertRaisesRegex(ValueError, "ledger WAL tail"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                # A mismatched salt does not make a truncated frame healthy.
                partial = bytearray(valid[32:48])
                partial[8] ^= 1
                wal.write_bytes(valid + partial)
                with self.assertRaisesRegex(ValueError, "ledger WAL tail"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                # A healthy base file must not mask committed, invalid pressure state.
                with ledger.db:
                    ledger.db.execute("DELETE FROM pressure")
                for suffix in ("-wal", "-shm"):
                    shutil.copyfile(Path(tmp) / ("active" + suffix), src / (LEDGER + suffix))
                with self.assertRaisesRegex(ValueError, "ledger state"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                self.assertEqual([p.name for p in dest.glob("*.tar")], [result["latest"]])
            finally:
                ledger.db.close()

    def test_matching_frame_counts_cannot_hide_a_stale_wal(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            active = Path(tmp) / "active"
            ledger = Ledger(active)
            try:
                for key in ("first", "second"):
                    ledger.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    ledger.reserve([(ledger.clock(), dict(producer="misty", environment="staging",
                                                          traffic="synthetic", event_id=key, event_name="start",
                                                          component="test", operation="check"))])
                    if key == "first":
                        previous = Path(str(active) + "-wal").read_bytes()
                for suffix in ("", "-shm", "-wal"):
                    shutil.copyfile(str(active) + suffix, src / (LEDGER + suffix))
            finally:
                ledger.db.close()
            result = receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
            # This older, independently valid generation recovers only the
            # first observation despite having exactly as many committed frames.
            wal = src / (LEDGER + "-wal")
            current = wal.read_bytes()
            self.assertEqual(len(previous), len(current))
            wal.write_bytes(previous)
            with self.assertRaisesRegex(ValueError, "ledger WAL"):
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            self.assertEqual([p.name for p in dest.glob("*.tar")], [result["latest"]])
            # A rebuilt index for the correct generation remains valid.
            wal.write_bytes(current)
            (src / (LEDGER + "-shm")).unlink()
            db = sqlite3.connect(src / LEDGER)
            try:
                self.assertEqual(db.execute("SELECT count(*) FROM observations").fetchone(), (2,))
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            finally:
                db.close()

    def test_wal_without_index_cannot_hide_a_later_transaction_behind_one_bad_salt(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            active = Path(tmp) / "active"
            wal = Path(str(active) + "-wal")
            ledger = Ledger(active)
            try:
                ledger.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                for key in ("first", "second"):
                    ledger.reserve([(ledger.clock(), dict(producer="misty", environment="staging",
                                                          traffic="synthetic", event_id=key, event_name="start",
                                                          component="test", operation="check"))])
                    if key == "first":
                        boundary = wal.stat().st_size
                frame = 24 + ledger.db.execute("PRAGMA page_size").fetchone()[0]
                shutil.copyfile(active, src / LEDGER)
                data = bytearray(wal.read_bytes())
            finally:
                ledger.db.close()
            # Some SQLite builds keep an index from the empty source fixture.
            # This snapshot carries only the copied database and its WAL.
            (src / (LEDGER + "-shm")).unlink(missing_ok=True)
            target = src / (LEDGER + "-wal")
            target.write_bytes(data)
            for day in ("2026-01-01", "2026-01-02"):
                receive(dest, 8 * CHUNK, candidate(src), day, "staging")
            retained = {p.name: p.read_bytes() for p in dest.glob("*.tar")}
            data[boundary + 8] ^= 1
            self.assertEqual(data[boundary + frame + 8:boundary + frame + 16], data[16:24])
            target.write_bytes(data)
            for day in ("2026-01-02", "2026-01-03"):
                with self.assertRaisesRegex(ValueError, "ledger WAL tail"):
                    receive(dest, 8 * CHUNK, candidate(src), day, "staging")
            self.assertEqual({p.name: p.read_bytes() for p in dest.glob("*.tar")}, retained)

    def test_empty_persistent_wal_requires_a_complete_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            active = Path(tmp) / "active"
            ledger = Ledger(active)
            try:
                ledger.pressure(90)
                busy, frames, copied = ledger.db.execute("PRAGMA wal_checkpoint(FULL)").fetchone()
                self.assertEqual((busy, copied), (0, frames))
                self.assertGreater(frames, 0)
                # Reproduce a persistent-WAL close on builds which normally
                # unlink both sidecars. Only truncate the disposable copy.
                shutil.copyfile(active, src / LEDGER)
                header = Path(str(active) + "-shm").read_bytes()
                index = src / (LEDGER + "-shm")
                index.write_bytes(header)
                (src / (LEDGER + "-wal")).write_bytes(b"")
            finally:
                ledger.db.close()
            result = receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
            restored = Path(tmp) / "recovered"
            restored_count = restore(dest / result["latest"], restored)["restored_files"]
            self.assertEqual(restored_count, result["verified_files"] - 1)
            self.assertFalse((restored / (LEDGER + "-shm")).exists())
            recovered = Ledger(restored / LEDGER)
            try:
                self.assertEqual(recovered.pressure(75), "paused")
            finally:
                recovered.db.close()
            for offset in (48, 96):
                invalid = bytearray(header)
                invalid[offset] ^= 1
                index.write_bytes(invalid)
                with self.assertRaisesRegex(ValueError, "ledger WAL"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            self.assertEqual([p.name for p in dest.glob("*.tar")], [result["latest"]])

    def test_reused_wal_and_legacy_ledger(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            ledger = Ledger(src / LEDGER)
            try:
                ledger.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
                for i in range(300):
                    ledger.pressure(10 if i % 2 else 90)
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
                ledger.db.execute("DROP INDEX orphan_timeline")
                ledger.db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
                ledger.db.execute("ALTER TABLE observations DROP COLUMN timeline_required")
            finally:
                ledger.db.close()
            receive(dest, 8 * CHUNK, candidate(src), "2026-01-03", "staging")

    def test_reused_wal_at_current_and_legacy_size_limits(self):
        for mib in (1, 4):
            with self.subTest(mib=mib), tempfile.TemporaryDirectory() as tmp:
                src = source(tmp)
                dest = Path(tmp) / "backup"
                active = Path(tmp) / "active"
                ledger = Ledger(active)
                try:
                    limit = mib * 1024**2
                    ledger.db.execute(f"PRAGMA journal_size_limit={limit}")
                    ledger.db.execute("PRAGMA wal_autocheckpoint=0")
                    stamp = ledger.clock()
                    for i in range(32):
                        ledger.reserve([(stamp, dict(producer="misty", environment="staging", traffic="synthetic",
                                                    event_id=f"r{i}-{j}", event_name="capture.started",
                                                    component="discord-bot", operation="recording"))
                                        for j in range(256)])
                        if Path(str(active) + "-wal").stat().st_size > limit:
                            break
                    if mib == 4:
                        ledger.db.execute("DROP INDEX orphan_timeline")
                        ledger.db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
                        ledger.db.execute("ALTER TABLE observations DROP COLUMN timeline_required")
                    # SQLite reuses a checkpointed WAL, cutting the stale
                    # final frame at the configured journal size limit.
                    ledger.db.execute("PRAGMA wal_checkpoint(FULL)")
                    ledger.pressure(90)
                    frame = 24 + ledger.db.execute("PRAGMA page_size").fetchone()[0]
                    for suffix in ("", "-wal", "-shm"):
                        shutil.copyfile(str(active) + suffix, src / (LEDGER + suffix))
                finally:
                    ledger.db.close()
                wal = src / (LEDGER + "-wal")
                valid = wal.read_bytes()
                self.assertEqual(len(valid), limit)
                self.assertNotEqual((limit - 32) % frame, 0)
                result = receive(dest, 64 * CHUNK, candidate(src), "2026-01-01", "staging")
                restore(dest / result["latest"], Path(tmp) / "restored")
                recovered = Ledger(Path(tmp) / "restored" / LEDGER)
                try:
                    self.assertEqual(recovered.pressure(75), "paused")
                    self.assertEqual(len(recovered.pending("raw")), 256)
                finally:
                    recovered.db.close()
                # A matching salt in the retained tail still signals a lost
                # current transaction. An arbitrary partial frame also fails.
                damaged = bytearray(valid)
                offset = 32 + ((limit - 32) // frame - 1) * frame + 8
                damaged[offset:offset + 8] = valid[16:24]
                for bad in (valid[:-1], damaged):
                    wal.write_bytes(bad)
                    with self.assertRaisesRegex(ValueError, "ledger WAL tail"):
                        receive(dest, 64 * CHUNK, candidate(src), "2026-01-02", "staging")
                self.assertEqual([p.name for p in dest.glob("*.tar")], [result["latest"]])

    def test_enrollment_evidence_can_exceed_one_mib_but_must_be_consistent(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("INSERT INTO progress VALUES('evidence_count', 16000)")
                db.execute("""CREATE TABLE IF NOT EXISTS evidence(
                    fingerprint BLOB PRIMARY KEY, hour INTEGER NOT NULL, owner BLOB) WITHOUT ROWID""")
                db.executemany("INSERT INTO evidence VALUES(?, 0, ?)",
                               ((i.to_bytes(32, "big"), bytes(32)) for i in range(16000)))
            size = (src / "rollups/lighthouse-staging.sqlite").stat().st_size
            self.assertGreater(size, CHUNK)
            archive = candidate(src)
            with self.assertRaisesRegex(ValueError, "insufficient verification space"):
                receive(dest, len(archive.getvalue()) + size - 1, archive, "2026-01-01", "staging")
            receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("UPDATE evidence SET hour=1 WHERE fingerprint=?", (bytes(32),))
            with self.assertRaisesRegex(ValueError, "invalid cursor evidence"):
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("DELETE FROM evidence")
            with self.assertRaisesRegex(ValueError, "evidence count"):
                receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")

    def test_rotation_requires_intact_trace_associations_hourly_heads_and_late_ids(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            cursor = src / "rollups/lighthouse-staging.sqlite"
            store = MemoryStore()
            now = CORRECTION + 2 * HOUR
            store.events = [event("meeting", "capture.started", 1, traffic="synthetic", environment="staging"),
                            event("late", "capture.started", 2, arrived=now, traffic="synthetic", environment="staging")]
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("DELETE FROM progress")
                info = Worker(store, db, "staging", "synthetic").tick(now, 0)
                self.assertEqual(info["late_count"], 1)
            valid = cursor.read_bytes()
            receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "staging")
            for mutation in (
                    "DELETE FROM progress WHERE key='trace_count'",
                    "DELETE FROM progress WHERE key IN ('trace_count','head_count')",
                    "DELETE FROM progress WHERE key='evidence_count'",
                    "DELETE FROM progress WHERE key='late_count'",
                    "DELETE FROM late_ids", "DROP TABLE late_ids",
                    "UPDATE late_ids SET event=zeroblob(31)",
                    "UPDATE late_ids SET event=printf('%032d', 0)",
                    "UPDATE late_ids SET hour=1", f"UPDATE late_ids SET hour={-HOUR}",
                    "DELETE FROM trace_refs", "DROP TABLE hourly_heads",
                    "UPDATE trace_refs SET trace=zeroblob(31)",
                    "UPDATE trace_refs SET ref=zeroblob(31)",
                    "UPDATE trace_refs SET accepted_ns=-1",
                    "UPDATE trace_refs SET hour=1",
                    "UPDATE hourly_heads SET digest=zeroblob(31)",
                    "UPDATE hourly_heads SET revision=0",
                    "UPDATE hourly_heads SET hour=1 WHERE hour=0"):
                cursor.write_bytes(valid)
                with state_db(src / "rollups", "lighthouse-staging") as db:
                    db.execute(mutation)
                with self.subTest(mutation=mutation), self.assertRaisesRegex(ValueError, "cursor"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            self.assertEqual([p.name for p in dest.glob("*.tar")], ["lighthouse-2026-01-01.tar"])
            # A cursor from before late-ID tracking still has the older history.
            cursor.write_bytes(valid)
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("DELETE FROM progress WHERE key='late_count'")
                db.execute("DROP TABLE late_ids")
            receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "staging")
            # An interrupted first scan can create empty tables before the
            # transactional cursor checkpoint. A previous cursor remains valid.
            cursor.write_bytes(valid)
            with state_db(src / "rollups", "lighthouse-staging") as db:
                db.execute("DELETE FROM progress WHERE key IN ('trace_count','head_count','late_count')")
                db.execute("DELETE FROM late_ids")
                db.execute("DELETE FROM trace_refs")
                db.execute("DELETE FROM hourly_heads")
            receive(dest, 8 * CHUNK, candidate(src), "2026-01-03", "staging")

    def test_rotation_rejects_skipped_or_misaligned_archive_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            (src / "rollups/lighthouse-staging.sqlite").rename(src / "rollups/lighthouse-production.sqlite")
            month = 31 * 24 * HOUR  # First day of February 1970.
            with state_db(src / "rollups", "lighthouse-production") as db:
                db.execute("UPDATE progress SET ns=? WHERE key IN ('next_day','next_hour')", (month,))
                db.execute("INSERT INTO progress VALUES('next_archive',?)", (month,))
            receive(dest, 8 * CHUNK, candidate(src), "2026-01-01", "production")
            for position in (0, month - HOUR, month + 28 * 24 * HOUR):
                with state_db(src / "rollups", "lighthouse-production") as db:
                    db.execute("UPDATE progress SET ns=? WHERE key='next_archive'", (position,))
                with self.subTest(position=position), self.assertRaisesRegex(ValueError, "archive cursor"):
                    receive(dest, 8 * CHUNK, candidate(src), "2026-01-02", "production")
            self.assertEqual([p.name for p in dest.glob("*.tar")], ["lighthouse-2026-01-01.tar"])

    def test_rotates_only_after_verified_candidate(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = source(tmp)
            dest = Path(tmp) / "backup"
            data = candidate(src).getvalue()
            for day in ("2026-01-01", "2026-01-02"):
                receive(dest, 4 * len(data), io.BytesIO(data), day, "staging")
            for invalid, limit in ((data.replace(b"test checkpoint", b"lost checkpoint"), 4 * len(data)),
                                     (data, 2 * len(data)), (data[:1024], 4 * len(data))):
                with self.assertRaises(ValueError):
                    receive(dest, limit, io.BytesIO(invalid), "2026-01-03", "staging")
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
            self.assertEqual(result["progress"], dict(PROGRESS))
            self.assertEqual(sorted(p.name[-6:] for p in dest.glob("*.tar")), ["02.tar", "03.tar"])
            output = Path(tmp) / "recovered"
            restore(dest / "lighthouse-2026-01-03.tar", output)
            self.assertEqual((output / "core/lighthouse/state").read_bytes(), b"test checkpoint")
            self.assertEqual((output / LEDGER).read_bytes(), (src / LEDGER).read_bytes())
            self.assertEqual((output / DEFINITION).read_bytes(), (src / DEFINITION).read_bytes())
            cursor = output / "rollups/lighthouse-staging.sqlite"
            db = sqlite3.connect(cursor.as_uri() + "?mode=ro", uri=True)
            try:
                self.assertEqual(db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
                self.assertEqual(db.execute("SELECT key, ns FROM progress ORDER BY key").fetchall(), PROGRESS)
            finally:
                db.close()
            with self.assertRaises(ValueError):
                restore(dest / "lighthouse-2026-01-03.tar", output)
