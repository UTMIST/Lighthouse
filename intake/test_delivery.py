"""Faults on either private HTTP hop must leave durable evidence."""
from email.message import Message
import hashlib
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from delivery import MAX_ACK, check_collector, send
from events import BadInput, DAY, MAX_RECORDS
from ledger import Ledger, OutboxCorruption
from server import Intake, TIER_URLS


class Response(BytesIO):
    def __init__(self, data, status=200, content="application/json"):
        super().__init__(data)
        self.headers = Message()
        self.headers["Content-Type"] = content
        self.status = status
        self.length = len(data)


class Delivery(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "outbox"
        self.now = 100 * DAY
        self.app = Intake.__new__(Intake)
        self.app.export_lock = threading.Lock()
        self.reopen()
        self.rows = [(self.now, dict(producer="misty", environment="staging", event_id="one",
                                    event_name="capture.started", component="bot", operation="recording",
                                    traffic="synthetic"))]

    def reopen(self):
        self.app.ledger = Ledger(self.path, clock=lambda: self.now)
        self.addCleanup(self.app.ledger.db.close)

    def test_destination_assertion_can_never_change_the_token_identity(self):
        for producer, env in (("misty", "pilot"), ("misty", "staging"), ("misty", "production"),
                              ("misty", "local"), ("other", "staging")):
            identity = {"producer": producer, "environment": env}
            self.app.registry = {hashlib.sha256(b"test").hexdigest(): identity}
            for values in ([], ["pilot"], ["local"], ["staging"], ["production"], [env, env], [""]):
                headers = Message()
                headers["Authorization"] = "Bearer test"
                for value in values:
                    headers["X-Lighthouse-Environment"] = value
                if values == ([env] if producer == "misty" else []):
                    self.assertEqual(self.app.producer(headers), identity)
                else:
                    with self.assertRaises(BadInput) as result:
                        self.app.producer(headers)
                    self.assertEqual(result.exception.code, 403)
                headers["Authorization"] = "Bearer test"
                with self.assertRaises(BadInput) as result:
                    self.app.producer(headers)
                self.assertEqual(result.exception.code, 401)

    def test_invalid_collector_response_never_clears_either_tier(self):
        short = Response(b"{}")
        short.length = 10
        for reply in [Response(b"{}", 202), Response(b"{}", content="text/plain"), short,
                      Response(b"{}" + b" " * MAX_ACK), Response(b'{"error":"unavailable"}'),
                      Response(b'{"partialSuccess":{},"partialSuccess":{}}'),
                      Response(b'{"partialSuccess":{"rejectedLogRecords":5,"rejectedLogRecords":0}}'),
                      Response(b'{"partialSuccess":{"errorMessage":null}}'),
                      Response(b'{"partialSuccess":null}'), Response(b"[]"), Response(b""),
                      *[Response(b'{"partialSuccess":{"rejectedLogRecords":' + count + b'}}')
                        for count in (b'""', b'"1"', b'1', b'null', b'false', b'0.5', b'0.0', b'-1')]]:
            with self.subTest(body=reply.getvalue()[:80]), patch("delivery.HTTPConnection") as client:
                # Use a separate reply object for each tier.
                client.return_value.getresponse.side_effect = [reply, Response(b"invalid")]
                with self.assertRaises(OSError):
                    self.app.deliver(self.rows)
                for tier in TIER_URLS:
                    self.assertEqual(len(self.app.ledger.pending(tier)), 1)

    def test_allowed_acknowledgements_and_exact_core_status(self):
        for data in (b"{}", b'{"partialSuccess":{}}', b'{"partialSuccess":{"rejectedLogRecords":0}}',
                     b'{"partialSuccess":{"rejectedLogRecords":"0","errorMessage":"warning"}}'):
            check_collector(Response(data))
        with patch("delivery.HTTPConnection") as client:
            for status in (200, 202, 302, 429, 503):
                client.return_value.getresponse.return_value = Response(b"{}", status)
                with self.assertRaises(OSError):
                    send("http://influxdb:8181/path", b"point", core_token="test")
            client.return_value.getresponse.return_value = Response(b"", 204)
            send("http://influxdb:8181/path", b"point", core_token="test")

    def test_conflicting_or_nonempty_acknowledgements_are_not_confirmations(self):
        for headers in [[("Content-Length", "2"), ("Content-Length", "2")],
                        [("Content-Encoding", "gzip")],
                        [("Content-Encoding", "identity"), ("Content-Encoding", "identity")],
                        [("Content-Length", "2"), ("Transfer-Encoding", "chunked")],
                        [("Content-Length", "-1")], [("Transfer-Encoding", "unknown")],
                        [("Content-Type", "application/json")]]:
            reply = Response(b"{}")
            for name, value in headers:
                reply.headers[name] = value
            with self.assertRaises(OSError):
                check_collector(reply)
        with patch("delivery.HTTPConnection") as client:
            for body, header in [(b"error", None), (b"", ("Content-Length", "42")),
                                 (b"", ("Transfer-Encoding", "chunked"))]:
                reply = Response(body, 204)
                if header:
                    reply.headers[header[0]] = header[1]
                client.return_value.getresponse.return_value = reply
                with self.assertRaises(OSError):
                    send("http://influxdb:8181/path", b"point", core_token="test")

    def test_tiers_recover_independently_across_restart_and_duplicate_replay(self):
        def fail_timeline(url, data):
            if url == TIER_URLS["timeline"]:
                raise OSError("offline")

        with patch("server.send", side_effect=fail_timeline), self.assertRaises(OSError):
            self.app.deliver(self.rows)
        self.assertEqual(self.app.ledger.pending("raw"), [])
        self.app.ledger.db.close()
        self.now += 100
        self.reopen()
        self.assertEqual(self.app.ledger.drain(self.now), {"pending": 1, "oldest_pending_ns": self.now - 100})
        with patch("server.send") as export:
            self.app.deliver()
            self.app.deliver(self.rows * 2)
            export.assert_called_once()
            self.assertEqual(export.call_args.args[0], TIER_URLS["timeline"])
        self.assertEqual(self.app.ledger.drain(self.now)["pending"], 0)

    def test_damaged_raw_retry_never_exports_or_clears_the_outbox(self):
        keys = self.app.ledger.reserve(self.rows)
        self.app.ledger.delivered("timeline", keys)
        self.app.ledger.db.close()
        self.reopen()
        db = self.app.ledger.db
        raw, = db.execute("SELECT raw FROM observations").fetchone()
        fields = json.loads(raw)
        # An identical retry must never endorse altered outbox bytes. The
        # original digest excludes accepted_ns, so check it separately.
        for bad in ("{", "[]", "{}", json.dumps(dict(fields, event_name="capture.drained")),
                    json.dumps(dict(fields, accepted_ns=self.now + 1)),
                    json.dumps(dict(fields, accepted_ns=float(self.now)))):
            with db:
                db.execute("UPDATE observations SET raw=?", (bad,))
            with self.subTest(payload=bad), patch("server.send") as export:
                with self.assertRaises(sqlite3.DatabaseError):
                    self.app.deliver(self.rows)
                export.assert_not_called()
                self.assertEqual(db.execute("SELECT raw FROM observations").fetchone(), (bad,))
        # The background retry has no supplied keys to validate the row against.
        with db:
            db.execute("UPDATE observations SET raw=?,identity=zeroblob(32)", (raw,))
        with patch("server.send") as export, self.assertRaises(sqlite3.DatabaseError):
            self.app.deliver()
        export.assert_not_called()
        with db:
            db.execute("UPDATE observations SET identity=?,raw=?", (keys[0], json.dumps(fields, sort_keys=True)))
        with patch("server.send") as export:
            self.app.deliver(self.rows)
            export.assert_called_once()
            self.assertEqual(export.call_args.args[0], TIER_URLS["raw"])

    def test_missing_timeline_with_outstanding_checksum_cannot_confirm_or_drain(self):
        ledger = self.app.ledger
        keys = ledger.reserve(self.rows)
        ledger.delivered("raw", keys)
        with ledger.db as db:
            db.execute("UPDATE observations SET timeline=NULL")
        db.close()
        self.reopen()
        ledger = self.app.ledger
        expected = {"pending": 1, "oldest_pending_ns": self.now}
        self.assertEqual(ledger.drain(self.now - 1)["pending"], 0)
        self.assertEqual(ledger.drain(self.now), expected)
        with patch("server.send") as export, self.assertRaises(OutboxCorruption):
            self.app.deliver(self.rows)
        export.assert_not_called()
        self.now += 7 * DAY
        ledger.clean()
        self.assertEqual(ledger.drain(self.now), expected)
        self.now += 7 * DAY
        ledger.clean()
        self.assertEqual(ledger.drain(self.now)["pending"], 0)

    def test_background_retry_passes_corruption_without_confirming_it(self):
        ledger = self.app.ledger
        for size in (1, MAX_RECORDS):
            with self.subTest(damaged=size):
                rows = [(self.now, dict(self.rows[0][1], event_id=f"row-{size}-{i}"))
                        for i in range(MAX_RECORDS + 2)]
                keys = ledger.reserve(rows[:MAX_RECORDS]) + ledger.reserve(rows[MAX_RECORDS:])
                ledger.delivered("raw", keys)
                with ledger.db as db:
                    originals = db.execute("SELECT timeline,identity FROM observations ORDER BY rowid DESC LIMIT ?",
                                           (len(keys),)).fetchall()
                    db.executemany("UPDATE observations SET timeline='{}' WHERE identity=?",
                                   [(key,) for key in keys[:size]])
                with patch("server.send") as export:
                    with self.assertRaises(OutboxCorruption):
                        self.app.deliver([rows[0], rows[-1]])
                    export.assert_not_called()
                    with self.assertRaises(OutboxCorruption):
                        self.app.deliver()
                    self.app.deliver()
                    sent = [json.loads(call.args[1])["resourceLogs"][0]["scopeLogs"][0]["logRecords"]
                            for call in export.call_args_list]
                    self.assertEqual(sum(map(len, sent)), len(keys) - size)
                    self.assertEqual(ledger.drain(self.now)["pending"], size)
                    self.assertEqual(db.execute("SELECT count(*) FROM observations WHERE timeline='{}'").fetchone(),
                                     (size,))
                    # Repair must be retried even after a whole faulty page.
                    with db:
                        db.executemany("UPDATE observations SET timeline=? WHERE identity=?", originals[-size:])
                    self.app.deliver()
                    self.assertEqual(ledger.drain(self.now)["pending"], 0)

    def test_retry_scan_continues_through_healthy_pages_before_rechecking_damage(self):
        ledger = self.app.ledger
        for page in range(3):
            ledger.reserve([(self.now, dict(self.rows[0][1], event_id=f"batch-{page}-{i}"))
                            for i in range(MAX_RECORDS)])
        with ledger.db as db:
            db.execute("UPDATE observations SET timeline='{}' WHERE rowid=1")
        with patch("server.send"):
            with self.assertRaises(OutboxCorruption):
                self.app.deliver()
            self.assertTrue(self.app.deliver())
            self.assertTrue(self.app.deliver())
            self.assertEqual(ledger.drain(self.now)["pending"], 1)
            self.assertFalse(self.app.deliver())  # end of the scan
            with self.assertRaises(OutboxCorruption):
                self.app.deliver()

    def test_corruption_isolated_to_the_damaged_tier_only(self):
        for damaged, healthy in (("raw", "timeline"), ("timeline", "raw")):
            rows = [(self.now, dict(self.rows[0][1], event_id=damaged))]
            key, = self.app.ledger.reserve(rows)
            with self.app.ledger.db as db:
                db.execute(f"UPDATE observations SET {damaged}='{{}}' WHERE identity=?", (key,))
            with self.subTest(tier=damaged), patch("server.send") as export:
                with self.assertRaises(sqlite3.DatabaseError):
                    self.app.deliver(rows)
                export.assert_called_once()
                self.assertEqual(export.call_args.args[0], TIER_URLS[healthy])
                self.assertEqual(db.execute(f"SELECT {damaged},{healthy} FROM observations WHERE identity=?",
                                            (key,)).fetchone(), ("{}", None))
        with patch.object(self.app.ledger, "pending", side_effect=sqlite3.OperationalError) as pending, \
                self.assertRaises(sqlite3.OperationalError):
            self.app.deliver()
        pending.assert_called_once()

    def test_legacy_conflict_stays_blocked_after_raw_ack_or_expiry_and_restart(self):
        # Both are old reservations with a valid raw proof but a damaged
        # compact outcome. Only the first raw payload gets acknowledged.
        ledger = self.app.ledger
        _, fields = self.rows[0]
        keys = ledger.reserve([(self.now, dict(fields, event_id=key, elapsed_ms=5))
                               for key in ("acked", "expired")])
        with ledger.db as db:
            db.execute("DROP INDEX orphan_timeline")
            db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
            db.execute("ALTER TABLE observations DROP COLUMN timeline_required")
            db.execute("UPDATE observations SET timeline=replace(timeline,'capture.started','capture.drained')")
        db.close()
        self.reopen()
        with self.assertRaises(sqlite3.DatabaseError):
            self.app.ledger.pending("timeline")
        self.app.ledger.delivered("raw", keys[:1])
        self.now += 2 * DAY
        self.app.ledger.clean()
        self.app.ledger.db.close()
        self.reopen()
        for key in keys:
            with self.assertRaises(sqlite3.DatabaseError):
                self.app.ledger.pending("timeline", [key])
        with patch("server.send") as export, self.assertRaises(sqlite3.DatabaseError):
            self.app.deliver()
        export.assert_not_called()
        self.assertFalse(self.app.ledger.pending("raw"))
        self.assertEqual(self.app.ledger.drain(self.now)["pending"], 2)

    def test_verified_legacy_compact_survives_raw_damage_and_retains_its_proof(self):
        ledger = self.app.ledger
        _, fields = self.rows[0]
        keys = ledger.reserve([(self.now, dict(fields, event_id=key, elapsed_ms=42))
                               for key in ("good", "changed", "unproven")])
        with ledger.db as db:
            db.execute("DROP INDEX orphan_timeline")
            db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
            # For changed, the raw copy of a shared field is damaged.
            # For unproven, the original digest cannot verify either copy.
            db.execute("UPDATE observations SET raw=replace(raw,'capture.started','!') "
                       "WHERE identity=?", (keys[1],))
            db.execute("UPDATE observations SET source_ns=source_ns+1 WHERE identity=?", (keys[2],))
        db.close()
        self.reopen()
        self.assertEqual(len(self.app.ledger.pending("timeline", keys[:2])), 2)
        with self.assertRaises(sqlite3.DatabaseError):
            self.app.ledger.pending("timeline", keys[2:])
        self.now += 2 * DAY
        self.app.ledger.clean()
        self.app.ledger.db.close()
        self.reopen()
        self.assertEqual(len(self.app.ledger.pending("timeline", keys[:2])), 2)
        with self.assertRaises(sqlite3.DatabaseError):
            self.app.ledger.pending("timeline", keys[2:])
        with self.app.ledger.db as db:
            db.execute("UPDATE observations SET timeline=replace(timeline,'capture.started','capture.drained')")
        with self.assertRaises(sqlite3.DatabaseError):
            self.app.ledger.pending("timeline", keys[:1])

    def test_legacy_compact_can_match_original_without_parsing_corrupt_raw(self):
        ledger = self.app.ledger
        ledger.reserve(self.rows)
        with ledger.db as db:
            db.execute("DROP INDEX orphan_timeline")
            db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
            db.execute("UPDATE observations SET raw='{'")
        db.close()
        self.reopen()
        with patch("server.send") as send, self.assertRaises(sqlite3.DatabaseError):
            self.app.deliver()
        send.assert_called_once()
        self.assertEqual(send.call_args.args[0], TIER_URLS["timeline"])
        self.assertFalse(self.app.ledger.pending("timeline"))

    def test_legacy_compact_only_cannot_bypass_original_clock_checks(self):
        ledger = self.app.ledger
        keys = ledger.reserve(self.rows)
        ledger.delivered("raw", keys)
        with ledger.db as db:
            db.execute("DROP INDEX orphan_timeline")
            db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
        db.close()
        self.reopen()
        db = self.app.ledger.db
        for stamp in (self.now + 61 * 10**9, self.now + DAY, self.now + 7 * DAY):
            with db:
                db.execute("UPDATE observations SET source_ns=?", (stamp,))
            with self.subTest(stamp=stamp), patch("server.send") as send:
                with self.assertRaises(sqlite3.DatabaseError):
                    self.app.deliver()
                send.assert_not_called()
                self.assertEqual(self.app.ledger.drain(self.now)["pending"], 1)

    def test_legacy_pending_rows_respect_current_scope_and_compact_policy(self):
        ledger = self.app.ledger
        _, fields = self.rows[0]
        keys = ledger.reserve([(self.now, dict(fields, event_id=env, environment=env, traffic=label))
                               for env, label in (("pilot", "live"), ("staging", "live"),
                                                  ("production", "synthetic"), ("other", "live"))])
        ledger.delivered("raw", keys[3:])
        with ledger.db as db:
            db.execute("DROP INDEX orphan_timeline")
            db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
            db.execute("UPDATE observations SET timeline=replace(timeline,'capture.started','admitted') "
                       "WHERE identity=?", (keys[3],))
        db.close()
        self.reopen()
        for tier in ("raw", "timeline"):
            self.assertEqual(len(self.app.ledger.pending(tier, keys[:1])), 1)
            for key in keys[1:3]:
                with self.assertRaises(sqlite3.DatabaseError):
                    self.app.ledger.pending(tier, [key])
        with self.assertRaises(sqlite3.DatabaseError):
            self.app.ledger.pending("timeline", keys[3:])

    def test_cutoff_between_reservation_and_write_is_not_a_success(self):
        original = self.app.ledger.reserve

        def reserve(rows):
            keys = original(rows)
            self.now += 7 * DAY
            return keys

        with patch.object(self.app.ledger, "reserve", reserve), patch("server.send") as export:
            with self.assertRaises(BadInput) as result:
                self.app.deliver(self.rows)
            self.assertEqual(result.exception.code, 422)
            export.assert_not_called()
        self.app.ledger.clean()
        self.assertEqual(self.app.ledger.drain(self.now)["pending"], 1)

    def test_expired_raw_only_replay_cannot_inherit_new_timeline_eligibility(self):
        stamp, fields = self.rows[0]
        for flag in (None, 0):
            old = [(stamp, dict(fields, event_name="link.failed", event_id=f"old-{flag}"))]
            with patch("ledger.timeline_eligible", return_value=False), \
                    patch("server.send", side_effect=OSError), self.assertRaises(OSError):
                self.app.deliver(old)
            if flag is None:
                with self.app.ledger.db as db:
                    db.execute("UPDATE observations SET timeline_required=NULL")
        self.now += 2 * DAY
        self.app.ledger.clean()
        self.app.ledger.db.close()
        self.reopen()
        for flag in (None, 0):
            old = (stamp, dict(fields, event_name="link.failed", event_id=f"old-{flag}"))
            with patch("server.send") as export, self.assertRaises(BadInput) as rejected:
                self.app.deliver([(self.now, fields), old])
            self.assertEqual(rejected.exception.code, 422)
            self.assertFalse(self.app.ledger.pending("timeline"))
            export.assert_not_called()

    def test_raw_expiry_accepts_only_established_timeline_replays(self):
        stamp, fields = self.rows[0]
        later = dict(fields, event_name="link.failed")
        pending = (stamp, dict(later, event_id="pending"))
        late = (stamp - 2 * DAY, dict(later, event_id="late"))
        new = (stamp, dict(later, event_id="new"))
        with patch("server.send"):
            self.app.deliver([*self.rows, late])
            self.app.ledger.reserve([pending])
            with self.app.ledger.db as db:
                db.execute("UPDATE observations SET timeline_required=NULL")
            self.app.deliver()  # A legacy pending timeline is evidence after its acknowledgement.
            self.app.deliver([new])
        self.now += 2 * DAY
        self.app.ledger.clean()
        self.app.ledger.db.close()
        self.reopen()
        with patch("server.send") as export:
            self.app.deliver([*self.rows, pending, late, new])
            export.assert_not_called()

    def test_cutoff_during_ack_or_concurrent_cleanup_leaves_missed_timeline(self):
        def expire(url, data):
            self.now += 7 * DAY
            self.app.ledger.clean()

        with patch("server.send", side_effect=expire), self.assertRaises(BadInput):
            self.app.deliver(self.rows)
        self.assertEqual(self.app.ledger.drain(self.now)["pending"], 1)

    def test_raw_expiry_cannot_be_mistaken_for_confirmation_after_cleanup(self):
        def expire(url, data):
            self.now += 2 * DAY
            self.app.ledger.clean()

        with patch("server.send", side_effect=expire), self.assertRaises(BadInput):
            self.app.deliver(self.rows)
        with patch("server.send") as send_again:
            self.app.deliver(self.rows)
            send_again.assert_not_called()
