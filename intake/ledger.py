"""Persist first arrival and a bounded, sanitized outbox in one transaction."""

import json
import sqlite3
import sys
import threading
import time

from events import (BadInput, MAX_RECORDS, RAW_INTS, RAW_TEXT, RAW_WINDOW, TIMELINE_NAMES,
                    TIMELINE_WINDOW, observation_digest, observation_identity, pending_fields, pending_object,
                    timeline_digest, timeline_eligible)

# Bound writes in each cleanup transaction. Keep enough headroom for the
# checkpoint and page moves even while admission is paused.
CLEAN_BATCH = 256
RECLAIM_PAGES = 256


class OutboxCorruption(sqlite3.DatabaseError):
    """One tier's queued payload no longer matches its reservation."""


def verify_pending(tier, key, stamp, payload, accepted, digest):
    try:
        fields = pending_fields(payload, stamp, accepted, key, compact=tier == "timeline")
        if tier == "raw":
            if observation_digest(stamp, fields) != digest:
                raise ValueError
        elif digest != b"" and digest != timeline_digest(stamp, payload):
            raise ValueError
    except ValueError:
        raise OutboxCorruption(f"{tier} outbox record or digest mismatch") from None


def legacy_checksum(raw, timeline, key, stamp, accepted, digest):
    # Some original observations contained only timeline fields. Otherwise
    # use raw just for the fields omitted by the compact projection.
    try:
        compact = pending_fields(timeline, stamp, accepted, key, compact=True)
        if observation_digest(stamp, compact) != digest:
            details = pending_object(raw)
            original = {k: v for k, v in details.items() if k in RAW_INTS | RAW_TEXT}
            original.update(compact)
            if observation_digest(stamp, original) != digest:
                return None
    except ValueError:
        return None
    return timeline_digest(stamp, timeline)


# Check a legacy pair on read and retain the result atomically when the
# corroborating raw payload is cleared. NULL with a pending timeline fails
# closed, even on a later retry after raw expiry. No ledger scan at startup.
TIMELINE_CHECKSUM = """CASE WHEN timeline_digest=X'' AND raw IS NOT NULL AND timeline IS NOT NULL
    THEN legacy_checksum(raw,timeline,identity,source_ns,accepted_ns,digest) ELSE timeline_digest END"""
CLEAR_RAW = "raw=NULL,timeline_digest=" + TIMELINE_CHECKSUM


class Ledger:
    def __init__(self, path, clock=time.time_ns):
        self.clock = clock
        self.lock = threading.Lock()
        self.retry_after = {}
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.create_function("legacy_checksum", 6, legacy_checksum)
        self.db.executescript("""
            PRAGMA auto_vacuum=INCREMENTAL;
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            PRAGMA secure_delete=ON;
            PRAGMA wal_autocheckpoint=256;
            PRAGMA journal_size_limit=1048576;
            CREATE TABLE IF NOT EXISTS observations (
                identity BLOB PRIMARY KEY, digest BLOB NOT NULL,
                source_ns INTEGER NOT NULL, accepted_ns INTEGER NOT NULL,
                raw TEXT, timeline TEXT, missed INTEGER NOT NULL DEFAULT 0,
                timeline_required INTEGER, timeline_digest BLOB
            );
            CREATE INDEX IF NOT EXISTS source_age ON observations(source_ns);
            CREATE INDEX IF NOT EXISTS pending_raw ON observations(accepted_ns) WHERE raw IS NOT NULL;
            CREATE INDEX IF NOT EXISTS pending_timeline ON observations(accepted_ns) WHERE timeline IS NOT NULL;
            CREATE INDEX IF NOT EXISTS expiring_raw ON observations(source_ns) WHERE raw IS NOT NULL;
            CREATE INDEX IF NOT EXISTS drain_timeline ON observations(accepted_ns)
                WHERE timeline IS NOT NULL OR missed=1;
            CREATE TABLE IF NOT EXISTS pressure (paused INTEGER NOT NULL);
            INSERT INTO pressure SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM pressure);
        """)
        columns = {row[1] for row in self.db.execute("PRAGMA table_info(observations)")}
        if "timeline_required" not in columns:
            self.db.execute("ALTER TABLE observations ADD COLUMN timeline_required INTEGER")
        if "timeline_digest" not in columns:
            # Empty bytes mark pre-upgrade records. Validate legacy pairs
            # lazily against the original digest to avoid a boot-time rewrite.
            self.db.execute("ALTER TABLE observations ADD COLUMN timeline_digest BLOB DEFAULT X''")
        # Delivery clears payload and checksum together. A surviving checksum
        # is evidence of loss, even when the payload can no longer be sent.
        self.db.execute("""CREATE INDEX IF NOT EXISTS orphan_timeline ON observations(accepted_ns)
                           WHERE timeline IS NULL AND timeline_digest!=X''""")
        self.incremental = self.db.execute("PRAGMA auto_vacuum").fetchone()[0] == 2
        if not self.incremental:
            print("Legacy intake ledger cannot reclaim free pages. Schedule the offline ledger upgrade.",
                  file=sys.stderr, flush=True)

    def reserve(self, rows):
        keys = []
        with self.lock, self.db:
            now = self.clock()
            for stamp, fields in rows:
                if stamp <= now - TIMELINE_WINDOW or (stamp <= now - RAW_WINDOW and not timeline_eligible(fields)):
                    raise BadInput("source timestamp outside eligible tier", 422)
                digest = observation_digest(stamp, fields)
                key = observation_identity(fields)
                prior = self.db.execute("""
                    SELECT digest,timeline_required,timeline IS NOT NULL,accepted_ns,timeline_digest
                    FROM observations WHERE identity=?
                """, (key,)).fetchone()
                if prior and prior[0] != digest:
                    raise BadInput("event_id conflicts with an earlier observation", 409)
                if prior:
                    # Pre-upgrade rows lack a tier bit. A surviving outbox, an
                    # original timeline name or acceptance after raw expiry is
                    # evidence. The expanded Misty allowlist alone is not.
                    _, required, pending, accepted, checksum = prior
                    if not pending and checksum not in (None, b""):
                        raise OutboxCorruption("missing timeline payload")
                    if required is None and (pending or fields["event_name"] in TIMELINE_NAMES or
                                             stamp <= accepted - RAW_WINDOW):
                        required = 1
                        self.db.execute("UPDATE observations SET timeline_required=1 WHERE identity=?", (key,))
                    if stamp <= now - RAW_WINDOW and required != 1:
                        raise BadInput("original timeline delivery cannot be confirmed", 422)
                else:
                    fields = {**fields, "accepted_ns": now}
                    raw = json.dumps(fields) if stamp > now - RAW_WINDOW else None
                    timeline = None
                    if timeline_eligible(fields):
                        timeline = json.dumps({k: v for k, v in fields.items() if k not in RAW_INTS | RAW_TEXT})
                    self.db.execute("""
                        INSERT INTO observations(identity,digest,source_ns,accepted_ns,raw,timeline,
                                                 timeline_required,timeline_digest)
                        VALUES(?,?,?,?,?,?,?,?)
                    """, (key, digest, stamp, now, raw, timeline, int(timeline is not None),
                          timeline_digest(stamp, timeline) if timeline is not None else None))
                keys.append(key)
        return keys

    def pending(self, tier, keys=None, *, retry_errors=None):
        assert tier in ("raw", "timeline")
        window = RAW_WINDOW if tier == "raw" else TIMELINE_WINDOW
        checksum = "digest" if tier == "raw" else TIMELINE_CHECKSUM
        query = (f"SELECT identity,source_ns,{tier},accepted_ns,{checksum},rowid FROM observations "
                 f"WHERE {tier} IS NOT NULL AND source_ns>?")
        params = [self.clock() - window]
        if keys is not None:
            query += " AND identity IN (" + ",".join("?" for _ in keys) + ")"
            params.extend(keys)
        # Only the serialized background exporter can skip damaged rows.
        # The cursor is a scan hint, never evidence of delivery.
        retry = keys is None and retry_errors is not None
        if retry and tier in self.retry_after:
            query += " AND (accepted_ns,rowid)>(?,?)"
            params.extend(self.retry_after[tier])
        with self.lock:
            rows = self.db.execute(query + " ORDER BY accepted_ns,rowid LIMIT ?", [*params, MAX_RECORDS]).fetchall()
        batch = []
        for row in rows:
            try:
                verify_pending(tier, *row[:-1])
            except OutboxCorruption as exc:
                if not retry:
                    raise
                if not retry_errors:
                    retry_errors.append(exc)
            else:
                batch.append(row[:3])
        if retry:
            # Acknowledged rows leave the queue. Keep the last damaged page
            # behind us until we exhaust the backlog, even across clean pages.
            if len(rows) < MAX_RECORDS:
                self.retry_after.pop(tier, None)
            elif len(batch) < len(rows):
                self.retry_after[tier] = (rows[-1][3], rows[-1][-1])
        return batch

    def delivered(self, tier, keys):
        assert tier in ("raw", "timeline")
        with self.lock, self.db:
            window = RAW_WINDOW if tier == "raw" else TIMELINE_WINDOW
            cutoff = self.clock() - window
            # Keep expired in-flight timeline rows pending for clean() to mark missed.
            assignment = "timeline=NULL,timeline_digest=NULL,timeline_required=1" if tier == "timeline" else CLEAR_RAW
            self.db.executemany(f"UPDATE observations SET {assignment} "
                                f"WHERE identity=? AND {tier} IS NOT NULL AND source_ns>?", ((k, cutoff) for k in keys))

    def confirm(self, keys, started):
        # A pending query excludes expired rows. No eligible rows by itself
        # cannot distinguish successful delivery from crossing a cutoff.
        # Cleanup can race with export. Conservatively refuse a request that
        # crossed the raw cutoff even when cleanup has already nulled its row.
        query = ("SELECT count(*) FROM observations WHERE missed=0 AND timeline IS NULL "
                 "AND (timeline_digest IS NULL OR timeline_digest=X'') "
                 "AND source_ns>? AND ((source_ns<=? AND timeline_required=1) OR (source_ns>? AND raw IS NULL)) "
                 "AND identity IN (" + ",".join("?" for _ in keys) + ")")
        with self.lock:
            now = self.clock()
            params = [now - TIMELINE_WINDOW, started - RAW_WINDOW, now - RAW_WINDOW, *keys]
            if self.db.execute(query, params).fetchone()[0] != len(set(keys)):
                raise BadInput("delivery crossed a retention boundary", 422)

    def clean(self):
        with self.lock:
            now = self.clock()
            # Limit work per retry tick after outages. Apply the raw and timeline
            # cutoffs in pending() regardless of the physical cleanup backlog.
            for _ in range(4):
                with self.db:
                    raw = self.db.execute(f"""
                        UPDATE observations SET {CLEAR_RAW} WHERE rowid IN (
                          SELECT rowid FROM observations INDEXED BY expiring_raw
                          WHERE source_ns<=? AND raw IS NOT NULL LIMIT ?)
                    """, (now - RAW_WINDOW, CLEAN_BATCH))
                    # Keep missed deliveries blocking finalization through the recovery margin.
                    timeline = self.db.execute("""
                        UPDATE observations SET timeline=NULL,timeline_digest=NULL,missed=1 WHERE rowid IN (
                          SELECT rowid FROM observations WHERE source_ns<=?
                          AND (timeline IS NOT NULL OR timeline_digest!=X'') LIMIT ?)
                    """, (now - TIMELINE_WINDOW, CLEAN_BATCH))
                    expired = self.db.execute("""
                        DELETE FROM observations WHERE rowid IN (
                          SELECT rowid FROM observations WHERE source_ns<=? AND raw IS NULL AND timeline IS NULL
                          AND (timeline_digest IS NULL OR timeline_digest=X'')
                          AND (missed=0 OR accepted_ns<=?) LIMIT ?)
                    """, (now - TIMELINE_WINDOW, now - 2 * TIMELINE_WINDOW, CLEAN_BATCH))
                if max(raw.rowcount, timeline.rowcount, expired.rowcount) < CLEAN_BATCH:
                    break
            if self.incremental and self.db.execute("PRAGMA freelist_count").fetchone()[0]:
                # Step the pragma to completion. A single execute() releases only
                # one page. Checkpoint so statvfs sees the reclaimed file blocks.
                self.db.execute(f"PRAGMA incremental_vacuum({RECLAIM_PAGES})").fetchall()
                self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()

    def drain(self, through):
        with self.lock:
            count, oldest = self.db.execute("""
                SELECT count(*),min(accepted_ns) FROM (
                    SELECT accepted_ns FROM observations
                    WHERE accepted_ns<=? AND (timeline IS NOT NULL OR missed=1)
                    UNION ALL
                    SELECT accepted_ns FROM observations
                    WHERE accepted_ns<=? AND timeline IS NULL AND timeline_digest!=X'' AND missed=0
                )""", (through, through)).fetchone()
        return {"pending": count, "oldest_pending_ns": oldest}

    def pressure(self, percent):
        with self.lock, self.db:
            was_paused = bool(self.db.execute("SELECT paused FROM pressure").fetchone()[0])
            paused = percent >= (70 if was_paused else 85)
            if paused != was_paused:
                self.db.execute("UPDATE pressure SET paused=?", (int(paused),))
        return "paused" if paused else ("warning" if percent >= 70 else "ok")
