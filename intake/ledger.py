"""Persist first arrival and a bounded, sanitized outbox in one transaction."""

import hashlib
import json
import sqlite3
import sys
import threading
import time

from events import BadInput, MAX_RECORDS, RAW_INTS, RAW_TEXT, RAW_WINDOW, TIMELINE_WINDOW, timeline_eligible

# Bound writes in each cleanup transaction. Keep enough headroom for the
# checkpoint and page moves even while admission is paused.
CLEAN_BATCH = 256
RECLAIM_PAGES = 256


class Ledger:
    def __init__(self, path, clock=time.time_ns):
        self.clock = clock
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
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
                raw TEXT, timeline TEXT, missed INTEGER NOT NULL DEFAULT 0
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
                wire = json.dumps([stamp, fields], sort_keys=True, separators=(",", ":"))
                digest = hashlib.sha256(wire.encode()).digest()
                identity = [fields[k] for k in ("producer", "environment", "event_id")]
                key = hashlib.sha256(json.dumps(identity).encode()).digest()
                prior = self.db.execute(
                    "SELECT digest FROM observations WHERE identity=?", (key,)).fetchone()
                if prior and prior[0] != digest:
                    raise BadInput("event_id conflicts with an earlier observation", 409)
                if not prior:
                    fields = {**fields, "accepted_ns": now}
                    raw = json.dumps(fields) if stamp > now - RAW_WINDOW else None
                    timeline = None
                    if timeline_eligible(fields):
                        timeline = json.dumps({k: v for k, v in fields.items() if k not in RAW_INTS | RAW_TEXT})
                    self.db.execute("INSERT INTO observations VALUES(?,?,?,?,?,?,0)",
                                    (key, digest, stamp, now, raw, timeline))
                keys.append(key)
        return keys

    def pending(self, tier, keys=None):
        assert tier in ("raw", "timeline")
        window = RAW_WINDOW if tier == "raw" else TIMELINE_WINDOW
        query = f"SELECT identity,source_ns,{tier} FROM observations WHERE {tier} IS NOT NULL AND source_ns>?"
        params = [self.clock() - window]
        if keys is not None:
            query += " AND identity IN (" + ",".join("?" for _ in keys) + ")"
            params.extend(keys)
        with self.lock:
            return self.db.execute(query + " ORDER BY accepted_ns LIMIT ?", [*params, MAX_RECORDS]).fetchall()

    def delivered(self, tier, keys):
        assert tier in ("raw", "timeline")
        with self.lock, self.db:
            window = RAW_WINDOW if tier == "raw" else TIMELINE_WINDOW
            cutoff = self.clock() - window
            # Keep expired in-flight timeline rows pending for clean() to mark missed.
            self.db.executemany(f"UPDATE observations SET {tier}=NULL WHERE identity=? AND source_ns>?",
                                ((k, cutoff) for k in keys))

    def confirm(self, keys, started):
        # A pending query excludes expired rows. No eligible rows by itself
        # cannot distinguish successful delivery from crossing a cutoff.
        # Cleanup can race with export. Conservatively refuse a request that
        # crossed the raw cutoff even when cleanup has already nulled its row.
        query = ("SELECT count(*) FROM observations WHERE missed=0 AND raw IS NULL AND timeline IS NULL "
                 "AND source_ns>? AND (source_ns<=? OR source_ns>?) "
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
                    raw = self.db.execute("""
                        UPDATE observations SET raw=NULL WHERE rowid IN (
                          SELECT rowid FROM observations INDEXED BY expiring_raw
                          WHERE source_ns<=? AND raw IS NOT NULL LIMIT ?)
                    """, (now - RAW_WINDOW, CLEAN_BATCH))
                    # Keep missed deliveries blocking finalization through the recovery margin.
                    timeline = self.db.execute("""
                        UPDATE observations SET timeline=NULL,missed=1 WHERE rowid IN (
                          SELECT rowid FROM observations WHERE source_ns<=? AND timeline IS NOT NULL LIMIT ?)
                    """, (now - TIMELINE_WINDOW, CLEAN_BATCH))
                    expired = self.db.execute("""
                        DELETE FROM observations WHERE rowid IN (
                          SELECT rowid FROM observations WHERE source_ns<=? AND raw IS NULL AND timeline IS NULL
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
                SELECT count(*),min(accepted_ns) FROM observations
                WHERE accepted_ns<=? AND (timeline IS NOT NULL OR missed=1)""", (through,)).fetchone()
        return {"pending": count, "oldest_pending_ns": oldest}

    def pressure(self, percent):
        with self.lock, self.db:
            was_paused = bool(self.db.execute("SELECT paused FROM pressure").fetchone()[0])
            paused = percent >= (70 if was_paused else 85)
            if paused != was_paused:
                self.db.execute("UPDATE pressure SET paused=?", (int(paused),))
        return "paused" if paused else ("warning" if percent >= 70 else "ok")
