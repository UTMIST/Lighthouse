"""Persist first arrival and a bounded, sanitized outbox in one transaction."""

import hashlib
import json
import sqlite3
import threading
import time

from events import BadInput, RAW_INTS, RAW_TEXT, RAW_WINDOW, TIMELINE_NAMES, TIMELINE_WINDOW


class Ledger:
    def __init__(self, path, clock=time.time_ns):
        self.clock = clock
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            PRAGMA secure_delete=ON;
            PRAGMA journal_size_limit=4194304;
            CREATE TABLE IF NOT EXISTS observations (
                identity BLOB PRIMARY KEY, digest BLOB NOT NULL,
                source_ns INTEGER NOT NULL, accepted_ns INTEGER NOT NULL,
                raw TEXT, timeline TEXT, missed INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS source_age ON observations(source_ns);
            CREATE INDEX IF NOT EXISTS pending_raw ON observations(accepted_ns) WHERE raw IS NOT NULL;
            CREATE INDEX IF NOT EXISTS pending_timeline ON observations(accepted_ns) WHERE timeline IS NOT NULL;
            CREATE TABLE IF NOT EXISTS pressure (paused INTEGER NOT NULL);
            INSERT INTO pressure SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM pressure);
        """)

    def reserve(self, rows):
        keys = []
        with self.lock, self.db:
            now = self.clock()
            for stamp, fields in rows:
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
                    if fields["event_name"] in TIMELINE_NAMES:
                        timeline = json.dumps({k: v for k, v in fields.items() if k not in RAW_INTS | RAW_TEXT})
                    if not raw and not timeline or stamp <= now - TIMELINE_WINDOW:
                        raise BadInput("source timestamp outside eligible tier", 422)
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
            return self.db.execute(query + " ORDER BY accepted_ns LIMIT 256", params).fetchall()

    def delivered(self, tier, keys):
        assert tier in ("raw", "timeline")
        with self.lock, self.db:
            self.db.executemany(f"UPDATE observations SET {tier}=NULL WHERE identity=?",
                                ((k,) for k in keys))

    def clean(self):
        with self.lock, self.db:
            now = self.clock()
            self.db.execute("UPDATE observations SET raw=NULL WHERE source_ns<=? AND raw IS NOT NULL",
                            (now - RAW_WINDOW,))
            # A missed delivery keeps blocking finalization through its recovery
            # margin. Retain only the cutoff and digests once the timeline expires.
            self.db.execute("UPDATE observations SET timeline=NULL,missed=1 WHERE source_ns<=? AND timeline IS NOT NULL",
                            (now - TIMELINE_WINDOW,))
            self.db.execute("DELETE FROM observations WHERE source_ns<=? AND (missed=0 OR accepted_ns<=?)",
                            (now - TIMELINE_WINDOW, now - 2 * TIMELINE_WINDOW))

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
