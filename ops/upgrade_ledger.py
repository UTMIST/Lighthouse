"""Maintain a stopped, backed-up intake ledger."""
import argparse
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3


def upgrade(path, *, legacy_columns=False):
    path = path.resolve(strict=True)
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0)) as db:
        # Hold the exclusive lock across the preflight and VACUUM. Refuse an
        # active intake or a mistaken path before rebuilding anything.
        db.execute("PRAGMA locking_mode=EXCLUSIVE")
        db.execute("BEGIN EXCLUSIVE")
        db.execute("SELECT identity,digest,source_ns,accepted_ns,raw,timeline,missed FROM observations LIMIT 0")
        db.execute("SELECT paused FROM pressure LIMIT 1")
        db.commit()
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError("ledger failed integrity check")
        columns = {r[1] for r in db.execute("PRAGMA table_info(observations)")}
        if legacy_columns and not columns.intersection({"timeline_required", "timeline_digest"}):
            return "ledger already has legacy columns"
        if not legacy_columns and db.execute("PRAGMA auto_vacuum").fetchone()[0] == 2:
            return "ledger already uses incremental reclamation"
        size = db.execute("PRAGMA page_count").fetchone()[0] * db.execute("PRAGMA page_size").fetchone()[0]
        if shutil.disk_usage(path.parent).free < 2 * size + 16 * 1024**2:
            raise ValueError("insufficient scratch space, expand the capped filesystem before upgrading")
        db.execute("PRAGMA synchronous=FULL")
        if legacy_columns:
            # Older intake versions insert seven positional values. Discard
            # only the extra tier evidence and compact digest before switching.
            with db:
                db.execute("BEGIN EXCLUSIVE")
                if "timeline_digest" in columns:
                    if db.execute("SELECT 1 FROM observations WHERE timeline IS NULL AND timeline_digest!=X'' LIMIT 1").fetchone():
                        raise ValueError("missing timeline payload, recover the ledger before rollback")
                    db.execute("DROP INDEX IF EXISTS orphan_timeline")
                    db.execute("ALTER TABLE observations DROP COLUMN timeline_digest")
                if "timeline_required" in columns:
                    db.execute("ALTER TABLE observations DROP COLUMN timeline_required")
                if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ValueError("ledger rollback verification failed")
            return "restored the seven original observation columns"
        db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        db.execute("VACUUM")
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
        if (db.execute("PRAGMA auto_vacuum").fetchone()[0] != 2 or
                db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]):
            raise ValueError("ledger upgrade verification failed")
        return "enabled incremental reclamation and verified the ledger"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ledger", type=Path)
    parser.add_argument("--legacy-columns", action="store_true",
                        help="drop tier evidence before rolling back to the seven-column intake")
    args = parser.parse_args()
    print(upgrade(args.ledger, legacy_columns=args.legacy_columns))
