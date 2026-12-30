"""Enable incremental page reclamation on a stopped, backed-up intake ledger."""
import argparse
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3


def upgrade(path):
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
        if db.execute("PRAGMA auto_vacuum").fetchone()[0] == 2:
            return "ledger already uses incremental reclamation"
        size = db.execute("PRAGMA page_count").fetchone()[0] * db.execute("PRAGMA page_size").fetchone()[0]
        if shutil.disk_usage(path.parent).free < 2 * size + 16 * 1024**2:
            raise ValueError("insufficient scratch space, expand the capped filesystem before upgrading")
        db.execute("PRAGMA synchronous=FULL")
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
    print(upgrade(parser.parse_args().ledger))
