"""Publish a single local selection-authority head per verified inventory."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from .authority import eligibility


SCHEMA = """CREATE TABLE IF NOT EXISTS authority (
                      inventory TEXT PRIMARY KEY, parent TEXT, pin TEXT NOT NULL, document TEXT NOT NULL)"""


def current(path, inventory):
    """Read the document and its pin from the same committed row."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute("SELECT document, pin FROM authority WHERE inventory=?", (inventory,)).fetchone()
    if row is None:
        raise ValueError("authority_not_initialized")
    return json.loads(row[0]), row[1]


def publish(path, inventory, publications, journal, pin, *, expected=None):
    """Initialize with expected=None, or atomically extend an independently pinned journal."""
    with closing(sqlite3.connect(path, timeout=10)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(SCHEMA)
        row = db.execute("SELECT parent, pin, document FROM authority WHERE inventory=?", (inventory,)).fetchone()
        replay = row is not None and (expected, pin) == row[:2]
        prior_pin = row[1] if row else None
        if not replay and expected != prior_pin:
            raise ValueError("stale_authority_pin")
        previous = (json.loads(row[2]), prior_pin) if row and not replay else None
        eligibility(journal, pin, inventory, publications, journal["through"], previous=previous)
        if replay:
            return "replayed"
        db.execute("INSERT OR REPLACE INTO authority(inventory, parent, pin, document) VALUES(?,?,?,?)",
                   (inventory, expected, pin, json.dumps(journal, separators=(",", ":"))))
    return "published"
