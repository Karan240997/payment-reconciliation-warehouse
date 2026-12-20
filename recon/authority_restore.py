"""Take a consistent logical backup and restore it against an independent receipt."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from .authority import read_journal
from .authority_store import SCHEMA
from .issuer_policy import checkpoint_sha256


def readonly(path):
    return sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)


def receipt(path):
    """Commit to the complete ordered inventory, parent and journal pins at one read."""
    with closing(readonly(path)) as db:
        heads = db.execute("SELECT inventory, parent, pin FROM authority ORDER BY inventory").fetchall()
    return checkpoint_sha256(heads)


def snapshot(path, destination):
    with closing(readonly(path)) as db:
        rows = [[inventory, parent, pin, json.loads(doc)] for inventory, parent, pin, doc in
                db.execute("SELECT inventory, parent, pin, document FROM authority ORDER BY inventory")]
    destination = Path(destination)
    with TemporaryDirectory(dir=destination.parent) as folder:
        staged = Path(folder) / "snapshot.json"
        staged.write_text(json.dumps({"version": 1, "rows": rows}, separators=(",", ":")), encoding="utf-8")
        os.link(staged, destination)


def restore(source, expected_receipt, destination):
    backup = read_journal(source)
    if (not isinstance(backup, dict) or set(backup) != {"version", "rows"}
            or type(backup["version"]) is not int or backup["version"] != 1 or not isinstance(backup["rows"], list)):
        raise ValueError("invalid_registry_snapshot")
    destination = Path(destination)
    with TemporaryDirectory(dir=destination.parent) as folder:
        staged = Path(folder) / "registry.db"
        with closing(sqlite3.connect(staged)) as db, db:
            db.execute(SCHEMA)
            for inventory, parent, pin, doc in backup["rows"]:
                if not isinstance(doc, dict) or doc.get("inventory") != inventory or checkpoint_sha256(doc) != pin:
                    raise ValueError("authority_pin_mismatch")
                db.execute("INSERT INTO authority VALUES(?,?,?,?)",
                           (inventory, parent, pin, json.dumps(doc, separators=(",", ":"))))
        if receipt(staged) != expected_receipt:
            raise ValueError("registry_receipt_mismatch")
        os.link(staged, destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("receipt").add_argument("registry", type=Path)
    save = commands.add_parser("snapshot")
    save.add_argument("registry", type=Path)
    save.add_argument("snapshot", type=Path)
    load = commands.add_parser("restore")
    load.add_argument("snapshot", type=Path)
    load.add_argument("expected_receipt")
    load.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.action == "snapshot":
        snapshot(args.registry, args.snapshot)
    elif args.action == "receipt":
        print(receipt(args.registry))
    else:
        restore(args.snapshot, args.expected_receipt, args.destination)
