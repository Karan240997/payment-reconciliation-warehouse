"""Offline registry recovery against a separately retained receipt."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter
import unittest

from recon.authority_restore import receipt, restore, snapshot
from recon.authority_store import current, publish
from recon.issuer_policy import checkpoint_sha256
from recon.authority import read_journal

DATA = Path(__file__).resolve().parents[1] / "evidence"
BASE = read_journal(DATA / "authority-journal.json")
NEXT = read_journal(DATA / "authority-extension.json")
HEADS = {head["sha256"]: head for head in read_journal(DATA / "fork-controls.json")["decisions"].values()}


def drill(root, count):
    registry = root / "live.db"
    inventories = [checkpoint_sha256({"synthetic_inventory": i}) for i in range(count)]
    for inventory in inventories:
        initial = dict(BASE, inventory=inventory)
        publish(registry, inventory, HEADS, initial, checkpoint_sha256(initial))
    original = root / "initial.json"
    snapshot(registry, original)
    initial_receipt = receipt(registry)
    first = inventories[0]
    updated = dict(NEXT, inventory=first)
    new_pin = checkpoint_sha256(updated)
    publish(registry, first, HEADS, updated, new_pin, expected=current(registry, first)[1])
    latest_receipt = receipt(registry)
    target = root / "restored.db"
    try:
        restore(original, latest_receipt, target)
    except ValueError as exc:
        if str(exc) != "registry_receipt_mismatch" or target.exists():
            raise
    else:
        raise AssertionError("stale snapshot accepted")
    latest = root / "latest.json"
    snapshot(registry, latest)
    start = perf_counter()
    restore(latest, latest_receipt, target)
    duration = (perf_counter() - start) * 1000
    for inventory in inventories:
        if current(target, inventory) != current(registry, inventory):
            raise AssertionError("restored journal differs")
    next_doc = dict(updated, through="2026-01-01T00:15:00Z")
    publish(target, first, HEADS, next_doc, checkpoint_sha256(next_doc), expected=new_pin)
    return dict(inventories=count, prior_receipt=initial_receipt, current_receipt=latest_receipt,
                snapshot_bytes=latest.stat().st_size, restored_heads=count, stale_rejected=True,
                restore_ms=round(duration, 3))


class RestoreTests(unittest.TestCase):
    def test_drill(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(drill(Path(temp), 3)["restored_heads"], 3)

    def test_changed_inventory_set_parent_and_journal(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            drill(root, 2)
            saved = json.loads((root / "latest.json").read_bytes())
            pin = receipt(root / "live.db")
            rows_with_missing_parent = [[inventory, None, pin, doc]
                                        for inventory, _, pin, doc in saved["rows"]]
            rows_with_changed_doc = [[*row[:3], dict(row[3], decisions=[])] for row in saved["rows"]]
            for rows in (saved["rows"][1:], rows_with_missing_parent, rows_with_changed_doc):
                (root / "changed").write_text(json.dumps(dict(version=1, rows=rows)))
                with self.assertRaises(ValueError):
                    restore(root / "changed", pin, root / "new.db")
                self.assertFalse((root / "new.db").exists())
            existing = root / "existing.db"
            existing.write_bytes(b"preserve")
            with self.assertRaises(FileExistsError):
                restore(root / "latest.json", pin, existing)
            self.assertEqual(existing.read_bytes(), b"preserve")

    def test_snapshot_while_writer_has_uncommitted_rows(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            drill(root, 2)
            path = root / "live.db"
            previous = receipt(path)
            with closing(sqlite3.connect(path)) as writer:
                writer.execute("DELETE FROM authority")
                snapshot(path, root / "during.json")
                writer.rollback()
            restore(root / "during.json", previous, root / "during.db")
            self.assertEqual(receipt(root / "during.db"), previous)


if __name__ == "__main__":
    results = []
    for count in (1, 128):
        with TemporaryDirectory() as temp:
            results.append(drill(Path(temp), count))
    print(json.dumps(results, indent=2))
