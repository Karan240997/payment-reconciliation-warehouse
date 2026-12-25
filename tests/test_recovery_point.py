"""Verify archive and registry binding before financial selection."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import unittest
import sqlite3
from contextlib import closing
from zipfile import ZipFile

from recon.store import writer_lock
from recon.authority import read_journal
from recon.authority_store import current, publish
from recon.authority_restore import receipt
from recon.issuer_policy import checkpoint_sha256
from recon.recovery_point import acknowledge, capture_requested, capture, digest, recover_receipt, replay, DATA, STATEMENTS, PUBLICATIONS
from recon.restatement_fork import inventory_pin
from hashlib import sha256

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence"


class PointTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for name in (*DATA, *STATEMENTS):
            (self.root / name).write_text(name)
        parent, *heads = [sha256(name.encode()).hexdigest() for name in PUBLICATIONS]
        self.inventory = inventory_pin(parent, heads)
        doc = read_journal(EVIDENCE / "authority-journal.json")
        originals = list(dict.fromkeys(e["head"] for e in doc["decisions"]))
        for e in doc["decisions"]:
            e["head"] = heads[originals.index(e["head"])]
        doc["inventory"] = self.inventory
        verified = {h: {"through": "2026-01-01T00:00:00Z"} for h in heads}
        self.registry = self.root / "authority.db"
        publish(self.registry, self.inventory, verified, doc, checkpoint_sha256(doc))
        self.archive = self.root / "bundle.zip"
        self.point = capture(self.root, self.root, self.registry, self.archive)

    def test_receipt_roundtrip_after_inputs_advance(self):
        request = acknowledge(self.root, self.root, self.registry)
        (self.root / DATA[0]).write_bytes(b"advanced")
        self.assertEqual(recover_receipt(self.archive, request), self.point)
        with self.assertRaisesRegex(ValueError, "registry_receipt_mismatch"):
            recover_receipt(self.archive, dict(request, registry="different"))
        with self.assertRaisesRegex(ValueError, "invalid_recovery_request"):
            recover_receipt(self.archive, dict(request, files={}))

    def test_receipt_rejects_substituted_file_or_missing_member(self):
        request = acknowledge(self.root, self.root, self.registry)
        for remove, reason in ((False, "requested_file_mismatch"), (True, "recovery_inventory_mismatch")):
            target = self.root / "modified.zip"
            with ZipFile(self.archive) as source, ZipFile(target, "w") as dest:
                for name in source.namelist():
                    if name != DATA[0]:
                        dest.writestr(name, source.read(name))
                    elif not remove:
                        dest.writestr(name, b"substituted")
            with self.subTest(remove=remove), self.assertRaisesRegex(ValueError, reason):
                recover_receipt(target, request)

    def test_stale_registry_state_after_quiet_extension(self):
        doc, previous = current(self.registry, self.inventory)
        doc["through"] = "2026-01-01T00:13:00Z"
        verified = {e["head"]: {"through": "2026-01-01T00:00:00Z"} for e in doc["decisions"]}
        publish(self.registry, self.inventory, verified, doc, checkpoint_sha256(doc), expected=previous)
        with self.assertRaisesRegex(ValueError, "registry_receipt_mismatch"):
            replay(self.archive, dict(self.point, registry=receipt(self.registry)), "", "")

    def test_requested_boundary_and_financial_replacement(self):
        request = acknowledge(self.root, self.root, self.registry)
        path = self.root / "pinned.zip"
        point = capture_requested(self.root, self.root, self.registry, path, request)
        self.assertEqual(point["registry"], request["registry"])
        (self.root / "base.parquet").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "requested_boundary_changed"):
            capture_requested(self.root, self.root, self.registry, self.root / "stale.zip", request)
        self.assertFalse((self.root / "stale.zip").exists())

    def test_bounded_acknowledgement_and_capture_retry(self):
        request = acknowledge(self.root, self.root, self.registry, ledger_wait_ms=0)
        target = self.root / "retry.zip"
        with writer_lock(self.root / "ledger.duckdb"):
            with self.assertRaisesRegex(TimeoutError, "ledger_lock_timeout"):
                acknowledge(self.root, self.root, self.registry, ledger_wait_ms=0)
            with self.assertRaisesRegex(TimeoutError, "ledger_lock_timeout"):
                capture_requested(self.root, self.root, self.registry, target, request, ledger_wait_ms=10)
            self.assertFalse(target.exists())
        point = capture_requested(self.root, self.root, self.registry, target, request, ledger_wait_ms=0)
        self.assertEqual(point["registry"], request["registry"])

    def test_existing_name_skips_archive_work_after_boundary_validation(self):
        request = acknowledge(self.root, self.root, self.registry)
        dangling = self.root / "unresolved.zip"
        dangling.symlink_to(self.root / "absent")
        with patch("recon.recovery_point.capture", side_effect=AssertionError("restaged")):
            for path in (self.archive, dangling):
                with self.subTest(path=path), self.assertRaises(FileExistsError):
                    capture_requested(self.root, self.root, self.registry, path, request)
            (self.root / DATA[0]).write_text("stale")
            with self.assertRaisesRegex(ValueError, "requested_boundary_changed"):
                capture_requested(self.root, self.root, self.registry, self.archive, request)
        self.assertTrue(dangling.is_symlink())

    def test_invalid_ledger_wait(self):
        for value in (-1, True, 1.5):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "ledger_wait_ms_must"):
                acknowledge(self.root, self.root, self.registry, ledger_wait_ms=value)

    def test_shared_budget_reports_stage_and_releases_ledger(self):
        request = acknowledge(self.root, self.root, self.registry, reservation_wait_ms=0)
        target = self.root / "shared.zip"
        ledger = self.root / "ledger.duckdb"
        with writer_lock(ledger):
            with self.assertRaisesRegex(TimeoutError, "ledger_lock_timeout"):
                acknowledge(self.root, self.root, self.registry, reservation_wait_ms=5)
        with closing(sqlite3.connect(self.registry)) as publisher:
            publisher.execute("BEGIN IMMEDIATE")
            with self.assertRaisesRegex(TimeoutError, "registry_lock_timeout"):
                capture_requested(self.root, self.root, self.registry, target, request,
                                  reservation_wait_ms=5)
            self.assertFalse(target.exists())
            with writer_lock(ledger, wait_ms=0):
                pass
        result = capture_requested(self.root, self.root, self.registry, target, request,
                                   reservation_wait_ms=0)
        self.assertEqual(result["registry"], request["registry"])

    def test_bad_shared_budget_and_missing_registry(self):
        for value in (-1, True, 1.5):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "reservation_wait_ms"):
                acknowledge(self.root, self.root, self.registry, reservation_wait_ms=value)
        with self.assertRaisesRegex(ValueError, "conflicting_lock_budgets"):
            acknowledge(self.root, self.root, self.registry, ledger_wait_ms=0, reservation_wait_ms=0)
        with self.assertRaises(sqlite3.OperationalError):
            acknowledge(self.root, self.root, self.root / "absent.sqlite", reservation_wait_ms=2)

    def test_wrong_registry_and_inventory(self):
        with self.assertRaisesRegex(ValueError, "registry_receipt_mismatch"):
            replay(self.archive, dict(self.point, registry="stale"), "", "")
        with self.assertRaisesRegex(ValueError, "authority_not_initialized"):
            replay(self.archive, dict(self.point, inventory="another"), "", "")

    def test_missing_file_and_wrong_bundle(self):
        changed = self.root / "incomplete.zip"
        with ZipFile(self.archive) as src, ZipFile(changed, "w") as out:
            for name in src.namelist():
                if name != "base.parquet":
                    out.writestr(name, src.read(name))
        with self.assertRaisesRegex(ValueError, "recovery_archive_mismatch"):
            replay(changed, self.point, "", "")
        with changed.open("rb") as stream:
            pin = digest(stream)
        with self.assertRaisesRegex(ValueError, "recovery_inventory_mismatch"):
            replay(changed, dict(self.point, archive=pin), "", "")

    def test_archive_is_exclusive_and_requires_closed_ledger(self):
        with self.assertRaises(FileExistsError):
            capture(self.root, self.root, self.registry, self.archive)
        (self.root / "ledger.duckdb.wal").touch()
        with self.assertRaisesRegex(ValueError, "ledger_requires_checkpoint"):
            capture(self.root, self.root, self.registry, self.root / "new.zip")
