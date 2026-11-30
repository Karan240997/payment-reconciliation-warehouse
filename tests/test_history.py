from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.__main__ import parquet
from recon.fixture import Event
from recon.store import apply, init, serialized, sign_off, timeline


class ApprovalHistoryTest(unittest.TestCase):
    def setUp(self):
        d = TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name)
        self.db = self.root / "case.duckdb"
        self.key = ("batch-a", "processor", "USD")
        self.other = ("batch-b", "processor", "USD")
        init(self.db, [(*self.key, 100), (*self.other, 0)])
        self.capture = Event("sale", 1, "processor", "USD", "batch-a", "2025-01-01", "2025-01-01", "capture", 110)
        self.fee = replace(self.capture, event_id="fee", kind="fee", cents=10)
        self.original = self.stage("base", [self.capture, self.fee])
        apply(self.db, self.original, "base")

    def stage(self, label, rows):
        path = self.root / (label + ".parquet")
        parquet(path, rows)
        return path

    def test_retries_are_bound_to_revision_and_review(self):
        approval = (self.db, *self.key, 1, "fixture-reviewer", "Statement matches")
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = [pool.submit(sign_off, *approval) for _ in range(2)]
            self.assertEqual(sorted(r.result() for r in results), [False, True])
        with self.assertRaisesRegex(ValueError, "different approval"):
            sign_off(self.db, *self.key, 1, "other", "I agree")
        changes = [replace(self.capture, version=2, cents=120), replace(self.fee, version=2, cents=20)]
        correction = self.stage("offsets", changes)
        apply(self.db, correction, "offsets")
        rows = timeline(self.db, *self.key)
        self.assertEqual([(r["action"], r["variance"]) for r in rows], [("close", 0), ("sign_off", 0), ("reopen", 0)])
        self.assertEqual(rows[1]["manifest_sha"], sha256(self.original.read_bytes()).hexdigest())
        self.assertEqual(rows[-1]["manifest_sha"], sha256(correction.read_bytes()).hexdigest())
        self.assertEqual(rows[-1]["sources"], [["fee", 2], ["sale", 2]])
        self.assertEqual(rows[-1]["prior_revision"], 1)
        self.assertEqual(rows[-1]["effective_date"], "2025-01-01")
        with self.assertRaisesRegex(ValueError, "stale"):
            sign_off(*approval)
        self.assertTrue(sign_off(self.db, *self.key, 2, "reviewer-2", "Corrected amounts offset"))

    def test_quarantine_invalidates_approval_and_cannot_be_signed(self):
        sign_off(self.db, *self.key, 1, "fixture", "Matched")
        apply(self.db, self.stage("conflict", [replace(self.capture, cents=111)]), "conflict")
        rows = timeline(self.db, *self.key)
        self.assertEqual(rows[-1]["status"], "quarantine")
        with self.assertRaisesRegex(ValueError, "balanced"):
            sign_off(self.db, *self.key, 2, "fixture", "Cannot approve")
        self.assertEqual(timeline(self.db, *self.key), rows)

    def test_move_updates_old_and_new_scope_and_older_replay_does_not_reopen(self):
        apply(self.db, self.stage("move", [replace(self.fee, version=2, batch="batch-b", effective_day="2025-01-02",
                                                   ingested_day="2025-01-03")]), "move")
        old = timeline(self.db, *self.key)
        new = timeline(self.db, *self.other)
        self.assertEqual(old[-1]["variance"], 10)
        self.assertEqual(new[-1]["variance"], -10)
        self.assertEqual(old[-1]["sources"], [["fee", 2]])
        self.assertEqual(new[-1]["effective_date"], "2025-01-02")
        apply(self.db, self.original, "fresh-id-old-source")
        self.assertEqual(timeline(self.db, *self.key), old)
        self.assertEqual(timeline(self.db, *self.other), new)

    def test_legacy_migration_is_explicit_and_idempotent(self):
        # This emulates a database created before close_history existed.
        with serialized(self.db) as con:
            con.execute("DROP TABLE close_history")
        rows = timeline(self.db, *self.key)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["run_id"], "existing-receipt-set")
        self.assertIn("pre-history database", rows[0]["reason"])
        self.assertEqual(rows[0]["sources"], [["fee", 1], ["sale", 1]])
        self.assertEqual(timeline(self.db, *self.key), rows)
