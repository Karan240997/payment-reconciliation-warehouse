from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

import duckdb

from recon.__main__ import parquet
from recon.fixture import Event
from recon.store import apply, init, sign_off, snapshot, timeline


class StatementContractTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Path(temp.name) / "settlement.duckdb"
        self.usd = ("batch", "orbit", "USD", 325)
        self.eur = ("batch", "orbit", "EUR", 100)

    def test_rejected_contract_leaves_signed_database_unchanged(self):
        init(self.db, [self.usd])
        key = self.usd[:3]
        source = self.db.with_suffix(".parquet")
        parquet(source, [Event("sale", 1, "orbit", "USD", "batch", "2025-01-01",
                               "2025-01-01", "capture", 325)])
        apply(self.db, source, "initial")
        sign_off(self.db, *key, 1, "synthetic-reviewer", "Verified deposit")
        before = snapshot(self.db), timeline(self.db, *key)
        for proposal in ([(*key, 326), self.eur], [self.usd, self.eur], []):
            with self.subTest(proposal=proposal):
                with self.assertRaisesRegex(ValueError, "contract differs"):
                    init(self.db, proposal)
                self.assertEqual((snapshot(self.db), timeline(self.db, *key)), before)
        init(self.db, [self.usd, self.usd])
        self.assertEqual((snapshot(self.db), timeline(self.db, *key)), before)

    def test_failed_first_contract_can_be_retried_cleanly(self):
        with self.assertRaises(ValueError):
            init(self.db, [self.usd, (*self.usd[:3], 999), self.eur])
        init(self.db, [self.eur])
        self.assertEqual([r[:3] for r in snapshot(self.db)[2]], [self.eur[:3]])

    def test_database_constraint_error_rolls_back_schema_and_rows(self):
        with self.assertRaises(duckdb.ConstraintException):
            init(self.db, [self.usd, ("other", "orbit", "USD", None)])
        init(self.db, [self.eur])
        self.assertEqual([r[:3] for r in snapshot(self.db)[2]], [self.eur[:3]])

    def test_lossy_deposit_conversion_cannot_publish(self):
        with self.assertRaisesRegex(ValueError, "contract differs"):
            init(self.db, [(*self.usd[:3], 325.75)])
        init(self.db, [self.eur])
        self.assertEqual([r[:3] for r in snapshot(self.db)[2]], [self.eur[:3]])

    def test_empty_contract_is_distinct_from_uninitialized(self):
        init(self.db, [])
        init(self.db, [])
        with self.assertRaisesRegex(ValueError, "contract differs"):
            init(self.db, [self.usd])
        self.assertEqual(snapshot(self.db)[2], [])

    def test_competing_initializers_publish_one_complete_contract(self):
        start = Barrier(2)
        def attempt(rows):
            start.wait()
            try:
                init(self.db, rows)
            except ValueError:
                return None
            return rows
        with ThreadPoolExecutor(max_workers=2) as pool:
            winners = [r for r in pool.map(attempt, [[self.usd], [self.usd, self.eur]]) if r]
        self.assertEqual(len(winners), 1)
        self.assertEqual({r[:3] for r in snapshot(self.db)[2]}, {r[:3] for r in winners[0]})
        init(self.db, reversed(winners[0]))
