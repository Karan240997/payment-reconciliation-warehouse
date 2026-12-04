from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from recon.store import apply, init, sign_off, snapshot, timeline


class ExactIngestionTest(unittest.TestCase):
    key = ("dec-close", "orbit", "EUR")

    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.db = self.root / "close.duckdb"
        init(self.db, [(*self.key, 425)])

    def manifest(self, name, version, amount):
        path = self.root / name
        with duckdb.connect() as con:
            con.execute(f"""
                COPY (SELECT id AS event_id, version, 'orbit' AS processor, 'EUR' AS currency,
                    'dec-close' AS batch, DATE '2025-12-01' AS effective_day,
                    DATE '2025-12-01' AS ingested_day, 'capture' AS kind, cents
                    FROM (VALUES ('capture-a', cast_to_type(1, {version}), cast_to_type(100, {amount})), ('capture-b', {version}, {amount}))
                       AS src(id, version, cents)) TO (?) (FORMAT PARQUET)
            """, [str(path)])
        return path

    def test_fractional_amount_cannot_manufacture_a_balanced_close(self):
        before = snapshot(self.db)
        bad = self.manifest("fraction.parquet", "1", "325.40::DECIMAL(12,2)")
        with self.assertRaisesRegex(duckdb.Error, "cents"):
            apply(self.db, bad, "day-close")
        self.assertEqual(snapshot(self.db), before)
        self.assertEqual(timeline(self.db, *self.key), [])
        with self.assertRaisesRegex(ValueError, "unknown"):
            sign_off(self.db, *self.key, 1, "reviewer", "checked")
        fixed = self.manifest("exact.parquet", "1.00::DECIMAL(6,2)", "325.00::DECIMAL(12,2)")
        self.assertTrue(apply(self.db, fixed, "day-close"))
        self.assertFalse(apply(self.db, fixed, "day-close"))
        self.assertTrue(sign_off(self.db, *self.key, 1, "reviewer", "checked"))
        trace = timeline(self.db, *self.key)
        self.assertEqual(trace[0]["sources"], [["capture-a", 1], ["capture-b", 1]])
        self.assertEqual([row["action"] for row in trace], ["close", "sign_off"])
        self.assertEqual(snapshot(self.db)[3], 1)

    def test_fractional_version_cannot_replace_a_signed_observation(self):
        apply(self.db, self.manifest("first.parquet", "1", "325"), "initial")
        sign_off(self.db, *self.key, 1, "reviewer", "checked")
        before = snapshot(self.db), timeline(self.db, *self.key)
        bad = self.manifest("v.parquet", "1.6::DOUBLE", "350")
        with self.assertRaisesRegex(duckdb.Error, "version"):
            apply(self.db, bad, "correction")
        self.assertEqual((snapshot(self.db), timeline(self.db, *self.key)), before)

    def test_tiny_fraction_above_double_precision_still_fails(self):
        bad = self.manifest("precision.parquet", "1", "325.000000000000000001::DECIMAL(36,18)")
        with self.assertRaisesRegex(duckdb.Error, "cents"):
            apply(self.db, bad, "high-precision")
        self.assertEqual(snapshot(self.db)[3], 0)

    def test_invalid_values_leave_no_receipt(self):
        for index, amount in enumerate(("NULL::BIGINT", "9223372036854775808::HUGEINT",
                                        "'325.01'::VARCHAR", "'Infinity'::DOUBLE")):
            with self.subTest(amount=amount):
                path = self.manifest(f"invalid-{index}.parquet", "1", amount)
                with self.assertRaisesRegex(duckdb.Error, "cents"):
                    apply(self.db, path, "bad")
                self.assertEqual(snapshot(self.db)[3], 0)

    def test_exact_double_and_bigint_limit_are_preserved(self):
        apply(self.db, self.manifest("max.parquet", "1.0::DOUBLE", "9223372036854775807::BIGINT"), "max")
        rows = snapshot(self.db)[0]
        self.assertEqual(rows[1][1], 1)
        self.assertEqual(rows[1][-1], 9223372036854775807)
