from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.bigquery_parity import compare_rows, correction_proof, insert_sql, native_script, sql_sources


class BigQueryParityTests(unittest.TestCase):
    def test_corrections_against_hand_calculated_ledger(self):
        with TemporaryDirectory() as work:
            report = correction_proof(Path(work), sql_sources())
        self.assertEqual(report["stage_table_comparisons"], 24)
        self.assertEqual(len(report["negative_controls_detected"]), 3)
        self.assertEqual(report["offset_pair"]["net_before_minor"], report["offset_pair"]["net_after_minor"])
        self.assertEqual(report["offset_pair"]["changed_canonical_events"], ["euro-capture", "euro-fee"])

    def test_row_equality_includes_multiplicity_and_null(self):
        compare_rows([(1, None), (2, 0)], [(2, 0), (1, None)], "order")
        for rows in ([(1, 0)], [(1, None), (1, None)]):
            with self.assertRaisesRegex(ValueError, "missing|extra"):
                compare_rows([(1, None)], rows, "different")

    def test_export_embeds_input_and_checks_both_sides_of_every_table(self):
        query = native_script(sql_sources())
        self.assertEqual(query.count("ASSERT NOT EXISTS ("), 24)
        self.assertEqual(query.count("INSERT INTO verified SELECT"), 4)
        self.assertEqual(query.count("CREATE OR REPLACE TEMP TABLE observed AS"), 4)
        self.assertIn("DATE '2026-02-22'", query)
        self.assertIn("COUNT(*) AS copies", query)
        self.assertIn("NULL", query)
        self.assertEqual(insert_sql("x", "day DATE", []), "")
        self.assertFalse(any(clause in query for clause in ("CREATE DATASET", "EXPORT DATA", "DROP SCHEMA")))
