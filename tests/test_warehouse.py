from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.__main__ import parquet, run_demo
from recon.fixture import fixture
from recon.store import apply, init, snapshot


class WarehouseTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.db = self.path / "case.duckdb"
        self.base, self.late, self.statements, _, _ = fixture(240)
        init(self.db, self.statements)

    def stage(self, name, rows):
        path = self.path / (name + ".parquet")
        parquet(path, rows)
        return path

    def test_economic_duplicates_keep_earliest_arrival(self):
        prior = self.base[1]
        delayed_copy = replace(prior, ingested_day="2025-02-01")
        apply(self.db, self.stage("delay", [delayed_copy]), "delay")
        apply(self.db, self.stage("base", [prior]), "base")
        rows, quarantine, _, count, _ = snapshot(self.db)
        self.assertEqual(rows[0][6], prior.ingested_day)
        self.assertEqual(len(rows), 1)
        self.assertEqual(quarantine, [])
        self.assertEqual(count, 2)

    def test_higher_conflict_reverts_to_last_valid_canonical_version(self):
        base, first, conflict = self.base[0], *self.late[-2:]
        apply(self.db, self.stage("first", [base, first]), "first")
        before = snapshot(self.db)
        self.assertEqual(before[0][0][1], 2)
        apply(self.db, self.stage("conflict", [conflict]), "conflict")
        after = snapshot(self.db)
        self.assertEqual(after[0][0][1], 1)
        self.assertEqual(after[1], [(base.event_id, 2, 2)])
        self.assertEqual(next(row[-1] for row in after[2] if row[0] == base.batch), "quarantine")

    def test_validation_rolls_back_entire_manifest(self):
        good, bad = self.base[:2]
        file = self.stage("mixed", [good, replace(bad, currency="GBP")])
        before = snapshot(self.db)
        with self.assertRaises(Exception):
            apply(self.db, file, "mixed")
        self.assertEqual(snapshot(self.db), before)

    def test_first_valid_version_remains_when_only_conflicting_new_id_exists(self):
        seed = self.base[0]
        conflict = self.late[-2:]
        apply(self.db, self.stage("conflicting", conflict), "conflict")
        self.assertEqual(snapshot(self.db)[0], [])
        apply(self.db, self.stage("base", [seed]), "base")
        self.assertEqual(snapshot(self.db)[0][0][1], 1)

    def test_end_to_end_signed_totals_and_fault_drills(self):
        output = self.path / "run"
        run_demo(output, 1000, 173)
        report = json.loads((output / "report.json").read_text())
        self.assertEqual(report["canonical_events"], 1000)
        self.assertEqual(len(report["signed_variances"]), 5)
        self.assertEqual(report["late_reconciliation_example"]["latest_variance"], 0)
        self.assertEqual(report["completed_manifests"], 2)
        self.assertIn('data-status="quarantine"', (output / "index.html").read_text())
