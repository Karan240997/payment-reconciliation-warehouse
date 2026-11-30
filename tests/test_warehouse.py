from dataclasses import replace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.__main__ import parquet, report_html, run_demo
from recon.fixture import fixture
from recon.store import apply, init, sign_off, snapshot, timeline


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

    def test_cross_close_conflict_blocks_fallback_and_both_possible_targets(self):
        original = self.base[0]
        a, b = self.base[1:3]
        first = replace(original, version=2, batch=a.batch, processor=a.processor,
                        currency=a.currency, cents=original.cents + 10)
        second = replace(original, version=2, batch=b.batch, processor=b.processor,
                         currency=b.currency, cents=original.cents + 20)
        # Seed statements that the fallback balances exactly. Without blocking the
        # fallback footprint, it would incorrectly pass as a clean close.
        db = self.path / "moved-close.duckdb"
        init(db, [(original.batch, original.processor, original.currency, original.cents)])
        apply(db, self.stage("original", [original]), "original")
        self.assertEqual(snapshot(db)[2][0][-1], "balanced")
        identity = (original.batch, original.processor, original.currency)
        self.assertTrue(sign_off(db, *identity, 1, "reviewer-demo", "Agrees with processor statement"))
        apply(db, self.stage("moved", [first]), "correction-first")
        apply(db, self.stage("disagreement", [second]), "correction-disagreement")
        rows, quarantine, closes, _, _ = snapshot(db)
        self.assertEqual(rows[0][1], 1)
        self.assertEqual(quarantine, [(original.event_id, 2, 2)])
        indexed = {row[0]: row for row in closes}
        self.assertEqual(indexed[original.batch][6], 0)
        self.assertEqual(indexed[original.batch][-1], "quarantine")
        self.assertEqual(set(indexed), {original.batch, a.batch, b.batch})
        for key in indexed:
            self.assertEqual(indexed[key][-1], "quarantine")
        self.assertIsNone(indexed[b.batch][5])
        history = timeline(db, *identity)
        self.assertEqual([row["action"] for row in history], ["close", "sign_off", "reopen", "reopen"])
        self.assertEqual(history[-1]["status"], "quarantine")
        self.assertEqual(history[-1]["variance"], 0)
        with self.assertRaisesRegex(ValueError, "stale"):
            sign_off(db, *identity, 1, "reviewer-demo", "Agrees with processor statement")
        with self.assertRaisesRegex(ValueError, "only a balanced"):
            sign_off(db, *identity, history[-1]["revision"], "reviewer-demo", "Cannot approve conflict")

    def test_orphan_conflict_is_visible_without_a_journal_or_statement(self):
        db = self.path / "orphan.duckdb"
        init(db, self.statements)
        left, right = [replace(e, batch="unknown-batch") for e in self.late[-2:]]
        apply(db, self.stage("orphan", [left, right]), "orphan")
        canonical, _, closes, _, _ = snapshot(db)
        self.assertEqual(canonical, [])
        orphan = next(row for row in closes if row[0] == "unknown-batch")
        self.assertEqual(orphan[3:7], (0, 0, None, None))
        self.assertEqual(orphan[-1], "quarantine")
        rendered = report_html({
            "close_rows": [orphan], "initial_close_rows": [],
            "initial_closes": {"demo": -7},
            "late_reconciliation_example": {"batch": "demo"},
            "late_source_sample": [],
        })
        self.assertIn("Signed variance unavailable", rendered)
        self.assertIn("statement unavailable", rendered)
        self.assertIn('data-status="quarantine"', rendered)

    def test_equal_batch_labels_do_not_mix_processors_or_variances(self):
        db = self.path / "reused-label.duckdb"
        left, right = [replace(e, batch="january") for e in (self.base[0], self.base[2])]
        init(db, [(left.batch, left.processor, left.currency, 0),
                  (right.batch, right.processor, right.currency, 0)])
        apply(db, self.stage("same-label", [right, left]), "same-label")
        _, _, closes, _, _ = snapshot(db)
        self.assertEqual(len(closes), 2)
        self.assertEqual({tuple(row[:3]): row[6] for row in closes}, {
            (event.batch, event.processor, event.currency): event.cents if event.kind == "capture" else -event.cents
            for event in (left, right)
        })
        self.assertEqual(closes, sorted(closes, key=lambda row: row[:3]))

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
