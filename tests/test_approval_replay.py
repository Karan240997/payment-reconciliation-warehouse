from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from recon.__main__ import parquet
from recon.approval_replay import replay
from recon.fixture import Event
from recon.store import apply, init, sign_off


class ApprovalReplayTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.db = root / "warehouse.duckdb"
        self.key = ("A", "orbit", "USD")
        init(self.db, [(*self.key, 100)])
        event = Event("one", 1, "orbit", "USD", "A", "2025-01-01", "2025-01-01", "capture", 60)
        self.files = {}
        for run, row in [("base", event), ("other", replace(event, event_id="unrelated", batch="B")),
                         ("addition", replace(event, event_id="two", cents=40)),
                         ("later", replace(event, version=2, cents=55))]:
            path = root / (run + ".parquet")
            self.files[run] = path
            parquet(path, [row])
            apply(self.db, path, run)
            if run == "addition":
                sign_off(self.db, *self.key, 2, "reviewer", "balanced")
        self.files.pop("later")

    def test_prefix_and_related_revisions_exclude_later_correction(self):
        original = sha256(self.db.read_bytes()).digest()
        result = replay(self.db, self.key, 2, self.files)
        self.assertEqual(result["status"], "verified")
        self.assertEqual(result["revision_runs"], ["base", "addition"])
        self.assertEqual([x["run"] for x in result["verified_runs"]], ["base", "other", "addition"])
        self.assertEqual(result["signed_state_sha"], result["replayed_state_sha"])
        self.assertEqual(original, sha256(self.db.read_bytes()).digest())

    def test_independent_statement_and_signed_journal(self):
        path = self.db.with_suffix(".json")
        original_db = sha256(self.db.read_bytes()).digest()
        row = dict(batch="A", processor="orbit", currency="USD", deposit_minor=100)

        def write(**overrides):
            path.write_text(json.dumps({**row, **overrides}))
            return sha256(path.read_bytes()).hexdigest()

        def check(digest, files=None):
            return replay(self.db, self.key, 2, self.files if files is None else files,
                          statement=(path, digest))["status"]

        original_digest = write()
        self.assertEqual(check(original_digest), "verified")
        self.assertEqual(check(original_digest, {}), "source_not_supplied")
        altered = write(deposit_minor=101)
        self.assertEqual(check(original_digest), "statement_digest_mismatch")
        self.assertEqual(check(altered), "statement_deposit_mismatch")
        self.assertEqual(check(write(currency="EUR")), "statement_scope_mismatch")
        self.assertEqual(sha256(self.db.read_bytes()).digest(), original_db)

    def test_missing_or_substituted_prior_source(self):
        files = self.files.copy()
        del files["base"]
        self.assertEqual(replay(self.db, self.key, 2, files)["status"], "source_not_supplied")
        files["base"] = files["addition"]
        self.assertEqual(replay(self.db, self.key, 2, files)["status"], "digest_mismatch")

    def test_tied_new_receipts_preserve_original_sequence_after_retry(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE completed_runs SET completed_at=TIMESTAMP '2025-01-01'")
        self.assertFalse(apply(self.db, self.files["addition"], "addition"))
        result = replay(self.db, self.key, 2, self.files)
        self.assertEqual(result["status"], "verified")
        self.assertEqual([(r["run"], r["receipt_order"]) for r in result["verified_runs"]],
                         [("base", 1), ("other", 2), ("addition", 3)])

    def test_mixed_order_tolerates_backward_clock_and_rejects_legacy_tie(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE completed_runs SET receipt_order=NULL WHERE run_id IN ('base','other')")
            con.execute("UPDATE completed_runs SET completed_at=TIMESTAMP '2000-01-01' WHERE receipt_order IS NOT NULL")
        result = replay(self.db, self.key, 2, self.files)
        self.assertEqual(result["status"], "verified")
        self.assertEqual([v["receipt_order"] for v in result["verified_runs"]], [None, None, 3])
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE completed_runs SET completed_at=TIMESTAMP '2025-01-01' WHERE receipt_order IS NULL")
        self.assertEqual(replay(self.db, self.key, 2, self.files)["status"], "ambiguous_receipt_order")

    def test_legacy_upgrade_preserves_old_rows(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("ALTER TABLE completed_runs DROP COLUMN receipt_order")
            con.execute("DROP SEQUENCE receipt_order_seq")
        self.assertEqual(replay(self.db, self.key, 2, self.files)["status"], "verified")
        apply(self.db, self.files["other"], "first-after-upgrade")
        with duckdb.connect(str(self.db)) as con:
            sequenced = con.execute("""SELECT run_id,receipt_order FROM completed_runs
                WHERE receipt_order IS NOT NULL""").fetchall()
        self.assertEqual(sequenced, [("first-after-upgrade", 1)])
        result = replay(self.db, self.key, 2, self.files)
        self.assertEqual(result["status"], "verified")
        self.assertTrue(all(row["receipt_order"] is None for row in result["verified_runs"]))

    def test_legacy_tie_at_cutoff_fails_closed(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("ALTER TABLE completed_runs DROP COLUMN receipt_order")
            con.execute("""UPDATE completed_runs SET completed_at=(SELECT completed_at
                FROM completed_runs WHERE run_id='addition') WHERE run_id='later'""")
        self.assertEqual(replay(self.db, self.key, 2, self.files)["status"], "ambiguous_receipt_order")

    def test_signed_state_comparison(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE close_history SET state_sha='different' WHERE action='sign_off'")
        self.assertEqual(replay(self.db, self.key, 2, self.files)["status"], "state_mismatch")
