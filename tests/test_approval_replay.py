from dataclasses import replace
from hashlib import sha256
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

    def test_missing_or_substituted_prior_source(self):
        files = self.files.copy()
        del files["base"]
        self.assertEqual(replay(self.db, self.key, 2, files)["status"], "source_not_supplied")
        files["base"] = files["addition"]
        self.assertEqual(replay(self.db, self.key, 2, files)["status"], "digest_mismatch")

    def test_tie_at_cutoff_fails_closed(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("""UPDATE completed_runs SET completed_at=(SELECT completed_at
                FROM completed_runs WHERE run_id='addition') WHERE run_id='later'""")
        self.assertEqual(replay(self.db, self.key, 2, self.files)["status"], "ambiguous_receipt_order")

    def test_signed_state_comparison(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE close_history SET state_sha='different' WHERE action='sign_off'")
        self.assertEqual(replay(self.db, self.key, 2, self.files)["status"], "state_mismatch")
