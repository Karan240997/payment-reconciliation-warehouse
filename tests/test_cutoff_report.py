from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from recon.cutoff_report import cutoff_report, read_history, utc
from recon.history import TABLE
from recon.issuer_policy import checkpoint_sha256


class ReportingCutoffTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "ledger.duckdb"
        self.key = ["batch-A", "mesa", "EUR"]
        with duckdb.connect(str(self.db)) as con:
            con.execute(TABLE)
            for revision, prev, action, moment, state in [(1, None, "close", "10:00", "one"),
                                                          (1, None, "sign_off", "10:01", "one"),
                                                          (2, 1, "reopen", "10:02", "two")]:
                con.execute("""INSERT INTO close_history VALUES (?,?,?,DATE '2026-01-01',?,?,?,?,?,
                            '[]','reviewer','lab','balanced',0,?,?::TIMESTAMPTZ)""",
                            [*self.key, revision, prev, action, "run", "manifest", state, f"2026-01-01 {moment}:00+00"])
        self.horizon = "2026-01-01T10:03:00Z"
        history = read_history(self.db, [self.key], utc(self.horizon))
        self.req = {"version": 1, "scopes": [self.key], "through": self.horizon, "history_sha256": checkpoint_sha256(history),
                    "cutoffs": ["2026-01-01T10:02:00Z"]}

    def test_exact_reopen_suppresses_prior_approval(self):
        report = cutoff_report(self.db, self.req, checkpoint_sha256(self.req), {}, {})
        self.assertEqual(report["approvals_replayed"], 0)
        row = report["reports"][0]
        self.assertEqual(row["status"], "incomplete")
        self.assertNotIn("deposits_minor_by_currency", row)
        self.assertEqual((row["scopes"][0]["revision"], row["scopes"][0]["eligibility"]), (2, "unsigned"))
        same = self.req | {"cutoffs": ["2026-01-01T05:02:00-05:00"]}
        self.assertEqual(cutoff_report(self.db, same, checkpoint_sha256(same), {}, {})["reports"], [row])

    def test_pin_horizon_scope_and_clock_validation(self):
        for patch, message in [({"through": "2026-01-01T10:01:59Z"}, "invalid_reporting_cutoffs"),
                               ({"cutoffs": ["2026-01-01T10:02:00"]}, "timezone_required"),
                               ({"cutoffs": ["2026-01-01T10:02:00.0000001Z"]}, "cutoff_precision_exceeds_microseconds"),
                               ({"scopes": [self.key, self.key]}, "duplicate_reporting_scope"),
                               ({"history_sha256": "other"}, "reporting_history_pin_mismatch")]:
            req = self.req | patch
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                cutoff_report(self.db, req, checkpoint_sha256(req), {}, {})
        req = self.req | {"cutoffs": ["2026-01-01T10:01:59.999999Z"]}
        with self.assertRaisesRegex(ValueError, "report_request_pin_mismatch"):
            cutoff_report(self.db, req, checkpoint_sha256(self.req), {}, {})

    def test_ambiguous_or_backward_clock_fails(self):
        for instant in ["2026-01-01 10:01:00+00", "2026-01-01 10:00:30+00"]:
            with duckdb.connect(str(self.db)) as con:
                con.execute("UPDATE close_history SET recorded_at=? WHERE action='reopen'", [instant])
            with self.assertRaisesRegex(ValueError, "ambiguous_history_clock"):
                read_history(self.db, [self.key], datetime(2026, 1, 2, tzinfo=timezone.utc))

    def test_bad_approval_or_history_gap_fails(self):
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE close_history SET state_sha='bad' WHERE action='sign_off'")
        with self.assertRaisesRegex(ValueError, "inconsistent_approval"):
            read_history(self.db, [self.key], utc(self.horizon))
        with duckdb.connect(str(self.db)) as con:
            con.execute("DELETE FROM close_history WHERE revision=1")
        with self.assertRaisesRegex(ValueError, "inconsistent_revision_history"):
            read_history(self.db, [self.key], utc(self.horizon))
