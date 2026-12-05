import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

from recon.approval_audit import audit
from recon.store import apply, init, sign_off, timeline


class ApprovalAuditTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.db = self.root / "close.duckdb"
        self.keys = [("A", "orbit", "USD"), ("B", "orbit", "EUR")]
        init(self.db, [(batch, processor, currency, 100) for batch, processor, currency in self.keys])

    def source(self, amount, version):
        p = self.root / "source.parquet"
        with duckdb.connect() as con:
            con.execute("""COPY (
                SELECT batch AS event_id, $version::DECIMAL(18,3) AS version, 'orbit' AS processor,
                    currency,batch,DATE '2025-01-01' AS effective_day,
                    DATE '2025-01-01' AS ingested_day,'capture' AS kind, $amount::DECIMAL(18,3) AS cents
                FROM (VALUES ('A','USD'),('B','EUR')) t(batch,currency)
                ) TO ($path) (FORMAT PARQUET)""", {"version": version, "amount": amount, "path": str(p)})
        return p

    def approve(self):
        for key in self.keys:
            sign_off(self.db, *key, 1, "demo", "compared journal")

    def test_legacy_fractional_values_are_visible_without_rewriting_anything(self):
        src = self.source("100.40", "1.10")

        def legacy_cast(con):
            con.execute("CREATE TEMP MACRO exact_integer(value, converted, field_name) AS converted")

        # Reproduce an older writer that admitted DuckDB's rounded integer casts.
        with patch("recon.store.register_exact_integer", legacy_cast):
            apply(self.db, src, "input")
        self.approve()
        before = hashlib.sha256(self.db.read_bytes()).digest()
        result = audit(self.db, {"input": src})
        self.assertEqual(result["status_counts"], {"invalid_integers": 2})
        for row in result["approvals"]:
            self.assertEqual((row["rows"], row["invalid_amounts"], row["invalid_versions"]), (2, 2, 2))
        self.assertEqual(before, hashlib.sha256(self.db.read_bytes()).digest())

    def test_missing_replaced_unreadable_and_exact_sources(self):
        src = self.source("100.00", "1.00")
        apply(self.db, src, "input")
        self.approve()
        self.assertEqual(audit(self.db, {})["status_counts"], {"source_not_supplied": 2})
        self.assertEqual(audit(self.db, {"input": src})["status_counts"], {"exact_integers": 2})
        self.assertEqual(audit(self.db, {"input": self.db})["status_counts"], {"digest_mismatch": 2})
        self.assertEqual(audit(self.db, {"input": self.root / "absent"})["status_counts"],
                         {"source_unreadable": 2})
        with duckdb.connect(str(self.db)) as con:
            con.execute("UPDATE completed_runs SET content_sha='invalid'")
        self.assertEqual(audit(self.db, {"input": src})["status_counts"], {"receipt_mismatch": 2})

    def test_pre_history_database_and_migration_baseline(self):
        src = self.source("100", "1")
        apply(self.db, src, "input")
        with duckdb.connect(str(self.db)) as con:
            con.execute("DROP TABLE close_history")
        before = hashlib.sha256(self.db.read_bytes()).digest()
        self.assertEqual(audit(self.db, {}), {"history_available": False, "status_counts": {}, "approvals": []})
        self.assertEqual(before, hashlib.sha256(self.db.read_bytes()).digest())
        self.assertEqual(timeline(self.db, *self.keys[0])[0]["run_id"], "existing-receipt-set")
        self.approve()
        self.assertEqual(audit(self.db, {"input": src})["status_counts"], {"no_matching_receipt": 2})
