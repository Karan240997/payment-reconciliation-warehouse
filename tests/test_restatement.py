import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.issuer_policy import checkpoint_sha256
from recon.restatement import encode, publish, restate


class LinkedPublicationTests(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "published.json"
        self.request = {"through": "2026-01-01T00:03:00Z", "scopes": [["b", "p", "EUR"]]}
        self.period = ["2025-01-01", "2025-01-31"]
        raw = encode({"version": 1, "period": self.period, "request": self.request})
        self.path.write_bytes(raw)
        self.pin = hashlib.sha256(raw).hexdigest()

    def test_publication_is_immutable_and_retriable(self):
        raw = self.path.read_bytes()
        publish(self.path, raw)
        with self.assertRaisesRegex(ValueError, "publication_already_exists"):
            publish(self.path, raw + b" ")
        self.assertEqual(self.path.read_bytes(), raw)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_receipt_claim_cannot_relabel_verified_input(self):
        spec = {"request": self.request, "period": self.period,
                "late_receipts": {"offset": {"sha256": "x", "received_at": "y", "run": "different"}}}
        with self.assertRaisesRegex(ValueError, "invalid_restatement_spec"):
            restate(None, self.path, self.pin, spec, checkpoint_sha256(spec), {}, {})

    def test_exact_parent_bytes(self):
        self.path.write_bytes(self.path.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "predecessor_pin_mismatch"):
            restate(None, self.path, self.pin, {}, "", {}, {})

    def test_cutoff_scope_period_and_independent_spec_pin(self):
        spec = {"period": self.period, "request": self.request, "late_receipts": {}}
        with self.assertRaisesRegex(ValueError, "restatement_request_pin_mismatch"):
            restate(None, self.path, self.pin, spec, "0"*64, {}, {})
        for change, reason in [({}, "invalid_restatement_horizon"),
                               ({"period": ["2025-02-01", "2025-02-28"]}, "restatement_scope_mismatch"),
                               ({"request": self.request | {"scopes": []}}, "restatement_scope_mismatch")]:
            candidate = spec | change
            with self.assertRaisesRegex(ValueError, reason):
                restate(None, self.path, self.pin, candidate, checkpoint_sha256(candidate), {}, {})
