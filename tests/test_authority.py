import copy
import json
import unittest
from pathlib import Path

from recon.authority import eligibility
from recon.issuer_policy import checkpoint_sha256

DATA = Path(__file__).resolve().parents[1] / "evidence"


class AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.journal = json.loads((DATA / "authority-journal.json").read_bytes())
        self.pins = json.loads((DATA / "fork-pins.json").read_bytes())
        self.heads = {self.pins[name]: {"through": f"2026-01-01T00:0{m}:00Z"}
                      for name, m in [("eur_only", 5), ("combined", 7)]}
        self.early, self.late = self.pins["eur_only"], self.pins["combined"]

    def eligible(self, at, journal=None, pin=None):
        journal = self.journal if journal is None else journal
        return eligibility(journal, pin or checkpoint_sha256(journal), self.pins["inventory"], self.heads, at)

    def test_inclusive_boundaries_and_time_zones(self):
        for at, expected, revision in [
            ("2026-01-01T00:04:59.999999Z", [], 0),
            ("2026-01-01T00:05:00Z", [self.early], 1),
            ("2025-12-31T19:07:59.999999-05:00", [self.early, self.late], 2),
            ("2026-01-01T00:08:00Z", [self.late], 3),
            ("2026-01-01T00:09:00Z", [self.late], 3),
        ]:
            with self.subTest(at=at):
                result = self.eligible(at)
                self.assertEqual(result["eligible_heads"], sorted(expected))
                self.assertEqual(result["applied_revision"], revision)
        with self.assertRaisesRegex(ValueError, "authority_horizon_exceeded"):
            self.eligible("2026-01-01T00:09:00.000001Z")

    def test_altered_log_and_invalid_rehashed_decisions(self):
        shortened = copy.deepcopy(self.journal)
        shortened["decisions"].pop()
        with self.assertRaisesRegex(ValueError, "authority_pin_mismatch"):
            self.eligible("2026-01-01T00:08:00Z", shortened, checkpoint_sha256(self.journal))
        for index, field, value, error in [
            (0, "recorded_at", "2026-01-01T00:04:59Z", "decision_before_publication"),
            (1, "recorded_at", "2026-01-01T00:05:00Z", "invalid_authority_clock"),
            (2, "revision", True, "invalid_authority_revision"),
            (2, "action", "admit", "invalid_authority_transition"),
            (0, "action", "withdraw", "invalid_authority_transition"),
            (2, "head", "unknown", "unknown_authority_head"),
        ]:
            with self.subTest(field=field, value=value):
                changed = copy.deepcopy(self.journal)
                changed["decisions"][index][field] = value
                with self.assertRaisesRegex(ValueError, error):
                    self.eligible("2026-01-01T00:05:00Z", changed)
        with self.assertRaisesRegex(ValueError, "authority_inventory_mismatch"):
            self.eligible("2026-01-01T00:05:00Z", dict(self.journal, inventory="other"))
