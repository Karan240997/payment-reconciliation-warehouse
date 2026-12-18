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

    def extend(self, current, at=None, prior=None, pin=None):
        return eligibility(current, checkpoint_sha256(current), self.pins["inventory"], self.heads,
                           at or current["through"],
                           previous=(self.journal if prior is None else prior, pin or checkpoint_sha256(self.journal)))

    def test_extension_preserves_history_at_every_decision_and_boundary(self):
        current = json.loads((DATA / "authority-extension.json").read_bytes())
        for at in [d["recorded_at"] for d in self.journal["decisions"]] + [self.journal["through"]]:
            self.assertEqual(self.extend(current, at)["eligible_heads"], self.eligible(at)["eligible_heads"])
        before = self.extend(current, "2026-01-01T00:10:59.999999Z")
        self.assertEqual((before["preserved_revisions"], before["appended_revisions"]), (3, 1))
        self.assertEqual(before["eligible_heads"], [self.late])
        after = self.extend(current, "2025-12-31T19:11:00-05:00")
        self.assertEqual((after["applied_revision"], after["eligible_heads"]), (4, []))
        with self.assertRaisesRegex(ValueError, "authority_horizon_exceeded"):
            self.extend(current, "2026-01-01T00:12:00.000001Z")

    def test_rejects_rewritten_omitted_or_backdated_history_even_with_new_pin(self):
        base = json.loads((DATA / "authority-extension.json").read_bytes())
        rewritten = copy.deepcopy(base)
        rewritten["decisions"][2]["recorded_at"] = "2026-01-01T00:08:01Z"
        omitted = dict(base, decisions=base["decisions"][:2])
        for doc in [rewritten, omitted]:
            with self.assertRaisesRegex(ValueError, "authority_history_changed"):
                self.extend(doc)
        for stamp in ["2026-01-01T00:08:59.999999Z", "2025-12-31T19:09:00-05:00"]:
            backdated = copy.deepcopy(base)
            backdated["decisions"][3]["recorded_at"] = stamp
            with self.assertRaisesRegex(ValueError, "authority_backdated_extension"):
                self.extend(backdated)
        with self.assertRaisesRegex(ValueError, "authority_pin_mismatch"):
            self.extend(base, prior=rewritten)

    def test_quiet_horizon_extension_and_replay_rejection(self):
        quiet = dict(self.journal, through="2026-01-01T00:10:00Z")
        self.assertEqual(self.extend(quiet)["appended_revisions"], 0)
        for horizon in [self.journal["through"], "2026-01-01T00:08:59.999999Z"]:
            with self.assertRaisesRegex(ValueError, "authority_horizon_not_extended"):
                self.extend(dict(self.journal, through=horizon))
