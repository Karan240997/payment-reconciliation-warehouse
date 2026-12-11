from copy import deepcopy
import json
from pathlib import Path
import unittest

from recon.approval_replay import replay
from recon.issuer_policy import archived_decision, current_policy


class IssuerPolicyTest(unittest.TestCase):
    def setUp(self):
        evidence = Path(__file__).resolve().parents[1] / "evidence"
        self.old = json.loads((evidence / "signed-book-replay.json").read_text())
        self.rotated = json.loads((evidence / "rotated-book-replay.json").read_text())

    def test_checkpoint_reproduces_the_recorded_policy_not_current_authority(self):
        for report, current in [(self.old, "revoked"), (self.rotated, "active")]:
            result = archived_decision(report)
            self.assertEqual(result["status"], "verified_historical")
            self.assertEqual(result["historical_policy_revision"], 1)
            self.assertEqual(result["current_policy"], {"revision": 2, "key_status": current})

    def test_otherwise_plausible_unrecorded_bindings_are_rejected(self):
        for field, value in [
            ("revision", 3), ("key", ["mesa-EUR-02", "mesa", "EUR"]), ("signed_state_sha", "other"),
            ("replayed_state_sha", "other"), ("verified_runs", self.old["verified_runs"][::-1]),
            ("statement", self.rotated["statement"] | {"verified_statement_version": 3}),
            ("statement", self.old["statement"] | {"sha256": self.rotated["statement"]["sha256"]}),
            ("statement", self.old["statement"] | {"verified_public_key": self.rotated["statement"]["verified_public_key"]}),
        ]:
            with self.subTest(field=field):
                report = deepcopy(self.old)
                report[field] = value
                self.assertEqual(archived_decision(report)["status"], "historical_decision_unrecorded")

    def test_revocation_is_scoped_to_issuer_and_public_key(self):
        statement = self.old["statement"] | {"expected_issuer": "another-test-issuer"}
        self.assertEqual(current_policy(statement)["key_status"], "active")

    def test_archive_mode_requires_signed_input(self):
        with self.assertRaisesRegex(ValueError, "signed statement"):
            replay("unused", ("A", "mesa", "EUR"), 2, {}, historical_decision=True)
