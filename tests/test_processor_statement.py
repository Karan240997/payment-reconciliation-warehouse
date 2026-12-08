from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.processor_statement import check_statement


class StatementCheckTest(unittest.TestCase):
    def test_exact_signed_minor_units_and_unambiguous_fields(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "statement.json"
            for amount, valid in [("-1", True), ("0", True), ("100.0", False), ("true", False),
                                  ('"100"', False), (str(2**63), False),
                                  ('1,"deposit_minor":100', False)]:
                with self.subTest(amount=amount):
                    raw = '{"batch":"b","processor":"p","currency":"EUR","deposit_minor":' + amount + '}'
                    path.write_text(raw)
                    report = check_statement(path, sha256(raw.encode()).hexdigest(), ("b","p","EUR"),
                                             json.loads(amount) if valid else 100)
                    self.assertEqual(report["status"], "contract_match" if valid else "invalid_statement")
            path.unlink()
            self.assertEqual(check_statement(path, "", ("b","p","EUR"), 100)["status"],
                             "statement_unreadable")
