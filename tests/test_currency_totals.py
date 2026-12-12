import json
import unittest

from recon.batch_bundle import check_currency_totals, validate_index
from recon.distinct_close_drill import EVIDENCE, FIRST, SECOND
from recon.issuer_policy import checkpoint_sha256
from recon.mixed_currency_drill import INDEX_PIN, USD


class CurrencyTotalsTest(unittest.TestCase):
    def setUp(self):
        self.index = json.loads((EVIDENCE / "mixed-currency-index.json").read_text())
        self.closes = {(FIRST, 2): ("state1", 3352171), (SECOND, 2): ("state2", 3724902), (USD, 2): ("state3", 3360135)}

    def test_pinned_index_and_independent_amounts(self):
        self.assertEqual(validate_index(json.dumps(self.index).encode(), INDEX_PIN), self.index["checkpoints"])
        self.assertEqual(check_currency_totals(self.closes, self.index["deposits_minor_by_currency"]),
                         {"EUR": 7077073, "USD": 3360135})

    def test_untyped_or_ambiguous_claims_fail_even_with_their_own_pin(self):
        for claim in [10437208, {}, {"JPY": 1}, {"USD": True}, {"EUR": 7077073.0}, {"EUR": "7077073"}]:
            index = self.index | {"deposits_minor_by_currency": claim}
            with self.subTest(claim=claim), self.assertRaisesRegex(ValueError, "invalid_currency_totals"):
                validate_index(json.dumps(index).encode(), checkpoint_sha256(index))
        index = self.index | {"total_minor": 10437208}
        with self.assertRaisesRegex(ValueError, "invalid_batch_index"):
            validate_index(json.dumps(index).encode(), checkpoint_sha256(index))

    def test_missing_swapped_and_duplicate_amounts_fail(self):
        for claim in [{"EUR": 7077073}, {"EUR": 3360135, "USD": 7077073},
                      {"EUR": 10429244, "USD": 3360135}, {"EUR": 10437208}]:
            with self.subTest(claim=claim), self.assertRaisesRegex(ValueError, "currency_totals_mismatch"):
                check_currency_totals(self.closes, claim)

    def test_two_revisions_of_one_close_are_ambiguous(self):
        closes = self.closes | {(FIRST, 1): ("previous", 200)}
        with self.assertRaisesRegex(ValueError, "ambiguous_close_revisions"):
            check_currency_totals(closes, self.index["deposits_minor_by_currency"])
