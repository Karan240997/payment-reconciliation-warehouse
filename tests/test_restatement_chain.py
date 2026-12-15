import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.restatement import encode
from recon.restatement_chain import inspect_chain


class OrderedChainTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        genesis = {"version": 1, "period": [], "request": {}, "report": {}}
        self.paths = []
        for i in range(3):
            doc = genesis if i == 0 else genesis | {"predecessor_sha256": self.head, "late_receipts": [], "restatement_request_sha256": "x"}
            path = Path(tmp.name) / f"{i}.json"
            path.write_bytes(encode(doc))
            self.paths.append(path)
            self.head = hashlib.sha256(path.read_bytes()).hexdigest()

    def test_sequence_and_head(self):
        self.assertEqual(len(inspect_chain(self.paths, self.head)), 3)
        a, b, c = self.paths
        for paths, why in [([], "empty_chain"), ([a, c], "broken_predecessor_link"), ([b, c], "invalid_publication_layout"),
                           ([a, c, b], "broken_predecessor_link"), ([a, b], "chain_head_mismatch"),
                           ([a, b, b, c], "repeated_publication")]:
            with self.subTest(why=why), self.assertRaisesRegex(ValueError, why):
                inspect_chain(paths, self.head)

    def test_byte_substitution_breaks_link(self):
        self.paths[1].write_bytes(self.paths[1].read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "broken_predecessor_link"):
            inspect_chain(self.paths, self.head)
