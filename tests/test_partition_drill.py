from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.partition_drill import drill


class PartitionDrillTest(unittest.TestCase):
    def test_native_partition_move_conflict_and_unrelated_sibling(self):
        with TemporaryDirectory() as directory:
            report = drill(Path(directory))
        self.assertEqual(report["destination_only_usd_minor_units"], 24700)
        self.assertEqual(report["correct_usd_minor_units"], 14700)
        self.assertEqual(report["conflict_closes"]["C"], (0, 0, "quarantine"))
        self.assertEqual(report["conflict_closes"]["S"], (325, 0, "balanced"))
