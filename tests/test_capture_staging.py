from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from recon.capture_staging import capture_stage, clean_stages, stage_prefix


class CaptureStagingTests(unittest.TestCase):
    def test_other_destination_and_unmarked_preserved(self):
        with TemporaryDirectory() as tmp:
            target = Path(tmp) / "point.zip"
            other = target.with_name("other.zip")
            unmarked = target.with_name(stage_prefix(target) + "0" * 32)
            unmarked.mkdir()
            with capture_stage(other) as stage:
                self.assertEqual(clean_stages(target), dict(retired=0, active=0, unrecognized=1))
                self.assertTrue(stage.is_dir())
            self.assertTrue(unmarked.exists())

    def test_live_stage_then_normal_exit(self):
        with TemporaryDirectory() as tmp:
            target = Path(tmp) / "point.zip"
            with capture_stage(target) as stage:
                self.assertEqual(clean_stages(target), dict(retired=0, active=1, unrecognized=0))
                self.assertTrue(stage.is_dir())
            self.assertEqual(clean_stages(target), dict(retired=0, active=0, unrecognized=0))

    def test_other_publisher_finishes_and_interrupted_cleanup_can_retry(self):
        from shared_parent_drill import trial

        result = trial(kill=True)
        self.assertTrue(result["published_while_paused"])
        self.assertEqual(result["retry_retired"], 1)
