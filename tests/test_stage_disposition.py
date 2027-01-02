import errno
import fcntl
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pending_marker_race import dispose_fixture_stage
from recon.capture_staging import directory_fd


class FixtureDispositionTests(unittest.TestCase):
    def test_live_lease_preserves_empty_stage(self):
        with TemporaryDirectory() as tmp:
            stage = Path(tmp) / "stage"
            stage.mkdir()
            with directory_fd(stage) as original, directory_fd(stage) as owner:
                fcntl.flock(owner, fcntl.LOCK_EX)
                with self.assertRaises(BlockingIOError):
                    dispose_fixture_stage(stage, original)
                self.assertTrue(stage.is_dir())

    def test_nonempty_stage_preserves_payload_and_releases_lease(self):
        with TemporaryDirectory() as tmp:
            stage = Path(tmp) / "stage"
            stage.mkdir()
            witness = stage / "row"
            witness.write_bytes(b"keep")
            with directory_fd(stage) as original:
                with self.assertRaises(OSError) as caught:
                    dispose_fixture_stage(stage, original)
                self.assertIn(caught.exception.errno, (errno.ENOTEMPTY, errno.EEXIST))
                self.assertEqual(witness.read_bytes(), b"keep")
                with directory_fd(stage) as next_owner:
                    fcntl.flock(next_owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
