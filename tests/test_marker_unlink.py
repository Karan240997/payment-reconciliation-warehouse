import errno
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from recon.capture_staging import RETIREMENT_ATTR, capture_stage, clean_stages, stage_prefix


class MarkerUnlinkTests(unittest.TestCase):
    def leave_stage(self, target):
        with patch.object(Path, "rmdir", side_effect=InterruptedError), self.assertRaises(InterruptedError):
            with capture_stage(target) as stage:
                (stage / "rows").write_bytes(b"synthetic")
        self.assertEqual(list(stage.iterdir()), [])
        return stage

    def test_tag_binds_inode_and_cleanup_only_removes_an_empty_directory(self):
        with TemporaryDirectory() as tmp:
            target = Path(tmp) / "point.zip"
            stage = self.leave_stage(target)
            if not hasattr(os, "getxattr"):
                self.skipTest("requires user xattrs")
            try:
                tag = os.getxattr(stage, RETIREMENT_ATTR)
            except OSError as exc:
                if exc.errno in {errno.ENODATA, errno.ENOTSUP, errno.EPERM, errno.EACCES}:
                    self.skipTest("requires writable user xattrs")
                raise
            copy = target.with_name(stage_prefix(target) + "1" * 32)
            copy.mkdir()
            os.setxattr(copy, RETIREMENT_ATTR, tag)
            sentinel = stage / "unexpected"
            sentinel.write_bytes(b"retain")
            self.assertEqual(clean_stages(target), dict(retired=0, active=0, unrecognized=2))
            self.assertEqual(sentinel.read_bytes(), b"retain")
            sentinel.unlink()
            self.assertEqual(clean_stages(target), dict(retired=1, active=0, unrecognized=1))
            self.assertFalse(stage.exists())
            self.assertTrue(copy.is_dir())

    def test_attribute_unavailable_preserves_legacy_behavior(self):
        with TemporaryDirectory() as tmp:
            target = Path(tmp) / "point.zip"
            with patch.object(os, "setxattr", side_effect=OSError(errno.ENOTSUP, "unavailable"), create=True):
                with capture_stage(target) as ordinary:
                    pass
                self.assertFalse(ordinary.exists())
                unknown = self.leave_stage(target)
            self.assertEqual(clean_stages(target), dict(retired=0, active=0, unrecognized=1))
            self.assertTrue(unknown.is_dir())

    def test_initial_stamp_precedes_marker_and_cleaner_preserves_live_stage(self):
        with TemporaryDirectory() as tmp:
            target = Path(tmp) / "point.zip"
            write_bytes = Path.write_bytes
            observed = []

            def inspect_before_write(marker, contents):
                if marker.name == ".capture-target.pending":
                    if not hasattr(os, "getxattr"):
                        self.skipTest("requires user xattrs")
                    try:
                        observed.append(os.getxattr(marker.parent, RETIREMENT_ATTR))
                    except OSError as exc:
                        if exc.errno in {errno.ENODATA, errno.ENOTSUP, errno.EACCES, errno.EPERM}:
                            self.skipTest("requires writable user xattrs")
                        raise
                    self.assertFalse(marker.exists())
                return write_bytes(marker, contents)

            with patch.object(Path, "write_bytes", inspect_before_write), capture_stage(target) as stage:
                (stage / "data").write_bytes(b"live")
                self.assertEqual(clean_stages(target)["active"], 1)
                self.assertEqual((stage / "data").read_bytes(), b"live")
            self.assertEqual(len(observed), 1)

    def test_pending_marker_requires_owner_evidence_and_exclusive_regular_file(self):
        from recon.capture_staging import PENDING_MARKER, stamp_stage

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "point.zip"
            retained = {}
            for index, condition in enumerate(("untagged", "foreign", "payload", "symlink", "hardlink")):
                stage = root / (stage_prefix(target) + f"{index:032x}")
                stage.mkdir()
                if condition != "untagged":
                    stamp_stage(stage, target)
                pending = stage / PENDING_MARKER
                if condition == "symlink":
                    source = root / "source"
                    source.write_bytes(b"po")
                    pending.symlink_to(source)
                else:
                    pending.write_bytes(b"xx" if condition == "foreign" else b"po")
                if condition == "payload":
                    (stage / "row").write_bytes(b"keep")
                if condition == "hardlink":
                    os.link(pending, root / "linked")
                retained[pending] = pending.read_bytes()
            self.assertEqual(clean_stages(target), dict(retired=0, active=0, unrecognized=5))
            for pending, original in retained.items():
                self.assertEqual(pending.read_bytes(), original)
            self.assertEqual((root / (stage_prefix(target) + f"{2:032x}") / "row").read_bytes(), b"keep")
