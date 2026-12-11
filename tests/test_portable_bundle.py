import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import warnings
from zipfile import ZipFile

from recon.export_bundle import export_bundle
from recon.verify_bundle import BOOK, FORMAT, RECORD, SIGNATURE, delivery_name, verify_bundle

PIN = "604b330e6aa29f2bdc1e5f0930fd342d9b24db4d11661debf281826c5d965f04"
ROTATED_PIN = "b6fb05b802da85519b077cbc78c82707a399f3b31c577c546957353ab0296b1e"
EVIDENCE = Path(__file__).resolve().parents[1] / "evidence"


class PortableBundleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "input.zip"
        self.book = EVIDENCE / "statements/mesa-book.json"
        self.signature = self.book.with_suffix(".sig")
        self.decision = EVIDENCE / "signed-book-replay.json"
        self.members = {RECORD: self.decision.read_bytes(), BOOK: self.book.read_bytes(),
                        SIGNATURE: self.signature.read_bytes(), delivery_name(0): b"wrong", delivery_name(1): b"late"}

    def write(self, entries):
        with ZipFile(self.path, "w") as archive:
            archive.comment = FORMAT
            for name, payload in entries:
                archive.writestr(name, payload)

    def test_checkpoint_and_member_integrity(self):
        changed = json.loads(self.members[RECORD])
        changed["revision"] += 1
        for change, pin, reason in [
            ({}, ROTATED_PIN, "checkpoint_mismatch"),
            ({RECORD: json.dumps(changed).encode()}, PIN, "checkpoint_mismatch"),
            ({SIGNATURE: b"00" * 64}, PIN, "statement_evidence_mismatch"),
            ({BOOK: (self.book.parent / "mesa-book-v2.json").read_bytes()}, PIN, "statement_evidence_mismatch"),
            ({}, PIN, "delivery_digest_mismatch"),
        ]:
            with self.subTest(reason=reason):
                self.write((self.members | change).items())
                with self.assertRaisesRegex(ValueError, reason):
                    verify_bundle(self.path, pin)

    def test_layout_and_size_bounds(self):
        entries = list(self.members.items())
        for items in (entries[:-1], entries + [("extra", b"x")], entries + [entries[0]]):
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                self.write(items)
            with self.assertRaisesRegex(ValueError, "invalid_bundle_layout"):
                verify_bundle(self.path, PIN)
        self.write(entries)
        for limit, message in [("MAX_BUNDLE_BYTES", "bundle_too_large"), ("MAX_DELIVERY_BYTES", "delivery_too_large")]:
            with patch(f"recon.verify_bundle.{limit}", 1), self.assertRaisesRegex(ValueError, message):
                verify_bundle(self.path, PIN)

    def test_export_failure_preserves_existing_artifact(self):
        self.path.write_bytes(b"previously published object")
        wrong = self.path.with_name("wrong.parquet")
        wrong.write_bytes(b"wrong")
        with self.assertRaisesRegex(ValueError, "delivery_digest_mismatch"):
            export_bundle(self.path, self.decision, self.book, self.signature, {"base": wrong, "late": wrong})
        with self.assertRaises(FileNotFoundError):
            export_bundle(self.path, self.decision, self.book, self.signature, {"base": wrong, "late": self.path.with_name("absent")})
        with patch("recon.export_bundle.verify_bundle", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            export_bundle(self.path, self.decision, self.book, self.signature, {"base": wrong, "late": wrong})
        self.assertEqual(self.path.read_bytes(), b"previously published object")
        self.assertEqual(set(self.path.parent.iterdir()), {wrong, self.path})
