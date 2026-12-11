import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import warnings
from zipfile import ZipFile

from recon.batch_bundle import BATCH_FORMAT, INDEX, pack, validate_index, verify_batch
from recon.verify_bundle import BOOK, FORMAT, RECORD, SIGNATURE, delivery_name

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence"
INDEX_FILE = EVIDENCE / "approval-batch-index.json"
PIN = "15a6798b61a754ea1d80eed8c622005d6cce3f14e97cc54bc5d20963b4ac1488"


class CompleteBatchTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.path = self.folder / "batch.zip"
        self.pins = validate_index(INDEX_FILE.read_bytes(), PIN)
        self.members = {INDEX: INDEX_FILE.read_bytes()}
        for pin, label, book in zip(self.pins, ["signed", "rotated"], ["mesa-book", "mesa-book-v2"], strict=True):
            record = (EVIDENCE / f"{label}-book-replay.json").read_bytes()
            prefix = f"approvals/{pin}/"
            self.members[prefix + RECORD] = record
            self.members[prefix + BOOK] = (EVIDENCE / f"statements/{book}.json").read_bytes()
            self.members[prefix + SIGNATURE] = (EVIDENCE / f"statements/{book}.sig").read_bytes()
            for receipt in json.loads(record)["verified_runs"]:
                self.members[f"deliveries/{receipt['sha256']}.parquet"] = b"substituted delivery"

    def write(self, members):
        with ZipFile(self.path, "w") as archive:
            archive.comment = BATCH_FORMAT
            for name, data in members:
                archive.writestr(name, data)

    def test_reduced_index_or_wrong_pin(self):
        prefix = f"approvals/{self.pins[1]}/"
        reduced = {k: v for k, v in self.members.items() if not k.startswith(prefix)}
        reduced[INDEX] = json.dumps({"version": 1, "checkpoints": self.pins[:1]}).encode()
        self.write(reduced.items())
        with self.assertRaisesRegex(ValueError, "batch_checkpoint_mismatch"):
            verify_batch(self.path, PIN)
        self.write(self.members.items())
        with self.assertRaisesRegex(ValueError, "batch_checkpoint_mismatch"):
            verify_batch(self.path, "0" * 64)

    def test_membership_substitution_and_duplication(self):
        first, second = [f"approvals/{pin}/{RECORD}" for pin in self.pins]
        delivery = next(name for name in self.members if name.startswith("deliveries/"))
        controls = [
            ({k: v for k, v in self.members.items() if k != first}, "missing_batch_member"),
            ({k: v for k, v in self.members.items() if k != delivery}, "batch_members_mismatch"),
            (self.members | {first: self.members[second]}, "decision_checkpoint_mismatch"),
            (self.members | {"extra": b"x"}, "batch_members_mismatch"),
            (self.members, "delivery_digest_mismatch"),
        ]
        for members, message in controls:
            self.write(members.items())
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                verify_batch(self.path, PIN)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            self.write([*self.members.items(), (delivery, b"repeated")])
        with self.assertRaisesRegex(ValueError, "invalid_archive_layout"):
            verify_batch(self.path, PIN)

    def test_pack_rejects_two_copies_of_one_approval_and_preserves_previous_output(self):
        single = self.folder / "single.zip"
        prefix = f"approvals/{self.pins[0]}/"
        with ZipFile(single, "w") as archive:
            archive.comment = FORMAT
            for field in (RECORD, BOOK, SIGNATURE):
                archive.writestr(field, self.members[prefix + field])
            for i in range(2):
                archive.writestr(delivery_name(i), b"synthetic")
        self.path.write_bytes(b"prior")
        for sources in [[single], [single, single]]:
            with self.assertRaisesRegex(ValueError, "batch_decision_set_mismatch"):
                pack(self.path, INDEX_FILE, PIN, sources)
            self.assertEqual(self.path.read_bytes(), b"prior")
            self.assertEqual(set(self.folder.iterdir()), {single, self.path})
