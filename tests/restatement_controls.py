"""Exercise real signed-replay and receipt failures on a prepared fixture."""
import hashlib
import json
from pathlib import Path
import sys

from recon.cutoff_drill import BOOK, USD_BOOK
from recon.issuer_policy import checkpoint_sha256
from recon.restatement import restate


def controls(folder):
    parent = folder / "original.json"
    pin = hashlib.sha256(parent.read_bytes()).hexdigest()
    spec = json.loads((folder / "spec.json").read_text())
    books = {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}
    manifests = {n: folder / f"{n}.parquet" for n in ("base", "late", "offset")}
    wrong_time = spec | {"late_receipts": {"offset": spec["late_receipts"]["offset"] | {"received_at": "2026-01-01T00:03:00Z"}}}
    cases = [
        ("swapped_source", spec, manifests | {"offset": manifests["base"]}, "financial_replay_failed: digest_mismatch"),
        ("removed_receipt", spec | {"late_receipts": {}}, manifests, "late_receipt_set_mismatch"),
        ("wrong_receipt_time", wrong_time, manifests, "receipt_evidence_mismatch"),
    ]
    result = {}
    for name, candidate, files, expected in cases:
        try:
            restate(folder / "ledger.duckdb", parent, pin, candidate, checkpoint_sha256(candidate), files, books)
        except ValueError as error:
            if str(error) != expected:
                raise
            result[name] = expected
        else:
            raise ValueError("incorrect_restatement_accepted")
    return result


if __name__ == "__main__":
    print(json.dumps(controls(Path(sys.argv[1])), indent=2))
