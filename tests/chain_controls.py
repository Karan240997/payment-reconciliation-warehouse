"""Run structural and financial rejection controls on the authentic chain fixture."""
import hashlib
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from recon.cutoff_drill import BOOK, USD_BOOK
from recon.restatement import encode
from recon.restatement_chain import verify_chain


def controls(folder, pin):
    a, b, c = [folder / name for name in ("original.json", "first.json", "second.json")]
    books = {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}
    manifests = {n: folder / f"{n}.parquet" for n in ("base", "late", "offset", "usd-offset")}
    with TemporaryDirectory() as tmp:
        shortcut, wrong = Path(tmp) / "shortcut.json", Path(tmp) / "wrong.json"
        doc = json.loads(c.read_bytes())
        shortcut.write_bytes(encode(doc | {"predecessor_sha256": hashlib.sha256(a.read_bytes()).hexdigest()}))
        doc["report"]["reports"][0]["deposits_minor_by_currency"]["USD"] += 1
        wrong.write_bytes(encode(doc))
        cases = [
            ("missing_intermediate", [a,c], pin, "broken_predecessor_link"),
            ("reordered", [a,c,b], pin, "broken_predecessor_link"),
            ("repeated", [a,b,b,c], pin, "repeated_publication"),
            ("suffix_only", [b,c], pin, "invalid_publication_layout"),
            ("stale_prefix", [a,b], pin, "chain_head_mismatch"),
            ("relinked_omission_under_own_pin", [a,shortcut], hashlib.sha256(shortcut.read_bytes()).hexdigest(), "late_receipt_set_mismatch"),
            ("wrong_usd_under_own_pin", [a,b,wrong], hashlib.sha256(wrong.read_bytes()).hexdigest(), "restatement_replay_mismatch"),
        ]
        results = {}
        for name, paths, test_pin, expected in cases:
            try:
                verify_chain(folder / "ledger.duckdb", paths, test_pin, manifests, books)
            except ValueError as error:
                if str(error) != expected:
                    raise
                results[name] = expected
            else:
                raise ValueError(f"accepted incorrect chain: {name}")
        return results


if __name__ == "__main__":
    print(json.dumps(controls(Path(sys.argv[1]), sys.argv[2]), indent=2))
