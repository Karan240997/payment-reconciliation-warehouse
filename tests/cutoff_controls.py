"""Execute real rejection controls against a prepared synthetic cutoff source package."""
import json
from pathlib import Path
from shutil import copyfile
import sys
from tempfile import TemporaryDirectory

import duckdb

from recon.cutoff_report import cutoff_report
from recon.distinct_close_drill import BOOK
from recon.issuer_policy import checkpoint_sha256
from recon.mixed_currency_drill import USD_BOOK


def controls(folder):
    request = json.loads((folder / "request.json").read_text())
    pin = checkpoint_sha256(request)
    database = folder / "cutoff.duckdb"
    manifests = {n: folder / f"{n}.parquet" for n in ("base", "late", "offset", "unbalanced")}
    books = {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}
    results = {}

    def reject(name, expected, *, db=database, req=request, expected_pin=pin, sources=manifests, statements=books):
        try:
            cutoff_report(db, req, expected_pin, sources, statements)
        except ValueError as error:
            if str(error) != expected:
                raise
            results[name] = expected
        else:
            raise ValueError(f"unexpected acceptance of {name}")

    after = request | {"cutoffs": ["2026-01-01T00:05:00Z"]}
    reject("changed_cutoff", "report_request_pin_mismatch", req=after)
    reject("missing_reopen_manifest", "financial_replay_failed: source_not_supplied", req=after,
           expected_pin=checkpoint_sha256(after), sources={k: v for k, v in manifests.items() if k != "offset"})
    reject("wrong_signing_key", "financial_replay_failed: statement_signature_invalid", req=after,
           expected_pin=checkpoint_sha256(after), statements=books | {"mesa": (2, BOOK[0], USD_BOOK[1])})
    with TemporaryDirectory() as tmp:
        changed = Path(tmp) / "copy.duckdb"
        copyfile(database, changed)
        with duckdb.connect(str(changed)) as con:
            con.execute("""UPDATE close_history SET recorded_at=recorded_at-INTERVAL 1 MICROSECOND
                WHERE batch='mesa-EUR-02' AND action='sign_off' AND revision=3""")
        reject("changed_approval_clock", "reporting_history_pin_mismatch", db=changed)
    return results


if __name__ == "__main__":
    print(json.dumps(controls(Path(sys.argv[1])), indent=2))
