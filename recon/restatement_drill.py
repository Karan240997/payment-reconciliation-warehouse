"""Create an original publication before delivering a backdated economic correction."""
import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb

from .cutoff_drill import BOOK, EUR_THREE, EUR_TWO, SECOND, USD, USD_BOOK, minute, set_test_clock, write_adjustments
from .cutoff_report import read_history, stamp
from .issuer_policy import checkpoint_sha256
from .restatement import complete_report, encode, publish, restate
from .store import apply, init, sign_off


def request(db, number):
    through = minute(number)
    scopes = [list(SECOND), list(USD)]
    return {"version": 1, "scopes": scopes, "through": stamp(through), "cutoffs": [stamp(through)],
            "history_sha256": checkpoint_sha256(read_history(db, scopes, through))}


def clock(db, n):
    set_test_clock(db, n)
    with duckdb.connect(str(db)) as con:
        con.execute(f"ALTER TABLE completed_runs ALTER completed_at SET DEFAULT TIMESTAMPTZ '{stamp(minute(n))}'")


def build(source, output):
    books = {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}
    period = ["2025-01-01", "2025-01-31"]
    with TemporaryDirectory(dir=output.parent) as scratch:
        folder = Path(scratch)
        db = folder / "ledger.duckdb"
        init(db, [(*SECOND, 3724902), (*USD, 3360135)])
        manifests = {name: source / f"{name}.parquet" for name in ("base", "late")}
        for i, (name, path) in enumerate(manifests.items()):
            clock(db, i)
            apply(db, path, name)
        for i, key in [(2, SECOND), (3, USD)]:
            clock(db, i)
            sign_off(db, *key, 2, "synthetic-finance", "Matched independent deposit")
        old_request = request(db, 3)
        old_report = complete_report(db, old_request, manifests, books)
        parent = folder / "original.json"
        publish(parent, encode({"version": 1, "period": period, "request": old_request, "report": old_report}))
        parent_pin = hashlib.sha256(parent.read_bytes()).hexdigest()
        offset = folder / "offset.parquet"
        write_adjustments(manifests["base"], offset, folder / "unused.parquet")
        manifests["offset"] = offset
        clock(db, 4)
        apply(db, offset, "offset")
        receipt = {"offset": {"sha256": hashlib.sha256(offset.read_bytes()).hexdigest(), "received_at": stamp(minute(4))}}
        gap = {"request": request(db, 4), "period": period, "late_receipts": receipt}
        try:
            restate(db, parent, parent_pin, gap, checkpoint_sha256(gap), manifests, books)
        except ValueError as error:
            if str(error) != "publication_withheld":
                raise
        else:
            raise ValueError("unsigned_restatement_published")
        clock(db, 5)
        sign_off(db, *SECOND, 3, "synthetic-finance", "Matched revised journal and unchanged deposit")
        spec = {"request": request(db, 5), "period": period, "late_receipts": receipt}
        new = restate(db, parent, parent_pin, spec, checkpoint_sha256(spec), manifests, books)
        old_rows = old_report["reports"][0]["scopes"]
        new_rows = new["report"]["reports"][0]["scopes"]
        if (old_rows[0]["state_sha256"], new_rows[0]["state_sha256"]) != (EUR_TWO, EUR_THREE) or old_rows[1] != new_rows[1]:
            raise ValueError("unexpected_restatement_states")
        if old_report["reports"][0]["deposits_minor_by_currency"] != new["report"]["reports"][0]["deposits_minor_by_currency"]:
            raise ValueError("unexpected_change_to_currency_totals")
        if hashlib.sha256(parent.read_bytes()).hexdigest() != parent_pin:
            raise ValueError("original_publication_changed")
        staged = folder / "source.zip"
        with ZipFile(staged, "w", compression=ZIP_DEFLATED, compresslevel=1) as package:
            for path in [parent, db, *manifests.values()]:
                package.write(path, path.name)
            package.writestr("spec.json", encode(spec))
        staged.replace(output)
        return {"parent_sha256": parent_pin, "spec_sha256": checkpoint_sha256(spec),
                "successor_sha256": hashlib.sha256(encode(new)).hexdigest(), "original_preserved": True,
                "unsigned_restatement": "publication_withheld", "late_receipts": new["late_receipts"]}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    print(json.dumps(build(args.source, args.output), indent=2))
