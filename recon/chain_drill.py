"""Extend the previous synthetic publication twice across independent EUR and USD receipts."""
import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb

from .cutoff_drill import BOOK, USD, USD_BOOK, minute
from .cutoff_report import stamp
from .distinct_close_drill import EVIDENCE
from .issuer_policy import checkpoint_sha256
from .restatement import encode, publish, restate
from .restatement_drill import clock, request
from .store import apply, sign_off


def digest(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def build(source, output):
    with TemporaryDirectory(dir=output.parent) as scratch:
        work = Path(scratch)
        files = ["ledger.duckdb", "original.json", "spec.json", "base.parquet", "late.parquet", "offset.parquet"]
        with ZipFile(source) as archive:
            for name in files:
                with archive.open(name) as member:
                    (work / name).write_bytes(member.read())
        db, original = work / files[0], work / files[1]
        manifests = {n: work / f"{n}.parquet" for n in ("base", "late", "offset")}
        books = {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}
        old = json.loads((EVIDENCE / "restatement-proof.json").read_text())
        spec = json.loads((work / "spec.json").read_text())
        first = work / "first.json"
        publish(first, encode(restate(db, original, old["parent_sha256"], spec, old["spec_sha256"], manifests, books)))
        if digest(first) != old["successor_sha256"]:
            raise ValueError("prior_release_mismatch")
        usd_change = work / "usd-offset.parquet"
        with duckdb.connect() as con:
            con.execute("""CREATE TEMP TABLE caps AS SELECT * FROM read_parquet(?)
                WHERE batch='orbit-USD-02' AND event_id IN ('evt-000008','evt-000248')""", [str(manifests["base"])])
            con.execute("""COPY (SELECT * REPLACE(3 AS version,
                cents + CASE event_id WHEN 'evt-000008' THEN 1 ELSE -1 END AS cents)
                FROM caps ORDER BY event_id) TO ? (FORMAT PARQUET)""", [str(usd_change)])
        manifests["usd-offset"] = usd_change
        clock(db, 6)
        apply(db, usd_change, "usd-offset")
        clock(db, 7)
        sign_off(db, *USD, 3, "synthetic-finance", "Checked the later USD receipt and unchanged deposit")
        spec = {"period": spec["period"], "request": request(db, 7), "late_receipts": {
            "usd-offset": {"sha256": digest(usd_change), "received_at": stamp(minute(6))}}}
        second = work / "second.json"
        result = restate(db, first, old["successor_sha256"], spec, checkpoint_sha256(spec), manifests, books)
        if result["report"]["reports"][0]["scopes"][1]["state_sha256"] != "4f8d2920ee724a01297e22abfa8278ee75443a9b020133a17e001c13244819cb":
            raise ValueError("usd_oracle_mismatch")
        publish(second, encode(result))
        if (digest(original), digest(first)) != (old["parent_sha256"], old["successor_sha256"]):
            raise ValueError("previous_publication_changed")
        package = work / "chain.zip"
        with ZipFile(package, "w", compression=ZIP_DEFLATED, compresslevel=1) as archive:
            for path in [db, original, first, second, *manifests.values()]:
                archive.write(path, path.name)
        package.replace(output)
        return {"original_sha256": digest(original), "intermediate_sha256": digest(first), "head_sha256": digest(second)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    print(json.dumps(build(args.source, args.output), indent=2))
