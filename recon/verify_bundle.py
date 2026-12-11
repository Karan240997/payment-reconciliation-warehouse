"""Verify a portable historical close without accessing an issuer database."""
import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZIP_STORED, ZipFile

import duckdb

from .issuer_policy import ARCHIVED_DECISIONS, checkpoint_sha256, current_policy
from .processor_statement import check_signed_statement, unique_fields
from .store import apply, init, timeline

FORMAT = b"reconciliation-close-audit/1"
RECORD = "decision.json"
BOOK = "statement.json"
SIGNATURE = "statement.sig"
MAX_BUNDLE_BYTES = 64 * 1024 * 1024
MAX_DELIVERY_BYTES = 32 * 1024 * 1024


def delivery_name(index):
    return f"delivery-{index:04d}.parquet"


def copy_member(archive, name, target):
    digest = hashlib.sha256()
    with archive.open(name) as source, target.open("xb") as destination:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
            destination.write(chunk)
    return digest.hexdigest()


def verify_bundle(path, expected_checkpoint):
    if Path(path).stat().st_size > MAX_BUNDLE_BYTES:
        raise ValueError("bundle_too_large")
    with ZipFile(path, "r") as archive, TemporaryDirectory() as scratch:
        names = archive.namelist()
        if (archive.comment != FORMAT or len(names) != len(set(names)) or RECORD not in names
                or any(item.compress_type != ZIP_STORED for item in archive.infolist())):
            raise ValueError("invalid_bundle_layout")
        if archive.getinfo(RECORD).file_size > 1_048_576:
            raise ValueError("decision_too_large")
        record = json.loads(archive.read(RECORD).decode("utf-8"), object_pairs_hook=unique_fields)
        digest = checkpoint_sha256(record)
        if digest != expected_checkpoint:
            raise ValueError("checkpoint_mismatch")
        if digest not in ARCHIVED_DECISIONS:
            raise ValueError("unrecorded_checkpoint")

        runs = record["verified_runs"]
        deliveries = [delivery_name(index) for index in range(len(runs))]
        if set(names) != {RECORD, BOOK, SIGNATURE, *deliveries}:
            raise ValueError("invalid_bundle_layout")
        if any(archive.getinfo(member).file_size > MAX_DELIVERY_BYTES for member in deliveries):
            raise ValueError("delivery_too_large")
        folder = Path(scratch)
        book, signature = folder / BOOK, folder / SIGNATURE
        if archive.getinfo(BOOK).file_size > 1_048_576 or archive.getinfo(SIGNATURE).file_size > 1024:
            raise ValueError("statement_too_large")
        copy_member(archive, BOOK, book)
        copy_member(archive, SIGNATURE, signature)
        statement = record["statement"]
        key, deposit = record["key"], statement["deposit_minor"]
        checked = check_signed_statement(book, signature, key, deposit,
                                         expected_version=statement.get("verified_statement_version", 1))
        if checked != statement:
            raise ValueError("statement_evidence_mismatch")

        database = folder / "rebuilt.duckdb"
        init(database, [(*key, deposit)])
        sources = []
        for member, receipt in zip(deliveries, runs, strict=True):
            parquet = folder / member
            if copy_member(archive, member, parquet) != receipt["sha256"]:
                raise ValueError("delivery_digest_mismatch")
            apply(database, parquet, receipt["run"])
            with duckdb.connect(str(database), read_only=True) as con:
                count = con.execute("SELECT count(*) FROM read_parquet(?)", [str(parquet)]).fetchone()[0]
            sources.append({"run": receipt["run"], "rows": count})
            parquet.unlink()
        with duckdb.connect(str(database), read_only=True) as con:
            actual = con.execute("SELECT run_id, content_sha, receipt_order FROM completed_runs ORDER BY receipt_order").fetchall()
            events = con.execute("SELECT count(*) FROM canonical WHERE (batch,processor,currency)=(?,?,?)", key).fetchone()[0]
        if actual != [(row["run"], row["sha256"], row["receipt_order"]) for row in runs]:
            raise ValueError("receipt_history_mismatch")
        history = timeline(database, *key)
        final = history[-1] if history else {}
        if ([row["run_id"] for row in history] != record["revision_runs"]
                or final.get("revision") != record["revision"] or final.get("run_id") != record["trigger_run"]
                or final.get("state_sha") != record["signed_state_sha"] or final.get("state_sha") != record["replayed_state_sha"]
                or final.get("status") != "balanced" or final.get("variance") != 0):
            raise ValueError("financial_history_mismatch")
        return {"status": "verified_historical", "checkpoint_sha256": digest, "key": key,
                "revision": final["revision"], "state_sha256": final["state_sha"], "deposit_minor": deposit,
                "canonical_events_in_close": events, "deliveries": sources,
                "historical_policy_revision": ARCHIVED_DECISIONS[digest], "current_policy": current_policy(checked)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--checkpoint", required=True, help="canonical decision SHA-256 from an independent channel")
    args = parser.parse_args()
    try:
        result = verify_bundle(args.bundle, args.checkpoint)
    except (ValueError, OSError, BadZipFile, duckdb.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
