"""Pack and verify a complete batch of portable historical decisions."""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile, TemporaryDirectory
from zipfile import BadZipFile, ZIP_STORED, ZipFile, ZipInfo

import duckdb

from .issuer_policy import ARCHIVED_DECISIONS, checkpoint_sha256
from .processor_statement import unique_fields
from .verify_bundle import (BOOK, FORMAT, MAX_BUNDLE_BYTES, MAX_DELIVERY_BYTES, RECORD, SIGNATURE,
                            delivery_name, verify_bundle)

BATCH_FORMAT = b"reconciliation-approval-batch/1"
INDEX = "index.json"
MAX_BATCH_BYTES = 128 * 1024 * 1024
MAX_INDEX_BYTES = 65536
MAX_DOCUMENT_BYTES = 1048576


def read_json(payload):
    return json.loads(payload.decode("utf-8"), object_pairs_hook=unique_fields)


def checked_index(raw, expected):
    index = read_json(raw)
    if checkpoint_sha256(index) != expected:
        raise ValueError("batch_checkpoint_mismatch")
    if not isinstance(index, dict) or type(index.get("version")) is not int or index["version"] not in (1, 2):
        raise ValueError("invalid_batch_index")
    expected_fields = {"checkpoints", "version"}
    if index["version"] == 2:
        expected_fields.add("deposits_minor_by_currency")
        claim = index.get("deposits_minor_by_currency")
        if (not isinstance(claim, dict) or not claim or not set(claim).issubset({"EUR", "USD"})
                or any(type(amount) is not int for amount in claim.values())):
            raise ValueError("invalid_currency_totals")
    if set(index) != expected_fields:
        raise ValueError("invalid_batch_index")
    pins = index["checkpoints"]
    if (not isinstance(pins, list) or not pins or any(not isinstance(pin, str) for pin in pins)
            or pins != sorted(set(pins)) or not set(pins).issubset(ARCHIVED_DECISIONS)):
        raise ValueError("invalid_batch_index")
    return index


def validate_index(raw, expected):
    return checked_index(raw, expected)["checkpoints"]


def check_currency_totals(closes, claim):
    totals = {}
    seen_scopes = set()
    for (key, revision), (_, deposit) in closes.items():
        if key in seen_scopes:
            raise ValueError("ambiguous_close_revisions")
        seen_scopes.add(key)
        currency = key[2]
        totals[currency] = totals.get(currency, 0) + deposit
    if totals != claim:
        raise ValueError("currency_totals_mismatch")
    return dict(sorted(totals.items()))


def bounded_member(archive, member, limit):
    try:
        size = archive.getinfo(member).file_size
    except KeyError as error:
        raise ValueError("missing_batch_member") from error
    if size > limit:
        raise ValueError("member_too_large")


def check_archive(archive, format_marker):
    names = archive.namelist()
    if (archive.comment != format_marker or len(names) != len(set(names))
            or any(item.compress_type != ZIP_STORED for item in archive.infolist())):
        raise ValueError("invalid_archive_layout")
    return set(names)


def member_map(pin, record):
    """Map the original single-bundle slots to their names in the batch."""
    names = {field: f"approvals/{pin}/{field}" for field in (RECORD, BOOK, SIGNATURE)}
    for i, receipt in enumerate(record["verified_runs"]):
        names[delivery_name(i)] = f"deliveries/{receipt['sha256']}.parquet"
    return names


def copy_entry(src, src_name, dst, dst_name):
    with src.open(src_name) as input_file, dst.open(ZipInfo(dst_name), "w") as output:
        copyfileobj(input_file, output, 1024 * 1024)


def write_batch(destination, index_bytes, pins, sources):
    with ExitStack() as stack:
        approval_files = {}
        for path in sources:
            if path.stat().st_size > MAX_BUNDLE_BYTES:
                raise ValueError("source_bundle_too_large")
            source = stack.enter_context(ZipFile(path))
            names = check_archive(source, FORMAT)
            bounded_member(source, RECORD, MAX_DOCUMENT_BYTES)
            record = read_json(source.read(RECORD))
            pin = checkpoint_sha256(record)
            if pin not in pins or pin in approval_files:
                raise ValueError("batch_decision_set_mismatch")
            mapping = member_map(pin, record)
            if set(mapping) != names:
                raise ValueError("invalid_source_bundle_layout")
            approval_files[pin] = (source, mapping, record)
        if set(approval_files) != set(pins):
            raise ValueError("batch_decision_set_mismatch")
        with ZipFile(destination, "w") as batch:
            batch.comment = BATCH_FORMAT
            batch.writestr(ZipInfo(INDEX), index_bytes)
            stored_deliveries = set()
            for pin in pins:
                source, mapping, record = approval_files[pin]
                for field, limit in [(RECORD, MAX_DOCUMENT_BYTES), (BOOK, MAX_DOCUMENT_BYTES), (SIGNATURE, 1024)]:
                    bounded_member(source, field, limit)
                    copy_entry(source, field, batch, mapping[field])
                for i, row in enumerate(record["verified_runs"]):
                    slot = delivery_name(i)
                    bounded_member(source, slot, MAX_DELIVERY_BYTES)
                    # Validate even the copies which will be omitted from the output.
                    with source.open(slot) as delivery:
                        if hashlib.file_digest(delivery, "sha256").hexdigest() != row["sha256"]:
                            raise ValueError("delivery_digest_mismatch")
                    name = mapping[slot]
                    if name not in stored_deliveries:
                        copy_entry(source, slot, batch, name)
                        stored_deliveries.add(name)


def pack(output, index_file, expected, sources):
    if output.resolve() in {path.resolve() for path in [index_file, *sources]}:
        raise ValueError("output_conflicts_with_input")
    if index_file.stat().st_size > MAX_INDEX_BYTES:
        raise ValueError("index_too_large")
    index_bytes = index_file.read_bytes()
    pins = validate_index(index_bytes, expected)
    if len(sources) != len(pins):
        raise ValueError("batch_decision_set_mismatch")
    with NamedTemporaryFile(dir=output.parent, delete=False) as staged:
        temp = Path(staged.name)
    try:
        write_batch(temp, index_bytes, pins, sources)
        verify_batch(temp, expected)
        temp.replace(output)
    finally:
        temp.unlink(missing_ok=True)
    return {"status": "exported", "bytes": output.stat().st_size, "approvals": len(pins)}


def verify_batch(path, expected):
    if path.stat().st_size > MAX_BATCH_BYTES:
        raise ValueError("batch_too_large")
    with ZipFile(path) as batch, TemporaryDirectory() as scratch:
        members = check_archive(batch, BATCH_FORMAT)
        bounded_member(batch, INDEX, MAX_INDEX_BYTES)
        index = checked_index(batch.read(INDEX), expected)
        pins = index["checkpoints"]
        records = []
        required = {INDEX}
        for pin in pins:
            name = f"approvals/{pin}/{RECORD}"
            bounded_member(batch, name, MAX_DOCUMENT_BYTES)
            record = read_json(batch.read(name))
            if checkpoint_sha256(record) != pin:
                raise ValueError("decision_checkpoint_mismatch")
            mapping = member_map(pin, record)
            required.update(mapping.values())
            records.append((pin, record, mapping))
        if required != members:
            raise ValueError("batch_members_mismatch")

        decisions, deliveries, closes = [], {}, {}
        for pin, record, mapping in records:
            single = Path(scratch) / "approval.zip"
            with ZipFile(single, "w") as rebuilt:
                rebuilt.comment = FORMAT
                for slot, member in mapping.items():
                    limit = MAX_DELIVERY_BYTES if slot.endswith(".parquet") else MAX_DOCUMENT_BYTES
                    bounded_member(batch, member, 1024 if slot == SIGNATURE else limit)
                    copy_entry(batch, member, rebuilt, slot)
            result = verify_bundle(single, pin)
            decisions.append(result)
            scope = (tuple(result["key"]), result["revision"])
            financial_state = (result["state_sha256"], result["deposit_minor"])
            if closes.setdefault(scope, financial_state) != financial_state:
                raise ValueError("conflicting_close_revision")
            for receipt, source in zip(record["verified_runs"], result["deliveries"], strict=True):
                deliveries[receipt["sha256"]] = source["rows"]
        report = {"status": "verified_historical_batch", "index_sha256": expected, "approvals": len(pins),
                "distinct_close_revisions": len(closes), "delivery_references": sum(len(d["deliveries"]) for d in decisions),
                "stored_deliveries": len(deliveries), "unique_delivery_rows": sum(deliveries.values()), "decisions": decisions}
        if index["version"] == 2:
            report["deposits_minor_by_currency"] = check_currency_totals(closes, index["deposits_minor_by_currency"])
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="operation", required=True)
    exporter = modes.add_parser("pack")
    exporter.add_argument("output", type=Path)
    exporter.add_argument("--index", required=True, type=Path)
    exporter.add_argument("sources", nargs="+", type=Path)
    auditor = modes.add_parser("verify")
    auditor.add_argument("batch", type=Path)
    for mode in (exporter, auditor):
        mode.add_argument("--index-sha256", required=True, help="canonical batch index digest supplied separately")
    args = parser.parse_args()
    try:
        if args.operation == "pack":
            result = pack(args.output, args.index, args.index_sha256, args.sources)
        else:
            result = verify_batch(args.batch, args.index_sha256)
    except (ValueError, OSError, BadZipFile, duckdb.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
