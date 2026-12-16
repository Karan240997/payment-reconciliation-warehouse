"""Verify an ordered publication history against an independently supplied final digest."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path

import duckdb

from .cutoff_report import utc
from .processor_statement import unique_fields
from .restatement import complete_report, encode, restate_bytes

ORIGINAL_FIELDS = {"version", "period", "request", "report"}
LINK_FIELDS = ORIGINAL_FIELDS | {"predecessor_sha256", "restatement_request_sha256", "late_receipts"}


def inspect_chain(paths, expected_head):
    return inspect_bytes((path.read_bytes() for path in paths), expected_head)


def inspect_bytes(publications, expected_head):
    snapshots = []
    seen = set()
    for raw in publications:
        digest = hashlib.sha256(raw).hexdigest()
        if digest in seen:
            raise ValueError("repeated_publication")
        seen.add(digest)
        doc = json.loads(raw, object_pairs_hook=unique_fields)
        fields = LINK_FIELDS if snapshots else ORIGINAL_FIELDS
        if not isinstance(doc, dict) or set(doc) != fields or type(doc["version"]) is not int or doc["version"] != 1:
            raise ValueError("invalid_publication_layout")
        if snapshots and doc["predecessor_sha256"] != snapshots[-1][0]:
            raise ValueError("broken_predecessor_link")
        snapshots.append((digest, raw, doc))
    if not snapshots:
        raise ValueError("empty_chain")
    if snapshots[-1][0] != expected_head:
        raise ValueError("chain_head_mismatch")
    return snapshots


def verify_chain(database, paths, expected_head, manifests, books):
    snapshots = inspect_chain(paths, expected_head)
    return verify_snapshots(database, snapshots, expected_head, manifests, books)


def verify_snapshots(database, snapshots, expected_head, manifests, books):
    original = snapshots[0][2]
    start, end = map(date.fromisoformat, original["period"])
    if start > end or end > utc(original["request"]["through"]).date():
        raise ValueError("invalid_economic_period")
    if len(snapshots) == 1:
        if complete_report(database, original["request"], manifests, books) != original["report"]:
            raise ValueError("original_replay_mismatch")
    for (previous_digest, previous_raw, _), (_, raw, current) in zip(snapshots, snapshots[1:]):
        receipts = {r["run"]: {"sha256": r["sha256"], "received_at": r["received_at"]} for r in current["late_receipts"]}
        spec = {"period": current["period"], "request": current["request"], "late_receipts": receipts}
        rebuilt = restate_bytes(database, previous_raw, previous_digest, spec, current["restatement_request_sha256"],
                                manifests, books)
        if encode(rebuilt) != raw:
            raise ValueError("restatement_replay_mismatch")
    publications = []
    for digest, _, doc in snapshots:
        report = doc["report"]["reports"][0]
        publications.append({"sha256": digest, "through": doc["request"]["through"],
                             "receipts": [r["run"] for r in doc.get("late_receipts", [])],
                             "revisions": [{"key": s["key"], "revision": s["revision"], "state_sha256": s["state_sha256"]}
                                           for s in report["scopes"]],
                             "deposits_minor_by_currency": report["deposits_minor_by_currency"]})
    return {"status": "verified", "head_sha256": expected_head, "period": original["period"],
            "links_verified": len(snapshots) - 1, "publications": publications}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("database", type=Path)
    p.add_argument("publications", type=Path, nargs="+", help="original first, pinned head last")
    p.add_argument("--head-pin", required=True)
    p.add_argument("--manifest", nargs=2, action="append", required=True)
    p.add_argument("--book", nargs=4, action="append", required=True)
    args = p.parse_args()
    try:
        manifests = dict(args.manifest)
        books = {issuer: (int(v), book, sig) for issuer, v, book, sig in args.book}
        if len(manifests) != len(args.manifest) or len(books) != len(args.book):
            raise ValueError("duplicate_source_argument")
        output = verify_chain(args.database, args.publications, args.head_pin, manifests, books)
    except (ValueError, KeyError, TypeError, OSError, duckdb.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
