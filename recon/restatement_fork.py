"""Replay competing direct successors to one original publication and select a pinned head."""
import argparse
import hashlib
import json
import sqlite3
from pathlib import Path

import duckdb

from .authority import eligibility, read_journal
from .authority_store import current
from .issuer_policy import checkpoint_sha256
from .restatement_chain import inspect_bytes, verify_snapshots


def inventory_pin(parent_digest, heads):
    return checkpoint_sha256({"version": 1, "parent_sha256": parent_digest,
                              "successors": sorted(heads)})


def select(database, parent, candidates, set_pin, selected, manifests, books, *, authority=None, previous=None):
    # The complete inventory commits both the root and its immediate successors.
    root_raw = parent.read_bytes()
    root_digest = hashlib.sha256(root_raw).hexdigest()
    branches = {}
    for path in candidates:
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        if digest in branches:
            raise ValueError("duplicate_successor")
        branches[digest] = raw
    if inventory_pin(root_digest, branches) != set_pin:
        raise ValueError("successor_set_mismatch")
    if len(branches) < 2:
        raise ValueError("requires_competing_successors")
    if selected is None:
        raise ValueError("ambiguous_successor")
    if selected not in branches:
        raise ValueError("unknown_successor")
    heads = {}
    for digest, raw in sorted(branches.items()):
        snapshots = inspect_bytes([root_raw, raw], digest)
        report = verify_snapshots(database, snapshots, digest, manifests, books)
        heads[digest] = report["publications"][-1]
    result = {"status": "verified", "parent_sha256": root_digest, "successor_set_sha256": set_pin,
              "verified_heads": list(heads), "selected": heads[selected]}
    if previous is not None and authority is None:
        raise ValueError("previous_authority_requires_current")
    if authority is not None:
        journal, pin, as_of = authority
        decision = eligibility(journal, pin, set_pin, heads, as_of, previous=previous)
        if selected not in decision["eligible_heads"]:
            raise ValueError("head_ineligible_at_cutoff")
        result["authority"] = decision
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("parent", type=Path)
    parser.add_argument("candidates", nargs="+", type=Path)
    parser.add_argument("--set-pin", required=True)
    parser.add_argument("--head-pin")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--stored-authority", nargs=2, metavar=("DATABASE", "AS_OF"),
                        help="read the committed authority for this verified inventory")
    source.add_argument("--authority", nargs=3, metavar=("JOURNAL", "SHA256", "AS_OF"),
                        help="require the selected publication to be eligible at this cutoff")
    parser.add_argument("--previous-authority", nargs=2, metavar=("JOURNAL", "SHA256"),
                        help="verify that the current journal extends this pinned predecessor")
    parser.add_argument("--manifest", nargs=2, action="append", required=True)
    parser.add_argument("--book", nargs=4, action="append", required=True)
    args = parser.parse_args()
    try:
        manifests = dict(args.manifest)
        books = {i: (int(v), path, sig) for i, v, path, sig in args.book}
        if len(manifests) != len(args.manifest) or len(books) != len(args.book):
            raise ValueError("duplicate_source_argument")
        authority = None
        if args.authority:
            path, pin, as_of = args.authority
            authority = (read_journal(path), pin, as_of)
        if args.stored_authority:
            path, as_of = args.stored_authority
            authority = (*current(path, args.set_pin), as_of)
        previous = None
        if args.previous_authority:
            path, pin = args.previous_authority
            previous = (read_journal(path), pin)
        result = select(args.database, args.parent, args.candidates, args.set_pin, args.head_pin, manifests, books,
                        authority=authority, previous=previous)
    except (ValueError, KeyError, TypeError, OSError, duckdb.Error, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
