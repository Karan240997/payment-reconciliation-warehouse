"""Replay an externally pinned publication and link its successor to verified late deliveries."""
import argparse
from datetime import date
import hashlib
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb

from .cutoff_report import cutoff_report, read_history, stamp, utc
from .issuer_policy import checkpoint_sha256
from .manifest import manifest_snapshot
from .processor_statement import unique_fields


def encode(value):
    return (json.dumps(value, indent=2) + "\n").encode()


def publish(path, data):
    """Expose a complete file once; identical retries are idempotent."""
    with NamedTemporaryFile(dir=path.parent, delete=False) as f:
        staged = Path(f.name)
    try:
        staged.write_bytes(data)
        try:
            os.link(staged, path)
        except FileExistsError:
            if path.read_bytes() != data:
                raise ValueError("publication_already_exists") from None
    finally:
        staged.unlink(missing_ok=True)


def complete_report(database, request, manifests, books):
    if request["cutoffs"] != [request["through"]]:
        raise ValueError("publication_requires_one_horizon")
    result = cutoff_report(database, request, checkpoint_sha256(request), manifests, books)
    if result["reports"][0]["status"] != "complete":
        raise ValueError("publication_withheld")
    return result


def restate(database, parent_path, parent_pin, spec, spec_pin, manifests, books):
    return restate_bytes(database, parent_path.read_bytes(), parent_pin, spec, spec_pin, manifests, books)


def restate_bytes(database, raw, parent_pin, spec, spec_pin, manifests, books):
    if hashlib.sha256(raw).hexdigest() != parent_pin:
        raise ValueError("predecessor_pin_mismatch")
    if checkpoint_sha256(spec) != spec_pin:
        raise ValueError("restatement_request_pin_mismatch")
    if (not isinstance(spec, dict) or set(spec) != {"request", "period", "late_receipts"}
            or not isinstance(spec["late_receipts"], dict)
            or any(not isinstance(v, dict) or set(v) != {"sha256", "received_at"} for v in spec["late_receipts"].values())):
        raise ValueError("invalid_restatement_spec")
    parent = json.loads(raw, object_pairs_hook=unique_fields)
    before, after = parent["request"], spec["request"]
    if parent["version"] != 1 or parent["period"] != spec["period"] or before["scopes"] != after["scopes"]:
        raise ValueError("restatement_scope_mismatch")
    start, end = map(date.fromisoformat, spec["period"])
    old_at, new_at = utc(before["through"]), utc(after["through"])
    if start > end or end > old_at.date() or new_at <= old_at:
        raise ValueError("invalid_restatement_horizon")
    if complete_report(database, before, manifests, books) != parent["report"]:
        raise ValueError("predecessor_replay_mismatch")
    result = complete_report(database, after, manifests, books)

    changes = {}
    for scope in read_history(database, after["scopes"], new_at):
        for e in scope["events"]:
            if utc(e["recorded_at"]) > old_at and e["action"] == "reopen":
                changes.setdefault(e["run_id"], []).append((tuple(scope["key"]), e))
    if not changes or set(changes) != set(spec["late_receipts"]):
        raise ValueError("late_receipt_set_mismatch")

    receipts = []
    with duckdb.connect(str(database), read_only=True) as con:
        for run, expected in sorted(spec["late_receipts"].items()):
            if run not in manifests:
                raise ValueError("missing_late_delivery")
            row = con.execute("""SELECT content_sha, strftime(completed_at AT TIME ZONE 'UTC','%Y-%m-%dT%H:%M:%S.%fZ')
                                 FROM completed_runs WHERE run_id=?""", [run]).fetchone()
            if row is None or (row[0], row[1]) != (expected["sha256"], expected["received_at"]):
                raise ValueError("receipt_evidence_mismatch")
            received = utc(row[1])
            if not old_at < received <= new_at:
                raise ValueError("receipt_outside_restatement_window")
            # The warehouse writes the reopen and its receipt in the same ingest transaction.
            if any(e["manifest_sha"] != row[0] or utc(e["recorded_at"]) != received for _, e in changes[run]):
                raise ValueError("receipt_transition_mismatch")
            with manifest_snapshot(manifests[run]) as (source, digest):
                if digest != row[0]:
                    raise ValueError("late_delivery_digest_mismatch")
                groups = con.execute("""SELECT batch,processor,currency,min(effective_day),max(effective_day),count(*)
                    FROM read_parquet(?) GROUP BY ALL ORDER BY 1,2,3""", [str(source)]).fetchall()
            if not groups or any(first is None or last is None or first < start or last > end or last >= received.date()
                                 for _, _, _, first, last, _ in groups):
                raise ValueError("delivery_outside_economic_period")
            if {g[:3] for g in groups} != {key for key, _ in changes[run]}:
                raise ValueError("late_delivery_scope_mismatch")
            receipts.append({"run": run, "sha256": row[0], "received_at": row[1], "effective_from": min(g[3] for g in groups).isoformat(),
                             "effective_through": max(g[4] for g in groups).isoformat(), "rows": sum(g[5] for g in groups)})
    return {"version": 1, "period": spec["period"], "request": after, "report": result,
            "predecessor_sha256": parent_pin, "restatement_request_sha256": spec_pin, "late_receipts": receipts}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "parent", "spec", "output"):
        p.add_argument(name, type=Path)
    p.add_argument("--parent-pin", required=True)
    p.add_argument("--spec-pin", required=True)
    p.add_argument("--manifest", action="append", nargs=2, required=True)
    p.add_argument("--book", action="append", nargs=4, required=True)
    a = p.parse_args()
    try:
        manifests = dict(a.manifest)
        books = {issuer: (int(version), book, sig) for issuer, version, book, sig in a.book}
        if len(manifests) != len(a.manifest) or len(books) != len(a.book):
            raise ValueError("duplicate_source_argument")
        spec = json.loads(a.spec.read_text(), object_pairs_hook=unique_fields)
        value = restate(a.database, a.parent, a.parent_pin, spec, a.spec_pin, manifests, books)
        publish(a.output, encode(value))
    except (ValueError, OSError, KeyError, TypeError, duckdb.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps({"status": "published", "sha256": hashlib.sha256(encode(value)).hexdigest()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
