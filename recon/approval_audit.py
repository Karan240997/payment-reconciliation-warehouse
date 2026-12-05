"""Inspect the original triggering manifest of each recorded sign-off, read-only."""
import argparse
from collections import Counter
import json
from pathlib import Path

import duckdb

from .manifest import manifest_snapshot, register_exact_integer


def inspect_file(con, source, receipt_sha):
    try:
        with manifest_snapshot(source) as (snapshot, actual_sha):
            if actual_sha != receipt_sha:
                return {"status": "digest_mismatch", "delivered_sha": actual_sha}
            rows, versions, amounts = con.execute("""
                SELECT count(*),
                    count(*) FILTER (WHERE NOT is_exact_integer(version, try_cast(version AS INTEGER))),
                    count(*) FILTER (WHERE NOT is_exact_integer(cents, try_cast(cents AS BIGINT)))
                FROM read_parquet(?)
            """, [str(snapshot)]).fetchone()
    except (OSError, duckdb.Error):
        return {"status": "source_unreadable"}
    return {"status": "invalid_integers" if versions or amounts else "exact_integers",
            "rows": rows, "invalid_versions": versions, "invalid_amounts": amounts}


def audit(database, manifests):
    """Read a consistent snapshot without creating or migrating warehouse tables."""
    with duckdb.connect(str(database), read_only=True) as con:
        exists = con.execute("""SELECT count(*) FROM information_schema.tables
            WHERE table_schema='main' AND table_name='close_history'""").fetchone()[0]
        if not exists:
            return {"history_available": False, "status_counts": {}, "approvals": []}
        approvals = con.execute("""
            SELECT h.batch,h.processor,h.currency,h.revision,h.run_id,h.manifest_sha,
                   r.content_sha
            FROM close_history h LEFT JOIN completed_runs r USING(run_id)
            WHERE h.action='sign_off'
            ORDER BY h.batch,h.processor,h.currency,h.revision
        """).fetchall()

    results = []
    inspected = {}
    with duckdb.connect() as source_reader:
        register_exact_integer(source_reader)
        for batch, processor, currency, revision, run_id, manifest_sha, receipt_sha in approvals:
            if receipt_sha is None:
                result = {"status": "no_matching_receipt"}
            elif manifest_sha != receipt_sha:
                result = {"status": "receipt_mismatch"}
            elif run_id not in manifests:
                result = {"status": "source_not_supplied"}
            else:
                if run_id not in inspected:
                    inspected[run_id] = inspect_file(source_reader, manifests[run_id], receipt_sha)
                result = inspected[run_id]
            results.append({"batch": batch, "processor": processor, "currency": currency,
                            "revision": revision, "trigger_run_id": run_id,
                            "trigger_manifest_sha": manifest_sha, **result})
    return {"history_available": True, "status_counts": dict(Counter(r["status"] for r in results)),
            "approvals": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--manifest", action="append", nargs=2, default=[], metavar=("RUN_ID", "PARQUET"))
    args = parser.parse_args()
    manifests = dict(args.manifest)
    if len(manifests) != len(args.manifest):
        parser.error("each run ID may be supplied only once")
    print(json.dumps(audit(args.database, manifests), indent=2))


if __name__ == "__main__":
    main()
