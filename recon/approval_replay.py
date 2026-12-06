"""Reconstruct a signed close revision from its ordered original delivery files."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from .manifest import manifest_snapshot
from .store import apply, init, timeline


def replay(database, key, revision, manifests):
    report = {"key": list(key), "revision": revision, "verified_runs": []}
    with duckdb.connect(str(database), read_only=True) as source:
        source.execute("BEGIN")
        has_history = source.execute("""SELECT count(*) FROM information_schema.tables
            WHERE table_schema='main' AND table_name='close_history'""").fetchone()[0]
        if not has_history:
            return {**report, "status": "history_unavailable"}
        approval = source.execute("""SELECT h.run_id,h.manifest_sha,h.state_sha,h.status,h.variance,
                   r.content_sha,epoch_us(r.completed_at) FROM close_history h LEFT JOIN completed_runs r USING(run_id)
            WHERE (h.batch,h.processor,h.currency)=(?,?,?) AND h.revision=? AND h.action='sign_off'""",
            [*key, revision]).fetchone()
        if approval is None:
            return {**report, "status": "approval_unavailable"}
        trigger, digest, state, status, variance, receipt_digest, cutoff = approval
        report.update(trigger_run=trigger, signed_state_sha=state)
        if digest != receipt_digest or cutoff is None:
            return {**report, "status": "trigger_receipt_unverified"}
        receipts = source.execute("""SELECT run_id,content_sha,epoch_us(completed_at) FROM completed_runs
            WHERE epoch_us(completed_at) <= ? OR completed_at IS NULL ORDER BY completed_at,run_id""", [cutoff]).fetchall()
        times = [row[2] for row in receipts]
        if None in times or len(times) != len(set(times)):
            return {**report, "status": "ambiguous_receipt_order"}
        statements = source.execute("SELECT * FROM statements").fetchall()

    with TemporaryDirectory() as folder:
        rebuilt = Path(folder) / "replay.duckdb"
        init(rebuilt, statements)
        for run, expected_sha, _ in receipts:
            if run not in manifests:
                return {**report, "status": "source_not_supplied", "run": run}
            try:
                with manifest_snapshot(manifests[run]) as (snapshot, source_sha):
                    if source_sha != expected_sha:
                        return {**report, "status": "digest_mismatch", "run": run}
                    apply(rebuilt, snapshot, run)
            except OSError as error:
                return {**report, "status": "file_error", "run": run, "detail": str(error)}
            except duckdb.Error as error:
                return {**report, "status": "replay_error", "run": run, "detail": str(error)}
            report["verified_runs"].append({"run": run, "sha256": expected_sha})
        history = timeline(rebuilt, *key)
        report["revision_runs"] = [row["run_id"] for row in history]
        last = history[-1] if history else {}
        matches = (last.get("revision"), last.get("run_id"), last.get("state_sha"),
                   last.get("status"), last.get("variance")) == (revision, trigger, state, status, variance)
        return {**report, "status": "verified" if matches else "state_mismatch",
                "replayed_state_sha": last.get("state_sha")}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("batch")
    parser.add_argument("processor")
    parser.add_argument("currency")
    parser.add_argument("revision", type=int)
    parser.add_argument("--manifest", action="append", nargs=2, default=[], metavar=("RUN", "PARQUET"))
    args = parser.parse_args()
    manifests = dict(args.manifest)
    if len(manifests) != len(args.manifest):
        parser.error("each run ID may be supplied only once")
    report = replay(args.database, (args.batch, args.processor, args.currency), args.revision, manifests)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "verified" else 1


if __name__ == "__main__":
    raise SystemExit(main())
