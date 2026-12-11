"""Reconstruct a signed close revision from its ordered original delivery files."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from .issuer_policy import archived_decision, current_policy
from .manifest import manifest_snapshot
from .processor_statement import check_signed_statement, check_statement
from .store import apply, has_receipt_order, init, timeline


def replay(database, key, revision, manifests, *, statement=None, signed_statement=None,
           expected_statement_version=None, historical_decision=False):
    if historical_decision and signed_statement is None:
        raise ValueError("Historical decisions require a signed statement.")
    if expected_statement_version is not None and signed_statement is None:
        raise ValueError("Expected statement version requires a signed statement.")
    if statement is not None and signed_statement is not None:
        raise ValueError("Select one statement verification mode.")
    report = {"key": list(key), "revision": revision, "verified_runs": []}
    with duckdb.connect(str(database), read_only=True) as source:
        source.execute("BEGIN")
        has_history = source.execute("""SELECT count(*) FROM information_schema.tables
            WHERE table_schema='main' AND table_name='close_history'""").fetchone()[0]
        if not has_history:
            return {**report, "status": "history_unavailable"}
        order_col = "receipt_order" if has_receipt_order(source) else "NULL::BIGINT"
        approval = source.execute(f"""SELECT h.run_id,h.manifest_sha,h.state_sha,h.status,h.variance,
                   r.content_sha,epoch_us(r.completed_at),{order_col}
            FROM close_history h LEFT JOIN completed_runs r USING(run_id)
            WHERE (h.batch,h.processor,h.currency)=(?,?,?) AND h.revision=? AND h.action='sign_off'""",
            [*key, revision]).fetchone()
        if approval is None:
            return {**report, "status": "approval_unavailable"}
        trigger, digest, state, status, variance, receipt_digest, cutoff, trigger_order = approval
        report.update(trigger_run=trigger, signed_state_sha=state)
        if digest != receipt_digest or (trigger_order is None and cutoff is None):
            return {**report, "status": "trigger_receipt_unverified"}
        # Every legacy row precedes the first sequenced write. Only legacy rows
        # within the required prefix depend on the old writer's timestamps.
        receipts = source.execute(f"""WITH receipts AS (
                SELECT run_id, content_sha, epoch_us(completed_at) AS stamp, {order_col} AS seq
                FROM completed_runs)
            SELECT run_id,content_sha,stamp,seq FROM receipts
            WHERE (seq IS NULL AND (?::BIGINT IS NOT NULL OR stamp <= ? OR stamp IS NULL))
                OR seq <= ?
            ORDER BY seq NULLS FIRST, stamp, run_id""", [trigger_order, cutoff, trigger_order]).fetchall()
        legacy_times = [stamp for _, _, stamp, seq in receipts if seq is None]
        orders = [seq for _, _, _, seq in receipts if seq is not None]
        if (None in legacy_times or len(legacy_times) != len(set(legacy_times))
                or len(orders) != len(set(orders))):
            return {**report, "status": "ambiguous_receipt_order"}
        statements = source.execute("SELECT * FROM statements").fetchall()

    if statement is not None or signed_statement is not None:
        deposit = next((row[3] for row in statements if row[:3] == tuple(key)), None)
        if signed_statement is None:
            report["statement"] = check_statement(*statement, key, deposit)
        else:
            version = 1 if expected_statement_version is None else expected_statement_version
            report["statement"] = check_signed_statement(*signed_statement, key, deposit, expected_version=version)
        if report["statement"]["status"] != "contract_match":
            return {**report, "status": report["statement"]["status"]}

    if signed_statement is not None and not historical_decision:
        policy = current_policy(report["statement"])
        report["current_policy"] = policy
        if policy["key_status"] == "revoked":
            return {**report, "status": "statement_key_revoked"}

    with TemporaryDirectory() as folder:
        rebuilt = Path(folder) / "replay.duckdb"
        init(rebuilt, statements)
        for run, expected_sha, _, order in receipts:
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
            report["verified_runs"].append({"run": run, "sha256": expected_sha, "receipt_order": order})
        history = timeline(rebuilt, *key)
        report["revision_runs"] = [row["run_id"] for row in history]
        last = history[-1] if history else {}
        matches = (last.get("revision"), last.get("run_id"), last.get("state_sha"),
                   last.get("status"), last.get("variance")) == (revision, trigger, state, status, variance)
        report.update(status="verified" if matches else "state_mismatch", replayed_state_sha=last.get("state_sha"))
        if historical_decision and matches:
            return archived_decision(report)
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("batch")
    parser.add_argument("processor")
    parser.add_argument("currency")
    parser.add_argument("revision", type=int)
    parser.add_argument("--manifest", action="append", nargs=2, default=[], metavar=("RUN", "PARQUET"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--signed-statement", nargs=2, metavar=("BOOK_JSON", "ED25519_SIGNATURE_HEX"),
                      help="Verify exact document bytes with the pinned test issuer key.")
    mode.add_argument("--statement", nargs=2, metavar=("JSON_FILE", "EXPECTED_SHA256"),
                        help="Check the selected deposit against a separately pinned statement.")
    parser.add_argument("--expected-statement-version", type=int, metavar="N",
                        help="Select the expected signed book version (default: 1, archived format).")
    parser.add_argument("--historical-decision", action="store_true",
                        help="Reproduce a pinned past approval under its original policy.")
    args = parser.parse_args()
    if args.historical_decision and args.signed_statement is None:
        parser.error("--historical-decision requires --signed-statement")
    if args.expected_statement_version is not None and (args.signed_statement is None
                                                        or args.expected_statement_version < 1):
        parser.error("--expected-statement-version requires --signed-statement and a positive version")
    manifests = dict(args.manifest)
    if len(manifests) != len(args.manifest):
        parser.error("each run ID may be supplied only once")
    report = replay(args.database, (args.batch, args.processor, args.currency), args.revision, manifests,
                    statement=args.statement, signed_statement=args.signed_statement,
                    expected_statement_version=args.expected_statement_version, historical_decision=args.historical_decision)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] in {"verified", "verified_historical"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
