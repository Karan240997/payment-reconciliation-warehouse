"""Reconstruct settlement approval eligibility at inclusive, externally pinned UTC cutoffs."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re

import duckdb

from .approval_replay import replay
from .issuer_policy import checkpoint_sha256
from .processor_statement import unique_fields


def utc(value):
    if not isinstance(value, str):
        raise ValueError("invalid_reporting_time")
    if re.search(r"[.,]\d{7}", value):
        raise ValueError("cutoff_precision_exceeds_microseconds")
    instant = datetime.fromisoformat(value)
    if instant.tzinfo is None:
        raise ValueError("timezone_required")
    return instant.astimezone(timezone.utc)


def stamp(instant):
    return instant.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def validate_scopes(scopes):
    if not isinstance(scopes, list) or not scopes:
        raise ValueError("invalid_scope_set")
    if any(not isinstance(s, list) or len(s) != 3 or not all(isinstance(x, str) and x for x in s) for s in scopes):
        raise ValueError("invalid_scope_set")
    if len({tuple(s) for s in scopes}) != len(scopes):
        raise ValueError("duplicate_reporting_scope")


def read_history(database, scopes, through):
    validate_scopes(scopes)
    result = []
    with duckdb.connect(str(database), read_only=True) as con:
        con.execute("BEGIN")
        for key in sorted(scopes):
            query = con.execute("""SELECT epoch_us(recorded_at) AS recorded_us,revision,prior_revision,action,status,variance,state_sha,
                       run_id,manifest_sha,reviewer,reason FROM close_history WHERE (batch,processor,currency)=(?,?,?)
                       ORDER BY revision,(action='sign_off')""", key)
            fields = [d[0] for d in query.description]
            events = []
            previous_time = None
            for row in query.fetchall():
                event = dict(zip(fields, row, strict=True))
                micros = event.pop("recorded_us")
                if micros is None or (previous_time is not None and micros <= previous_time):
                    raise ValueError("ambiguous_history_clock")
                previous_time = micros
                at = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)
                if at <= through:
                    event["recorded_at"] = stamp(at)
                    events.append(event)
            validate_events(events)
            result.append({"key": key, "events": events})
    return result


def validate_events(events):
    revision = 0
    prior = None
    for event in events:
        if event["action"] == "sign_off":
            same = ("revision", "prior_revision", "status", "variance", "state_sha", "run_id", "manifest_sha")
            if (prior is None or prior["action"] == "sign_off" or event["status"] != "balanced" or event["variance"] != 0
                    or not event["reviewer"].strip() or not event["reason"].strip()
                    or any(event[field] != prior[field] for field in same)):
                raise ValueError("inconsistent_approval")
        else:
            if (event["action"] != ("close" if revision == 0 else "reopen") or event["revision"] != revision + 1
                    or event["prior_revision"] != (revision or None)):
                raise ValueError("inconsistent_revision_history")
            revision = event["revision"]
        prior = event


def cutoff_report(database, request, pin, manifests, books):
    if checkpoint_sha256(request) != pin:
        raise ValueError("report_request_pin_mismatch")
    if (not isinstance(request, dict) or set(request) != {"version", "scopes", "cutoffs", "through", "history_sha256"}
            or type(request["version"]) is not int or request["version"] != 1 or not isinstance(request["cutoffs"], list)):
        raise ValueError("invalid_reporting_request")
    through = utc(request["through"])
    cutoffs = [utc(value) for value in request["cutoffs"]]
    if not cutoffs or cutoffs != sorted(set(cutoffs)) or cutoffs[-1] > through:
        raise ValueError("invalid_reporting_cutoffs")
    history = read_history(database, request["scopes"], through)
    if checkpoint_sha256(history) != request["history_sha256"]:
        raise ValueError("reporting_history_pin_mismatch")

    approvals = {}
    reports = []
    for at in cutoffs:
        when = stamp(at)
        rows, totals = [], {}
        for scope in history:
            key = tuple(scope["key"])
            event = next((e for e in reversed(scope["events"]) if e["recorded_at"] <= when), None)
            if event is None:
                rows.append({"key": list(key), "eligibility": "not_yet_recorded"})
                continue
            row = {"key": list(key), "revision": event["revision"], "state_sha256": event["state_sha"]}
            if event["action"] != "sign_off":
                rows.append({**row, "eligibility": "unsigned", "close_status": event["status"], "variance": event["variance"]})
                continue
            identity = key, event["revision"]
            if identity not in approvals:
                if key[1] not in books:
                    raise ValueError("issuer_statement_required")
                version, book, signature = books[key[1]]
                proof = replay(database, key, event["revision"], manifests, signed_statement=(book, signature),
                               expected_statement_version=version)
                if proof["status"] != "verified":
                    raise ValueError(f"financial_replay_failed: {proof['status']}")
                if (proof["replayed_state_sha"] != event["state_sha"] or proof["trigger_run"] != event["run_id"]
                        or not any(r["run"] == event["run_id"] and r["sha256"] == event["manifest_sha"]
                                   for r in proof["verified_runs"])):
                    raise ValueError("approval_evidence_mismatch")
                approvals[identity] = {"deposit_minor": proof["statement"]["deposit_minor"], "proof_sha256": checkpoint_sha256(proof)}
            verified = approvals[identity]
            rows.append({**row, "eligibility": "approved", **verified})
            totals[key[2]] = totals.get(key[2], 0) + verified["deposit_minor"]
        complete = all(r["eligibility"] == "approved" for r in rows)
        entry = {"cutoff": when, "status": "complete" if complete else "incomplete", "scopes": rows}
        if complete:
            entry["deposits_minor_by_currency"] = dict(sorted(totals.items()))
        reports.append(entry)
    return {"request_sha256": pin, "history_sha256": request["history_sha256"],
            "approvals_replayed": len(approvals), "reports": reports}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    snapshot = commands.add_parser("history", help="inspect the complete scoped history before independently pinning it")
    snapshot.add_argument("database", type=Path)
    snapshot.add_argument("--through", required=True)
    snapshot.add_argument("--scope", action="append", nargs=3, required=True)
    report = commands.add_parser("verify")
    report.add_argument("database", type=Path)
    report.add_argument("request", type=Path)
    report.add_argument("--pin", required=True)
    report.add_argument("--manifest", action="append", nargs=2, default=[])
    report.add_argument("--book", action="append", nargs=4, default=[], metavar=("ISSUER", "VERSION", "JSON", "SIG"))
    args = parser.parse_args()
    try:
        if args.command == "history":
            history = read_history(args.database, args.scope, utc(args.through))
            output = {"history_sha256": checkpoint_sha256(history), "history": history}
        else:
            request = json.loads(args.request.read_text(), object_pairs_hook=unique_fields)
            manifests = dict(args.manifest)
            books = {issuer: (int(version), book, signature) for issuer, version, book, signature in args.book}
            if len(manifests) != len(args.manifest) or len(books) != len(args.book):
                raise ValueError("duplicate_source_argument")
            output = cutoff_report(args.database, request, args.pin, manifests, books)
    except (ValueError, OSError, duckdb.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 1
    print(json.dumps(output, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
