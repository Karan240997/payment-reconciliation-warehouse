"""Approve a second seed-173 close against the signed book and independent generator oracle."""
import argparse
import hashlib
import json
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

from .approval_replay import replay
from .batch_bundle import pack
from .export_bundle import export_bundle
from .fixture import fixture
from .issuer_policy import checkpoint_sha256, current_policy
from .processor_statement import check_signed_statement
from .store import sign_off, timeline

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence"
FIRST = ("mesa-EUR-01", "mesa", "EUR")
SECOND = ("mesa-EUR-02", "mesa", "EUR")
INDEX_PIN = "1d6bb1e1ec20db8ab71f60fb4507a8a3dfb342c898d39f77f9315bbc38f47513"
BOOK = (EVIDENCE / "statements/mesa-book-v2.json", EVIDENCE / "statements/mesa-book-v2.sig")


def compact(value):
    return json.dumps(value, separators=(",", ":"))


def close_oracle(rows):
    """Independent of DuckDB: reconstruct the documented fingerprint from the generator's winning events."""
    totals = {kind: {"events": 0, "minor_units": 0} for kind in ("capture", "refund", "fee")}
    members = []
    for e in sorted(rows, key=lambda event: event.event_id):
        totals[e.kind]["events"] += 1
        totals[e.kind]["minor_units"] += e.cents
        members.append(compact(dict(id=e.event_id, v=e.version, d=e.effective_day, available=e.ingested_day,
                                    k=e.kind, a=e.cents, s="canonical")))
    deposit = totals["capture"]["minor_units"] - totals["refund"]["minor_units"] - totals["fee"]["minor_units"]
    member_sha = hashlib.sha256("\n".join(members).encode()).hexdigest()
    state = compact(dict(members=member_sha, deposit=deposit, status="balanced"))
    return {"events": len(rows), "by_kind": totals, "deposit_minor": deposit,
            "state_sha256": hashlib.sha256(state.encode()).hexdigest()}


def approve_oracle_close(folder, key, oracle, record, book, version, manifests):
    verified = check_signed_statement(*book, key, oracle["deposit_minor"], expected_version=version)
    if (verified != record["statement"] or current_policy(verified)["key_status"] != "active"
            or oracle["state_sha256"] != record["signed_state_sha"]):
        raise ValueError("oracle_or_statement_disagrees")
    with TemporaryDirectory() as scratch:
        database = Path(scratch) / "review.duckdb"
        copyfile(folder / "primary.duckdb", database)
        before = timeline(database, *key)[-1]
        if (before["state_sha"], before["status"], before["variance"], before["revision"]) != (
                oracle["state_sha256"], "balanced", 0, 2):
            raise ValueError("close_not_ready")
        reviewer, reason = "synthetic-finance-review", "Signed deposit and independent journal oracle agree"
        if not sign_off(database, *key, 2, reviewer, reason):
            raise ValueError("expected_new_signoff")
        after = timeline(database, *key)[-1]
        if (after["action"], after["revision"], after["state_sha"], after["reviewer"], after["reason"]) != (
                "sign_off", 2, before["state_sha"], reviewer, reason):
            raise ValueError("approval_history_mismatch")
        current = replay(database, key, 2, manifests, signed_statement=book, expected_statement_version=version)
        # The canonical archive format excludes the separately reported current policy.
        if current.pop("current_policy", None) != {"revision": 2, "key_status": "active"} or current != record:
            raise ValueError("approval_checkpoint_mismatch")
        historical = replay(database, key, 2, manifests, signed_statement=book,
                            expected_statement_version=version, historical_decision=True)
        if historical["status"] != "verified_historical" or historical["historical_policy_revision"] != 2:
            raise ValueError("historical_replay_failed")
    return {"checkpoint_sha256": checkpoint_sha256(current), "policy_revision": 2,
            "revision": after["revision"], "reviewer": after["reviewer"], "reason": after["reason"]}


def drill(folder):
    _, _, _, winners, _ = fixture()
    summaries = {}
    previous_ids = set()
    records = [json.loads((EVIDENCE / name).read_text())
               for name in ("rotated-book-replay.json", "second-close-replay.json")]
    for key, record in zip((FIRST, SECOND), records, strict=True):
        rows = [e for e in winners.values() if (e.batch, e.processor, e.currency) == key]
        ids = {e.event_id for e in rows}
        if previous_ids & ids:
            raise ValueError("close_event_sets_overlap")
        previous_ids.update(ids)
        oracle = close_oracle(rows)
        verified = check_signed_statement(*BOOK, key, oracle["deposit_minor"], expected_version=2)
        if (verified != record["statement"] or current_policy(verified)["key_status"] != "active"
                or oracle["state_sha256"] != record["signed_state_sha"]):
            raise ValueError("oracle_or_statement_disagrees")
        summaries[key[0]] = oracle

    manifests = {name: folder / f"{name}.parquet" for name in ("base", "late")}
    approval = approve_oracle_close(folder, SECOND, summaries[SECOND[0]], records[1], BOOK, 2, manifests)
    for decision, output in [("rotated-book-replay.json", "first-close.zip"), ("second-close-replay.json", "second-close.zip")]:
        export_bundle(folder / output, EVIDENCE / decision, *BOOK, manifests)
    pack(folder / "two-close-batch.zip", EVIDENCE / "two-close-index.json", INDEX_PIN,
         [folder / "first-close.zip", folder / "second-close.zip"])
    return {"close_oracles": summaries, "unique_canonical_events": len(previous_ids),
            "combined_deposit_eur_minor": sum(x["deposit_minor"] for x in summaries.values()),
            "second_approval": approval,
            "batch_index_sha256": INDEX_PIN}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path, help="prepared seed-173 demo directory")
    args = parser.parse_args()
    print(json.dumps(drill(args.folder), indent=2))


if __name__ == "__main__":
    main()
