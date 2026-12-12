"""Exercise a contradictory same-revision batch under an isolated test trust registry."""
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb

from recon.approval_replay import replay
from recon.batch_bundle import pack, verify_batch, write_batch
from recon.distinct_close_drill import BOOK, EVIDENCE, INDEX_PIN, SECOND
from recon.export_bundle import export_bundle
from recon.issuer_policy import ARCHIVED_DECISIONS, checkpoint_sha256
from recon.store import apply, init, sign_off
from recon.verify_bundle import verify_bundle


def offset_deliveries(base, original_late, changed):
    with duckdb.connect() as con:
        # Alter two captures never corrected by the original late delivery.
        con.execute("""CREATE TEMP TABLE selected AS
            SELECT b.* FROM read_parquet(?) b WHERE batch=? AND kind='capture' AND cents>1
              AND NOT EXISTS(SELECT 1 FROM read_parquet(?) later
                             WHERE later.event_id=b.event_id AND later.version>b.version)
            ORDER BY b.event_id LIMIT 2""", [str(base), SECOND[0], str(original_late)])
        ids = [row[0] for row in con.execute("SELECT event_id FROM selected ORDER BY event_id").fetchall()]
        if len(ids) != 2:
            raise ValueError("expected_two_offsetting_captures")
        con.execute("""CREATE TEMP TABLE modified_late AS
            SELECT * FROM read_parquet(?)
            UNION ALL
            SELECT * REPLACE (3 AS version, cents + CASE WHEN event_id=? THEN 1 ELSE -1 END AS cents)
            FROM selected ORDER BY event_id,version,cents
        """, [str(original_late), ids[0]])
        con.execute("COPY modified_late TO ? (FORMAT PARQUET)", [str(changed)])
        return ids


def drill(folder):
    original = json.loads((EVIDENCE / "second-close-replay.json").read_text())
    original_pin = checkpoint_sha256(original)
    genuine = verify_bundle(folder / "second-close.zip", original_pin)
    with TemporaryDirectory() as temp:
        directory = Path(temp)
        late = directory / "late.parquet"
        manifests = {"base": folder / "base.parquet", "late": late}
        ids = offset_deliveries(manifests["base"], folder / "late.parquet", late)
        database = directory / "changed.duckdb"
        init(database, [(*SECOND, genuine["deposit_minor"])])
        for label, source in manifests.items():
            apply(database, source, label)
        sign_off(database, *SECOND, 2, "control-review", "Net unchanged after two offsetting adjustments")
        changed = replay(database, SECOND, 2, manifests, signed_statement=BOOK, expected_statement_version=2)
        if changed.pop("current_policy", None) != {"revision": 2, "key_status": "active"} or changed["status"] != "verified":
            raise ValueError("alternative_failed_current_verification")
        alternative_pin = checkpoint_sha256(changed)
        if alternative_pin in ARCHIVED_DECISIONS or changed["signed_state_sha"] == genuine["state_sha256"]:
            raise ValueError("control_must_be_distinct_and_unregistered")
        decision = directory / "changed.json"
        decision.write_text(json.dumps(changed, indent=2) + "\n")
        altered_zip = directory / "changed.zip"
        other_index = {"version": 1, "checkpoints": sorted([original_pin, alternative_pin])}
        conflict_pin = checkpoint_sha256(other_index)
        # Model two approved inputs only within this process and context.
        with patch.dict(ARCHIVED_DECISIONS, {alternative_pin: 2}):
            export_bundle(altered_zip, decision, *BOOK, manifests)
            alternative = verify_bundle(altered_zip, alternative_pin)
            for field in ("key", "revision", "deposit_minor", "canonical_events_in_close"):
                if alternative[field] != genuine[field]:
                    raise ValueError(f"unexpected_control_difference_in_{field}")
            raw = directory / "conflict.zip"
            write_batch(raw, json.dumps(other_index).encode(), other_index["checkpoints"],
                        [folder / "second-close.zip", altered_zip])
            try:
                verify_batch(raw, conflict_pin)
            except ValueError as error:
                if str(error) != "conflicting_close_revision":
                    raise
            else:
                raise ValueError("batch_accepted_conflicting_close_revision")
        if alternative_pin in ARCHIVED_DECISIONS:
            raise ValueError("test_trust_leaked")
        missing_path = directory / "replacement.zip"
        missing_path.write_bytes(b"existing")
        try:
            pack(missing_path, EVIDENCE / "two-close-index.json", INDEX_PIN, [folder / "first-close.zip"] * 2)
        except ValueError as error:
            if str(error) != "batch_decision_set_mismatch":
                raise
        else:
            raise ValueError("batch_accepted_omitted_second_close")
        if missing_path.read_bytes() != b"existing":
            raise ValueError("failed_replacement_changed_previous_output")
    return {"two_close_membership_control": "batch_decision_set_mismatch",
            "same_revision_conflict": "conflicting_close_revision", "individually_verified_inputs": 2,
            "scope": list(SECOND), "revision": 2, "deposit_minor_in_each": genuine["deposit_minor"],
            "canonical_events_in_each": genuine["canonical_events_in_close"], "offset_capture_ids": ids,
            "offsets_minor": [1, -1], "original_state_sha": genuine["state_sha256"],
            "alternative_state_sha": alternative["state_sha256"], "alternative_in_shipped_registry": False}


if __name__ == "__main__":
    print(json.dumps(drill(Path(sys.argv[1])), indent=2))
