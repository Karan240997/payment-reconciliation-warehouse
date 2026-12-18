"""Evaluate a pinned selection-authority journal at an inclusive reporting cutoff."""
import json
from pathlib import Path

from .cutoff_report import stamp, utc
from .issuer_policy import checkpoint_sha256
from .processor_statement import unique_fields


def read_journal(path):
    return json.loads(Path(path).read_bytes(), object_pairs_hook=unique_fields)


def eligibility(journal, pin, inventory, publications, as_of, *, previous=None):
    if checkpoint_sha256(journal) != pin:
        raise ValueError("authority_pin_mismatch")
    if (not isinstance(journal, dict) or set(journal) != {"version", "inventory", "through", "decisions"}
            or type(journal["version"]) is not int or journal["version"] != 1
            or not isinstance(journal["decisions"], list)):
        raise ValueError("invalid_authority_journal")
    if journal["inventory"] != inventory:
        raise ValueError("authority_inventory_mismatch")
    horizon, cutoff = utc(journal["through"]), utc(as_of)
    if cutoff > horizon:
        raise ValueError("authority_horizon_exceeded")
    admitted, active = set(), set()
    last_at, applied = None, 0
    eligible = []
    for seq, decision in enumerate(journal["decisions"], start=1):
        if (not isinstance(decision, dict) or set(decision) != {"revision", "recorded_at", "action", "head"}
                or type(decision["revision"]) is not int or decision["revision"] != seq):
            raise ValueError("invalid_authority_revision")
        head, action, at = decision["head"], decision["action"], utc(decision["recorded_at"])
        if (last_at is not None and at <= last_at) or at > horizon:
            raise ValueError("invalid_authority_clock")
        if not isinstance(head, str) or head not in publications:
            raise ValueError("unknown_authority_head")
        if at < utc(publications[head]["through"]):
            raise ValueError("decision_before_publication")
        if action == "admit" and head not in admitted:
            admitted.add(head)
            active.add(head)
        elif action == "withdraw" and head in active:
            active.remove(head)
        else:
            raise ValueError("invalid_authority_transition")
        last_at = at
        if at <= cutoff:
            applied = seq
            eligible = sorted(active)
    continuity = {}
    if previous is not None:
        prior, prior_pin = previous
        # Validate the independently pinned predecessor including every decision.
        prior_result = eligibility(prior, prior_pin, inventory, publications, prior["through"])
        prior_horizon = utc(prior_result["complete_through"])
        if horizon <= prior_horizon:
            raise ValueError("authority_horizon_not_extended")
        prefix_length = prior_result["applied_revision"]
        if journal["decisions"][:prefix_length] != prior["decisions"]:
            raise ValueError("authority_history_changed")
        suffix = journal["decisions"][prefix_length:]
        if suffix and utc(suffix[0]["recorded_at"]) <= prior_horizon:
            raise ValueError("authority_backdated_extension")
        continuity = {"previous_authority_sha256": prior_pin, "previous_complete_through": stamp(prior_horizon),
                      "preserved_revisions": prefix_length, "appended_revisions": len(suffix)}
    return {**continuity, "authority_sha256": pin, "as_of": stamp(cutoff), "complete_through": stamp(horizon),
            "applied_revision": applied, "eligible_heads": eligible}
