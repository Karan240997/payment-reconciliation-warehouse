"""Local synthetic trust decisions for a cryptographically verified statement book."""
import hashlib
import json

POLICY_REVISION = 2
REVOKED_KEYS = frozenset({
    ("mesa", "6984a9384b110fc60a4031ef7f408194d6c9c93508e5e435acb071d21945f14d"),
})

# Canonical report SHA-256 mapped to the policy in effect when the approval was recorded.
# Neither the statement nor an argument to the CLI can supply a checkpoint.
ARCHIVED_DECISIONS = {
    # Orbit USD batch 02 under policy 2 (docs/MIXED-CURRENCY.md).
    "171a3e9f0093b738c3cffecab52d3ecd5bdbf9bc2a7c75fe7667ae7fa3059a37": 2,
    # Batch 02: independently checked active-key approval under policy 2 (docs/TWO-CLOSES.md).
    "2bdfc4eda848aa1ab6d7b7c1d6a30e90d4b15fa4331fa6ad4ffa37c1e668cf83": 2,
    "604b330e6aa29f2bdc1e5f0930fd342d9b24db4d11661debf281826c5d965f04": 1,
    "b6fb05b802da85519b077cbc78c82707a399f3b31c577c546957353ab0296b1e": 1,
}


def current_policy(statement):
    key = statement["expected_issuer"], statement["verified_public_key"]
    return {"revision": POLICY_REVISION, "key_status": "revoked" if key in REVOKED_KEYS else "active"}


def checkpoint_sha256(report):
    encoded = json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def archived_decision(report):
    """Called only after the signed book and the reconstructed financial state agree."""
    digest = checkpoint_sha256(report)
    former_revision = ARCHIVED_DECISIONS.get(digest)
    decision = {"current_policy": current_policy(report["statement"]), "checkpoint_sha256": digest}
    if former_revision is None:
        return {**report, **decision, "status": "historical_decision_unrecorded"}
    return {**report, **decision, "historical_policy_revision": former_revision, "status": "verified_historical"}
