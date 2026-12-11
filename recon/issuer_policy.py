"""Local synthetic trust decisions for a cryptographically verified statement book."""
import hashlib
import json

POLICY_REVISION = 2
REVOKED_KEYS = frozenset({
    ("mesa", "6984a9384b110fc60a4031ef7f408194d6c9c93508e5e435acb071d21945f14d"),
})

# SHA-256 of canonical JSON from the two policy-1 reports published at 0427529.
# Neither the statement nor an argument to the CLI can supply a checkpoint.
ARCHIVED_DECISIONS = {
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
