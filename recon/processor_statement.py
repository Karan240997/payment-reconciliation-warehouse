"""Validate the bytes and deposit of one independently retained settlement statement."""
import hashlib
import json
from pathlib import Path


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate statement field")
    return fields


def check_statement(path, expected_sha, key, deposit):
    try:
        payload = Path(path).read_bytes()
    except OSError:
        return {"status": "statement_unreadable"}

    digest = hashlib.sha256(payload).hexdigest()
    evidence = {"sha256": digest}
    if digest != expected_sha:
        return {**evidence, "status": "statement_digest_mismatch"}
    try:
        row = json.loads(payload.decode("utf-8"), object_pairs_hook=unique_fields)
    except (ValueError, RecursionError):
        return {**evidence, "status": "invalid_statement"}

    fields = ("batch", "processor", "currency")
    if (not isinstance(row, dict) or row.keys() != {*fields, "deposit_minor"}
            or any(not isinstance(row[field], str) or not row[field] for field in fields)
            or type(row["deposit_minor"]) is not int
            or not -(2**63) <= row["deposit_minor"] < 2**63):
        return {**evidence, "status": "invalid_statement"}
    if tuple(row[field] for field in fields) != tuple(key):
        return {**evidence, "status": "statement_scope_mismatch"}
    evidence["deposit_minor"] = row["deposit_minor"]
    if deposit != row["deposit_minor"]:
        return {**evidence, "status": "statement_deposit_mismatch", "stored_deposit_minor": deposit}
    return {**evidence, "status": "contract_match"}
