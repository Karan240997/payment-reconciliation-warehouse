"""Check deposits from a pinned statement or a test issuer's signed book."""
import hashlib
import json
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

SCOPE_FIELDS = ("batch", "processor", "currency")
# Each inclusive start version selects a pinned test key until the next rotation.
TEST_ISSUER_KEYS = {
    "orbit": ((1, "10688df2105451991f6e09df430e6fbcc822c5091b33935542a59b681297c21a"),),
    "mesa": (
        (1, "6984a9384b110fc60a4031ef7f408194d6c9c93508e5e435acb071d21945f14d"),
        (2, "6b8d5d7d7a0c2ad94b3281a0dbfd0fa070b452e8981485f8a5ee4b1460fd20fc"),
    ),
}


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate statement field")
    return fields


def parse_entry(row):
    if (not isinstance(row, dict) or row.keys() != {*SCOPE_FIELDS, "deposit_minor"}
            or any(not isinstance(row[field], str) or not row[field] for field in SCOPE_FIELDS)
            or type(row["deposit_minor"]) is not int
            or not -(2**63) <= row["deposit_minor"] < 2**63):
        raise ValueError("invalid statement entry")
    return tuple(row[field] for field in SCOPE_FIELDS), row["deposit_minor"]


def compare_deposit(evidence, amount, deposit):
    evidence = {**evidence, "deposit_minor": amount}
    if deposit != amount:
        return {**evidence, "status": "statement_deposit_mismatch", "stored_deposit_minor": deposit}
    return {**evidence, "status": "contract_match"}


def check_statement(path, expected_sha, key, deposit):
    try:
        payload = Path(path).read_bytes()
    except OSError:
        return {"status": "statement_unreadable"}
    evidence = {"sha256": hashlib.sha256(payload).hexdigest()}
    if evidence["sha256"] != expected_sha:
        return {**evidence, "status": "statement_digest_mismatch"}
    try:
        scope, amount = parse_entry(json.loads(payload.decode("utf-8"), object_pairs_hook=unique_fields))
    except (ValueError, RecursionError):
        return {**evidence, "status": "invalid_statement"}
    if scope != tuple(key):
        return {**evidence, "status": "statement_scope_mismatch"}
    return compare_deposit(evidence, amount, deposit)


def check_signed_statement(path, signature_file, key, deposit, *, expected_version=1):
    issuer = key[1]
    if type(expected_version) is not int or expected_version < 1:
        raise ValueError("Expected statement version must be a positive integer")
    pin = next((pub for start, pub in reversed(TEST_ISSUER_KEYS.get(issuer, ()))
                if start <= expected_version), None)
    if pin is None:
        return {"status": "unknown_statement_issuer"}
    try:
        payload = Path(path).read_bytes()
        signature = Path(signature_file).read_bytes()
    except OSError:
        return {"status": "statement_unreadable"}
    evidence = {"sha256": hashlib.sha256(payload).hexdigest(), "expected_issuer": issuer}
    try:
        public_key = Ed25519PublicKey.from_public_bytes(bytes.fromhex(pin))
        public_key.verify(bytes.fromhex(signature.decode("ascii")), payload)
    except (InvalidSignature, ValueError):
        return {**evidence, "status": "statement_signature_invalid"}
    evidence["verified_public_key"] = pin
    try:
        book = json.loads(payload.decode("utf-8"), object_pairs_hook=unique_fields)
        required = {"issuer", "entries"} if expected_version == 1 else {"issuer", "version", "entries"}
        if (not isinstance(book, dict) or book.keys() != required
                or not isinstance(book["entries"], list) or not book["entries"]):
            raise ValueError("invalid statement book")
        if expected_version > 1:
            if type(book["version"]) is not int or book["version"] != expected_version:
                return {**evidence, "status": "statement_version_mismatch"}
            evidence["verified_statement_version"] = expected_version
        if book["issuer"] != issuer:
            return {**evidence, "status": "statement_issuer_mismatch"}
        deposits = {}
        for row in book["entries"]:
            scope, amount = parse_entry(row)
            if scope[1] != issuer:
                return {**evidence, "status": "statement_issuer_mismatch"}
            if scope in deposits:
                return {**evidence, "status": "duplicate_statement_scope"}
            deposits[scope] = amount
    except (ValueError, RecursionError):
        return {**evidence, "status": "invalid_statement"}
    evidence["entries"] = len(deposits)
    if tuple(key) not in deposits:
        return {**evidence, "status": "statement_scope_mismatch"}
    return compare_deposit(evidence, deposits[tuple(key)], deposit)
