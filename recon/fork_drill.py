"""Create a competing direct successor that accounts for both approved late deliveries."""
import argparse
import json
from pathlib import Path

from .chain_drill import digest
from .cutoff_drill import BOOK, USD_BOOK
from .issuer_policy import checkpoint_sha256
from .restatement import encode, publish, restate
from .restatement_fork import inventory_pin


def sources(folder):
    manifests = {n: folder / f"{n}.parquet" for n in ("base", "late", "offset", "usd-offset")}
    return manifests, {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}


def build(folder):
    parent = folder / "original.json"
    first, sequential = (json.loads((folder / name).read_bytes()) for name in ("first.json", "second.json"))
    receipts = {r["run"]: {"sha256": r["sha256"], "received_at": r["received_at"]}
                for child in (first, sequential) for r in child["late_receipts"]}
    spec = {"period": first["period"], "request": sequential["request"], "late_receipts": receipts}
    doc = restate(folder / "ledger.duckdb", parent, digest(parent), spec, checkpoint_sha256(spec), *sources(folder))
    if doc["report"] != sequential["report"]:
        raise ValueError("combined_economic_state_mismatch")
    other = folder / "combined.json"
    publish(other, encode(doc))
    early, combined = digest(folder / "first.json"), digest(other)
    return {"parent": digest(parent), "eur_only": early, "combined": combined,
            "inventory": inventory_pin(digest(parent), [early, combined])}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    print(json.dumps(build(p.parse_args().folder), indent=2))
