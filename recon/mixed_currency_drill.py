"""Produce an independently pinned mixed-currency settlement audit on seed 173."""
import argparse
import json
from pathlib import Path

from .batch_bundle import pack
from .distinct_close_drill import BOOK, EVIDENCE, FIRST, SECOND, approve_oracle_close, close_oracle
from .export_bundle import export_bundle
from .fixture import fixture

USD = ("orbit-USD-02", "orbit", "USD")
USD_BOOK = (EVIDENCE / "statements/orbit-usd-book.json", EVIDENCE / "statements/orbit-usd-book.sig")
INDEX_PIN = "2b1450b732a119cced7fe785b4ee417b2501ca34db052074ee7d18cd8515d323"
OLD_MESA_BOOK = (EVIDENCE / "statements/mesa-book.json", EVIDENCE / "statements/mesa-book.sig")


def drill(folder):
    _, _, _, latest, _ = fixture()
    records = {FIRST: "rotated-book-replay.json", SECOND: "second-close-replay.json", USD: "usd-close-replay.json"}
    summaries, amounts = {}, {}
    used_ids = set()
    for key, record_file in records.items():
        record = json.loads((EVIDENCE / record_file).read_text())
        rows = [e for e in latest.values() if (e.batch, e.processor, e.currency) == key]
        ids = {event.event_id for event in rows}
        if used_ids & ids:
            raise ValueError("overlapping_close_ids")
        used_ids.update(ids)
        oracle = close_oracle(rows)
        if oracle["state_sha256"] != record["signed_state_sha"] or oracle["deposit_minor"] != record["statement"]["deposit_minor"]:
            raise ValueError("oracle_disagrees_with_pinned_decision")
        summaries[key[0]] = oracle
        currency = key[2]
        amounts[currency] = amounts.get(currency, 0) + oracle["deposit_minor"]

    index_path = EVIDENCE / "mixed-currency-index.json"
    if amounts != json.loads(index_path.read_text())["deposits_minor_by_currency"]:
        raise ValueError("oracle_disagrees_with_pinned_currency_claim")
    manifests = {name: folder / f"{name}.parquet" for name in ("base", "late")}
    usd_record = json.loads((EVIDENCE / records[USD]).read_text())
    approval = approve_oracle_close(folder, USD, summaries[USD[0]], usd_record, USD_BOOK, 1, manifests)
    singles = []
    for decision, book in [("signed-book-replay.json", OLD_MESA_BOOK), (records[FIRST], BOOK),
                           (records[SECOND], BOOK), (records[USD], USD_BOOK)]:
        path = folder / (Path(decision).stem + ".zip")
        export_bundle(path, EVIDENCE / decision, *book, manifests)
        singles.append(path)
    pack(folder / "mixed-currency-batch.zip", index_path, INDEX_PIN, singles)
    return {"close_oracles": summaries, "disjoint_canonical_events": len(used_ids), "attestations": len(singles),
            "deposits_minor_by_currency": amounts, "usd_approval": approval, "batch_index_sha256": INDEX_PIN}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    print(json.dumps(drill(args.folder), indent=2))


if __name__ == "__main__":
    main()
