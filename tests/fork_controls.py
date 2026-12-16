"""Exercise fork choices and reject incomplete inventories or invalid sibling evidence."""
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from recon.chain_drill import digest
from recon.distinct_close_drill import EVIDENCE
from recon.fork_drill import sources
from recon.restatement import encode
from recon.restatement_fork import inventory_pin, select


def run(folder):
    pins = json.loads((EVIDENCE / "fork-pins.json").read_bytes())
    parent, first, combined = (folder / f"{n}.json" for n in ("original", "first", "combined"))
    heads = [first, combined]
    db = folder / "ledger.duckdb"
    evidence = sources(folder)
    decisions = {}
    for name, order in [("eur_only", heads), ("combined", heads[::-1])]:
        result = select(db, parent, order, pins["inventory"], pins[name], *evidence)
        selected = result["selected"]
        expected = [3, 2] if name == "eur_only" else [3, 3]
        if ([r["revision"] for r in selected["revisions"]] != expected
                or selected["sha256"] != pins[name]
                or selected["deposits_minor_by_currency"] != {"EUR": 3724902, "USD": 3360135}
                or result["verified_heads"] != sorted([pins["eur_only"], pins["combined"]])):
            raise AssertionError(f"incorrect {name} selection")
        decisions[name] = selected
    with TemporaryDirectory() as tmp:
        wrong = Path(tmp) / "wrong.json"
        doc = json.loads(combined.read_bytes())
        doc["report"]["reports"][0]["deposits_minor_by_currency"]["USD"] += 1
        wrong.write_bytes(encode(doc))
        grandchild = folder / "second.json"
        cases = [
            ("absent_choice", heads, pins["inventory"], None, "ambiguous_successor"),
            ("unknown_choice", heads, pins["inventory"], pins["parent"], "unknown_successor"),
            ("omitted_sibling", [first], pins["inventory"], pins["eur_only"], "successor_set_mismatch"),
            ("duplicate_sibling", [*heads, first], pins["inventory"], pins["eur_only"], "duplicate_successor"),
            ("sequential_not_sibling", [first, grandchild], inventory_pin(pins["parent"], [digest(first), digest(grandchild)]),
             pins["eur_only"], "broken_predecessor_link"),
            ("altered_unselected_sibling", [first, wrong], inventory_pin(pins["parent"], [digest(first), digest(wrong)]),
             pins["eur_only"], "restatement_replay_mismatch"),
        ]
        rejected = {}
        for name, supplied, inventory, selected, reason in cases:
            try:
                select(db, parent, supplied, inventory, selected, *evidence)
            except ValueError as error:
                if str(error) != reason:
                    raise
                rejected[name] = reason
            else:
                raise AssertionError(f"accepted {name}")
    return {"decisions": decisions, "rejections": rejected}


if __name__ == "__main__":
    print(json.dumps(run(Path(sys.argv[1])), indent=2))
