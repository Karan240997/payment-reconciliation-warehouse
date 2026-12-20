"""Exercise the public CLI against one read-only ledger and two approved publications."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from recon.authority import read_journal
from recon.authority_restore import receipt, restore, snapshot
from recon.authority_store import publish
from recon.distinct_close_drill import EVIDENCE
from recon.fork_drill import sources

PIN = "dfd05f001a0f2e68b8c86f3f567463f0cc626133e5e6bbef5bcc111ec1ae9208"


def run(folder, extend=False, registry=None):
    pins = json.loads((EVIDENCE / "fork-pins.json").read_bytes())
    base = [sys.executable, "-m", "recon.restatement_fork", folder / "ledger.duckdb", folder / "original.json",
            folder / "first.json", folder / "combined.json", "--set-pin", pins["inventory"]]
    manifests, books = sources(folder)
    for name, path in manifests.items():
        base.extend(["--manifest", name, path])
    for issuer, (version, book, sig) in books.items():
        base.extend(["--book", issuer, str(version), book, sig])
    reports = []
    cases = [
        ("eur_only", "2026-01-01T00:07:59.999999Z", ["eur_only", "combined"], 2),
        ("eur_only", "2026-01-01T00:08:00Z", [], 3),
        ("combined", "2026-01-01T00:08:00Z", ["combined"], 3),
    ]
    journal = EVIDENCE / "authority-journal.json"
    pin = PIN
    if extend:
        if registry is None:
            base.extend(["--previous-authority", journal, PIN])
        journal = EVIDENCE / "authority-extension.json"
        pin = "6d2fc8222a241786e36f4ee55e803cb1e3703947bcd0b8cf5b4130c3bff3055e"
        cases = [("combined", "2026-01-01T00:09:00Z", ["combined"], 3),
                 ("combined", "2026-01-01T00:10:59.999999Z", ["combined"], 3),
                 ("combined", "2026-01-01T00:11:00Z", [], 4)]
    if registry is not None:
        controls = read_journal(EVIDENCE / "fork-controls.json")
        heads = {head["sha256"]: head for head in controls["decisions"].values()}
        publish(registry, pins["inventory"], heads, read_journal(EVIDENCE / "authority-journal.json"), PIN)
        publish(registry, pins["inventory"], heads, read_journal(journal), pin, expected=PIN)
        expected_receipt = receipt(registry)
        backup = registry.with_suffix(".json")
        snapshot(registry, backup)
        registry = registry.with_suffix(".recovered.db")
        restore(backup, expected_receipt, registry)
    for head, at, eligible, revision in cases:
        source = ["--stored-authority", registry, at] if registry else ["--authority", journal, pin, at]
        result = subprocess.run([*base, "--head-pin", pins[head], *source], capture_output=True, text=True)
        report = json.loads(result.stdout)
        if eligible:
            if extend and registry is None and (report["authority"]["preserved_revisions"], report["authority"]["appended_revisions"]) != (3, 1):
                raise AssertionError(report)
            if (result.returncode or report["selected"]["sha256"] != pins[head]
                    or report["authority"]["applied_revision"] != revision
                    or report["authority"]["eligible_heads"] != sorted(pins[n] for n in eligible)
                    or report["selected"]["deposits_minor_by_currency"] != {"EUR": 3724902, "USD": 3360135}):
                raise AssertionError(report)
        elif result.returncode != 1 or report != {"status": "rejected", "reason": "head_ineligible_at_cutoff"}:
            raise AssertionError(report)
        reports.append({"head": head, "as_of": at, "result": report})
    return reports


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--extend", action="store_true")
    parser.add_argument("--registry", action="store_true", help="publish both snapshots to a disposable registry")
    args = parser.parse_args()
    with TemporaryDirectory() as temp:
        db = Path(temp) / "authority.db" if args.registry else None
        print(json.dumps(run(args.folder, extend=args.extend or args.registry, registry=db), indent=2))
