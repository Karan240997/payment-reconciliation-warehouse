"""Exercise the public CLI against one read-only ledger and two approved publications."""
import json
from pathlib import Path
import subprocess
import sys

from recon.distinct_close_drill import EVIDENCE
from recon.fork_drill import sources

PIN = "dfd05f001a0f2e68b8c86f3f567463f0cc626133e5e6bbef5bcc111ec1ae9208"


def run(folder):
    pins = json.loads((EVIDENCE / "fork-pins.json").read_bytes())
    base = [sys.executable, "-m", "recon.restatement_fork", folder / "ledger.duckdb", folder / "original.json",
            folder / "first.json", folder / "combined.json", "--set-pin", pins["inventory"]]
    manifests, books = sources(folder)
    for name, path in manifests.items():
        base.extend(["--manifest", name, path])
    for issuer, (version, book, sig) in books.items():
        base.extend(["--book", issuer, str(version), book, sig])
    reports = []
    for head, at, eligible, revision in [
        ("eur_only", "2026-01-01T00:07:59.999999Z", ["eur_only", "combined"], 2),
        ("eur_only", "2026-01-01T00:08:00Z", [], 3),
        ("combined", "2026-01-01T00:08:00Z", ["combined"], 3),
    ]:
        result = subprocess.run([*base, "--head-pin", pins[head], "--authority", EVIDENCE / "authority-journal.json",
                                 PIN, at], capture_output=True, text=True)
        report = json.loads(result.stdout)
        if eligible:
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
    print(json.dumps(run(Path(sys.argv[1])), indent=2))
