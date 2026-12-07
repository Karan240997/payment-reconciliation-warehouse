"""Replay a seeded signed close with tied receipt clocks, then remove its order evidence."""
import argparse
import json
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from .approval_replay import replay
from .store import sign_off


def run(fixtures, repeats):
    key = ("mesa-EUR-01", "mesa", "EUR")
    files = {run: fixtures / f"{run}.parquet" for run in ("base", "late")}
    with TemporaryDirectory() as folder:
        database = Path(folder) / "signed.duckdb"
        copyfile(fixtures / "primary.duckdb", database)
        sign_off(database, *key, 2, "demo", "Journal matched")
        with duckdb.connect(str(database)) as con:
            con.execute("UPDATE completed_runs SET completed_at=TIMESTAMP '2025-01-01'")
        times = []
        for _ in range(repeats):
            start = perf_counter()
            report = replay(database, key, 2, files)
            times.append(perf_counter() - start)
            if report["status"] != "verified":
                raise RuntimeError(report)
        with duckdb.connect(str(database)) as con:
            con.execute("ALTER TABLE completed_runs DROP COLUMN receipt_order")
        control = replay(database, key, 2, files)
        if control["status"] != "ambiguous_receipt_order":
            raise RuntimeError(control)
        return {"sequenced": report, "legacy_tie_status": control["status"], "replay_seconds": times}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("demo_output", type=Path)
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    print(json.dumps(run(args.demo_output, args.repeats), indent=2))
