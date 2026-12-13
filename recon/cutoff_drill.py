"""Build a synthetic approval timeline using real warehouse writes at fixed test clock times."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb

from .cutoff_report import cutoff_report, read_history, stamp
from .distinct_close_drill import BOOK, SECOND
from .history import prepare_history
from .issuer_policy import checkpoint_sha256
from .mixed_currency_drill import USD, USD_BOOK
from .store import apply, init, sign_off

ORIGIN = datetime(2026, 1, 1, tzinfo=timezone.utc)
EUR_TWO = "86fb183b94b66ad26c393c9aaebbfb188723e3d3fe74739356c1fc67ab764fc1"
EUR_THREE = "18a06337a714f2353096e1a6b7d96bbc5a77efecf83835900487df21055e42d3"


def minute(number):
    return ORIGIN + timedelta(minutes=number)


def set_test_clock(database, number):
    # Only this disposable fixture uses a fixed default; production writers use the real database clock.
    with duckdb.connect(str(database)) as con:
        prepare_history(con)
        con.execute(f"ALTER TABLE close_history ALTER recorded_at SET DEFAULT TIMESTAMPTZ '{stamp(minute(number))}'")


def write_adjustments(base, offset, unbalanced):
    with duckdb.connect() as con:
        con.execute("""CREATE TEMP TABLE captures AS SELECT * FROM read_parquet(?)
                       WHERE event_id IN ('evt-000011','evt-000131') ORDER BY event_id""", [str(base)])
        con.execute("""COPY (SELECT * REPLACE(3 AS version,
                       cents + CASE event_id WHEN 'evt-000011' THEN 1 ELSE -1 END AS cents)
                       FROM captures ORDER BY event_id) TO ? (FORMAT PARQUET)""", [str(offset)])
        con.execute("""COPY (SELECT * REPLACE(4 AS version,cents+2 AS cents)
                       FROM captures WHERE event_id='evt-000011') TO ? (FORMAT PARQUET)""", [str(unbalanced)])


def build(source, output):
    scopes = [list(SECOND), list(USD)]
    books = {"mesa": (2, *BOOK), "orbit": (1, *USD_BOOK)}
    moments = sorted({minute(i) for i in range(7)} | {minute(i) - timedelta(microseconds=1) for i in (0, 4, 5, 6)})
    with TemporaryDirectory(dir=output.parent) as scratch:
        folder = Path(scratch)
        database = folder / "cutoff.duckdb"
        manifests = {run: (source if run in ("base", "late") else folder) / f"{run}.parquet"
                     for run in ("base", "late", "offset", "unbalanced")}
        write_adjustments(manifests["base"], manifests["offset"], manifests["unbalanced"])
        init(database, [(*SECOND, 3724902), (*USD, 3360135)])
        for i, run in enumerate(("base", "late")):
            set_test_clock(database, i)
            apply(database, manifests[run], run)
        for i, key in [(2, SECOND), (3, USD)]:
            set_test_clock(database, i)
            sign_off(database, *key, 2, "synthetic-finance", "Matched independent deposit")
        set_test_clock(database, 4)
        apply(database, manifests["offset"], "offset")
        set_test_clock(database, 5)
        sign_off(database, *SECOND, 3, "synthetic-finance", "Matched revised journal and unchanged deposit")
        set_test_clock(database, 6)
        apply(database, manifests["unbalanced"], "unbalanced")
        try:
            sign_off(database, *SECOND, 4, "control-review", "Should fail while variance is present")
        except ValueError as error:
            if str(error) != "only a balanced close may be signed off":
                raise
        else:
            raise ValueError("unbalanced_revision_approved")

        history = read_history(database, scopes, minute(6))
        request = {"version": 1, "scopes": scopes, "through": stamp(minute(6)),
                   "cutoffs": [stamp(t) for t in moments], "history_sha256": checkpoint_sha256(history)}
        pin = checkpoint_sha256(request)
        report = cutoff_report(database, request, pin, manifests, books)
        complete = [r for r in report["reports"] if r["status"] == "complete"]
        expected = [stamp(t) for t in (minute(3), minute(4)-timedelta(microseconds=1),
                                       minute(5), minute(6)-timedelta(microseconds=1))]
        if [r["cutoff"] for r in complete] != expected:
            raise ValueError("unexpected_cutoff_eligibility")
        for row in complete:
            if row["deposits_minor_by_currency"] != {"EUR": 3724902, "USD": 3360135}:
                raise ValueError("unexpected_currency_total")
            expected_state = EUR_TWO if row["cutoff"] < stamp(minute(4)) else EUR_THREE
            if row["scopes"][0]["state_sha256"] != expected_state:
                raise ValueError("unexpected_revision_at_cutoff")
        if report["approvals_replayed"] != 3 or any("deposits_minor_by_currency" in row for row in report["reports"] if row["status"] == "incomplete"):
            raise ValueError("incomplete_report_published")
        staged = folder / "package.zip"
        with ZipFile(staged, "w", compression=ZIP_DEFLATED, compresslevel=1) as package:
            package.writestr("request.json", json.dumps(request, indent=2) + "\n")
            package.write(database, "cutoff.duckdb")
            for path in manifests.values():
                package.write(path, path.name)
        staged.replace(output)
        return {"request_sha256": pin, "history_sha256": request["history_sha256"], "scoped_events": sum(len(h["events"]) for h in history),
                "cutoffs": len(moments), "complete": len(complete), "incomplete": len(moments)-len(complete),
                "replayed_approvals": report["approvals_replayed"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    print(json.dumps(build(args.source, args.output), indent=2))


if __name__ == "__main__":
    main()
