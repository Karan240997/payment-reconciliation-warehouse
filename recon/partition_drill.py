"""Native DuckDB reference drill: resolve dirty close dates before replacement."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .__main__ import parquet
from .fixture import Event
from .store import apply, init, snapshot


DATES = dict(zip("ABCDS", ("2026-01-01", "2026-02-02", "2026-03-03",
                          "2026-04-04", "2026-02-02"), strict=True))
KEYS = dict(zip("ABCDS", (("a", "orbit", "USD"), ("b", "nova", "USD"),
                         ("c", "lumen", "USD"), ("d", "orbit", "USD"),
                         ("sibling", "orbit", "EUR")), strict=True))
DEPOSITS = dict(zip("ABCDS", (2500, 11500, 0, 700, 325), strict=True))


def event(event_id, close, cents, version=1):
    batch, processor, currency = KEYS[close]
    day = DATES[close]
    return Event(event_id, version, processor, currency, batch, day, day, "capture", cents)


def image(database):
    canonical, _, closes, _, _ = snapshot(database)
    return {
        day: {
            "canonical": sorted(row for row in canonical if row[5] == day),
            "closes": sorted(row for row in closes if row[:3] in
                             {KEYS[key] for key, date in DATES.items() if date == day}),
        } for day in sorted(set(DATES.values()))
    }


def dirty_dates(previous_events, incoming):
    """Conservative discovery over retained observations for the incoming IDs."""
    affected_ids = {row.event_id for row in incoming}
    return {row.effective_day for row in (*previous_events, *incoming)
            if row.event_id in affected_ids}


def replace_partitions(previous, rebuilt, dates):
    """Replace whole date images, including unaffected keys sharing a date."""
    if not dates <= rebuilt.keys():
        raise ValueError("replacement uses an unknown partition")
    return {**previous, **{date: rebuilt[date] for date in dates}}


def us_total(partitions):
    return sum(row[8] for part in partitions.values() for row in part["canonical"]
               if row[3] == "USD")


def close_summary(partitions):
    result = {}
    for label, key in KEYS.items():
        row = next(row for row in partitions[DATES[label]]["closes"] if row[:3] == key)
        result[label] = (row[4], row[6], row[8])
    return result


def require(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: actual={actual!r}, expected={expected!r}")


def drill(path):
    path.mkdir(parents=True, exist_ok=True)
    database = path / "source.duckdb"
    statements = [(*KEYS[key], amount) for key, amount in DEPOSITS.items()]
    init(database, statements)
    source = event("moving-capture", "A", 10_000)
    original = [source, event("stable-a", "A", 2500), event("stable-b", "B", 1500),
                event("stable-d", "D", 700), event("unrelated-eur", "S", 325)]
    move = [event(source.event_id, "B", source.cents, 2)] * 2
    conflict = [event(source.event_id, "C", source.cents, 2)]

    def ingest(run, rows):
        file = path / f"{run}.parquet"
        parquet(file, rows)
        apply(database, file, run)
        return image(database)

    # Expected numbers are independent, fixed hand-calculated fixture values,
    # not read out of or derived from the SQL results.
    v1 = ingest("original", original)
    expected_first = {"A": (12500, 10000, "variance"), "B": (1500, -10000, "variance"),
                      "C": (0, 0, "balanced"), "D": (700, 0, "balanced"), "S": (325, 0, "balanced")}
    require(close_summary(v1), expected_first, "initial full view")
    v2 = ingest("move", move)
    expected_move = {"A": (2500, 0, "balanced"), "B": (11500, 0, "balanced"),
                     "C": (0, 0, "balanced"), "D": (700, 0, "balanced"), "S": (325, 0, "balanced")}
    require(close_summary(v2), expected_move, "move full view")
    move_dates = dirty_dates(original, move)
    require(move_dates, {DATES["A"], DATES["B"]}, "move affected dates")
    stale = replace_partitions(v1, v2, {DATES["B"]})
    require(us_total(stale), 24700, "destination-only double-count counterexample")
    require(sum(row[0] == source.event_id for part in stale.values() for row in part["canonical"]),
            2, "duplicate event count")
    rebuilt_v2 = replace_partitions(v1, v2, move_dates)
    require(rebuilt_v2, v2, "move complete-image parity")
    require(us_total(rebuilt_v2), 14700, "move conserved USD")
    # Deliberate narrow-key replacement on the rewritten date drops its EUR sibling.
    missing_sibling = {**v2[DATES["B"]],
                       "canonical": [row for row in v2[DATES["B"]]["canonical"] if row[3] == "USD"]}
    require(any(row[3] == "EUR" for row in rebuilt_v2[DATES["B"]]["canonical"]),
            True, "complete replacement preserves same-date EUR sibling")
    require(missing_sibling == rebuilt_v2[DATES["B"]], False, "USD-only image loses a row")

    v3 = ingest("conflict", conflict)
    expected_conflict = {"A": (12500, 10000, "quarantine"), "B": (1500, -10000, "quarantine"),
                         "C": (0, 0, "quarantine"), "D": (700, 0, "balanced"), "S": (325, 0, "balanced")}
    require(close_summary(v3), expected_conflict, "conflict full view")
    conflict_dates = dirty_dates(original + move, conflict)
    require(conflict_dates, {DATES["A"], DATES["B"], DATES["C"]}, "conflict affected dates")
    rebuilt_v3 = replace_partitions(rebuilt_v2, v3, conflict_dates)
    require(rebuilt_v3, v3, "conflict complete-image parity")
    require(rebuilt_v3[DATES["D"]], v1[DATES["D"]], "unrelated date unchanged")
    require(us_total(v3), 14700, "conflict conserved USD")
    return {"move_dates": sorted(move_dates), "conflict_dates": sorted(conflict_dates),
            "correct_usd_minor_units": us_total(v3), "destination_only_usd_minor_units": us_total(stale),
            "move_closes": close_summary(v2), "conflict_closes": close_summary(v3),
            "scope": "native DuckDB SQL and in-memory replacement; not cloud DML or performance"}


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        print(json.dumps(drill(Path(directory)), indent=2))
