"""Run local full-row parity and export a self-contained native GoogleSQL check."""

import argparse
from collections import Counter
from datetime import date
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import sqlglot
from sqlglot import ErrorLevel
from .__main__ import parquet
from .fixture import fixture as large_fixture, payload
from .parity_fixture import fixture as correction_fixture, CONFLICT, OFFSET, S
from .store import apply, init, snapshot

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = {
    "canonical": "event_id STRING,version INT64,processor STRING,currency STRING,batch STRING,effective_day DATE,ingested_day DATE,kind STRING,cents INT64",
    "contested": "event_id STRING,version INT64,variants INT64",
    "closes": "batch STRING,processor STRING,currency STRING,events INT64,net INT64,deposit INT64,variance INT64,late_days INT64,status STRING",
    "statements": "batch STRING,processor STRING,currency STRING,deposit INT64",
}
RESULTS = ("canonical", "contested", "closes")
DERIVED = ("observed", "contested", "canonical", "closes")


def sql_sources():
    return {name: (ROOT / "sql" / "bigquery" / f"{name}.sql").read_text().strip() for name in DERIVED}


def compare_rows(expected, actual, label):
    """Compare signed nullable values and row multiplicity; never infer equality from sums."""

    def rows(values):
        return Counter(
            tuple(col.isoformat() if isinstance(col, date) else col for col in row) for row in values
        )

    reference, candidate = rows(expected), rows(actual)
    if reference != candidate:
        missing = list((reference - candidate).items())[:2]
        extra = list((candidate - reference).items())[:2]
        raise ValueError(f"{label}: missing {missing}, extra {extra}")


def derive(con, sources):
    for table, query in sources.items():
        (translated,) = sqlglot.transpile(
            query, read="bigquery", write="duckdb", unsupported_level=ErrorLevel.RAISE
        )
        con.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS {translated}")
    return {name: con.execute(f"SELECT * FROM {name}").fetchall() for name in RESULTS}


def read_native(path):
    events, conflicts, closes, _, digest = snapshot(path)
    return {"canonical": events, "contested": conflicts, "closes": closes}, digest


def load_fixture(con, filenames, statements):
    con.execute(
        "CREATE OR REPLACE TEMP TABLE deliveries AS SELECT * FROM read_parquet(?)",
        [list(map(str, filenames))],
    )
    con.execute(
        "CREATE OR REPLACE TEMP TABLE statements(batch VARCHAR,processor VARCHAR,currency VARCHAR,deposit BIGINT)"
    )
    con.executemany("INSERT INTO statements VALUES (?,?,?,?)", statements)


def assert_control(name, expected, faulty):
    try:
        compare_rows(expected, faulty, name)
    except ValueError:
        return name
    raise AssertionError(f"drift comparator missed {name}")


def correction_proof(directory, sources):
    stages, statements, truth = correction_fixture()
    native = directory / "corrected.duckdb"
    init(native, statements)
    files, results = [], {}
    with duckdb.connect() as con:
        for name, rows in stages:
            file = directory / f"{name}.parquet"
            parquet(file, rows)
            files.append(file)
            apply(native, file, name)
            native_state, _ = read_native(native)
            load_fixture(con, files, statements)
            translated = derive(con, sources)
            for table in RESULTS:
                compare_rows(truth[name][table], native_state[table], f"native {name} {table}")
                compare_rows(truth[name][table], translated[table], f"translated {name} {table}")
            results[name] = {k: len(v) for k, v in translated.items()}

    latest = truth[OFFSET]
    prior = truth[CONFLICT]
    prior_money = next(row[4] for row in prior["closes"] if row[:3] == S)
    latest_money = next(row[4] for row in latest["closes"] if row[:3] == S)
    if prior_money != latest_money:
        raise AssertionError("counterexample must preserve EUR money")
    faulty_key = [row for row in latest["closes"] if row[0] != "orphan"]
    controls = [
        assert_control("unchanged-net stale economic rows", latest["canonical"], prior["canonical"]),
        assert_control("missing zero-event quarantine", latest["closes"], faulty_key),
        assert_control(
            "duplicated financial row", latest["canonical"], [*latest["canonical"], latest["canonical"][0]]
        ),
    ]
    return {
        "stages": results,
        "stage_table_comparisons": len(stages) * len(RESULTS) * 2,
        "negative_controls_detected": controls,
        "offset_pair": {
            "currency": "EUR",
            "net_before_minor": prior_money,
            "net_after_minor": latest_money,
            "changed_canonical_events": sorted(
                row[0] for row in latest["canonical"] if row not in prior["canonical"]
            ),
        },
    }


def full_size(directory, sources):
    originals, late, statements, expected_events, expected_diffs = large_fixture(100_000, 173)
    native = directory / "full.duckdb"
    init(native, statements)
    files = []
    for name, rows in (("base", originals), ("late", late)):
        file = directory / f"full-{name}.parquet"
        parquet(file, rows)
        files.append(file)
        apply(native, file, name)
    native_state, digest = read_native(native)
    with duckdb.connect() as con:
        load_fixture(con, files, statements)
        translated = derive(con, sources)
    for output in RESULTS:
        compare_rows(native_state[output], translated[output], f"full-size native vs translated {output}")
    compare_rows(
        (payload(r) for r in expected_events.values()), translated["canonical"], "full-size generator oracle"
    )
    diffs = {row[0]: row[6] for row in translated["closes"] if row[6]}
    if diffs != expected_diffs:
        raise AssertionError("large fixture signed differences disagree with journal")
    return {
        "seed": 173,
        "input_deliveries": len(originals) + len(late),
        "canonical_rows": len(translated["canonical"]),
        "close_groups": len(translated["closes"]),
        "contested_versions": len(translated["contested"]),
        "signed_variances": dict(sorted(diffs.items())),
        "canonical_sha256": digest,
    }


def insert_sql(table, schema, rows):
    types = [field.split()[1] for field in schema.split(",")]

    def literal(value, kind):
        if value is None:
            return "NULL"
        if kind == "INT64":
            return str(int(value))
        if kind == "DATE":
            return f"DATE '{date.fromisoformat(value).isoformat()}'"
        return json.dumps(value)

    values = [", ".join(literal(v, k) for v, k in zip(row, types, strict=True)) for row in rows]
    if not values:
        return ""
    return f"INSERT INTO {table} VALUES\n" + ",\n".join(f"({row})" for row in values) + ";"


def native_script(sources, *, stale_eur_control=False):
    """Generate only SQL text; the process never authenticates or submits jobs."""
    stages, statements, truth = correction_fixture()
    script = [
        "-- Native GoogleSQL parity for the small correction fixture. All tables are temporary.",
        f"CREATE TEMP TABLE deliveries ({SCHEMAS['canonical']});",
        f"CREATE TEMP TABLE statements ({SCHEMAS['statements']});",
        insert_sql("statements", SCHEMAS["statements"], statements),
        "CREATE TEMP TABLE verified(stage STRING, canonical_rows INT64, contested_rows INT64, close_rows INT64);",
    ]
    for name, deliveries in stages:
        script.extend(
            [f"-- Stage {name}", insert_sql("deliveries", SCHEMAS["canonical"], map(payload, deliveries))]
        )
        script.extend(
            f"CREATE OR REPLACE TEMP TABLE {table} AS\n{query};" for table, query in sources.items()
        )
        if stale_eur_control and name == OFFSET:
            # Inject stale winners after deriving the stage. Leave all expectations
            # untouched so the normal full-row assertion must catch the change.
            script.extend([
                "-- Negative control: restore the old EUR winners before checking the oracle.",
                "DELETE FROM canonical WHERE event_id IN ('euro-capture', 'euro-fee');",
                "INSERT INTO canonical SELECT * FROM observed WHERE version=1 "
                "AND event_id IN ('euro-capture', 'euro-fee');",
                "ASSERT (SELECT SUM(CASE WHEN kind='capture' THEN cents ELSE -cents END) "
                "FROM canonical WHERE event_id IN ('euro-capture','euro-fee')) = 325 "
                "AS 'negative control must retain the 325-minor-unit net';",
            ])
        for table in RESULTS:
            schema = SCHEMAS[table]
            fields = ", ".join(f.split()[0] for f in schema.split(","))
            script.extend(
                [
                    f"CREATE OR REPLACE TEMP TABLE expected_{table} ({schema});",
                    insert_sql(f"expected_{table}", schema, truth[name][table]),
                ]
            )
            group = f"SELECT {fields},COUNT(*) AS copies FROM {{table}} GROUP BY {fields}"
            observed = group.format(table=table)
            expected = group.format(table=f"expected_{table}")
            for a, b, side in [(observed, expected, "unexpected"), (expected, observed, "missing")]:
                script.append(
                    f"ASSERT NOT EXISTS ({a} EXCEPT DISTINCT {b}) AS '{name} {table}: {side} row or multiplicity';"
                )
        script.append(
            f"INSERT INTO verified SELECT '{name}',(SELECT COUNT(*) FROM canonical),"
            "(SELECT COUNT(*) FROM contested),(SELECT COUNT(*) FROM closes);"
        )
    script.append("SELECT * FROM verified ORDER BY stage;")
    return "\n\n".join(line for line in script if line) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("parity-out"))
    args = parser.parse_args()
    sources = sql_sources()
    with TemporaryDirectory() as d:
        folder = Path(d)
        report = {
            "execution": "local_duckdb_native_and_sqlglot_translated_googlesql",
            "native_bigquery_executed": False,
            "bigquery_bytes_processed": None,
            "bigquery_bytes_billed": None,
            "duckdb": duckdb.__version__,
            "sqlglot": sqlglot.__version__,
            "correction_proof": correction_proof(folder, sources),
            "full_size": full_size(folder, sources),
        }
    script = native_script(sources)
    report["native_script_sha256"] = hashlib.sha256(script.encode()).hexdigest()
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "parity-report.json").write_text(json.dumps(report, indent=2) + "\n")
    (args.output / "native-parity.sql").write_text(script)
    (args.output / "native-stale-eur-control.sql").write_text(native_script(sources, stale_eur_control=True))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
