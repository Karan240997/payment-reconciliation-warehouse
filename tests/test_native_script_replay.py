"""Execute the exported small-fixture script through DuckDB's SQL dialect locally."""
import re
import unittest

import duckdb
import sqlglot
from sqlglot import ErrorLevel, exp

from recon.bigquery_parity import native_script, sql_sources
from recon.parity_fixture import fixture


def replay(script):
    # Only the generated script's ASSERT statements need a procedural adapter.
    # SQLGlot parses the statements first so quoted delimiters remain intact.
    labels = []

    def adapt(match):
        labels.append(match[2])
        return f"SELECT {match[1]} AS parity_assertion;"

    # The generator emits each procedural assertion on its own line.
    sql = re.sub(r"^ASSERT (.+) AS '([^']+)';$", adapt, script, flags=re.MULTILINE)
    verified = []
    passed = 0
    with duckdb.connect() as con:
        for statement in sqlglot.parse(sql, read="bigquery"):
            result = con.execute(statement.sql(dialect="duckdb", unsupported_level=ErrorLevel.RAISE))
            if isinstance(statement, exp.Select):
                if statement.named_selects == ["parity_assertion"]:
                    if result.fetchone()[0] is not True:
                        return passed, labels[passed], []
                    passed += 1
                else:
                    verified = result.fetchall()
    return passed, None, verified


class ExportedScriptReplay(unittest.TestCase):
    def test_real_script_records_all_stage_results(self):
        stages, _, expected = fixture()
        observed = replay(native_script(sql_sources()))
        counts = sorted((name, *(len(expected[name][key]) for key in ("canonical", "contested", "closes")))
                        for name, _ in stages)
        self.assertEqual(observed, (24, None, counts))

    def test_control_preserves_aggregate_but_rejects_stale_rows(self):
        observed = replay(native_script(sql_sources(), stale_eur_control=True))
        self.assertEqual(observed, (19, "offsetting_corrections canonical: unexpected row or multiplicity", []))
