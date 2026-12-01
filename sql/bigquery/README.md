# BigQuery parity rehearsal

The four queries operate on synthetic processor deliveries and deposit statements. Resolve every contested event/version across all dates before choosing the highest unambiguous version. A contradictory correction blocks the two disputed destinations and the recovered earlier close. An orphan conflict without a statement must remain visible with a NULL variance. Each currency is an independent monetary domain.

| Relation | Financial contract |
| --- | --- |
| `observed.sql` | Collapse identical financial payloads and retain the earliest observed date. |
| `contested.sql` | Identify ambiguous versions and their distinct payload counts. |
| `canonical.sql` | Choose the most recent unambiguous event version by event ID across dates. |
| `closes.sql` | Calculate signed net and variance per batch, processor and currency, preserving all blocked keys. |

## Reproduce locally

Install `requirements.txt` and run `python -m recon.bigquery_parity --output parity-out`. The local test parses the actual GoogleSQL queries with SQLGlot, translates them to DuckDB SQL and executes them. The other path exercises the repository’s Parquet reader, writer and native DuckDB views. For a compact four-stage fixture, both paths independently compare against explicit expected rows. For the larger fixture, the Python journal independently supplies expected event winners and expected signed variances. Row comparisons preserve NULL and duplicate counts.

The final EUR capture and fee change by the same 25 minor units. Both earlier and later closes net to 325, so an aggregate-only comparison can pass while two individual values are stale. The test deliberately supplies the stale economic rows to prove the row comparator catches the discrepancy.

## Native execution boundary

The local command emits `parity-out/native-parity.sql`. It includes all small-fixture inputs, statement rows, expected outputs and 24 two-direction assertions that compare grouped row multiplicities. It creates temporary tables only and ends with one result row per stage if the assertions pass. Input and computation are intentionally small; this script tests semantics and cannot measure production scan savings.

No native BigQuery job was submitted for the checked-in result. A future authorized cloud run should execute the emitted script with GoogleSQL in the intended region, preserve its SHA-256, parent and child job IDs, assertion results and actual bytes processed/billed. Record SQL dialect and cache settings alongside those measurements. Multi-statement dry runs can stop at DDL and cannot establish execution parity. Production partitioning, serialized publication, permission boundaries and a fair scan-cost experiment are separate integrations.

[BigQuery multi-statement queries](https://docs.cloud.google.com/bigquery/docs/multi-statement-queries) · [BigQuery billing limits](https://docs.cloud.google.com/bigquery/docs/troubleshoot-queries)
