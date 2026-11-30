# When a smaller refresh counts money twice

*November 30, 2026 · Engineering Notes · Data engineering and financial correctness*

An incremental refresh made a synthetic payment total jump from **$147 to $247**. No new money moved. A $100 capture had been corrected from January to February. The refresh added the corrected row to February and left the old row in January.

## Theory: a correction can affect more than its destination

A table partition describes where a row is stored. It is not the identity of the underlying event. When a correction moves an event, the new version can identify its destination without telling you where the previous version is currently visible. Refreshing only the destination is therefore insufficient. One invariant matters before any discussion of scan savings: **at most one canonical copy of each economic event survives**.

## How it works in practice

The lab uses synthetic Parquet inputs, DuckDB ingestion and an independent full row image for comparison. January starts with $125 and February with $15. When the $100 capture moves, January should show $25 and February $115. April's unrelated $7 does not change.

| Output | January | February | April | Total |
| --- | ---: | ---: | ---: | ---: |
| Original | $125 | $15 | $7 | $147 |
| Destination-only refresh | $125 | $115 | $7 | $247 |
| Refresh both affected dates | $25 | $115 | $7 | $147 |

**Diagnosis:** Group by the stable event ID, not the date alone. The broken output has two rows for the moved capture. Redelivery of the same correction does not represent a second economic event.

**Fix:** Resolve affected dates from both incoming and retained observations before filtering the output. Resolve valid and competing versions globally for that event, then build a complete image for each affected date. The rebuild must carry unrelated rows on the same date too: the fixture explicitly checks that a February EUR entry survives.

**Harder case:** A second payload claims the same source version but names March. The system does not guess which correction is right. It falls back to the last unambiguous version and quarantines January, February and March, even though March's variance is zero. April stays unchanged.

## Verify it before release

From the repository root with Python 3.12:

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m recon.partition_drill
.venv/bin/python -m unittest discover -s tests -v
```

Compare exact canonical and close rows with the full rebuild. Matching totals are not enough. A duplicate and a missing row can cancel each other out, and a zero variance can coexist with contradictory source evidence.

This lab exercises real local DuckDB ingestion and models partition replacement in memory. It does not prove atomic production publication, BigQuery behavior or cost savings. Before rollout, I would run the same checks against the target warehouse, verify that publication is atomic, and keep the last verified output visible if parity fails. Measure bytes scanned only after correctness is established.

**Design review question:** If an upstream correction only gives you the new location, where do you recover the previous one, and what would make you stop publishing?

[Runnable drill](../../recon/partition_drill.py) · [Tests](../../tests/test_partition_drill.py) · [Architecture and trade-offs](../architecture.md)
