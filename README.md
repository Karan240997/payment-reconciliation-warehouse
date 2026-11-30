# Payment Reconciliation Warehouse

Can a finance analyst reproduce a processor close when input arrives twice,
a refund changes two days late, and a backfill crashes before its receipt is written?

## Two-minute walkthrough

On Linux or macOS with Python 3.12:

```sh
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m recon demo
```

Open `out/index.html` in a browser. Replay the two-day-late corrections and
inspect the displayed source event versions. Filter to **Signed variances**, expand a
batch, and compare the processor deposit to the corrected journal. Filter to
**Quarantined source**: one contradictory event version blocks its batch even
though that version did not overwrite valid history. The full machine-readable
evidence is in `out/report.json`. To run again, choose a new directory with
`--output`; the demo won't overwrite a prior run.

```sh
.venv/bin/python -m unittest discover -s tests -v
```

## What the release actually proves

- Deterministic fixture: 30 days, two processor feeds, two currencies,
  120 closes, 100,000 economic events, 2,000 redeliveries, 1,000 corrections,
  and two contradictory payloads forming one quarantined logical version.
- Independent signed journal oracle: exactly five seeded statement variances,
  with signed differences preserved, plus the separate quarantine. Compares
  every canonical row, not just row counts or totals.
- Real process-crash simulation after stage and after merge, before the
  receipt is written; prior snapshot remains unchanged. Restart succeeds,
  repeated manifests become no-ops, and reversed application and overlapping
  processes converge to the same hash and exception set under one local writer.
- Uses DuckDB 1.4.4 reading generated local Parquet. No payment data,
  network, hosted credentials, or cloud spend. **No PySpark, BigQuery,
  Airflow, cloud scan savings, or production throughput claim.**

See the [verified run and raw evidence](evidence/README.md).

Read the [architecture decision](docs/architecture.md) for the failure model and
cloud migration trade-offs. Reproduction commands and generated raw JSON make
the measured results independently inspectable.
