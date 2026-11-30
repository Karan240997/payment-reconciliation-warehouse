# Payment Reconciliation Warehouse

Can a finance analyst reproduce a processor close when input arrives twice,
a refund changes two days late, and a backfill crashes after Finance signs off but before its receipt is written?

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
though that version did not overwrite valid history. The approval timeline below it follows a separate signed close through a two-day-late fee correction. The full machine-readable
evidence is in `out/report.json`. To run again, choose a new directory with
`--output`; the demo won't overwrite a prior run.

```sh
.venv/bin/python -m unittest discover -s tests -v
```

## Reproduce a sign-off

The dashboard's approval drill uses two synthetic ledger entries. Finance approves revision 1 at zero variance. A later fee correction raises the fee from 500 to 775 USD minor units and reopens revision 2 with a −275 variance. One hard process exit after history insertion and two overlapping retries leave one reopen and retain the original approval.

Read the resulting timeline after the demo. The CLI returns the source versions, manifest SHA-256, reviewer, reason, revision and prior revision.

```sh
.venv/bin/python -m recon history out/approval-drill/close.duckdb orbit-USD-signoff orbit USD
```

To sign off on an eligible revision in your own synthetic fixture, run `python -m recon sign-off DB BATCH PROCESSOR CURRENCY REVISION REVIEWER REASON`. The writer verifies the exact current revision and balanced status before it records the review. Identical duplicate approvals are harmless. Earlier approvals and reviews of outstanding exceptions are rejected. The reviewer is an input label for a local demonstration; production authentication and access control are outside this release.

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
