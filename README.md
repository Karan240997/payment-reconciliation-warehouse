# Payment Reconciliation Warehouse

**Decision: favor a replayable close over a faster, ambiguous close.** This synthetic DuckDB/Parquet warehouse turns repeated and corrected processor data into a reproducible close by processor, batch and currency. A close with conflicting evidence stays quarantined even when the arithmetic balances exactly.

## Run and inspect in two minutes

On Linux or macOS with Python 3.12:

```sh
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m recon demo
.venv/bin/python -m unittest discover -s tests -v
```

Open `out/index.html`. Replay the two-day-late correction and inspect the source versions. Then filter to **Signed variances** to compare the processor deposit and journal, or **Quarantined source** to see conflicting data blocked from a clean close. If `out` already exists, choose a fresh `--output` directory. The machine-readable result is `out/report.json`.

| Review question | Evidence |
|---|---|
| Does replay converge at useful fixture size? | On 30 days × two processor feeds × two currencies, all 100,000 economic rows matched the independent journal oracle. The fixture included 2,000 redeliveries, 1,000 corrections and two conflicting payloads for a single logical version. |
| Does settlement agree? | Reproduced all five independently injected signed differences, plus the separate quarantine. A two-day-late correction moved one variance from −28 to 0 minor units. |
| Can a writer die without publishing partial work? | Subprocess exits after staging and after merge left the prior snapshot unchanged. Restart, reversed manifests and overlapping runs converged to the same canonical hash. |
| Can a conflict hide behind a zero variance? | A correction that can move funds to either of two closes now quarantines both targets **and** the fallback close. An orphan conflict with neither a canonical row nor a statement remains visible. |

[Raw run and reproduction](evidence/README.md) · [SQL](recon/schema.sql) · [Executable assertions](tests/test_warehouse.py) · [Decision record](docs/architecture.md) · [CI](.github/workflows/ci.yml)

## Incident drill: a smaller refresh double-counts the same capture

[Read the engineering write-up: When a smaller refresh counts money twice](docs/engineering-notes/2026-11-30-when-a-smaller-refresh-counts-money-twice.md).

Run `python -m recon.partition_drill` after installing the requirements.
The lab passes synthetic Parquet through the real DuckDB ingestion and close
views, then checks a reference date-partition replacement against the full
row image. A correction moves a 10,000-minor-unit USD capture from January's
Orbit close to February's Nova close; an identical delivery repeats. Replacing
only the destination preserves the stale source row and shows **24,700 USD
minor units instead of 14,700**. The check counts two copies of the same event
ID in that broken result.

| Transition | Refresh footprint | What must remain true |
|---|---|---|
| Version 2 moves the capture | January + February | Exactly one canonical copy. The unrelated 325 EUR row on February survives the complete date replacement. |
| A competing version 2 points to March | January + February + March | Version 1 returns. All three closes quarantine at +10,000, −10,000 and 0 USD variance, respectively. |
| April (unrelated) | Not refreshed | Exact canonical and close rows remain unchanged; its USD close still balances. |

**Decision:** resolve candidate dates from incoming and retained event history
before pruning the output. Determine canonical winners and competing versions
across the whole event identity rather than filtering source history to a
single close date. Replace complete date images, including other processors
and currencies on those dates. Verify both canonical and close rows against
an unpruned rebuild, then separately validate an atomic publication mechanism
on the target warehouse. The simulated replacement is in memory; there is no
BigQuery execution, DML, scan-cost measurement, or reduction claim.

## BigQuery compatibility and correction drift

```sh
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m recon.bigquery_parity --output parity-out
```

The harness runs the original DuckDB warehouse and a local execution of the four GoogleSQL queries translated with SQLGlot. For seed 173 the implementations agreed on all 100,000 canonical event rows, 120 settlement closes and one contested version. The independent generator also matched the winning rows and five signed statement differences.

A four-stage fixture puts a capture in the wrong month, moves it, supplies a conflicting correction, then changes two EUR entries while their combined net stays at 325 minor units. Twenty-four full-table comparisons check both execution paths against the hand-calculated rows. Three negative controls prove that duplicate financial rows, an omitted orphan investigation and stale amounts can be detected even when a ledger total looks correct.

The command also writes a self-contained `native-parity.sql` for an optional BigQuery run against temporary tables. The local command and CI run without Google Cloud credentials. Native BigQuery execution, query plans, bytes processed and billed bytes remain unmeasured. [GoogleSQL source and validation boundary](sql/bigquery/README.md) · [Measured report](evidence/bigquery-parity-local.json)

## Data contract and failure boundaries

```text
Immutable Parquet -> owned byte snapshot + SHA-256 -> transactional observations
                                                     |               |
                                              version quarantine    run receipt
                                                     |
                               highest valid rows + conflict footprint
                                                     |
                  independent processor statements -> keyed close status
```

- **Identity and replay.** A run ID binds to the bytes actually read. A same-ID/same-byte replay is a no-op; a different byte sequence with the same run ID is rejected. Economic identity is event ID + version + payload; delivery metadata reduces to earliest observation time.
- **Corrections.** Highest *unambiguous* version wins. Equivocation removes that version from canonical, keeps the previous valid row if one exists, and blocks all named targets plus the surviving fallback close. A conflict without a statement has an unknown variance, not a manufactured zero. Quarantine takes precedence over missing statements and arithmetic variance.
- **Publication boundary.** The on-disk DuckDB write and receipt commit together. A local global writer lock gives one host an easy-to-test order; it does not supply multi-host fencing. This repo derives close status from committed data; it does not post to a settlement processor. The local sign-off binds to one immutable revision; a new affected revision invalidates the old approval for the current close, without deleting history.
- **Independent validation.** The generator calculates expected signed deltas and retains full expected rows without using the reconciliation query. The verifier checks every canonical row and signed fixture variance, so two offsetting errors cannot pass just because the grand total matches. All arithmetic uses integer minor units and never aggregates across currencies.

| Failure | Correct operator response |
|---|---|
| Writer dies before receipt | Inspect the last committed run; rerun the same immutable manifest and check the canonical hash. Never infer success from the staging files. |
| Run ID reused with different bytes | Reject. Obtain the source digest and issue a new run ID; do not overwrite the previous receipt. |
| Conflicting version or missing statement | Do not approve close. Inspect the affected keys and processor record; require an explicit resolution path before any external publish. |

## Reproduce a sign-off

The dashboard's approval drill uses two synthetic ledger entries. Finance approves revision 1 at zero variance. A later fee correction raises the fee from 500 to 775 USD minor units and reopens revision 2 with a −275 variance. One hard process exit after history insertion and two overlapping retries leave one reopen and retain the original approval.

Read the resulting timeline after the demo. The CLI returns the source versions, manifest SHA-256, reviewer, reason, revision and prior revision.

```sh
.venv/bin/python -m recon history out/approval-drill/close.duckdb orbit-USD-signoff orbit USD
```

To sign off on an eligible revision in your own synthetic fixture, run `python -m recon sign-off DB BATCH PROCESSOR CURRENCY REVISION REVIEWER REASON`. The writer verifies the exact current revision and balanced status before it records the review. Identical duplicate approvals are harmless. Earlier approvals and reviews of outstanding exceptions are rejected. The reviewer is an input label for a local demonstration; production authentication and access control are outside this release.

## What would change in production

DuckDB 1.4.4 and local Parquet are exercised. The GoogleSQL compatibility harness executes locally. Native BigQuery execution, Spark, Airflow, a distributed writer lock and cloud performance measurements remain future work. Before a cloud migration, add a fenced writer lease, authenticated tamper-resistant approvals, affected-key recomputation, and a parity run on the same full-row oracle. Only then compare bounded, uncached bytes processed and actual lag. No payment data, credentials, or cloud spend were used.

## Incident drill: a fractional amount that appears to balance

Two synthetic Parquet captures contain 100 and 325.40 EUR minor units. The processor deposit is 425.
Before validation, integer insertion rounded the second amount to 325 and Finance could approve a
zero variance. Staging now rejects the entire manifest before computing source versions or recording
a receipt. The producer can redeliver the same run ID with an exact correction. A whole-valued
decimal such as 325.00 is accepted. The warehouse keeps the original file digest in its receipt.

Run `python -m unittest discover -s tests -p test_exact_minor_units.py -v`. The drill also checks
that version 1.6 cannot overwrite a signed version 1 and that a fraction as small as
0.000000000000000001 remains visible in a decimal source. The comparison uses the value and type
actually present in the file. Precision already lost upstream cannot be recovered. Text amounts or
versions must use whole decimal notation (optional sign and zero fractional part).
Previously committed receipts remain idempotent. This change validates new ingestions and does
not retroactively reclassify or modify historical approvals.

### Stale EUR negative control

`python -m recon.bigquery_parity --output parity-out` also exports
`native-stale-eur-control.sql`. This companion GoogleSQL script restores the
original EUR capture and fee after the final correction. Their signed net still
equals 325 minor units. The next canonical-row assertion must fail with
`offsetting_corrections canonical: unexpected row or multiplicity`.
A successful run of the control would invalidate the comparison.

Run `python -m unittest discover -s tests -p test_native_script_replay.py -v`
to replay both exported scripts locally. The test adapts the procedural ASSERTs
to boolean queries and translates SQL into DuckDB. Native BigQuery parsing,
job statistics and billing remain separate acceptance checks.

### Inspect an existing approval's triggering manifest

After running the demo, inspect the retained input behind the original, now-reopened sign-off:

```sh
python -m recon.approval_audit out/approval-drill/close.duckdb \
  --manifest january-close out/approval-drill/original.parquet
```

The inventory opens the database read-only, groups results by status, and reports each signed revision independently. It compares the triggering run's receipt to the history digest, hashes a private snapshot of the supplied file, then checks every original version and amount against the ingestion integer rules. A matching source reports its row count and separate invalid-version and invalid-amount counts. A single run can touch multiple closes; these counts cover its entire file. Supplying no files inventories approvals that need source evidence. A database without history is explicitly reported and stays unmigrated.

An exact result covers only the triggering file. Earlier inputs may also contribute to the signed revision. The inventory cannot certify the full historical close, recover original processor statement bytes or establish who approved it beyond the persisted audit trail. It never signs, reopens or reprocesses a close.

### Replay a signed close from original deliveries

For the default seed, sign one balanced revision in a copy of the generated warehouse. Supply the two original delivery files to reconstruct the close.

```sh
python -m recon demo --output out
cp out/primary.duckdb out/signed.duckdb
python -m recon sign-off out/signed.duckdb mesa-EUR-01 mesa EUR 2 demo "Journal matched"
python -m recon.approval_replay out/signed.duckdb mesa-EUR-01 mesa EUR 2 \
  --manifest base out/base.parquet --manifest late out/late.parquet
```

The command opens the signed warehouse read-only and rebuilds an independent temporary database. It checks every retained delivery through the triggering receipt, including deliveries that affected other closes. The JSON lists all verified file digests and the runs that changed the selected close. Verification requires the same signed revision, trigger, financial state fingerprint, status and variance. Withholding the base file or supplying late.parquet under both names gives an unsuccessful exit and identifies the failing run.

The proof trusts the stored statement contract, receipt ledger and the chronology of its serialized writer. Each new receipt carries a persisted sequence assigned under the writer lock. The replay orders these receipts by sequence even when their wall clocks tie or move backward. An upgraded database keeps its older receipts unsequenced. If two required legacy timestamps tie or one is missing, the replay reports ambiguous order. Gaps in sequence values are allowed. Original statement documents and reconstruction of a deleted receipt ledger require separate evidence. See the [experiment protocol](docs/CUMULATIVE-REPLAY.md).

To exercise the tied-clock control, run `python -m recon.receipt_order_drill out --repeats 3` after the default demo. The drill uses a temporary signed copy, gives both receipts the same timestamp, and compares reconstruction with and without persisted sequence evidence. Reported times cover cumulative replay only. The synthetic case and acceptance criteria are in the [receipt order protocol](docs/RECEIPT-ORDER.md).

### Verify a close against a retained processor statement

After signing the demo revision above, replay it with the separately supplied synthetic Mesa statement and its protocol-pinned SHA-256.

```sh
python -m recon.approval_replay out/signed.duckdb mesa-EUR-01 mesa EUR 2 \
  --manifest base out/base.parquet --manifest late out/late.parquet \
  --statement evidence/statements/mesa-eur-01.json 0cb9bc1fddfb8884f59ded010ad7e7b703d244673e4adf5e11acdfb373d9b424
```

The verifier reads the statement once, checks its bytes against the supplied digest, then compares its batch, processor, currency and integer deposit with the selected contract. A successful overall result also requires the retained journal manifests to reconstruct the signed revision. JSON output distinguishes a substituted file, a different close key and a different deposit. The original warehouse stays read-only. Omitting `--statement` uses the stored contract alone.

The [protocol](docs/INDEPENDENT-STATEMENT.md) freezes the 3,352,171-minor-unit synthetic deposit before replay. In an operational system the expected digest would need an authenticated independent channel. This repository uses a published fixture and does not establish processor identity or attest original real-world statements.

### Verify a signed multi-batch statement

The synthetic Mesa statement includes two batch deposits and an Ed25519 signature over the exact document bytes. The verifier selects the trusted public key from the requested close's processor. It checks the document issuer, every entry's processor, unique batch/processor/currency scopes, and the selected deposit before rebuilding the financial state. A duplicate scope anywhere in the document blocks replay.

After preparing the signed demo warehouse and the two delivery manifests above, run:

```sh
python -m recon.approval_replay out/signed.duckdb mesa-EUR-01 mesa EUR 2 \
  --manifest base out/base.parquet --manifest late out/late.parquet \
  --signed-statement evidence/statements/mesa-book.json evidence/statements/mesa-book.sig --historical-decision
```

The [frozen protocol](docs/SIGNED-STATEMENT.md) pins the synthetic issuer's verification key. This check compares the deposit for the selected close. Other entries receive structural and issuer checks. The fixture uses two previously published amounts and has no connection to an external processor or key-management system.

### Replay statements across key rotation

The Mesa test issuer changed its signing key at statement version 2. Specify the version expected for the replay from a trusted source. The verifier selects exactly one issuer key from the configured rotation schedule. The signed document must also carry the expected integer version, so a version 2 book cannot satisfy a version 3 request under the same key.

The archived version 1 book above requires an explicit historical decision. New verifications use the current revocation policy. For version 2, use the same prepared warehouse and delivery manifests:

```sh
python -m recon.approval_replay out/signed.duckdb mesa-EUR-01 mesa EUR 2 \
  --manifest base out/base.parquet --manifest late out/late.parquet \
  --signed-statement evidence/statements/mesa-book-v2.json evidence/statements/mesa-book-v2.sig \
  --expected-statement-version 2
```

The archived version 1 and rotated version 2 books both cover the same approved close. The [rotation protocol](docs/KEY-ROTATION.md) defines the key eligible for each independently supplied book version. Signature verification alone cannot authorize a revoked key.

### Reproduce an approval after issuer key revocation

Synthetic policy revision 2 revokes the original Mesa public key. Current use of that key returns `statement_key_revoked` and exits 1 before loading the manifests. The replacement key remains active. For audit use, `--historical-decision` verifies the signature, selected deposit and journal, then compares the reconstructed approval with checkpoints from [the pre-incident commit](https://github.com/Karan240997/payment-reconciliation-warehouse/tree/042752967dd258328fdf8a450c112dadd74ce938/evidence). Checkpoints bind the book and key, the selected close revision, ordered source manifests and financial fingerprint. A successful audit returns `verified_historical`, the former policy revision and the current key status. The two policy-1 decisions cover Mesa EUR batch 01. Batch 02 has a separately recorded policy-2 approval under the active key; an unrecorded old-key sibling still fails historical verification.

After preparing `out/signed.duckdb` as above, reproduce the pass/fail controls and collect local CLI timings:

```sh
python -m recon.issuer_revocation_drill out --rounds 3
cmp evidence/issuer-revocation.json out/issuer-revocation.json
cat out/issuer-revocation-seconds.json
```

The [revocation protocol](docs/ISSUER-REVOCATION.md) models one discrete policy transition. The checkpoints establish what this repository had already recorded. They do not establish a real processor identity, a trusted signing time, freshness, or an external revocation feed.

### Send a historical approval to an offline auditor

The seed-173 Mesa audit travels as five stored ZIP members: the pre-incident decision, signed book, detached signature and two ordered Parquet deliveries. Build it after running the standard demo:

```sh
python -m recon.export_bundle out/signed.zip --decision evidence/signed-book-replay.json \
  --statement evidence/statements/mesa-book.json evidence/statements/mesa-book.sig \
  --manifest base out/base.parquet --manifest late out/late.parquet
```

Send the ZIP to an auditor who has the verifier and its pinned dependencies. Supply the expected canonical decision digest through an independent trusted channel. The auditor can run this command on a fresh machine without the producing DuckDB database or any loose manifest:

```sh
python -m recon.verify_bundle signed.zip \
  --checkpoint 604b330e6aa29f2bdc1e5f0930fd342d9b24db4d11661debf281826c5d965f04
```

The verifier checks the independent pin against both the enclosed decision and its trusted registry of recorded approvals. It verifies the exact signed book and each delivery, rebuilds the close in a temporary DuckDB database, and compares the receipt order, contributing runs, financial fingerprint and balanced revision. The result reports historical approval separately from today's simulated issuer-key status. Both published versions cover the same EUR close. See the [original-key result](evidence/portable-audit-signed.json), [rotated-key result](evidence/portable-audit-rotated.json) and [precommitted protocol](docs/PORTABLE-AUDIT.md).

Version 1 accepts stored ZIPs up to 64 MiB, with up to 32 MiB per delivery. Decision and statement JSON are limited to 1 MiB each, and the detached signature to 1 KiB. The input is read-only. Allow writable temporary space for the DuckDB database, its journal, a delivery and the ingestion snapshot, and ensure `TMPDIR` has room for them. The original-key fixture used approximately 27.4 MiB of temporary files at the largest 10 ms sample on the local host. The ZIP limit does not cap reconstructed DuckDB table size, and sampling can miss peaks. Export stages and verifies its own ZIP before atomically replacing its destination, so it also needs room for the ZIP on the destination filesystem. Each historical decision in the synthetic registry has its own checkpoint. This workflow demonstrates transfer and replay using the same reconciliation rules; it cannot establish an external processor's identity, signing time or present authorization.

### Verify that an approval batch is complete

A batch index identifies the exact archived decisions an auditor expects. This fixture contains the original and rotated signing-key versions for **one Mesa EUR close at revision 2**. The ZIP keeps each decision, signed book and signature, and stores the two shared deliveries once under their SHA-256 digests. Both decisions still undergo a full financial replay.

After generating the original-key ZIP above, export the rotated version. Then pack and verify the pair with the index pin from the [frozen protocol](docs/BATCH-APPROVALS.md):

```sh
python -m recon.export_bundle out/rotated.zip --decision evidence/rotated-book-replay.json \
  --statement evidence/statements/mesa-book-v2.json evidence/statements/mesa-book-v2.sig \
  --manifest base out/base.parquet --manifest late out/late.parquet
pin=15a6798b61a754ea1d80eed8c622005d6cce3f14e97cc54bc5d20963b4ac1488
python -m recon.batch_bundle pack out/batch.zip --index evidence/approval-batch-index.json \
  --index-sha256 "$pin" out/signed.zip out/rotated.zip
python -m recon.batch_bundle verify out/batch.zip --index-sha256 "$pin" > out/complete-approval-batch.json
cmp evidence/complete-approval-batch.json out/complete-approval-batch.json
```

Send the ZIP to the auditor and deliver the expected index digest separately. The auditor first checks the exact decision set, then verifies every decision and its ordered deliveries with the standalone replay logic. A valid individual approval cannot substitute for another indexed approval. On this fixture the two standalone ZIPs totaled 1,748,899 bytes. The batch occupied 877,617 bytes, a reduction of 871,282 bytes (49.82%). The four delivery references correspond to 103,002 unique delivered rows. [Batch results](evidence/complete-approval-batch.json).

The stored ZIP limit is 128 MiB for a batch, 64 MiB for a standalone decision and 32 MiB for an individual delivery. Auditing needs temporary space for one reconstructed single ZIP and the DuckDB replay described above. Limits apply to transferred inputs; DuckDB working storage depends on the data. A valid pin establishes completeness only for the decisions listed by the trusted index publisher. This synthetic example uses two recorded decision checkpoints and does not measure transport compression or production settlement throughput.

### Audit two different settlement closes

The distinct-close fixture covers Mesa EUR batches 01 and 02 at revision 2. Their event IDs are disjoint. A Python oracle independently totals the seed generator's journal and serializes the winning events to reconstruct each financial fingerprint. The signed book already contains both deposits. Before signing off batch 02, the drill compares its balanced warehouse revision against the independent fingerprint and verifies the active signing key and deposit. The [protocol](docs/TWO-CLOSES.md) pins the expected approval and batch digest before warehouse execution.

| EUR close | Canonical events | Captures | Refunds | Fees | Net deposit |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mesa 01 | 834 | €49,735.47 | €16,125.37 | €88.39 | €33,521.71 |
| Mesa 02 | 834 | €52,398.19 | €15,066.28 | €82.89 | €37,249.02 |

After preparing the standard `out` demo, run:

```sh
python -m recon.distinct_close_drill out > out/two-close-oracle.json
cmp evidence/two-close-oracle.json out/two-close-oracle.json
python -m recon.batch_bundle verify out/two-close-batch.zip \
  --index-sha256 1d6bb1e1ec20db8ab71f60fb4507a8a3dfb342c898d39f77f9315bbc38f47513 > out/two-close-batch.json
cmp evidence/two-close-batch.json out/two-close-batch.json
PYTHONPATH=. python tests/two_close_conflict_drill.py out > out/two-close-controls.json
cmp evidence/two-close-controls.json out/two-close-controls.json
```

The [audit](evidence/two-close-batch.json) verifies two distinct close revisions using 103,002 shared delivery rows. Deposits total €70,770.73 across 1,668 canonical events. The [conflict control](evidence/two-close-controls.json) changes two captures by +1 and −1 minor unit. Its alternative approval passes single-bundle verification under a test-only trust registry. Combining two different financial fingerprints for the same batch, processor, currency and revision fails, even though event counts and deposits agree. Multiple attestations for an identical financial state remain valid.

The synthetic key signs the processor statement. Warehouse approval metadata and the decision checkpoints come from the lab. An independently supplied batch pin binds the expected decisions. A trusted reviewer still determines which approvals should be registered.

### Audit EUR and USD in one batch

Index version 2 requires an expected deposit total in minor units for each currency represented in a batch. The auditor reconstructs every indexed decision. It counts each distinct close once, compares its computed currency totals with the independently pinned claims, and rejects missing, mislabeled or scalar amounts. Multiple issuer attestations of the same economic revision contribute one deposit. A claim with two revisions of the same economic scope is ambiguous and fails verification. Version 1 indexes retain their historical replay format.

| Currency | Synthetic closes | Attestations | Distinct canonical events | Deposit |
| --- | ---: | ---: | ---: | ---: |
| EUR | 2 | 3 | 1,668 | €70,770.73 |
| USD | 1 | 1 | 834 | $33,601.35 |

The USD fixture uses its own pinned Orbit test key and detached signature. The deposit and financial state were independently derived from the seed-173 journal before approval. Both currencies share the original two delivery files. After preparing the standard demo:

```sh
python -m recon.mixed_currency_drill out > out/mixed-currency-oracle.json
cmp evidence/mixed-currency-oracle.json out/mixed-currency-oracle.json
python -m recon.batch_bundle verify out/mixed-currency-batch.zip \
  --index-sha256 2b1450b732a119cced7fe785b4ee417b2501ca34db052074ee7d18cd8515d323 > out/mixed-currency-batch.json
cmp evidence/mixed-currency-batch.json out/mixed-currency-batch.json
PYTHONPATH=. python tests/mixed_currency_controls.py out/mixed-currency-batch.zip > out/mixed-currency-controls.json
cmp evidence/mixed-currency-controls.json out/mixed-currency-controls.json
```

The [frozen protocol](docs/MIXED-CURRENCY.md), [financial oracle](evidence/mixed-currency-oracle.json) and [offline audit](evidence/mixed-currency-batch.json) distinguish issuer attestations, economic revisions and physical delivery files. [Negative controls](evidence/mixed-currency-controls.json) also pin each deliberately incorrect index by its own hash to check the arithmetic and units. All settlement amounts are synthetic. No FX conversion is performed.

### Select approved revisions at a reporting cutoff

The cutoff report uses the recorded UTC time of each close, reopen and sign-off. Its independent request pin covers the scope set, inclusive cutoffs, evidence horizon and scoped history digest. Each eligible approval triggers financial replay against the signed processor book and ordered source files. Unsigned transitions rely on the externally pinned history. A batch can have a balanced but unsigned current revision. In that interval the report identifies the pending scope and withholds batch totals. An older sign-off cannot fill the gap.

In the [seed-173 drill](docs/REPORTING-CUTOFF.md), Mesa EUR revision 2 and revision 3 both match €37,249.02 but have different financial fingerprints. Orbit USD revision 2 matches $33,601.35. Mesa reopens at 00:04 UTC and regains eligibility at 00:05 when its new revision is signed. A later one-cent variance reopens revision 4 and prevents a new sign-off. Across 11 instants, four qualify for complete totals and seven remain incomplete. The verifier replays the three distinct eligible approvals once each per request.

After the standard demo creates `out/base.parquet` and `out/late.parquet`:

```sh
python -m recon.cutoff_drill out out/cutoff-source.zip
unzip -oq out/cutoff-source.zip -d out/cutoff
python -m recon.cutoff_report verify out/cutoff/cutoff.duckdb out/cutoff/request.json \
  --pin 67a4f3400d8b0e3c3c6c6af40a8b2d79d635ffb44efa3214bf584fb74b9b1271 \
  --manifest base out/cutoff/base.parquet --manifest late out/cutoff/late.parquet \
  --manifest offset out/cutoff/offset.parquet --manifest unbalanced out/cutoff/unbalanced.parquet \
  --book mesa 2 evidence/statements/mesa-book-v2.json evidence/statements/mesa-book-v2.sig \
  --book orbit 1 evidence/statements/orbit-usd-book.json evidence/statements/orbit-usd-book.sig > out/cutoff-report.json
cmp evidence/cutoff-report.json out/cutoff-report.json
PYTHONPATH=. python tests/cutoff_controls.py out/cutoff
```

Use `python -m recon.cutoff_report history --help` to inspect another scoped ledger before independently approving a request pin. Equal or backward timestamps within a scope and inconsistent revision/sign-off histories fail verification. The fixture uses a controlled database clock. Completeness depends on the publisher of the history pin, source retention and the integrity of recorded timestamps. Each issuer uses the supplied book version and current test-key policy for the financial replay. [Pinned request](evidence/cutoff-request.json) · [Reports at all boundaries](evidence/cutoff-report.json) · [Rejection controls](evidence/cutoff-controls.json)

### Restate a previously published economic period

The original January 2025 publication was issued at the synthetic evidence cutoff 2026-01-01 00:03 UTC. At 00:04 the warehouse received two corrections effective 2025-01-03. Their +1 and −1 EUR minor-unit adjustments changed the Mesa financial fingerprint and reopened the close. Publication resumed when Finance signed revision 3 at 00:05. Both publications show €37,249.02 and $33,601.35. Orbit's USD approval is identical.

The restatement replays the exact original publication on the later warehouse and verifies the new approval separately. It checks the late manifest against the recorded transaction receipt, hashes the actual bytes, and checks the economic dates and scopes of the supplied rows. Its output links the original file's SHA-256 and the independently pinned successor specification. Repeating the same request can reuse an identical existing output. A different publication cannot replace that file.

```sh
python -m recon demo --output out
python -m recon.restatement_drill out out/restatement-source.zip
unzip -oq out/restatement-source.zip -d out/restatement
cd out/restatement
# Run from an installed checkout, or set the repository root on PYTHONPATH.
PYTHONPATH=../.. python -m recon.restatement ledger.duckdb original.json spec.json restated.json \
  --parent-pin ad9dca7ae11392db96ce7aa5555510f2fe2d71b6397e132b67dfd557b7ceb55e \
  --spec-pin 4be0f2c27cfec69d3e80a4c505a29fa772106137f84f25a48338495e15e41c1d \
  --manifest base base.parquet --manifest late late.parquet --manifest offset offset.parquet \
  --book mesa 2 ../../evidence/statements/mesa-book-v2.json ../../evidence/statements/mesa-book-v2.sig \
  --book orbit 1 ../../evidence/statements/orbit-usd-book.json ../../evidence/statements/orbit-usd-book.sig
cmp ../../evidence/restatement-successor.json restated.json
```

The fixture uses a controlled warehouse receipt clock and synthetic signed processor statements. The economic period names the scopes established in the pinned original. This format accepts late deliveries whose rows all belong to the affected scopes and reporting period. Evidence completeness and the original scope selection depend on the external pins. [Frozen protocol](docs/LATE-RECEIPT.md) · [Original](evidence/restatement-original.json) · [Linked successor](evidence/restatement-successor.json) · [Rejections](evidence/restatement-controls.json)

### Verify successive restatements

The January 2025 settlement has three publications. Finance signed the original at 00:03 on the synthetic clock, the EUR correction at 00:05, and a separate USD correction at 00:07. The EUR and USD journals changed in different links. Each published report retains its own financial fingerprints and the separate deposits of €37,249.02 and $33,601.35.

Supply the publications oldest first and obtain the expected final SHA-256 independently. The verifier checks the predecessor references in that order, reconstructs each restatement against its own evidence horizon, and compares its exact published bytes. The earlier receipts and signed processor books must remain available.

```sh
python -m recon demo --output out
python -m recon.restatement_drill out out/restatement-source.zip
python -m recon.chain_drill out/restatement-source.zip out/chain.zip
unzip -oq out/chain.zip -d out/chain
pin=28cd7e620fceafe7dc92314af640e6641f9a4e0377d973a27e8a8b476ac47125
python -m recon.restatement_chain out/chain/ledger.duckdb out/chain/original.json out/chain/first.json out/chain/second.json \
  --head-pin "$pin" --manifest base out/chain/base.parquet --manifest late out/chain/late.parquet \
  --manifest offset out/chain/offset.parquet --manifest usd-offset out/chain/usd-offset.parquet \
  --book mesa 2 evidence/statements/mesa-book-v2.json evidence/statements/mesa-book-v2.sig \
  --book orbit 1 evidence/statements/orbit-usd-book.json evidence/statements/orbit-usd-book.sig > out/verified.json
cmp evidence/chain-verification.json out/verified.json
PYTHONPATH=. python tests/chain_controls.py out/chain "$pin"
```

A trusted head identifies one publication history. Establishing whether the publisher issued a newer or competing head requires a separate trusted source. [Frozen protocol](docs/RESTATEMENT-CHAIN.md) · [Verified history](evidence/chain-verification.json) · [Omission, reorder and financial controls](evidence/chain-controls.json)

### Select a competing approved successor

Two publishers can legitimately restate the same original settlement. In this synthetic drill one successor includes the EUR correction approved at 00:05, while its sibling includes both the EUR and USD corrections approved by 00:07. Both have the same deposits but different USD journals. Choosing the later timestamp automatically would substitute one publication for the other.

An auditor needs the SHA-256 of the complete successor inventory and the authorized head SHA-256 from an independent source. The inventory hashes a canonical JSON document containing the version, parent hash and sorted list of successor hashes. The verifier checks every supplied sibling against receipt data, the read-only ledger and signed processor statements before returning the selected publication. File order has no effect. This version covers direct successors of one original report. A publisher outside the pinned inventory requires separate discovery and a new inventory.

After creating and extracting `out/chain.zip` in the previous section, reproduce the two branches and select the EUR-only report:

```sh
python -m recon.fork_drill out/chain > out/fork-pins.json
cmp evidence/fork-pins.json out/fork-pins.json
python -m recon.restatement_fork out/chain/ledger.duckdb out/chain/original.json out/chain/first.json out/chain/combined.json \
  --set-pin e314b3d84e73ef490310293061b87e7de32fae3ac43b3ab824b5b24040b084db \
  --head-pin 161be893d4bf276a9180abfbc62021ca3d3d82802b13a9f5869750e3537ac9d8 \
  --manifest base out/chain/base.parquet --manifest late out/chain/late.parquet \
  --manifest offset out/chain/offset.parquet --manifest usd-offset out/chain/usd-offset.parquet \
  --book mesa 2 evidence/statements/mesa-book-v2.json evidence/statements/mesa-book-v2.sig \
  --book orbit 1 evidence/statements/orbit-usd-book.json evidence/statements/orbit-usd-book.sig
PYTHONPATH=. python tests/fork_controls.py out/chain > out/fork-controls.json
cmp evidence/fork-controls.json out/fork-controls.json
```

The combined successor hash is `0bcf9f06536871630d68f74ca9d878a9c2d49e3c8c563945413d81d71a77b8fc`. Each call returns the selected report's own currency totals. Summing both reports would double count the same settlement.

### Replay a withdrawal at a reporting cutoff

A later withdrawal can end a report's eligibility while preserving the original approval and the historical basis for a prior choice. The synthetic selection authority admitted the EUR-only successor at 00:05 UTC, admitted the combined EUR/USD successor at 00:07, and withdrew the EUR-only successor at 00:08. Its journal attests completeness through 00:09.

Use the fork CLI and inputs above with the following additional option to evaluate the selected head one microsecond before withdrawal:

```sh
--authority evidence/authority-journal.json dfd05f001a0f2e68b8c86f3f567463f0cc626133e5e6bbef5bcc111ec1ae9208 2026-01-01T00:07:59.999999Z
```

At 00:08:00Z the same head is ineligible and the combined report is still selectable. The authority check validates the entire pinned journal, binds it to the verified successor inventory and applies its decisions in recorded order up to the inclusive cutoff. Each admission requires an already published head. Each withdrawal ends that head's eligibility permanently within this journal. An empty history at a cutoff authorizes no selection. A request past the attested horizon requires a new trusted journal. The caller obtains the decision-log pin independently, as with the inventory and report pins. The original fork CLI invocation continues to verify financial evidence alone.

From the repository root with the two-sibling fixture built in `out/chain`, replay the three end-to-end CLI decisions and compare their evidence:

```sh
PYTHONPATH=. python tests/authority_drill.py out/chain > out/authority-results.json
cmp evidence/authority-results.json out/authority-results.json
python -m unittest discover -s tests -p test_authority.py -v
```

The [authority journal](evidence/authority-journal.json) records the synthetic decisions. The [replay results](evidence/authority-results.json) show the exact revision, eligible heads, currency amounts and cutoff for each accepted selection.

### Extend the authority journal

Finance may need to reproduce a decision after the previous journal's coverage ends. The extended fixture covers 00:12 UTC. It retains all three prior decisions and adds the withdrawal of the combined report at 00:11. Pin both journals independently and pass these options to the competing-successor command above with the combined head:

```sh
--authority evidence/authority-extension.json 6d2fc8222a241786e36f4ee55e803cb1e3703947bcd0b8cf5b4130c3bff3055e 2026-01-01T00:10:59.999999Z \
--previous-authority evidence/authority-journal.json dfd05f001a0f2e68b8c86f3f567463f0cc626133e5e6bbef5bcc111ec1ae9208
```

Both snapshots must validate against the same verified publication inventory. The new horizon must advance, the original ordered decisions must match exactly, and every added decision must fall strictly after the prior completeness horizon. A later snapshot can also attest to a period with zero new decisions. Both digests come from a trusted caller. A successful comparison proves continuity between the supplied snapshots. Discovery of the latest authoritative snapshot remains external.

```sh
PYTHONPATH=. python tests/authority_drill.py out/chain --extend > out/authority-extension-results.json
cmp evidence/authority-extension-results.json out/authority-extension-results.json
```

### Publish and read the current journal

A single-host SQLite registry keeps the latest independently approved journal for
each inventory. From a trusted publisher, initialize the registry with
`recon.authority_store.publish(db_path, inventory_pin, verified_heads, journal, journal_pin)`.
To advance it, pass the preceding pin as `expected=previous_pin`. The head map
is keyed by verified publication digest and includes each publication's
`through` timestamp. Both initialization and advancement validate the pinned
document. Advancement also checks the prior history and completeness horizon.
The write transaction serializes contenders. A retry of the current parent and
child returns `replayed`. A stale parent fails. The registry keeps one current
row per inventory; preserve historical evidence separately.

Use `--stored-authority out/authority.sqlite 2026-01-01T00:11:00Z` with the
competing-successor command to select against the observed committed journal.
The reader captures one journal at lookup and rechecks its pin and eligibility
against the verified inventory. A later publication can advance the head during
financial replay. This design assumes trusted local storage and approved
publisher input. Process termination tests measure SQLite transaction recovery.
Machine power loss and replication remain outside this demonstration.

```sh
python -m unittest discover -s tests -p test_authority_store.py -v
PYTHONPATH=. python tests/test_authority_store.py
```

The second command races two, four and eight independent writer processes on
separate synthetic fixtures and prints winner counts, stale writes and elapsed
wall time including process startup. [Local observations](evidence/authority-publish.json)

After building the two-successor fixture above, run
`PYTHONPATH=. python tests/authority_drill.py out/chain --registry` to initialize
the registry, advance it once and replay the three financial selection cutoffs.

### Recover the authority registry against an external receipt

Record the receipt of the published registry in an independent trusted location.
It covers every inventory and its current parent and journal pins. A single
ordered SQLite query captures the committed rows for a logical JSON snapshot.
An intervening publication can make a snapshot and receipt disagree. Obtain a
matching snapshot at the intended recovery point before proceeding.

```sh
python -m recon.authority_restore receipt out/authority.sqlite
python -m recon.authority_restore snapshot out/authority.sqlite out/registry-snapshot.json
python -m recon.authority_restore restore out/registry-snapshot.json "$EXPECTED_RECEIPT" out/recovered.sqlite
PYTHONPATH=. python tests/test_authority_restore.py
```

Set `EXPECTED_RECEIPT` from the independently retained receipt for the desired
recovery point. Restoration rebuilds the registry in a private staging
directory, checks each journal against its pin, and checks the whole database
against the supplied receipt. Only then does it atomically install the recovered
database at an unused path. Use the recovered database with `--stored-authority`.

The [predeclared drill](docs/registry-restore-protocol.md) generates synthetic
inventories from the committed authority fixtures. It verifies every restored
head and advances the recovered registry. [Local results](evidence/authority-restore.json)
include the receipts, snapshot sizes and one timing per size. This workflow
loads all snapshot rows into memory, assumes trusted local storage with hard-link
support, and depends on an independent source for the latest authorized receipt.
It covers the authority registry only. Restore the financial ledger and
publication inputs separately.

### Recover the journal and its financial inputs together

For the two-successor fixture above, quiesce the financial writers, close and
checkpoint the ledger, and capture the published approval journal and all
financial dependencies in one backup. The registry stores the latest journal
for each inventory. The returned receipt binds the exact archive bytes, the
logical registry state, and the root and successor publication set. Retain this
receipt separately in trusted storage. The following paths start unused.

```sh
python -m recon.recovery_point capture out/chain evidence/statements out/authority.sqlite out/point.zip > out/point-receipt.json
python -m recon.recovery_point replay out/point.zip out/point-receipt.json \
  0bcf9f06536871630d68f74ca9d878a9c2d49e3c8c563945413d81d71a77b8fc 2026-01-01T00:10:59.999999Z
PYTHONPATH=. python tests/recovery_point_drill.py out/chain
```

The drill creates its own registry. Replay validates the archive, stages its
fixed-name members in a private directory, rebuilds the registry and verifies
the ledger, manifests, signed books and publication history using those staged
files. An ineligible selection raises an error. The archive digest can vary
between builds because it includes ZIP metadata and DuckDB file bytes. A
matched old receipt and old archive still describe a valid historical recovery
point. The caller establishes freshness. Capture assumes stable, trusted local
inputs and a checkpointed ledger. The WAL check detects an outstanding WAL at
capture start. It does not coordinate live writers. Timings include staging
and complete financial replay. See the [protocol](docs/coordinated-recovery-protocol.md)
and [sample output](evidence/coordinated-recovery.json).

### Request capture across a publication boundary

Use the guarded mode when a publisher may advance the journal between the
operator selecting a recovery point and the archive being written. Keep the
request immutable until capture completes.

```sh
python -m recon.recovery_point acknowledge out/chain evidence/statements out/authority.sqlite > out/request.json
python -m recon.recovery_point capture out/chain evidence/statements out/authority.sqlite out/guarded.zip \
  --request out/request.json > out/guarded-receipt.json
PYTHONPATH=. python tests/guarded_capture_drill.py out/chain
```

Acknowledgment and capture both take the warehouse ledger writer lock, followed
by a SQLite write reservation on the existing authority registry. Each checks
the twelve financial files and logical registry receipt. Capture retains both
locks through exclusive archive publication. An intervening journal advance
or financial replacement rejects the stale request before creating the archive.
The writer lock blocks the warehouse's normal apply and sign-off operations.
External publication, manifest and book producers must keep those inputs
immutable during capture or take the same lock. This is a single-host cooperative
protocol that reads all financial inputs on each request check, with no
cross-system or power-loss guarantee. The original offline capture remains
available for quiescent inputs.

The [protocol](docs/capture-quiescence-protocol.md) fixes the two interleavings.
The [local observations](evidence/guarded-capture.json) include two deliberate
100 ms overlap probes, process startup, synchronization and archive creation in
the elapsed capture window. That timing is a demonstration of contention.

Pass `--ledger-wait-ms 100` to `acknowledge` or to `capture --request` to
bound acquisition of the local ledger lock. A zero budget makes one immediate
attempt. A busy lock yields exit code 1 and JSON reason `ledger_lock_timeout`.
Retry the same retained request after the writer releases. If the underlying
financial boundary advanced, capture rejects it with `requested_boundary_changed`.
Omitting the budget preserves blocking acquisition. SQLite reservation, hashing
and archive creation run under their existing timing behavior.

Run `PYTHONPATH=. python tests/ledger_wait_drill.py out/chain` against the fork
fixture to reproduce the [deadline experiment](docs/ledger-lock-deadline.md)
and compare the [synthetic local measurements](evidence/ledger-lock-deadline.json).

Use `--reservation-wait-ms 150` on acknowledgment or requested capture to
share one monotonic acquisition deadline across the ledger and SQLite publisher
reservation. A busy ledger returns `ledger_lock_timeout`; a publisher timeout
returns `registry_lock_timeout` and releases the ledger. Zero allows one
immediate attempt at each stage. Keep the same retained request for a retry.
`--ledger-wait-ms` remains available for an independent ledger budget. The
deadline covers acquisition only; archive verification and publication can take
longer. Run `PYTHONPATH=. python tests/reservation_wait_drill.py out/chain`
on the fork fixture. [Protocol](docs/shared-reservation-deadline.md) ·
[Local timings](evidence/shared-reservation-deadline.json)

Run `PYTHONPATH=. python tests/holder_death_drill.py out/chain` against the
same fork fixture to interrupt a guarded capture after both locks are held.
Two independent callers retry the original request at the same destination.
The winner returns the receipt. After verifying the requested boundary, the
other caller reports the occupied path without rebuilding the archive. Exclusive
link publication still protects the final name if an independent writer races.
The drill kills the holder before staging begins. Recovery after a crash
between publication and delivery of the receipt is a separate failure boundary.
[Protocol](docs/holder-death-protocol.md) · [Local trials](evidence/holder-death.json)

If the final archive exists but the publisher exited before returning a receipt,
keep the independently acknowledged request and run
`python -m recon.recovery_point recover-receipt recovery.zip request.json`.
The command verifies each financial member, restores and checks the logical
registry, and returns a replayable receipt for the observed archive bytes.
It requires an immutable, trusted local archive. Different ZIP encodings of
the same approved input boundary can have different archive hashes. A killed
publisher can leave its private staging directory alongside the final archive.
[Crash protocol](docs/lost-receipt-protocol.md) · [Trial results](evidence/lost-receipt.json)

### Recover capture staging after a publisher exits

Run `python -m recon.recovery_point clean-stages PATH/point.zip` on a trusted
local POSIX archive directory. New captures allocate a destination-specific
private directory, mark it with the archive basename and hold an exclusive
directory lease through final publication and cleanup. The cleaner visits the
reserved namespace for that basename, skips live leases, and removes marked
idle stages. Its JSON output counts retired, active and unrecognized entries.
The final archive can remain in place and its recovered receipt still verifies.

Publishers and cleaners share a parent lock during stage initialization, lease
acquisition, and final marker/directory removal. Enumeration, marker validation,
and recursive payload deletion run outside that lock. A cleaner holds the stage
lease until retirement. If it dies mid-deletion, another pass can finish the
marked directory. Before unlinking the final marker, retirement records the target basename,
device and inode in a user extended attribute on the leased directory where
the filesystem supports it. A retry can use that attribute to remove an
empty directory after process death. It skips untagged directories, copied
attributes bound to another inode, and nonempty markerless directories.
New publishers also stamp the leased directory before writing its initial
marker. Cleanup can recover an empty stage if the publisher dies between
those two operations. Death directly after mkdir can still leave an untagged
directory. Those entries, older untagged stages and stages on filesystems that
reject the attribute remain available for manual inspection.
A concurrent readback that detects an archive metadata change can be retried
after cleanup. The protocol assumes cooperative writers on a trusted local
filesystem and does not authenticate arbitrary directory contents.

Run `PYTHONPATH=. python tests/capture_cleanup_drill.py out/chain` against
the fork fixture to exercise a killed publisher, a simultaneous live publisher,
an unrelated stage, a symlink and a second cleanup pass.
[Protocol](docs/capture-stage-cleanup.md) · [Local runs](evidence/capture-stage-cleanup.json)

To reproduce the shared-parent benchmark, extract the previous implementation
from the repository history and run three paired, process-gated comparisons:

```sh
git show a5bfe57a401aad2a482fa0621dbd820bc53f2b10:recon/capture_staging.py > /tmp/previous_capture_staging.py
PYTHONPATH=. python tests/shared_parent_drill.py --baseline /tmp/previous_capture_staging.py
```

The old and new publishers use separate destinations in the cleaner's parent.
Each pair observes whether publication finishes during a one-second pause in
recursive deletion. A separate interruption verifies retry after a cleaner dies.
The gate measures lock scope. Filesystem work, scheduler delay and contention
during stage initialization or final unlink can still delay unrelated writers.
[Measured trials](evidence/shared-parent-cleanup.json)

To interrupt the publisher immediately after marker unlink, replay the synthetic
archive and compare cleanup outcomes with the prior release:

```sh
git show 89034b3489ffcb95dc84bdacf8caa8418b8067ad:recon/capture_staging.py > /tmp/pre-retirement-tag.py
PYTHONPATH=. python tests/marker_unlink_drill.py out/chain --baseline /tmp/pre-retirement-tag.py
```

The paired drill requires a local filesystem with writable user extended
attributes. The attribute follows the inode and can be written by its owner.
The experiment covers process death on a trusted host. Power-loss durability
and shared-filesystem semantics require separate validation.
[Measured trials](evidence/marker-unlink-recovery.json)

To exercise both initialization boundaries against the previous release, use
the same synthetic fork fixture and a local filesystem with writable user
extended attributes:

```sh
git show ea4947322fca49309c5325e98543a84e5c5300ec:recon/capture_staging.py > /tmp/pre-initial-stamp.py
PYTHONPATH=. python tests/initial_marker_drill.py out/chain --baseline /tmp/pre-initial-stamp.py
```

Each trial interrupts a real publisher, runs cleanup twice, and retries capture
against the same destination. It verifies the retry receipt and replays both
currency balances. [Paired observations](evidence/initial-marker-recovery.json)

New publishers write the destination name to `.capture-target.pending` and
rename it to `.capture-target` after the write completes. Under an exclusive
lease, a cleaner may remove an abandoned pending marker only when the stage
has a matching inode-bound stamp, its sole child is a regular single-link
pending file, and the bytes are a prefix of the expected basename (including
an empty prefix). A mismatched **committed** marker still requires inspection
even when its contents are such a prefix. A process interruption between the
pending-file unlink and directory removal leaves a stamped empty directory
that the existing retry handles.

Run the empty and three-byte interruption comparison on the synthetic fork
fixture and a filesystem supporting user xattrs:

```sh
git show 537bbc15b9d7082394be1c3dd5497eb5e106ea5e:recon/capture_staging.py > /tmp/pre-pending-marker.py
PYTHONPATH=. python tests/initial_marker_drill.py out/chain --interrupted-write --baseline /tmp/pre-pending-marker.py
```

[Paired observations](evidence/interrupted-marker-write.json)

Run the concurrent cleanup drill against the synthetic fork fixture:

```sh
PYTHONPATH=. python tests/pending_marker_race.py out/chain --trials 3
```

A publisher pauses after writing the complete pending marker and before its
rename. Two cleaners each probe the occupied parent lock before the publisher
is killed. The first cleaner to acquire the stage lease waits for the other
cleaner to report an active lease. Two retry publishers then meet at the real
exclusive archive link. Each trial checks the winning receipt, recovered
financial files, both balances, and a separate destination's staging file.
Reported cleanup time spans SIGKILL through both cleaner process exits and
includes synchronization and scheduler delay. [Trial results](evidence/pending-marker-race.json)

To test a second failure during recovery, run each cleaner-death schedule on
the synthetic fork fixture:

```sh
PYTHONPATH=. python tests/pending_marker_race.py out/chain --trials 3 --cleaner-death fresh
PYTHONPATH=. python tests/pending_marker_race.py out/chain --trials 3 --cleaner-death survivor
```

Both runs stop the winning cleaner after it unlinks the pending marker and
before it removes the directory. An independent descriptor checks the inode
stamp and the occupied lease. In the fresh schedule a contender observes
the lease and exits before the winner is killed. In the survivor schedule
the contender has already discovered the residual and waits to claim it.
The measured interval starts at the cleaner kill and ends when the recovering
process exits. It includes process startup for the fresh case. Both runs check
the unrelated stage, repeated cleanup, exclusive archive installation, and
the financial replay. [Fresh results](evidence/cleaner-death-fresh.json) ·
[Survivor results](evidence/cleaner-death-survivor.json)

To exercise the ownership check after cleaner death, run the missing-stamp
and foreign-stamp drills on the synthetic fork fixture:

```sh
PYTHONPATH=. python tests/pending_marker_race.py out/chain --trials 3 --damage-stamp missing
PYTHONPATH=. python tests/pending_marker_race.py out/chain --trials 3 --damage-stamp foreign
```

Each trial verifies the stamped inode independently while the winning
cleaner holds the lease. After the cleaner dies, the drill removes or
replaces the stamp. Two fresh processes scan the residual. Each must report
it as unrecognized and preserve both the directory and its observed attribute
state. The fixture retains the original descriptor for a simulated operator
disposition, checks that a different empty inode is refused, then takes the
exclusive lease and removes the original empty directory. Ordinary automatic
cleanup has no access to this independent proof. Scan timings cover the
cleanup call inside each process and exclude interpreter startup. Both retry
publishers still compete at the archive link and the winning receipt is
verified against the financial replay. [Missing stamp](evidence/missing-stamp.json)
· [Foreign stamp](evidence/foreign-stamp.json)
