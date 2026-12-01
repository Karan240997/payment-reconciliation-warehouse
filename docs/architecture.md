# ADR 001: preserve observations and compute canonical versions
**Decision:** Store immutable source Parquet, bind the manifest ID to the exact staged content, preserve every distinct economic payload in DuckDB, and derive canonical events as highest unambiguous version per business ID. Group duplicates by economic payload; first delivery time is observation metadata, not a different financial effect. A version with two conflicting economic records is quarantined and cannot win; an affected close remains blocked even if the prior valid version yields a zero variance.

**Why not last-write-wins?** Replaying a different upload order would rewrite financial history, and trusting a conflicting equal version produces unpredictable canonical rows.

**Failure boundary:** Staging happens inside the write transaction. The run receipt and all visible serving-view inputs commit together. Real subprocess termination at stage and merge leaves the prior database snapshot unchanged. Independent processes serialize all writes with a local advisory file lock, which is deliberately global rather than a distributed partition lock. DuckDB local database plus a host file lock is not a BigQuery/Airflow production coordination strategy.

**Close math:** Currency is never aggregated with another currency. Positive variance is canonical captures less refunds and fees minus processor statement. Preserve negative differences, and use the per-processor, batch and currency tuple. Fault tests show a two-day-late correction resolving an initially nonzero close. The financial view is paired with the revision and sign-off history described below.

**Independent oracle:** The synthetic financial journal updates balances as signed deltas at fixture creation and independently retains expected latest rows. It produces the deposit statement with five known disturbances; the warehouse uses none of the oracle's latest rows or disturbance labels during processing. It must reproduce both values and full canonical row tuples, not just headline totals.

**Cloud follow-on:** Use expiring BigQuery staging and receipt tables; derive dirty batch keys from both prior and new event states and require a per-processor writer lease/fencing token before merge. Quarantine conflicting versions before a version-aware merge; a simple incremental `MAX(version)` is not enough to retract a now-disputed published version. Run independent BigQuery integration at bounded bytes per query, compare uncached and equal-window dry run + billed bytes separately, and never extrapolate those from DuckDB. Spark validation, Airflow backfills and native BigQuery execution remain unmeasured. The local GoogleSQL rehearsal and its complete-row acceptance criteria are documented in [the parity harness](../sql/bigquery/README.md).

## ADR 002: commit the approval trail with the source receipt

Every affected processor, currency and settlement batch retains an effective date and a sequence of immutable financial revisions through the application. A row records the canonical and quarantined content fingerprint, variance, status, source event/version references, manifest SHA-256 and the reason the row exists. The fixture assigns one settlement date to each batch identity. A transport retry cannot reset an approval. Two offsetting monetary changes still revise the close because the source fingerprint changes even when net cash does not.

A correction carries its provenance to both the previous and new batch when it moves a financial event. Each distinct source change advances the affected close once per manifest. A sign-off cites an existing balanced revision, copies that revision’s manifest binding and stores the supplied reviewer and reason. A different reviewer cannot overwrite the approval. Concurrent approvals and ingest workers serialize under the existing local writer lock. The ledger, all affected history rows and the source receipt commit atomically. This protects against worker death at the moment immediately before receipt publication.

Revision numbers reflect the actual observation order. Two different legal delivery orders can legitimately leave different historical timelines while producing the same canonical financial result. Duplicate retries against the same history must give the same timeline. An existing database created before history support acquires a clearly labeled baseline derived from its committed receipt-set digest. No historic reviewer decisions are reconstructed. Synthetic reviewer names have no authentication semantics. Production use would need authorization, tamper-resistant storage and distributed writer coordination.

**Regression: conflicted net can still balance.** A contradictory correction
can change the event's close key. Previously, the blocked set contained only
keys carried by the contradictory payloads, and the result was driven by a
join of canonical journal rows and statements. That left a balanced fallback
close unblocked and hid targets without statements or canonical rows. The
blocked footprint now includes the current canonical key for any conflicted
event, and the result domain is the union of journal, statement and blocked
keys. This is intentionally conservative: a conflict remains visible even if
its version is superseded. Operator resolution, not a new arbitrary version,
would clear that ambiguity in a production design. A missing statement yields
a null signed variance so investigation cannot mistake lack of evidence for an
exact balance.

Revision capture also collects older observation keys for staged IDs, not only
current canonical/quarantined memberships. The fallback can be neither until a
conflict is revealed. Without that footprint the current SQL view would
quarantine the close while its approval timeline stayed stale. Fingerprint
comparison avoids reopening unaffected historical keys from the wider scan.

## ADR 003: separate correction discovery from target date replacement

A new version can move a capture across dates and processors. A conflicting
version can additionally restore an older location. For the reference drill,
discover touched dates conservatively from incoming payloads and all retained
locations of those event IDs. Compute winners and quarantine with the native,
unpruned warehouse views. Publish a complete image per affected date, not a
slice of the touched processor/currency keys, then compare exact canonical and
close rows to the complete view. The exercise demonstrates why a lower
scanned-byte count without parity is not a correctness result.

This conservative finder may include superseded locations, trading extra
reads for predictable safety. The replacement here is an in-memory model,
not a cloud transaction. A production design must bind discovery, complete
images and publication to the same manifest/snapshot, fence writers and
verify retry behavior and query costs independently.
