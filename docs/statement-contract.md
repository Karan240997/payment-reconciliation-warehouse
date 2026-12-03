# Statement contract recovery drill

Start from an existing reconciled and signed synthetic close. Reopen the same database with a replacement statement contract containing a changed existing deposit and a new close key. Capture any rejection and compare the set of statements, the visible close snapshot, receipt count and approval history. Repeat with an exact superset and two overlapping initializations of a fresh database. Success means only the winning complete contract is observable and a matching retry succeeds.

Use local DuckDB and keep the BigQuery parity exercise independent. Run the full regression suite and the 100,000-event demo. Track state preservation separately from elapsed time.
