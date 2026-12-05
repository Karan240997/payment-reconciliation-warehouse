# Statement contract recovery drill

Start from an existing reconciled and signed synthetic close. Reopen the same database with a replacement statement contract containing a changed existing deposit and a new close key. Capture any rejection and compare the set of statements, the visible close snapshot, receipt count and approval history. Repeat with an exact superset and two overlapping initializations of a fresh database. Success means only the winning complete contract is observable and a matching retry succeeds.

Use local DuckDB and keep the BigQuery parity exercise independent. Run the full regression suite and the 100,000-event demo. Track state preservation separately from elapsed time.

## Reproduce

```sh
python -m pip install -r requirements.txt
python -m unittest discover -s tests -p test_statement_contract.py -v
python -m unittest discover -s tests -v
python -m recon demo --output statement-contract-demo
```

On the original implementation, the signed USD statement held 325 minor units. An initialization containing a proposed USD deposit of 326 and an extra EUR deposit of 100 raised an error, yet the new EUR key remained visible as a second close with variance −100. An exact superset could also be accepted. The original approval log gave no reason for either change.

Initialization now takes the existing writer lock, starts a database transaction, and inserts rows only for a new statement contract. Existing databases are checked for exact equality; schema setup, inserts and the stored-value check commit together. Identical rows and reordered retries are accepted. Once initialized, an empty contract stays empty.

Six focused cases exercise a rejected change against a signed close, conflicting deposits on first use, rollback on a database constraint error, lossy conversion to integer minor units, an empty contract and two competing initializers. The signed-close case compares the complete canonical snapshot, receipt count and approval timeline before and after each rejected proposal. These checks cover local DuckDB with the project writer lock. Changing a real statement would require a separately authorized versioned correction; this initializer does not reconstruct or repair a previously altered warehouse.
