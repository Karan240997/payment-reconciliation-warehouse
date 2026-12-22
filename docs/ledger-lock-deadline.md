# Bounded ledger lock waiting

Predeclared local drill for guarded recovery. Fix these controls before recording results.

1. Build the existing synthetic two-successor fixture. Initialize the registry and acknowledge its twelve financial files while the ledger lock is idle, with zero wait.
2. Have an independent process acquire and signal ownership of the warehouse writer lock. While it holds the lock, attempt guarded capture three times each with budgets of zero and 100 milliseconds. Check the rejection reason, elapsed lock-call time, and absence of an archive after every attempt. Apply the 100 ms minimum to positive deadlines. Report upper observations without a scheduler-dependent upper-bound assertion.
3. Release the writer and retry the original request with zero wait. Restore the archive at 00:09 UTC and check exact deposits of EUR 3,724,902 and USD 3,360,135 minor units.
4. Preserve the existing change-of-boundary and concurrent registry publication regressions. Verify bounded waiting succeeds if the writer releases before a positive deadline.

The budget covers only acquisition of the cooperative local ledger lock. SQLite reservation, file hashing, archive creation, replay and scheduling have independent latency. No production, cloud, or cross-host performance inference.
