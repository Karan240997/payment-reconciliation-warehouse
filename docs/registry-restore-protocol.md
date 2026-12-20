# Registry recovery experiment, December 19

Use the published three-decision authority journal and its four-decision
extension. Build two registry sizes, one and 128 inventories, using deterministic
inventory identifiers derived from their indices. Retain a receipt independently
from the snapshot. Advance the first inventory after the first snapshot.

Require the older snapshot to fail restoration against the later receipt.
Restore a new snapshot to an unused path and check every journal and pin.
Verify the restored first inventory accepts its next legal extension.
Record snapshot bytes, restore wall time and counts. The timed interval starts
before loading the snapshot and ends when the new registry can be opened.
One run per size on local SQLite measures the complete restore, including
file and database work. It cannot establish a throughput or availability target.
