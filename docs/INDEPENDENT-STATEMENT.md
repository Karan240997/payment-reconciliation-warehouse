# Independent synthetic statement check

Freeze the following evidence before running the experiment. The independently supplied test input is one synthetic Mesa EUR statement for batch mesa-EUR-01, with a deposit of 3,352,171 minor units. Its exact JSON file digest is `0cb9bc1fddfb8884f59ded010ad7e7b703d244673e4adf5e11acdfb373d9b424`. The amount comes from the already published seed-173 example. Keep this fixture separate from the warehouse and its runtime generator.

Run the existing signed revision 2 replay with both original manifests and the statement. Require the expected statement digest, exact scope, exact integer deposit, matching stored contract and matching reconstructed signed fingerprint. Reject a substituted statement with the original pinned digest and an independently pinned statement with a different deposit or key. A matching statement alone must not verify a damaged journal. Preserve the behavior of historical replay without a supplied statement.

Time three complete, local statement-backed replays after database setup. Compare outputs, verify the source database remains unchanged, run the regressions and local SQL parity. This checks reproducible content and financial agreement against a caller-trusted digest. Authenticating a real processor or its signing key remains outside this synthetic experiment.
