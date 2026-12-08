# Synthetic multi-batch statement verification

## Frozen protocol

Start at `1c67bd28d7fc15d160ce02c8353b387530f7c383` on seed 173. Use the fixture amounts already published for Mesa EUR batches 01 and 02, respectively 3,352,171 and 3,724,902 minor units. The detached Ed25519 signature covers the exact bytes of the JSON book, including its issuer and all rows. The separately pinned raw public key for this synthetic Mesa issuer is `6984a9384b110fc60a4031ef7f408194d6c9c93508e5e435acb071d21945f14d`. The ephemeral private key was discarded after signing the fixture.

Select the requested close by batch, processor and currency. Verify the signature under the pin for the requested processor, require the document issuer and each entry's processor to match that processor, and reject duplicate scopes anywhere in the book, including other batches. Require exact integer amounts. A successful replay must match the selected deposit and the signed warehouse revision from both retained files.

Test both published entries. Include a wrong signing key, changed bytes, wrong declared issuer, duplicate nonselected scope with a valid signature, a missing target and a validly signed wrong deposit. Check compatibility with the previous single-statement option. Run the full unit suite, local parity and three full local replays of the same approved Mesa EUR batch 01. Time each replay after setup and publish the median with conditions. Preserve the source database checksum.

The book contains published synthetic amounts. The key represents a test issuer; its trust binding is pinned in the verifier. It supplies no evidence of an external processor's identity or independently determined economic settlement. Freshness, key rotation and revocation are outside this protocol.
