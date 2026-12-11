# Complete historical approval batch protocol

Freeze the two existing policy-1 decision checkpoints in the canonical index below. Its independent SHA-256 is `15a6798b61a754ea1d80eed8c622005d6cce3f14e97cc54bc5d20963b4ac1488` using compact JSON, sorted keys and no trailing newline.

```json
{
  "version": 1,
  "checkpoints": [
    "604b330e6aa29f2bdc1e5f0930fd342d9b24db4d11661debf281826c5d965f04",
    "b6fb05b802da85519b077cbc78c82707a399f3b31c577c546957353ab0296b1e"
  ]
}
```

A bundle must contain exactly those two historical decisions, which represent two signing-key versions for one 834-event Mesa EUR close and one revision. Derive ordered source identities from each decision's authenticated record. Store each shared delivery once by its content digest, verify both approvals against the previous single-bundle verifier, and report unique rows and decisions separately. Independently pass the index pin to the auditor. Withholding a listed approval, replacing it with another approved decision, rehashing a smaller batch, substituting a shared delivery, and duplicating archive members must fail. Leave existing single bundles usable.

Generate the single bundles from the seed-173 synthetic demo. Compare their total stored byte size with the batch, then measure three new-process pack and verify pairs, including CLI startup. Reverse input order and require identical batch bytes. Preserve the ZIP and previous published output on rejected input. Execute the audit on a fresh CI runner that receives only the batch ZIP and trusted verifier code and pin. Report the actual storage change, rows, decisions, distinct close revisions, replay timings and limitations. This experiment measures transfer deduplication; every decision still receives its own financial replay in private temporary storage.
