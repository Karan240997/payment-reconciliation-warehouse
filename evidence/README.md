# Verified local run
- Source SHA: `7c89f8727a1f40489f11f75352e20569796f5ec6`.
- Command: `OPENBLAS_NUM_THREADS=1 python -m recon demo --output /tmp/recon-173`.
- Machine: hosted Linux x86-64 container; AMD EPYC 9V74 host CPU, 9 logical CPUs visible, roughly 9.7 GiB RAM visible. No CPU isolation or repeatable latency guarantee.
- Browser: Chromium 158, offline desktop (1280×800, keyboard) and mobile (390×844, pointer), Playwright 1.62.0. Replayed the late correction, filtered five signed variances and one separate quarantine, and checked that no browser errors, network requests or horizontal page overflow occurred.
- Raw output: [seed-173 report](local-seed-173.json). Wall time is one observed end-to-end run, including fixture generation, three independent databases and validation. It is not production throughput, a repeatable latency guarantee or a cloud comparison.
- Canonical digest covers the full ordered canonical rows. Re-running the same fixture should produce the same canonical digest, signed variances and event counts; wall time and host metadata can differ.

## Approval history extension

[Full seed-173 proof with a separate post-approval correction drill](approval-history-seed-173.json). Run `OPENBLAS_NUM_THREADS=1 python -m recon demo --output out` on a fresh directory and `python -m unittest discover -s tests -v`. The output contains the full fixture's row digest and signed differences plus a three-row timeline for the dedicated approval fixture. One worker exits after the pending history insert, two processes retry the same manifest and a stale reviewer command is tested against the superseding revision. The original single run's runtime is informational. Production throughput and cloud billing have not been measured.
