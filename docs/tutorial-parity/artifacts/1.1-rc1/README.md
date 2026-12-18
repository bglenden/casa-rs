# casa-rs 1.1 RC1 qualification

Truth class: current descriptive
Last reality check: 2026-12-18
Verification: just docs-check

**Qualification in progress.** The candidate is untagged. This branch collects
evidence for [#2818](https://github.com/bglenden/casa-rs/issues/2818)
at [7c333f5e85](https://github.com/bglenden/casa-rs/commit/7c333f5e85b7838c899d66bbcab7f084a4c03660)
on `release/1.1`. Publication requires owner approval.

## Rehearsal

[Release CI](https://github.com/bglenden/casa-rs/actions/runs/50354230336)
passed all eight jobs. [Python Release](https://github.com/bglenden/casa-rs/actions/runs/50354234277)
built six wheels, a source distribution and two FFTW files. Publication was skipped.
The [package record](final-package.json) contains the nine sizes and SHA-256
digests, the three archive digests, the workflow job IDs and the receipt.

All three GitHub Actions ZIP files matched their reported lengths and SHA-256
digests. Both copies of each FFTW file matched byte for byte. The six wheels and
source distribution each contained version `1.1.0rc1` and the required license
and third-party notices. The release helper verified the same bundle on
Linux x86-64 and Apple silicon.

```text
8563a743529a8ccb9922c2d0fbbbcf9de55e7b4974c1c8a6978c417329b7efbb
```
