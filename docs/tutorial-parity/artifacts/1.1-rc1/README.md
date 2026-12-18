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

## Installed packages

Each wheel passed `pip check`, version and import-path checks, and isolated
CPU `tclean` with a separately installed measures snapshot. The Mac source
distribution built with NEON FFTW 3.3.11 and passed the same task smoke on
CPython 3.12. The hosted Linux rehearsal tested its source build on CPython 3.12.

Switching between published RC3 and rehearsal RC1 in separate CPython 3.12
environments preserved the fixture tree. After MSv2 → MSv4 → MSv2 conversion,
all 1,058 rows matched on DATA, FLAG, WEIGHT and UVW when keyed by time,
antenna pair, field and channel frequencies. The converter reports metadata
that the MSv4 profile omits.

| Host | Python | Standalone focused tests passed | Skipped |
| --- | --- | ---: | ---: |
| Debian 13 x86-64 | 3.10.21, 3.11.16, 3.12.14 | 101 | 79 |
| macOS 27.2.1 arm64 | 3.10.22, 3.11.18, 3.12.12 | 103 | 77 |

The [test record](focused-tests.json) lists the CPython 3.12 cases and JUnit
digests. The standalone suites skip cases requiring CASA or external fixtures.
Both hosts passed the 65 RC3 core checks, including both variants of the newly
parameterized MSv4 model group test. Gatekeeper was enabled and showed no
first-import or task warnings or blocks. This was a previously used Mac mini.
A fresh Mac and macOS 11 remain unverified.

The Mac also ran the ten 1.1 test modules under CASA 6.7.6.14 with the
installed RC1 wheel and staged test data. All 110 cases passed. Together
the two Mac runs cover all 180 distinct cases, including the 77 skipped
in the standalone run.

## Imaging and tutorial scope

The installed Mac wheel passed the numerical, mask and beam comparisons on
all 14 T1.5 CPU and Metal rows. The raw inventory passed 12. CASA kept an
extra `.gridwt` directory for both global-density cubes
([#980](https://github.com/bglenden/casa-rs/issues/980)).

The [measurements](guides.json) preserve 15 unaffected guides from
[1.0 RC3](https://github.com/bglenden/casa-rs/tree/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3).
All 15 candidate script hashes match the RC3 inventory. The original build
identifiers, timings and 122 paired plots remain attached to those runs.
The seven new guides and five affected earlier guides require fresh native
results. No carried run counts as execution of the RC1 wheel.
