# casa-rs 1.1 RC1 qualification

Truth class: current descriptive
Last reality check: 2026-12-18
Verification: just docs-check

**Qualification blocked.** [IRC+10216](irc10216.md) exposed a missing `imstat` flux on cubes with per-channel beams. The [reproducer](imstat-control.py) fails on the installed RC1 and RC3 wheels. The 18 previously reviewed guides are shown separately below. Eight guides have yet to run. No tag has been created.

This branch collects
evidence for [#2818](https://github.com/bglenden/casa-rs/issues/2818)
at [7c333f5e85](https://github.com/bglenden/casa-rs/commit/7c333f5e85b7838c899d66bbcab7f084a4c03660)
on `release/1.1`. Publication requires owner approval.

A [separate fix and rerun plan](irc10216.md#separate-flux-correction) has [passing local controls](imstat-fix.json). The rehearsal artifacts below still exhibit the defect.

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

The [imaging checks](imaging.md) show no regression from RC3 across the
beam, PSF cutoff, mask, iteration and 143 deconvolution cases. Both
wheels passed 109 deconvolution cases, failed the same 30 and skipped four.

The owner approved [three paired fields](alpha-control.py) in place of
the earlier 534-pixel MT-MFS probe because its exact inputs were unavailable.
All 508, 515 and 472 distinguishing pixels agreed with CASA for both alpha
products. The fields overlap and cover 582 distinct coordinates. The
maximum alpha or error NRMS was below 2.25 × 10⁻⁷.

The [comparison](comparison.md), [guide index](guides.md) and
[measurements](guides.json) preserve 15 unaffected guides from
[1.0 RC3](https://github.com/bglenden/casa-rs/tree/c812e28920db7d2fddb425a9cbdf3826bd5929d3/docs/tutorial-parity/artifacts/rc3).
All 15 candidate script hashes match the RC3 inventory. The original build
identifiers, timings and 122 paired plots remain attached to those runs.

### Tutorial progress

IRC+10216 required a private copy of the measures bundle supplemented with
`nrao/VLA` from the full Mac CASA runtime. The compact bundle lacks
`GainCurves` and the `3C286_A.im` flux calibrator. The initial attempt
stopped before the measurements and is excluded from timing.

Three fresh pairs cleared review. The fourth is [blocked](irc10216.md).
The remaining eight runs are on hold.
The [oracle inventory](oracle-archives.json) preserves reference hashes.

CASA warned that its leap-second table was old. All 41 rows and four
columns of the trimmed snapshot’s `TAI_UTC` table matched the full CASA
runtime table on this Mac. Both end at 37 s on MJD 57754.

## Reproducing Antennae Band 7

The RC1 registry URL returned HTTP 404 on both hosts. With owner approval,
we kept the release commit and staged the same archive listed in the
[Rust test data catalog](../../../../dev/casa-test-support/src/test_data.rs).
For a clean cache, set `DATA_ROOT` to the directory supplied to `--data-root`.
Run this before invoking the guide with `--download`.

```sh
(
  set -eu
  dir="${DATA_ROOT:?Set DATA_ROOT}/alma_antennae_band7_imaging"
  mkdir -p "$dir"
  cd "$dir"
  file=Antennae_Band7_CalibratedData.tgz
  base=https://bulk.cv.nrao.edu/almadata/public/casaguides/Antennae_Band7_6.6.6
  sha=1976fea9239dea06c144c963c3750b03e7c53e82787f0a3c46b72fe17b5df339
  test ! -e "$file"
  curl -fL --retry 3 "$base/$file" -o "$file.partial"
  test "$(wc -c < "$file.partial")" -eq 912711095
  printf '%s  %s\n' "$sha" "$file.partial" | shasum -a 256 -c -
  mv "$file.partial" "$file"
)
```

The [separate registry patch](antennae-registry.patch) adds the versioned
NRAO directory and pins that digest. It passed the registry and Jupytext
checks and all 38 tutorial tests in a scratch copy. The patch is unapplied
on the release branch.
