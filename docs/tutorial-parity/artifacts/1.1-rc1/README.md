# casa-rs 1.1 RC1 qualification

Truth class: current descriptive
Last reality check: 2026-12-18
Verification: just docs-check

**[v1.1.0-rc1](https://github.com/bglenden/casa-rs/releases/tag/v1.1.0-rc1) is published as a GitHub prerelease.**
The [reviewed multi-beam flux correction](irc10216.md#independent-review-and-regression-checks)
merged via [#2820](https://github.com/bglenden/casa-rs/pull/2820) and
[#2821](https://github.com/bglenden/casa-rs/pull/2821). See the
[release checkpoint](https://github.com/bglenden/casa-rs/issues/2818).

## Public release verification

The annotated tag points to `8f60772129785081eec1a142be7dca28cba6457f`.
The [tag workflow](https://github.com/bglenden/casa-rs/actions/runs/50528349258)
selected `mode=reuse` for rehearsal `50429171296` and verified its digest.
GitHub published nine files. The build jobs and PyPI upload were skipped.

We downloaded all nine files from the public release. Each size and
SHA-256 matched the rehearsal, and `release_candidate.py assets --digest`
verified the bundle. See [the checksums and install results](final-package.json).

Using the [published install command](https://github.com/bglenden/casa-rs/blob/v1.1.0-rc1/docs/install.md#install-a-python-wheel)
with verbose logging and the pip cache disabled, we verified the download
URL and wheel digest in fresh environments. Both installed `1.1.0rc1`,
passed `pip check` and ran CPU `tclean` from the installed wheel with a
private measures snapshot and no external commands on PATH. One major
cycle wrote the PSF and residual images on each host.

| Host | CPython | pip | Public wheel |
| --- | --- | --- | --- |
| Apple silicon | 3.12.12 | 25.0.1 | `macosx_11_0_arm64` |
| Linux x86-64 | 3.12.14 | 25.0.1 | `manylinux2014_x86_64` |

On the Mac the first virtual environment failed during `ensurepip` because
the uv launcher could not locate Python’s `encodings` module. We created a
fresh environment with the resolved CPython executable. Gatekeeper was enabled.

## Rehearsal at `8f60772129`

[Release CI](https://github.com/bglenden/casa-rs/actions/runs/50429168436) passed all eight jobs.
[Python Release](https://github.com/bglenden/casa-rs/actions/runs/50429171296) built and tested the
wheels and source package with publication skipped. We checked the three
downloaded archives against GitHub's digests, then verified all nine files.
The [package record](final-package.json) includes individual sizes, hashes,
job IDs and the [annotated tag receipt](release-tag.txt) for this candidate. The bundle SHA-256 is
`2015c55903ebe14ac0eceb04251a3aabd2644e0643fef44793d8ce5b99da6ca7`.

Fresh macOS arm64 and Linux x86-64 environments passed dependency,
installed version, binary identity, isolated `tclean` and
[flux checks](imstat-wheel.json) on CPython 3.10, 3.11 and 3.12. Gatekeeper
was enabled on the Mac. We switched between published RC3 and the rebuilt
RC1 on both hosts without changing the fixture. The Mac CPython 3.12 source
build passed with the verified, unchanged NEON FFTW library. The hosted
Linux build tested the source package on CPython 3.12.

For source builds, use an empty `CARGO_TARGET_DIR`. Our first attempt
shared this directory across rehearsals. Cargo reused the earlier
`casa-imageanalysis` library and produced a byte-for-byte copy of the old
extension. It passed `tclean` but omitted multi-beam flux. All five changed
Rust files in the archive match the reviewed commit. Building that same
archive in an empty target directory passed all 13 flux checks.

Only the `imstat` implementation, its tests and the CASA behavior notes
changed since the [first rehearsal](https://github.com/bglenden/casa-rs/blob/3404c0b3ad4664e960caeb0730e489454444fb2a/docs/tutorial-parity/artifacts/1.1-rc1/final-package.json).
The [replay on both IRC+10216 noise cubes](irc10216.md#rebuilt-wheel-verification)
restored flux and preserved the RMS used for subsequent imaging. The
remaining package, conversion and imaging evidence below retains its
original build identifier. Only the new receipt applies to this candidate.

## Original package checks at `7c333f5e85`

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

The first rehearsal Mac wheel passed the numerical, mask and beam comparisons on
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

The first four pairs retain their original build and times. The [IRC+10216 flux replay](irc10216.md) used the new binary on both saved images. The IRC+10216 run and subsequent guides use a private copy of the measures snapshot with the VLA runtime tables added. The initial attempt lacked gain curves and is excluded from timing.

We reviewed 12 of 12 planned RC1 runs, including 9 fresh pairs
and 3 native runs against archived CASA products.
The 15 carried runs retain their original build identifiers and timings.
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
