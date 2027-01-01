# Release process

Truth class: normative
Last reality check: 2026-12-30
Verification: just docs-check

## Define the release scope and milestone

Before feature freeze, record the public Python and CLI interfaces, MSv2 and
MSv4 behavior, and saved parameter profile compatibility. State the compatibility
commitment for each published public API. Decide which channels will receive
the release, including GitHub, PyPI, and crates.io as applicable.

Record the supported platforms, minimum OS or runtime versions, and tested
Python versions. Distinguish bundled wheel support from source-build support.
Review upstream Python end-of-life dates when choosing which versions to test
or keep as legacy targets.

1. Create a GitHub milestone named for the release version.
2. Create an issue for each new piece of functionality required for the
   release and assign it to the milestone. Give each issue a concrete done
   condition.
3. Review every open issue in the repository.
   - Close issues that are no longer relevant. Record the reason in each issue
     and link to any fix or replacement.
   - Assign issues required for the release to its milestone.
   - Leave other relevant issues open.

## Documentation cleanup

Remove material that is no longer relevant and could confuse humans or aliens.
Review each document in the repository and decide what to do with it.

1. Delete documents that mislead readers by describing outdated behavior or
   abandoned work. Preserve useful historical rationale under step 2.
2. Archive historical documents when they explain why the code works as it
   does and that explanation is likely to be needed again. Remove them from
   active documentation and save a commit-pinned link in the relevant issue or
   pull request. If the explanation can be recovered by reading the code,
   delete the document.
3. Keep documents that constrain how new code or processes should be written,
   including accepted architecture decision records (ADRs).
4. Keep documents that describe or support ongoing work, such as the
   [CASA (C++) bugs record](CASA%20(C%2B%2B)%20bugs.md).
5. Read all retained documents. Update them to reflect current behavior and
   accepted intentions, and repair affected links and navigation.

Ask the repository owner about any document that fits none of these categories.
Include its path and what is unclear before changing its disposition.

Before qualifying the candidate, review the release-facing documentation.

- Check the root `README.md` and `docs/install.md` against the release scope.
  Verify the install commands, supported platforms and Python versions,
  runtime data requirements, known limitations, and upgrade and rollback links.
- Review and refresh the complete CASA task and tool compatibility inventory
  (`resources/casa-compat/casa-6.7.6.14/inventory.json` and
  `resources/casa-compat/casa-6.7.6.14/unimplemented.json`) using
  `scripts/test-casa-inventory.sh` and `python3 scripts/check-casa-inventory.py`.
  Verify that newly implemented tasks and tools move out of the unimplemented
  lists, remaining unimplemented items have accurate categories and reasons,
  and `README.md` matches the release scope.
- Review `frontends/casars-python/README.md` separately. It supplies the Python
  package description used by the distribution metadata.
- Edit `AGENTS.md` when its standing contributor rules change.
  Record release procedures here and use the milestone or release notes for
  current release status.

Land documentation fixes on `main` through PRs. Include the relevant
edits when preparing the next candidate. Run `just docs-check` on the edits.

## Choose the candidate branch

Use `main` for shared code and documentation work. For a new series,
prepare and rehearse on `main` if it can stay focused on the release.
Use a temporary candidate branch if the versioned candidate needs to
be kept separate. Create the long-lived `release/<major>.<minor>` branch
at the first publication tag, or earlier when the team needs a shared
stabilization branch before it can publish.

Use an existing release branch for the series' RCs, final release,
and compatible patches. For 1.0, that branch is `release/1.0`. While
`main` is focused on 1.0, use `release/1.0` as a versioned rehearsal
snapshot. Refresh that snapshot in one preparation PR when the next
candidate is ready to qualify. Once `main` moves on to the next release,
select the fixes and preparation that belong on the release branch.
Each tag continues to point to the commit published for that version.

## Review fixes on later branches

Before preparing each RC, final release, or patch, compare the starting
commit with the latest remote tips of `main` and any branches targeting
later releases. Repeat this review even when advancing from one RC to
the next or promoting an accepted RC to final.

1. Review commits, PRs, and linked issues for important fixes missing
   from the candidate. Prioritize incorrect scientific results, data loss
   or corruption, crashes, security issues, and installation or compatibility
   regressions. Check whether the affected code ships in this series and
   whether an equivalent fix is already present under a different commit.
2. Present the relevant fixes to the repository owner together. For each,
   link the PR or commit, explain the impact of deferring it, identify
   dependencies and backport risks, and recommend inclusion or deferral.
   Ask which fixes to include and wait for an explicit decision before
   importing them or proceeding with an unresolved choice.
3. Record the candidate and branch revisions reviewed and the owner's
   decisions in the release PR or milestone. If no important fixes apply,
   record that finding and continue. Bring approved fixes and their
   regression tests into the preparation PR and qualify the resulting
   candidate.

## Rehearse and qualify the candidate

Use this sequence for each RC, patch or final that requires full
qualification. For an unchanged accepted RC, follow
[Promote the RC to final](#promote-the-rc-to-final). Keep the commit
untagged throughout rehearsal, including in the local checkout.

See [Install](install.md) for checkout builds and published wheels. Run
`scripts/release.sh --help` for the release script's gates and options.

1. Start with the [review of fixes on later branches](#review-fixes-on-later-branches).
   Select the `main` revision that supplies the release work. If the
   candidate uses a separate branch, bring in the applicable changes
   together. When the candidate is meant to contain all the selected
   `main` work, compare the complete trees and check that any differences
   are intentional, such as the workspace version. Set the version and
   versioned workspace dependencies in `Cargo.toml`. Refresh `Cargo.lock`
   with `cargo metadata --format-version 1`. Land the preparation through
   a PR when using `main` or an existing release branch. Push only branch
   refs during preparation. The
   [release script](https://github.com/bglenden/casa-rs/blob/main/scripts/release.sh)
   creates a local tag when it bumps the version. Prepare the versioned commit
   directly for this workflow.
2. Run the [Python Release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
   manually on the candidate and download its Linux `x86_64` wheels
   (`manylinux2014` with glibc 2.17), source distribution, and accompanying
   FFTW source (`fftw-3.3.11.tar.gz`) and build recipe (`scripts/build-fftw.sh`)
   from Actions. Confirm that publication was skipped.
   - **Preferred macOS wheel route (local Apple silicon):** Because GitHub's
     hosted macOS `arm64` runner pool is frequently capacity-constrained,
     building and smoke-testing the `macosx_11_0_arm64` (`cp310`–`cp312`)
     wheels locally on an Apple silicon Mac from the exact candidate commit is
     the preferred path for future releases (if the hosted `macos-arm64` job is
     still queued after Linux `x86_64` and `sdist` finish, download the Linux
     and `sdist` artifacts and cancel the rehearsal workflow run):
     1. Build static NEON FFTW in a clean scratch prefix under `target/` using
        `MACOSX_DEPLOYMENT_TARGET=11.0 bash scripts/build-fftw.sh <prefix>`.
     2. With `MACOSX_DEPLOYMENT_TARGET=11.0`, `CMAKE_OSX_DEPLOYMENT_TARGET=11.0`,
        and `PKG_CONFIG_PATH=<prefix>/lib/pkgconfig`, build the `cp310`, `cp311`,
        and `cp312` `aarch64-apple-darwin` release wheels with `maturin build --locked`
        against `frontends/casars-python/Cargo.toml`.
     3. Inspect the extracted `_core*.so` (`otool -L` links only `/usr/lib/...`
        and `/System/Library/Frameworks/...`, `otool -l` shows
        `LC_BUILD_VERSION` `minos 11.0`, `nm` confirms NEON `n1fv_*` symbols)
        and run `scripts/test-release-python-wheels.sh` across CPython
        3.10–3.12.
   - Alternatively, if the hosted Apple silicon runner finishes cleanly without
     capacity delays, download its `release-assets-macos-arm64` artifact
     instead. For every wheel and `sdist` (whether CI-built or local), verify
     package `Version` metadata and bundled license files (`LICENSE`,
     `COPYING.LESSER`, `THIRD_PARTY_NOTICES.md`).
3. Dispatch CI with `scope=release` for the full hosted checks, including
   smoke and coverage. Collect the required
   [release evidence](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#releases-and-waivers),
   including C++ interoperability and CASA parity. Run the artifact checks
   below against the qualified builds (running Metal and macOS checks outside
   sandboxes on Apple silicon).

### RC acceptance checks

Perform these checks before tagging. Use the same checks for the affected
workflows when qualifying a final release or patch.

- **Install and run.** Use clean Linux x86_64 and macOS arm64 environments
  with the oldest OS versions the release claims to support. Install and
  import each shipped Python wheel and smoke-test an install from the
  source distribution. Run a Python task with the installed wheel and
  exercise the documented measures data setup in a scratch directory.
  Perform these checks outside the source checkout.
- **Upgrade and roll back.** Verify that an
  [RC install](install.md#install-a-python-wheel) preserves an existing
  Python environment. Activate the RC environment, switch back, and verify
  the package version in each.
- **Check scientific results.** Run a small named set of cases through the
  installed rehearsal package for MSv2/MSv4 conversion and round-trip, flagging,
  calibration, and imaging on CPU and Metal. Compare the outputs against
  the existing CASA or casacore reference and its established tolerances,
  including persisted data where applicable.
- **Run upstream CASA compatibility suites.** Using the rehearsal wheel
  and a `casatestdata` checkout (`CASA_RS_TESTDATA_ROOT`), run the vendored
  CASA 6.7.6.14 test suites via
  [`tools/casa-compat/run_upstream_release_suites.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/run_upstream_release_suites.py)
  against the scope manifest
  [`resources/casa-compat/upstream-release-scope.json`](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-release-scope.json)
  and the separate [checks for `tclean`, `widebandpbcor` and `plotms`](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-plot-imaging-tests/README.md).
  Reserve space for the largest staged fixture and its working copies.
  If the resolved `--out` path contains shell metacharacters or spaces,
  the runner uses the system temporary directory for those copies.
  Set `TMPDIR` to a shell-safe local path with sufficient space before
  starting Python. Logs and reports stay under `--out`. Run paired against CASA
  6.7.6.14 (`--implementation both`) where installed, or standalone with
  `--no-casa`. Record the generated `summary.md` and `summary.json` (plus any
  documented waivers or exclusions) in the release PR or milestone before
  tagging an RC or final release.
- **Use official CASA release binaries for authoritative reference timings.** Follow
  [the CASA reference binary policy](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#casa-reference-binaries-for-performance-measurements)
  for all comparative timings. Preserve exact release artifact provenance with
  the archived evidence; locally built or instrumented CASA timings are
  diagnostic only, not release baseline values. Do **not** automatically re-run
  CASA when the pinned official CASA binary version, hardware platform, and
  benchmark inputs/configuration have not changed — reuse verified frozen CASA
  outputs and timings with their provenance and re-run only `casa-rs`.
- **Retain performance history across releases and hosts.** Maintain the
  [tutorial performance archive index](tutorial-parity/README.md#performance-history)
  as the durable discovery point, not an issue thread or the latest README's
  summary table. Store dated, immutable machine-readable per-guide measurements
  under `docs/tutorial-parity/artifacts/<release>/` for native release runs
  (including the existing `guides.json` records) and
  `docs/tutorial-parity/artifacts/reference-casa/<CASA-version>/` for
  standalone official CASA reference runs. Identify each capture by host,
  date, version/commit, and a distinct run ID when repeating it. Store bulky
  raw logs, products, manifests, runner recipes, checksums, and frozen inputs
  on the shared NAS under `casa-rs/tutorial-data/oracles/` (document the
  exact NAS-relative evidence path in the compact repository record).
  Verify the shared copy before cleaning scratch or disconnecting a drive.
  Retain superseded records and raw evidence; a rerun adds a record, not
  an overwrite. Each record must identify actual binaries/builds, OS/hardware
  and storage, dataset/registry/script and runtime-data identity, execution
  and timing boundaries, wall/CPU/peak RSS, per-guide result/coverage
  and exclusions or special conditions. Never imply a missing timing or
  unqualified scientific result is a pass. For performance over time,
  compare same-host matched guide sets, input/recipe, release configuration
  and timing boundary; label changes in reference version, host, storage or
  data separately. Report both absolute times and explicitly matched ratios.
  The release `README.md` performance table should link its underlying
  versioned record; do not rewrite historic release numbers when a new CASA
  reference is collected.
- **Run CASA Guide tutorial parity and preserve golden CASA oracle caches.**
  Follow the [CASA Guide tutorial parity workflow](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#casa-guide-tutorial-parity)
  using the single shared entry point
  [`tools/tutorial-parity/run_tutorial_parity.py`](https://github.com/bglenden/casa-rs/blob/main/tools/tutorial-parity/run_tutorial_parity.py)
  against [`tools/tutorial-parity/registry.json`](https://github.com/bglenden/casa-rs/blob/main/tools/tutorial-parity/registry.json)
  and the [tutorial script index](https://github.com/bglenden/casa-rs/blob/main/tutorials/README.md)
  (see also [per-guide parity reports](tutorial-parity/README.md)). Start with
  the offline source and Jupytext check (`--check --require-jupytext`), set
  `CASA_RS_VLA_ANTPOS_DIR` for offline VLA antenna-position lookup where
  applicable, and record the resulting `summary.json`, `summary.md`, and
  `report.html` in the release PR or milestone. Compare
  each failing product to its registry note, the guide report and the
  [CASA bug log](<CASA (C++) bugs.md>). Carry forward a documented decision
  only for the same inputs, symptom and magnitude. A previously fixed issue,
  missing product, new error or unexplained increase needs investigation.
  Keep the raw scores even for accepted differences. Maintain
  durable golden CASA oracle bookkeeping outside ephemeral `target/`
  directories (on portable external SSD mirrored to long-term NAS/archive
  storage):
  - Retain downloaded tutorial archives (`CASA_RS_TUTORIAL_DATA_ROOT`), pinned
    CASA oracle outputs (`<work-root>/<tutorial-id>/casa/`, `casa.log`, and
    `casa/summary.json`), and a machine-readable `oracle_manifest.json`
    recording the CASA version (`6.7.6-14`), `tutorials/<id>.py` SHA-256, and
    capture timestamp.
  - Never delete preserved `<tutorial-id>/casa/` directories during routine
    build or runtime artifact cleanup, and do **not** automatically re-run CASA
    when the pinned CASA version, input data, tutorial task sequence, and
    hardware platform have not changed; reuse them read-only via
    `--casa-reference-root <oracle-root>` with a fresh `--work-root` (or direct
    `compare_products.py`) so subsequent RC checks run only `casa-rs` against
    the validated reference without overwriting the archive.
  - Before disconnecting from home/NAS storage (e.g., before travel), ensure
    required `casatestdata` (`CASA_RS_TESTDATA_ROOT`), tutorial datasets,
    offline VLA baseline tables (`CASA_RS_VLA_ANTPOS_DIR`), and golden CASA
    oracle caches are mirrored onto the portable external SSD so offline RC
    qualification does not require multi-tens-of-GB transfers.
- **Check macOS first launch.** On a fresh Mac with default Gatekeeper
  settings, install a rehearsal wheel with pip, import the native Python
  extension, and run a task. Record any warnings or blocks. After publication,
  repeat the check with the public wheel URL.

## Finalize the release before tagging

1. Resolve findings from rehearsal and finish the release-facing
   documentation, including the README, install guide, limitations, the CASA
   task/tool compatibility inventory (`inventory.json` and `unimplemented.json`),
   and upgrade and rollback instructions. For every release and release
   candidate, update the copy-and-paste commands in the [install guide](install.md)
   and release notes with the new GitHub tag and Python package version.
   Before tagging, check the version pins against the rehearsal wheel
   filenames. Land applicable fixes on `main`.
   When the updated candidate is ready, bring those fixes into any separate
   candidate branch in one preparation PR. Review the intervening changes
   and rerun the affected checks on the updated candidate using the
   [evidence-reuse rules](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#evidence-source-and-turnaround).
   Rebuild any artifact whose content changed, including a package whose
   README supplies its distribution metadata.
2. Finish the release notes and tester brief. Include the supported
   workflows, install instructions, known limitations, what to exercise,
   and where to report failures. Pin release-facing links to the qualified
   commit or the planned tag.
3. Confirm the publication path for each intended channel. If PyPI is an
   intended final-release channel, confirm the upload job receives the
   tested wheels and source distribution and reports a skipped upload as a
   failure. Use [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/)
   when setting up the publisher. When adopting immutable GitHub releases,
   qualify the draft workflow that attaches all assets before publication.
   See [GitHub's immutable release guidance](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases).
4. Refresh the [review of fixes on later branches](#review-fixes-on-later-branches)
   for changes since the recorded revisions, including any new branches.
   Resolve new choices with the owner before requesting tag approval.
   If the candidate changes, repeat the affected qualification steps.
5. Record the exact candidate commit, planned tag, workflow runs,
   platform and Python versions, results, and finished notes in the release
   PR or milestone. Obtain owner approval for that commit before creating
   the tag.

## Tag and publish

### Bind the tested assets to the commit

Use the merged, untagged commit on the series branch. A PR head with a
different commit ID cannot supply a hosted rehearsal for publication.
Assemble exactly nine tested files in a new directory under `target/`.
Include all six wheels, the source distribution, the FFTW source and its
build script. Compare the two copies of the FFTW files before keeping one.
Use Python 3.11 or newer and an authenticated GitHub CLI. Record the
per-file SHA-256 values and the bundle digest printed by the helper.

```bash
mkdir -p target
assets=target/release-dist
python3 scripts/release_candidate.py assets "$assets"
python3 scripts/release_candidate.py receipt "$assets" \
  --rehearsal "$BUILD_RUN" --ci "$CI_RUN" > target/release-tag.txt
```

Set `BUILD_RUN` to the successful manual **Python Release** run ID and
`CI_RUN` to the successful manual release-scope **CI** run ID for that SHA.
For [promotion](#promote-the-rc-to-final), use `--rc "$RC"` in place of
`--ci "$CI_RUN"`. Choose `--rehearsal local` for a hybrid build with
locally verified macOS wheels. In that case, retain the Linux run ID,
Mac build logs, source SHA and smoke results alongside the digest.
The default channel is GitHub only. Use `--channel github+pypi` only
for an approved final release intended for both channels.

The receipt is the entire annotated tag message. It records the commit,
build and qualification references, bundle digest and publication choice.
For promotion it pins both the accepted RC tag and its commit. Moving the
tag invalidates the receipt even if the replacement has identical files.
It creates no tag. Review it with the owner together with the notes,
evidence, later-branch review and exact proposed release commit.

### Publish after approval

Only after approval, fetch current branches and tags, check that
`release/<major>.<minor>` points to the approved SHA and the tag is unused
locally and remotely. Recreate the receipt and compare it with the approved
copy before tagging. Use a plain annotated tag with exactly that message.
For example, after setting `TAG` and `APPROVED_SHA` from the approval record,
run the following commands.

```bash
git tag --no-sign -a "$TAG" "$APPROVED_SHA" -F target/release-tag.txt
git push origin "refs/tags/$TAG"
```

The tag workflow checks the branch, version and receipt again. A hosted
receipt downloads the specified rehearsal and verifies the nine files
against the approved digest before uploading. An invalid receipt, missing
artifact or failed check stops publication. Resolve the cause before
retrying. Do not move an existing tag.

With a local receipt, the tag workflow only validates the request.
After it succeeds, verify the bundle again and publish it from the
qualified machine. Set `NOTES` to the approved release notes and tester
brief. For a final release, omit `--prerelease`.

```bash
digest=$(awk '{print $5}' target/release-tag.txt)
python3 scripts/release_candidate.py assets "$assets" --digest "$digest" &&
  gh release create "$TAG" --verify-tag --prerelease --notes-file "$NOTES" "$assets"/*
```

For an approved local PyPI upload, send the same six wheels and the
Python source distribution with `maturin upload`. Never upload the FFTW
archive to PyPI. RCs always publish as GitHub prereleases. For a hosted
release, add the prepared notes and tester brief to the generated notes.

An ordinary version tag without a receipt retains the full hosted CI,
build and publication route, including the configured PyPI upload for a
final tag. Do not use that route for an already qualified bundle.

## Verify publication

Check the tagged workflow, public release type, notes and asset versions.
Download the nine public assets into a clean directory. Compare their
bundle digest with the receipt using `release_candidate.py assets` and
`--digest`. For an ordinary tag compare with the tagged build instead. Run the public copy-and-paste command from the install
guide in a clean virtual environment and verify the Python package version
and download source. If publishing to PyPI, also test a clean wheel-only
install of the published release. Record the
published checks in the release PR or milestone.

After publishing a final release or patch from a `release/<major>.<minor>`
branch, sync the release-facing documentation (`README.md`, `CHANGELOG.md`,
`docs/install.md`, and `frontends/casars-python/README.md`) back to `main`
(keeping `main`'s workspace version and adapting branch-specific links as
needed) so the default GitHub view reflects the latest release.

## Retire superseded release candidates

The GitHub Releases page lists stable releases and active candidates.
Publishing `v1.2.3-rc10` retires RC1 through RC9 of **1.2.3**. Publishing
`v1.2.3` retires every RC of that version. Other versions, stable releases,
drafts and immutable releases stay in place. Update active installation
examples and links to the replacement before retiring a candidate.

The [retirement workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/retire-rcs.yml) runs from
the default branch after a successful Python Release tag run or a direct
publication. It checks the replacement tag, release type, nine uploaded
assets and GitHub’s SHA-256 values. For a receipt it also checks the commit,
bundle digest and any pinned RC commit. A missing or inconsistent replacement
stops cleanup. Before each deletion it rechecks the live replacement and
the old release ID. It deletes only the superseded GitHub release and its
assets, then verifies that the original Git tag still resolves.

Use the following commands from `main` with an authenticated GitHub CLI
to check a publication and preview cleanup. If publication was incomplete
or automatic cleanup failed, resolve the cause and repeat the preview.
Run the second command with `--apply` to finish pending deletions.

```bash
python3 scripts/release_candidate.py published v1.2.3
python3 scripts/retire_release_candidates.py v1.2.3
```

The published check uses the preserved Git tags and GitHub asset metadata.
It works after the RC downloads and rehearsal artifacts are gone. Keep the
independent public download and install checks above. For historical links
use the original source tag (`/tree/v1.2.3-rc1`), commit, or qualification
record. Retired download URLs stop working. A source rebuild can produce
different bytes.

## Promote the RC to final

Use this path after the owner accepts a published RC and the
[review of later branches](#review-fixes-on-later-branches) is complete.
Confirm the recorded scientific, interoperability, upstream, tutorial,
performance and release CI results cover the accepted commit. Record
the RC tag, SHA, run links, toolchains, inputs, exceptions and the
acceptance decision. Reuse those results only if their dependencies,
test inputs and configuration remain applicable.

1. Fetch the latest tags and branch tips. Start a preparation branch
   from the accepted RC on its existing release series. For example,
   set `RC=v1.0.0-rc3` for an accepted third candidate of 1.0.0.
   Run `python3 scripts/release_candidate.py prepare "$RC"`. It updates
   workspace versions and local Cargo lock entries without tagging.
   Review the release prose, including install commands, release notes
   and Python package description. Commit the changes through a PR.
2. Run the following checks on the PR and on the merged commit.

   ```bash
   python3 scripts/release_candidate.py check "$RC"
   cargo metadata --locked --format-version 1 > /dev/null
   just docs-check
   ```

   The helper checks ancestry and the highest numbered RC for that
   release. Only the exact version substitutions and edits to existing
   regular Markdown files under `docs/`, the root README and changelog,
   the tutorials README and the Python package README are eligible.
   A code, configuration, dependency, test, workflow, file mode or
   packaging change disqualifies this path. Rehearse and publish another
   RC for a behavior or packaging change. If the evidence is missing or
   the comparison is inconclusive, use full qualification.
3. On the exact untagged release commit run **Python Release** once.
   The Python distribution metadata and Rust binding both carry the
   version. Build fresh final packages and repeat the asset checks,
   clean installation, measures setup, installed task smoke tests,
   upgrade, rollback and first-launch checks. Verify the final version in
   both `casars.__version__` and `casars.data.protocol_info().binding_version`.
   Verify the wheel names, licenses, FFTW files and install pins.
   Reuse the qualifying RC's workspace tests, coverage, C++ interop,
   CASA, tutorial and performance evidence. Record any reruns.
4. Follow [the same approval and publication steps](#tag-and-publish)
   with `--rc "$RC"` and the tested final artifacts. Keep the RC published
   through final qualification. After final publication, follow
   [RC retirement](#retire-superseded-release-candidates). Retain the tag,
   receipt and qualification evidence. Close the milestone once its required
   issues and public verification are complete.

## Respond to a broken public release

Stop promotion of an affected candidate. Record the affected versions and
workflows, advise users which version to use, and give the rollback instructions
in the release notes or an advisory. If the affected version is on PyPI, consider
[yanking it](https://docs.pypi.org/project-management/yanking/) when it is broken,
uninstallable, or unsafe. Never move a published tag or replace
an asset in place. Publish the fix in a new candidate or patch and verify
its published artifacts.

## Maintain the release series

Land fixes on `main` and backport the relevant commits through pull requests
to the existing release branch. Keep patches compatible with the series.
For example, prepare `1.0.1` on `release/1.0`, complete its notes and
rehearsal, then tag the approved commit `v1.0.1`. Keep earlier tags fixed.
Use a patch RC when a change carries material scientific, data-integrity,
or packaging risk.
