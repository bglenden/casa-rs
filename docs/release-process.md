# Release process

Truth class: normative
Last reality check: 2026-12-02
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
- Review `frontends/casars-python/README.md` separately. It supplies the Python
  package description used by the distribution metadata.
- Edit `AGENTS.md` or `CLAUDE.md` when its standing contributor rules change.
  Record release procedures here and use the milestone or release notes for
  current release status.

Land documentation fixes on `main` through PRs and backport the relevant edits
if the release branch already exists. Run `just docs-check` on the edits.

## Freeze the release branch

At feature freeze, cut `release/<major>.<minor>` from validated `main`. Use it
for all candidates, the final release, and patches in that series. For 1.0,
use `release/1.0` for `v1.0.0-rc1`, any subsequent RCs, `v1.0.0`, and patches
starting with `v1.0.1`. Continue development for the next release on `main`.
During the RC phase, limit changes on the release branch to release blockers
and release preparation.

## Rehearse and qualify the candidate

1. Prepare the versioned RC commit on the release branch and push the
   branch by itself. The [release command](agent-reference.md#release-and-installation)
   creates a local tag. Keep that tag local during rehearsal.
2. Run the [Python Release workflow](https://github.com/bglenden/casa-rs/blob/main/.github/workflows/python-release.yml)
   manually on the candidate. GitHub Actions builds the Linux x86_64 wheels
   and executables in a manylinux2014 container with glibc 2.17. An Apple
   Silicon macOS runner builds the macOS wheels and executables. A separate
   Ubuntu job builds the Python source distribution. The platform jobs package
   the suite and standalone executable bundles. Download the resulting Actions
   artifacts to check the rehearsal builds and manifests.
3. Verify the wheel and source distribution smoke checks, both bundle types on
   both platforms, and the packaged versions. Verify that publication was
   skipped. Dispatch CI with `scope=release` on the candidate to rehearse the
   full hosted checks, including smoke and coverage. Collect the required
   [release evidence](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#releases-and-waivers),
   including C++ interoperability and CASA parity. If the candidate moves,
   check the intervening changes and rerun affected gates under the
   [evidence-reuse rules](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#evidence-source-and-turnaround).

## Publish the RC

Prepare a brief for testers with install instructions, known limitations, the
workflows to exercise, and where to report failures. Include it in the GitHub
prerelease notes.

When adopting GitHub release protections, use a tag ruleset to prevent
updates or deletion of release tags and validate the publication workflow
before pushing the tag. For immutable releases, attach all assets to the draft
before publishing and use the release attestation to verify the published
release and assets. See
[GitHub's immutable release guidance](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases).

After the rehearsal passes and the owner approves, confirm that the RC tag
points to the qualified commit, then push the tag. The tag runs the release
gates and the same build workflow. After those checks pass, the workflow
publishes the GitHub prerelease assets. Verify the tagged run and the published
prerelease. PyPI publication is reserved for final tags.

### RC acceptance checks

- **Install and run.** Use clean Linux x86_64 and macOS arm64 environments
  with the oldest OS versions the release claims to support. Install and
  import each shipped Python wheel. Run a CLI task and a Python task from
  the downloaded suite, and smoke-test the standalone executable bundle.
  Run these checks outside the source checkout.
- **Upgrade and roll back.** Verify that a
  [side-by-side RC install](install.md#install-a-release-candidate-side-by-side)
  preserves the active stable install. Activate the RC, switch back to
  stable, and verify which CLI and Python package the user gets.
- **Check scientific results.** Name a small set of existing cases for
  MSv2/MSv4 conversion and round-trip, flagging and calibration, and imaging
  on CPU and Metal. Run them through the published suite. Check required
  outputs against the existing CASA or casacore reference and its
  established tolerances, including persisted data where applicable.
- **Check macOS first launch.** On a fresh Mac with default Gatekeeper
  settings, try the documented terminal installer and the browser download
  and extraction path. Run a CLI command and import the native Python
  extension. For the first RC, record any warnings or blocks and decide how
  Developer ID signing and notarization will be handled for the final release.

Record the candidate tag, workflow run, platforms and Python versions tested,
and results in the milestone issues or the release PR. Resolve failures in
required checks before promotion. If executable behavior or packaging changes,
cut the next RC and rerun its release gates and the affected acceptance
workloads.

## Publish and verify the final release

1. Start from the accepted RC on the same branch. Update the version metadata,
   incorporate the RC findings into the release-facing documentation, and
   finalize the release notes before tagging. Include supported workflows,
   known limitations, upgrade and rollback instructions, and documentation
   links pinned to the release tag.
2. Confirm the publication path for each intended channel before tagging. If
   PyPI is an intended channel, ensure its upload job receives the tested
   wheels and source distribution and reports a skipped upload as a failure.
   Use [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/) when
   setting up the publisher.
3. Push the approved final tag and verify its gates, published assets, and
   installation from each intended channel. If publishing to PyPI, test a
   clean wheel-only install of the published version. Confirm that the
   suite manifest and installed Python package agree with the final version.
   Close the milestone once its required issues and release verification are
   complete.

## Respond to a broken public release

Stop promotion of an affected candidate. Record the affected versions and
workflows, advise users which version to use, and give the rollback instructions
in the release notes or an advisory. If the affected version is on PyPI, consider
[yanking it](https://docs.pypi.org/project-management/yanking/) when it is broken,
uninstallable, or unsafe. Treat published tags and assets as immutable. Publish
the fix in a new candidate or patch and verify its published artifacts.

## Maintain the release series

Land fixes on `main` and backport the relevant commits through pull requests
to the release branch. Keep patches compatible with the series and record
user-visible changes in the release notes. Run the release gates for each
patch, and use a patch RC when a change carries material scientific,
data-integrity, or packaging risk.
