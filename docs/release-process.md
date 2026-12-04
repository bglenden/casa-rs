# Release process

Truth class: normative
Last reality check: 2026-12-03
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

## Rehearse and qualify the candidate

Use this sequence for an RC, final release, or patch. Keep the commit
untagged throughout rehearsal, including in the local checkout.

Use `just install-local` or `just install-local-suite` for checkout builds.
Use `just install-release <version>` for a published version. Run
`scripts/release.sh --help` for the release script's gates and options.

1. Select the `main` revision that supplies the release work. If the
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
   manually on the candidate. GitHub Actions builds the Linux x86_64 wheels
   and executables in a manylinux2014 container with glibc 2.17. An Apple
   Silicon macOS runner builds the macOS wheels and executables. A separate
   Ubuntu job builds the Python source distribution. Download the wheels,
   source distribution, suite bundles, and standalone executable bundles
   from Actions. Verify their versions, manifests, and licenses, and
   confirm that publication was skipped.
3. Dispatch CI with `scope=release` for the full hosted checks, including
   smoke and coverage. Collect the required
   [release evidence](https://github.com/bglenden/casa-rs/blob/main/TESTING.md#releases-and-waivers),
   including C++ interoperability and CASA parity. Run the artifact checks
   below against the downloaded rehearsal builds.

### RC acceptance checks

Perform these checks before tagging. Use the same checks for the affected
workflows when qualifying a final release or patch.

- **Install and run.** Use clean Linux x86_64 and macOS arm64 environments
  with the oldest OS versions the release claims to support. Install and
  import each shipped Python wheel and smoke-test an install from the
  source distribution. Use the installer from the candidate commit with
  the downloaded suite bundle. Run a CLI task and a Python task from the
  installed suite, and smoke-test the standalone executable bundle.
  Perform these checks outside the source checkout.
- **Upgrade and roll back.** Verify that a
  [side-by-side RC install](install.md#install-a-release-candidate-side-by-side)
  preserves the active stable install. Activate the RC, switch back to
  stable, and verify the CLI and Python versions after each switch.
- **Check scientific results.** Run a small named set of cases through the
  rehearsal suite for MSv2/MSv4 conversion and round-trip, flagging,
  calibration, and imaging on CPU and Metal. Compare the outputs against
  the existing CASA or casacore reference and its established tolerances,
  including persisted data where applicable.
- **Check macOS first launch.** On a fresh Mac with default Gatekeeper
  settings, exercise the terminal installer and browser download and
  extraction using rehearsal artifacts. Run a CLI command and import the
  native Python extension. For the first RC, record warnings or blocks
  and decide how to handle Developer ID signing and notarization for the
  final release. After publication, verify any behavior that depends on
  the public download path.

## Finalize the release before tagging

1. Resolve findings from rehearsal and finish the release-facing
   documentation, including the README, install guide, limitations, and
   upgrade and rollback instructions. Land applicable fixes on `main`.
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
4. Record the exact candidate commit, planned tag, workflow runs,
   platform and Python versions, results, and finished notes in the release
   PR or milestone. Obtain owner approval for that commit before creating
   the tag.

## Tag and publish

After approval, verify the qualified commit and check that the planned
tag is unused. If the series branch still needs to be created, create
it and the version tag at that exact commit and push them together.
For an existing release branch, verify it points to the approved
commit, then create and push the version tag.

The tagged workflow reruns the release gates, builds the assets, and
publishes them. Add the prepared notes and tester brief to the change
list the workflow generates for the GitHub release. RC tags publish a
GitHub prerelease. PyPI publication is reserved for final tags.

## Verify publication

Check the tagged workflow, the public release type, notes, installer, and
asset versions. Install from the public download links and verify the
suite manifest, CLI, and Python package versions. If publishing to PyPI,
test a clean wheel-only install of the published release. Record the
published checks in the release PR or milestone.

## Promote the RC to final

Start from the accepted RC on the same release branch. Incorporate
feedback, update the version to the final number, and repeat the untagged
qualification and approvals before tagging. If executable behavior or
packaging changes during RC acceptance, rehearse and publish the next RC
before promoting. Close the milestone once its required issues and final
release verification are complete.

## Respond to a broken public release

Stop promotion of an affected candidate. Record the affected versions and
workflows, advise users which version to use, and give the rollback instructions
in the release notes or an advisory. If the affected version is on PyPI, consider
[yanking it](https://docs.pypi.org/project-management/yanking/) when it is broken,
uninstallable, or unsafe. Treat published tags and assets as immutable. Publish
the fix in a new candidate or patch and verify its published artifacts.

## Maintain the release series

Land fixes on `main` and backport the relevant commits through pull requests
to the existing release branch. Keep patches compatible with the series.
For example, prepare `1.0.1` on `release/1.0`, complete its notes and
rehearsal, then tag the approved commit `v1.0.1`. Keep earlier tags fixed.
Use a patch RC when a change carries material scientific, data-integrity,
or packaging risk.
