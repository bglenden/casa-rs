# Proposed metrics

**Use measurements to choose what to inspect.** These are ideas for a
future pilot. They add no reporting requirements, thresholds or CI gates.

| Review question | Candidate measurements | Possible tools |
| --- | --- | --- |
| What must callers learn? | Added and removed public items per crate, public items relative to implementation SLOC, and distinct in-repo callers per operation | [cargo-public-api](https://github.com/cargo-public-api/cargo-public-api) for exports, compiler-aware reference search for callers |
| How far could a change spread? | Direct dependencies and dependents, separating normal, optional, build and development edges | [Cargo metadata](https://doc.rust-lang.org/cargo/commands/cargo-metadata.html) |
| Where is control flow getting harder to follow? | Per-function cognitive and cyclomatic complexity, nesting and argument counts. Inspect the 95th percentile and the functions behind it. | [rust-code-analysis](https://mozilla.github.io/rust-code-analysis/metrics.html) and [Clippy](https://doc.rust-lang.org/clippy/lint_configuration.html) |
| Where could one edit replace several? | Repeated production blocks, their locations and changes in authored SLOC | [jscpd](https://github.com/kucherenko/jscpd) and [cloc](https://github.com/AlDanial/cloc) |
| Which decisions repeatedly cross files? | Change frequency, pairs edited together and the fraction of each file's changes shared with its partner | Git history and [change coupling](https://docs.enterprise.codescene.io/latest/terminology/codescene-terminology.html) |
| What does the operation cost? | Allocations and bytes per row, spectrum or tile, peak live memory, I/O and elapsed time | Existing workload harnesses and, for targeted heap profiling, [DHAT](https://docs.rs/dhat/latest/dhat/) |

## When the measurements would help

- **Per change**, compare API, complexity, duplication and SLOC with the
  base revision. Use the same features and tool versions. Separate authored
  production code from tests, generated sources and vendored code.
- **Periodically**, look for frequently changed code with high complexity.
  Inspect the commits behind recurring file pairs. Show the history window
  and how broad mechanical changes or renames affected the counts.
- **For performance-sensitive work**, compare representative inputs under
  the [same conditions](data.md#performance). Check that a local saving survives
  preparation, I/O and publication.

**Module depth needs judgment.** A small API can still force callers to
rebuild a plan or repeat a validation rule. Look at the API diff, caller
code and change history together. If a policy change repeatedly requires
matching edits in several callers, ask which decision the module could
own. A single quality score would obscure that question.
