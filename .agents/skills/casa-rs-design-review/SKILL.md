---
name: casa-rs-design-review
description: Review a casa-rs operation or proposed change when decisions depend on callers, ownership, CASA behavior, science, cost or test intent.
---

# Design review

Start from a public operation, shared type or storage contract. Follow a
real caller. What must the next agent understand or edit to change one rule?
Use a diff to locate the operation when one is available.

## Plan the review

Before detailed review, state the shared contract, identify the owners
and list distinct paths by format, backend and failure mode. Plan one
end-to-end public operation or one ownership boundary per review.

Aim for 1,500–3,000 authored production lines. Split the scope yourself
above roughly 5,000 lines or whenever it spans multiple independent
execution paths or state owners. Use size as a guide. A dense numerical
kernel may deserve a much smaller review.

For a split, map each path and handoff to a subreview. Review the shared
contract once. Assign disjoint paths to independent reviewers when
available. Otherwise review each in turn with focused context.

Plan an executable check early. Name the command, input and expected
result that would distinguish correct behavior from a plausible defect.
Run useful probes as soon as practical. In a time-limited review, allow
roughly the final quarter for the highest-impact feasible checks.

For each operation, trace every planned path from a real caller to the
observable result. Check invariants at each state change, including
boundary cases and failures. Look for a step the owner could remove and
try to break that simplification before moving on.

After all subreviews, reconcile inconsistencies and duplicated decisions
across boundaries. For example, compare how the streaming and resident
paths handle the same flagged input.

## Choose the evidence

Open only relevant sections. Check examples against the checkout.
External readings are optional.

| Decision | Reference |
| --- | --- |
| Which decisions can callers stop making? Which module has the facts to own them? | [Ownership and interfaces](references/interfaces.md) |
| Which defaults, types, units and validation order must survive conversion? | [CASA behavior and Rust types](references/contracts.md) |
| Which branches, copies, helpers or entire paths can disappear safely? | [Implementation and deletion](references/implementation.md) |
| What can callers observe after an error, cancellation, unlock or partial write? | [Lifetimes and failures](references/failures.md) |
| Which work, allocations, shapes or checks change, even in a cleanup? | [Scientific data and performance](references/data.md) |
| Which contract must remain discoverable? Which defect must still be caught? | [Documentation and tests](references/documentation-and-tests.md) |

## Decide what can disappear

Preserve scientific results, external contracts, safety and budgets.
Start with the smallest edit in the existing owner. Simplify repeated
branches in place first. Prefer an existing operation. Introduce a helper
only if it hides a decision or removes more complexity than its signature
and calls add. Keep independent policies separate even when values match.

Check affected callers. Separate cleanup from changes to validation,
error timing or cancellation. What would break a tempting shortcut?

Read the finished diff once for deletion. Remove superseded paths and
unneeded scaffolding within scope. Prefer a net reduction across production
files, including callers. New behavior can require more code. Count test
changes separately.

## Report coverage

Update each subreview's brief coverage ledger in the work summary as
paths and probes finish. Record code and paths inspected in depth,
invariants checked, evidence, open checks and findings or reasons for
no change. Continue past the first finding. List sampled and unreviewed
paths separately and mark coverage partial while either remains.

Label claims **reproduced** (observed in a run), **source-supported**
(established by tracing code) or **suspected** (an assumption remains).
Verify cited files and line ranges against the reviewed revision. For
each claimed run, check the output for the intended test or probe and
record the command and observed result. Reading a test or matching zero
tests supplies no execution evidence. State verification limits.

Before writing details, summarize the strongest findings, coverage and
gaps. In a quality review lead with the change that most simplifies
future edits. Report defects separately. Give the location, what
disappears, what must remain and a check that distinguishes them.

Stay within the ticket. Use the existing work summary and
[AGENTS.md](../../../AGENTS.md) for verification and specialist workflows.
[Metrics](references/metrics.md) are optional planning ideas.
