---
name: casa-rs-design-review
description: Review a casa-rs operation or proposed change when decisions depend on callers, ownership, CASA behavior, science, cost or test intent.
---

# Design review

Start from a public operation, shared type or storage contract. Follow a
real caller. What must the next agent understand or edit to change one rule?
Use a diff to locate the operation when one is available.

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

In a quality review lead with the change that most simplifies future edits.
Report defects separately. Give the location, what disappears, what must
remain and a check that distinguishes them. Mark unverified assumptions.
Stop if nothing warrants a change.

Stay within the ticket. Use the existing work summary and
[AGENTS.md](../../../AGENTS.md) for verification and specialist workflows.
[Metrics](references/metrics.md) are optional planning ideas.
