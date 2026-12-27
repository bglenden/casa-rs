---
name: casa-rs-mechanical-review
description: Check a casa-rs diff or named files for local Rust and Python repetition, stale comments, redundant work and weak assertions. Hand off decisions about contracts, callers and costs.
---

# Mechanical source review

Use the [design review plan](../casa-rs-design-review/SKILL.md#plan-the-review)
to choose a focused check early. Hand oversized scopes and decisions
spanning owners to design review for partitioning and reconciliation.
Read the changed operation or relevant table entries and nearby cases.
Trace the local effect through boundary and error cases.
Stay within the requested scope. Trace generated code to its generator.
Leave vendored sources alone.

## Check what is visible

- Check Rust license headers, module layout, public rustdoc and issue
  references against [AGENTS.md](../../../AGENTS.md#engineering-rules).
  Reuse formatter and lint results.
- Remove comments that repeat syntax when editing. Keep reasons, units,
  upstream references, safety arguments and lint justifications. Flag
  stale names and claims contradicted by the implementation.
- Compare repeated branches, argument lists and tables. Show what varies,
  including defaults, ordering and errors. Point out private arguments
  passed one value at every visible call.
- Identify repeated reads, allocations, conversions and stored copies of
  derived values. State what repeats and how often. Check conditional
  compilation before calling something unused.
- Flag repeated assertions, checks that cannot fail after earlier ones,
  and tests that discard the distinction they claim to verify. Keep
  independent expectations and distinct boundary cases.

### Rust checks

- Could a borrow avoid a clone, allocation or ownership transfer?
- Can an unchecked numeric cast lose range or precision? Can a shape
  product, byte count or offset overflow?
- Are indices in bounds even for empty inputs? Can `zip` drop a required tail?
- Can realistic valid or invalid boundary inputs cause a panic or hide an error?
- What variation or constraint justifies a trait, generic parameter or
  layer of indirection?
- Do iterators or loops hide repeated work or prevent buffer reuse?

Check [Rust expressions](../casa-rs-design-review/references/implementation.md#rust-expressions),
[types](../casa-rs-design-review/references/contracts.md#types),
[failures](../casa-rs-design-review/references/failures.md) and
[performance](../casa-rs-design-review/references/data.md#performance) as needed.

## Report or hand off

Lead with the strongest findings and group repetitions. Give a location,
evidence and the smallest local correction or an open question. Use the
[design review evidence rules](../casa-rs-design-review/SKILL.md#report-coverage).
Update the subreview ledger as you go, even if nothing warrants a change.

For reviews, report only. When edits are requested, make only locally
provable changes that preserve behavior and performance. Matching text
alone cannot justify sharing a rule. Hand off ownership, scientific
semantics, cost, resource reuse, external contracts and test intent to
design review. A buffer used for one query may save work across a batch.
