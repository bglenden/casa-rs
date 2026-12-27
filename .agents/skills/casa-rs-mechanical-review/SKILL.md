---
name: casa-rs-mechanical-review
description: Check a casa-rs diff or named files for local Rust and Python repetition, stale comments, redundant work and weak assertions. Hand off decisions about contracts, callers and costs.
---

# Mechanical source review

Hand oversized scopes and decisions spanning owners to
[design review](../casa-rs-design-review/SKILL.md#plan-the-review)
for partitioning and reconciliation. Within each local review, read the
changed operation or relevant table entries and nearby cases.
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

## Report or hand off

Group repetitions. Give a location, evidence and the smallest local
correction or an open question. For a subreview, return a brief
[coverage ledger](../casa-rs-design-review/SKILL.md#report-coverage)
even if nothing warrants a change.

For reviews, report only. When edits are requested, make only locally
provable, behavior-preserving changes. Matching text alone cannot justify
sharing a rule. Hand off decisions about ownership, resource reuse,
external contracts or test intent. For example, a buffer used for one
query may save work across a batch.
