# Documenting and testing a contract

## Names and comments

**Make search lead to the implementation.** Use the [glossary](../../../../GLOSSARY.md)
and the same domain noun in the module, operation, diagnostic and example.
Prefer `height_m` to `value` at a conversion boundary. Keep names like
`u`, `v`, `w` where the coordinate convention is clear.

- Put the caller's contract in rustdoc. Start with the effect. Include
  units, mutation, ordering, cost and failure conditions when relevant.
  Prefer one [runnable example](https://doc.rust-lang.org/rustdoc/how-to-write-documentation.html)
  for a non-obvious operation. Link to a working example when setup is long.
- Delete comments that label steps, translate syntax into English or record
  development history. Keep explanations that prevent a plausible bad edit.
  In [MS history construction](../../../../surfaces/casa-tasks/src/ms/history.rs),
  “collect parameters” adds nothing. Explaining that HISTORY includes
  inactive parameters tells the next editor why `TaskInvocation::value`
  would silently omit data.
- Preserve licensing, upstream provenance, safety arguments and the reason
  for a narrow lint exception. Let the existing formatter and lints handle
  mechanical style. See [Clippy's lint groups](https://doc.rust-lang.org/clippy/lints.html).

## Tests

**State the behavior and a realistic defect the test would catch.** A
[continuum fit](../../../../libs/casa/casa-mstransform/tests/api_cases/wave2.rs)
can satisfy `model + residual == input` with a zero model. Fit channels
2–12, then check the known quadratic and the injected line at channel 14
separately.

- Keep expected values independent. Try a plausible wrong result such as
  swapped axes or unity gains. Check independent effects separately when
  one failure could mask another. Avoid widening visibility or adding
  production abstractions solely for tests.
- Share setup while keeping the distinguishing inputs and expected outputs
  visible. Keep similar cases when they cover different boundaries or catch
  different failures. Preserve independent CASA and C++ comparisons.
- Check the applicable shape, dtype, flags, non-finite behavior and side
  effects alongside numerical tolerances. Report skips separately.
  See [Google on unit tests](https://abseil.io/resources/swe-book/html/ch12.html)
  and [NumPy on comparison semantics](https://numpy.org/doc/stable/reference/generated/numpy.testing.assert_allclose.html).
