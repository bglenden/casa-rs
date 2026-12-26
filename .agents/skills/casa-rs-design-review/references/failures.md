# Lifetimes and failures

**Identify the owner of every lock, worker, file and partially written result.**

- Use scoped guards for cleanup. Keep expensive work outside a lock when the
  protected invariant permits it. Make the last use of a lock explicit if
  opening another table depends on release order.
- For cancellable work, find the longest gap between checks, including setup
  and a single large input. Check within existing passes. Join workers before
  returning. Identify the last safe stop. [`immoments`](../../../../libs/casa/casa-imageanalysis/src/analysis/immoments/mod.rs)
  checks just before publishing and lets publication or rollback finish.
- Return errors from explicit finalization. [`MeasurementSetWriteSession::finish`](../../../../libs/casacore/casa-ms/src/write_session/session.rs)
  consumes a creation session. A new `?` before that call can bypass it.
  Trace what `Drop` releases and what readers can see after each failure.
  Publish a descriptor only once the data it names is ready. An atomic
  rename protects one file.
  [In-place MS writes](../../../../docs/adr/0008-casacore-storage-and-bounded-measurementset-writes.md)
  can leave partial updates to recompute. [Image publication](../../../../docs/adr/0014-trusted-product-generation-without-content-attestation.md)
  replaces individual images atomically. A failed set must be rerun.
- Reuse the owning API's error type. Give callers actionable distinctions
  such as invalid input, cancellation and execution failure. Preserve the
  [cause](https://doc.rust-lang.org/std/error/trait.Error.html). Carry the
  reason separately from the parameter name and diagnostic text. Could
  rewording Rust `Display` change the Python exception class?
  Format context lazily on the error path, for example with
  `ok_or_else(|| missing_column(path, name))`. Translate at the frontend.
  Reserve panics for broken programmer invariants and name the invariant.
  Never silently switch algorithms after a backend fails.
- Contain `unsafe` behind the smallest sound interface. Explain locally why
  bounds, alignment, aliasing and lifetime obligations hold. Document caller
  obligations under `# Safety` where applicable. See the [standard library's safety comment policy](https://std-dev-guide.rust-lang.org/policy/safety-comments.html).
