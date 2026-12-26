# Scientific data and performance

Apply the [imaging rules](../../../../docs/architecture.md#imaging-code-rules)
in their documented scope. Use the applicable [verification guidance](../../../../TESTING.md).

## Scientific data

**Let the code reveal what each number means.** See also
[Wilson et al. on scientific computing](https://journals.plos.org/plosbiology/article?id=10.1371%2Fjournal.pbio.1001745).

- Show units, frame, epoch, polarization basis, index origin and axis order
  where they first matter. Convert once at a named boundary. Use a short
  equation or upstream symbol for a non-obvious sign, conjugation or
  normalization. Keep established mathematical names inside a short kernel.
- Before moving a filter, name the samples that define each decision. The
  first selected row can set a [gain interval boundary](../../../../libs/casa/casa-calibration/src/solve/grouping/time.rs)
  even if the fit later discards it. A [masked residual peak](../../../../libs/imaging/casa-imaging-products/src/taylor/mod.rs)
  must exclude invalid pixels before it sets the spectral-index cutoff.
- When selecting or combining data, decide which metadata to copy, subset,
  recompute or drop. Select restoring beams with their channel and Stokes
  planes. Keep MSv4 intents with their partitions until a scan needs the union.
- Pair data and flags by logical index. [casacore's contiguous arrays](https://casacore.github.io/casacore/classcasacore_1_1Array.html)
  vary fastest along the first axis. For shape `[2, 3]`, offset 1 means
  `[1, 0]` with strides `[1, 2]` and `[0, 1]` with strides `[3, 1]`.
  Both arrays are contiguous. Zipping their `as_slice_memory_order()`
  results would pair different samples. Use `ndarray::Zip` on aligned
  logical axes or verify matching traversal order first. Calling
  `as_standard_layout()` inside a loop can copy a whole array.
- Keep storage choices out of the scientific loop. Use the
  [MeasurementSet observation boundary](../../../../docs/measurement-set/contracts.md).
  A reorder used for writeback needs an inverse. A reduction needs a
  destination with the new meaning. Make precision and accumulation order
  deliberate, especially across parallel workers.

## Performance

**Know what work occurs per operation, batch, row and sample.**

- Trace a small request down to the first read and allocation. A borrowed
  `Table::rows()` slice can load a whole table. Prefer `row_count()` for
  a count or a [shape probe](../../../../libs/casacore/casa-ms/src/observation_io/msv2/mod.rs)
  for nonempty spectral cells. Check the fallback against the same budget.
  Full and selective readers should agree on the metadata both consume,
  including how they handle inconsistent counts. Does a late fallback
  repeat completed work?
- Hoist parsing, dispatch and invariant conversions to their valid scope.
  Bind once per spectral window only if the result is independent of time,
  field and other changing inputs. Prefer a slice kernel and reusable
  scratch over constructing an object or crossing Python per sample.
- Key a cache on all varying inputs that affect its value. In
  [`Ionosphere::magnetic_field`](../../../../libs/casa/casa-calibration/src/execute/ionosphere.rs),
  time and field alone miss the antenna. Height is fixed for one
  `Ionosphere` instance but enters the row cache key. Weigh shared lock
  contention against memory duplicated per worker. Bound either design.
- Derive batch bounds in the planner from shape and the assigned budget.
  Use checked arithmetic. Deduct fixed allocations and divide the remaining
  bytes among simultaneously live batches, as in the [MS write planner](../../../../libs/casacore/casa-ms/src/write_session/plan.rs).
  Account for spare capacity, queues, scratch and retained results. A smaller
  tile can be faster. Keep host memory probes out of kernels. Measure imaging
  peaks against admission using the existing counting laws.
- Measure performance-sensitive refactors. A new per-row allocation,
  extra copy, layout change or synchronization point counts even in a
  cleanup. Compare representative shapes under
  the same build profile, backend, threads and budget. Separate cold and
  warm runs. If order matters, [interleave comparisons](https://google.github.io/benchmark/random_interleaving.html)
  and report the spread. Include preparation, I/O and publication in
  end-to-end claims. See the [Rust Performance Book](https://nnethercote.github.io/perf-book/benchmarking.html).
