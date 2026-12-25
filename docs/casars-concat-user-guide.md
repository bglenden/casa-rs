# Concatenating MeasurementSets

`casars.tasks.concat` and the `concat` binary combine MeasurementSets.
The Python task takes CASA 6.7.6's nine parameters in their original order
with their original defaults. The optional trailing `outformat` argument
selects `msv2` or `msv4`. An empty value keeps the format of an existing
output and defaults to MSv2 for new outputs. The task returns `None`.

```python
from casars.tasks import concat
concat(vis=["simulation.12m.ms", "simulation.7m.ms"],
       concatvis="combined.ms", visweightscale=[1.0, 0.34])
```

The task orders inputs by their earliest integration and keeps each weight
factor with its input. An existing `concatvis` is the first input. If also
listed in `vis`, it must be the chronologically first input. Keep inputs
and output in separate directories, with neither inside the other. The
task reads inputs without altering their data or HISTORY. It prepares a
private output, invalidates the old sort index and records the invocation
in HISTORY before publishing. A failed append leaves the original intact.

## Physical MSv2 data

For MSv2 inputs that need individual rows, the task uses the same physical
merge as `ms.concatenate`. This covers simultaneous observations of
different fields, differing integration intervals, ephemerides, missing
scratch columns, optional pointing columns and single-dish `FLOAT_DATA`.
Channel reversal and changed baseline order also transform the associated
flags and spectra. The first MS supplies the initial HISTORY. The task
creates private copies to avoid writing to donor inputs. Allow working
space for the output and a donor copy. The physical merge may hold a
donor's transformed columns in memory.

If one input has `CORRECTED_DATA` or `MODEL_DATA`, missing scratch columns
are created on the private copies. Corrected values start with the raw
visibilities. Initial model values depend on correlation type. Existing
scratch values are retained. Incompatible visibility types or a donor
spectrum that cannot be represented cause an error before publication.

For ephemerides, matching normally requires time coverage. To join a
regular series for one field across inputs, specify its name or numeric
ID, or a list of fields.

```python
concat(vis=["nep2-shrunk.ms", "nep1-shrunk.ms", "nep3-shrunk.ms"],
       concatvis="neptune.ms", copypointing=False,
       forcesingleephemfield=["Neptune"])
```

Each field must have compatible, regularly sampled, seven-column CASA
ephemerides in all inputs. The earlier table supplies samples during
overlap. Whole missing time steps get CASA's zero-valued placeholder
rows with the appropriate MJD. Fractional offsets and inconsistent
grids are rejected. This option requires physical MSv2 input and output.

The writer remaps antenna and spectral-window identifiers and streams
POINTING, FLAG_CMD, SYSPOWER and CALDEVICE rows in blocks. Set
`copypointing=False` to leave POINTING empty. Raw `ASDM_*` subtables are
merged relationally into a single consistent set of conventional `ASDM_*`
tables with colliding tags and cross-table references remapped, genuinely
shared entities deduplicated, and row-level provenance recorded in
`CASA_RS_ASDM_PROVENANCE` and `CASA_RS_ASDM_PROVENANCE_ROWS`. Legacy 1.1
outputs with separated `CASA_RS_INPUT_*_ASDM_*` namespaces migrate cleanly
on re-concatenation. See [Relational ASDM metadata merging](measurement-set/asdm-merge.md).

## Simulations and format conversion

The observation creation plan handles compatible grids and format
conversion. For simulations it merges standard catalogues, offsets scans
and writes every stored MAIN row, including flagged rows with NaN weights.
It preserves pointing names, targets and
tracking flags, static feed validity, unused antennas' feeds, source-model
records, separate row/element flags, stored sigma and uncertainty spectra.
Weights multiply by their factor and sigma divides by its square root. Stored
spectra may vary by channel. Matching static feeds combine validity as CASA
does. Both sigma representations scale for every input. CASA omits the
first input's SIGMA_SPECTRUM scaling, a documented correction.

The creation plan accounts for input metadata, catalogue merging,
bounded batches, original uncertainty and flag columns, and output writers
before allocation. It writes task HISTORY without copying input HISTORY.
The memory-limited Rust entry point `concat_with_memory` uses only this
plan. If a physical merge is required, use the standalone MSv2 task.

Both paths use the default matching tolerances of 1 Hz and 1 mas.
Equivalent quantity strings or scalar quantity records are accepted.
Non-default tolerances, `respectname=True`, `timesort=True` and zero weight
factors remain unsupported (#939).

## Verification

The [copied upstream tests](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-ms-tests/README.md#concat)
cover all 22 task cases. Additional checks reopen the Neptune and
different-processor outputs with both CASA and casa-rs, compare visibilities,
flags, weights, sigma, UVW, row identifiers and all ephemeris columns,
and count donor rows against the inputs.

The committed CASA fixtures exercise the public task and compare MAIN and
every standard subtable, including independently changed sigma, raw row flags,
pointing metadata and both input orders. They also check failed append
preservation and unchanged input HISTORY. FEED row order is compared by its
antenna/feed/window keys and SOURCE by source/window; longitudes modulo one turn; unspecified optional
positions and empty provenance vectors as unstated metadata. A dangling CASA
processor reference is corrected to -1, as described in
[`CASA (C++) bugs.md`](CASA%20(C%2B%2B)%20bugs.md).

The larger CASA comparisons use the unmodified m51c 12 m + 7 m pair and
upstream concat tests 1 and 2. The recipe and independent comparison are in
`scripts/concat_parity/`; the small fixture generator is `task_oracle.py`.
The global-allocation law in `creation_plan_memory.rs` covers the production
writer, including long pointing names and large source-model records.

On the full CASA 6.7.6-14 inputs, direct native concatenation and both
CASA/native append directions preserve all 443,772 m51c rows: DATA,
CORRECTED_DATA, MODEL_DATA, weights, sigma, flags, UVW and time auxiliaries
agree exactly. Upstream concat tests 1 and 2 retain 95,256 and 71,442 rows;
DATA and weight spectra have normalized RMS 0, with sigma differences below
1.2e-7 relative. Subtable values agree within direction/time rounding.

The final three-run serial release median for m51c was 2.14 s native and
0.142 s CASA. This is a performance limitation: the existing bounded writer
rewrites all inputs, while CASA copies the first MS and appends. Improving
that creation/append path remains a non-blocking performance idea.
