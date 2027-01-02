# CASA (C++) bugs

Independent observations of CASA and casacore behavior, with casa-rs
decisions and reproductions. The project policy is in
[AGENTS.md](https://github.com/bglenden/casa-rs/blob/main/AGENTS.md#casa-deviations).
Use the heading index for individual records and the
[generated compatibility reference](https://bglenden.github.io/casa-rs/reference/casa-compatibility/)
for the current support envelope.

## LEL rounds the lower middle rank up on large images (#3204)

For a 4096 × 4097 float image with equal numbers of zeros and eights,
CASA 6.7.6.14 returns 8 for both `median` and `fractile(image, 0.5)`.
The [lattice selector](https://github.com/casacore/casacore/blob/5db71fff5483bb45f86bed2ed0a82de40f9f4d87/lattices/LatticeMath/LatticeFractile.tcc#L343-L383)
rounds the last index 16,781,311 to 16,781,312 in single precision.
Halving selects index 8,390,656, the upper middle. Masking one zero and
one eight preserves the split but changes the CASA result to 0.

casa-rs uses the documented lower rank `(nvalid - 1) // 2` in integer
arithmetic. Both images give 0, so a mask selecting pixels at or above
the median includes all valid pixels. Explicit `fractilerange` endpoints
select samples too. The ranges from 0 to 0.5 and from 0.5 to 1 give
0 and 8 respectively, where CASA gives 8 and 0 on the unmasked image.

Standalone half fractiles still average the middle pair for even valid
counts through 100 on lattices of at most 4096² total pixels, matching
the pinned CASA boundary. See the [reproduction](https://github.com/bglenden/casa-rs/issues/3204)
and `half_fractiles_switch_on_full_lattice_size_and_keep_the_exact_rank`.

## TaQL partial sums crash on empty arrays (#9, #1041)

On Linux, CASA 6.7.6.14's `table.calc` terminates with SIGSEGV for
`sums(array([1,2,3,4,5,6],2,0),0)` and for the same expression with
axis 1, using the tool's zero-based Fortran order.

casa-rs returns a defined empty vector when the surviving axis has length
zero. It refuses to reduce a zero-length axis into nonempty output because
there are no samples and no common identity for all supported reductions.
The metadata probe and evaluator use the same axis rule. See
`partial_reduction_axes_preserve_rank_precision_and_masks`.

## TaQL transpose crashes on a zero-length axis (#9, #1041)

On Linux, CASA 6.7.6.14's `table.calc("shape(transpose(array(1.,2,0)))")`
terminates the Python process with SIGSEGV. The same happens with
`marray(array(1.,2,0),array(F,2,0))` as the input to `transpose`.

casa-rs returns `[0, 2]` in both cases. Transpose reverses the axes even
when there are no elements to move. The spectral content probe therefore
treats the transposed cell as defined and empty. The regression tests are
`transpose_preserves_empty_axes_with_or_without_a_mask` and
`mask_reductions_admit_only_selected_boolean_cells`.

## TaQL can combine different observing days in one date group

In CASA 6.7.6.14, make a table `tab` with a scalar string column `STAMP`
containing `2024-02-28`, `2024-03-01`, `2024-02-29`, `2024-02-28`,
`2024-03-01` and `2024-03-01` in that order. Projecting
`DATETIME(STAMP)` gives the expected Modified Julian Dates 60368, 60370,
60369, 60368, 60370 and 60370. Yet the following query returns a single
count of 6.

```sql
SELECT GCOUNT() AS V FROM tab GROUP BY DATETIME(STAMP)
```

Casacore stores a date key as a number but compares its unused string
field when ordering keys. All six keys therefore compare alike.
The Rust `Table::query_result` path returns no rows for this grouping.
It hashes the dates but fails to recognize even equal dates when
retrieving the groups.

For these date strings, using `GROUP BY MJD(DATETIME(STAMP))` instead
gives the three expected counts of 2, 3 and 1 in both implementations.
The numeric key preserves the distinctions already present in the
projected dates.

## A Python-style TaQL slice ending at zero can select every channel

On the 1,058-row `mssel_test_small.ms` fixture, CASA 6.7.6.14 and
casacore C++ select 370 rows with this query.

```sql
USING STYLE PYTHON SELECT * FROM "mssel_test_small.ms"
WHERE ANY(FLAG[0:0,0:1])
```

Casacore converts the exclusive stop `0` to an inclusive `-1`, then
resolves `-1` to the last channel. This gives the same rows as
`FLAG[0:,0:1]`.

casa-rs keeps Python's exclusive stop so that requesting zero channels
cannot silently select the full band. The slice is empty and the query
selects no rows. With `FLAG[0:1,0:1]`, all three implementations select
368 rows. Ordinary one-based TaQL still includes the stop, so `1:1`
selects the first element.

## TaQL SELECT DISTINCT can change which values appear on a page (#3090)

Create a catalog with integer IDs 0 through 49, flux `0.1 + 0.5 * id`,
and categories `star`, `galaxy`, `pulsar`, `quasar`, `nebula` repeating
in that order.

```sql
SELECT DISTINCT upper(category) AS KIND FROM catalog
ORDER BY flux DESC LIMIT 3 OFFSET 1
```

On Linux, CASA 6.7.6.14 and casacore 3.7.1 return `STAR, PULSAR, QUASAR`.
With `WHERE id >= 17` before `ORDER BY`, they return `PULSAR, GALAXY, STAR`.
Casacore's `TableParseQuery::doDistinct` sorts the projected columns to
remove duplicates, then restores the input order of the surviving rows.
The sort can keep a later occurrence of a value.

casa-rs keeps the first occurrence of each projected value in the ordered
input before applying the offset and limit. Both queries therefore return
`QUASAR, PULSAR, GALAXY`. Adding lower-flux duplicates leaves this page
unchanged. This decision concerns `SELECT DISTINCT` only.

## Large spectral-window strides can select every channel (#21)

CASA 6.7.6.14 on Linux with `ms_trial.ms` returns `[0, 2, 7, 1]` from
`ms.msseltoindex` for both `0:2~7^2147483647` and `0:2~7^4294967296`.
The nearby stride 2147483520 survives unchanged. Casacore 3.7.1's
`MSSpwGram.yy` converts the step to an `Int`. A zero step represents
the default stride of one, as confirmed with `0:2~7^0`.

The native numeric selector also treats textual `^0` as the default.
It keeps a positive stride at its parsed width and selects only channel 2
in both large-stride cases. Narrowing the step could silently change
which data are selected or prevent the iterator from advancing.

## AW-projection pairs the partner hand's visibility with the conjugate-baseline cell

- Status: likely CASA bug; casa-rs follows it for parity (#667, PR #668)
- Affected code:
  - `casatools/src/code/synthesis/TransformMachines2/AWVisResampler.cc`
    (`getConvFunc_p`, `DataToGridImpl_p`, `GridToData`)

### Summary

For a row with `w ≤ 0`, `getConvFunc_p` selects the conjugate-baseline cell of
the outer correlation's Mueller element (`conjMNdx`, the partner hand:
`RR ↔ LL`, `RL ↔ LR`), and `DataToGridImpl_p` then grids the visibility of the
*selected cell's* hand (`visVecElement = muellerElement % nDataPol`), not the
outer correlation's. The RR grid receives `RR × conj(CF_RR)` for `w > 0` and
`LL × CF_LL` for `w ≤ 0`; `GridToData` likewise reads the partner's model
grid into the outer visibility. Stokes I of an unpolarized source is
unaffected (the two hands are equal); per-hand grids of data whose hands
differ, such as a circularly polarized source, mix the hands on the `w ≤ 0`
rows.

### Why this looks like a bug

The Mueller element of a real power pattern has a Hermitian transform, so
the RR kernel at `−|w|` is the conjugate of the kernel of the mirrored RR
beam at `+|w|`; for the EVLA squint (R and L beams offset in opposite
directions) the mirrored RR beam is the LL beam, which is why the partner
cell stands in for the conjugate. The visibility being convolved is still
the outer hand's. The index `muellerElement % nDataPol` returns the column
of the selected cell's own element instead of the column of its position in
the conjugate Mueller matrix.

### Effect

On `refim_mawproject` (CASA 6.7.6.14, Stokes I, `wbawp=True`,
`conjbeams=True`) the two pairings differ by 3.06e-3 normalised RMS in the
dirty image. casa-rs compiles CASA's pairing (`casa-imaging-operator`,
`aw::routing` into `MuellerRouting`) and agrees with CASA to 2e-7.


## FLAG_CMD rewrites may truncate a longer saved command

CASA 6.7.6.14 reads FLAG_CMD.COMMAND into a NumPy string array during
`split` and `mstransform` post-processing. The array holds strings no longer
than the longest original command. Replacing a spectral selector with a longer
one can cut off later arguments before the table is written. The paired
`ms_flag_commands_oracle.py` test reproduces the truncation when an inactive
channel bin is negative and checks the complete rewritten command independently.
casa-rs writes the full command to the variable-length table column.
[Owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## AW-projection predicts with the unrotated w

- Status: CASA inconsistency between gridding and prediction; casa-rs follows it for parity (#667, PR #668)
- Affected code: `AWVisResampler.cc` (`GridToData` reads `vbs.vb_p->uvw()(2, irow)`;
  `DataToGridImpl_p` reads the rotated `vbs.uvw_p`)

### Summary

`AWProjectFT` hands the resampler the uvw rotated to the image phase centre
and the phase shift (`vbs.uvw_p`, `dphase_p`) together with the VisBuffer
(`vbs.vb_p`). `GridToData` selects its w-plane and tap conjugation from the
VisBuffer's unrotated w while placing the sample at the rotated u, v with the
rotated phasor; `DataToGridImpl_p` uses the rotated w for both. The two
differ only where the rotation moves a w across a plane boundary or through
zero. casa-rs carries the unrotated uvw per row (`RowContext::original_uvw_m`,
`ConvolutionFunctionSet::prediction_w`) and keys the AW prediction on it.

## `importvla` stale `VLACDA` cache crash on old VLA export data

- Status: likely CASA `importvla` bug
- Affected code:
  - `casatools/src/code/nrao/VLA/VLACDA.cc`
  - `casatools/src/code/nrao/VLA/VLABaselineRecord.cc`
- NRAO Archive file: `AG189_1_46325.23029_46325.80807.exp` (archive revision 11)

### Summary

`importvla` can abort on old VLA export data when a CDA is valid in one logical record
and absent in the next. The immediate failure is the `offset != 0` assertion in
`VLABaselineRecord::attach()`.

### Likely mechanism

`VLALogicalRecord::read()` reattaches all four CDAs on every logical record. `VLACDA`
caches baseline-record objects, so if a CDA was populated on one record and then becomes
absent on the next, `VLACDA::attach()` can try to reattach cached baseline objects using
offset `0`, which triggers the assertion in `VLABaselineRecord`.

### Proposed fix

In `VLACDA::attach()`, if the new CDA is invalid (`itsOffset == 0`, or equivalently no
baseline data are present), clear the cached baseline objects and return before any
reattach path runs.

## `importvla` leaves a failed MeasurementSet at the output path

CASA 6.7.6.14 leaves an empty MeasurementSet when `importvla` finds no matching
data, for example when selecting L band on `AT166_1`. It also leaves a partially
filled MeasurementSet if the first archive is readable and a later path is a
directory. `importvla` then rejects a retry at the same path because the output
already exists. casa-rs stages the MeasurementSet, task history and `Original`
flags together and publishes them on success, so a corrected request can be
retried at the same path. Pre-existing products are preserved.

## `importvla` can ignore a frequency tolerance given as a quantity string

On CASA 6.7.6.14, `AT166_1` produces eight spectral windows with
`frequencytol='3000000000.0Hz'` and five with `frequencytol=3000000000.0`.
The filler reads the magnitude of a parsed quantity and can use the channel
width when string extraction yields zero. casa-rs interprets quantity
strings in Hz when supplied explicitly and checks both forms against CASA's
numeric tolerance. Calls that omit the tolerance use the first CDA channel
width, matching CASA's default on the AS758 archive. The original argument
remains in `HISTORY`.

## `mstransform` channel-mode transformed-grid inconsistency

- Status: likely CASA `mstransform` bug or long-standing implementation quirk
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformRegridder.cc`

### Summary

In the transformed `mode="channel"` / `regridQuant == "freq"` path, CASA appears to anchor
the output-grid start edge using `transCHAN_WIDTH[firstChan]`, while it spaces the uniform
output grid using `transCHAN_WIDTH[0]`.

That is inconsistent once the frame transformation causes per-channel widths to vary slightly
across the SPW. In the EVLA `refim_Cband.G37line.ms` repro case used during parity work,
this produced an output-axis offset of about `0.046 Hz`.

### Why this looks like a CASA bug, not a casacore bug

Direct Rust-vs-casacore measures conversion for the relevant `TOPO -> LSRK` path matched to
about `0.0015 Hz`, so the underlying frame conversion itself does not appear to be the source
of the discrepancy. The remaining offset is introduced later by CASA's transformed-grid
construction policy in `mstransform`.

### Notes

- This is scientifically tiny in the observed repro, but it is semantically inconsistent.
- The effect shows up in transformed channel-mode cubes where the transformed widths differ
  slightly across the SPW.

### Related references

- casacore PR #1464: [Fix missing frame bias in IAU2000 JNAT<->APP conversions](https://github.com/casacore/casacore/pull/1464)
- casacore issue #1465: [Unit mismatch in setMaximumCacheSize: bytes passed where MiB expected](https://github.com/casacore/casacore/issues/1465)

Those casacore links are not the same bug, but they came out of the same cross-checking and
parity work that surfaced this CASA-side issue.

## `mstransform` preaveraging can misweight a partial spectral bin

CASA 6.7.6.14 warns about preaveraging when the output channel width is at
least twice the input width. The regression for
[#2556](https://github.com/bglenden/casa-rs/issues/2556) selects channels 0–6 of
the 44 GHz transform fixture and regrids from 128 MHz to 384 MHz channels.
The equal-weight preaverage bins have sizes 3, 3, and 1. The second output
frequency is halfway between the last two bin centres. For the first
correlation, linear interpolation gives `24 + 3.333333j` from the middle
bin average `8 + 8.666667j` and final input channel `40 - 2j`. CASA returned
`14 + 3.833333j` for that channel.

Both casa-rs routes average the available samples in the partial bin before
interpolating. The test checks the resulting visibilities, flags, and mean
weight against the calculation above.

## `mstransform` regridding can flag entire windows in a multi-window selection

On the vendored `mssel_test_small_multifield_spw.ms` fixture, the
[#2556](https://github.com/bglenden/casa-rs/issues/2556) comparison selects
observation 2 and SPWs 2–5. The scratch copy's one-receptor FEED labels are
set to Y to match its stored YY correlation. Same-frame regridding with
`mode="channel", start=5, width=2, nchan=22` produces four windows of 1,215 rows.
CASA 6.7.6.14 flags every output sample in the first three windows and 20%
in the last. The input has 20% flagged in every window, with whole flagged
spectra. Regridding the first window alone with CASA retains its 20% flagged
spectra and agrees with casa-rs in flags, weights, and unflagged visibilities.

All four casa-rs format pairings preserve the flagged spectra in each
window. The benchmark uses one window for paired CASA timing and retains
four windows for comparing regridding with ordinary channel averaging on
the native observation route.

## CASA Hogbom `niter` off-by-one bug

- Status: likely CASA bug / legacy interface mismatch
- Affected code:
  - `casatools/src/code/synthesis/ImagerObjects/SynthesisDeconvolver.cc`
  - `casatools/src/code/synthesis/ImagerObjects/SDAlgorithmHogbomClean.cc`
  - `casatools/casacore/scimath_f/hclean.f`

### Summary

In the current CASA `tclean(..., deconvolver='hogbom')` path, `niter=1` appears able to commit
two clean components inside a single minor cycle while still reporting `iterdone = 1`.

Since provider contract 31 (owner approved 2026-10-31), casa-rs defaults its
extra `hogbom_iteration_mode` option to `casa-inclusive` to reproduce this
behavior. Explicit `strict` limits physical updates to the requested budget.
Migrating an older profile warns when that option was omitted and adopts the
inclusive default; explicit values are preserved. CASA's 92 parameter defaults
are unchanged.

The effect is not limited to the top-level `niter=1` case. Any CASA Hogbom
minor-cycle call that enters `hclean` with a positive `cycleNiter` may commit
one more component than the reported minor-cycle count. In a Cotton-Schwab run,
that means the model, residual, restored image, and controller stop/refresh
decisions can shift by up to one extra component per Hogbom minor-cycle block.

The [Sgr A inserted C replay](tutorial-parity/vla-source-subtraction.md#locating-the-inserted-c-peak-difference)
also confirms this at the end of a long run. CASA reports 3,640 more
iterations from the 1,360 checkpoint to the 5,000 limit. Replaying
3,640 fused single-precision updates gives 0.00297 normalized RMS
model error. Update 3,641 reproduces every CASA model pixel exactly.
The extra update changes the peak residual by only 0.002 mJy/beam
after visibility prediction. It cannot explain the 6.2% peak gap.

The first repro used:

- dataset: `.../casatestdata/measurementset/vla/sim_data_VLA_jet.ms`
- setup: `imsize=512`, `cell='12arcsec'`, `specmode='mfs'`, `weighting='natural'`,
  `gain=0.1`, `threshold='0Jy'`, `niter=1`
- observed result: CASA reported `iterdone = 1`, but the output `.model` image contained two
  nonzero clean components

### Likely mechanism

An off-by-one caller/kernel mismatch:

1. `SDAlgorithmHogbomClean::takeOneStep` seeds `starting_iteration = 0`
2. the Fortran `hclean` kernel iterates over an inclusive `do iter = siter, niter`
3. the returned count is then clamped back down to `niter`

With `siter = 0` and `niter = 1`, that inclusive loop permits two update opportunities,
which matches the observed behavior.

### Repro detail

The output `.model` image contained two nonzero pixels:

1. `(264, 331) = 0.6685306429862976`
2. `(265, 331) = 0.6019284129142761`

Their sum matched the reported `modelFlux`, which makes this look like an actual extra component
update rather than a display or reporting artifact.

A second trace on the ALMA TW Hydra tutorial data used `tclean(..., deconvolver='hogbom',
niter=1, cycleniter=1, weighting='briggs', robust=0.5, imsize=250, cell='0.1arcsec')`.
CASA reported one minor iteration, but the model flux was `0.0569704 Jy`; the dirty-image
peak was `0.299844 Jy/beam`, so one strict-gain component at `gain=0.1` would account for
only about `0.0299844 Jy`. The reported model flux is therefore consistent with two committed
Hogbom components in that minor-cycle call.

### Benchmark repro

The same behavior appeared on a medium standard-MFS VLA benchmark dataset:

- setup: `specmode='mfs'`, `gridder='standard'`, `deconvolver='hogbom'`,
  `imsize=1024`, `cell='0.25arcsec'`, `spw='0:0~63'`, Briggs `robust=0.5`,
  `gain=0.1`, `threshold='0Jy'`, `niter=1`, `cycleniter=1`
- observed result: CASA reported `iterdone = 1`, but the output `.model` image
  contained two nonzero clean components:
  1. `(510, 510) = 9.177456855773926`
  2. `(508, 507) = 8.556220054626465`

In a strict one-component casa-rs comparison this made the one-cycle residual RMS
difference jump to `3.65e-2`. Running casa-rs with its CASA-compatible Hogbom
accounting (`HogbomIterationAccounting::CasaInclusive`) reproduced both
components and reduced the residual RMS difference to `7.64e-5`, matching the
dirty gridding numerical floor. On the full
`niter=500`, `cycleniter=50` heavy row, the same CASA-compatible mode reduced the
CASA/casa-rs product differences to `.model` RMS `1.71e-7`, `.residual` RMS
`5.68e-5`, and `.image` RMS `5.87e-5`.

## MEM reuses the first mask tile for its alpha update

CASA 6.7.6.14's no-prior `EntropyI::formGDG` advances its model and residual
lattice iterators but does not advance its mask iterator. Its separate
`formGDGStep` does advance the mask. Consequently the alpha update reads the
first mask tile repeatedly, even when the model and residual have advanced to
later tiles. For a 512 × 512 image whose 256 × 128 first tile is outside an
81 × 81 box mask, an instrumented CASA run gives a zero alpha-update gradient
matrix, although its step matrix has a nonzero chi-square gradient. On the
`refim_eptwochan.ms` two-iteration test, the original CASA model differs from
the native model by 0.164 normalized RMS; an offset box gives 0.164 as well.

A local CASA probe replaced only that Gram-matrix calculation with
`formGDGStep`, which computes the same matrix while advancing the mask. The
probe is identical to unmodified CASA for a 200 × 200 single-tile box, and
its 512 × 512 centred and offset box models agree with casa-rs within
2.2e-7 normalized RMS; the other image products also pass their normal
tolerances. This is evidence for the cause, not a replacement CASA reference.
casa-rs reads each pixel's actual mask for both calculations, rather than
reproducing a result that depends on the image's storage tile layout (#1060).

## Standalone MEM doubles the model increment and loses the existing model on cubes

On Linux x86-64 with CASA 6.7.6.14, create fresh 64 × 64 × 1 × N float
images in direction, Stokes I, spectral order. Use one-arcsecond cells
with direction increments (−1, +1) arcsec and reference pixel (32, 32)
in zero-based coordinates. In each channel put a unit impulse there in
`m.psf` and a coincident impulse in `m.residual`. For N = 1, 2, 3 and 4
use the first N amplitudes from [4, 1, 2, 3] Jy/beam. Give the PSF a
circular 4.70964 arcsec beam. Set `m.mask` to one on pixels 30 through
34 inclusive along both direction axes and zero elsewhere. Start each
run without `m.model` and call the task in the image directory.

```python
casatasks.deconvolve(imagename="m", deconvolver="mem", niter=1, gain=0.25,
                     threshold=0.01, nsigma=0.0, fullsummary=True, restoration=False)
```

With one channel, CASA and casa-rs both save 0.06571767 Jy/pixel at
the centre. With two through four channels, CASA saves 0.13143533 there
in channel 0. Its entire model is twice the casa-rs model. Both tasks
still leave 3.934282 Jy/beam at that pixel, and their residuals agree
within 2.4e-7 Jy/beam across the cube.

Repeat the two-channel case with a pre-existing `m.model` containing
0.5 Jy/pixel at each channel centre and zero elsewhere. Both tasks
report `startModelFlux` of 0.5 Jy per channel. CASA writes exactly the
same model pixels as in the run without a model. casa-rs retains the
0.5 Jy and adds the increment, giving 0.56571770 in channel 0. With a
single channel both tasks retain the existing model.

For a unit impulse PSF, the model increment must equal the decrease in
residual at each masked pixel. In the two-channel run without a prior
model, CASA's saved increment exceeds that decrease by 0.065718 at the
first channel centre. casa-rs satisfies the identity within 3e-7 on
these inputs. Its `run_mem_plane` returns the dense increment and final
residual together. `ModelLifecycle::prepare_final_updates` adds the
increment once to the existing model. This observation concerns
standalone `deconvolve` with restoration disabled.

## MatrixCleaner counts the iteration that stops it

- Status: CASA accounting quirk; casa-rs follows it for parity (IF-5, #654)
- Affected code: `synthesis/MeasurementEquations/MatrixCleaner.cc`
  (`MatrixCleaner::clean`), read by `SDAlgorithmMSClean::takeOneStep`

`clean` increments `itsIteration` at the top of each pass and only then tests
the threshold (`abs(strength) < threshold()`) and the 50% divergence rule, so
a step that stops on either reports one more iteration
(`numberIterations()`) than it cleaned components. Multiscale `iterdone`,
the `niter` budget and the per-cycle `summaryminor` counts include it; on
`refim_point` with scales `[0, 6, 10]` CASA reports `[22, 3, 25, 3, 47]` for
`[21, 2, 24, 2, 51]` components when the extra iteration is not charged.
casa-rs charges it (`Solver::charges_stop`).

## Multiscale and multi-term scale convolutions shift by a pixel on odd image sizes

- Status: likely CASA bug; casa-rs does not follow it (IF-5, #654)
- Affected code: `synthesis/MeasurementEquations/MatrixCleaner.cc`
  (`makeScale`, `makePsfScales`, `makeDirtyScales`),
  `MultiTermMatrixCleaner.cc` (`computeRHS`, `computeHessianPeak`)

Scale functions are centred at `(nx/2, ny/2)` and convolved by FFT without
moving that centre to the origin. Single convolutions are re-centred with
`FFTServer::flip`, which rotates by `ceil(n/2)`; double convolutions
(PSF ⊛ scale ⊛ scale) are not flipped, relying on the two `n/2` shifts
cancelling. Both are exact only for even `n`: on an odd axis the scale-
convolved residual is one pixel off its residual and the PSF cross terms one
pixel off the PSF peak. casa-rs convolves with the scale centred at the
origin, which agrees with CASA on every even axis.

## MatrixCleaner's step residual forgets earlier steps

- Status: likely CASA bug; casa-rs does not follow it (IF-5, #654)
- Affected code: `synthesis/ImagerObjects/SDAlgorithmMSClean.cc`
  (`takeOneStep`), `SDAlgorithmBase.cc` (`deconvolve`)

With `cycleniter ≥ 5000` a plane's minor cycle runs in 2000-iteration
`takeOneStep` calls. Each call sets the residual to
`itsDirty − PSF ⊛ (model − prevModel)`, where `itsDirty` is the residual at
the plane's first step and `model − prevModel` only this step's components,
so from the second step on the reported peak residual omits the earlier
steps' subtraction. That peak drives the minor-cycle stop codes 2 and 4.
casa-rs carries each step's residual into the next.

## Peak searches let rounding choose between equal pixels

- Status: CASA behaviour casa-rs follows (exact comparisons); it makes
  parity rows on exactly symmetric skies rounding-dependent (IF-5, #654)
- Affected code: `casacore/scimath_f/hclean.f`, casacore `minMax` as read by
  `MatrixCleaner::findMaxAbsMask` and `MultiTermMatrixCleaner`
  (`chooseComponent`), Clark's `ABSMAXF`

Every CASA peak search compares exactly and keeps the first extreme in its
scan order; casa-rs does the same. On a point-symmetric sky such as
`refim_point`, mirror pixels are equal in exact arithmetic (CASA's dirty
and PSF images are exactly point-symmetric even in float32), and the scale
convolutions and subtractions of the minor cycle break the tie by an ulp or
two, so rounding, not the data, picks the component. On `refim_point`
CASA's rounding went both ways: `MatrixCleaner` took the first mirror in
scan order, and the multi-term cleaner the later one (one tie, at [50,47] /
[50,53], value 4.9e-5, in the last cycle). casa-rs's FFTW plans are chosen
by timing, so its `refim_point` multiscale row comes out at 5.4e-6 or
4.5e-2 NRMS from run to run; its MT-MFS row is 3.4e-4 when the tie goes
CASA's way and 3.1e-2 when it does not (as on `main`). Both outcomes are
equally valid cleans; such rows cannot measure parity, so
IF-5's multiscale and MT-MFS acceptance uses skies without the symmetry
(`refim_twopoints_twochan`, `refim_eptwochan`).

`refim_point_withline.ms` with `spw='0:0~7', niter=50, gain=0.2,
deconvolver='mtmfs'` shows the same thing component by component (#1113).
Running `niter` from 1 to 50 on each side and differencing consecutive
`.model` images gives each iteration's component. Both sides choose the same
pixels through iteration 19. At iteration 20 CASA takes [49,46] and that
casa-rs series takes [51,54], the mirror pixel through the source at [50,50],
with the same strengths to six figures. In five repeats in separate
processes, CASA gave identical images each time; casa-rs gave two outcomes,
one matching CASA and one matching CASA reflected through [50,50]. That
difference (`.model.tt1` 2.4e-2 NRMS, `.residual.tt1` 6.2e-2) falls to
between 6e-8 and 8e-7 on either match, so the case cannot measure parity
either.

## The multi-term weight normalization override is never called

- Status: likely CASA bug; casa-rs follows it for parity (#704, PR #707)
- Affected code: `synthesis/ImagerObjects/SIImageStore.h`,
  `SIImageStoreMultiTerm.h`, `SynthesisNormalizer.cc`
  (`divideWeightBySumWt`)

`SIImageStore` declares `virtual void divideWeightBySumwt()` (lower-case
`wt`). `SIImageStoreMultiTerm` declares `void divideWeightBySumWt()` (upper
case `W`), a different name, so it overrides nothing; its loop that divides
every Taylor weight image by the principal sum of weights is never called.
`SynthesisNormalizer::divideWeightBySumWt` calls
`itsImages->divideWeightBySumwt()`, which reaches the base body and divides
`weight()`, term 0, alone. `MultiTermFTNew::finalizeToSkyNew` writes each
term's raw `getWeightImage` moment, so `.weight.tt1` and `.weight.tt2` stay
the raw Σ W·s^N while `.weight.tt0` is normalized. CASA 6.7.6.14 on
`refim_alma_mosaic` (mosaic, `nterms=2`) agrees: `weight.ttN / sumwt.ttN` is
0.6913 for N = 0, 1 and 2. casa-rs publishes the same.

## AW gridding can continue after a PA cache miss

- Status: CASA 6.7.6.14 bug. Casa-rs reports an uncovered imported buffer (#1070).
- Affected code: `TransformMachines2/CFStore2.cc` (`nearestPA`),
  `VB2CFBMap.cc` (`makeVBRow2CFBMap`) and `AWProjectFT.cc`
  (`findConvFunction`, `resampleDataToGrid`).

`CFStore2::nearestPA` takes the first angle strictly within
`computepastep`, in the imported catalog's sorted angle order. On a cache
miss `makeVBRow2CFBMap` can leave the previous row-to-buffer mapping in
place. `findConvFunction` can generate a missing buffer when its angle
change detector fires. The gridding path also calls the map builder and
continues when that lookup reports a miss.

On `refim_mawproject.ms` with a 5-degree step and default rotation, CASA
creates 31 PA buffers. The warm replay still logs five integrations with
no in-band PA in field 1 and publishes an image. Its residual differs from
the cold run by 2.95e-3 NRMS. Casa-rs reports a missing imported buffer
before publication, preserving its read-only import policy (#1043).
Field 0 is covered by the same cache, and all seven products match CASA
with exact masks. The default 360-degree control also matches across both
fields.

CASA imports sorted PA headers through `CFStore2::resize` with a strict
one-degree tolerance. When a new angle matches a buffer, CASA replaces its
angle and loads the new buffer's cells. Consecutive angles within one
degree therefore leave only the last paired buffer. The row selector then
uses the requested compute step over the surviving angles. A one-integration
control on `refim_mawproject.ms` uses distinct payloads at 177.8 and 178.2
degrees. CASA's dense and later-buffer-only references are exactly equal.
Keeping both buffers in casa-rs had changed the residual by 0.011 normalized
RMS and flipped 82 mask pixels. The coalesced import matches all seven
products, exact masks and controller counts, and leaves the cache files
untouched (#1070).

## AW cache creation and reopening can select different PA buffers

- Status: CASA 6.7.6.14 cold and warm selection differs when PA coverage
  intervals overlap. Casa-rs uses the sorted cache order in both runs (#1070).
- Affected code: `TransformMachines2/AWProjectFT.cc` (`findConvFunction`),
  `CFStore2.cc` (`resize`, `nearestPA`) and `CFCache.cc`
  (`fillCFListFromDisk`).

CASA adds generated buffers in observation order and picks the first PA
strictly inside `computepastep`. Reloading sorts the cache by PA before
applying the same first-match rule. On FIELD 0 of `refim_mawproject.ms`
at 5 degrees, both orders cover all 108 selected integrations using
the same 19 buffers. They select different buffers at 57 integrations.
CASA's cold and warm residuals differ by 3.284e-3 NRMS and 16 mask
pixels. With the same cache pixels, a temporary insertion-order
selector matches all seven CASA cold products. The sorted selector
matches all seven warm products, with exact masks in both comparisons.

Native cache generation plans a centre at each uncovered selected feed
angle and uses CASA's sorted replay order for both fresh and reused
cells. Its cold and warm outputs agree with the CASA warm reference.

## AW aperture rotation can regrid an already rotated cell

- Status: CASA 6.7.6.14 rotation history affects the residual. Casa-rs
  samples the saved cell at each rotation epoch (#1070).
- Affected code: `TransformMachines2/AWConvFunc.cc`
  (`prepareConvFunction`), `AzElAperture.cc` (`rotate2`) and
  `Utils.cc` (`rotateComplexArray`).

The first change greater than `rotatepastep` regrids the current kernel
with cubic interpolation and records the current feed PA. Later changes
regrid those already interpolated pixels. On field 0 of
`refim_mawproject.ms`, a zero-weight integration at -99.639° followed
by the same nonzero integration at 177.839° changes CASA's 5-degree
residual by 1.122e-4 NRMS versus selecting the final integration alone.
Both paths rotate to the same final PA. The default 360-degree control
has identical arrays in both selections.

Casa-rs uses the same strict trigger and cubic interpolation, starting
from the saved cell at each epoch. As in CASA's major cycle, an
integration with no unflagged cross-correlation cannot advance the
rotation. The two selections at the same final PA have identical arrays
and masks in casa-rs. The independent CASA one-integration
control and the full field match all seven products and masks under the
existing limits. The largest full-field NRMS is 6.737e-5.

The same history extends across Högbom major cycles. In the field 0
eight-iteration CLEAN, CASA starts each residual refresh by rotating
the cell left by the previous pass from 90.5703° back to -86.0481°.
Recomputing the final residual in a fresh CASA run with the saved model
and the same inputs changes the residual by 1.879e-4 NRMS. The static
360-degree control repeats exactly. Casa-rs starts each rotation from
the saved cell and uses the selected epoch for both prediction and
gridding. It matches all eight CLEAN products, masks, and iteration
counts, with worst NRMS 2.384e-4 over the full field (#1070).

The wideband two-term case on the 1.2, 1.5 and 1.8 GHz windows of
the same field runs the rotation chain separately during the Taylor
passes. The stock CASA run repeats exactly but differs from casa-rs
by 2.769e-3 NRMS in `residual.tt0` and 3.726e-3 in `residual.tt1`.
Fourteen alpha-mask pixels differ. In a CASA control,
`AzElAperture::rotate2` keeps the same trigger and output angle but
hands `rotateComplexArray` the original cell pixels and original
angle on every call. With just that intervention, both residuals
agree within 1.192e-6 NRMS, both alpha masks agree exactly, and all 19
products pass, including the weak odd Taylor weight check. A
debugger run without the intervention reproduces all 19 stock
products exactly. The three windows share a feed angle and usable
integration times, so casa-rs uses one schedule for all three.

## A/W POINTING lookup differs from the legacy casacore iterator

In CASA 6.7.6.14, `PointingOffsets` gets each antenna's direction through
`VisBufferUtil::getPointingDir`. Its `pointingIndex` searches the original
POINTING table from row zero at every visibility time. By contrast, legacy
`VisBuffer::fillDirection1` and `fillDirection2` pass their last successful
row to casacore `MSPointingColumns::pointingIndex`, which wraps from the end
of the table and treats negative intervals as valid at every epoch.

For `awproject(usepointing=True)` on MSv2, casa-rs follows the CASA A/W
row selection for covered queries. It infers a nonpositive interval's
half-width from the next different time for that antenna in table order,
or the preceding different time if no later one exists. The first covering
row wins unless a nonpositive-interval row is at least as close. For example,
physical rows at 20 s and 10 s with positive intervals of 30 s cover 11 s;
the A/W lookup selects the 20 s row regardless of a previous query.

With only one distinct time for an antenna, a nonpositive sample covers all
times. casa-rs handles this case directly. For an uncovered query, CASA's AW
helper returns its nearest nonpositive row if one exists, or uses the FIELD
phase centre. casa-rs gives uncovered queries to its existing pointing law,
which uses the nearest samples and holds an endpoint under its A/W policy.

## AW pointing can reuse the origin of an earlier convolution buffer

- Status: CASA 6.7.6.14 bug. casa-rs uses the current buffer's origin (#1070).
- Affected code: `TransformMachines2/VB2CFBMap.cc`, `PhaseGrad.cc`
  (`needsNewPhaseGrad`, `ComputeFieldPointingGrad`) and the resampler's
  `accumulateToGrid.inc` and `accumulateFromGrid.inc`.

The gradient array uses the selected PA buffer's maximum CF width. Its
origin is `width/2` for an even width and `width/2+1` for an odd width.
The resampler reads the gradient about `width/2` in either case. A wider
array can survive a switch to a smaller CF buffer on the same field.
PSF formation visits the weight buffer first, and the residual can use its
origin when the two buffers have opposite parity.

On the offset field of `refim_oneshiftpoint.mosaic.ms`, making the imaging
or weight buffer even produces a 0.0325 NRMS change in `.residual.tt0`
between fresh PSF formation and `calcpsf=False,calcres=True` with that same
PSF. The PSF, weights, inputs and cache are identical between each pair.
The uniformly odd control produces identical CASA residuals. Casa-rs uses
the maximum width of each selected imaging or weight buffer independently.
Its fresh and saved-PSF runs agree with all 21 CASA products from the
saved-PSF control, including masks and both PB-corrected Taylor images.
Prediction uses the conjugate of the imaging phase.

## AW MT-MFS restart multiplies saved higher Taylor weights again

- Status: CASA 6.7.6.14 bug. casa-rs recomputes the weights with the PSF (#1070).
- Affected code: `TransformMachines2/CFCache.cc` (`loadWtImage`),
  `AWProjectFT.cc` (`getWeightImage`) and
  `AWProjectWBFT.cc` (`initializeToSky`).

With `gridder='awproject'`, `deconvolver='mtmfs'` and the default
`calcpsf=True`, CASA can read each saved `.weight.ttN` when a run continues
at the same image prefix. `CFCache::loadWtImage` multiplies each saved plane
by `.sumwt.tt0`. The higher Taylor weight images were already written as
raw moments (see the preceding normalization bug).
`AWProjectFT::getWeightImage` also reapplies its sinc grid correction to
the saved, already corrected planes.

In `test_mosaic_mtmfs.test_mtmfs_awproject_cbFalse_twofield` on
`refim_oneshiftpoint.mosaic.ms`, a dirty run followed by ten CLEAN
iterations multiplies the central values of `.weight.tt1` and
`.weight.tt2` by 49,971.44, the principal sum of weights. The final
restored images and residuals also depend on the saved weights. Moving
only the three saved weight images aside before CLEAN makes CASA agree
with a fresh CLEAN on the same observation. casa-rs recomputes weights
when it recomputes the PSF. All 19 products and the iteration counts
agree with both CASA controls under the existing tolerances.

The matching `cbTrue_twofield` case reloads the higher weights by 49,980.72
and fits the same reload and sinc correction to 7.4e-8 NRMS. Fresh CLEAN,
same-prefix CLEAN after moving only the saved weights, and continuation with
`calcpsf=False` each agree with casa-rs on all 19 products and their masks.
Both implementations report ten iterations and two major cycles in each
control.

## A Taylor term gives every Stokes plane the first correlation's sum of weights

- Status: deliberate CASA shortcut; casa-rs follows it for parity (#1065)
- Affected code: `synthesis/TransformMachines2/MultiTermFTNew.cc`
  (`finalizeToSkyNew`, `finalizeToWeightImage`),
  `synthesis/TransformMachines/StokesImageUtil.cc` (`ToStokesSumWt`)

A single-term gridder (`FTMachine::finalizeToSkyNew`) forms each Stokes
plane's `.sumwt` with `ToStokesSumWt`'s coordinate form, from the
correlations the plane is made of: `min(RR, LL)` for I and V, `min(RL, LR)`
for Q and U. `MultiTermFTNew` calls the two-argument form instead, which
"picks the value from the first correlation plane, and fills it into all
stokes planes", as its comment says, valid when every correlation has the
same weights. So a Taylor term's `.sumwt.ttN` holds the first gridded
correlation's sum on every Stokes plane: of parallel-hand data imaged as
`IQUV`, Q and U have Stokes I's sum where a single term's have zero, and
the residual of every plane is normalized by that sum. CASA 6.7.6.14's
`test_stokes_weighting` (call 8, `mtmfs` of `refim_twochan.ms`) writes
`[143360.94] × 4` in every `.sumwt.ttN`. casa-rs forms a Taylor term's sums
the same way.

## With no weight on the first correlation, every Taylor plane is zero

- Status: CASA writes blank products; casa-rs refuses with a diagnostic (#1109)
- Affected code: `synthesis/ImagerObjects/SIImageStore.cc`
  (`divideImageByWeightVal`)

When usable data reach the grids but the first grid plane has no weight,
the Taylor sum-weight rule gives zero to every Stokes plane.
`divideImageByWeightVal` blanks a plane whose sum is at most 1e-7.
casa-rs refuses a Taylor product whose principal sum is nonpositive.

A first correlation explicitly flagged throughout is an earlier case.
`FTMachine::setSpectralFlag` applies the documented ordinary Stokes rule:
a flag on any selected correlation flags the whole channel.
Flagging RR in `refim_point_linRL.ms` leaves RL, LR and LL unflagged,
but CASA 6.7.6.14 writes a blank PSF and then aborts on invalid array bounds.
casa-rs reports that RR is fully flagged before publishing images.
A MeasurementSet containing just RL and LR images QU successfully on
the same data. The complete-correlation control still agrees with CASA.
[Imaging issue #1109](https://github.com/bglenden/casa-rs/issues/1109)

## `restoringbeam='common'` restores every Taylor Stokes plane with the first plane's beam

- Status: CASA behaviour; casa-rs's result is the same (#1065)
- Affected code: `synthesis/ImagerObjects/SDAlgorithmBase.cc` (`restore`),
  `SDAlgorithmMSMFS.cc` (`restore`), `SIImageStore.cc` (`restore`),
  `synthesis/TransformMachines/StokesImageUtil.cc` (`ToStokesPSF`)

`SDAlgorithmBase::restore` passes its restoring beam by non-const
reference to `SIImageStore::restore` on each Stokes plane's sub-store, and
the first plane's call sets it to that plane's beam (casacore's `SubImage`
holds one beam of the set). Planes 1 to P−1 are then restored with plane
0's beam, and `SDAlgorithmMSMFS::restore` records that one beam
(`setRestoringBeam`), so the image has a single beam. casa-rs restores
every plane with the beam that encloses all the planes' fitted beams, as it
does any image's planes under `'common'`, and records that one beam. The
two agree because `ToStokesPSF` gives every Stokes plane the first
correlation's PSF, so every plane fits the same beam. A beam the request
gives is recorded once in the same way.

## A Gaussian beam fit to collinear PSF samples is unstable

- Status: CASA 6.7.6.14 instability, with a deterministic failed-fit treatment in casa-rs ([#1140](https://github.com/bglenden/casa-rs/issues/1140#issuecomment-6802113024)).
- Affected code: `synthesis/TransformMachines/StokesImageUtil.cc` (`FitGaussianPSF`),
  `synthesis/ImagerObjects/SIImageStore.cc` (`makeImageBeamSet`, `getPSFSidelobeLevel`).

In a 64-square, two-channel Clark restart at 8 arcsec per pixel, the saved
unit-peak PSF of one channel is a one-pixel-wide line. Changing one
off-peak sample by one Float step, about 5.96e-8, moves CASA's fitted
position angle from 10.3232° to 0.0017° or −56.3750°, and the reported
sidelobe from 0.585933 to 0.156330 or 0.900000. All three PSFs have the
same collinear fit support. That support constrains one directional width,
leaving the two-dimensional ellipse underdetermined.

casa-rs checks the selected fit samples on their integer grid and retries
with the existing lower cutoffs. When every attempt with enough samples
is collinear, the plane uses the ordinary failed-fit beam for its domain.
That is the largest fitted beam by area, or a circular 1e-6 arcsec beam
when the domain has no fitted beam. Restoration, the minor-cycle patch,
and the sidelobe calculation use the same beam. Two-dimensional fits and
saved beam metadata retain their existing treatment.

## MT-MFS via cube can abort when the primary-beam cutoff removes the central PSF

CASA 6.7.6-14 aborts for a standard-gridder MVC run on field 0 of
`refim_oneshiftpoint.mosaic.ms` with a 512-square image, 10 arcsec cells,
three output channels, and `pblimit=-0.8`. The reduced Taylor PSF's
positive maximum is 0.035371 at (275, 168), outside the central 80-square
region. Both a ten-iteration run and a dirty run with restoration enabled
reproduce the abort.

`MatrixCleaner::validatePsf` leaves the peak at (0, 0) when its central
search sees only zeros. `MultiTermMatrixCleaner::computeHessianPeak` then
uses that location to slice its 80-square convolution patch and throws an
uncaught array exception for the negative corner (-40, -40).

casa-rs rejects the clean request with a task error when the Taylor PSF
has no positive finite peak in the central patch. Its dirty path
publishes the cube and Taylor products without attempting that solve.
With the same input and `pblimit=-0.1`, both clean runs complete ten
iterations and three major cycles and stop at the iteration limit.
[Issue #1140](https://github.com/bglenden/casa-rs/issues/1140).

## The analytic PB ignores a failed `toPixel`

- Status: likely CASA bug; casa-rs does not follow it (#702, PR #707)
- Affected code: `synthesis/TransformMachines/PBMath1D.cc` (`apply`)

`PBMath1D::apply` converts the pointing to a pixel with the image's direction
coordinate (`toPixel`) and ignores the call's result, so a pointing the
projection cannot place, such as one 90° or more from the image centre under
SIN, is centred on whatever pixel the failed call left. casa-rs adds no beam
for a pointing 90° or more from an image domain's centre and refuses any
other projection failure.

## A mosaic cube restart grids at the saved alternate PSF direction

CASA 6.7.6.14 takes the saved PSF coordinates when it creates a temporary
channel subimage for `calcpsf=True` in a cube restart. `CubeMajorCycleAlgorithm::subImageStore`
constructs a `SimpleSIImageStore` from that subimage, and the constructor
takes its coordinates from the PSF when one is present. The gridded
sensitivity and PB then correspond to the saved PSF direction, though
CASA writes them into the main image's coordinate system.

On the three-channel natural `refim_alma_mosaic.ms` cube in #1062, change
only whether `tclean` starts fresh or resumes a saved cube whose PSF is
centred 7.5 arcsec away. When recomputing the PSF, CASA's residual, PB and
weight image differ from the fresh run by 0.318, 0.167 and 0.337 NRMS.
Replacing only the direction coordinate in a copy of the saved PSF makes
all three products and the recomputed PSF agree exactly with the fresh
run. Reusing the PSF with `calcpsf=False` preserves the saved PSF and its
coordinates and does not trigger the defect.

casa-rs recomputes the cube's PSF at the requested centre and records
that direction in its WCS. The main products use the main image's
geometry. The regression
`reforming_a_mosaic_cube_psf_uses_the_requested_geometry` checks the
PSF, beams, PB, weight, residual and sums on a cube restart.

## Retuning a cube chunk can change the native interpolation width

CASA 6.7.6.14 `FTMachine::interpolateFrequencyTogrid` and
`interpolateFrequencyFromgrid` take the width from the separation of the
first two VisBuffer channel centres in the interpolation frame.
`matchChannel` uses the same separation for the prediction halo. VI2 can
return several disjoint frequency slices, and `SynthesisImagerVi2::tuneChunk`
restricts those slices for each chunk. With a selection such as `0:0~1;100`,
a chunk might start with channels 1 and 100 while the complete selection
starts with 0 and 1.

For a linear cube, casa-rs preserves the first selected pair at each epoch
before clipping the read support, and evaluates those centres in the
interpolation frame. Each wave retains the selected channels that bracket
it at any observed epoch, including when a Doppler shift changes which
channels are adjacent. The fine gridding and prediction coordinates and
prediction halo agree with the resident cube through gaps and uneven
channel spacing.

## Last-bit widths can switch the fine grid of a tracked cube

CASA 6.7.6.14 uses the floor of the ratio of two channel-centre
subtractions in `FTMachine::interpolateFrequencyTogrid` and
`interpolateFrequencyFromgrid`. On the public 12-channel Venus
`cubesource` observation, a width of three native channels has a
reported spacing of about 732454.026 Hz. At the same REST origin,
changing the width by 0.0001220703125 Hz (four coordinate ULPs)
leaves WCS within the comparison tolerance and changes the standard
linear cube's first three sums of weights from 37378.4766 to 56067.7148.
Its worst residual plane changes by 0.318 NRMS. The mosaic comparison
also differs in 1,359 primary-beam mask pixels. Nearest and the
731 kHz and 734 kHz linear controls agree with casa-rs.

The endpoint support can also change at a fixed width. Lowering the
REST origin by 0.0023193359375 Hz at about 261.8 GHz changes CASA's
last mosaic plane from 130727.0859 to 131578.3125 in sum of weights,
with about 0.0357 residual NRMS and 204 primary-beam mask differences.
These measurements use the same visibility data and fixed three-sample
width for both CASA outputs.

When a tracking ephemeris supplies a Doppler conversion into REST,
casa-rs uses the corresponding integer count if channel-centre precision
cannot distinguish the width from that many native intervals. Gridding,
mosaic beam selection and prediction use the first full-selected pair
for both its width and its precision, even when a wave reads other
channels. Resolved noninteger widths and fixed REST-tagged data cubes
retain the floor rule. The
`source_frame_bin_count_is_stable_at_channel_coordinate_precision`
law pins the integer and both neighbouring controls. The tracked cubic
read plan preserves selected channels whose stencils reach the image
band over the selected epochs. On the Venus mosaic, removing native channel 0 from CASA's
selection dropped one integration from the leading plane. The
`a_tracked_cubic_cube_reads_its_selected_guard_channel` test distinguishes
that needed guard from a channel the user excludes.

## The cube Briggs weightor grids and looks up its density in different uvw frames

- Status: likely CASA bug; casa-rs does not follow it (#712 review by Fable
  and Astra)
- Affected code (CASA 6.7.5.18 and 6.7.6.14):
  - `casatools/src/code/synthesis/TransformMachines2/BriggsCubeWeightor.cc`
    (`weightUniform`, `getWeightUniform`)
  - `casatools/src/code/synthesis/TransformMachines2/GridFT.cc` (`put`)

`BriggsCubeWeightor`, which weighs cubes under uniform and Briggs weighting
(`perchanweightdensity`), fills its density grid through `GridFT::put`, which
rotates each row's uvw to the image phase centre (`rotateUVW`, `GridFT.cc:778`).
It then looks each row up, and tapers it, at `vb.uvw()`, the unrotated
MeasurementSet uvw (`BriggsCubeWeightor.cc:826, 860-861`). The grid and the
lookup use different frames. When the phase centre is the field centre the
rotation is the identity and nothing changes; for a cube with a phase centre
away from the field centre, or a multi-field cube, a row reads the density of
a different cell from the one its own sample was counted in, so its weight no
longer follows the local density. The MFS weightor (`VisImagingWeight`)
accumulates and looks up in one frame, the MeasurementSet uvw.

casa-rs bins and looks up the cube rule at the rotated uvw, one frame for both
(`the_cube_density_bins_and_looks_up_the_rotated_uvw`), and the standard (MFS)
rule at the MeasurementSet uvw, as `VisImagingWeight` does
(`the_standard_density_bins_the_measurement_set_uvw`). Cubes imaged at their
own field centre agree with CASA either way; off-centre and multi-field cubes
under a density weighting differ from CASA's weights by this mechanism.

Measured on a mosaic (2026-11-03, #818, CASA 6.7.6.14, CPU f64). On a mosaic
a row's uvw is `MosaicFT`'s reprojection (`girarUVW`, in which w does not
reach u and v), so casa-rs bins and looks up a mosaic cube's density there,
while CASA bins at `GridFT`'s rotation and looks up at the MeasurementSet
uvw. On `refim_alma_mosaic.ms` (three fields 7.5″ apart, three channels,
350×280 at 0.06″, `mosweight=True`, where each field's density is its own,
`BriggsCubeWeightor`'s `multiField`):

- one field imaged at its own centre agrees with CASA on every product, the
  PSF to 1e-7 and `.sumwt` exactly, under uniform and Briggs weighting;
- the same field imaged at its neighbour's centre differs, uniform weighting
  PSF NRMS 2.6e-2 and `.sumwt` 4.1e-4: 4,135 of its 130,032 (row, channel)
  weights differ from CASA's `IMAGING_WEIGHT`;
- an evidence-only build that grids the density at `GridFT`'s rotation of the
  MeasurementSet uvw and looks it up at the MeasurementSet uvw, as CASA does,
  matches all 130,032 of CASA's weights to 4.2e-10;
- the three fields together, at the test's centre (the middle field's): PSF
  NRMS 9.3e-3 under uniform weighting, 5.6e-4 under Briggs 0.5 (2.6e-2 is
  sparser: each field's density holds a third of the samples); with one
  density over all fields (`mosweight=False`), Briggs PSF 3.9e-4.

So this ALMA mosaic cube's differences under a density weighting, with or
without `mosweight`, are this entry's mechanism (#789 records the
seven-pointing case). An EVLA mosaic cube (`refim_oneshiftpoint.mosaic.ms`,
three one-channel windows) differs from CASA under uniform weighting even
for one field at its own centre, with or without `mosweight` (PSF NRMS
3.6e-3, ten `.pb` mask pixels), where the standard gridder agrees to 1e-7;
this mechanism does not explain it. The terminal density cell described
under #789 has a separate cause.

The M100 Band 3 combination guide also triggers this problem with
`briggsbwtaper`, robust 0.5 (CASA 6.7.6.14, 2026-12-16). Use the first three
5 km/s channels from 1400 km/s, 800 by 800 pixels at 0.5 arcsec, and isolate
field 25 of the 12 m CO split and field 6 of the 7 m CO split. At each
field's own centre the PSF errors are 1.24e-7 and 1.19e-7. At the guide's
J2000 12h22m54.9 +15d49m15 centre the errors are 0.0185 and 0.000748.
Natural weighting at the guide centre removes the large discrepancy.

An independent calculation used the recorded native density contributions,
the rotation between the correlator and imaging directions and the saved
CASA `IMAGING_WEIGHT` tables. Binning with the full rotation and looking up
at the original UVW reproduces CASA's weights to 4.7e-8 (12 m) and 1.0e-8
(7 m) maximum absolute error. Using mosaic coordinates consistently instead
reproduces the native weights to 1.9e-8 and 4.0e-9. The bandwidth taper
therefore does not resolve the frame mismatch. Keep one frame and report
the failed independent comparison. The full 70-channel dirty cube already
differs in PSF by 0.0512 and in sum of weights by 0.00665 before CLEAN.

The EVLA `refim_mawproject.ms` alternate-PSF cube in #1062 also
exercises per-channel Briggs density. The raw PSF NRMS is 0.01356,
whether it uses the requested image centre or a separate PSF centre.
Disabling per-channel density brings both PSFs below 1e-7. With
per-channel density on, replaying the 13,608 CASA row weights for each
centre independently brings both sets of eight image products within
2.14e-6 NRMS, with exact masks and sums of weights. The native density
grid and lookup still use the same frame.

The exact external-table Venus cube in #818 uses `briggsbwtaper` and
`mosweight=True`. CASA adds two guard planes at each end of the REST
density axis. The matched probe across seven fields compared 21,000
weights. With CASA's GridFT accumulation and stored-UVW lookup (using
the stored frequency for the Float coordinates and bandwidth distance),
the weights agree within 3.73e−8 absolute and 8.60e−8 normalized RMS.
GridFT accumulation alone still differs by 1.35e−2 in field 5. Replaying
the complete captured CASA weights independently matches the weighted
cube's seven products within 1.26e−6 per plane, with exact masks and sum
weights and matching WCS, controller counts and beams. The native
single-frame weights give residual NRMS 2.10e−2 and 83 cutoff crossings
against the raw CASA weights. Applying the same rotated coordinates to
both binning and lookup preserves a sample's contribution to its own
cell. This is the same two-frame exception as the fixed-source ALMA
mosaics, now verified on the moving-source bandwidth-taper path.

`simanalyze`'s own cube images meet it with one pointing too (2026-11-03,
the simulation round trip, #980). `simobserve` centres a pointing on the
model's centre pixel. For `core5ps.skymodel`'s 1873 pixels of 0.043″, that is
half a pixel, 0.0215″ west and north, from the reference direction
`simanalyze` images at. CASA's `simobserve` and casa-rs's put it at the same
direction. Under `simanalyze`'s Briggs call on a 4-channel cube, the PSF
differs from CASA's by 3.4e-4 and `.sumwt` by 1.2e-5 at that phase centre.
At the pointing's own direction, they agree to 1.2e-7 and 5.6e-8, and the
clean matches iteration for iteration (900, model 1.7e-7). The mosaic of
the same cube differs by 3.3e-3 under Briggs and agrees within 1e-6 under
natural weighting.

### simanalyze TP seed and feather PSF displays

CASA 6.7.6.14 deletes `cell_asec` after SF TP gridding, then uses it to plot
an interferometric PSF in the same invocation. A TP seed plus `showpsf=True`
raises `UnboundLocalError`. The graphics oracle restores only that display
scale from the selected image cell; native graphics use the PSF image's WCS.

After feathering, CASA changes `imagename` to the feathered stem, then tries
to open `<stem>.feather.psf`, which feather does not create. The oracle and
native figures display the original synthesis PSF. Numerical imaging and
feather calculations are unchanged.

The simalma combination figure deletes existing flat and convolved model
images as part of drawing its panels. Native plotting uses private copies
for the summary calculation and preserves the numerical products, following
the accepted simulation plan.

### simalma configuration names and zero-minute TP exposures

CASA 6.7.6.14's `task_simalma.py` records an unknown cycle as integer `-1`
then compares it with string `'-1'`. A valid ALMA/ACA configuration whose
name has no cycle number raises `TypeError` on Python 3. Native simalma
classifies the configuration directly; the independent oracle corrects only
that comparison. The compact ALMA/ACA integration case exercises these names.

The task formats TP exposure with `%dmin`. A positive `tptime` below one
minute becomes zero and cannot observe its planned pointings. Native simalma
refuses that request before replacing a project. Whole-minute truncation for
valid TP exposures is preserved.

With `tpnant=2`, `pwv=0`, `image=False` and `graphics="none"`, a fresh
CASA 6.7.6.14 project run with `overwrite=False` fails on its second dish
because both child simulations write the same sky-model path. In the
same repro, `overwrite=True` succeeds and writes two `.sd.ms.AntN` tables
with 26 autocorrelations and 26 pointings per dish. Native MSv2 keeps
these table names. MSv4 uses a distinct child stem per dish, including
its sky-model and pointing paths, with the recognized `.ps.zarr` suffix
and no-overwrite store publication.

## CASA omits the final row and column of its cube density grid

`BriggsCubeWeightor::fillImgWeightCol` builds its density with `GridFT`.
In `FTMachine::findGridSector`, a sector reaching the grid's right edge
sets its width to `nxp - x0 - 1` while `x0` is zero-based. The function
then makes the origin one-based for the Float kernel `sectggrids`, which accumulates
through `x0 + nxsub - 1`. The final in-band column is excluded. The
same calculation omits the final row. The weightor can look up those
cells, but their accumulated density is zero and the visibility gets
zero weight.

On CASA 6.7.6.14, field 0 of `refim_oneshiftpoint.mosaic.ms` imaged at
its own centre as a 512² uniform-weighted mosaic cube at 10 arcsec has
two affected rows, one each in spectral windows 1 and 2. They map to
the last column. CASA's captured row weights are zero for both, while
casa-rs gives each 0.5. Changing only the cell size to 9.9 arcsec puts
the same rows in interior columns and CASA gives both 0.5. The natural
mosaic control agrees directly. The standard uniform control agrees
because those rows fall outside its gridding kernel's full support.

Casa-rs keeps the final in-band row and column and rejects cells
outside the density grid. An evidence-only replay of the captured CASA
weights through native gridding reproduces the EVLA mosaic to 7.32e-7
normalized RMS per plane or better, with exact masks, including the ten
pixels affected by the dropped weights (#789).

## Continuum `briggsabs` at robust 0 and noise 0 weighs every visibility infinite

- Status: CASA bug; casa-rs does not follow it (#980)
- Affected code (CASA 6.7.6.14):
  - `casatools/src/code/synthesis/ImagerObjects/SynthesisImagerVi2.cc`
    (`weight`)
  - `casatools/src/code/msvis/MSVis/VisImagingWeight.cc` (the
    `VisibilityIterator2` constructor and `weightUniform`)

Absolute Briggs weighting (`weighting='briggsabs'`, `rmode = "abs"`) divides
each weight by `D·f² + d²` with `f² = robust²` and `d² = 2·noise²`. With
`robust = 0` and `noise = 0` both vanish. For a cube with
`perchanweightdensity`, `SynthesisImagerVi2::weight` refuses the pair
("Absolute Briggs formula does not allow for robust 0 and estimated noise per
visibility 0") before it builds the `BriggsCubeWeightor`; every other density
(a continuum image, or a cube without `perchanweightdensity`) goes to
`VisImagingWeight`, which has no such check, so `weightUniform` divides every
weight by zero and the imaging weights are infinite.

casa-rs refuses the pair in every mode, at the tclean reader (`noise`), the
compiled weighting contract and the operator
(`WeightingGeneration::absolute_density`).

## MultiTermFTNew forms Taylor imaging weights in single precision

- Date noted: 2026-10-11; metric approved 2026-10-15
- Status: CASA rounding; casa-rs does not follow it (#690)
- Affected code: `synthesis/TransformMachines2/MultiTermFTNew.cc`
  (`modifyVisWeights`, `modifyModelVis`)

`modifyVisWeights` holds each channel frequency and the Taylor variable
`(ν − ν₀) / ν₀` in `Float`, and multiplies the `Float` imaging weights by its
powers. The odd moments of `.sumwt` are sums that nearly cancel (two channels
at x ≈ ±1/3 leave Σw·x ≈ −0.05 of Σ|w·x| ≈ 8·10⁴), so this rounding shows as
a 1 % relative difference in `.sumwt.tt1` on `refim_twopoints_twochan`. An
emulation of both codes' arithmetic reproduces both published values to
every stored digit; casa-rs, which rounds the Taylor variable to `f32` once
and accumulates in `f64`, is 0.06 % from the exact sum, CASA 0.93 %. No image
reads the odd moments' sums.

casa-rs keeps its arithmetic. The T1.5 comparison judges an odd moment `k` by
|Δ| / √(tt_{k−1} · tt_{k+1}) and every other `.sumwt` by its relative
difference, both against 1e-6, and leaves `.sumwt` out of a case's image
NRMS. The narrow-band mosaic MT-MFS rows (three channels at 340 GHz) still
miss that bound at about 5e-6 and are listed exceptions until an emulation
confirms the same mechanism there and in the odd-moment weight images.

## Facets of an image size that does not divide

- Status: CASA behaviour casa-rs does not follow (#664)
- Affected code: `synthesis/ImagerObjects/SIImageStore.cc` (`makeSubImage`)

A facet of an `n`-pixel image split `N` ways is `n / N` pixels (integer
division) from `facet · (n / N)`, so when `N` does not divide `n` the top and
right remainder strips belong to no facet: CASA grids and cleans nothing
there, silently. casa-rs refuses such a layout (`NonDivisibleFacetLayout`).

## An unflagged non-finite sample turns the image to NaN

- Status: CASA behaviour casa-rs does not follow (a NaN image loses the
  product, so casa-rs corrects it)
- Affected code: CASA's gridding path, which accumulates unflagged samples
  without testing them for finiteness

CASA grids a NaN or infinite visibility, weight or UVW in an unflagged
sample like any other, and the transform spreads it, so the products come
out NaN everywhere without naming the sample. casa-rs fails the run instead
(`FiniteValuePolicy::RejectUnflaggedInput`, and `PrepareError::NonFiniteUvw`
for UVW found while compiling), naming the row, channel and correlation so
the sample can be flagged. Flagged samples and grid padding are skipped, as
in CASA. The CASA behaviour is as ARCHITECTURE.md has recorded it since the
review of #792; it has not been rerun against CASA for this entry.

## `tclean` images DATA when CORRECTED_DATA is missing, and says nothing

- Status: CASA behaviour casa-rs follows, with a warning (simulation plan
  §3, decision 6)
- Affected code: `synthesis/ImagerObjects/SIMapperCollection.cc` (`grid`),
  `synthesis/TransformMachines2/FTMachine.cc` (`makeImage`),
  `synthesis/ImagerObjects/SynthesisImagerVi2.cc` (`selectData`)

`datacolumn='corrected'` sets `FTMachine::CORRECTED` in `selectData`
without looking at the MeasurementSet. When a VisBuffer has no corrected
visibilities, `SIMapperCollection::grid` and `FTMachine::makeImage` switch
to `OBSERVED`, so `tclean` images `DATA` (less the model in a major cycle).
`SynthesisImager::selectData` once logged "CORRECTED_DATA column does not
exist. Using DATA column instead"; that block is commented out, and CASA
6.7.6's `libcasacpp_synthesis` does not contain the message, so CASA logs
no message for the fallback.

casa-rs's simulator writes `DATA` only, so its imager follows the fallback
and logs CASA's old message as a warning, since the column imaged is not
the one asked for.

VisibilityIterator2's `existsColumn` also counts `CORRECTED_DATA` as
missing in an iteration chunk whose first row's cell is undefined
(`isDefined(0)` on the chunk's attached table), so CASA can image `DATA`
chunk by chunk from a partly written column. casa-rs decides by the
column's presence alone and images an existing `CORRECTED_DATA` as before.
That is a deliberate scope limit, not full parity: casa-tables'
metadata-only probe (`array_cell_is_defined_uncached`) answers only for
lazy, disk-backed `TiledShapeStMan` columns, and one probe would not
reproduce the per-chunk rule.

## The Airy beam's blockage term uses the inverse length ratio

- Status: likely CASA bug; casa-rs follows it (#841, PR #843)
- Affected code: `synthesis/TransformMachines/PBMath1DAiry.cc` (`fillPBArray`)

For a dish of diameter `D` with a central blockage of diameter `b`, the
voltage pattern is proportional to `D²·jinc(x) − b²·jinc(x·b/D)`, where
`jinc(x) = 2J₁(x)/x` and `x = πDθ/λ`. `fillPBArray` tabulates
`(areaRatio·jinc(x) − jinc(x·lengthRatio)) / (areaRatio − 1)` with
`lengthRatio = D/b`, so it evaluates the blockage term at `x·D/b` instead of
`x·b/D`.

For ALMA's default pattern (10.7 m, 0.75 m blockage), the power in the main
lobe comes out about 1% above the physical pattern: 0.507 against 0.500 at
the physical half-power radius, and 0.901 against 0.892 at 42% of that
radius. Every Airy pattern CASA builds this way is affected: the simulator's
`setvp`, imaging's primary beams and the mosaic gridder's `HetArrayConvFunc`
dishes.

ALMA's 10.7 m effective diameter was chosen against CASA's beam, so casa-rs
tabulates the same expression (`casa_numerics::AnnularApertureVoltageTable`)
and its predictions match CASA's to 1.6e-7. The simulator's beam test checks
CASA's formula rather than the physical one.

## The simulator stores TAI as UTC

- Status: CASA behaviour casa-rs does not follow (#841, plan decision 5)
- Affected code: `ms/MSOper/NewMSSimulator.cc` (`observe`, lines 1262-1280)

`observe` converts the reference epoch to TAI and adds its seconds to the
start and stop offsets, then writes the result into TIME, whose MEASINFO says
UTC. The data therefore start TAI − UTC at the reference epoch after the
requested epoch (37 s since 2017, 35 s in 2014). The geometry is computed with
the stored number read as UT1 (line 1546), so CASA's data are
self-consistent; only the schedule is shifted.

casa-rs stores the requested UTC, and also reads the stored TIME as UT1 for
the geometry, so its uvw agree with CASA's at equal stored TIME. A parity run
requests a start later by TAI − UTC at the reference epoch on the casa-rs
side, taken from the measures data and never written in as a number, and
compares rows at equal TIME (`tools/simulation/compare_sm_ms.py`).

The same offset separates the calibration tables the two simulators write
(`setgain` and `setleakage` with `table=`): CASA's TIME is TAI under the UTC
label. `sm.setapply` of a CASA-simulated table to a casa-rs MeasurementSet,
or the reverse, therefore takes its solutions TAI − UTC away (37 s today),
several solutions of 10 s integrations. The `corrupt-setapply-*` scenarios agree with CASA
because their runs are shifted as above; tables solved from real data carry
true UTC and are not affected.

## The simulator charges shadowing to the antenna in front

- Status: likely CASA bug; casa-rs does not follow it (#841)
- Affected code: `ms/MSOper/NewMSSimulator.cc` (`blockage`, lines 1780-1815)

A row's uvw is `R·(X₁ − X₂)`, so `w > 0` puts antenna 1 nearer the source.
`blockage` zeroes antenna 2's blocked fraction when `w > 0` and antenna 1's
when `w < 0`, which leaves the blockage on the antenna in front, the one that
does the blocking. CASA's own flagger (`FlagAgentShadow`, since casapy 4.1)
flags the antenna behind. casa-rs's simulator flags the antenna behind
(`casa_ms::shadowing::ShadowedAntenna::Behind`); the CASA convention remains
available as `CasaSimulatorFront`.

The compact-array scheduling cases in `tools/simulation/simobserve_parity.py`
retain the raw task projects under `casa-raw`. Their independent control uses
CASA's `agentflagger` tool to clear flags and apply its behind-antenna shadow
agent, then predicts again so newly unflagged rows carry the sky signal.
Calling the tool avoids adding unrelated task HISTORY to the reference.

## `setspwindow` relabels every spectral window's frame

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: `ms/MSOper/NewMSSimulator.cc` (`initSpWindows`, line 750)

Each `setspwindow` call ends with `measFreqRef().fillColumn(freqType)`, which
writes the new window's frame into MEAS_FREQ_REF for every row of
SPECTRAL_WINDOW. A TOPO window followed by an LSRK one ends with both
labelled LSRK, although their frequencies were given in different frames.
casa-rs writes each window's own frame.

## `setconfig` accepts coordinate systems it cannot convert

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: `ms/MSOper/NewMSSimulator.cc` (`initAnt`, lines 452-456;
  `longlat2global`, lines 566-575)

For `coordsystem='longlat'`, `longlat2global` logs SEVERE "not yet
implemented"; for an unknown name, `initAnt` logs SEVERE "Unknown coordinate
system type". In both cases the antennas are added at the Earth's centre and
`setconfig` returns True, so the script continues with an array whose
geometry is meaningless. In casa-rs, `longlat` raises RuntimeError and an
unknown name logs CASA's message and returns False; neither adds antennas.

## The tools convert quantities whose units do not conform

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: casatools' argument conversion (`casaQuantity`,
  `casaMDirection`) used by `simulator_cmpt.cc` and the other tools

A tool argument such as `integrationtime` or `freq` is read as a quantity
and converted to the unit the method needs without checking that the units
conform. CASA 6.7.6 takes `integrationtime='10Jy'` as 1e-25 s,
`integrationtime='10m'` (metres, perhaps meant as minutes) as 10 s and
`freq='1s'` as 1 Hz. A direction string whose second or third token does
not read keeps the previous value, so `'J2000 12h00m00 garbage'` has a
declination of 180°. casa-rs refuses both with casacore's "From/to units
not consistent" or a parse error. The conversions CASA defines between
dimensions are kept: a dimensionless number is the SI unit, an angle is a
time at 360° a day, and a length is a frequency through c.

## Simulator calls before `setconfig` abort the process

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: `ms/MSOper/NewMSSimulator.cc` (`initFeeds`, `observe`)

`setfeed` or `observe` before any `setconfig` builds a table slice over zero
antennas. casacore's array code throws `std::runtime_error` (an empty
Slicer), which the tool binding does not catch, and the Python process
aborts. casa-rs raises RuntimeError from `setfeed`, and `observe` returns
False with "Antenna information not yet defined".

## A zero integration time adds rows without bound

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: `simulator_cmpt.cc` (`settimes`, line 221);
  `ms/MSOper/NewMSSimulator.cc` (`observe`)

`settimes` asserts only that the integration time is not negative, and
`settimes()` with no arguments sets 0 s. `observe` then divides the scan's
span by zero to count integrations; over a nonzero span this adds billions of
rows before the disk fills. casa-rs's `observe` returns False for an
integration time that is not positive ("observe: the integration time must be
positive").

## `simutil.readantenna` averages a stale loop variable

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: `casatasks/src/private/simutil.py` (`readantenna`, lines
  1783-1791)

When a configuration file gives absolute coordinates, names no known
observatory and has no `COFA` header, `readantenna` means to place the
observatory at the mean antenna position. It averages `x`, `y` and `z`,
which are the loop variables of the UTM branch, rather than the antenna
lists `stnx`, `stny` and `stnz`. For an XYZ file the names are unbound and
the call raises UnboundLocalError; for a UTM file the observatory becomes
the last antenna. It then assigns `xyz2long`'s (longitude, latitude,
height) to (latitude, longitude, height), so the two angles are swapped.
casa-rs converts the mean antenna position, as the comment intends
(`casa_simulation::readantenna`, which lists its smaller divergences).

## `simutil.readantenna` names antennas after blank lines

- Status: CASA bug; casa-rs does not follow it (#841)
- Affected code: `casatasks/src/private/simutil.py` (`readantenna`)

`readantenna` skips a line with fewer than four values, but still appends a
default `A%02d` pad and antenna name for it, so the names run ahead of the
positions by one for every such line. CASA's own `WSRT.cfg` has two blank
lines, so
`readantenna` returns 16 names for 14 antennas, starting `A00, A01, RT0`,
and a CASA simulation of WSRT names every dish wrongly. casa-rs skips such
lines entirely.

## `measures.measure` applies the next TAI−UTC offset too soon

On Linux, CASA 6.7.6.14 converts 2017-01-01 00:00:20 TAI to
2016-12-31 23:59:43 UTC, one second early. This example prints the
UTC seconds relative to 2017-01-01 midnight and the round-trip error
in seconds. CASA prints `-17 -1`. With `casars.tools.measures` it prints
`-16 0`.

```python
from casatools import measures

me = measures()
tai = 57754 + 20 / 86400
epoch = {"type": "epoch", "refer": "TAI", "m0": {"value": tai, "unit": "d"}}
utc = me.measure(epoch, "UTC")
back = me.measure(utc, "TAI")
print(round((utc["m0"]["value"] - 57754) * 86400),
      round((back["m0"]["value"] - tai) * 86400))
```

TAI−UTC rose from 36 to 37 seconds at 00:00:37 TAI. At 00:00:20 TAI
the offset was still 36 seconds, giving 23:59:44 UTC. ERFA 2.0.1
confirms this with `taiutc` followed by `d2dtf`. casa-rs looks up the
offset at the inferred UTC instant, preserving the round trip.

The same error occurred before each of the 27 positive leap seconds
from 1972 through 2016. These ordinary instants precede 23:59:60 UTC.
How a scalar day encodes the inserted second has no bearing on them.

### The inserted second has no scalar UTC label (#3073)

At TAI MJD `57754 + s / 86400`, CASA 6.7.6.14 returns UTC seconds
relative to midnight of −1.5, −1, −0.5 and 0 for `s` of 35.5, 36,
36.5 and 37. In [`MCEpoch::TAI_UTC`](https://github.com/casacore/casacore/blob/v3.7.1/measures/Measures/MCEpoch.cc#L257-L264)
the offset lookup receives the TAI date. The new offset therefore
applies throughout this interval, including the inserted second.

[IERS Bulletin C 52](https://hpiers.obspm.fr/iers/bul/bulc/bulletinc.52)
and ERFA civil time put the middle two instants at 23:59:60 and
23:59:60.5 UTC on 2016-12-31. On an 86,400-second scalar day these
would alias ordinary times on the next day. The approved casa-rs
policy rejects the entire inserted second. The runtime reports a
positive leap second and `me.measure` warns and returns `{}`. The
surrounding inputs above still give −0.5 and 0 seconds and round-trip
to their original TAI instants.

## The measures tool converts with a frame at MJD 0 and the geocentre

- Status: CASA behaviour; casa-rs does not follow it (#841)
- Affected code: `casatools/src/tools/measures/measures_cmpt.cc` (the
  `measures` constructor)

The `measures` tool starts with a frame of a default epoch (MJD 0 UTC), a
default position (the zero vector) and a default direction (the J2000
pole). A conversion that needs a frame element `me.doframe` has not set uses
these without a warning, so `me.measure(me.direction('J2000', '12h00m00',
'45d00m00'), 'AZEL')` in a fresh tool returns an azimuth and elevation for
1858-11-17 at the centre of the Earth (casacore only notes, at INFO, that MJD
0 is outside its Earth-orientation table). After `me.done()` the frame is
empty and the same call fails with "Cannot convert due to missing frame
information". casa-rs's tool starts with the empty frame, so such a
conversion always fails with that message until `doframe` sets the element.

## `sm.predict` rewrites the model image

- Status: CASA behaviour casa-rs does not follow (#841)
- Affected code: `synthesis/MeasurementEquations/Simulator.cc`
  (`createSkyEquation`, lines 2319-2344)

`createSkyEquation` opens each model as a `PagedImage<Float>`, gives its
coordinate system an LSRK spectral conversion and Hz world units ("FTMachine
only works in Hz and LSRK") and stores it back with `setCoordinateInfo`, so
predicting rewrites the model's `table.dat`. Later reads of the model,
including another `predict`, see coordinates the user did not write; the
CASA oracle (`tools/simulation/casa_sm_observe_oracle.py --model-root`)
copies the model for every call because of it. casa-rs converts the
spectral axis to Hz in memory and never writes the model.

## `sm.predict` accepts models the simulator cannot read

- Status: CASA behaviour casa-rs does not follow (#841)
- Affected code: `casatools/src/tools/simulator/simulator_cmpt.cc`
  (`predict`, lines 620-629); `synthesis/MeasurementEquations/Simulator.cc`
  (`createSkyEquation`, lines 2313-2319 and 2568-2572; `predict`, lines
  2161-2163)

casatools' binding checks each model with `ImageFactory::fromFile`, which
also opens FITS images and complex-valued CASA images. The simulator then
reads each model as a `PagedImage<Float>`. A FITS file is not a table, so
it logs "… is unreadable" and then "No model images found"; a complex image
throws when opened as Float, which `createSkyEquation` catches ("Caught
exception: …"). Either way `sm.predict` logs "Failed to create SkyEquation"
and returns False, and the script continues with DATA not predicted. These outcomes are read from the source
and were not probed. casa-rs's check opens each model as the simulator reads
it, so a FITS or complex model raises RuntimeError "Unable to open image …"
at the call.

## IAU 2000 keeps the IAU 1980 sidereal time and ecliptic obliquities

- Status: casacore behaviour; casa-rs follows it for parity (#850)
- Affected code: `measures/Measures/MCEpoch.cc` (`initConvert`, `UT1_GAST`),
  `measures/Measures/MeasMath.cc` (`applyMECLIPtoJMEAN`,
  `applyTECLIPtoJTRUE`), `measures/Measures/MeasTable.cc` (`fundArg`)

With `measures.iau2000.b_use` set, casacore still forms GAST from the IAU
1982 GMST and the IAU 1980 equation of the equinoxes of `Nutation::STANDARD`,
without the 1994 complementary terms, and every HADEC, AZEL and ITRF
conversion takes its LAST from that GAST. TECLIPTIC rotates by the IAU 1980
true obliquity and MECLIPTIC by `MeasTable::fundArg(0)`, under either model.
That polynomial's T² term is −0.0059″, where IAU 1976 has −0.00059″: 0.37
mas in MECLIPTIC by 2026. casa-rs computes all of these as casacore does
(`casacore_sidereal`, `casacore_frames`), which moved its IAU 2000A
J2000→HADEC from 20.4 to 16.7 mas off casacore, the residual of the APP
step alone.

## Direction latitudes come from an unnormalized vector

- Status: casacore numerical defect; casa-rs does not follow it (#850)
- Affected code: `measures/Measures/MeasData.cc` (`GALtoJ2000`,
  `GALtoB1950`, `MToB1950`, `MToJ2000`), `measures/Measures/MCDirection.cc`
  (`doConvert`), `casa/Quanta/MVDirection.cc` (`getLat`, `get`)

casacore's galactic and FK4 matrices are 10-digit literals, orthogonal only
to about 7e-11 (1.5e-8 for `MToB1950(4)`), and `MCDirection::doConvert`
does not renormalize after applying them. `MVDirection::getLat()` and
`get()` then take `asin(z)`, assuming a unit vector, so the latitude casacore
reports is off by about (|v| − 1)·tan(b) and becomes NaN once z exceeds 1.
casa-rs converts with the same matrices, renormalizes, and reports the
latitude of the unit vector. The two directions agree to 0.01 µas; the
reported angles differ by up to 51 µas for B1950→GALACTIC on the law's grid
and by 1.6 mas for J2000→B1950 at b = −89.77°, where tan(b) is 250
(`measures_frames_interop`).

## IAU 2000 JMEAN to J2000 applies bias and precession in the wrong order

- Status: casacore bug; casa-rs does not follow it (#850)
- Affected code: `measures/Measures/MeasMath.cc` (`deapplyPrecession`)

Under IAU 2000, `applyPrecession` takes J2000 to JMEAN as `in *= B; in *= P`,
v′ = Pᵀ·Bᵀ·v, with B the frame bias and P the precession. The inverse,
`deapplyPrecession`, applies `in = B·in` and then `in = P·in`, which is
P·B·v′, not B·P·v′. The two do not commute, so casacore's JMEAN→J2000 is
not the inverse of its J2000→JMEAN: MECLIPTIC→J2000 and TECLIPTIC→J2000 are
0.14 mas off in 2026, and the error grows with time from J2000. casa-rs
inverts exactly; the frame law compares the IAU 2000 ecliptics from the
equator of date.

## IAU 2000 GMST1 adds the TT day fraction

- Status: casacore bug; casa-rs does not follow it (#850)
- Affected code: `measures/Measures/MCEpoch.cc` (`UT1_GMST1`,
  `GMST1_UT1`), `measures/Measures/MeasTable.cc` (`GMST00`)

Under IAU 2000, `UT1_GMST1` turns the UT1 epoch into TT and adds
`GMST00/(2π)` and 6713 days to it. `GMST00` is already the sidereal time of
day (the Earth rotation angle in [0, 2π) plus precession), so the TT day
fraction is counted twice: UT1 51544.5 gives GMST1 58258.280, against the
IAU 1976 path's 58257.779 and a GAST of 58257.779, and LMST inherits the
error. `GMST1_UT1`'s iteration does not undo it: GMST1 58258.280 converts
back to UT1 51544.999. casa-rs uses the IAU 1976 GMST1 under either model,
as casacore's own GAST does, so its GMST1, LMST, GAST and LAST agree with
each other and, under IAU 1976, with casacore.

## Checking all components of an empty list exits CASA

- Status: CASA exits; casa-rs raises a catchable error (owner approved, #1158)
- Affected code: `componentlist::_checkIndices` and `componentlist::isphysical`

CASA 6.7.6-14 exits its Python process when `componentlist().isphysical()`
checks the default `[-1]` selection on an empty list. The index helper expands
`[-1]` into an empty vector and still reads its first element. An isolated
Mac mini run ended with status 255 and no Python exception. casa-rs raises a
`RuntimeError` so a caller can recover. An explicitly empty selection, `[]`,
returns `True`, as in CASA. The owner approved a catchable error on 2026-11-05.

## Component selection aborts for non-finite or cyclic inputs

- Status: CASA crash casa-rs corrects (#1176)
- Affected code: CASA `componentlist.select` Python binding

With three point components, CASA 6.7.6.14 terminates an isolated Python
process with signal 11 for `cl.select(float("nan"))`,
`cl.select(float("inf"))`, or a list that contains itself. By contrast,
`cl.select([float("nan")])` selects index 0, and a 100-level acyclic nested
list containing 1 selects index 1. The isolated probe and its receipt are
`tools/simulation/componentlist_selection_crashes_oracle.py` and
`frontends/casars-python/python/tests/data/casa_componentlist_selection_crashes.json`.

casa-rs raises `ValueError` for scalar non-finite or cyclic selections and
leaves the selection unchanged. It continues to accept nested acyclic lists
and follows the recorded list-wrapped numeric conversions. This corrects the
process crash: scripts can catch the exception and retain their session.

## Writing a limb-darkened disk without an exponent aborts CASA

- Status: CASA behaviour casa-rs does not follow (#841)
- Affected code: `casatools/src/code/components/ComponentModels/ComponentList.cc`
  (`writeTable`, lines 1016-1022; `readTable`, lines 1155-1161)

A component list holding a limb-darkened disk gets an `Optional_Parameters`
column, and `writeTable` puts each such component's optional parameters in
it; the first is the disk's limb-darkening exponent. A limb-darkened disk
made through `cl.fromrecord` without `optionalParameters` has none, and
writing it throws `casacore::indexError` from the `ComponentList`
destructor, which terminates the process (probed with CASA 6.7.6: `fromrecord`
and `rename` succeed, `close` aborts). Had the empty vector been stored,
`readTable` would read its first element out of bounds. casa-rs leaves the
cell undefined, which CASA reads as the shape's default exponent of 0.05, as
it reads every other row the column does not describe.

## A negative component turns positive under the primary beam

- Status: CASA bug casa-rs does not follow (#841)
- Affected code: `casatools/src/code/synthesis/TransformMachines/BeamSkyJones.cc`
  (`apply(SkyComponent&, …)`, lines 488-511)

With `sm.setvp(dovp=True)`, `SkyEquation::applySkyJones` applies the beam to
each component with `fullspectral` set. That path multiplies the beam-applied
flux, which keeps the component's sign, by a per-channel factor of the
spectrum's sample over `abs(flux)`, which carries the sign again, so a
negative flux comes out positive. Probed with CASA 6.7.6: a −0.4 Jy point
20 arcsec from the pointing centre predicts −0.4 Jy without the beam and
+0.4 Jy times the beam with it. casa-rs keeps the sign;
`sm_components_scenarios.json` keeps negative components away from the beam.

The same defect doubles the phase of complex correlations. In a linear
window, a component with nonzero Stokes U and V has XY = U+iV. The beam path
multiplies each channel's sampled XY by the original XY/abs(XY), rotating it
again; YX acquires the conjugate rotation. In the SIM-10 VP-table controls,
both points have the same original Stokes flux [1, 0.1, 0.02, 0.03] Jy.
CASA's auto-baseline crosshands show exactly this extra unit-phase factor,
while I and Q agree. casa-rs preserves the requested correlation phase.
`sm_voltage_patterns_oracle.py` retains raw CASA rows and supplies corrected
rows by dividing selected correlations by that original unit-phase factor.
No scientific tolerance changes; the remaining documented LSRK-label error
is below the existing 1e-3 threshold in these controls.

The interferometric `simobserve` control `if_joint_polarized` also exercises
this defect in circular products and the joint-sum defect described below.
It keeps the raw project, predicts its image and component separately with
CASA, removes the component's extra original unit-phase factor, and adds
the independent terms. The component is a single constant-spectrum source;
the reference asserts that domain rather than applying one phase to an
arbitrary component list.

## An uncovered first mosaic image suppresses a valid model

CASA 6.7.6.14 accepts `sm.predict(imagename=[outside, inside])` but produces
zero DATA when all pointings lie outside the first image, even though the
second model alone produces signal. `sm_mosaic_coverage_oracle.py` retains
that raw result and captures the valid model alone in a fresh simulator.
Its outside-only control is zero, so linearity independently gives the
expected sum. casa-rs tests coverage for each image and preserves the valid
contribution. The unchanged 1e-3 threshold applies to the actual C++ control.
This is a data-loss defect casa-rs corrects under SIM-10 (#1297).

## Saved Jones-image beams lose or reverse image polarization

- Status: CASA bug casa-rs does not follow (#1297, SIM-10)
- Affected code: `synthesis/TransformMachines/PBMath2DImage.cc`,
  `applyJonesFastX` and `apply(SkyComponent&, ...)` in CASA 6.7.6.14.

The component path reverses its input and output correlations around the
Jones product. The image path constructs the same reversed Jones matrix
but applies it directly to the image correlations. An asymmetric voltage
matrix therefore has different polarization effects on an image and on
its component representation. A one-Stokes sky also retains only one
beam-applied correlation, losing induced Q/U/V. Giving CASA four Stokes
planes with Q/U/V zero changes the prediction even though the sky is the
same. In the named controls, the original one-Stokes image produces equal
XX/YY and zero crosshands, while the equivalent four-plane sky has unequal
parallel hands and nonzero crosshands.

casa-rs applies the same coherency product to image and component signals
and grids all four resulting Stokes planes. `sm_image_beams_oracle.py`
retains the raw CASA rows. Its independent image control supplies the
equivalent four-plane sky and reverses the beam correlation values to
compensate for CASA's image indexing. Those actual C++ rows are the
corrected reference, with the usual 1e-3 threshold unchanged. The scalar
real, real/imaginary and complex beam controls require no such correction. The total-power
controls in `sm_total_power_oracle.py` retain this correction for a
nonzero I/Q/U/V sky, including an ordinary GridFT control (#1299).

`PBMath2DImage::updateJones` also returns its cached beam when the sky
coordinates and shape are unchanged, without testing the pointing or
parallactic angle. An A/B/A observation separated by four hours therefore
keeps the first visit's attenuation for every field. casa-rs refreshes the
beam on each pointing/field transition and retains the visit's orientation
when reusing prediction grids. The `real_image_revisit` control preserves
CASA's raw cached output and compares with actual CASA predictions made
using a fresh simulator for each visit, removing that stale cache. The same
cache suppresses within-scan orientation refresh: the four-integration
`sm_image_beam_refresh_oracle.py` control preserves the raw output and
uses a fresh simulator for each integration. casa-rs refreshes when the
requested angle threshold is crossed; the independent refreshed signal
differs from a frozen beam by 0.56%.

## VLA beam squint depends on the component coordinate frame

In CASA 6.7.6.14, predict a single unpolarized 1 Jy point at J2000
`(2.6198, 0.5917)` radians with the phase centre and pointing both at J2000
`(2.618, 0.593)`. Use the default VLA beam, 25 m antennas, an equatorial
mount to hold the feed angle at zero, one 1.4 GHz channel and circular
feeds. Run `sm.setvp(dovp=True, dosquint=True, parangleinc="360deg")`
and `sm.predict(complist=..., incremental=False)` on fresh copies of the
same MS with autocorrelations enabled.

The zero-baseline RR and LL amplitudes are 0.858152 and 0.920432 Jy.
Expressing only the component direction in GALACTIC with `me.measure`
changes them to 0.889754 and 0.886818 Jy. Converting it back to J2000
restores both values. With squint disabled both hands give 0.890286 Jy
in either frame.

The separation stays at 0.001979912 rad, but the position angle east of
local north changes from 131.012° to 42.294°. Applying the same numerical
squint offsets in each frame's axes reproduces both pairs. The physical
beam should stay fixed when the same point is relabeled. For these fixed
frames casa-rs evaluates the squint in J2000 and retains the first pair.

## EVLA component dosquint is a no-op

CASA 6.7.6.14 accepts `sm.setvp(dosquint=True)` for EVLA, but logs
"No Beam Squint". The synthetic 14.5 GHz controls in
`sm_squint_oracle.py` produce identical DATA with squint disabled, enabled
and a 0.01 degree angle-refresh threshold. The corresponding VLA controls
change by 0.00760 and 0.00923 NRMS, so the workload measures both effects.

`PBMath1DEVLA` declares its own private `squint_p`; its frequency-selection
code updates that member, while the inherited `PBMath1D::apply` reads the
base class's zero offset. casa-rs preserves the observed EVLA response for
CASA equivalence. Applying a physically different EVLA correction would
change existing results and is outside this comparison target. VLA band
offsets and its angle-refresh behavior are implemented separately.

## A single spectral index is read past its end

- Status: CASA bug casa-rs does not follow (#841)
- Affected code: `casatools/src/code/components/ComponentModels/SpectralIndex.cc`
  (`sampleStokes`, lines 138-146 and 213-237);
  `components/ComponentModels/SkyCompRep.cc` (`visibility`, line 314)

`cl.addcomponent(spectrumtype="spectral index", index=α)` stores one index.
The per-frequency `sampleStokes` scales only I by it and leaves Q, U and V
alone; the matrix `sampleStokes`, which `SkyCompRep::visibility` and so
every component prediction uses, has no one-index branch and reads indices
1 to 3 out of bounds. For an unpolarised component the out-of-bounds factors
multiply zeros. Read from the source and not probed: a polarised component
with a single index predicts Q, U and V scaled by whatever follows the
vector. casa-rs reads a single index as `[α, 0, 0, 0]`, so the fractional
polarisation is constant, as the matrix sampler's comments describe;
`sm_components_scenarios.json` gives its polarised components no index.

## The primary beam's component spectrum labels topocentric samples LSRK

- Status: CASA behaviour casa-rs does not follow (#841)
- Affected code: `casatools/src/code/synthesis/TransformMachines/BeamSkyJones.cc`
  (`apply(SkyComponent&, …)`, lines 494-529);
  `components/ComponentModels/SkyCompRep.cc` (`visibility`, lines 303-314)

The full-spectral beam path evaluates the beam and the spectrum at each
channel's topocentric frequency, stores the products in a `TabularSpectrum`
at the channels' LSRK frequencies, and labels it LSRK. `SkyCompRep::visibility`
then looks the table up at the topocentric frequencies, which it takes to be
in the component's frame, so each channel reads the table shifted by the
observatory's velocity, up to about 1e-4 of the frequency. casa-rs evaluates
the beam and the spectrum at each channel's own frequency. With the beam,
`sm_components_scenarios.json` agrees with CASA to 7e-5 and 1e-4 normalized
RMS, against 1.3e-5 or better without it: consistent in size with this
shift, though the shift was not isolated.

## `cl.addcomponent` stores four flux values as Stokes

- Status: CASA bug; casa-rs follows it (#841, owner decision 2026-10-23)
- Affected code: `casatools/src/tools/componentlist/componentlist_cmpt.cc`
  (`setflux`, lines 831-930); `components/ComponentModels/Flux.tcc`
  (`FluxRep::setValue(const Vector<T>&)`, lines 363-368)

`setflux`, which `addcomponent` calls, sets the flux's representation from
`polarization` and then stores four values with
`FluxRep::setValue(Vector<Double>)`, which resets the representation to
Stokes. So `cl.addcomponent(flux=[1, 0.1, 0.2, 0.9],
polarization='circular')` stores I = 1, Q = 0.1, U = 0.2, V = 0.9 rather than
RR, RL, LR and LL (probed with CASA 6.7.6 for 'Circular', 'circular',
'CIRCULAR' and 'linear'). `polarization` still has effects: an unknown name
raises, and one value with a representation other than Stokes raises. casa-rs
does the same, so a script gets the list CASA would give it.

## `cl.addcomponent` stores the flux in single precision

- Status: CASA behaviour casa-rs does not follow (#841)
- Affected code: `casatools/src/tools/componentlist/componentlist_cmpt.cc`
  (`setflux`, lines 858-870)

`setflux` reads the values into a `Vector<Complex>` (single precision) before
storing them as doubles, so `flux=0.1` is stored as 0.10000000149011612
(probed with CASA 6.7.6). casa-rs keeps the values given; they differ from
CASA's by at most one single-precision rounding, 6e-8 relative.

## The `cl` tool records a shape's axes in the units it was given

- Status: CASA behaviour casa-rs follows (#1187)
- Affected code: `components/ComponentModels/TwoSidedShape.cc` (`toRecord`,
  lines 265-330)

`TwoSidedShape` remembers the units its axes were set in, and its record
gives them in those units: a Gaussian made by `addcomponent` with
`majoraxis='1arcsec'` records `{'unit': 'arcsec', 'value': 1.0}`. A shape
read from a table has the units `readTable` sets: arcmin for the axes and
degrees for the position angle, with the errors in radians. casa-rs keeps the
input units while the component remains in memory, and uses the table units
after reopening. It previously always reported the table units, which have
the same physical value but differ in the record. The owner approved matching
CASA's in-memory units on 2026-11-05.

## `cl.addcomponent` keeps a point for a shape it cannot make

- Status: CASA behaviour casa-rs follows (#841)
- Affected code: `casatools/src/tools/componentlist/componentlist_cmpt.cc`
  (`addcomponent`, lines 453-526; `setshape`, lines 1285-1386)

`addcomponent` adds a point and then calls `setshape`, ignoring what it
returns. `setshape` logs SEVERE and returns False for a shape name it does
not know, for a limb-darkened disk ("not implemented yet"), and for an axis
that is not an angle (none given, a number, or another unit), so the
component stays a point at the given direction and `addcomponent` returns
True (probed with CASA 6.7.6). casa-rs does the same and logs the message at
ERROR. Scripts that misspell a shape name therefore get points, as they do in
CASA.

What `setshape` raises, `addcomponent` raises too, after removing the
component it began: an axis that does not read as a quantity (`'garbage'`, a
complex number), and what the shape's constructor raises, such as a
Gaussian's position angle outside ±2π (`Gaussian2DParam::setPA`) or axes that
are not positive. A minor axis longer than the major raises as well:
`TwoSidedShape::fromRecord` (`TwoSidedShape.cc`, lines 229-263) means to
refuse it, but compares the minor axis with itself (`near(minorAxisInRad,
minorAxisInRad)`, line 249), so the check never fires and the constructor
raises instead. casa-rs raises in each case with casacore's message, and adds
nothing.

## `setmosaicfield` sits its grid off the field centre

- Status: CASA bug; casa-rs does not follow it (#841 Phase 2, plan §4
  "Diverged and recorded")
- Affected code: `synthesis/MeasurementEquations/Simulator.cc`
  (`setmosaicfield`, lines 849-901)

`setmosaicfield` tests for an odd count with `(nx/2)!=floor(nx/2)` on
integers. That is always false, so every grid takes the even-count offsets.
Those offsets, `(i − ceil(nx/2)) − 0.5` spacings in right ascension and
`(j − ceil(ny/2.0)) − 0.5` in declination, count `i` and `j` from zero where
one was meant.

Measured with CASA 6.7.6 at 1′ spacing:
- **3 × 3:** right ascension offsets −1.5, −0.5 and +0.5 spacings;
  declination offsets −2.5, −1.5 and −0.5.
- **2 × 2:** −1.5 and −0.5 spacings on both axes.

A centred grid would be at −1, 0 and +1, and at ±0.5.

Over a pole, CASA also sets the right ascension to `|π − α|`, where crossing
the pole adds π.

casa-rs centres every grid: offsets `(i − (n − 1)/2)` spacings, right
ascension divided by the centre's cos δ. It crosses a pole as the sphere
does. The fields keep CASA's names, `{sourcename}_{k}`, numbered down each
column and then across.

## `observemany` pads one name with empty ones

- Status: CASA bug; casa-rs follows its outcome (#841 Phase 2)
- Affected code: `casatools/src/tools/simulator/simulator_cmpt.cc`
  (`observemany`, lines 318-326)

casatools means one source name, or one direction, to stand for every
pointing. It grows the list with `Vector<String>::resize(nptg, true)`, which
keeps the existing elements and default-constructs the rest, so the new
entries are empty strings, not copies. With one name and several pointings,
pointing 1's field is `""`. `NewMSSimulator::observe` raises "Field 1:  not
yet defined", and `sm.observemany` logs it and returns False (measured with
CASA 6.7.6). With one direction, the later pointings have none, and each
keeps the previous pointing's phase centre while the field stays the same.

`casars.tools.simulator` pads the lists the same way, so it returns the same
False, and moves only the first pointing. Unlike CASA, it adds no rows
before refusing (next entry).

## `observemany` adds rows before it looks up later fields

- Status: CASA bug; casa-rs does not follow it (#841 Phase 2)
- Affected code: `ms/MSOper/NewMSSimulator.cc` (`observe`, the vector
  form)

`observe` adds every pointing's MAIN rows (`ms_p->addRow(nNewRows)`) before
its pointing loop. It looks up the first pointing's field before that, but
each later field only when the loop reaches it. A later field that is not
defined raises with the rows already added: their FIELD_ID, TIME and UVW are
unwritten, and the call returns False. casa-rs looks up every pointing's
field before it plans anything, so the same call returns False with the
same message and leaves no rows.

## `sm.predict` through `WProjectFT` without planes crashes the simulator

- Status: CASA bug; casa-rs does not follow it (#841 Phase 2)
- Affected code: `synthesis/MeasurementEquations/Simulator.cc`
  (`createSkyEquation`, line 2465); `synthesis/TransformMachines/WPConvFunc.cc`
  (`findConvFunction`, lines 164-176)

The simulator builds its `WProjectFT` with no w statistics (`minW`, `maxW`
and `rmsW` all −1). For `setoptions(ftmachine='wproject', wprojplanes=…)`
below 1, `findConvFunction` takes its automatic branch, whose largest w
then comes out negative and whose plane count comes out zero or negative.
Measured on CASA 6.7.6: `setoptions` returns True, and `predict` with
`wprojplanes=0` or `-1` kills the Python process with a segmentation fault
(exit 139) after it logs "Fourier transforms will use specified common
tangent point". casa-rs records the planes at `setoptions`, as CASA does,
and its `predict` raises RuntimeError ("W projection needs at least two
planes").

What casa-rs follows of the same machine:
- `wprojplanes=1` returns False from `predict` with CASA's "Convolution
  function integral is not positive".
- `WProjectFT` pads by 1, its constructor's default, whatever
  `setoptions(padding=…)` says.
- Autocorrelations predict zero, since the machine is built with `usezero`
  off.
- Rows beyond the largest w the planes reach (`0.25/|cell|`) predict zero.

## Mixed image/component prediction doubles components at flagged samples

- Status: CASA bug; casa-rs corrects it (#1053, standing deviation policy)
- Affected code: `synthesis/MeasurementEquations/SkyEquation.cc` (`get` of
  an image model) and `synthesis/TransformMachines/GridFT.cc` (`get`)

CASA 6.7.6.14 first predicts components, then adds each image. `SkyEquation::get`
saves the previous model cube, calls the image gridder in place, and adds the
saved cube back. The gridder overwrites unflagged samples but leaves flagged
samples and rows untouched. Those samples therefore contain the previous
component twice. Independent component-only, image-only and joint predictions
reproduce this for both replacing and incremental `sm.predict` after
`openfromms`: a 0.25 Jy component at the field centre contributes 0.5 Jy to a
flagged sample in the joint run, and 0.25 Jy on its own. At the second field,
the same error doubles its complex visibility, including its phase.

casa-rs masks the image prediction before adding components, so each component
contributes once regardless of flags. Incremental prediction then adds the
stored DATA once, and corruption still reaches flagged samples. This follows
the intended sum of sky models without making flagged results depend on whether
an image was supplied. The raw joint results and independent controls are in
`libs/casa/casa-simulation/tests/data/sm_flagged_samples_casa.json.gz`, generated by
`tools/simulation/sm_flagged_samples_oracle.py`; `tests/flagged_samples.rs`
checks both CASA's excess and the corrected independent sum.

## `SDGrid` predicts total power into cross-correlations with no positive uvw

- Status: CASA behaviour casa-rs does not follow (#841)
- Affected code: `synthesis/MeasurementComponents/SDGrid.cc` (`get`, the
  `rowFlags` loop)

`sm.predict` after `setoptions(ftmachine='sd')` samples the model at each
row's pointing. `SDGrid::get` leaves out a row whose uvw has a positive
component (`max(uvw) > 0`), which is meant to keep the cross-correlations of
a single-dish predict at zero. A cross-correlation whose u, v and w are all
zero or negative passes that test and is given the pointing's total power as
if it were one dish's autocorrelation. The original two-antenna probe saw
only rows with a positive component. On 2026-11-11 an eight-antenna,
two-pointing probe reproduced the defect in CASA 6.7.6.14: 56 of 112
cross-correlation rows contain nonzero total power. The other pointing
samples zero brightness; there are also 32 autocorrelation rows.
The raw DATA is retained in `sm_multiple_models_casa.json.gz`, generated by
`tools/simulation/sm_multiple_models_oracle.py`. casa-rs predicts total
power into autocorrelations only; the new test compares those directly
with CASA and requires every cross-correlation sample to be exactly zero.

`GridBoth::get` adds this same SDGrid result to its interferometric result.
Its GridFT has autocorrelations disabled. casa-rs therefore uses single-dish
signals on autocorrelations and interferometric signals on cross-correlations;
`sm_ft_modes_oracle.py` retains raw joint output and uses independent GridFT
cross-correlations as its corrected reference.

The joint PB control also exposes failed-call data loss: with a 64-pixel
image and gridding support 134, CASA returns false but erases selected DATA.
casa-rs rejects the insufficient extent before recording the prediction and
keeps the input DATA. The raw failure and the successful 256-pixel joint PB
calculation are retained in the same fixture.

## The EVLA's beam table has no 11052 MHz fit

- Status: likely CASA bug; casa-rs follows it for parity (#841 Phase 2)
- Affected code: `synthesis/TransformMachines/PBMath1DEVLA.cc` (`init`,
  line 320)

`PBMath1DEVLA::init` fills its map of polynomial beam fits by frequency, in
MHz, one 128 MHz step at a time. In X band the sequence runs 10948, then
10052, then 11180: the second 10052 was meant for 11052. Through
`std::map::operator[]` it replaces the first 10052 fit, so the map has no
11052 entry. The 10052 MHz frequencies use the fit meant for 11052, and
those near 11052 MHz take a neighbour's. The coefficients differ by about 1%
in the linear term, which moves the beam by a few 1e-3 at its half power.
casa-rs's table (`casa_numerics::EvlaPowerPattern`, shared by the
simulator and imaging) is CASA's map as built.

## `sm.close()` aborts the process after a mosaic predict

- Status: CASA bug; casa-rs does not follow it (#841 Phase 2)
- Affected code: `synthesis/MeasurementEquations/Simulator.cc` (`close`,
  after `createSkyEquation` built `MosaicFTNew` with `HetArrayConvFunc`)

After `setoptions(ftmachine='mosaic')` and a `predict` that returns True,
CASA 6.7.6's `sm.close()` kills the Python process: libc++abi prints "Pure
virtual function called!" and raises SIGABRT (exit 134 from a shell).
simobserve's own sequence (`setvp`, `setoptions(ftmachine='mosaic')`,
`predict`, `close`) aborts the same way. It was not traced to the
destructor that makes the call. DATA is complete on disk when it happens:
a rerun whose abort was turned into a quiet exit wrote the same DATA, UVW,
FLAG and TIME bit for bit, and those MeasurementSets agree with casa-rs's
to a few 1e-7 normalized RMS. casa-rs's `close` returns normally. The CASA
oracle (`tools/simulation/casa_sm_observe_oracle.py`) runs such scenarios
(`close_aborts`) in a child process, accepts the abort only when every
`predict` returned True, and records `close` as aborted.

The 2026-11-11 multi-image oracle reproduces the abort with CASA 6.7.6.14
after `sm.done()` as well. Predicting the same mosaic image twice also
produced SIGBUS during cleanup on one run. The isolated child writes its
reference DATA before cleanup; the parent accepts only these identified
cleanup failures and records the process exit separately from prediction.

## Legacy imager cleanup aborts after common-beam prediction

CASA 6.7.6.14 returns success from `imager.ft` with
`setoptions(ftmachine='mosaic')` on a 1.5 GHz VLA MeasurementSet. Both
scratch and virtual predictions reach disk. The next `imager.done()`
call raises SIGABRT with “pure virtual method called.” A separate CASA
process reopens the virtual recipe and reads its model through `uvsub`.
The same cleanup failure occurs with ATCA, GMRT, WSRT, GBT, NRAO140FT,
and the `NONE` telescope pattern.

casa-rs publishes both products and closes the tool normally. The
common-beam oracle verifies that CASA finished prediction before the
cleanup failure and checks live and reopened output against their own
references.
[`imager_common_mosaic_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_common_mosaic_oracle.py) ·
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520)

## Legacy MosaicFT cannot reopen a DEFAULT telescope beam

CASA 6.7.6.14 selects `SimplePBConvFunc` for the literal telescope name
`DEFAULT`. Its live `VPSkyJones` uses a numeric beam from the first dish
diameter. The virtual writer records the telescope name. On reopening,
`MosaicFT::fromRecord` looks up the name through `PBMath` and rejects the
recipe with “Failed to recovermosaic FTmachine” when the lookup is unknown.

casa-rs uses the first dish's numeric beam when reopening the record.
The paired oracle uses the pinned live prediction as that beam's reference
and checks the documented failure from the CASA reader.
[`imager_common_mosaic_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_common_mosaic_oracle.py) ·
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520)

## Legacy nift can abort while preparing a virtual model

In CASA 6.7.6.14, `imager.setoptions(ftmachine='nift')` constructs an
`rGridFT`. Live scratch prediction agrees with GridFT for the paired
visibility fixtures. `CubeSkyEquation::init` falls through to a `GridFT`
cast for the `rGridFT` object. Some virtual and faceted scratch runs
abort during `ft` in that path.

casa-rs uses the shared interferometric prediction and publishes a
`GridFT` virtual recipe. CASA reads that recipe through `uvsub`. The
paired oracle checks the scratch prediction against pinned `nift` and
the virtual prediction against a readable pinned GridFT reference.
[`imager_nift_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_nift_oracle.py) ·
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520)

## Mosaic multi-image prediction depends on image order

- Status: CASA bug; casa-rs corrects it under the standing CASA deviations
  rule (#1053)
- Affected code: `synthesis/TransformMachines/SimplePBConvFunc.cc`
  (`convIndex`, `storeImageParams`) and `HetArrayConvFunc.cc`
  (`findConvFunction`), through the simulator's mosaic machine

With CASA 6.7.6.14, `sm.predict(imagename=[a, b])` through the mosaic
machine gives a different result from predicting the two images separately
and adding their DATA. The deterministic oracle uses a 64-square,
single-plane image and a 96-square, four-plane image, at the same cell size
and phase centre. Against the separately predicted sum, `[a, b]` differs
by 0.00353 normalized RMS and `[b, a]` by 0.0326. Swapping the images
changes DATA by 0.0307. `[a, a]` equals twice the separate prediction of
`a`, so this is not a general failure to accumulate images.

The public CASA source at `4ebd5b1508a5d31b74e7b5f6b89313368d30b9ef`
explains this failure: `SimplePBConvFunc::convIndex` keys the convolution
cache by MeasurementSet and spectral window, omitting image geometry.
`storeImageParams` updates the current image coordinates and dimensions,
but does not invalidate the cached main convolution. `HetArrayConvFunc`
then reuses it for the later model. This source inspection supports the
diagnosis; the numerical reproduction above uses the installed 6.7.6.14
oracle rather than claiming that the public revision is its exact source.

casa-rs prepares each image with its own geometry and adds the predictions.
This follows `SkyEquation::predict`'s evident intent to sum all model
images and avoids silently corrupting DATA according to input order. The
test retains the raw joint CASA outputs and checks that they still expose
the defect. Its independent reference for these two cases is the sum of
the separate CASA predictions, with the usual 0.001 normalized RMS limit;
the limit is not relaxed to admit the defective joint output.

## Legacy MosaicFT can crash with nonzero FEED beam offsets

On CASA 6.7.6.14, a two-field heterogeneous ALMA MeasurementSet with
nonzero receptor-zero `FEED.BEAM_OFFSET` caused the public legacy
`imager.ft` call to exit with signal 11. The fixture has an ALT-AZ mount,
explicit POINTING rows and the `mosaic` Fourier machine. casa-rs applies
the first antenna's rotated feed offset to the buffer pointing and
predicts the scratch and virtual models normally.

The paired control calculates the rotation from the pinned CASA measures
and writes the shifted directions into POINTING with zero feed offsets.
The native scratch and virtual predictions matched this CASA control
within 1.84e-6 normalized RMS. The fixture is in
`tools/casa-compat/imager_mosaic_oracle.py`.
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520)

## Faceted MosaicFT can omit its first facet in later scratch buffers

With CASA 6.7.6.14, `imager.defineimage(facets=2)` and
`imager.setoptions(ftmachine='mosaic')` assign MosaicFT to the first
facet and ordinary GridFT to the others. In a heterogeneous ALMA
MeasurementSet with measured POINTING rows, a bulk scratch prediction
retained the MosaicFT contribution in its first integration and omitted
it in the other eleven. The GridFT contribution was present throughout.

`CubeSkyEquation::getSlice` gives the per-facet transforms a copy of the
visibility buffer. The copy constructor does not initialize or copy the
first antenna's cached direction flag. The original buffer's first
direction is available to the initialization and the virtual reader.

casa-rs evaluates the first antenna's pointing for each integration and
keeps the working visibility buffer across facet transforms. The oracle
compares a native bulk scratch prediction with independent CASA calls
selecting one integration each. It also compares both virtual writers
and readers against a CASA virtual prediction over both fields.
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520) ·
[`imager_facets_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_facets_oracle.py)

## The simulator's mosaic machine is not tclean's

- Status: CASA behaviour casa-rs follows for parity, per machine (#841
  Phase 2, #875)
- Affected code: `synthesis/TransformMachines/HetArrayConvFunc.cc`,
  `SimplePBConvFunc.cc` and `MosaicFT.cc` (the simulator's, through
  `MosaicFTNew`) against their `synthesis/TransformMachines2/` namesakes
  (tclean's)

`sm.predict` after `setoptions(ftmachine='mosaic')` degrids through the
earlier heterogeneous-array machine, and `tclean(gridder='mosaic')` through
the later one. They differ in:
- the dish's support radius: 150″ at 100 GHz for every ALMA and ACA dish in
  the simulator; in tclean, `max(150″, fov/5)` for a 12 m dish and
  `max(300″, fov/3)` for any other;
- the screen's least size: none in the simulator, a tenth of the image in
  tclean;
- the frequency cells (`findUsefulChannels`): from the selected channels
  alone in the simulator, `lround(span / 0.5 % of the top)` cells matched in
  `Float`; stepping down from the window's top frequency in tclean;
- the support search: in the simulator, inwards from the lattice's edge
  along the row and the column one cell off its centre, the radius found
  widened by √2; in tclean, outwards from the weight plane's peak;
- the channel frequencies: the window's own in the simulator; tclean
  converts them to the image's frame (LSRK).

Both grid every row of a window with the widest pair's support
(`MosaicFT` hands `sectgmosd2` and the degridders
`max(convSupportPlanes_p)`), each pair normalised over its own; casa-rs
took tclean's rows each with its own support until #980, which put mixed
12 m and 7 m tclean mosaics 2.5e-3 normalized RMS from CASA, and 1.8e-2 for
the 7 m antennas of a mixed array, where they agree to 6e-7.

On the #875 probe (six 12 m and six 7 m ALMA antennas over three fields at
230 GHz) CASA logs supports `[6, 6, 6]` for the simulator and `[7, 6, 6]`
for tclean, and the two machines' predictions of one model differ by
4.5–5.6e-3 normalized RMS per dish-pair class on a TOPO MeasurementSet and
1.9–2.4e-3 on an LSRK one. casa-rs's mosaic set takes either machine's
rules (`casa_imaging_operator::MosaicRules`): imaging follows tclean's, the
simulator its own.

Both machines reproject rows through `FTMachine::girarUVW`, whose new u and
v take no share of w, where `GridFT`'s `rotateUVW` applies the full
rotation. At offsets of 10–17″ the two differ by a few 1e-4 cells, which
flips the fine offset of a sample near a rounding boundary; with the
mosaic's ten offsets a cell, such a sample moved by up to 10% (#841: 33 of
4,752 rows, until the simulator took `girarUVW` too).

## tclean's mosaic beams for a MeasurementSet know only the dishes met before it

- Status: casa-rs diverges (#980); one beam set over every MeasurementSet's
  dishes for every pass
- Affected code: `synthesis/TransformMachines2/HetArrayConvFunc.cc`
  (`findAntennaSizes`, `findConvFunction`)

With a list of MeasurementSets, `findAntennaSizes` adds each
MeasurementSet's dish diameters to those of the ones the visibility
iterator met before it, and `findConvFunction` rebuilds the beams of a
MeasurementSet's window whenever the iterator moves to another
MeasurementSet (`msId_p != vb.msId()`). In the first pass (the PSF and the
weight image) the first MeasurementSet's beams therefore know only its own
dishes, and in every later pass every MeasurementSet's: the screen size
(the widest dish's support radius) and the gridding support (the widest
pair's) of its rows change between passes, so the result depends on the
order CASA visits the list in. casa-rs builds one set from every
MeasurementSet's dishes and grids every pass with it.

On CASA's own ALMA 12 m and ACA 7 m lists (`test_het_mosaic_mfs_alma_listofms`
CAS-14255 and CAS-14350, 12 m data first, whose pair has the widest
support) only the first pass's screen size differs: every product agrees to
1.3e-5 normalized RMS. With the 7 m data made earlier, so that CASA meets
it first, the first pass grids the 7 m rows with the 7 m support alone, and
the products differ by up to 5.4e-4; each MeasurementSet imaged alone
agrees to 7e-7.

## A mosaic's weight image is transformed in single precision

- Status: casa-rs diverges (#980); its weight image is transformed in
  double precision, so a `.pb` pixel within single-precision rounding of
  `pblimit` can fall on the other side of CASA's mask
- Affected code: `synthesis/TransformMachines2/MosaicFT.cc`
  (`finalizeToSky`: `convertArray(griddedWeight, griddedWeight2)`, then
  `ft_p.c2cFFT(*weightLattice)` on the `Complex` grid)

`MosaicFT` accumulates the gridded weights in `DComplex` but converts them
to `Complex` before their inverse transform, so the weight image, and the
`.pb` (`sqrt(weight / max)`) and pixel mask `SIImageStore::makePBFromWeight`
form from it, carry single-precision rounding: about 1e-8 of the peak,
which is a few 1e-6 of the weight where the beam meets a `pblimit` of
0.05. Pixels the image's symmetry makes equal show it: on
`refim_sim_hetarray_alma.ms` (`test_het_antenna_mosaic_cube_alma.3`,
channel 2), four mirror pixels have CASA beams 0.0500000405, 0.0500001221,
0.0499998446 and 0.0499997467, whose mean, 0.04999993, is casa-rs's
0.0499999261–0.0499999285 at all four. CASA keeps the first two and masks
the others; casa-rs masks all four. At double grid precision casa-rs
grids and transforms the weights in double precision, rounding each pixel
to single only as it publishes it, and does not add CASA's rounding.

Every other pixel agrees: the cube mosaics of that MeasurementSet's cross
baselines (`.3`) and of all its antennas (`.4`) differ from CASA in 2 and 1
`.pb` mask pixels of channel 2, each within 1.3e-7 of `pblimit`, and in no
pixel of their other channels or of the 12 m, 7 m and two-field cubes
(`.1`, `.2`, `.5`); their products agree to 4e-5 normalized RMS. Such
pixels cannot measure parity.

The seven-pointing B10 Högbom control with `mosweight=True` (#818)
has one affected pixel, at zero-based `(603, 1020)` with `pblimit=0.2`.
The unblanked beams reconstructed from the two weight images are
0.2000000128 in casa-rs and 0.1999999561 in CASA. The same pixel crosses
the cut in the PB, restored image, PB-corrected image and residual masks.
A diagnostic cut at either 0.1999998 or 0.2000002 gives identical support
everywhere on the original arrays. The production cut remains at 0.2.
All nine products agree within 1.05e−6 normalized RMS on the common
support, with exact sum weights and matching WCS and beams.

## `sm.predict` phases a moved `observemany` pointing on its field

- Status: CASA behaviour casa-rs follows for parity (#884, which corrected
  the session's own phasing of #861)
- Affected code: casacore `ms/MSOper/NewMSSimulator.cc` (`observe`, the
  vector form `observemany` calls) and `msvis/MSVis/VisBuffer.cc`
  (`phaseCenter`, from FIELD)

A pointing `observemany` gives a direction keeps its field's FIELD row.
`NewMSSimulator` computes its UVW and elevation at the direction and writes
that direction to POINTING, but leaves FIELD as it was. `predict` reads the
MeasurementSet through a `VisBuffer`, whose phase centre is FIELD's
PHASE_DIR, so it phases the pointing on the field while its UVW belong to
the moved direction. Measured on CASA 6.7.6 (twelve ALMA antennas, a second
pointing moved 10.4″ east): a 1 Jy point at the field's direction predicts
1 Jy at zero phase in both pointings, and one at the moved direction
predicts phases spread over ±180° (rms 101°) in the pointing centred on it.

casa-rs follows. A moved pointing's UVW, elevation limit and POINTING are at
the moved direction (`Scan::pointing_rad`), and its DATA is phased on its
field (`Scan::phase_center_rad`). Total power samples where POINTING points
(#874), as CASA's `SDGrid` does. The phasing is what every imager and
calibrator reading the MeasurementSet assumes: FIELD is the only phase
centre it records, so DATA phased on the moved direction would image
shifted by the offset. The UVW at the moved direction are CASA's
inconsistency. They distort the geometry only at second order, in the
offset times a source's distance from the phase centre.

Evidence on the CPU and on Metal:
- `components-moved-pointing` in `tools/simulation/sm_components_scenarios.json`, an image and a component list without a beam: 8.36e-6 normalized RMS;
- the `openfromms-moved-pointing-*` scenarios of `sm_openfromms_scenarios.json`: 0 and 7e-11.

A primary beam follows POINTING independently of FIELD's phase centre
([the next entry](#the-beam-on-a-moved-pointing-stays-where-the-fields-first-row-points)).

## The beam on a moved pointing stays where the field's first row points

- Status: CASA bug; fresh and resumed interferometric simulations centre
  each integration's beam and mosaic kernels on POINTING (#884, #1294,
  #1297). Fresh total-power beam offsets remain on #1299.
- Affected code: `synthesis/TransformMachines/BeamSkyJones.cc` (`changed`,
  `update`) and `synthesis/MeasurementEquations/Simulator.cc`
  (`makeVisSet`'s sort)

`VPSkyJones`, the simulator's primary beam, inherits `BeamSkyJones::update`,
which takes the beam's centre from POINTING (`VisBufferUtil::getPointingDir`)
at the row it updates on. It updates only when `BeamSkyJones::changed`
fires:
- the MeasurementSet, the array or the field changes;
- the parallactic angle moves past `setvp`'s `parangleincrement`. Its
  default of 360° means never;
- POINTING is in a local frame and the time changes.

The comparisons of the pointing directions themselves are commented out.
`predict` iterates FIELD_ID first, then FEED1, ARRAY_ID, DATA_DESC_ID and
TIME. So every row of a field is beamed where the field's first-visited row
points, whichever direction a later pointing of the field was moved to.

Measured on CASA 6.7.6, ALMA at 230 GHz, a second pointing moved 10.4″ east:
- **Field first, then moved:** a point at the moved direction keeps 0.652 of
  the beam's peak in both pointings. The beam stays on the field.
- **Moved first, then back at the field** (Astra's probe on PR #888): 1.0 in
  both. The beam stays on the moved direction.
- **Total power:** `SDGrid` samples POINTING's moved direction while the beam
  stays where the first row pointed. With one antenna, a constant model and
  the BOX kernel, CASA's moved samples are 0.671.

None of these is the beam the moved pointing sees, which follows the
antennas. Fresh and resumed simulations separate FIELD's visibility phase from
POINTING's beam and total-power sample direction. For changing pointings,
`tools/simulation/sm_offset_pointings_oracle.py` retains the raw CASA output
and records a second independent CASA control with a distinct, equal-phase
FIELD identity per integration, forcing the stale cache to refresh. Native
beam and mosaic predictions agree with that control. Fresh fixed/changing
`observemany` controls in `sm_fresh_pointings_oracle.py` use the same
independent cache reset and capture CASA's IERS inputs; CPU and Metal image,
component and mosaic DATA agree below 3e-7 NRMS with unchanged tolerances.
Native total power
continues to use autocorrelations only, correcting the separate `SDGrid`
cross-correlation defect documented above. Incomplete or disagreeing antenna
pointings are explicitly refused before changing the DATA plan.

Fresh total-power `observemany` sampling also follows POINTING; the six
fixed/changing BOX/PB/VP controls in `sm_fresh_pointings_oracle.py` retain
raw output and use the same independent cache reset (#1299). `simobserve` gives each pointing its own field and does
not reach this cache defect.

## `predict` and `corrupt` add scratch columns to a MeasurementSet without them

- Status: CASA behaviour casa-rs does not follow (plan decision 6)
- Affected code: `synthesis/MeasurementEquations/Simulator.cc` (`predict`
  and `corrupt` build a `VisSet`) and `msvis/MSVis/VisSet.cc` (its
  constructor's `addCalSet2` and `initCalSet`)

CASA's simulator writes its steps' results through a `VisSet`, whose
constructor adds MODEL_DATA (1) and CORRECTED_DATA (DATA) to a
MeasurementSet without CORRECTED_DATA. `predict` then sets CORRECTED_DATA to
the new DATA and MODEL_DATA to 1, and `corrupt` sets CORRECTED_DATA to the
corrupted DATA. casa-rs's simulator writes DATA only (plan decision 6), and
after `openfromms` it creates neither column: it keeps those MAIN already
has in step with DATA as CASA does, and leaves a MeasurementSet without
them without them.

## CASA's gain screens read past their transform

- Status: CASA bug; casa-rs does not follow it (#841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`fBM::initialize`, `GJonesCorruptor::initialize`)

`sm.setgain(mode='fbm')` draws each antenna's amplitude and phase screens
with `fBM::initialize` on `n` even slots of 5 s. It fills a half spectrum
`F` of `n/2` values, all but the last, and transforms it with
`FFTServer::fft` into a real `G` whose length the server chooses: the last
value's imaginary part is zero and the server was sized `n`, which is
neither `2·(n/2) − 2` nor `2·(n/2) − 1`, so `G` has `n − 2` values for an
even `n` and `n − 3` for an odd one. It then copies `n` values out of `G`,
the last two or three from past its end, and `GJonesCorruptor::initialize`
scales each screen by its root-mean-square, those values included.

What lies past the end changes from run to run. Measured with CASA 6.7.6:
- three runs of `corrupt-gain` (`tools/simulation/sm_corrupt_scenarios.json`,
  the same seed) gave amplitude scales of 0.969, 0.966 and 1.005 of the
  documented one;
- in a six-antenna probe with `amplitude=[0.1]`, the phases' scale was
  0.15 to 0.22 of it in one run and 1.0 in another;
- with a table written, one run's last solution was unit gain, as zeros
  past the end would make it;
- in one run of `corrupt-gain-table`, antennas 0–6 and 10 of 12 had unit
  gain throughout, their screens normalised by a value large enough to
  flatten them.

casa-rs transforms every slot, so its screens have the documented scale.
The CASA comparison holds CASA's gains to closure only, reports rather than
checks CASA's unit-gain antennas, and compares the two implementations'
screens by their autocorrelations, which a screen's scale does not change.

`settrop(mode='individual')`'s water-vapour series come from the same
`fBM::initialize` and normalise the same way (#841 Phase 4d): in one
probe, antenna 0's phases were all below 5·10⁻¹⁰ rad. casa-rs transforms
every slot there too. On fewer than six slots the spectrum's bins
`i < N/2 − 1` hold only the mean, so whatever varies in CASA's series is
what it read past the transform; casa-rs refuses `individual` mode on so
short a track rather than add no turbulence.

## Gain screens of neighbouring antennas share a seed

- Status: CASA bug; casa-rs does not follow it (#841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`GJonesCorruptor::initialize`)

`GJonesCorruptor::initialize` seeds antenna `a`'s amplitude screen for
receptor `r` with `seed + a + r`, and its phase screen with 100 times that.
Antenna `a`'s second receptor and antenna `a + 1`'s first draw the same
screens: measured, their amplitudes are identical. casa-rs keys each
antenna's and receptor's screens apart.

## `setgain(mode='random')` draws gains about zero

- Status: CASA bug; casa-rs does not follow it (owner, 2026-10-24: follow
  CASA only if there is a good reason for its behaviour, which there is
  not; #841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`GJonesCorruptor::simPar`)

The `random` mode, which `setgain`'s documentation does not list but
`Simulator::setgain` accepts, returns `camp.re·n₁ + i·camp.im·n₂` per
integration, antenna and receptor, without adding one: gains of a few
hundredths, which all but erase the data. Measured with CASA 6.7.6,
`amplitude=[0.05]` on a 1 Jy point: the table's gains have a mean modulus
of 0.065, real parts of mean 0.0000 and standard deviation 0.048, and DATA
a mean modulus of 0.0046 Jy. The `fbm` gains scatter about one, and the
amplitude is documented as the gain variations' scale. Gain errors are
multiplicative and near unity: a well-designed array's gains factor into
antenna gains to within a per cent, and simulations of gain errors draw
deviations of a per cent and a degree about one (Synthesis Imaging in Radio
Astronomy II, pp. 122 and 354; Heywood, *Calibration II*, NRAO Synthesis
Imaging Workshop 2024, slide 22). Nothing in CASA adds the one back for
`random`; it appears in `GJonesCorruptor::simPar` and
`GJones::createCorruptor` only. casa-rs draws
`1 + camp.re·n₁ + i·camp.im·n₂`.

## An autocorrelation row resets its antenna's simulated term

- Status: CASA bug; casa-rs does not follow it (#841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/SolvableVisCal.cc`
  (`setSimulate`)

`SolvableVisCal::setSimulate` fills a solution from its chunk's rows,
setting ANTENNA1's value at every row, and at an autocorrelation sets it to
1 for a multiplicative term instead of a draw. An antenna's autocorrelation
comes before its cross-correlations as ANTENNA1, which set it again, except
for the last antenna, which is ANTENNA1 only of its autocorrelation. So
with autocorrelations written, CASA's default, the last antenna has unit
gain throughout (`setgain`) and a leakage of 1 on both receptors
(`setleakage`); measured, antenna 42 of 43 in `corrupt-gain`. casa-rs
simulates every antenna's term. `settrop`'s `Tf` term takes the same loop
(its modes are not ones whose autocorrelations CASA simulates), and casa-rs
simulates every antenna's there too (#841 Phase 4d).

## `setleakage` simulates only the first two spectral windows

- Status: CASA bug; casa-rs does not follow it (#841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/SolvableVisCal.cc`
  (`setSimulate`, `sizeUpSim`); the cause was not traced

Measured with CASA 6.7.6, five ALMA antennas and `setleakage(table=...)`:
with three, four or eight spectral windows, observed once or twice each,
the table has solutions for windows 0 and 1 only, and `corrupt` logs
"Encountered data spw N for which there is no (simulated) calibration" for
each later window and leaves its rows as they were. `setgain` is not
affected: with four windows its table has solutions for all four, and every
window is corrupted. casa-rs simulates a leakage for every window. The CASA
comparison, `corrupt-leakage`, observes two windows.

## Simulator corruption can reorder correlations even with zero leakage

In CASA 6.7.6.14, use a three-antenna MS with cross-correlations only
and `CORR_TYPE=[XX, YY, XY, YX]`. Set `DATA` in each channel to
`[1+2j, 3+4j, 5+6j, 7+8j]` in that order. Call `sm.openfromms`,
`sm.setleakage(table='d.cal', amplitude=[0, 0], offset=[0, 0])`,
`sm.corrupt()` and `sm.close()`. All D Jones coefficients are zero
and unflagged, yet CASA writes `[1+2j, 7+8j, 3+4j, 5+6j]` to both
`DATA` and `CORRECTED_DATA`. The polarization labels stay unchanged,
so the original YX value now appears as YY.

The same permutation occurs for `[RR, LL, RL, LR]`. CASA preserves
the input with `[XX, XY, YX, YY]` and `[RR, RL, LR, LL]`. Casa-rs
resolves the receptor pairs from the declared correlations and preserves
the input order in all four cases. Zero leakage must leave `DATA` unchanged.

## `setleakage` draws one leakage per window for the whole run

- Status: CASA behaviour casa-rs follows (#841 Phase 3)
- Affected code: `synthesis/MeasurementEquations/Simulator.cc`
  (`setleakage`), `synthesis/MeasurementComponents/SolvableVisCal.cc`
  (`setSimulate`) and `JonesGenLin`

`Simulator::setleakage` simulates with an infinite solution interval: its
table has one solution per spectral window and antenna, spanning every scan
and field, and `corrupt` applies it alike to every scan (measured: eight
scans of two windows). `corrupt` applies it as the linearised
`JonesGenLin`, which raises "JonesGenLin matrix apply (J::aR) incompatible
with VisVector." on data with two correlations. casa-rs follows both, and
likewise does not read `setgain`'s `interval`, whose documentation says it
is not used: CASA's gains are solved per integration.

## A simulated term's table is written when the term is set

- Status: CASA behaviour casa-rs does not follow (#841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/SolvableVisCal.cc`
  (`setSimulate`, `storeNCT`) and `NewCalTable::writeToDisk`

`setgain(table=...)` and `setleakage(table=...)` write the term's
calibration table as soon as they simulate it, replacing a table of that
name, its subtables copied from the MeasurementSet as it then is. casa-rs
writes the MeasurementSet only at `close`, so it writes the table there, from
the MeasurementSet it wrote: its rows, sorted by spectral window, time and
antenna as CASA sorts them, are the same (`tables` in
`tools/simulation/sm_corrupt_scenarios.json` compares them with CASA's), but
the table appears at `close`, after `reset` too, and its subtables include
what was observed after the call. casa-rs replaces only a table at the path;
anything else there is refused.

## `tsys-manual` noise takes stale or borrowed system temperatures

- Status: CASA bugs; casa-rs does not follow them (#841 Phase 3)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`AtmosCorruptor::setCurrTime` and `simPar`),
  `synthesis/MeasurementComponents/SolvableVisCal.cc` (`setSimulate`) and
  `synthesis/MeasurementComponents/Jones.cc` (`JonesScal::invert`,
  `setMatByOk`)

`setnoise(mode='tsys-manual')` adds a unit-amplitude `ANoise` term and a `T`
term flagged `NoiseScale`, whose inverse scales the noise:
σ_ij = c a / sqrt(Δν t) · sqrt(Tsys(A_i) Tsys(A_j)) / (D_i D_j)
(`casa_simulation`'s `corrupt::tsys` has the whole formula). CASA computes
the `T` table when `setnoise` is called, one solution per integration and
spectral window, and applies it at `corrupt` by the nearest time. Measured
on CASA 6.7.6 (the probe scripts and their results are on the NAS under
`casa-rs/issue-841-tsys-3a/probes`; seven antennas of 12 m and 7 m, per-row
variances over 32 to 128 channels):
the formula holds to 4·10⁻⁴ (cross 0.99999 ± 0.00036, autocorrelations
1.0003 ± 0.0009, 12+12, 12+7 and 7+7 m pairs alike, and to 6·10⁻⁴ with every
parameter away from its default), and CASA's `T` table, written with
integrations of 120 s so that the cache below refreshes at each, gives every
row's σ within 1.9·10⁻⁶ of casa-rs's (5,040 rows, two windows). But four
inputs are not the row's own:

- **The airmass is up to 100 s stale.** `simPar` caches each antenna's
  airmass and `setCurrTime` recomputes it only when the solution time has
  moved more than 100 s since (the comment's intent is a 1 % tolerance at
  elevations above 5°). At 10 to 14° elevation with τ₀ = 1 and 2 s
  integrations, CASA's per-integration variance against the formula at the
  integration's own time rises in a sawtooth with a 102 s period from 1.01
  to 1.56, 1.176 ± 0.0014 on average. The cache is not reset at a field
  change either.
- **Rows observed after `setnoise` take another integration's solution.**
  The table holds only the integrations observed by then; a scan observed
  later is scaled by the nearest one. A scan at 51.6° elevation observed
  after `setnoise` got the noise of the earlier scan's last integration at
  72.7°: 0.666 ± 0.002 of its own variance (τ₀ = 0.5).
- **Every row takes the first row's EXPOSURE** (`exposure()(0)`): after
  `settimes` changed the integration time from 10 s to 2 s, the 2 s scan's
  variance was 0.1999 of its own, 0.9994 of the first row's.
- **An antenna without an unflagged row applies as 1.** `setSimulate` skips
  fully flagged rows, so a shadowed or low antenna gets no solution;
  `JonesScal::invert` marks it bad and `setMatByOk` applies it as 1. Its
  rows get the unit noise times the other antenna's scale (variance 1.0006
  of 1 Jy² when both are bad, 1.009 of s_j² when one is).

casa-rs computes each row's σ from its own integration: each antenna's
airmass at the phase centre at the row's TIME, the row's EXPOSURE, its
window and dishes, whatever the flags and whenever the row was observed.
The CASA comparison scenarios (`tools/simulation/sm_noise_scenarios.json`)
observe above 40° elevation with one integration time and no flagged rows,
where the stale airmass moves Tsys by under 0.1 %. casa-rs keeps CASA's
rule for a `T` that is not finite and positive (Tsys overflowing single
precision below the horizon, airmass 1000): that antenna scales by 1.

## A `tsys-manual` term scales every noise term

- Status: CASA bug; casa-rs does not follow it (owner, 2026-10-24: follow
  CASA only if its product is the better simulation, which it is not; #841
  Phase 3)
- Affected code: `synthesis/MeasurementEquations/VisEquation.cc`
  (`collapseForSim`)

`collapseForSim` first adds every `ANoise` term's noise to DATA, then
applies every `NoiseScale` `T` term to DATA, in correct mode. So each
`tsys-manual` term's scale multiplies the noise of every term, its own
and the others'. Measured on CASA 6.7.6: two `tsys-manual` terms of one
seed gave variance 4 σ⁴ (1.004 of it) rather than 4 σ², in Jy⁴, and a
0.5 Jy `simplenoise` term with a `tsys-manual` term gave (0.25 + 1) σ²
(0.998 of it) rather than 0.25 + σ²: the 0.5 Jy noise came out scaled by
the system temperature. casa-rs adds each term's noise with its own σ, as
`simplenoise` terms add, so `simplenoise`'s σ stays in Jy whatever else is
set; terms of one seed still add coherently. `simobserve` sets one noise
term and never reaches this.

CASA's product has no physical counterpart. A system temperature is the
sum of its contributions (receiver, atmosphere, spillover, CMB), which a
single `tsys-manual` term already models; a baseline's noise variance
scales as the product of its two antennas' system temperatures; and the
powers of uncorrelated noise add (Thompson, Moran & Swenson, *Interferometry
and Synthesis in Radio Astronomy*, 3rd ed., pp. 55, 266, 386 and 733).
Multiplying one term's σ by another's gives Jy², not a noise in Jy.

## A refused `tsys-manual` `setnoise` leaves a unit noise term

- Status: CASA bug; casa-rs does not follow it (#841 Phase 3)
- Affected code: `synthesis/MeasurementEquations/Simulator.cc` (`setnoise`)

`setnoise` creates the unit-amplitude `ANoise` term before it checks the
Tsys parameters. A water vapour above 100 mm, or a zenith Tsys that is not
positive or above 10⁶ K, then makes it return `False`, but the `ANoise` stays:
the next `corrupt` adds 1 Jy of noise (CASA 6.7.6, `pwv='200mm'`: variance
0.872 over cross- and autocorrelations, where 1 Jy gives 0.875). casa-rs
refuses such a `setnoise` without adding a term. `tsys-atm` takes the same
path in `setnoise` (the `ANoise` is created before either Tsys mode's
checks; read from the source, not measured), and casa-rs refuses it the
same way.

## `tsys-atm` noise takes its atmosphere half a band below each channel

- Status: CASA bugs; casa-rs does not follow them (#841 Phase 4c)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`AtmosCorruptor::initAtm`, `tsys`, `opac`) and
  `synthesis/MeasurementComponents/SolvableVisCal.cc` (`setSimulate`)

`setnoise(mode='tsys-atm')` scales a unit `ANoise` by a `Tf` term ("TF
NOISE") whose Tsys comes from ATM for each channel:
Tsys(A, c) = (hν/k) e^(τA) (1/(e^(hν/k/T_ebb(A)) − 1) + T_rx/(hν/k)) (1 + g),
τ the zenith opacity and T_ebb the sky's equivalent blackbody temperature
at airmass A, with hν/k from the channel's frequency (`casa_simulation`'s
`corrupt::tsys_atm` has the whole model). Measured on CASA 6.7.6 (ALMA's
site defaults, 1 mm of water, 64-channel windows of 100 MHz from 180 GHz,
across the 183 GHz line, and from 321 GHz, 2 s integrations; the probe
scripts and results are on the NAS under `casa-rs/issue-841-tsys-4c`),
every channel's noise variance agrees with that formula, through
`casa-atmosphere`, with no free parameter (ratio 1.0000 and 1.0027, rms
0.0106 and 0.0100 per channel, against a statistical 1σ of 0.0149) once the
atmosphere is taken at the frequencies CASA gives ATM, which are not the
channels':

- **The atmosphere is half a band below the channel.** `initAtm` builds
  each window's ATM grid from `REF_FREQUENCY`, which the simulator sets to
  the first channel's frequency, with the reference at the middle channel:
  ATM's channel i is at `REF + (i − n/2)·Δν` for the first window and
  `REF + (i − n/2 − 1)·Δν` for the others, and `opac` and `tsys` read
  channel c of that grid. So channel c's τ and T_ebb are those of a
  frequency half the band below it (3.2 GHz for the probe's windows), while
  hν/k is the channel's own. Against the atmosphere at each channel's own
  frequency, CASA's variance across the 183 GHz line is off by a mean factor
  of 6.1 and up to 103; at 321 GHz by 0.39 on average and up to 5.5. The
  shift grows with the window's width and matters wherever the atmosphere
  changes across it: the 183 GHz line's brightness changes by tens of
  kelvin over a few GHz at a 5,000 m site (Thompson, Moran & Swenson,
  *Interferometry and Synthesis in Radio Astronomy*, 3rd ed., p. 746,
  Fig. 13.21), and an ozone line at 231.7 GHz nearly doubles ALMA's system
  temperature within a band (B. Svoboda, *Special Topics: Spectral Lines*,
  NRAO Synthesis Imaging Workshop 2026, slide 18).
- **A one-channel window after the first gets no Tsys.** For n = 1 the
  later windows' channel map is read past its end, which is undefined
  behaviour. In CASA 6.7.6 on macOS the index it read pointed past the grid
  (the log reads "ch 972849296/20"); the term's `T` came out bad,
  `setMatByOk` applied it as 1, and the probe's 2 GHz continuum window at
  230 GHz got unscaled 1 Jy noise (variance 0.996 Jy²). Another build may
  read something else.

casa-rs evaluates ATM at each channel's CHAN_FREQ, for every window and a
one-channel window alike, so a channel's σ follows the sky it observes. As
for `tsys-manual`, each row takes its own integration's airmasses and
EXPOSURE ([stale and borrowed system
temperatures](#tsys-manual-noise-takes-stale-or-borrowed-system-temperatures));
the term is also refused when its zenith Tsys at the first window's centre
is not a number, which CASA's check (> 10⁶ K or ≤ 0) lets through.

## `settrop` turns the phase by the dispersive wet delay alone

- Status: CASA bug; casa-rs does not follow it (#841 Phase 4d)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`AtmosCorruptor::cphase`)

`sm.settrop` adds a `Tf Jones` term whose value for antenna a in channel c
is `exp(i·δ_a·φ(c))`: δ the fractional excess of water vapour over `pwv`
above the antenna (fractional Brownian motion of rms `deltapwv`) and φ
ATM's zenith wet phase delay for `pwv` (`casa_simulation`'s
`corrupt::troposphere` has the whole model). `cphase` takes φ from
`SkyStatus::getDispersiveH2OPhaseDelay`: the *dispersive* part alone, the
refraction the water lines add. Measured on CASA 6.7.6 (seven antennas, 1 mm
of water, 64-channel windows of 100 MHz from 180 GHz, across the 183 GHz
line, and of 15.625 MHz at 230 GHz; `tools/simulation/sm_trop_scenarios.json`,
probes on the NAS under `casa-rs/issue-841-trop-4d`), each row of CASA's
table is one δ times that dispersive delay (on CASA's grid, below) to
2.2·10⁻⁵ (single precision), where the whole wet delay at the channels'
frequencies leaves δ spread across a row by 0.17 of itself (median).

The path a column of water vapour adds is mostly its non-dispersive part,
the refractivity of the water molecule's permanent dipole: `ℒ_V ≃ 6.3w`,
"an excellent approximation for frequencies below 100 GHz", rising to
about 8w in the windows above (Thompson, Moran & Swenson, *Interferometry
and Synthesis in Radio Astronomy*, 3rd ed., eq. 13.19, p. 702). At
`settrop`'s site ATM gives 7.0 mm of path per mm of water at 100 GHz, and
the whole wet delay is 940, 119, 36, 23 and 8.5 times the dispersive part
at 43, 100, 183, 230 and 345 GHz. With `settrop`'s defaults (3 mm of water
fluctuating by 15 %), CASA's phases have an rms of 3° at 100 GHz and 39° at
230 GHz where a fluctuation that size in the water column turns the phase
by about 380° and 910°.

casa-rs takes the whole wet delay, the dispersive and non-dispersive parts
together, so `deltapwv` means the fluctuation of the water column it
names. With CASA's defaults the phases are then fully scrambled at
millimetre wavelengths; a `deltapwv` of 1 % of 3 mm (30 µm of water) turns
them by about 60° rms at 230 GHz.

## `settrop` takes its atmosphere half a band below each channel

- Status: CASA bug; casa-rs does not follow it (#841 Phase 4d)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`AtmosCorruptor::initAtm`, `cphase`)

`settrop`'s delays come from the same ATM grid as `tsys-atm`'s noise, and
`cphase` reads channel c of it through the same channel map: each
channel's φ is the atmosphere's half a band below it, and a one-channel
window after the first reads the map past its end ([`tsys-atm`'s
atmosphere half a band
away](#tsys-atm-noise-takes-its-atmosphere-half-a-band-below-each-channel)).
In the Phase 4d probe's CASA table, δ (a row's phase over the dispersive
delay) is one value across the row to 2.8·10⁻⁶ of itself with the delay on
that grid, and spreads by 2.5 of itself across the 183 GHz line with the
delay at the channels' own frequencies. casa-rs evaluates ATM at each
channel's CHAN_FREQ.

## `settrop`'s screen has an anisotropic spectrum

- Status: CASA bugs; casa-rs does not follow them (#841 Phase 4d)
- Affected code: `synthesis/MeasurementComponents/CalCorruptor.cc`
  (`fBM::initialize`, two dimensions)

`settrop(mode='screen')` blows one two-dimensional screen of fractional
Brownian motion across the array. `fBM::initialize` fills a half spectrum
`F2(i, j)`, i along the wind (the half axis) and j across it, with
amplitudes `|(i, j)|^−(β+½)/2` times a normal draw (its comment: "still
something not quite right with exponent"; an earlier line, left commented
out, had `−(β+1)/2`):

- **The wavenumbers are indices.** The screen is long along the wind
  (CASA's probe screen was 1,359 by 271 pixels), so an index along it is a
  fifth of the wavenumber of an index across it: the spectrum is stretched
  along the wind, and the screen is not isotropic.
- **The full axis is not wrapped.** j runs to the screen's width, where
  the indices past half of it are negative wavenumbers; taking them as
  large ones gives the negative wavenumbers the smallest amplitudes.
- **The exponent.** A two-dimensional fractional Brownian motion whose
  cuts have the spectral exponent β (as `individual` mode's series, and
  `beta`'s documentation, have it) has amplitudes `|k|^−(β+1)/2`.
- **Out of bounds.** It sets the imaginary parts of `F2(s0/2, 0)` and
  `F2(s0/2, s1/2)`, one past the end of the half axis's `s0/2` entries, and
  a half axis of `s0/2` entries transforms to `s0 − 2` real pixels along
  the wind, of which it copies `s0`: the last two from past the end of the
  output, as the one-dimensional series do ([gain screens read past their
  transform](#casas-gain-screens-read-past-their-transform)). CASA's own
  `settrop` test is skipped for "intermittent failures".

Isotropic turbulence's phase spectrum depends only on the spatial
frequency's size, `|q|^−11/3` in two dimensions (Thompson, Moran & Swenson,
3rd ed., sec. 13.1.7, p. 725). casa-rs draws `|k|^−(β+1)/2` on the
wavenumbers in cycles per pixel, the full axis wrapped, with the conjugate
pairs and real bins the real transform needs on the half axis's first and
Nyquist columns (drawn apart, those modes come out at half the power), and
transforms every pixel: on a screen five times as long as wide its
structure function is the same along the wind and across it, where CASA's
differ by five, and its boundary modes have their interior neighbours'
power (`corrupt::troposphere`'s unit tests).

## `settrop` with `simint` stamps a solution halfway to its interval's start

- Status: CASA bug; casa-rs does not follow it (#841 Phase 4d)
- Affected code: `synthesis/MeasurementComponents/SolvableVisCal.cc`
  (`setSimulate`)

With `simint` longer than an integration, `setSimulate` iterates the
MeasurementSet in intervals of `simint` and keeps a solution for each
integration, stamped `(t₀ + t)/2`, t₀ the interval's first integration's
time and t its own, and takes the screen's slot nearest that stamp. Measured
on CASA 6.7.6 (`simint=6` on 2 s integrations): the table's times are 0, 1,
2, 6, 7, 8, … s for integrations at 0, 2, 4, 6, 8, 10 s, and `corrupt`,
applying the solution nearest each row's time, gives an interval's later
integrations a slot from earlier in it. casa-rs stamps each solution with
its integration's time and takes the slot nearest it, as CASA does when
`simint` is not set (each integration its own interval). The slots are
`simint` wide either way.

## ATM's HCN catalogue misplaces a line at 106 GHz

- Status: ATM data error; casa-rs corrects it (#841 Phase 4,
  `casa-atmosphere`; owner decision, 2026-10-24)
- Affected code: `atmosphere/ATM/ATMRefractiveIndex.cc:796`
  (`mkSpecificRefractivity_hcn`, `fre[18]`)

HCN's rotational lines are spaced by about 88.6 GHz (J=1–0 at 88.631 GHz,
2–1 at 177.260, 3–2 at 265.886; *Synthesis Imaging in Radio Astronomy II*,
printed p. 568, PDF p. 592): the table runs 88.63,
177.26, …, 974.49 GHz, then gives the J=12–11 line as `106.298069519`
before continuing at 1151.45 GHz. The line belongs at 1062.98 GHz (as the
JPL catalogue has it, `c027001.cat`); the decimal point moved. ATM
therefore sums a J=12–11-strength HCN line at 106.3 GHz and none at
1063 GHz. HCN is a trace gas (a few 1e-4 ppmv), but near 106.3 GHz the
misplaced line is not negligible: with the default Chajnantor profile, the
compiled C++ gives a zenith opacity of 0.029368 at 106.298 GHz, of which
HCN is 4.5·10⁻⁴; with the line moved to 1062.98 GHz it gives 0.028919, HCN
1.3·10⁻⁷, so the total is 1.5 % high there (measured in the #894 review).
Away from 106.3 GHz the line's wings fall off (in `at_tool_check.py`'s
bands the correction moves the dry opacity by at most 3.5·10⁻⁵ and Tebb by
1.3·10⁻⁵, at 90 GHz), and at 1063 GHz the missing line is lost among
water's.

casa-rs moves the decimal point back: the line is at 1062.98069519 GHz.
The correction is one of four in `tools/atmosphere/atm-corrections.patch`,
which `extract_atm_tables.py` applies before it generates the port's tables
and `build-atm-oracle.sh` before it compiles the C++ the tests compare
with. `at_tool_check.py` shows the C++ built without the patch equals
CASA's `at` tool (to 7.5·10⁻¹⁵) and the port equals the C++ built with it
(to 8.1·10⁻¹⁵), so the port differs from the `at` tool by the four
corrections alone.

## ATM's reference air densities drop a digit at sea level

- Status: ATM data error; casa-rs corrects it (#841 Phase 4; owner
  decision, 2026-10-24)
- Affected code: `atmosphere/ATM/ATMProfile.cc:1360`, `:1367`, `:1374`,
  `:1381`, `:1388` (`st76`, `den[6][50]`)

`st76` converts the minor gases' mixing ratios to number densities with a
tabulated air density. For the mid-latitude, subarctic and US Standard
atmospheres the sea-level entry has lost its leading digit: `.496E+19`,
`.711E+19`, `.549E+19`, `.855E+19`, `.548E+19` cm⁻³ where the next entries
(2.26e19 and so on at 1 km) and the tropical profile's 2.450e19 show about
2.5e19 was meant. The parabola `st76` fits through 0, 1 and 2 km then
falls far below the true density near the ground: in the committed
sea-level mid-latitude summer case, restoring the digit raises the first
layer's interpolated density 4.075 times (#894 review). So O3, N2O, CO,
NO2, SO2, HCl and HCN are up to about four times too scarce in layers whose
middle is below 1 km. Only sea-level-to-1-km sites with those atmospheres
see it, and those gases' columns lie mostly higher.

casa-rs restores the digit: 2.496e19, 2.711e19, 2.549e19, 2.855e19 and
2.548e19 cm⁻³. Air density falls with height, by about e⁻¹ in a dry-air
scale height of 8 km (*Interferometry and Synthesis in Radio Astronomy*,
3rd ed., printed pp. 661 and 668, PDF pp. 700 and 707), and the restored
values fall by 0.88 to 0.91 to
their 1 km entries, as the tropical profile's untouched 2.450e19 does; the
typo's values rise 3 to 5 times instead. The US Standard Atmosphere's
sea-level 1013.25 hPa and 288.15 K give 2.547e19 by the ideal gas law. In
`at_tool_check.py`'s humid sea-level atmosphere (mid-latitude summer) the
correction raises the O3, CO and N2O line opacities by up to 1.8 %, 7.7 %
and 8.5 % and the dry opacity by up to 0.22 % (at 690 GHz); Tebb moves by
at most 1.2·10⁻⁵. Sites at 1 km and above do not change.

## ATM weights H2(17)O by the (18)O abundance

- Status: ATM bug; casa-rs corrects it (#841 Phase 4; owner decision,
  2026-10-24)
- Affected code: `atmosphere/ATM/ATMRefractiveIndex.cc:449`
  (`mkEarthSpecificRefractivity`, `ratiohh17o`)

`ratiohh17o = abun_18o/(1+abun_18o+abun_17o+2.0*abun_d)` uses the (18)O/(16)O
ratio (0.0020439) where the (17)O ratio (0.000375) belongs, so H2(17)O lines
are 5.45 times too strong. ATM's own (17)O fractions for oxygen and ozone
use `abun_17o`. casa-rs does too. Over `at_tool_check.py`'s atmospheres and
bands the correction lowers the wet opacity by up to 0.61 % (at 990 GHz)
and Tebb by up to 0.087 % (at 460 GHz), and changes the dispersive wet
phase by up to 4 % where it is small (at 380 GHz); at Chajnantor the zenith
opacity at 230 GHz moves by 2·10⁻⁴.

## ATM's HDO weight divides by three

- Status: ATM typo; casa-rs corrects it (#841 Phase 4; owner decision,
  2026-10-24)
- Affected code: `atmosphere/ATM/ATMRefractiveIndex.cc:450`
  (`mkEarthSpecificRefractivity`, `ratiohdo`)

`ratiohdo = 2.0*abun_d/(1+abun_18o+abun_17o+2-0*abun_d)` reads `2-0*abun_d`
(that is, 2) where every sibling ratio has `2.0*abun_d`. The denominator is
3.0024 instead of 1.0030, so HDO lines are about three times too weak.
casa-rs uses `2.0*abun_d`. Of the four corrections this one matters most:
at Chajnantor the zenith opacity rises 0.32 % at 230 GHz (near HDO's
225.9 GHz line) and 0.15 % at 90 GHz (near its 80.6 GHz line), with Tebb
0.24 % and 0.10 % higher; over `at_tool_check.py`'s atmospheres and bands
the wet opacity rises by up to 1.8 % and Tebb by up to 0.47 % (both at
850 GHz).

## ATM's HCN profile stops at 100 km

- Status: ATM data gap; casa-rs follows it (#841 Phase 4): there are no
  values to restore, and the air above 90 km (below 0.002 hPa) is about
  2·10⁻⁶ of the column
- Affected code: `atmosphere/ATM/ATMProfile.cc:1429` (`st76`, `hcn[50]`)

`hcn[50]` is initialised with 45 values, so C++ zero-fills its last five
levels (100 to 120 km) and the interpolated HCN falls to zero over them. A
layer whose middle is above 90 km already interpolates toward the zero at
100 km: the tropical fixture keeps, under a 95 km top, a layer with its
middle at 90.8 km and its top at 94.1 km (#894 review). So profiles topped
above about 90 km see the gap; `tools/atmosphere/extract_atm_tables.py`
reports it whenever it regenerates the tables.

## Copying an AtmProfile copies its top pressures as bottom pressures

- Status: ATM bug; no effect on what casa-rs ports
- Affected code: `atmosphere/ATM/ATMProfile.cc:567` (copy constructor)

The copy constructor fills `v_layerPressure0_` from `a.v_layerPressure1_`.
`RefractiveIndexProfile` (and so `SkyStatus`) copies its `AtmProfile` this
way, so their `getLayerBottomPressure` returns each layer's top pressure and
`setAltitude` would take a wrong ground pressure. No opacity, path or
brightness calculation reads bottom pressures. `casa-atmosphere` keeps one
profile and never copies it through such a path.

## ATM leaves the ozone isotopologue layers unpadded

- Status: latent ATM bug; does not arise with ATM's own profiles
- Affected code: `atmosphere/ATM/ATMRefractiveIndexProfile.cc:723–725`
  (`mkRefractiveIndexProfile`)

For a layer without ozone, `mkRefractiveIndexProfile` pushes a zero onto the
total-ozone vector only. The eight ozone state and isotopologue vectors get
nothing, so they become shorter than the layer count and later layers' values
shift down one place. ATM's standard profiles have ozone in every layer, so
this needs a user profile with zero ozone.

## ATM omits (16)O(17)O

- Status: deliberate in ATM; casa-rs follows it
- Affected code: `atmosphere/ATM/ATMRefractiveIndex.cc:3252`
  (`mkSpecificRefractivity_16o17o`)

The (16)O(17)O function returns zero before its line loop. The comment says
the isotope was removed in 2024 while its catalogue is reviewed, because it
gave lines that do not exist. The port returns zero too and keeps the
catalogue in its tables for the record.

## RefractiveIndexProfile's averaged non-dispersive wet phase reads a channel as a water column

- Status: ATM bug; casa-rs does not follow it (#841 Phase 4b)
- Affected code: `atmosphere/ATM/ATMRefractiveIndexProfile.cc:2466`
  (`getAverageNonDispersiveH2OPhaseDelay(const Length &, unsigned int)`)

The window average calls `getNonDispersiveH2OPhaseDelay(v_transfertId_[spwid]
+ i)`. `RefractiveIndexProfile` has no overload taking a channel alone, so
the index converts to a `Length` in metres, and the call returns channel 0's
phase for a water column of 0, 1, 2 … metres. The average is then scaled
again by the requested column. For the simulator's Chajnantor atmosphere and
1.3 mm of water this gives 306,132° in a 22 GHz window, where the channels'
mean is a few degrees (`casa-atmosphere`'s `oracle_absorption` test
reproduces ATM's number exactly). CASA's `at` tool does not reach this
function: its averages go through `SkyStatus`, whose override is correct.
`casa-atmosphere` takes the mean of the channels' phases.

## VisCalSolver2 fails a solve whose chi-square is exactly zero

- Status: CASA behaviour casa-rs does not follow (#903, #905)
- Affected code: `synthesis/MeasurementComponents/VisCalSolver2.cc:180–185`
  (and `:353–358`, the other `solve` overload), CASA 6.7.5.18

Each Levenberg-Marquardt iteration recomputes chi-square and, if it is
exactly `0.0`, prints "CHI2 IS SPURIOUSLY ZERO!" and returns `False`, so
`Calibrater::genericGatherAndSolve` records no solution for the interval
(and writes no table when no interval solves). A nonzero signal can yield exactly zero
chi-square when the initial gains already fit noise-free synthetic data.
The CASA runs on the casa-rs gain fixtures needed added noise to produce a
table. Native `solve_graphs` keeps such an exact fit. A small positive
chi-square follows CASA's convergence rule, including the 50-iteration limit.

There is a distinct zero-signal case where CASA correctly withholds the
solution. At 2015-02-27 23:02:27 UTC in the [3C129 replay](tutorial-parity/vla-3c129-pband.md),
SPW 14 has positive weights but all usable parallel-hand visibilities
are zero. CASA 6.7.6.14 prints the same diagnostic and returns no G1
solution. No relative gain can be estimated from these data. The native
solver now rejects an interval with zero sample power across the usable
baselines and receptors. Zeros still contribute to averages alongside
nonzero samples. A vanishing complex sum alone does not imply zero power.

## `calc_pointings2`'s ALMA tiling reads an undefined `pbcoeff`

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5a)
- Affected code: `casatasks/src/private/simutil.py:611` (`calc_pointings2`)

For `maptype='ALMA'` (and its aliases `alma`, `ALMA-OT`), when the caller
gives no primary beam (`beam <= 0`), `calc_pointings2` defaults it to
`spacing_asec*pbcoeff*pl.sqrt(3)`. `pbcoeff` is a local of
`task_simobserve.py`, not defined in `simutil.py`, so the call raises
`NameError` (CASA 6.7.6). `simobserve` reaches it with an ALMA map and no
antenna list, and any script that calls `calc_pointings2` directly without
`beam` does too. casa-rs uses `simobserve`'s value, 1.13, as the default
clearly intends (`casa_simulation::simutil::pointings::PBCOEFF`); the
pointings are then those of the beam `spacing × 1.13 × √3`.

## `noisetemp` reads the wrong receiver temperature at the edges of its tables

- Status: CASA bugs; casa-rs does not follow them (#841 Phase 5a)
- Affected code: `casatasks/src/private/simutil.py:1124–1134` (`noisetemp`)

`noisetemp` looks the receiver temperature up with
`while(f0[z]<obsfreq and z<len(t0)): z+=1` and then `t_rx=t0[z-1]`:

- **At the first band edge.** A frequency at or above the table's lower
  limit but not above its first edge leaves `z = 0`, and `t0[-1]` is
  Python's last entry. ALMA, ACA and total power at exactly 35 GHz get
  230 K (band 10's) instead of 28 K, the (E)VLA from 0.8 to 1 GHz 28 K (Q
  band's) instead of 10 K, and the SMA at 180 GHz 500 K instead of 67 K.
  casa-rs takes the first temperature there.
- **Above the last edge of an unknown telescope's table.** For a telescope
  `noisetemp` does not know, the frequency edges and temperatures are lists
  of the same length (`[10, 900]`, `[200, 200]`), so above 900 GHz the
  test reads `f0[2]` before checking `z` and raises `IndexError` (CASA
  6.7.6, `WSRT` at 950 GHz). casa-rs keeps the last temperature, 200 K.
  For the telescopes it knows, the edges have one more entry than the
  temperatures and the test does not overrun.

The efficiencies are unchanged. `tools/simulation/simutil_oracle.py` records
both cases, and `tests/simutil_casa.rs` checks that casa-rs departs exactly
there.

## `simutil.xyz2long` subtracts the x offset from y

- Status: CASA bug; casa-rs does not follow it (#1053)
- Affected code: `casatasks/src/private/simutil.py` (`xyz2long`,
  `lon = pl.arctan2(y-dx, x-dx)`)

`xyz2long` converts Earth-centred x, y, z on a datum to longitude, latitude
and height, first removing the datum's offsets. Its distance from the polar
axis uses `(x-dx, y-dy)` and its latitude `z-dz`, but its longitude is
`atan2(y-dx, x-dx)`: it subtracts the x offset from y. For a datum whose x
and y offsets differ, the longitude is wrong: `long2xyz` then `xyz2long` on
NAD27 at ALMA returns a longitude 2.2 arcseconds from the one given (CASA
6.7.6.14). casa-rs subtracts `dy` (`readantenna::geodesy::xyz_to_geodetic`),
so `xyz2long` inverts `long2xyz`; for WGS 84, the datum `readantenna` uses,
the two agree.

## `simutil.xyz2long_old` subtracts the x offset from z

- Status: CASA bug; casa-rs does not follow it (#1053)
- Affected code: `casatasks/src/private/simutil.py` (`xyz2long_old`,
  `c = (z-dx)**2 / er**2`)

`xyz2long_old`, CASA's older iteration for the same conversion, removes the
datum's offsets as `(x-dx, y-dy, z-dz)` everywhere but in its second term,
`c = (z-dx)**2 / er**2`, which subtracts the x offset from z. Its latitude
is then slightly wrong for a datum whose x and z offsets differ. casa-rs
subtracts `dz` (`readantenna::geodesy::xyz_to_geodetic_old`); its longitude
and, for WGS 84, its latitude are CASA's.

## ITRF to WGS84 conversion loses the height at the poles

- Status: CASA bug, casa-rs uses the axial component near the poles
- Affected code: casacore `measures/Measures/MCPosition.cc` (`ITRF_WGS84`)

In CASA 6.7.6.14, `me.measure(me.position("ITRF", "0m", "0m",
"6357752.314245179m"), "WGS84")` reports 743.564816 m. On the polar axis,
height is the distance from the centre minus the [WGS84 ellipsoid's](https://epsg.io/7030-ellipsoid)
polar radius of 6,356,752.314245179 m, giving 1,000 m. Half a metre off
the axis at `(0.5, 0, -6359587.314245179)` m, CASA is 4.45 mm too high.

`MCPosition` divides the horizontal radius by the cosine of geodetic
latitude, which tends to zero at both poles. When the axial component
dominates, casa-rs divides the iteration's corrected axial coordinate by
the sine of latitude instead. This recovers 1,000 m on the axis and
agrees with SOFA to within a micrometre in the off-axis example.

## An explicit WGS84 height can cross the signed-height encoding boundary

Restore a `coordsys` record with a WGS84 `telescopeposition` of
−107.617 deg longitude, 34.06 deg latitude and 743.568 m height.
In CASA 6.7.6.14, `fromrecord` followed by `torecord` gives ITRF
(−1598384.330314, −5033563.511361, 3546361.562995) m. It puts the
site 10,743.568 m below the position computed from the WGS84 ellipsoid.
The discrepancy occurs with the height first or last.

Casacore's `MVPosition` uses vector lengths strictly between 743.568 m
and 743.569 m to encode negative heights. Rounding the norm of a vector
built at the lower boundary can move it inside this interval, where it
decodes to about −10,000 m. For an explicit spherical height, casa-rs
applies the band limits directly to the supplied scalar. The site above
therefore retains its physical height of 743.568 m. A Cartesian WGS84
vector still uses the length of the supplied vector. See
`test_geodetic_height_and_latitude_become_geocentric`.

## An ITRF vector sum can be serialized as a negative radius (#3195)

In CASA 6.7.6.14, set a direction coordinate record's `telescopeposition`
to a Cartesian ITRF position (1000, 0, 0) m with an ITRF `offset` of
(−256.43101, 0, 0) m. After `coordsys.fromrecord` and `torecord`, the
returned spherical `m2` is approximately −100 m. The sum is
(743.56899, 0, 0) m, whose geocentric radius is 743.56899 m.

The vector's length falls inside the negative-height encoding band
described above. Applying that height decoder to an ITRF radius changes
the serialized quantity. A cancelling pair of vectors also gives zero
initially but 0.000001 m after a second restoration in CASA.

For both absolute and relative `ITRF`/`WGS84` telescope sites, `casa-rs`
now resolves cross-reference offsets via `resolve_position_record` and
`position_from_record_preserving_offset`, sums `ITRF` Cartesian vectors
and writes their Euclidean norm (including zero), and preserves caller
`offset` records through `obs_info`, spectral conversions, and
`synthesis_params`. In CASA 6.7.6.14, `WGS84(0, 0, -89m)` combined with
offset `WGS84(0, 0, -100m)` adds the `MVPosition` encoded vector lengths,
producing height `+1487.138 m` (and `2e-6 m` for `0 + 0`). See
`test_itrf_origin_preserves_geocentric_radius`,
`test_cross_reference_position_offsets_resolve_without_error`, and
`test_image_position_preserves_its_reference_offset`.

## Ten ITRF observatories' tabulated positions disagree with themselves

- Status: measures data defect; casa-rs reads the table as casacore does
  (#1106)
- Affected data: the `geodetic/Observatories` table of the measures data
  (casarundata 2026.02.19 and 2026.10.27); casacore
  `measures/Measures/MeasTable.cc` (`doInitObservatories`)

Each row of `Observatories` gives a position twice: `Long`, `Lat` and
`Height`, and `X`, `Y` and `Z`. casacore builds every observatory from the
first three alone, for an `ITRF` row as a spherical vector whose length is
`Height`, and never reads `X`, `Y`, `Z`. For 10 of the 20 `ITRF` rows the two
descriptions are different places:

| Observatory | distance between them | what is wrong |
|---|---:|---|
| OVRO_MMA | 6,370,350 m | `Height` is a geodetic height: casacore places it 1.2 km from the Earth's centre |
| LOFAR | 6,364,570 m | the same: 49 m from the centre |
| SAO SMA | 4,983,940 m | `Y` has the wrong sign; `Long`, `Lat`, `Height` are SMA's |
| NRO | 19,983 m | unknown |
| SMA | 13,844 m | `Lat` appears to be geodetic beside a geocentric radius |
| e-MERLIN, MERLIN2 | 6,366 m | unknown |
| SUNRISE | 743 m | a placeholder: `X`, `Y`, `Z` are zero |
| EVLA | 34.5 m | rounded `Long`, `Lat` and `Height` |
| ATF | 24.2 m | unknown |

CASA 6.7.6.14's `me.observatory` returns the `Long`, `Lat`, `Height`
position for each, so its simulations, `itrf2locname` and frame conversions
use it. casa-rs reads the table as casacore does
(`ObservatoryEntry::position` in `casa-measures-data`), so the two place
every observatory alike, including the three that casacore puts inside the
Earth. Choosing the other column per row would need knowing which one was
meant, and would make casa-rs and CASA disagree about the same data; the
correction belongs in the table.

## `simutil.msg` posts a verbose message twice, in colour

- Status: casa-rs posts it once (#1053)
- Affected code: `casatasks/src/private/simutil.py` (`msg`)

With `verbose=True`, CASA's `msg` posts each message to its log twice at
INFO: once with ANSI colour codes around `[origin]` and the words `WARNING`
and `ERROR`, once with those words still coloured. casa-rs logs it once,
plain, at INFO on `casars.<origin>`, and writes the open report as CASA
does. Without `verbose` the two log alike (CASA 6.7.6.14,
`tools/simulation/simutil_helpers_oracle.py`).

## `simutil.is4d` leaves the image tool open

- Status: CASA defect; casa-rs does not follow it (#1053)
- Affected code: `casatasks/src/private/simutil.py` (`is4d`)

`is4d` returns `False` before `ia.done()` for an image without CASA's four
axes in order, so the module's shared image tool stays open and the next
`ia.open` warns "Another image is already open, closing first". casa-rs
opens nothing that outlives the call.

## `MDirection::from_source_name` trims a source name

- Status: casa-rs is more lenient (#1110)
- Affected code: casacore `MeasTable::Source`; casa-types
  `measures/direction.rs` (`parse_named_direction`)

casacore finds a source by name with `MUString::minimaxNC`, which keeps
spaces, and so does casa-rs's measures data. CASA 6.7.6.14's `me.source`
reads its argument as a direction string first, splitting it at spaces:
it finds `'  0002-478'`, with leading spaces, but not `'\t0002-478'`, with a
tab. casa-rs's `me.source` splits the same way and agrees on both.
casa-rs's Rust `MDirection::from_source_name`, which TaQL's measures
functions and the derived MeasurementSet columns use, trims every kind of
surrounding white space, a tab too, before it looks a name up, as it does
for planets and `ZENITH`; there a name with leading white space finds a
source that casacore's `MeasTable::Source` would not.

## `direction_splitter` cannot split a direction without an epoch

- Status: CASA bug; casa-rs refuses the input (#841 Phase 5a)
- Affected code: `casatasks/src/private/simutil.py:876–894`
  (`direction_splitter`)

`direction_splitter` keeps the epoch only when a direction has three
fields, but reads the longitude from field 1 and the latitude from field 2
whatever the count. A direction without an epoch (`'18h00m00 -23d00m00'`)
therefore raises `IndexError`, and a latitude its regular expression
`([+-]?\d+).(\d+).(\d+\.?\d*)` does not match raises `AttributeError`
(CASA 6.7.6). casa-rs refuses both with "can't interpret ... as a
direction", the message `isdirection` gives, so a `simobserve` that is given
such a direction stops with a clear error rather than a traceback. A
direction with more than three fields is split as CASA splits it (no epoch,
fields 1 and 2).

## `modifymodel` swaps axes into place and refuses a cyclic order

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5b)
- Affected code: `casatasks/src/private/simutil.py:2951–2971`
  (`modifymodel`)

`modifymodel` finds which of the model's axes is each of the four it
writes (direction, direction, Stokes, spectral) and then moves them with
`for ax in range(4): if axmap[ax] != ax: arr = arr.swapaxes(ax, axmap[ax])`,
marking both axes done after each swap. That orders a model whose axes are
a transposition of the four (the FITS order, spectral before Stokes), but
not a cyclic one: a model with its spectral axis first (`[spectral, RA,
Dec, Stokes]`) is left out of order, and the check before it raises
"internal error: I'm confused about the shape if your model data cube"
(CASA 6.7.6), with the new image already created and empty. casa-rs
permutes the axes, so any order of the four is written as
`[RA, Dec, Stokes, spectral]`; `tests/skymodel_casa.rs` checks the
cyclic case pixel by pixel.

## `modifymodel` labels the new image's Stokes planes by their count

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5b)
- Affected code: `casatasks/src/private/simutil.py:2838–2912`
  (`modifymodel`)

`modifymodel` returns the model's Stokes labels (`model_stokes`), but the
image it writes takes its Stokes axis from `ia.fromshape`, whose default
coordinate system labels the planes by their count: I, IQ, IQU or IQUV
(`CoordinateUtil::addStokesAxis`). So:
- a model labelled I and V comes out labelled I and Q, the V data then read
  as Stokes Q;
- three unlabelled planes come out IQU, though `modifymodel` warns
  "setting IQV Stokes parameters from the 4th axis of you model" and
  returns `"IQV"`.

casa-rs keeps the model's labels and labels unlabelled planes as
`modifymodel` reports them (IQV for three). Models of Stokes I alone, the
usual case, are unaffected. A model labelled in a circular or linear basis
(RR and LL, or XX and YY) also keeps its labels, so `flatimage` (which
wants a Stokes I plane) and adding components (which wants I, Q, U or V)
refuse it, where CASA relabels it I and Q and goes on; `simobserve`'s sky
model is a brightness in Stokes parameters.

## `modifymodel` indexes the map it makes of two cells

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5b)
- Affected code: `casatasks/src/private/simutil.py:2631–2632`, `2720`
  (`modifymodel`)

Given `incell` as a list of two cells, `modifymodel` converts them with
`incell = map(qa.convert, incell, ['arcsec', 'arcsec'])` and later reads
`incell[0]`. Under Python 3 `map` returns an iterator, and the index raises
`TypeError: 'map' object is not subscriptable` (CASA 6.7.6). casa-rs takes
the two cells, converted to arcsec and used as given (signs included), as
the code did under Python 2. A single cell is unaffected: it becomes
`[−cell, cell]`.

## An unset `compwidth` gives the component-only model a meaningless spectral increment

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5b)
- Affected code: `casatasks/src/private/task_simobserve.py:506`

With a component list and no sky image, `simobserve` observes a bandwidth
of `compwidth`, or 2 GHz when `compwidth` is not a quantity, but sets the
`.compskymodel` image's spectral increment with
`modelcsys.setincrement(type="spectral", value=compwidth)` whatever it is.
For `compwidth=""`, `coordsys.setincrement` puts a meaningless value there:
in CASA 6.7.6 the model's right ascension in radians, read as hertz
(4.976 Hz for RA 19h). casa-rs uses the 2 GHz `simobserve` observes with.
The increment is the model's only spectral information beyond its
reference frequency, since the model has one channel.

## `ia.modify` converts a component spectrum through the image's default measures frame

- Status: CASA behaviour; casa-rs does not follow it (#841 Phase 5b)
- Affected code: `casatools/src/code/imageanalysis/Images/ComponentListImage.cc`
  (`_cacheCoordinateInfo`), `components/ComponentModels/SpectralModel.cc:100–116`
  (`refFreqInFrame`)

When `ia.modify` adds a component list to an image, each spectral model
converts its reference frequency into the image's spectral frame
(`refFreqInFrame`) through the measures frame of the image's spectral
coordinate. An image made from a shape (`ia.fromshape`, as `modifymodel`
and `simobserve` make theirs) has that frame at its defaults: the
geocentre, an epoch of 0, and the J2000 pole, the same defaults as
[the measures tool's](#the-measures-tool-converts-with-a-frame-at-mjd-0-and-the-geocentre).
So a TOPO spectrum on an LSRK image, or LSRK spectra on a TOPO image, are
shifted by a velocity no observation has, about 1e-4 of the frequency in
CASA 6.7.6's oracle, which a spectral index turns into a flux difference of
about 1e-4.

casa-rs converts as CASA does when the image's conversion layer carries a
real frame: an epoch and an observatory position (and the direction). The
oracle's LSRD image, with an LSRK conversion layer at the VLA on
2025-06-01, agrees with CASA to 1e-6 (a 1 Jy point at the reference
frequency stays 1 Jy). With no conversion layer, or the placeholder (an
epoch of 0 at the geocentre), casa-rs takes the frequencies as they are:
a meaningful conversion would need the observation's epoch and position,
which such a sky model does not carry.

Components in the image's own frame, the usual case, are unaffected. The
oracle's matched-frame cases (LSRK spectra on an LSRK cube, TOPO spectra
on a TOPO cube) agree with CASA to 1e-6, where the same cube with spectra
in the other frame and only the placeholder differs by 1.1e-4.

## simobserve's calibrator: the last pass, its scans and two component lists

- Status: CASA bugs; casa-rs does not follow them (#841 Phase 5c)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6:
  the observing loop, `sm.setdata(fieldid=range(0,nfld))`, and the
  `complist+","+cal.cclist` joins); `Simulator::createSkyEquation`

With a phase calibrator (`caldirection` and `calflux`), CASA 6.7.6's
`simobserve` has three faults. Each was measured by
`tools/simulation/simobserve_parity.py`'s CASA runs.

**The last pass.** The observing loop calls `observemany` for the map's
pointings only when a pass over them completes, and observes the
calibrator after it. Pointings of a pass that `totaltime` ends inside are
collected but never observed. With `totaltime='300s'` over a 105-pointing
map at 10 s, CASA's MeasurementSet holds the calibrator's one scan and no
pointing at all. casa-rs observes the pointings the time allows, as CASA
does without a calibrator. With `totaltime` a whole number of passes,
the two schedules are the same.

**The calibrator's scans.** Before predicting, the task selects the map's
fields, `setdata(fieldid=range(0,nfld))`. The calibrator's field is `nfld`,
so its scans keep the zeros `observe` wrote; noise is then added to them.
casa-rs predicts every scan, the calibrator's included.

**Two component lists.** With a `complist` and a calibrator, the task
predicts from `complist + "," + <stem>.cal.cclist`. `createSkyEquation`
opens that string as one table, which does not exist ("ComponentList …
not readable"), so `predict` returns `False`. The task does not check it:
the MeasurementSet is left unpredicted, every visibility zero, for a model
image with a list or for a list alone. casa-rs predicts both lists, as one
list of their components (`PredictSpec::component_lists`).

The parity cases `calibrator` and `calibrator_lists` compare casa-rs with
CASA's own simulator doing what the task meant: CASA's MeasurementSet
predicted again over every field, from the model image and the lists
merged into one. DATA agrees to an NRMS of 5.3e-9 and 5.5e-9.

The `schedule_calibrator_partial` control also retains the raw project and
reruns the same CASA task with its final queued `observemany` flushed when
`srces` is nonempty. Only that condition changes: CASA still constructs the
schedule and writes the scans. The calibrator component-list comparison
allows only the already documented `cl.addcomponent` float32 rounding of
flux; direction and frequency tolerances stay unchanged.

## simobserve ignores failed frequency-frame predictions

- Status: CASA error-propagation defect; casa-rs corrects it under the standing deviation policy (#1301).
- Affected code: `casatasks/src/private/task_simobserve.py`, the unchecked `sm.predict` calls.

With `outframe='Undefined'`, CASA 6.7.6.14's simulator returns False and
logs `Transformations to/from frame "Undefined" are not possible.` For a
component prediction in `outframe='REST'`, it returns False and logs
`No MeasFrame specified for conversion of Frequency`: the task supplies no
radial-velocity frame. The task ignores both failures, reports success and
publishes an entirely unpredicted zero-DATA MeasurementSet. Image-only REST
prediction succeeds and is retained.

casa-rs reports the same prediction cause before publishing the invalid MS.
The project can retain the model and pointing products prepared before the
failure. This prevents apparent successful science from a rejected calculation.
The `if_*_undefined` and `if_components_rest` controls retain CASA's raw task
projects, require all raw DATA to be zero, independently verify False from
CASA's simulator, and require the native error and matching pre-prediction
products with no native MS. This is a corrected failure outcome, not a claim
that CASA's task itself raises that error.


## simobserve leaves `<stem>.noisier.T.cal`

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5c)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6,
  `setnoise(..., table=noisymsroot)` and the clean-up)

`tsys-atm` noise is set with `table=<noisy root>`, so CASA writes the `T`
term's table beside the noisy MeasurementSet. The task's clean-up deletes
`<stem>.noisy.T.cal` and `<stem>.noisy.sd.T.cal`, but not
`<stem>.noisier.T.cal`, the one written when leakage comes first. The table
is a by-product the task means to remove; casa-rs writes no Tsys table for
any of the three.

## simobserve's observing loop never ends for pointings of no length

- Status: CASA bug; casa-rs refuses the input (#841 Phase 5c)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6,
  the `while (sttime-scanstart) < totalsec` loop)

The loop advances the time by each pointing's scan length. When the
lengths of a pass sum to zero, as they do for `integration='0s'` or a
pointing file of zero times, the time never advances and CASA loops
forever, collecting pointings. casa-rs refuses such a schedule with a
message.

## `simutil.ismstp` takes any zero UVW value for total power

- Status: CASA bug; casa-rs does not follow it (#841 Phase 5c)
- Affected code: `casatasks/src/private/simutil.py` (`ismstp`)

When `simobserve` corrupts an existing MeasurementSet (`obsmode=''`), it
asks `ismstp` whether the data are total power. For a MeasurementSet whose
first antenna's name has no `TP` and which has more than one antenna, the
test is `uvw.all() == 0.`. That is true when any UVW value is zero, not
when all are. An interferometer's MeasurementSet with one zero coordinate
is then corrupted as a single dish's, with the wrong file names and
sensitivity constant. casa-rs tests whether every value is zero.

## simobserve deletes a sky model that is the model it writes

- Status: CASA bug; casa-rs refuses the input (#841 Phase 5c)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6,
  the `newmodel` set-up)

The task writes `<project>/<stem>.skymodel`, or `<stem>.newmodel` when
`skymodel` is the bare name `<stem>.skymodel`. Given the full path
`<project>/<stem>.skymodel`, as a rerun on an earlier run's model would
give it, the output is the input: with `overwrite=True`, the default, CASA
deletes it and then fails to read it. casa-rs refuses it, and the model is
left in place.

## simobserve nests a project path inside itself

- Status: CASA limitation; casa-rs departs (#841 Phase 5c)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6,
  `fileroot + "/" + project`)

The task makes the directory `project` and names its files
`fileroot + "/" + project + "." + <configuration>`, so a `project` given
as a path, `a/b`, names its files `a/b/a/b.<cfg>…`, in a directory that does
not exist. Only a plain name in the working directory works. casa-rs names
the files by the directory's last component, `a/b/b.<cfg>…`. For a plain
name the two are the same.

## simobserve writes through a symbolic link in the project

- Status: CASA limitation; casa-rs departs (#841 Phase 5c, #920 review)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6,
  `shutil.copyfile(ptgfile, ...ptg.txt)`, `util.write_pointings` after
  `os.path.exists`, and the `shutil.rmtree` calls before each product is
  written)

`overwrite=True` replaces the project's files without asking. CASA writes
`<stem>.ptg.txt` through a symbolic link there in two ways:
- a pointing file copied from `ptgfile` replaces the file outside the
  project that the link points to (`shutil.copyfile` follows it);
- laid-out pointings over a dangling link create the file the link names
  outside the project. `os.path.exists` follows the link, finds nothing to
  remove, and `open(..., 'w')` follows it.

A link to a table that it replaces stops the task instead, since
`shutil.rmtree` refuses links. Its existence checks follow links, so a
dangling link does not count as an existing file under `overwrite=False`.

casa-rs replaces a link in the project with the new file or table and
leaves what the link points to as it was. A link counts as an existing file
under `overwrite=False`, dangling or not. The project's own files are the
only ones `overwrite` replaces (the owner's decision of 2026-10-26, recorded
with the provider contracts' overwrite exception).

## simobserve rounds a `direction` list of one to its mean

- Status: CASA artefact; casa-rs simobserve departs (#841 Phase 5c, after
  the #913 review)
- Affected code: `casatasks/src/private/task_simobserve.py` (CASA 6.7.6,
  `dir = direction` for a list) and `simutil.direction_splitter`

CASA passes a `direction` list to `calc_pointings2` as a list, even a list
of one. `direction_splitter` centres a list at its mean, written at
precision 5 and read back. So `['J2000 18h00m00.123456789s …']` lays its
map out about 1e-5 s of right ascension (0.15 mas) from the same direction
given as a string.

casa-rs's `simutil` tool follows CASA here, since its lists must match
CASA's (#913 review). casa-rs's `simobserve` cannot tell the two apart.
The task contract resolves a string to a list of one, as it does for every
parameter that takes a string or a list. So `simobserve` lays a map out at
a single direction exactly as given, whether a string or a list of one. A
list of several is the pointings themselves, as in CASA. The rounding
carries no information, so the exact direction is the better answer.

## `applycal` accepts a non-finite visibility or solution time

With CASA 6.7.6.14, use the ordered 120-row `alternating_fields` fixture
from `tools/casa-compat/gaincal_oracle.py` with `first=0` and its G table.
On separate copies set either MAIN `TIME` at row 10 or solution `TIME` at
row 0 to NaN. Keep `TIME_CENTROID` unchanged. Run `applycal` with that
table, `gainfield=['0']`, `interp=['linear']`, `calwt=False`,
`applymode='calonly'` and `flagbackup=False`.

CASA completes both requests with finite corrected data in all 120 rows.
With the invalid solution time, the first correlation and channel at
row 20 change from 1.00750065 to 1.08416677, both real. A non-finite
time cannot locate a visibility or a gain on the interpolation axis.

casa-rs rejects a non-finite `TIME` in a selected visibility or a loaded
parameter solution and identifies the offending row before correction.
This leaves the usual rejected-request setup, including any requested
flag backup, unchanged. The checks use `TIME` alone. See
`apply_rejects_only_selected_nonfinite_main_times` and
`apply_rejects_nonfinite_solution_times_before_correction`.

## A gain table's solved window records its frequency as its resolution and total bandwidth

- Status: CASA behaviour casa-rs follows, for CASA's append (#917)
- Affected code: `synthesis/MeasurementComponents/SolvableVisCal.cc`,
  `SolvableVisCal::setCTFrequencies`, CASA 6.7.5.18

A G or T table holds one channel per spectral window. For a window a solve
reaches, `setCTFrequencies` writes that channel's frequency and width from
`FreqMetaData`. It then takes `const Vector<Double>& chres(chfr); //
resolution same as freq` and `Double totbw=sum(chfr);`, so `RESOLUTION` and
`TOTAL_BANDWIDTH` both hold the frequency. On ngc5921 (`gaincal`, `spw='0'`)
the table's window reads `CHAN_FREQ` 1413421909.706 Hz, `CHAN_WIDTH`
1538085.9 Hz, and `RESOLUTION` and `TOTAL_BANDWIDTH` 1413421909.706 Hz.

The values are plainly meant to be widths:
- the same function sets `EFFECTIVE_BW` to the width;
- the older `setOrVerifyCTFrequencies` sets resolution, effective bandwidth
  and total bandwidth to the width;
- `NewCalTable::setSpwFreqs` sets `TOTAL_BANDWIDTH` to the summed width;
- a window no solve reached keeps its summed resolution and the
  MeasurementSet's total bandwidth (`createMemCalTable2`).

Nothing in CASA's apply path reads either column, so the error does not
change calibrated data. But CASA's `gaincal(append=True)` merges the new
solutions' windows into the table's (`NewCalTable::mergeSpwMetaInfo`). It
requires `NUM_CHAN`, `CHAN_FREQ`, `CHAN_WIDTH`, `RESOLUTION`,
`EFFECTIVE_BW`, `REF_FREQUENCY` and `TOTAL_BANDWIDTH` to equal its own
exactly for any window both hold.

A casa-rs table that wrote the widths there was refused ("Error merging
spw=0's meta info"). So casa-rs writes the frequency as CASA does: the
interoperability contract outranks the correction.

The law `casa_appends_to_a_casa_rs_gain_table` (casa-calibration
`slow-tests`) appends CASA's solutions to a casa-rs table. With
`gain_table_windows_match_casa_on_ngc5921` and its two-sideband companion,
it asserts that every column of every window row equals CASA's exactly.

The same defect is present for channelized `bandpass(bandtype='B')` in
CASA 6.7.6.14: `RESOLUTION` is each channel's frequency and
`TOTAL_BANDWIDTH` is their sum. CAL-06 preserves those values for the same
append-interoperability reason. `calibration_lifecycle_oracle.py` exchanges
B tables in both directions and compares every SPW column.

## `imregrid` refuses a one-channel template in another spectral frame

- Status: CASA behaviour casa-rs does not follow (#841 Phase 6a)
- Affected code: CASA 6.7.6's `imregrid` (casacore `ImageRegrid` through
  `ImageRegridder`)

casacore does not regrid an axis whose input and template both have one
pixel. CASA 6.7.6 keeps the input's coordinate for it in the output: a
template one channel 3 MHz away, or with its one Stokes plane labelled Q,
gives the input's channel and Stokes I (`tools/images/image_analysis_oracle.py`,
cases `imregrid_one_channel_moved` and `imregrid_one_stokes_plane_relabelled`).
The same template with that one channel in another frame (LSRK to TOPO)
stops instead, with "Failed to set conversion layer state".

casa-rs treats that channel as it treats the others: it is not regridded,
and the output keeps the input's (`casa_images::regrid`). Converting the
frame of an axis that is never regridded serves no purpose.

## `image.regrid` can compare the lengths of different unchanged axes

CASA 6.7.6.14 preserves the native spectral coordinate and pixels for
`image.regrid(axes=[2], method="cubic")` on a direction and spectral cube
when the template has no spectral coordinate. But on a cube of shape
`[8, 9, 5]` the same call fails because the shape check compares spectral
length 5 to the first output length 8. Casa-rs checks the shape of the
unchanged spectral axis and keeps the image's original grid and samples.

## `tsdimaging`'s theoretical beam models the kernels, not the gridder's

- Status: CASA behaviour casa-rs does not follow (#938 part 1, #841 Phase 6c)
- Affected code: `casatasks/src/private/sdbeamutil.py`
  (`TheoreticalBeam.get_kernel` and the kernel functions it calls)

`tsdimaging` gives its image the beam `sdbeamutil.TheoreticalBeam`
computes: the antenna's Gaussian beam convolved with a cut through the
gridding kernel and with a box as wide as the sampling, then fitted with a
Gaussian. The kernel it convolves with is not the gridder's (`SDGrid::init`)
but a model of it, and the models disagree with the gridder:
- **`GAUSS`.** The gridder takes `gwidth` as a half width at half maximum;
  `sdbeamutil` passes it to a Gaussian that takes a full width. It also cuts
  the kernel at 1.5 `gwidth` where the gridder cuts at `truncate`
  (default 3 `gwidth`).
- **`GJINC`.** `sdbeamutil` ignores `truncate` ("NOT SUPPORTED YET") and
  always cuts at the jinc's first null.
- **`SF`.** The gridder's kernel is `(1 − ν²) grdsf(ν)`; `sdbeamutil` uses
  SciPy's prolate spheroid `pro_ang1(0, 0, c)` with `c = 5.356π/2`, chosen
  to resemble it.
- **`PB`.** The gridder takes the telescope's power pattern (for ALMA, the
  10.7 m Airy pattern of `VPSkyJones`); `sdbeamutil` takes an Airy disk
  scaled to the Gaussian beam's width, for the antenna's own diameter.
- **`BOX`.** `sdbeamutil` makes the box one pixel wide whatever
  `convsupport` is; the gridder's box reaches `2s + 1` pixels.

The reported beam is then not the image's. Against CASA 6.7.6 on the
oracle's setups (`tools/singledish/tsdimaging_oracle.py`), the gridder's own
kernels give beams wider by 0.60% to 3.3% for `GAUSS`, and 0.31% narrower
for `GJINC` with a `truncate`. They differ by at most 6.0e-4 for `SF`, `PB`
and `GJINC` at its defaults. The gridder reads its table at the radius
truncated to a hundredth of a pixel, which widens the kernel slightly. That
accounts for all of `GJINC`'s difference at its defaults (read at the
rounded radius, it agrees with CASA to 1e-6) and for about 40% of `SF`'s.
The rest of `SF`'s is SciPy's spheroid against `grdsf`.

casa-rs cuts through the gridder's own table (`casa_imaging_singledish::
theoretical_beam_arcsec`), so the beam describes the image the gridder
makes. `BOX` at its default support, which both describe alike, agrees with
CASA to 2e-8.

The cost falls downstream. `simanalyze` and `simalma` grid total power with
`SF` of support 6 and scale its flux by this beam's area. A beam 6e-4 wider
is an area about 1.2e-3 larger, so their scaled total-power and feathered
products differ from CASA's by about that factor, at the edge of the 1e-3
acceptance. Phases 6g and 6h measure it.

## `getPointingSamplingRaster` measures the row spacing in raw longitude

- Status: CASA bug; casa-rs does not follow it (#938 part 1, #841 Phase 6c)
- Affected code: `casatools/src/code/synthesis/Utilities/SingleDishBeamUtil.cc`
  (`getPointingSamplingRaster`)

CASA estimates a raster's sampling from its pointings. Along the scan it
scales each longitude step by the cosine of the map's central latitude, so
the step is an angle on the sky. Across the scan it projects the steps
between rows' median positions on the perpendicular without that factor. A
map scanned in latitude, whose rows step in longitude, then has its row
spacing overestimated by `1/cos δ`, 15% at δ = −30°. The beam `tsdimaging`
reports widens with it.

casa-rs scales the rows' longitude steps as it scales the along-scan ones
(`casa_imaging_singledish::raster_sampling`). A map scanned in longitude, as
`simobserve` scans one, is unaffected: CASA and casa-rs agree on the
oracle's maps to 1e-15.

## `tsdimaging` writes the weight mask's threshold to six decimal places

- Status: CASA bug; casa-rs does not follow it (#938 part 1, #841 Phase 6c)
- Affected code: `casatasks/src/private/task_tsdimaging.py` (CASA 6.7.6,
  `do_weight_mask`: `ia.calcmask("'%s'>%f" % (weightimage, weight_threshold))`)

`minweight` masks the pixels whose weight is at most `minweight` times the
median positive weight. The threshold goes into the mask expression through
`%f`, which keeps six decimal places. A threshold under 5e-7 is written 0,
so every pixel with a positive weight stays unmasked, and one of 1.4e-6 is
written 0.000001, masking less than asked. Weights have no fixed scale, so
a MeasurementSet whose weights are all small loses its `minweight` mask
entirely. casa-rs compares with
the threshold itself (`casa_imaging_singledish::weight_mask_threshold`;
`tools/singledish/tsdimaging_oracle.py`, case `sf_small_weights`).

## `SDGrid` grids nothing with an `SF` kernel of no support

- Status: CASA behaviour casa-rs refuses (#938 part 1, #841 Phase 6c)
- Affected code: `casatools/src/code/synthesis/TransformMachines2/SDGrid.cc`
  (`SDGrid::init`)

`SDGrid::init` tabulates the `SF` kernel over `convsupport` pixels, so
`convsupport=0` gives a kernel of zeros. Every pixel's weight is then zero,
the image is empty, and `tsdimaging` only warns that no weight is positive.
casa-rs refuses that kernel, asking for a support of at least 1 or CASA's
default of 3 (`casa_imaging_singledish::GridFunction::from_casa`).

## `simanalyze` retains missing or shadowed Python task bindings

- Status: corrected by native Rust composition (#841 Phase 6g)
- Affected code: CASA 6.7.6.14 `task_simanalyze.get_concatweights` and its
  `from .simutil import *` import

A multi-MS call reaches the obsolete `gentools(['tb', 'msmd'])` without
defining that factory and raises `NameError`. The simutil star import also
shadows the public feather callable with a module, causing a feather call
to raise `TypeError: 'module' object is not callable`. The independent
`simanalyze_multi_oracle.py` recipe restores only those bindings before
running the unchanged algorithms. Production computation is native Rust.

### Disabled upstream simulation test bodies

CASA 6.7.6.14 disables sixteen `test_task_simobserve` cases. Exercising them
exposes undefined `comp_nchan`/`ptgfile` variables, the deliberate CAS-5095
component-list/SD refusal, nine obsolete "Parameter verification failed"
assertions (the task now raises parameter-error dictionaries), and an
atmospheric noise comparison tied to an older random draw. Native tests
exercise the intended leakage equations, the actual SD refusal and invalid
parameter checks; analytic noise comparisons retain the upstream 10% bound.
The original assertions and their failures remain in the upstream runner.

The disabled combined-IF/TP `test_task_simanalyze` case encounters the
shadowed feather binding above. Its expected `<project>.image0` path also
omits `.sd`: `task_simanalyze` writes `tpimage = project + '.sd.image'` and
`temp_out = tpimage + '0'`. The compact native counterpart checks the actual
IF/TP products and compares the feathered image to the existing independent
CASA fixture at 1e-3 NRMS. Its original 1458-pixel, 128-channel dimensions
need a 13.13 GB native TP scaling/regridding reservation. With that reservation
explicitly authorized on the 24 GiB Mac mini, the full case now completes
including feathering, at a measured 12.50 GB peak process footprint (#1493).
The simulation wrapper charges reused FFT scratch per direction plane and
reserves only flat-image work when analysis and graphics are disabled;
the earlier cube-wide scratch charges incorrectly requested 43.6 GB for
feathering. CASA C++ reads all six full-size/intermediate products and their
defined pixels are finite. The raw obsolete-path assertion remains unchanged.

## `simanalyze` changes a caller's seed-image unit in place

- Status: caller data preserved (#841 Phase 6g, accepted Phase 6 decision)
- Affected code: CASA 6.7.6.14 `task_simanalyze`, before `simutil.imtclean`

CASA opens `modelimage` and sets its brightness unit to Jy/pixel before
calling tclean. A total-power or previously restored synthesis image loses
its Jy/beam label, including when it was supplied by the caller. Native
simanalyze preserves CASA's numerical seed convention in a private copy
and leaves the supplied image's pixels, mask and unit unchanged. The TP
seed case compares the synthesis results and verifies the source label.

## Repeated `simanalyze` concatenation can duplicate observations

- Status: new native simulation concatenations replace prior results (#841 Phase 6g)
- Affected code: CASA 6.7.6.14 `task_simanalyze`, multiple interferometric MS branch

The task invokes concat on `<project>.concat.ms` without clearing an earlier
result; concat appends when that output exists. Default discovery can also
select that old combined MS alongside its original inputs. Native simanalyze
excludes the previous combination when the originals are present and stages
a fresh combination before replacing its own output. Input observations
remain read-only.

## `simanalyze` writes the fidelity's floor to six decimal places

- Status: CASA bug; casa-rs does not follow it (#841 Phase 6f)
- Affected code: `casatasks/src/private/task_simanalyze.py` (CASA 6.7.6,
  `"max(abs('%s'), %f)" % (difference, maxdiff/pl.sqrt(2.0))`)

The fidelity image divides the convolved model by the difference, floored at
the difference's median absolute deviation over √2. The floor goes into the
image expression through `%f`, which keeps six decimal places. A floor of
5.19e-7 Jy/beam is written 0.000001, nearly twice its value, and one under
5e-7 is written 0, so a pixel where the difference is zero divides by zero.
Simulations of faint sources have differences that small
(`tools/simulation/simanalyze_analysis_oracle.py`, case `faint`). casa-rs
uses the floor itself (`casa_simulation::simutil::analysis::fidelity`).

## `simanalyze`'s fidelity image is labelled Jy/beam

- Status: CASA artefact; casa-rs departs (#841 Phase 6f)
- Affected code: `casatasks/src/private/task_simanalyze.py` (CASA 6.7.6,
  `ia.imagecalc(fidelityim, "abs('%s') / '%s'" % (convolved, absdiff))`)

The fidelity is the ratio of two images in Jy/beam. CASA's image expression
copies its unit from the first image it names, so the fidelity is labelled
Jy/beam. casa-rs writes it without a unit.

## `simanalyze` deletes previous products before imaging preparation succeeds

- Status: CASA data-loss bug; casa-rs preserves inputs and previous products (#180)
- Affected code: `casatasks/private/task_simanalyze.py` (CASA 6.7.6.14,
  deletion of `<imagename>.image` and `<imagename>.model` before `imtclean`)

A rerun with an invalid start model destroys the previous image/model before
the imager can reject its units or resources. Selecting the previous
`<imagename>.model` as `modelimage` deletes that selected input too.
casa-rs refuses input/output collisions before mutation and uses the native
imager's existing atomic publication. Failed preparation preserves prior
products. `simanalyze_task_casa.rs` checks the colliding model and a K-unit
start model, then verifies the previous image and model are unchanged.

## `statim` scales a Jy/beam image without a beam by the pixel area

- Status: CASA bug; casa-rs does not follow it (#841 Phase 6f)
- Affected code: `casatasks/src/private/simutil.py` (CASA 6.7.6, `statim`:
  `toJyarcsec=1.` when `ia.restoringbeam()` is empty, then
  `toJypix=toJyarcsec*pixarea`)

`statim` multiplies an image's minimum, maximum and corner rms by a
flux-per-pixel factor. For Jy/pixel, and for Jy/beam with a restoring beam,
the factor is 1, so the statistics stay in the image's unit. For Jy/beam
without a beam it treats the image as Jy per square arcsecond, and the factor
becomes the pixel area in square arcseconds: 0.04 for 0.2″ pixels. It still
reports the unit as Jy/beam, so the numbers are in no unit at all. Without a
beam, Jy/beam cannot be converted to anything. casa-rs reports the image's
own values in its own unit (`casa_simulation::simutil::analysis::statim`;
`tools/simulation/simanalyze_analysis_oracle.py`, image `beamless.flat`).
`simanalyze`'s reported statistics of its image do not meet this case: it
reads the image's beam first, and fails without one.

## Image expressions containing "pa" are labelled as position angles

- Status: CASA bug; casa-rs does not follow it (#841 Phase 6f)
- Affected code: casatools
  `imageanalysis/ImageAnalysis/ImageExprCalculator.tcc`
  (`_expr.contains(casacore::Regex("pa\\(*"))`)

`ImageExprCalculator` looks for the `pa()` function with the regular
expression `pa\(*`, which matches "pa" followed by any number of
parentheses, so any "pa" at all. An expression whose image paths contain
"pa" (a project named `pancake`, or a path through `scratchpad`) has its
output's unit set to deg and its Stokes axis replaced by `Pangle`.
`simanalyze`'s difference, absolute difference, fidelity and absolute model
are all image expressions over `<project>/<project>.<configuration>`, so a
project whose path contains "pa" gets a fidelity labelled deg, and
difference and fidelity images whose Stokes plane is a position angle. casa-rs
computes those images directly and keeps the Stokes axis.

The same case-sensitive search misses an uppercase `PA("u.im","q.im")`.
With U = 4, Q = 3 and `imagemd="md.im"` supplying K and Stokes I, CASA
6.7.6.14 computes 26.565052 degrees but retains the copied K and I.
Lowercase `pa` yields the same pixels with deg and `Pangle`. The Rust
calculator recognizes function names case-insensitively and uses deg and
`Pangle` for both spellings. Both preserve the copied miscellaneous fields.
See `test_imagecalc_applies_position_angle_metadata_after_copy` for the
temporary and on-disk cases.

## Simulated MeasurementSets name a processor that does not exist

- Observed in CASA 6.7.6-14's public `sim_multi_arrays_and_TP` m51c 12 m
  and 7 m inputs and their concat result.
- Evidence: `scripts/concat_parity/task_oracle.py` and the concat task
  reference fixtures.

MAIN has `PROCESSOR_ID=0` while PROCESSOR has no rows. Zero therefore names
no valid processor. Native concatenation writes the MS null sentinel -1
in this case, preserving the absence of a processor without a dangling
foreign key. The parity comparison explicitly compares that logical absence;
a populated PROCESSOR table and its references are compared normally.


## `concat` does not scale its first input's sigma spectrum

- Observed in CASA 6.7.6-14.
- Affected code: `casatasks/private/task_concat.py`, the first MeasurementSet's
  weight-scaling block. Appended inputs are handled by `MSConcat`.
- Evidence: `scripts/concat_parity/task_oracle.py` and the concat reference
  fixtures, with weight factor 4 on the chronologically first input.

CASA multiplies its first input's WEIGHT and WEIGHT_SPECTRUM by 4 and divides
SIGMA by 2, while leaving SIGMA_SPECTRUM unchanged. This makes the spectral
uncertainties inconsistent with the same sample's weight and sigma. The
native task divides both sigma representations by the square root of the
weight factor for every input. The fixtures retain the actual CASA result,
and the regression checks the corrected cells against that variance law.

## `concat` leaves a merged SOURCE row's TIME unchanged

- Status: CASA bug; casa-rs does not follow it (#937 PR B, #939)
- Affected code: casacore `ms/MSOper/MSConcat.cc` (`updateSource`:
  `sourceCol.interval().put(j, newTime)` before
  `sourceCol.interval().put(j, newInterval)`)

When two `SOURCE` rows of one window are equivalent, `updateSource` keeps the
first and widens its validity to span both: it computes the union's centre
and length, then writes the centre into `INTERVAL` and overwrites it with the
length. `TIME` is never written, so the kept row is valid over an interval
centred on its old time, which misses the end of the other row's validity.
casa-rs centres the record on the union
(`casa_observation::merge`, `sources.rs`, `widen`).

## `concat`'s source equivalence lets its last optional column decide

- Status: CASA bug; casa-rs does not follow it (#937 PR B, #939)
- Affected code: casacore `ms/MSOper/MSConcat.cc`
  (`sourceRowsEquivalent`)

`sourceRowsEquivalent` compares the required columns with `&&`, then tests
each optional column present (`POSITION`, `PULSAR_ID`, `REST_FREQUENCY`,
`SYSVEL`, `TRANSITION`) by assigning its result to `areEquivalent`, so the last
optional column tested decides: two rows with different rest frequencies but
equal transitions are equivalent, and their lines are merged into one.
casa-rs requires every member to be equal (an optional one stated by both or
by neither).

## `concat` renumbers merged sources so that one can split and fields dangle

- Status: CASA bug; casa-rs does not follow it (#937 PR B, #939)
- Affected code: casacore `ms/MSOper/MSConcat.cc` (`updateSource`, "renumber
  consecutively"; `copyField`, `newSourceIndex2_p`)

After removing redundant `SOURCE` rows, `updateSource` renumbers source IDs
row by row: a row whose ID exceeds the count so far gets the next number. A
source of several rows (one per window) after a removed ID therefore gets one
number for its first row and another for the next, splitting it. The IDs it
changes are applied to the fields `copyField` appends, not to the fields
already in the output, which can then name a source ID no row has. casa-rs
numbers merged sources in the order they first appear, every record of a
source keeping its number, and maps every field
(`casa_observation::merge`, `sources.rs`, `regroup`).

## `concat` leaves gaps in observation IDs after removing duplicates

- Status: CASA bug; casa-rs does not follow it (#937 PR B, #939)
- Affected code: casacore `ms/MSOper/MSConcat.cc` (`copyObservation`)

`copyObservation` appends the incoming `OBSERVATION` rows, removes each row
equivalent to an earlier one, and maps it to the last earlier equivalent. It
does not shift the IDs of the rows after a removed one, as `copyProcessor`
does with `removedSoFar`, so an input of several observations can have its
rows mapped past the end of the table, or onto another observation, once a
duplicate is removed. casa-rs maps each duplicate to its first equivalent and
numbers the distinct observations consecutively, for processors and
observations alike (`casa_observation::merge`, `distinct`).

## `concat` drops every state when one input has none

- Status: CASA behaviour; casa-rs does not follow it (#937 PR B, #939)
- Affected code: casacore `ms/MSOper/MSConcat.cc` (`concatenate`, "merge
  STATE")

When one of the two MeasurementSets has no `STATE` rows, `concatenate` writes
no states at all: it deletes the first MeasurementSet's `STATE` rows and sets
every row's `STATE_ID` to -1, so the intents of the input that had them are
lost. casa-rs keeps them: the rows of an input without states have
`STATE_ID` -1, and the others keep their merged states
(`casa_observation::merge`, `states`).

## `concat` writes into the MeasurementSets it appends

- Status: CASA behaviour; casa-rs does not follow it (#937 PR B, #939)
- Affected code: casatools `src/tools/ms/ms_cmpt.cc` (`ms::concatenate`,
  line 6497)

After appending a MeasurementSet, `ms::concatenate` writes a `HISTORY` row
("… appended to …", with its parameters) into the appended MeasurementSet,
an input, rather than into the output; the inputs' own `HISTORY` is never
copied. A task that reads several MeasurementSets to make another should
leave them as they were. casa-rs never writes an input: the output's
`HISTORY` holds what the creating task records of itself
(`CreationOptions::history`), and the inputs' `HISTORY` is a declared loss.

## `concat` truncates an absolute table path at a space

CASA 6.7.6.14 fails before concatenating the [W49A](tutorial-parity/w49a.md)
and [M100 weights](tutorial-parity/m100-data-weights.md) MeasurementSets
when their working directory contains spaces. In
`casatasks/private/mslisthelper.py`, `check_mslist` reads subtable paths
from the table descriptor keywords. It splits each `Table: <path>` value
at every space and passes only the second token to `tb.open`. All three
M100 calls under `/Volumes/Extra Storage (not encrypted)/` consequently
failed trying to open `/Volumes/Extra`. Splitting the prefix off just once
let CASA finish the W49A call.

A smaller control concatenated the `late.ms` and `weighted.ms` fixtures.
CASA wrote 22 rows under a space-free path and stopped at `a` under
`a b/`. A space-free directory containing links to both MSes also
worked. Native `concat` uses the full path and wrote 22 rows in all three
cases. Spaces in a directory name do not change the MS or its subtables.

**Still present in official CASA 6.7.7-19 (2027-01-01).** The ARM64
macOS 26 release's installed `casatasks/private/mslisthelper.py:118–125`
still splits the descriptor keyword with `split(' ')` and calls
`tb.open(subtbpath[1])`; its SHA-256 is
`165bbd5d79501fe63610fe5ddeef6d4860e6b6f3c6a8b53132eee0f9bac49b5e`.
Both `concat` (`task_concat.py:171`) and multi-MS `tclean`
(`imagerhelpers/input_parameters.py:594`) call this helper, as does
`tsdimaging` (`task_tsdimaging.py:296`).
On the M2 Mac mini, four tutorial runs using an absolute path containing
spaces reported `Table /Volumes/Extra does not exist`:

- M100 data weights: three `concat` gaps.
- M100 combination: both dirty and combined `tclean` gaps.
- M100 single dish: `tsdimaging` gap; the bandpass plot also reported
  the same path error (its internal call chain was not established).
- W49A data combination: `tclean` raised the error in
  `check_mslist` at `tb.open(subtbpath[1])` and the guide exited 1.

The first three scripts catch task errors and exit 0 despite missing
scientific products. Their abbreviated timings must not be used as
performance measurements. A symlink to a space-free alias is insufficient
if the guide or table tool resolves the physical path back to one
containing spaces. Use a genuine whitespace-free working path and
re-run the affected guide, verifying task gaps and products; do not patch
the installed authoritative CASA executable. A different filesystem
or storage topology must be recorded separately in benchmark provenance.
The contemporaneous M4 official-binary runs at space-free paths completed
all four guides without recorded task gaps. This is a confirmation of
the existing CASA bug, not a new casa-rs deviation or a change of the
pinned reference version. See [the performance archive](tutorial-parity/README.md#performance-history).

## `tclean` reads a `uvtaper` with no unit as radians

- Status: CASA bug; casa-rs refuses the value (#841 Phase 6b)
- Affected code: casatools `synthesisimager_cmpt.cc` (`setweighting`) and
  `msvis/MSVis/VisImagingWeight.cc` (`setFilter`)

`tclean`'s documentation gives `uvtaper=['300.0']` as a taper in
wavelengths ("default units are lambda in aperture plane"). `setFilter` takes
the uv-plane path only when the unit contains "lambda", and otherwise treats
the value as an image-plane angle, here 300 radians. The filter is then
`exp(-π²θ²/(4 ln 2) u²)`, which underflows to zero on every baseline of
`refim_point.ms`. Every imaging weight is zero there, and the image is empty
with a beam of 1e-6 arcsec (CASA 6.7.6). A unitless value is always an angle
in radians to CASA, never the documented wavelengths. Whether it empties the
image depends on the value and the baselines, and a small enough one does
not. casa-rs refuses a `uvtaper` entry without a unit and asks for an angle
or for wavelengths (`casa_imaging_application::ImagingRequest::uvtaper`).

## `tclean` corrupts an absolute directory when numbering a restart

- Status: CASA bug; owner approved preserving the correct directory (#944).
  Native numbering keeps absolute paths for both the main image and outliers.
- Affected build/code: CASA 6.7.6.14, casatasks
  `private/imagerhelpers/input_parameters.py`, `incrementImageNameList`.

With existing products and `restart=False`, CASA finds the next shared
numbered image prefix. Its Python helper removes the first two characters
of each directory with `dirnames[immod][2:]`, assuming a `./` prefix. For an
absolute imagename under `/Volumes/`, this instead produces `olumes/` and
fails to create the numbered PSF. Relative prefixes in the same probe
correctly produce `_2` and `_3`. The exact build, parameters and failure
are recorded on #944 and in the lifecycle receipt linked from the generated
compatibility reference. The native implementation keeps the requested absolute directory and
uses the same suffix across the main and outlier prefixes.

## `tclean` cleans nothing with `nsigma`, `fastnoise=False` and no mask

- Status: CASA bug; casa-rs cleans the whole image, as CASA does with
  `fastnoise=True` (#980)
- Affected build/code: CASA 6.7.6.14, casatools
  `synthesis/ImagerObjects/SIImageStore.cc` (`calcRobustRMS`) and
  `SynthesisDeconvolver.cc` (`initMinorCycle`, `setupMask`)

With `usemask='user'`, no `mask`, `nsigma>0` and `fastnoise=False`, the
first `initMinorCycle` estimates the noise with
`calcRobustImageStatistics(*residual(), *mask(), ...)`. `mask()` creates the
`.mask` image there, filled with zeros. `setupMask` then finds an existing
mask and keeps it ("Initializing to existing mask") instead of setting the
whole image to 1, as it does when no mask exists. The run stops at once with
the zero-mask stop code 7, an empty `.mask` and an empty model (CASA 6.7.6.14
on `refim_twochan.ms`, `imsize=100`, `cell='8.0arcsec'`, `niter=300`,
`nsigma=3`). With `fastnoise=True` the noise estimate never touches `mask()`
and the whole image is cleaned. casa-rs cleans the whole image in both cases:
without a mask its noise estimate is Chauvenet's over every valid pixel, as
CASA's would be once the full mask existed.

## A faceted `tclean` image carries no primary-beam mask

- Status: CASA bug; casa-rs masks a faceted residual and restored image
  where the primary beam is under `pblimit`, including every Taylor
  coefficient (#980, #1063)
- Affected build/code: CASA 6.7.6.14, casatools
  `synthesis/ImagerObjects/SynthesisNormalizer.cc`
  (`divideResidualByWeight`) and `SIImageStore.cc`
  (`divideResidualByWeight`, `copyMask`)

`SIImageStore::divideResidualByWeight` copies the primary beam's `mask0`
onto the residual whenever the image has a primary beam and `pblimit >= 0`
("A T/F mask in the residual will confuse users"), and restoration copies
the residual's mask onto the image. With `facets > 1`,
`SynthesisNormalizer::divideResidualByWeight` normalizes each facet's
sub-image store instead, and `copyMask` finds no `mask0` default mask on a
facet's sub-image of the primary beam, so it copies nothing: the published
`.residual` and `.image` have no mask, although `.pb` masks the same
pixels. On `refim_twopoints_twochan.ms` (`imsize=200`, `cell='8.0arcsec'`,
`facets=2`, `niter=30`, CASA's `test_multifield_facets_mfs`) CASA's `.pb`
masks 2,471 pixels below `pblimit` 0.2 and its `.image` and `.residual`
mask none; casa-rs's `.pb`, `.image` and `.residual` mask those 2,471
pixels, and every pixel value agrees (normalized RMS 8e-7 and 3e-6).

The named `test_multifield_facets_mtmfs` case on the same input with
`deconvolver='mtmfs'` and `nterms=2` has the same 2,471 PB mask pixels
on each joined residual and restored Taylor plane. Stock CASA omits
all four masks. casa-rs copies its PB mask to each plane. A comparison
of the full pixel arrays, including the masked pixels, agrees within
5.38e-6 normalized RMS across this case's products.

## CASA's cube workers reject facet stores with no polarization representation

In CASA 6.7.6.14, `tclean` fails before publishing a PSF for a 2×2
faceted, Stokes I, two-channel dirty cube on `refim_point.ms`,
`refim_eptwochan.ms` or `refim_twopoints_twochan.ms`. The worker reports
“data polarization type is not defined.” `SIImageStore::init` sets the
representation to UNKNOWN. `SynthesisImagerVi2` leaves the call that
copies the parent's representation into a facet commented out, while it
copies the representation into channel chunks. `runCubeGridding` sends
the unset value to `CubeMajorCycleAlgorithm`, which rejects it. The
unfaceted control completes.

Casa-rs uses the observation's polarization plan for every facet and
finishes natural-weighted, same-frame standard dirty and Högbom cubes with
nearest-channel sampling. For `refim_point.ms`, independent CASA faceted
MFS runs of the selected channels verify the PSFs, residuals, restored
images, models, masks and facet weights. An unfaceted CASA cube on those
same channels verifies the frequency axis and cube PB (#1063). When the
first facet has no usable weight on a channel, casa-rs takes that
channel's PSF from the first populated facet. This extends its scalar
facet behavior to cubes. CASA's normalizer always uses facet zero,
whose empty PSF cannot guide deconvolution in the populated facets.

## Cube outlier major cycles discard restored overlapping models

- Status: CASA bug; `casa-rs` restores overlapping later-domain models
  consistently across MFS, MT-MFS, and cube modes (#814).
- Affected build/code: CASA 6.7.6.14, casatools
  `synthesis/ImagerObjects/CubeMajorCycleAlgorithm.cc` (`subImageStore`,
  `getSubImage`, `task`) and `SIMapperCollection.cc`
  (`checkOverlappingModels`).

With an overlapping outlier field, `SynthesisImagerVi2::runMajorCycle`
(used for MFS and MT-MFS) calls
`SIMapperCollection::checkOverlappingModels("blank")` on disk before
prediction so shared sky pixels are predicted only from the later domain,
then calls `checkOverlappingModels("restore")` afterward so the later
domain's `.model` replaces the overlap region in earlier fields on disk,
keeping `.model` and restored `.image` consistent with `.residual`. In
cube mode (`runMajorCycleCube`), `CubeMajorCycleAlgorithm::subImageStore`
instead copies each domain's `.model` into an in-memory
`TempImage<Float>` via `getSubImage(..., copy=True)`, executes
`executeMajorCycle` (which updates only those `TempImage` copies via
`checkOverlappingModels`), and then at lines 265–268 writes back only
`residual` and `sumwt`, silently discarding `submodel` updates.

On `refim_point_withline.ms` (`specmode='cube'`, `spw='0:8~11'`,
`nchan=4`, `start=8`, `width=1`, `outframe='TOPO'`,
`interpolation='linear'`, `imsize=128`, `cell='8arcsec'`, overlapping
outlier `imsize=[64,64]`, `cell=['8arcsec','8arcsec']`,
`phasecenter='J2000 19h59m35s +40d44m30s'`, `niter=100`, `cycleniter=5`,
`nmajor=3`, `gain=0.1`), `niter=0` dirty peaks in `main.residual` are
`2.1429 Jy` (ch0) and `1.0345 Jy` (ch1), but across 4 major cycles CASA
accumulates independent components in `main.model` that are never
reconciled on disk, causing restored `main.image` peaks to drift upward
to `2.2101 Jy` (+3.1%) in ch0 and `1.0721 Jy` (+3.6%) in ch1 while
`outlier.image` stays accurate (`2.1078 Jy` vs dirty `2.1070 Jy` in ch0;
`1.0164 Jy` vs dirty `1.0153 Jy` in ch1). Under `niter=10`,
`cycleniter=5`, `nmajor=3`, CASA's `main.model` retains `[1.0041, 0.1966,
0.1000, 0.0968]` at `(64,64)` rather than the reconciled outlier pixels
`[0.9929, 0.1929, 0.0980, 0.0947]`. `casa-rs` applies
`ModelLifecycle::restore_later_domain_overlap` uniformly across MFS,
MT-MFS, and cubes rather than dropping restored models in cube runs,
preserving flux conservation between `.model`, `.residual`, and `.image`.

## `tclean` seeds a Stokes I image from a Stokes Q start model

- Status: CASA behavior retained with a warning (owner decision #980,
  2026-10-31; supersedes #970's refusal)
- Affected code: casatools `synthesis/ImagerObjects/SIImageStore.cc`
  (`setModelImageOne`, `regridToModelImage`) and casacore
  `images/Images/ImageRegrid.tcc`

`regridToModelImage` regrids a start model on its direction and spectral
axes only. `ImageRegrid` copies the Stokes axis without comparing its
coordinate, so a one-plane Stokes Q model seeds the model of a Stokes I run.
Its pixels are then predicted, subtracted and restored as Stokes I. casa-rs
now matches this positional copy for equal-count Stokes axes and warns when
the labels differ (`casa_imaging_application`'s `StartModel`). The owner
requested matching CASA with a warning on 2026-10-31 (#980), replacing the
earlier refusal. This is not a physical polarization conversion; published
coordinates still describe the requested target image. Unequal-plane-count
forms remain unassessed for equivalence.

A degenerate spectral axis is replicated the same way: an MFS start model of
one plane seeds the MFS plane at whatever frequency it is stated. That is
physically sound for a continuum model, and casa-rs keeps it. A cube's start
model must have the cube's spectral axis.

## `flagmanager` gives the version a save renames the new comment

- Status: CASA bug; casa-rs does not follow it (#931, #997 review)
- Affected code: casatasks `private/task_flagmanager.py` (mode `save`,
  lines 51–83)

Saving a version under a name that already exists first renames the old
version to `<name>.old.<seconds since 1970>`, so both stay restorable. The
task then rewrites the old entry of `FLAG_VERSION_LIST` as
`tmpname + ' : ' + comment`, where `comment` is the comment of the new save.
CASA 6.7.6.14 lists `{0: {'name': 'v1.old.1793292269', 'comment': 'second'},
1: {'name': 'v1', 'comment': 'second'}}` after saving `v1` with `'first'`
and then `'second'`; the first comment is lost. casa-rs renames the version
the same way and keeps its own comment (`flagmanager`'s
`keep_existing_version`).

## `flagmanager` can overwrite a saved version through an alias

In CASA 6.7.6.14, `flagmanager` can open a MeasurementSet through a symbolic
link and write flag versions beside the link's target. The Python save
preflight looks for the old version beside the alias. Re-saving the same
version through the alias can therefore overwrite the saved flags and comment.
The `tools/casa-compat/flagmanager_alias_oracle.py` comparison reproduces the
loss. It verifies that casa-rs archives the previous flags and comment beside
the target and can restore them. An existing alias-side catalog from an older
casa-rs release remains directly accessible.

## `flagmanager` replaces working flags for an unrecognized merge choice

CASA 6.7.6.14 accepts unrecognized `merge` strings in restore mode and
silently applies `replace`. For example, `merge="OR"` removes working flags
that were set after the version was saved. The
`tools/casa-compat/flagmanager_store_oracle.py` comparison verifies this
for both `FLAG` and `FLAG_ROW`. It also verifies `replace`, `or`, and
`and` against independent flag patterns. casa-rs raises `ValueError` for
an unrecognized choice and preserves the working flags.

## `flagdata` can fail to decode an invalid FIELD diagnostic

CASA 6.7.6.14 rejects a FIELD selector consisting of a bare nonbreaking
space, but its Python binding raises `UnicodeDecodeError` while decoding
the parser diagnostic. The first UTF-8 byte of the invalid token is
reported on its own.

casa-rs reports the invalid whitespace with a readable task error.
The paired check verifies that both calls leave flags and visibility
data unchanged (#1617).

A leading nonbreaking space in an ARRAY selector triggers the same
decoding failure. The array oracle checks both the CASA failure and the
readable native refusal, with flags and visibility data unchanged.

The same decoding failure occurs for a leading nonbreaking space in
`intent` and `uvrange`. The paired checks cover both refusals and verify
that quoted intent patterns still match valid UTF-8 text in STATE.

## `flagdata` can choose the wrong samples when FLOAT_DATA is present

CASA 6.7.6.14 can evaluate the magnitude of `FLOAT_DATA` when
`flagdata(mode="clip", datacolumn="DATA")` opens an MS containing both
physical columns. The paired fixture holds complex DATA within the requested
range and puts signed floats outside it. CASA flags the samples from the
float column. casa-rs computes the range from the requested complex DATA.

The same iterator substitution affects TFCrop's `DATA` and `RESIDUAL_DATA`
fits. A fixture with distinct spikes in the complex and float columns shows
that CASA flags the float source. Native TFCrop keeps the complex source and
matches the CASA masks for a control containing only complex observations.
[TFCrop source oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_sources_oracle.py)

With `datacolumn="FLOAT_DATA", clipzeros=True`, CASA also flags finite
negative values outside the zero tolerance. casa-rs applies the zero
tolerance to the magnitude of each sample. An explicit inside or outside
range on FLOAT_DATA uses the signed values, as CASA does. The
`tools/casa-compat/flagdata_clip_range_oracle.py` comparison verifies both
choices with independent expected flags.

## Clip visibility operators can flag unrequested samples

In CASA 6.7.6.14, `flagdata(mode="clip", correlation="IMAG_XX")`
can also flag YY. The visibility mapper scans the operator for product
names and treats the I in IMAG as a request for Stokes I. The paired
fixture puts the XX imaginary value outside the range and its derived
Stokes I value inside it. CASA flags both contributing planes at that
channel. casa-rs evaluates the explicit XX product.

TFCrop also matches the I in `IMAG_Q`. Its paired control adds the same
imaginary spike to XX and YY. The derived Q remains flat, while CASA fits
I and flags both planes. Native TFCrop evaluates Q and returns the usual
unknown-polarization error for a bare `IMAG` operator. It uses the same
native Stokes equations as clip. [TFCrop correlation oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_correlations_oracle.py)

With `correlation="REAL_XX", clipzeros=True`, CASA compares the signed
real value to the zero tolerance. A finite value of −3 is flagged.
casa-rs compares the magnitude to the zero tolerance and uses the
signed value for any explicit range. The clip operator oracle checks
both cases against independent expected flags. [Standing owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## Derived Stokes clip expressions can flag the wrong channels

In CASA 6.7.6.14, the clipping visibility mapper computes linear Stokes U
as `(XY - YX) / 2` and circular Stokes Q as `(RL - LR) / 2`. Equal
cross-hands with a value of 3 therefore produce zero and are flagged by
an inside range of −0.5 to 0.5. The corresponding Stokes values are 3.
Circular Stokes V is divided by `2i`, which gives `REAL_V` zero for
RR = 4 and LL = 0. The corresponding Stokes V is 2.

casa-rs uses `(XY + YX) / 2`, `(RL + LR) / 2`, and `(RR - LL) / 2`
for these three products and flags their contributing planes when the
result meets the clipping criterion. MeasurementSet RFlag uses the same
corrected linear Stokes U equation `(XY + YX) / 2`, verified with an
equal-cross-hand (`XY = YX`) control in [MS RFlag
oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_rflag_ms_oracle.py). The paired Stokes
clip oracle reproduces the CASA flags and compares the native flags with
independently calculated values. [Standing owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## Manual flagging and extension can flag channels between requested stride steps

In CASA 6.7.6.14, manual flagging with `spw='0:0~3^2'` changes all four
channels of the window. Using the explicit list `spw='0:0;2'` selects
channels 0 and 2. The `tools/casa-compat/flagdata_apply_backup_oracle.py`
comparison reproduces the extra flags and checks that casa-rs retains the
two requested channels. [Standing owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

With XX channel 3 already flagged, `mode='extend'`, `flagnearfreq=True`,
and `spw='0:1~7^2'`, CASA flags the unselected channels 2 and 4. The native
task grows to the neighboring selected channels 1 and 5, as CASA does with
the explicit channel list `0:1;3;5;7`.
[Extension oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_extend_oracle.py)

## Clip and TFCrop channel averaging can abort on a strided selection

In CASA 6.7.6.14, `flagdata(mode="clip", channelavg=True, chanbin=2,
spw="0:0~3^2", correlation="XX")` aborts with `ArraySlicerError` on a
four-channel spectral window. The equivalent explicit selection `0:0;2`
works. Native flagdata groups the actual selected channels, averages the
two samples and sets new flags on channels 0 and 2 when the bin meets the
clip range. The channel clip oracle checks the mask independently from
the input samples and from CASA with the equivalent explicit selection.

TFCrop reproduces the same abort with `flagdimension="time"`,
`channelavg=True`, `chanbin=2` and `spw="0:8~23^2"` on a 32-channel
window. The independently injected broadband impulse flags just channels
8, 10, 12, 14, 16, 18, 20 and 22 on that integration. RFlag also reproduces the
`ArraySlicerError` abort with `channelavg=True`, `chanbin=2` and
`spw="0:0~30^2"`, while its native strided selection and CASA's explicit
`0:0;2;...;30` selection produce the same physical mask.
[TFCrop channel averaging oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_channelavg_oracle.py)
· [MS RFlag oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_rflag_ms_oracle.py)

## Clip channel averaging can flag nonzero data as zero

In CASA 6.7.6.14, the observed-data iterator runs its weighted kernel
even with `chanbin=0`. A positive visibility with zero sigma is replaced
by zero for clipping and then flagged by `clipzeros=True`. Native flagdata
passes the sample through at width zero. The paired oracle checks both
implementations against the result with averaging disabled.

The complex weighted kernel also squares the normalization. With two
positive weights of `1e-25`, the square underflows in single precision.
The iterator supplies zero to the clip agent despite a finite nonzero
weighted mean. Native flagdata divides by the real sum of weights. The
oracle checks the expected finite mean, the normal signed-weight behavior
and the zero-total-weight case independently.

The same underflow occurs in CASA 6.7.6.14 with casaplotms 2.9.1 after time
and channel averaging a corrected minus model expression. In a bin with
corrected values of 2 and model values of 1, calibrated channel weights
of `1e-25` produce a residual of 0 in CASA. Observed sigma values of
`1e13` instead hide the bin. Native PlotMS compares the real weight sum
directly and preserves the residual of 1 in both cases. The paired
oracle also checks signed nonzero totals and the separate observed mask
when an accumulated inverse variance overflows during time averaging.

In observed-only vector time, channel and antenna averaging, sigmas of
`[2^63, 2^62]` and `[2^62, 2^62]` produce the original time weights
`[1, 4]` and `[4, 4]` in units of Float's minimum positive normal value.
CASA hides the channel bin on each baseline through the same normalization
underflow. Native PlotMS preserves the complex channel means and uses the
original spectral sums of 5 and 8 for antenna reduction. Its three output
points match a CASA control that scales both sigma pairs down by `2^60`.
The shared antenna has Real and Imaginary values of 29/13 (#2240).

The parameter bridge narrows widths before comparing them to the window
length. A width of `4294967298` wraps into two channels, which can flag two
samples even though the whole-window mean falls outside the clipping
range. Native flagdata applies the same whole-window rule as other widths
larger than the window, for both scalar and per-window forms.

## PlotMS scalar time plots can fail after encountering a sparse weight spectrum

With `avgchannel="2"`, `avgtime="20"`, and `scalar=True`, CASA 6.7.6.14
with casaplotms 2.9.1 can export a corrected-minus-model plot when the
first selected input buffer starts with an undefined `WEIGHT_SPECTRUM`
cell. Reversing the integration times in the same fixture makes the
iterator reach a fully defined buffer before the incomplete one. CASA then
returns `INVALID_ARGUMENT` during export. Native PlotMS resolves spectral
weight availability for each input buffer and uses the scalar `WEIGHT`
values for the buffer that lacks a spectrum. Its four exported coordinates
match the separate CASA control with `WEIGHT_SPECTRUM` removed. Both
implementations agree on the original chronological fixture (#2231).

## PlotMS can refuse a correlation stored in different physical slots

Select `YY` from two baselines in the same integration and spectral window.
The first data description records `[XX, YY]`, and the second records `[YY]`.
CASA 6.7.6.14 with casaplotms 2.9.1 exports either baseline separately and
returns `INVALID_ARGUMENT` when both are selected for scalar baseline averaging.
casa-rs reads each row's selected `YY` slot and combines the two samples in
the scalar output. Its amplitude of 1.2 and phase of 64 degrees match a CASA
control with the original samples and `YY` in slot zero in both descriptions.
The control also uses different `XX` values to verify correlation selection
and preserves the original collapsed baseline metadata (#2234).

The pinned task also refuses different physical `YY` slots when vector time
averaging feeds a per-antenna average. The paired fixture records
`[XX, XY, YX, YY]` on the first baseline and `[YY]` on the second. After
selecting `YY`, both buffers have the same selected shape. casa-rs emits one
point per antenna, with Real DATA and Imaginary CORRECTED_DATA coordinates
of (2, 4), (1, −2), and (3, −6). These match the CASA control with `YY`
in slot zero in both descriptions (#2239).

## Time-averaged clipping and TFCrop can substitute zeros for defined inputs

In CASA 6.7.6.14, time-averaged `flagdata` compares zeros when clipping or
fitting TFCrop or RFlag over `RESIDUAL_DATA`, `FLOAT_DATA`, `WEIGHT` or
`WEIGHT_SPECTRUM` on the paired fixtures. Those modes share
`FlagDataHandler::setTimeAverageIter`, which leaves those averaged buffers
zeroed, so CASA misses nonzero averaged values and flags the selected samples
when clipping inside a narrow range around zero. The time clip, TFCrop
time-averaging, and MS RFlag oracles check those effects against the same
physical visibilities and statistics.

Native flagdata averages observed visibilities with inverse variance,
uses the same weights for the model when deriving an observed residual,
and accumulates each weight spectrum over its actual contributing
integrations. The test calculates the expected masks from the stored values,
then compares flags and data using both CASA and casacore readback.
[Time clip oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_clip_timeavg_oracle.py)
· [TFCrop time averaging oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_timeavg_oracle.py)
· [MS RFlag oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_rflag_ms_oracle.py)

## Decorated flag selections can alter unnamed correlations

In CASA 6.7.6.14, manual, quack and elevation flagging ignore the correlation scope
when a recognized visibility operator appears in the expression. For example,
`correlation='ABS_XX'` changes all four stored linear-correlation planes,
including the cross-hands. `NORM_UNKNOWN` can also select all products.
The `tools/casa-compat/flagdata_routine_expressions_oracle.py` comparison
reproduces the extra flags and checks casa-rs against explicit CASA selection
of the named planes. `ALL` still selects every stored correlation. An
expression with no known product leaves the flags unchanged.
An elevation comparison verifies that `ABS_YY` selects only YY in
casa-rs. CASA changes all four planes with that expression. An extension
comparison starts with four flagged XX channels. With `growfreq=50`,
`growtime=0`, and `extendpols=True`, CASA fills both XX and YY for
`ABS_XX`. Native extension fills all eight XX channels and preserves
YY, matching the explicit CASA `XX` product.
[Elevation oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_elevation_oracle.py)
· [Extension oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_extend_oracle.py)

The shadow oracle also reproduces CASA's widening of decorated correlation
selections. `ABS_YY` and `ABS_UNKNOWN` change both stored planes in CASA.
Native shadow flagging matches explicit `YY` for the first expression and
leaves the flags unchanged when the expression names no stored product.
[Shadow oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_shadow_oracle.py)

The reference-antenna integration oracle verifies the same protection for
`mode='antint'` with `ABS_XX`. Native changes match explicit `XX` and
preserve the other correlation's stored flags.
[Antenna integration oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_antint_oracle.py)

## Time-averaged clipping and TFCrop can derive row flags from a subset of channels

With `timeavg=True`, `channelavg=True` and `spw="0:1~2"` on a
four-channel window, CASA 6.7.6.14 can set `FLAG_ROW` when the selected
channels meet the clip range. Because TFCrop shares
`AveragingTvi2::writeFlag`, `mode='tfcrop'` with `timeavg=True`,
`channelavg=True`, `spw="0:8~19"` and `extendflags=True` reproduces the same
row-flag promotion over unflagged unselected channels, and time-averaged flag
writes can also clear pre-existing `FLAG_ROW=True` or vary on affected bins.

Native time-averaged clipping and TFCrop preserve pre-existing row flags and
set new row flags only when all original cells in the changed row are flagged.
The paired oracles verify both the selected sample flags and the original-axis
row status, including whole-window controls where CASA writes the same row flags.
[Time clip oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_clip_timeavg_oracle.py)
· [TFCrop time averaging oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_timeavg_oracle.py)

## Shadow flagging can drop the last digit of an antenna's Z coordinate

In CASA 6.7.6.14, the parser for `flagdata(mode='shadow', addantenna=...)`
can drop the last character before the closing bracket in a position
line. An extra dish with an ITRF Z coordinate of `3554865` is read at
`355486` metres when the line ends in `3554865]`. In the five-antenna
fixture, the truncated value leaves all the affected baselines unflagged.
The padded file and dictionary with the supplied coordinates agree on
32 shadowed rows.

casa-rs reads the complete coordinate and reproduces the mask verified
by the padded file, dictionary, and independent Measures projection.
[Shadow oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_shadow_oracle.py)

## Reference-antenna integration flagging can crash on an autocorrelation

In CASA 6.7.6.14, `flagdata(mode='antint', antint_ref_antenna='A0')`
can crash when the reference antenna has a stored autocorrelation and
all four cross-baselines are also present. The agent allocates four
reference-baseline entries but tries to accumulate flags from five rows.

Native antint uses the cross-baselines to decide whether the integration
meets the threshold and applies that decision to all selected rows, including
the autocorrelation. The pinned oracle probes the intermittent crash in
subprocesses and independently verifies the complete native sample and row masks.
[Antenna integration oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_antint_oracle.py)

## Reference-antenna flag decisions can leak to later spectral windows

In CASA 6.7.6.14, two spectral windows can share an integration timestamp.
When only SPW 0 has enough flagged reference baselines, `mode='antint'`
flags both windows. When only SPW 1 has enough flags, CASA flags SPW 1
alone. The agent retains its decision by timestamp across windows.

Native antint evaluates each visibility-iterator integration separately.
Its stored sample masks match explicit CASA selection of each spectral
window and preserve the other window's flags in the combined operation.
[Antenna integration oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_antint_oracle.py)

## TFCrop can fit frequency during a time-only pass

CASA 6.7.6.14 identifies the active axis by its length in part of TFCrop.
With 32 integrations and 32 channels, `flagdimension='time'`,
`timefit='poly'` and `timecutoff=3`, a stationary narrowband signal flags
channel 16 in all 32 integrations. With 33 integrations, the time-only pass
leaves the same stationary signal clear.

Native TFCrop uses the named time axis regardless of the buffer shape.
Both fixture sizes yield the same empty flag mask for this signal.
[TFCrop fitting oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_fit_oracle.py)

## TFCrop post-extension can flag channels outside an explicit selection

CASA 6.7.6.14 applies TFCrop's automatic extension to the full spectral
window. With `spw='0:0~7'` on a 32-channel window, an existing XX flag at
channel 16 is copied to YY even though the selection excludes channel 16.

Native TFCrop uses the full-window counts and writes the extension results
within the selected range. The paired fixture also verifies that seven
existing flags in an eight-channel selection do not meet the 80 percent
frequency threshold for the 32-channel window.
[TFCrop fitting oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_fit_oracle.py)

The same extension can copy an XX flag to YY when the caller selects only
XX. Native TFCrop grows flags into the requested physical planes. An input
flag on YY still contributes to extension in selected XX. A derived Stokes
fit writes its contributing planes as requested.
[TFCrop correlation oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_tfcrop_correlations_oracle.py)

In the [3C129 P-band replay](tutorial-parity/vla-3c129-pband.md), two TFCrop
passes select cross-hands and then parallel hands. On five baselines in
SPW 11, the fits agree when automatic extension is disabled. With extension
enabled CASA changes unselected planes. Restoring just those planes after
each pass makes all 1,809,920 flags agree, including after the guide's
separate `extend` step. Full-MS replay on all 4,275,936 Hanning-smoothed rows
(2,189,279,232 flags) confirms the exact mechanism: with default
`extendflags=True`, CASA mutates 24,939,777 flags in each unselected parallel
hand on Pass 1 (`49,879,554` total diffs, `0` in `XY`/`YX`), yields the exact
`71,284,446` flag difference reported in `#171` after Pass 2 (`22,120,667`
mutated in each unselected cross-hand plus downstream propagation into `XX`/`YY`),
and leaves `53,951,892` diffs after the separate `extend` step. Both disabling
automatic extension (`extendflags=False`) and restoring CASA's unselected planes
after each TFCrop pass produce `0` flag differences across all 2,189,279,232
samples at every checkpoint.

## An invalid flagdata interval can yield inconsistent time-averaged flags

In CASA 6.7.6.14, run `flagdata(mode="clip", timeavg=True, timebin="40s",
clipminmax=[1.2, 2.2], ntime="-1s")` on fresh copies of the same 120-row
fixture. Consecutive calls in one process can flag 324 or 674 samples.
The same inconsistency occurs with `ntime=float("nan")`. The handler
warns and leaves its interval uninitialized. casa-rs uses the default
scan interval, which consistently flags the same 324 samples as explicit
`ntime="scan"`. The original parameter is recorded in HISTORY.
[`flagdata_routine_controls_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_routine_controls_oracle.py)

## Flagdata report display can stall in headless CASA

With CASA 6.7.6.14 in a headless Python installation without
`casaplotserver`, `flagdata(mode="summary", action="calculate", display="report")`
reports the missing module and fails to return within ten seconds. The
casa-rs headless provider returns the ordinary summary record and preserves
the input flags and metadata. The oracle checks the returned record against
pinned CASA's summary with display disabled.
[`flagdata_routine_controls_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/flagdata_routine_controls_oracle.py)

## Weight clipping can ignore defined channel weights

In CASA 6.7.6.14, `flagdata(mode="clip", datacolumn="WEIGHT_SPECTRUM")`
can use scalar WEIGHT for all rows when the first selected row has an
undefined spectrum. The same behavior occurs with `datacolumn="WEIGHT"`.
For example, clipping inside 0.9 to 1.1 flags a channel in a later row
whose spectral weight is 2 because its scalar weight is 1.

casa-rs uses scalar weights for the undefined cells in this case and uses
the stored spectra where present. The paired test verifies the extra CASA
flags and the native channel mask independently. It also checks that an
undefined cell following a defined first spectrum still raises a read
error. [Standing owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## Residual clipping can use the wrong observed column

In CASA 6.7.6.14, `flagdata(mode="clip", datacolumn="RESIDUAL_DATA")`
uses FLOAT_DATA as the observed operand when an MS contains both DATA
and FLOAT_DATA. On the paired fixture this leaves a DATA residual of 1
unflagged when clipping inside 0.9 to 1.6.

casa-rs subtracts the complex MODEL_DATA from DATA when both observed
columns exist. An MS whose only observed column is FLOAT_DATA uses that
column and keeps the imaginary part of the model in the residual. The
oracle verifies the masks and original flag backups. [Standing owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## An overflowing observation selector flags a different observation

In CASA 6.7.6.14, `flagdata(observation=4294967296)` selects observation 0.
Passing the same decimal value as text also selects observation 0. The
selector converts an ID to a signed 32-bit value without a range check.

casa-rs refuses out-of-range observation IDs before writing flags. The
paired oracle applies both selectors in CASA to verify which rows change
and checks that casa-rs preserves the input flags. [Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## An array selector can flag another subarray or terminate CASA

CASA 6.7.6.14 reads the array ID in `flagdata(array="4294967298")` as
subarray 2. The comparisons `>1002` and `>=1002` can also abort with a
negative-shaped array while preparing an auxiliary list of IDs.

casa-rs rejects the overflowing ID and applies comparisons directly to
the stored ARRAY_ID values. The oracle verifies both aborts in separate
processes and checks the flags for real rows with ARRAY_ID 1003.
[Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## `flagdata` can flag other feeds when a feed is selected

CASA 6.7.6.14's `flagdata` accepts a feed expression but does not apply it to
the row selection. In a MeasurementSet containing same-feed and cross-feed
rows, `flagdata(feed="0&2")` flags both kinds of row without a warning.

casa-rs applies the feed selection before calculating or writing flags.
The paired oracle reproduces the extra writes in CASA and verifies the
native row selection against CASA `split` and the explicit feed pairs.
[Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## A NumPy autocorrelation switch can flag cross-correlations

CASA 6.7.6.14 accepts `flagdata(autocorr=numpy.bool_(True))`. Its manual flag
agent uses the default false switch and writes flags on cross-correlations.
A Python `True` restricts the same call to autocorrelations.

casa-rs honors the true value in both scalar forms. The paired oracle
reproduces the extra writes and checks the native mask against CASA's
Python-Boolean product and the stored antenna pairs.
[Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## `flagdata`'s summary aborts on a correlation it cannot name

- Status: CASA bug; casa-rs does not follow it (#931, #997 review)
- Affected code: casatools `flagging/Flagging/FlagMSHandler.cc` (`open`) and
  `FlagDataHandler.cc` (`generatePolarizationsMap`)

With a polarization whose `CORR_TYPE` is RX, RY, LX and LY (casacore Stokes
types 13 to 16), CASA 6.7.6.14's `flagdata(mode='summary')` warns
"Correlation product unknown found: 13" and "The 0 th correlation is
unknown: 13", then aborts the Python process with an uncaught
`std::out_of_range` from `map::at`; there is no summary. casa-rs names
every correlation by casacore's `Stokes::name`, so the summary keys those
correlations `RX`, `RY`, `LX` and `LY` (`listobs::stokes_name`).

## A subimage offsets a tabular coordinate's world values instead of moving its table

- Status: CASA bug; casa-rs does not follow it (#1001, PR #1005 review)
- Affected code: casacore `coordinates/Coordinates/CoordinateSystem.cc`
  (`subImageInSitu`) and `TabularCoordinate.cc` (`toWorld`,
  `setReferencePixel`)

A `TabularCoordinate` with a nonlinear table converts a pixel through its
channel corrector first and its linear part (`crval`, `cdelt`, `crpix`)
second. `subImageInSitu` moves a tabular coordinate's reference pixel by the
subimage's start, as for a linear axis, but the corrector stays in the input's
pixels. A subimage's world values are therefore the input's at the same
pixel, offset by `cdelt × start`, not the input's at the pixel they were cut
from. For a table at pixels `[0, 1, 3, 4]` with world values
`[10, 11, 15, 22]`, `coordsys.subimage(originshft=[0, 1])` gives world values
`[13, 14, 16]` at pixels 0 to 2, where the input has `[11, 13, 15]` (CASA
6.7.6). A tabular spectral coordinate is not affected: `subImageInSitu`
rebuilds its table over the subimage's channels. casa-rs moves the table's
pixels with the reference pixel (`casa_images` `imsubimage`), so a subimage
reads the input's world values at the pixels it was cut from. CASA's
`imsubimage` ignores a box on an image without a direction coordinate, the
only way casa-rs cuts a tabular coordinate's axis, so no task reaches this in
CASA.

## A blank Stokes string can crash coordinate construction

- Date noted 2026-11-19
- Affected code is casatools `src/tools/coordsys/coordsys_cmpt.cc` in
  `addcoordinate`.

CASA 6.7.6.14 exits with SIGSEGV on
`coordsys().addcoordinate(stokes=" ")`. In casa-rs that input adds no
Stokes coordinate, matching the empty-string case.

When `coordsys.fromrecord` receives a nonstring `parentName`, CASA reports
a record type error after installing the decoded coordinates. casa-rs
validates the parent-name field before replacing the existing system.

CASA also terminates the process when a coordinate replacement vector has
two dimensions, such as `worldreplace0=[[1.0]]` for a one-axis Stokes
coordinate. Casa-rs reports a record type error and retains the former
coordinate system.

## `tb.getcol` returns zeros for signed short values

On Linux with CASA 6.7.6.14, create an `StManAipsIO` scalar column
`I16` of type `short`. Write `[-257, 0, 17, 32767, -32768]` with
`putcell`, close the table and reopen it. Individual `getcell` calls
return the five stored values. `getcol("I16")` returns five zeros and
`getcol("I16", 0, 3, 2)` returns three zeros with either table byte order.

casa-rs preserves the stored values in both full and strided reads so a
column selection agrees with individual cell reads. See
`test_aipsio_signed_shorts_match_the_stored_cells`.

## `tb.getcol` refuses a column of `int64`

- Status: CASA bug; casa-rs does not follow it (#1025, the `table` tool)
- Affected code: casatools `src/code/stdcasa/StdCasa/CasacSupport.cc`
  (`fromValueHolder`)

`tb.getcol` of a scalar column of `Int64` raises `RuntimeError: Unknown casa
DataType!` in CASA 6.7.6.14, while `tb.getcell` of the same column returns the
value as a Python `int` and `getcol` of an `Int` (32-bit) column returns an
`int64` array. `fromValueHolder`, which turns the column's `ValueHolder` into
the Python value, has a `TpInt64` case for a scalar but none for `TpArrayInt64`
(the converter for records in the same file has both). The recording is
`frontends/casars-python/python/tests/data/casa_table_tool.json` (`cells`,
`getcol('id')`; the fixture's `id` column is `Int64`). casa-rs returns the
`int64` array, as it does for every other integer column. This also
affects the `_COUNT_` column of a result from TaQL `COUNT`:
`getcol("_COUNT_")` raises the same error; `getcell("_COUNT_", row)`
returns the count. See `taql_count_int64` in that recording (#1028).

## `tb.putkeyword` stores an int beyond 32 bits as 0

- Status: CASA bug; casa-rs does not follow it (#1025, the `table` tool)
- Affected code: casatools `ValueHolder` conversion for table keywords

`tb.putkeyword('name', 2**40)` returns `True` and `tb.getkeyword('name')` then
gives `0`, both for a new keyword and for an existing 32-bit `Int` one
(CASA 6.7.6.14; the `casa_bugs` scenario of
`frontends/casars-python/python/tests/data/casa_table_tool.json`). The Python
`int` is narrowed to casacore's 32-bit `Int` without a range check. casa-rs
stores a new keyword whose value does not fit 32 bits as a 64-bit integer, and
refuses such a value for an existing 32-bit keyword with
`RuntimeError: ... does not fit the integer keyword NAME, which holds fewer
bits`, rather than store a wrong number.

`cl.putkeyword` uses the same CASA conversion: in CASA 6.7.6.14, writing
`2**40` to either a new keyword or an existing 32-bit keyword stores `0`.
casa-rs keeps a new value as a 64-bit integer and refuses an overflowing
replacement of a 32-bit keyword, so neither call silently loses the value
(#1053).

## Some `tb` slice calls with invalid coordinates abort the process

- Status: CASA bug; casa-rs does not follow it (#1025, the `table` tool)
- Affected code: casatools slice calls that pass coordinates directly to
  casacore's `Slicer`

On a 3×4 CASA image opened as a table, CASA 6.7.6.14 aborts on
`tb.getcolslice("map", [0, 0], [2, 3], [1])` with an uncaught
`casacore::ArraySlicerError` and exit status 134. The one-element step has a
different rank from the cell. casa-rs takes that step on every axis and
raises a `RuntimeError` for invalid coordinates. The `slices` and
`ms_slices` oracle recordings contain calls for which CASA returns or raises
a Python exception.

`getcellslice` on the same image expands the default step `[1]` to every
axis and raises Python exceptions for invalid coordinates. It accepts either
`-1` or `[-1]` to select the first or last index of every axis for the
respective corner. CASA rejects negative indices inside a multidimensional
corner for `getcellslice`. For `getcolslice`, a `-1` top-right index selects
the last element of that axis. casa-rs follows both conventions.

## `tb.putcell` and `putcol` wrap an int beyond 32 bits in an int cell

- Status: CASA bug; casa-rs does not follow it (#1025, the `table` tool)
- Affected code: casatools `ValueHolder` conversion to a column's type

`tb.putcell('ANTENNA1', 0, 2147483648)` returns `True` and the cell then holds
`-2147483648`; `-2147483649` becomes `2147483647` and `4294967297` becomes `1`
(CASA 6.7.6.14; the `int_overflow` scenario of
`frontends/casars-python/python/tests/data/casa_table_tool.json`, which the
replay leaves out). `putcol` wraps the same way. A Python `int` is narrowed
to the 32-bit column type without a range check, as for `putkeyword` above.
casa-rs raises `RuntimeError: a value is out of range for a column of Int` and
leaves the cell, rather than store a wrong number. Astra's review of #1034
noted the departure.

## `tb.putcell` with several rows writes those before a missing one

- Status: CASA behaviour that casa-rs does not follow (#1025, the `table` tool)
- Affected code: casacore `TableProxy::putCell`

`tb.putcell('id', [0, 3], 22)` on a table of three rows writes row 0, then
fails on row 3 with `no such row`: `TableProxy::putCell` checks and writes one
row at a time, so a call that raises has still changed the table
(`rows_vector` scenario). casa-rs checks every row first and raises with the
table as it was. The recording follows the failed call with a write that puts
row 0 back, so that its later reads agree.

## `tb.addrows` with a negative count removes rows

- Status: CASA bug; casa-rs does not follow it (#1025, the `table` tool)
- Affected code: casacore `TableProxy::addRow` (the count is an `Int` handed
  to `Table::addRow(rownr_t)`)

`tb.addrows(-1)` on a table of three rows returns `True` and leaves two;
`addrows(-2)` leaves none, and the table reopens with no rows
(`addrows_negative` scenario). The count converts to a huge unsigned number
and the table's row count wraps. casa-rs raises `RuntimeError` ("the number
of rows must not be negative") and changes nothing.

## `tb.removerows` and `tb.addcols` do part of a call that fails

- Status: CASA behaviour that casa-rs does not follow (#1025, the `table`
  tool; Astra's review of #1036)
- Affected code: casacore `BaseTable::removeRow(Vector)` and
  `TableProxy::addColumns`

`tb.removerows([2, 2])` on a table of three rows removes the first row 2,
then raises "rownr 2 too high ... (#rows=2)", leaving two rows: the row
numbers are taken from the highest down and each is checked against the
table as it then is. (A number beyond the table, even among valid ones, fails
before any row goes: it is the highest.) `tb.addcols` of `aaa` and `id` on a
table that has `id` adds `aaa` and then raises "column already exists":
`addColumns` builds the whole description first (a malformed field fails the
call with nothing added) and then adds the columns one by one, in the
record's sorted order (`structure_partial` scenario). casa-rs checks the whole
call before it changes anything: both raise CASA's message and leave the table
as it was. The successful calls, repeats included (`removerows([0, 0])`
removes two rows), are CASA's.

## `importfits` reads every FITS date as UTC

- Status: CASA bug; casa-rs does not follow it (#1017)
- Affected code: casacore `coordinates/Coordinates/FITSCoordinateUtil.cc`
  (`getObsInfo`, which reads `TIMESYS` from the header record, and the WCS
  date wcslib holds)

`exportfits` writes an image's observation date in the epoch's own time
scale, `DATE-OBS` with `TIMESYS` naming the scale (`ObsInfo::toFITS`).
`importfits` gives the date back with the same calendar value but labelled
UTC, whatever `TIMESYS` says. An image observed at 2020-05-31 12:00 TAI
exported by CASA 6.7.6 with `TIMESYS = 'TAI'` imports at 2020-05-31 12:00
UTC, 37 seconds later. Where the scale is lost was not pinned down:
`getObsInfo` reads `TIMESYS` from the header record and the date from
wcslib's `mjdobs`, so the scale is gone by then. casa-rs reads `MJD-OBS` or `DATE-OBS` in the scale `TIMESYS` names, UTC
when it names none (`casa_coordinates::fits::from_fits_header`), so the
round trip keeps the date.

## `imhead` displays a bogus observation date after calendar overflow

On a CASA image, CASA 6.7.6.14 accepts `imhead(mode='put', hdkey='epoch',
hdvalue={'value': 1e20, 'unit': 'd'})` and then reports
`-5884082/10/30/00:00:00.000000`. The stored MJD exceeds the signed integer
range used by `MVTime::ymd` for the Julian day. casa-rs rejects the out-of-range
edit before changing the image. Dates inside the representable range still
work, including 1.01 billion MJD days, which both render as
`2767144/12/15/00:00:00.000000` (#977).

## `imhead` can save a direction reference frame that prevents reopening the image

In CASA 6.7.6.14, `imhead(mode='put', hdkey='equinox', hdvalue='APP')`
returns successfully on a J2000 image. It stores APP as the native
frame and retains J2000 as the conversion frame. Reopening the image then
fails with `Missing information in Frame specified for conversion`.
The same behavior occurs for JMEAN and AZEL. The saved direction coordinate
does not supply the epoch or observer position needed by those conversions.
casa-rs checks the conversion before updating the image and preserves the
existing readable coordinates if the context is missing (#977).

## `feather` fails on an image whose direction is not on its first two axes

- Status: CASA limitation; casa-rs does not follow it (#1002, PR #1022
  review)
- Affected code: casatools `synthesis/MeasurementEquations/Feather.cc`
  (its FFT, cursor and weight-image paths)

`feather` finds an image's direction axes for part of its setup, but its
lattice cursors and FFTs assume the direction plane is the first two axes.
CASA 6.7.6.14's `feather` of a pair of 16 by 16 pixel images, one Stokes and
two channels, with 2″ and 6″ beams, succeeds over [RA, Dec, Stokes, Freq].
The same pair over [Stokes, RA, Dec, Freq] or [Freq, RA, Dec, Stokes], as
`imtrans` makes it, fails with `LatticeStepper::setCursorShape: cursorShape
<=0 or > latticeShape`. casa-rs feathers each direction plane wherever its
axes are. The transposed pair's result is the transpose of the
direction-first pair's (`casa-images` `casa_axis_maps` test
`feather_takes_the_direction_wherever_its_axes_are`), and the direction-first
result is checked against CASA's in `image_analysis_casa`.

## `feather` drops units and restoring beams in its per-plane path

CASA 6.7.6.14 combines the `papersky_standard.intimage` and
`papersky_standard.sdimage` upstream cubes into pixels calibrated in the
high-resolution beam. The parent output image has an empty brightness unit
and no restoring beams. casa-rs retains the high-resolution `Jy/beam` unit
and the matching per-plane beam set. On the upstream test cubes, all three
pixel planes agree with CASA to a normalized RMS below `3e-7` (#977).

CASA's per-plane slicing also limits the low-resolution sky plane to the
high-resolution pixel bounds before regridding. With centered 8- and
12-column images, this discards low-resolution signal in columns 8–9
that maps to high-resolution columns 6–7. casa-rs pairs the channel and
Stokes indices while regridding the complete low-resolution sky plane.

## `feather` rounds an integer-aligned image edge inconsistently

CASA 6.7.6.14 can lose or extrapolate boundary values when its sky-coordinate
round trip lands beside an exact integer pixel. In the smaller-low-image
fixture, the reference pixels differ by exactly three columns. Placing the
low-resolution crop at that offset with zero padding before CASA's Fourier
combination gives an independent reference. Native feathering of the original
crop agrees with it to a normalized RMS of `1.93e-7`. CASA's direct regrid
of the crop differs from that reference by `6.01e-4` (#977).

## `feather` uses direction increments as radians

In CASA 6.7.6.14, `StokesImageUtil::MakeGaussianPSF` uses the numeric
direction increments as radians when sampling the restoring beam for
`feather`. The increments still carry the coordinate's declared units.
With a 64 × 64 × 1 × 4 cube, 1 arcminute pixels, and beam major axes of
3 and 8 arcminutes, storing the direction units as arcminutes makes the
crossover kernel an impulse. CASA returns the low-resolution image
multiplied by the beam-area ratio `(3/8)^2`. Expressing the same grid in
radians retains the high-resolution signal. The two CASA products differ
by 0.476 normalized RMS relative to the radian result.

casa-rs samples the beam using direction increments in radians. On those
inputs its two products agreed within `7e-8` normalized RMS, and the native
product agreed with the radian CASA result within `7e-7`. The
`direction_units_do_not_change_the_fourier_combination` regression uses
the pinned CASA radian reference with the same physical grid stored in
arcminutes (#977).

## `imregrid` can terminate after a direction pixel axis is removed

In CASA 6.7.6.14, make the right-ascension axis degenerate and drop it with
`imsubimage(dropdeg=True)`. Copy the product and shift the Declination
reference pixel by 0.25 in the copy. With the recorded `dropdeg_ra.image`
fixture, `imregrid(axes=[0], decimate=1)` from the original to the shifted
template terminates CASA with a bus error after creating the output mask.
casa-rs returns a recoverable error and leaves the output absent. The
coordinate layer can still open and transform both input grids (#977).

## `tb.copyrows` adds the rows before it finds a cell it cannot convert, and wraps integers

- Status: CASA behaviour that casa-rs does not follow (#1025, the `table`
  tool; Astra's review of #1039)
- Affected code: casacore `TableCopy::copyRows` and `ROTableRow`/`TableRow::put`
  (`RecordInterface::as...`)

`copyRows` adds an output row and then puts its cells one by one. When a
shared column has a type the input's cell cannot be converted to (a `double`
output column for a `dcomplex` input, `RecordInterface::asDouble - invalid
data type`; an `int` output column for a `float` array input,
`TableRecordRep::get_pointer - incorrect data type used for field ...`), the
call raises with the rows already added and their cells never set: reading
them gives whatever the heap held (`copyrows_types` scenario of
`frontends/casars-python/python/tests/data/casa_table_tool.json`, which does not
compare the table after a refusal). casa-rs checks the types before it changes
anything and raises with the output table as it was.

Which conversions CASA accepts was probed pair by pair and is what casa-rs
accepts (`tools/table/cell_convert.rs`), with one exception: an integer that
does not fit the output column's type is wrapped as a C cast does (a `Short`
-5 becomes the `uChar` 251, a `uInt` 4294967291), the same narrowing as
`putcell` above. casa-rs raises `RuntimeError: a value is out of range for a
column of ...`, before the output is touched, rather than store a wrong
number.

## Later `timerange` terms take their defaults from row 0

- Status: CASA quirk casa-rs follows for parity (#980,
  `casa-ms` `selection::time_expr`)
- Affected code: casacore `ms/MSSel/MSTimeParse.cc` (`getDefaults`)

A `timerange` time with missing fields (`09:00:00`, `*`, `2017/03/01`) takes
them, and a single time's tolerance and a bracketed range's edge width take
the `EXPOSURE`, from the "first logical row". `getDefaults` sets
`firstLogicalRow = 0` and searches for the first logical row only while the
static `defaultTimeComputed` is false, which its first call makes true. Every
comma-separated term calls it once, so the first term reads the first logical
row and every later term reads row 0. With `field='1'` on an MS whose FIELD 1
rows start a day after row 0, CASA 6.7.6.14 selects `10:30:00.5` on FIELD 1's
day in `10:30:00.5,10:40:00.5` but looks for `10:40:00.5` on row 0's day
(`fields` cases of
`resources/casa-compat/evidence/msselection-time-casa-20261102.json`).
casa-rs resolves the terms the same way (`TimeSelectorDefaults`).

## The `timerange` defaults ignore `FLAG_ROW` when other selections are set

- Status: CASA quirk casa-rs follows for parity (#980)
- Affected code: casacore `ms/MSSel/MSTimeParse.cc` (`getDefaults`)

`MSSelection` builds its time parser with `honourRowFlags` true. With no other
selection expression, the first logical row is the first row whose `FLAG_ROW`
is false. With one, `getDefaults` tests `FLAG_ROW` but both branches of the
test read the other expressions' condition the same way, so the first logical
row is the first row they select, flagged or not. casa-rs follows both
(`msselection_first_logical_row`).

## A refused bracketed `timerange` makes later ranges edge-inclusive

- Status: CASA bug casa-rs does not follow (#980)
- Affected code: casacore `ms/MSSel/MSTimeGram.yy` (`brangetimeexpr`)

The grammar keeps a bracketed range's state in the process globals
`MSTimeEdgeInclusiveRange` and `MSTimeEdgeBuffer`, set when `[` (or `N[`) is
read and cleared only when a range completes. A bracketed range that is
refused (`[09:00:00]`, `10.25[09:00:00~08:00:00]`) leaves them set, so the
next unbracketed range anywhere in the process is edge-inclusive with that
width until a range completes. In CASA 6.7.6.14, `09:00:00~09:01:00` after
`10.25[09:00:00~08:00:00]` selects 35 rows of a 2 s MS instead of 30, and
`09:00:00.5+00:00:30` after `0.0[09:00:10~09:00:00]` loses both end rows
(`bracket_state_leaks` in
`resources/casa-compat/evidence/msselection-time-casa-20261102.json`, whose
other cases each run after a completed range clears the state). casa-rs keeps
no state between parses.

## `MSIter` keeps the previous window's receptor angles for a window without its own `FEED` row

- Status: casacore behaviour that casa-rs does not follow (MSv2 adapter,
  `Feeds::receptors`)
- Affected code: casacore `ms/MeasurementSets/MSIter.cc` (`setFeedInfo`,
  lines 779-814 on `master`)

The MeasurementSet definition makes a `FEED` row with `SPECTRAL_WINDOW_ID`
-1 valid for every spectral window. `setFeedInfo` instead decides once per
table: if every row is -1 it uses them for every window, and otherwise
(`spwDepFeed_p`) it copies into its cache only the rows whose window is the
iterator's current one. A window with no row of its own for an antenna and
feed (a -1 row beside rows for other windows, or no row at all, as for
ALMA's WVR window) leaves that cache entry untouched: `receptorAngles_p`
is resized to the same shape, which casacore's `Array::resize` does not
reinitialise, so `receptorAngles()` gives the previous window's angles (or,
for the first window iterated, zeros: the new array's elements are
value-initialised). XRADIO 1.3.1's converter makes the
same per-dataset choice and writes such a dataset with no receptor angles.
casa-rs reads an antenna and feed's rows in the window, else its rows for
every window, and states no receptors where it has neither. Where `FEED`'s
rows are all -1 or all name windows, which is how CASA's simulator, ALMA
and casa-rs's MSv2 writer write it, the receptors are the same.

## PlotMS refuses valid parallel antenna direction controls

- Status: casa-rs applies each requested frame and interpolation to both axes of its layer (#1032)

On the four-epoch ALMA POINTING fixture, CASA 6.7.6.14 with casaplotms
2.9.1 accepts `yaxis='ant-dec'` with one `yframe` and `yinterp` list
entry. With `xaxis='ant-ra'`, `yframe=['j2000','galactic']`,
`yinterp=['nearest','spline']` and `yaxislocation=['left','right']`, the
public task sends the documented per-layer settings but receives
`INVALID_ARGUMENT: plot parameters failed` before TXT or PNG export.
A fresh PlotMS process also refuses two identical valid entries and a
Time plot with two interpolations and a scalar or omitted frame.

casa-rs uses the requested frame and interpolation on both pointing axes
for each layer, broadcasts a scalar frame and side and keeps the layer
order. The paired oracle checks each layer against its own scalar CASA
request, including sample identifiers, rendered degree coordinates and
axis sides. List-valued `xframe` and `xinterp` remain public type errors
and mismatched parallel Y lengths remain validation errors.

## PlotMS reuses antenna angles when fields share a timestamp

- Status: casa-rs evaluates each buffer at its selected field's phase centre (#1032)
- Affected code: CASA `VisibilityIteratorImpl2::configureNewChunk`,
  `azel` and `feed_pa`, called by the PlotMS MeasurementSet cache

CASA 6.7.6.14 with casaplotms 2.9.1 keys the antenna azimuth, elevation
and feed parallactic angle caches only by time. Two consecutive field
buffers with the same timestamp reuse the first field's coordinates when
both are selected. For Channel/Ant-Elevation, CASA's separate plots give
82.98457° and 75.14170° for the first antenna, while the joint plot shows
82.98457° for both fields. The casa-rs joint plot agrees with the separate
CASA selections for all 30 plotted points and their identities
(`plotms_ms_metadata_axes_oracle.py --only antenna-horizontal-same-epoch`).
The same joint-cache issue was observed for Ant-Azimuth and Ant-ParAngle.

## PlotMS can refuse a second ephemeris export in one session

- Status: casa-rs uses the current static request for each export (#1032)
- Affected code: the pinned casaplotms 2.9.1 public task and application

With CASA 6.7.6.14, exporting Channel/Radial Velocity to TXT and then
requesting a PNG with the same selected Uranus MeasurementSet produced
`INVALID_ARGUMENT` with no PNG. The same PNG request succeeds when it
is the session's first export. Time/Distance (rho) has the same
session dependence. The paired test starts a fresh reference session
for each export so each comparison uses the requested data and axes.

## `spw` "no match" warnings refuse the expression

- Status: CASA behaviour casa-rs follows for parity (#980, `casa-ms`
  `selection::spw_expr`)
- Affected code: casacore `ms/MSSel/MSSSpwErrorHandler.h`,
  `MSSelection.cc` (`initErrorHandler`, `setErrorHandler`)

`MSSSpwErrorHandler` only logs its reports (`handleError` posts a `WARN`), so
a `spw` term matching nothing (`0,7` on a 4-window MeasurementSet, an unknown
name) looks meant to be a warning. But it does not override `clone()`, and
`MSSelection` installs `mssEH->clone()`, a base `MSSelectionErrorHandler`,
which throws: CASA 6.7.6.14 refuses `0,7` with "Spw Expression: No match
found for 7," (`resources/casa-compat/evidence/msselection-spw-casa-20261102.json`).
casa-rs refuses it too.

## A `spw` frequency range with a negative step can loop forever

- Status: CASA bug casa-rs does not follow (#980)
- Affected code: casacore `ms/MSSel/MSSpwIndex.cc` (`matchFrequencyRange`)

A stepped window range `f0~f1^s` with `s < 0` steps by each window's least
`CHAN_WIDTH`, in single precision. A window whose widths are negative then
steps away from `f1` and never leaves the loop; a step too small to move a
single-precision frequency stalls it. CASA 6.7.6.14's `ms.msselect` does not
return for `4GHz~5GHz^-1MHz` on a MeasurementSet with a descending window
(`not_returning` in the evidence file). casa-rs refuses such expressions.

## `spw` channel quirks casa-rs follows

- Status: CASA quirks casa-rs follows for parity (#980)
- Affected code: casacore `ms/MSSel/MSSpwIndex.cc`, `MSSpwParse.cc`,
  `MSSpwGram.yy`

A single window frequency (`1.4GHz`) matches a window within its largest
*signed* `CHAN_WIDTH` of the window's midpoint, so never a window whose widths
are negative. A channel range in hertz reads the channel order from the sign
of the first `CHAN_WIDTH`, not from the frequencies. When a window's first
frequency channel range finds no channel, `selectChannelsFromIDList` skips
one range instead of the window's ranges, so the next window takes the
skipped window's later ranges (`0~2:4.5GHz~4.55GHz;0~1` gives window 2 the
ranges `0~1` and `-1~63`). In a window list, a frequency replaces the list
but not its write position (`100GHz~101GHz;0` lists the matched windows, then
window 0). `( ... )` skips `endOfCeremony`, so the expression keeps every MAIN
row. All are in the evidence file; `casa-ms` reproduces them, and `tclean`
refuses the parenthesized form and a window kept without channels, whose
imaging in CASA is not established.

## `tclean` ignores the channel stride in a continuum image

In CASA 6.7.6.14, `ms.msseltoindex` reports `[0, 2, 13, 3]` for
`spw='0:2~13^3'`. With `specmode='mfs'`, `tclean` images all 12 channels
from 2 through 13, including any spectral lines the stride skips.

Use one MSv2 spectral window with 16 contiguous 1 MHz LSRK channels
and channel 0 centred at 100 GHz. Give 180 unflagged cross-correlation
rows unit weights in XX and YY. Set both hands to 1 Jy at the phase centre,
except for 1201 Jy in channel 3. Run Stokes I `tclean` with the selector
above, `datacolumn='data'`, `gridder='standard'`, `weighting='natural'`,
`imsize=[128, 96]`, `cell='2arcsec'`, `pblimit=-0.2`, `niter=0` and
`restoration=False`.

CASA gives the same PSF, residual and weight sum as `spw='0:2~13'`.
The central residual is 101.000076 Jy/beam and `sumwt=4320`. The
spectral axis has a reference frequency of 100.0075 GHz and a 12 MHz
increment. The extra 1200 Jy in channel 3 contributes 100 Jy to the mean.

With `spw='0:2;5;8;11'`, both CASA and casa-rs give 1.000001 Jy/beam,
`sumwt=1440`, a reference frequency of 100.0065 GHz and a 10 MHz
increment. casa-rs keeps these four channels for `0:2~13^3` so the
excluded line cannot bias the continuum.

## A tuned cube selection compares `outframe` frequencies with LSRK ones

- Status: CASA bug casa-rs does not follow (#980,
  `casa-imaging-application` `compile::frequency_bands`)
- Affected code: casatools `synthesis/ImagerObjects/SynthesisImagerVi2.cc`
  (`selectData`, `andFreqSelection`), `SynthesisImager.cc`
  (`tuneSelectData`), `CubeMajorCycleAlgorithm.cc` (`task`)

A cube is gridded by `CubeMajorCycleAlgorithm`'s own `SynthesisImagerVi2`.
Its `selectData` states each channel range `spw` names as a frequency band in
tclean's `outframe` (`MSUtil::getFreqRangeInSpw` over the range's channel
centres at every time of the window's rows) and stores it in `freqBegs_p` and
`freqEnds_p`. Where `tuneSelectData` tunes the selection (the first visibility
buffer's window has 30 or more channels, or the model is saved to
`MODEL_DATA`), it calls `selectData` again with the image's band, pixel −1.5 to
`nchan + 0.5`, in LSRK, and `andFreqSelection` narrows each stored band that
band overlaps to their intersection, without converting either: a band in
`TOPO` or `BARY` numbers is intersected with one in LSRK numbers, and the
result is read as LSRK (`FrequencySelectionUsingFrame(LSRK)`). The two frames
differ by up to tens of km/s, so with channels narrower than that, an image
whose band overlaps the stored one in those numbers loses the image's edge
channels (or gains channels CASA never meant to read) at every time. The same
`andFreqSelection` narrows two of a window's own channel ranges to their
intersection when a Doppler shift across the track makes their bands
overlap, which keeps almost nothing of either. casa-rs states a tuned
selection's bands in LSRK before intersecting them with the image's, and
keeps each named range's band whole; with `outframe='LSRK'`, the default, and
ranges further apart than the shift, the selections agree. No case of CASA's
test suite reaches either difference: the one tuned cube with channels
narrower than the shift, `test_cube_D2`, images in LSRK, where casa-rs and
CASA select the same channels at every time (its edge plane keeps 2460.56 of
5020.51 in both).


The tuned bounds also pass through `SynthesisImager::doubleToString`,
which uses `std::to_string`. Its six fractional digits are part of
the channel selection. On the LSRK input cubic AW fixture with BARY
output, CASA converts the upper tuned edge to 1524999999.9999998 Hz
and passes 1525000000.000000 Hz to the iterator. A stored channel
starting at that rounded edge is included. The same TOPO request
already has an upper edge 2.4 μHz above it. casa-rs applies the
observed rounding before the inclusive channel intersection. A
channel whose edge remains beyond the rounded bound stays outside.

## A TOPO cube can gain or lose an endpoint with CASA's aberration cache history

In CASA 6.7.6.14, the image's TOPO spectral coordinate has an LSRK conversion
layer. `FTMachine::initMaps` evaluates image-plane frequencies through that
layer and `FTMachine::interpolateFrequencyTogrid` applies strict interpolation
bounds to the resulting frequencies and the row's LSRK channels.

The `GEO_BARY` hop evaluates `Aberration` with coefficients from the shared
`MeasTable::theirMulAber` cache. `MeasTableMul::getArray` may reuse the
coefficients of a nearby epoch. Pre-populating that cache before an identical
`tclean` run moves the converted grid by a few floating-point steps. In the
original out-of-order-row VLA fixture, the last plane's sum of weights changed
from 16,697.6055 to zero. Two nearby frequency grids also flipped a whole
plane, in opposite directions. A separate fresh-coefficients probe reproduced
the flips. [Reproduction and measurements in #1198](https://github.com/bglenden/casa-rs/issues/1198#issuecomment-6800135096).

For a channel-index TOPO cube in the standard gridder that spans one LSRK
spectral window at unit width with natural weighting, casa-rs can compare in
the source coordinate when the rounded terminal centre coincides with the
stored edge. It compares the exact requested span `(n - 1) * d` to the exact
span between the stored endpoint centres. This distinguishes an in-band
terminal centre from a genuinely out-of-band one even when both round to
the stored edge. Saved controls fall 7/32 of a representable step inside
and 3/8 of a step outside. The source proof retains the former and excludes
the latter from gridding.

The ordinary strict row bounds and flag rules still apply. The full TOPO
image coordinate, primary-beam calculation and prediction basis retain
all requested channels.

A tracked BARY cube can lose the same physical endpoint through a different
round trip. On the three-channel `refim_point_linRL.ms` TOPO input with
`start=0, width=1`, CASA's TOPO and BARY image centres describe the same
frequencies. The first LSRK row frequency is 999988784.6184165 Hz.
CASA's TOPO grid evaluates the first centre one representable step above
it, while its BARY grid evaluates that centre one step below. The following
13 buffers are at least 83 Hz above the first image centre and legitimately
exclude it. Both the standard and AW CASA gridders drop the whole first
plane in the BARY request. The release AW comparison has 94,625 differing
mask pixels on that plane and takes four clean iterations instead of three.

casa-rs retains the first buffer's contribution in both coordinates. CASA's
TOPO AW run on the same rows and cache supplies the reference for the
BARY products. CASA Measures verifies the corresponding image centres
in LSRK within 0.5 microhertz. The products, masks and clean counts agree
against that reference. A separate explicit BARY start nearly 99 kHz below
the first channel gives a blank first plane in both standard gridders.

The same cache dependence affects the first plane of an LSRK image of
TOPO data. In CASA 6.7.6.14, `refim_eptwochan.ms` imaged with the
standard gridder, natural weighting, two channels, `start=0, width=1`
and linear interpolation can give first-plane sumwt of either 0 or
552. Evaluating one TOPO-to-LSRK frequency at 300 s before the earliest
integration with the stock Measures tool changes the result from 0 to
552. Both runs report the same first centre, 999988750.3872572 Hz,
and second-plane sumwt of 321786.

`VisibilityIteratorImpl2::getFrequencies` converts the visibility
frequencies at each buffer's epoch. `FTMachine::interpolateFrequencyTogrid`
samples the image's LSRK grid within those row bounds. On the native
first buffer the lower visibility frequency is 999988750.3872573 Hz.
The one-point fine grid derived from the image edges puts its first
sample exactly there. At the next integration even the lowest visibility
frequency is about 2 Hz higher, so only the first buffer contributes
to the first plane. The same bound rejects a fine point below the
first visibility frequency by one representable step.

With CASA's first plane retained and the direction mask supplied on the
output grid, the CASA and native Högbom runs each keep 156 mask pixels per
plane. Sumwt and controller totals agree exactly. All seven images agree
within 1.21e-7 normalized RMS. The original cold-CASA zero plane is
cache-dependent. [Measurements and regression in #823](https://github.com/bglenden/casa-rs/issues/823).

## A cube's fine frequency grid lets rounding choose one or two samples per plane

- Status: CASA rounding casa-rs does not follow (#980;
  `test_cube.test_cube_5` differs by it)
- Affected code: casatools `synthesis/TransformMachines2/FTMachine.cc`
  (`interpolateFrequencyTogrid`)

For linear interpolation onto planes wider than a channel, CASA places
`floor(width)` points per plane, with `width` the ratio of the plane
spacing (`imageFreq_p`, from the image's spectral coordinate and its LSRK
conversion layer) to the visibility buffer's first channel spacing (its
channels converted to LSRK by the visibility iterator). Where planes are a
whole number of channels wide, the ratio is that number exactly at the
image's epoch, and after it the Doppler shift moves it by about 1e-6, below
or above. `test_cube_5` (`refim_point.ms`, 50 MHz TOPO channels,
`width='100MHz'`, `outframe='TOPO'`) has a ratio of 2 at its first
integration: the image's epoch is that integration's time and its
direction the field's to the last bit, and the shift then lowers the ratio
below 2 at every later integration, where both implementations place one
point per plane. At the first integration CASA's two conversions round
apart and its ratio falls below 2, so it places one point there too;
casa-rs's ratio is 2 to rounding and it places two. Every plane of casa-rs's
cube therefore holds the first integration's weight twice: its sum of
weights exceeds CASA's by exactly that integration's share of the track,
0.0017154 (the rows of one of its 480 integrations, unflagged, over all),
and its PSFs differ by 7e-4 to 1.3e-3 normalized RMS, the returned
`maxpsfsidelobe` by 3e-4. Which side of 2 a ratio that is 2 exactly falls
on is rounding, which casa-rs does not reproduce (`AGENTS.md`: a near-tie
broken the other way is equally valid).

For the channel-index TOPO cube on LSRK data in #1256, that ratio
can differ for the whole track. In the five-channel VLA fixture, stock
CASA uses one sample per plane at `width=2`. With fresh aberration
coefficients in both runs, changing only the cached UT1−UTC value to
the value at the image epoch changes the ratio from just below two to
exactly two, doubling the sample count.

For a standard, natural-weighted, linear channel-index TOPO cube on
LSRK data, casa-rs evaluates the grid in LSRK and takes the lower
sample count at an exact integral ratio above one. Ratios on either
side still use CASA's floor. Strict interpolation bounds continue to
apply to every gridded sample. The width-two control agrees with stock
CASA, and the width-one control still agrees.
[Trace and controls in #1256](https://github.com/bglenden/casa-rs/issues/1256#issuecomment-6881726364).

## A cube without a per-channel density leaves `<imagename>.gridwt` behind

- Status: CASA behaviour casa-rs does not follow (#980;
  `test_onefield.test_onefield_pcwdT_and_pcwdF.2`'s inventory differs by it)
- Affected code: casatools `synthesis/ImagerObjects/SynthesisImagerVi2.cc`
  (`runCubeGridding`), `SynthesisImager.cc` (`getWeightDensity`,
  `setWeightDensity`), `SIImageStore.cc` (`gridwt`),
  `CubeMajorCycleAlgorithm.cc` (`task`)

A cube weighted by Briggs or uniform weighting with
`perchanweightdensity=False` forms one `VisImagingWeight` density in the
imager defining the cube. To hand it to the `CubeMajorCycleAlgorithm`
imagers that grid the cube, `runCubeGridding` asks `getWeightDensity`, which
writes the density grid to a new paged image `<imagename>.gridwt` and passes
its name in the control record (`weightdensity`); each gridding imager reads
it back with `setWeightDensity`. Nothing removes the file. A later run into
the same name forms its density again and overwrites it, and reads the file
only for the shape of an image store that has no other product
(`SIImageStore`'s constructor, whose comment there asks "How can this be
right ?"). Its
pixels are a uv-plane density, but its coordinates are the image's sky
coordinates, with a `FIELD_ORDER` axis added for several fields. casa-rs
forms the density once and grids with it in the same process, so it writes
no such file; CASA 6.7.6.14 writes `tst2.gridwt` in
`test_onefield_pcwdT_and_pcwdF`'s second call, whose other products agree.

## W projection grids a support the grid's edge cuts, and never its last row and column

- Status: CASA behaviour casa-rs follows for parity (#980,
  `casa-imaging-operator` `GridEdge::Sectioned`)
- Affected code: casatools `synthesis/TransformMachines2/WProjectFT.cc`
  (`put`), `FTMachine.cc` (`findGridSector`, `tweakGridSector`),
  `synthesis/fortran/wprojgrid.f` (`sectgwgridd`, `sectgwgrids`,
  `onmywgrid`, `sectdwgrid`, `owp`)

`WProjectFT::put` grids through the sectioned `sectgwgridd`: each sector
`findGridSector` cuts grids the taps of a sample that fall on it and adds
`weight · Σ Re(cwt)` over those taps to `sumwt`, wherever the sample's anchor
lies (`onmywgrid` asks only that the support meet the sector). A support
that overruns the grid is therefore gridded in part and weighed by the part,
where the unsectioned `gwgrid` and the degridder (`sectdwgrid` through
`owp`) drop it. The sectors start at the grid's first column and row (both
`findGridSector` and `tweakGridSector` add one to the 0-based start, giving
the 1-based `x0 = 1`, and `onmywgrid` clips a support's low end to it), and
`findGridSector` cuts the last one short (`nxsub = nxp - x0 - 1` before that
increment), so they cover every column and row but the grid's last: no tap
lands before the grid, and the last column and row are never gridded,
though `owp` predicts a support that reaches them. casa-rs grids the taps
on the sectors and weighs them, as CASA does. Dropping the whole sample, as
casa-rs did, left `test_cube_wproj_onefield`'s 1.5 and 1.8 GHz planes
(`refim_oneshiftpoint.mosaic.ms`, four planes, whose supports overrun the
grid at those frequencies) short of CASA's `sumwt` by 3.06 and 14.57 and
their PSFs 3.6% and 5.3% apart in normalized RMS; they now agree with CASA
6.7.6.14 to 8e-7. (An earlier reading of the sectors as starting at the
0-based column 0, so that a tap one column below the grid would be written
before it and weighed, mistook `findGridSector`'s start before its final
increment for the start it returns.)

## The standard gridder drops the final Fourier-grid row and column

- Status: CASA 6.7.6.14 bug. Casa-rs keeps the full support of samples that fit the standard grid. [MVC comparison](https://github.com/bglenden/casa-rs/issues/1069#issuecomment-6801927969)
- Affected code: `synthesis/TransformMachines2/GridFT.cc` (`put`),
  `FTMachine.cc` (`findGridSector`) and `synthesis/fortran/fgridft.f`
  (`sectggridd`, `onmygrid`).

`onmygrid` accepts a standard-kernel support that fits the entire grid.
`findGridSector` shortens the final sector by one extra cell before it
converts the sector start to one-based indices. For one sector on a
320-square grid, CASA passes `(x0, y0, nxsub, nysub) = (1, 1, 319, 319)`.
The sectioned Fortran kernel consequently drops taps on the final row or
column and omits their fraction of the weight. The omitted taps shift the
cube PSF and residual upstream of spectral-index masking.

In the frozen 256-square, 0.3-arcsec, three-channel dirty MVC comparison,
CASA's unmodified replay reproduces the reference exactly. Its `.alpha`
and `.alpha.error` validity masks differ from casa-rs at the same two
pixels near the strict residual-peak cutoff. Replaying the captured CASA
gridding inputs with its short sector reconstructs its Fourier grid to
`6.1e-16` normalized RMS. Extending only those two sector lengths to 320
in a diagnostic CASA process yields agreement on all 19 products under
the existing limits, with identical masks and maximum NRMS `7.27e-6`.
The standard operator's edge regression keeps nonzero taps and full
weight on both boundaries.

## A CRTF spectral range rounds each end to a channel, toward zero

- Status: CASA quirk casa-rs follows for parity (#980)
- Affected code: casatools `imageanalysis/Annotations/AnnRegion.cc`
  (`_extend`), casacore `images/Regions/WCBox.cc` (`doToLCRegion`),
  `lattices/LRegions/LCBox.cc`

A region's `range=[f1, f2]` masks the channels from `Int(p1 + 0.5)` to
`Int(p2 + 0.5)`, where `p1 ≤ p2` are the ends' pixels on the image's spectral
axis. `Int` truncates toward zero, then the low end is clamped to 0 and the
high end to the last channel. A region whose ends cross is left out, and the
other regions are kept. Because of the truncation, a range ending up to 1.5
channels below the cube masks channel 0, while one starting half a channel
above it masks nothing. An MFS image's one channel is its whole bandwidth
wide. casa-rs follows this, measured with CASA 6.7.6.14 on
`refim_point.ms`'s cube and MFS image: `rg.fromtext` and tclean's `.mask`
for 20 ranges, in the unit test
`compile::domains::tests::a_spectral_range_masks_the_channels_casa_masks`.

## Explicit channel-zero range can terminate Python

On a `[3, 4, 8]` image, CASA 6.7.6.14 can terminate with SIGSEGV
when `image.collapse("mean", axes=2, chans="range=[0pix,0pix]")`
reads the spectral bounds. `AnnotationBase::setFrequencyLimits` treats two
numeric zeros as an absent range, while the caller indexes both bounds.
Casa-rs selects channel zero for the explicitly unit-bearing range.

## A mask string of several lines is an empty mask in `tclean`

- Status: CASA bug casa-rs corrects (#980)
- Affected code: casatools `synthesis/ImagerObjects/SDMaskHandler.cc`
  (reading `mask` text)

CASA 6.7.6.14's tclean given `mask='circle[[50pix,50pix],10pix]\nbox[[10pix,10pix],[12pix,12pix]]'`
makes an empty mask and stops at code 7 without cleaning. The same regions
as a list, or as lines of a region file, mask both regions. casa-rs reads
every line of the text as a region of the mask, as the list and the file
read.

## `tclean` checks a `vis` list for repeats of its first entry only

- Status: CASA bug casa-rs corrects (#980)
- Affected code: casatasks `private/mslisthelper.py` (`check_mslist`), called
  by `ImagerParameters.checkAndFixSelectionPars`

CASA 6.7.6.14's tclean refuses `vis=['a.ms', 'a.ms']` with "a.ms is contained
in the list more than once." (ValueError, before any imaging). The check
compares each later entry with the first one only, after the list is sorted by
time, and as text. So `['a.ms', 'b.ms', 'b.ms']` and `['a.ms', './a.ms']` pass
it, and their samples are read twice. The message states the evident intent:
no MeasurementSet twice. casa-rs refuses any repeat, comparing canonical paths,
with CASA's message. Evidence: CASA's refusal of `[refim_point.ms,
refim_point.ms]` on the oracle host, 2026-11-03, and the T1 law
`vis_list::a_measurement_set_named_twice_is_refused`.

## A common restoring beam can exclude a third plane (#3377)

CASA 6.7.6.14 `CasaImageBeamSet::getCommonBeam` can return the envelope
of a perpendicular pair before checking all remaining planes. Both
`ia.commonbeam()` and `deconvolve(restoringbeam='common', niter=0)`
reproduce the error on a 64 × 64 Stokes I cube with 1 arcsec pixels.
Save centred unit Gaussian PSFs and their beams A = 8 × 6 arcsec at
0°, B = 12 × 3 at 0°, C = 9 × 4 at 90°. CASA gives 9 × 8 at 90° for
ABC, BAC and BCA, but 12 × 9 at 0° for ACB, CAB and CBA. The first
target minus B has squared FWHM eigenvalues −80 and +72 arcsec².
A negative eigenvalue makes convolution to that target impossible.

For beams sharing two axes, casa-rs takes the largest width along
each axis. This gives 12 × 9 at 0° for all six orders. For general
orientations it retains the bounded CASA search and returns an error
if it cannot verify that every original plane fits the result.

CASA also skips thin smoothing kernels (#3377). Put a −0.75 Jy/beam
Gaussian residual with beam B and a −0.28125 Jy point model at pixel
(28, 37). The expected flux is −1.03125 Jy. Dividing the plane sum by
the reported beam area gives −0.65625 Jy for CASA's 9 × 8 beam.
Even the correct 12 × 9 beam gives −0.53125 Jy when the smoothing
kernel's zero minor width leaves the residual unchanged.

## A common beam's circular case is the reciprocal of its axis

- Status: CASA bug casa-rs corrects (#980)
- Affected code: casatools `imageanalysis/ImageAnalysis/CasaImageBeamSet.cc`
  (`_transformEllipseByScaling`, used by `getCommonBeam`)

`_transformEllipseByScaling` computes a scaled ellipse's axes as
`c1 = sqrt(1/k1)` and `c2 = sqrt(1/k2)`. When they are exactly equal, a circle,
it returns `sqrt(k1)` for both axes instead: the reciprocal of the axis. That
contradicts the general branch and the function's evident intent. casa-rs
returns the axis. Both take the circle branch only for exactly equal axes, which
scaling rarely produces. An earlier casa-rs absolute tolerance of 1e-12 took
sub-arcsecond beams in radians for circles of the reciprocal axis, about 3e6,
and the common-beam search then never ended. casa-rs works in radians where
CASA works in arcseconds; the common beams agree within one of the algorithm's
0.1% growth steps (`casa-numerics` law
`the_common_beam_of_sub_arcsecond_beams_is_found_whatever_the_unit`).
The two searches can stop at different enclosing beams. For four nearly
equal channel beams (axis ratio 1.17, the simulation round trip's cube,
2026-11-03), the axes differ by 2.2e-4 and the position angle by 0.036°.

## `tclean` refuses a projection name with spaces round it

- Status: a casa-rs choice (#1064)
- Affected code: casatools `synthesis/ImagerObjects/SynthesisUtilMethods.cc`
  (`SynthesisParamsImage::fromRecord`, reading `projection`)

CASA 6.7.6.14's tclean refuses `projection=' TAN'` with "Invalid projection
code :  TAN", as it refuses `'tan'` and `'XYZ'`: casacore's
`Projection::type` reads the name exactly. casa-rs's parameter catalog trims
every string parameter before tclean reads it (`projection`'s normalization
is `trim`), so casa-rs images `' TAN'` in TAN. A name of the wrong case or
one casacore does not know is refused as CASA refuses it. No result of
CASA's depends on the refusal, and following it would make `projection` the
one string parameter the catalog does not trim. Evidence: CASA's refusals in
`libs/imaging/casa-imaging/tests/data/projections-casa-6.7.6.14.json`,
and the `tclean_tests` rows `casa_values_become_the_request_casa_rs_runs`
and `values_casa_rs_cannot_honour_are_refused`.

## NCP on the celestial equator places every pixel at NaN

- Status: CASA defect casa-rs corrects by refusing (#1064)
- Affected code: casatools `synthesis/ImagerObjects/SynthesisUtilMethods.cc`
  (`SynthesisParamsImage::buildCoordinateSystem`)

CASA writes `projection='NCP'` as SIN slanted by `[0, cot δ₀]`, with no
guard for an image centred on the celestial equator, where `cot δ₀` is
infinite: the image records `[0, inf]` and every pixel's world direction is
NaN, so no pointing, beam or mask can be placed on it. casa-rs refuses
such a run before imaging, with an error that says why
(`PrepareError::NcpAtEquator`, the law
`ncp_on_the_celestial_equator_is_refused`). Any other declination, however
close to 0, is imaged as CASA images it.

## Cubic spectral interpolation reads past a short axis and fits flagged values

- Status: CASA bug casa-rs corrects (#1066)
- Affected code: casacore `scimath/Mathematics/InterpolateArray1D.tcc`
  (`interpolatePtr`'s `cubic` case and `polynomialInterpolation`), called by
  casatools `synthesis/TransformMachines2/FTMachine.cc`
  (`interpolateFrequencyTogrid`, `interpolateFrequencyFromgrid`)

tclean's `interpolation='cubic'` fits casacore's cubic polynomial through the
four points about each frequency. `polynomialInterpolation` takes four
points whatever the axis holds (a `DebugAssert` only), so a row of two or
three selected channels, or an image of two output channels, reads past the
end of its arrays. casa-rs fits the polynomial through every point such an
axis has. The cubic case also notes "TODO: implement flags properly - ie
don't use flagged points": a sample takes the flags of the two channels it
lies between, but its value fits all four, flagged ones included, so a
flagged channel stored as NaN makes an unflagged sample NaN and the image
NaN with it. casa-rs fits a flagged channel's stored value as CASA does and
counts a non-finite one as zero. The model half follows CASA too: a residual
sample is `Σ f·(V − M)` over its four channels, and the model `M` is zero at
a flagged one, since `interpolateFrequencyFromgrid` writes the prediction
through `swapyz(flipgrid, copyOfFlag, flipdata)`, which skips every entry
`vb.flagCube()` flags. Weights are interpolated the same way;
`VisImagingWeight` has already given a flagged channel zero weight, which
casa-rs follows. Evidence: the operator laws in
`casa-imaging-operator/tests/cubic.rs` and the cubic cases of
`resources/casa-compat/tclean-cube-axes-cases.json`.

## A one-channel start model is regridded onto a cube by reading past its axis

- Status: CASA bug casa-rs corrects, by refusing (#1067)
- Affected code: casatools `synthesis/ImagerObjects/SIImageStore.cc`
  (`regridToModelImage`), casacore `images/Images/ImageRegrid.tcc`
  (`regrid1D`) and `scimath/Mathematics/InterpolateArray1D.tcc` (`linear`)

`SIImageStore::regridToModelImage` regrids a start model over its direction
and spectral axes with `ImageRegrid` and `Interpolate2D::LINEAR`. Along
frequency, `regrid1D` hands casacore's linear interpolation the input's
channel pixels, and for a model of one channel onto a cube of several the
interpolation steps its bracketing index to -1 and reads before the start
of its arrays. casa-rs refuses a one-channel start model on a cube's
spectral axis ("a spectral regrid interpolates between two channels"). A
one-plane model of an MFS image keeps its plane at any frequency, as CASA's
regrid leaves a degenerate axis. Beyond the model's channels CASA's
interpolation takes the end channel's value and only masks it; the model
image has no mask, so those planes start from the end channel's model.
casa-rs follows that, and also CASA's restoration of such a plane where no
sample reaches it: `SIImageStore::restore` restores every plane, and
`makeImageBeamSet` gives a blank PSF the largest beam, so the restored image
there is the model convolved with that beam. Evidence: `casa-images` `regrid::spectral` laws, the
start-model axis laws, and CASA's `test_modelvis_7` and
`test_startmodel_regrid_cube`.

## A restarted AW cube's weight image grows with the other channels' sums

- Status: CASA bug casa-rs does not follow (#719)
- Affected code: casatools `synthesis/TransformMachines2/CFCache.cc`
  (`CFCache::loadWtImage`), `synthesis/ImagerObjects/SIImageStore.cc`
  (`divideWeightBySumwt`, `divideResidualByWeight`)

`SynthesisImagerVi2` names the run's image as the weight prefix
(`setWtImagePrefix`), so `AWProjectWBFT::initializeToSky` reads an existing
`.weight` back as its average PB (`CFCache::loadAvgPB`), and `loadWtImage`
multiplies it by `max(sumWtTmp.get())`: the largest sum of weights over all
channels. `.weight` was divided by each channel's own sum
(`divideWeightBySumwt`), so a second tclean call on the same image name scales
channel `c`'s weight by `max(sumwt)/sumwt[c]`. `divideResidualByWeight`, which
divides by the PB peak times the weight's root, then moves its residual and
every product after it. The result depends on whether an earlier call made the
image and on how other channels were flagged, and no sky could change it. Each
reload also applies `AWProjectFT::getWeightImage`'s sinc correction again, a
smaller effect of about 1e-5 NRMS that a channel with the largest sum keeps.

`refim_oneshiftpoint.mosaic.ms`, three channels, `niter=10`: a fresh call's
`.weight` peaks are 1.0000, 1.0041 and 1.0233 and its channel 2 residual peak
is 0.1019; after a `niter=0` call on that name they are 1.0000, 1.0081 and
1.0472, and 0.1139. casa-rs computes the weight image afresh, and agrees with
CASA's fresh call within 5.7e-7 NRMS on every product; on one window, where
`max(sumwt)` is the channel's own, CASA's restart also stays consistent and
agrees within 5e-5. `test_mosaic_cube.test_cube_awproject_*` make that second
call, so they differ from casa-rs on the channels the reload scales. Evidence:
`resources/casa-compat/evidence/tclean-aw-cube-20261103.json`.

## A thin smoothing kernel leaves CLEAN residuals in the wrong beam (#3377)

In CASA 6.7.6.14, save a 64 × 64 Stokes I image with 1 arcsec cells.
Use a centered unit-peak Gaussian PSF with a matching 12 × 3 arcsec
beam at PA 0°. Put a copy of that Gaussian with peak −0.75 Jy/beam at
pixel (28, 37) in the residual and a −0.28125 Jy point there in the
model. Run Högbom `deconvolve` with `niter=0`, restoration enabled and
`restoringbeam=['12arcsec', '9arcsec', '0deg']`. This explicit target
isolates smoothing from common-beam selection.

The peak is −1.03125 Jy/beam, but dividing the image sum by the
published beam area in pixels gives −0.53125 Jy. CASA leaves the
residual at 12 × 3, so it contributes only −0.75 × 3/9 Jy.
`SIImageStore::rescaleResolution` also skips smoothing when the
required minor width is positive but below the pixel diagonal.

The shared 12 arcsec axis needs no broadening. The perpendicular
axis needs a Gaussian of width √(9² − 3²) arcsec. For these thin
kernels casa-rs applies the unit-volume Gaussian response in Fourier
space and converts the residual to the new Jy/beam scale. The restored
profile is 12 × 9 and integrates to −1.03125 Jy. Multiplying the
unsmoothed residual by the area ratio alone would distort the peak.

The same `SIImageStore::rescaleResolution` skip affects narrow-band
`restoringbeam='common'` cubes such as `alma_automasking_twhya`
(`250 × 250 × 1 × 15`, `0.10″` cells, `cell_diag = 0.141421″`). Its 15
per-channel PSF beams span `0.614246..0.614279″ × 0.452720..0.452744″`
(`PA = −52.3836°..−52.3766°`, `0.0071°` PA span, channel 7 area
`31.5121 px`). Both CASA 6.7.6.14 and `casa-rs` apply one `1.001×`
iterative tangency margin to publish the same common beam
`0.614894″ × 0.453196″` at `−52.38017°` (`area = 31.5755 px`,
`area_ratio = 1.002001..1.002077`), giving a deconvolving smoothing
kernel of `0.275..0.282 × 0.202..0.208 px` (`minor <= cell_diag` on
every channel). CASA skips both smoothing and area-scaling
(`twhya_dirtycube.image == twhya_dirtycube.residual` bitwise,
`NRMS = 0.0`; `twhya_base_params.image == conv(model, common_beam) + raw_residual`
to `1.25e-8` NRMS), publishing the `1.001×`-wider beam header over the
unscaled residual and creating a `−0.201%` residual flux deficit
(`twhya_base_params` channel 6: `1.077687 Jy` vs true `1.079865 Jy`,
`−0.2017%`; cleaned channel 5: `1.138152 Jy` vs `1.139735 Jy`,
`−0.1389%`). Applying `thin_beam_response * area_ratio` in Fourier
space (`#3386`) preserves exact integrated flux (`0.0000%` error on
channel 7 `.psf`, peak `1.000105`) and matches an independent Python
replay on CASA's frozen `twhya_dirtycube.residual` (`0.001765746` vs
`0.001765759` masked NRMS). Because widening a noiseless unit-peak
2D Gaussian by `ε = 0.001` yields an L2 NRMS difference of
`√2 · ε ≈ 0.001414 > 1e-3`, accurate restoration to CASA's `1.001×`
common beam necessarily differs from CASA's unscaled `.image` by
`0.00173..0.00177` NRMS across all 9 cubes while `.psf`, `.residual`,
`.mask`, `.model`, `.pb`, and `.sumwt` match CASA to `3.1e-7..2.3e-6`.
`casa-rs` intentionally retains exact flux conservation rather than
reproducing CASA's `−0.201%` residual flux deficit.

## A fresh restored image loses residual validity without a primary beam (#2960)

In CASA 6.7.6.14, simulate four 25 m VLA dishes on a 100 m square.
Track a 1 Jy point source at the phase center (J2000 0h, +30°) for
one hour from transit in 10 s integrations. Use RR and LL with 16
channels spaced 50 MHz apart starting at 1.1 GHz. Run `tclean` with
64 × 64 pixels, 50 arcsec cells, natural weighting, Högbom, `niter=3`,
`gain=0.2` and `pblimit=0.4`. Copy the PSF, residual, model and CLEAN
mask to two fresh prefixes and the saved `.pb` to just one. Run
`deconvolve` on both with `niter=0` and restoration enabled.

With `.pb`, CASA copies the residual's default `mask0` to `.image`.
Without `.pb`, CASA counts all 4,096 pixels as valid instead of 1,229.
The stored pixels are bitwise identical across the two runs, but the
RMS falls from 0.113807 to 0.071315 Jy/beam. Keeping the previous
`.image` with that same mask also preserves the 1,229 valid pixels
in CASA even without `.pb`.

For a fresh single-term restoration, casa-rs keeps the residual's
`mask0` and measures 0.113807 Jy/beam in both runs. Omitting an
optional file should not admit the 2,867 samples already excluded
by the primary-beam cutoff. The CLEAN `.mask` independently controls
where components may be fitted.

## A one-channel AW cube's restart writes its images with no default mask

- Status: a CASA inconsistency casa-rs does not follow (#719)
- Affected code: not traced

A second tclean call on the same image name, on a cube of one channel with
`gridder='awproject'`, leaves CASA's `.image` and `.residual` with no default
mask, where a fresh call and a restart of a cube of several channels have
`mask0`. casa-rs writes `mask0`, the PB cut, each time. The pixels agree within
5e-5 NRMS. `aw_restart_one_window` in
`resources/casa-compat/tclean-aw-cube-cases.json` shows it and fails on the
mask alone.

## A one-channel mosaic cube can lose its residual mask during a major cycle

- Status: CASA cache-dependent defect. The corresponding one-channel
  restart check remains on [#944](https://github.com/bglenden/casa-rs/issues/944).
- Affected code: `SynthesisImagerVi2::runCubeGridding`,
  `SIImageStore::copyMask`.

On CASA 6.7.6.14, image one channel of `refim_alma_mosaic.ms` with
`gridder='mosaic'`, `specmode='cube'`, natural weighting, Högbom,
480 pixels, 0.06 arcsec cells, `pblimit=0.2` and `pbcor=True`.
CLEAN eight iterations, edit one pixel of the residual mask, then
resume for twelve iterations with `calcpsf=False, calcres=False`.
CASA logs that `residual/mask0` is already open in the table cache
during both calls. Its mask copy removes the old default before trying
to create the replacement. The error is caught as a T/F mask warning.
The residual and restored image are left without masks even though the
saved PB has `mask0`. In the corresponding two-channel runs the copy
succeeds and both products receive the saved PB mask.

casa-rs keeps the generated PB mask on the positive-cutoff cube path.
In the initial one-channel CLEAN, the raw CASA masks differ by 45,662
pixels on each of these two products. All nine products have normalized
RMS at most 5.20e-7 and the controller counts agree. See
[#1424](https://github.com/bglenden/casa-rs/pull/1424) for the separate
verified two-channel saved-product behavior.

## A cube's beam for a plane without one depends on how memory splits the cube

- Status: CASA behaviour; casa-rs does not follow it (#1130)
- Affected code: `CubeMajorCycleAlgorithm.cc` (`dividePSFByWeight`, `makeImageBeamSet`
  per chunk)

A blank plane, or one whose PSF peaks off-centre, takes the largest beam of the
image store that `makeImageBeamSet` runs on. In a cube each chunk runs it on its own
sub-store, and the number of chunks follows the memory available. Forcing two
sub-cubes through `system.resources.memory`, on `refim_point_linRL.ms` at 4 channels:

| Run | Blank channel 3's beam | The store's largest |
|---|---|---|
| 1 sub-cube | 130.47" | 130.47" |
| 2 sub-cubes | 98.12" | 130.47" |

With 2 sub-cubes channel 0 also stops being off-centre, peaking at the centre with
a beam of 196.38". So a large cube's beams and Clark patches can depend on the
machine. casa-rs takes the largest of the whole image domain, which is CASA's answer
for one sub-cube, and doesn't depend on the machine.

## Multiscale misplaces a component on a plane whose PSF peaks off-centre

- Status: CASA bug; casa-rs does not follow it (#1130)
- Affected code: `MatrixCleaner::clean`, `MatrixCleaner.cc` (`modelSub`, `scaleSub`)

`MatrixCleaner` updates the model and the residual through a pair of boxes, one
about the position it found and one about the PSF's peak (`blcPsf = blc +
itsPositionPeakPsf - positionOptimum`). It reads the model's update from the scale
image through the second box, though the scale's delta sits at the image's centre.
`LCBox::verify` clips the two boxes separately and `makeBoxesSameSize` trims them
to one size, which needn't keep them paired.

So a component is exact only when the PSF peaks at `nx/2, ny/2`. Otherwise the
model takes it at about `position + centre - psf_peak`, and where a box clips, the
PSF is subtracted away from the position too, and a scale-0 component can miss the
model altogether. This applies to any `itsPositionPeakPsf` off the centre, which
`findPSFMaxAbs` looks for only in the central box, and not just to a plane the beam
fit calls off-centre (outside the inner quarter).

`refim_point_linRL.ms`, `stokes='I', specmode='cube', nchan=2, imsize=100,
cell='8.0arcsec', gain=0.17, niter=20, deconvolver='multiscale', scales=[0,3]`.
Channel 0's PSF peaks at (87,36), with 0.99982 at the centre, and CASA logs that
peak. A component found there lands at (50,50), where the first one appears in
`.model`. Later ones are further off: after 20 iterations CASA's channel 0 model
holds negative components such as (20,61) at -0.527, and its peak stays at 0.843.

| Channel 0 | CASA 6.7.6.14 | casa-rs |
|---|---|---|
| First component in `.model` | (50,50) | (87,36) |
| Iterations in the first cycle | 20 | 6 |
| Peak after that cycle | 0.843 | 0.733 |

`off_centre_multiscale` in `tclean-psf-off-centre-cases.json` differs for this
reason, by 1.2 NRMS on `.model`. casa-rs stores a component where it subtracted it,
at its position. A plane whose PSF peaks at its centre is unchanged. Hogbom and
Clark place a component at its position, and `MultiTermMatrixCleaner` cuts its
scales at the image's centre, so a one-term mtmfs placed it correctly when tried
(two terms weren't verified).

## A flat-noise cube predicts its start model without dividing it by the PB

- Status: CASA bug; casa-rs does not follow it (#1127)
- Affected code: `CubeMajorCycleAlgorithm::subImageStore` (by reading; not
  instrumented)

`.model` of a flat-noise image is the physical model times the PB, so a run must
divide a start model by the PB before it predicts, as
`imager_base.runMajorCycle` does through `dividemodelbyweight` for an MFS image.
The cube path divides the sub-image's model, then, in `subImageStore`,
`setModelImage` copies the raw start model over it, so the prediction uses
apparent units.

Two calls on `refim_oneshiftpoint.mosaic.ms` with `gridder='mosaic',
specmode='cube', imsize=256, cell='10.0arcsec', spw='0', phasecenter=0, gain=0.2,
pblimit=0.1`, the first with `niter=20`, the second continuing with
`niter=10, startmodel=<first>.model`:

| Peak residual | CASA 6.7.6.14 | casa-rs |
|---|---|---|
| The first call's last | 0.0139643 | 0.0139643 |
| The second call's first | 0.0196765 | 0.0139643 |
| The second call's first, the same two calls as MFS | 0.0139643 | 0.0139643 |

A run that continues from its own model should start from the residual it ended
with. CASA's cube doesn't: the gap, 0.0057, is about the 1.1 Jy component times
`1/PB - 1` at its pixel, where the PB is 0.9947. casa-rs divides the model, as
CASA's MFS does. `tools/casa-compat/tclean_summary_matrix.py --case
mosaic-seed-cube --case mosaic-seed-cube-no-cut` shows it, and those two cases
differ for this reason.

## Automatic-mask convolution requires square pixels in CASA

- Status: CASA 6.7.6.14 limitation; casa-rs keeps supporting rectangular pixels (#1140)
- Affected code: `SDMaskHandler::autoMaskByMultiThreshold` and
  `Image2DConvolver::convolve`

With `usemask='auto-multithresh'`, `imsize=64`, `cell=['8arcsec',
'16arcsec']`, a residual with a 5-by-5-pixel island and a stored 72-arcsec
circular beam, CASA fails when it reaches convolution: “Pixels must be square,
please regrid your image so that they are.” `Image2DConvolver::convolve` checks
the two direction increments and throws before it convolves. casa-rs keeps its
existing rectangular-cell support: pruning divides the beam solid angle by the
product of the two pixel increments, and smoothing evaluates the Gaussian at
both angular pixel offsets. The T1 restart law
`tclean_automatic_restart_prefers_the_residual_beam` checks the resulting mask;
`rectangular_pixel_smoothing_uses_both_cell_sizes` checks a rotated Gaussian.
The CASA failure was observed directly; there is no CASA mask to compare.

## CASA misreads big-endian integer quantity arrays

- Status: CASA bug; casa-rs does not follow it (#1183).
- Evidence: `tools/casa-compat/quantity_record_endian_oracle.py`, CASA 6.7.6.14 on a little-endian Mac.

A quantity record containing `np.array([1], dtype=">i4")` returns 16777216 m in CASA; the native-endian array returns 1 m. Big-endian 16-bit arrays return 256 m and 64-bit arrays return 0 m after integer narrowing. Signed and unsigned integer arrays show the same byte-order corruption, and arithmetic uses the corrupted values. casa-rs reads the numerical array value and returns 1 m for each. It still applies CASA's signed 32-bit narrowing to that value.

## CASA drops NumPy scalars from mixed quantity-record sequences

- Status: CASA loses input values; casa-rs rejects the record (#1170).
- Owner decision: Correct CASA data loss under the standing rule in `AGENTS.md`.
- Evidence: `tools/casa-compat/quantity_record_sequence_edges_oracle.py` and its CASA 6.7.6.14 fixture.

For `{"unit": "m", "value": [1, np.uint64(2)]}`, CASA returns a scalar 1 m.
For `[1.5, np.uint32(2), 3.5]`, it returns the vector `[1.5, 3.5]`.
A NumPy boolean in a mixed sequence is dropped the same way. The Python
binding leaves these scalar types out as it constructs its variant. casa-rs
raises the malformed-quantity-record error for those sequences, matching
CASA's existing error for a sequence containing only those scalar types.
Callers see an error before computing on a shortened quantity. Unsigned
NumPy arrays retain their existing integer-array behavior.

When a sequence mixes Python booleans and numbers, CASA also drops
`np.timedelta64` and `np.longlong` values. casa-rs refuses these mixed records
as well, so a timedelta's storage unit cannot turn it into a measurement.

## CASA masks quantity-record integer overflow with a wrapper error

- Status: The CASA Python wrapper returns with a pending exception; casa-rs reports the underlying overflow (#1170).
- Evidence: `tools/casa-compat/quantity_record_sequence_edges_oracle.py` and its CASA 6.7.6.14 fixture.

Native Python integers outside the signed 64-bit range, such as `2**63` or
`[2**63]` in a quantity record's `value`, cause CASA's Python conversion to
return a result with a pending `OverflowError`. CPython reports a
`SystemError` with the overflow as its cause. casa-rs reports
`OverflowError` directly so callers can handle the range failure. In-range
native integers still narrow to the same signed 32-bit value as CASA,
including the singleton list, tuple, and rectangular nested forms.
Mixed boolean/floating sequences also report overflow before promoting a
native integer outside that range to a floating value.

## An empty floating epoch vector can terminate CASA

In CASA 6.7.6.14, a `float64` NumPy array of shape `(0,)` or `(1, 0)`
inside the `m0.value` field of an epoch record can terminate the process
during `coordsys.setepoch`. casa-rs returns `False` and preserves the
current observation date (#1626).

CASA can also misread a byte-swapped `float64` epoch vector. For example,
a one-element vector containing `20.0` days can be stored as a subnormal
value. casa-rs converts the byte order and stores `20.0` days.

## CASA discards the values of bare complex quantity arrays

- Status: CASA silently loses input values; casa-rs raises an error (#1170).
- Evidence: `tools/casa-compat/quantity_record_complex_array_oracle.py`, CASA 6.7.6-14 on the Mac mini.

`qa.quantity(np.array([1+2j]))` returns a dimensionless zero in CASA; the
same happens for zero-dimensional and multidimensional complex64 and
complex128 arrays. A complex number cannot be converted to a real quantity
without losing information, so casa-rs raises `Wrong QuantumHolder to convert
asQuantumDouble` instead. Complex arrays used as ordinary record data retain
their values and shape.

## CASA discards bare NumPy complex64 quantity values

- Status: CASA silently loses input values; casa-rs raises an error (#1170).
- Evidence: `tools/casa-compat/quantity_bare_complex_scalar_oracle.py`, CASA 6.7.6-14 on the Mac mini.

`qa.quantity(np.complex64(1+2j))` returns a dimensionless zero in CASA,
while an equivalent Python complex or NumPy complex128 value raises an error.
CASA also treats the complex64 value as zero in other quantity operations.
casa-rs preserves both parts and raises `Wrong QuantumHolder to convert
asQuantumDouble` rather than silently discarding them.

## CASA compares some bare NumPy scalars as zero

With CASA 6.7.6-14, CPython 3.12 and NumPy 2.5.5 on Linux x86-64,
`qa.gt(np.uint32(2), 1.0)` returns false and
`qa.eq(np.uint32(2), 0.0)` returns true. The same loss occurs with
unsigned 8-, 16- and 64-bit scalars, `np.bool_(True)` and
`np.longdouble(2)` (16-byte storage here). Swapping the operands in
the equality check still treats the scalar as zero. Python integers
and `np.int32(2)` preserve their values.

Silently substituting zero reverses threshold decisions. For bare real
scalars, casa-rs compares the numeric value converted to double, so
the two calls above return true and false, respectively. The examples
use exactly representable values. Quantity records and arrays have
separate conversion rules. See `test_comparison_preserves_bare_numpy_scalars`
in `frontends/casars-python/python/tests/test_quanta_relational.py`.

## A non-frequency component unit corrupts CASA's spectrum

- Status: CASA changes the spectrum before raising and later aborts; casa-rs refuses the unit without changing the spectrum (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/casa-compat/componentlist_convertfrequnit_oracle.py` and `tools/casa-compat/componentlist_setfreq_oracle.py`, CASA 6.7.6-14 on the Mac mini, with failing cases isolated and core dumps disabled.

After adding a component with frequency `1.4GHz`,
`cl.convertfrequnit(0, 'm')` raises a `RuntimeError` in CASA, but it has
already installed the incompatible unit. A subsequent `cl.getspectrum(0)`
also raises, and closing the component list aborts the process. casa-rs
checks the unit first, raises a catchable error and leaves the frequency,
its record unit and the component list unchanged.

`cl.setfreq(0, 1, 'm')` also changes the spectrum before raising; the next
read raises and closing aborts. casa-rs rejects this unit before changing
either the reference frequency or its record unit.

The same failure occurs if a stored spectrum uses `MHz` and a later
`qa.define('Hz', '1m')` makes the current frequency definition incompatible.
casa-rs uses coherent Hz for the stored physical frequency in that case,
retaining a readable record and allowing an attached table to be saved.

## Component flux conversion can relabel incompatible units or crash

- Status: CASA silently changes the dimensions of a flux and crashes on an empty list; casa-rs refuses both without changing components (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/casa-compat/componentlist_convertfluxunit_oracle.py`, CASA 6.7.6-14 on the Mac mini; the empty-list call runs in an isolated process with core dumps disabled.

A component-list table may hold a flux in `Jy.km/s`. Given such a component,
CASA's `cl.convertfluxunit(-1, 'mJy')` reports success, scales the flux by
unit factors and labels it `mJy`, despite the incompatible dimensions. It
also modifies earlier components when the incompatible one is later in the
list. casa-rs checks every selected source before changing any component and
raises a catchable error if one does not conform. On an empty list, CASA's
`cl.convertfluxunit(-1, 'mJy')` terminates with SIGSEGV; casa-rs raises a
catchable error. A target with dimensions unlike Jy still returns `False`, as
CASA does, before it examines the indices.

## Component removal can lose data or crash

- Status: CASA loses a component on duplicate indices and crashes on an empty list; casa-rs preserves values and reports a catchable error (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/casa-compat/componentlist_removal_oracle.py`, CASA 6.7.6-14 on the Mac mini; empty-list calls run in isolated processes with core dumps disabled.

With four components labeled `0`, `1`, `2`, `3`, CASA's
`cl.remove([1, 1])` leaves `0`, `3`; `cl.recover()` appends two copies of
`1`, so component `2` is lost. casa-rs treats repeated indices as one:
it leaves `0`, `2`, `3` and recovers `1` once. On an empty list, CASA's
`cl.remove()` and `cl.remove([-1])` both terminate the process with SIGSEGV;
casa-rs raises a catchable `RuntimeError` without changing the list.

## CASA accepts component labels it cannot return

- Status: CASA accepts an unreadable label; casa-rs rejects the input and preserves the previous label (#1053).
- Owner decision: Correct CASA data corruption as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/casa-compat/componentlist_setlabel_oracle.py`, CASA 6.7.6-14 on the Mac mini.

After adding a component, `cl.setlabel(0, b'\xff')` returns `True` in CASA,
but `cl.getlabel(0)` then raises `UnicodeDecodeError`: the previous readable
label has been replaced by bytes the Python binding cannot return. casa-rs
raises `UnicodeDecodeError` before changing the label. Valid UTF-8 byte strings
and text are accepted, and both implementations stop at the first NUL byte.

## Cyclic component-list type checks crash CASA

- Status: CASA crashes; casa-rs returns the placeholder result (#1053).
- Owner decision: Correct CASA crashes as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_iscomponentlist_oracle.py`, CASA 6.7.6-14 on the Mac mini, in an isolated process with core dumps disabled.

Passing a list that contains itself to `componentlist.iscomponentlist`
terminates CASA's Python process with a segmentation fault before the
placeholder can return. The method otherwise logs a warning and returns
`False`. casa-rs detects cycles while inspecting the ignored argument and
returns that same placeholder value without crashing.

The same cyclic argument also crashes CASA's `componentlist.sample`
placeholder. `tools/casa-compat/componentlist_sample_oracle.py` records the
isolated crash. casa-rs returns the placeholder's empty float array instead.

## `componentlist.replace` crashes while converting ignored arguments

- Status: CASA crashes; casa-rs handles the inputs safely (#1053).
- Owner decision: Correct CASA crashes as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_replace_crashes_oracle.py` and `frontends/casars-python/python/tests/data/casa_componentlist_replace_crashes.json`, CASA 6.7.6-14 on the Mac mini, with isolated processes and core dumps disabled.

`cl.replace(0, record)` with a record containing itself, a cyclic list of
`whichones`, and scalar NaN or infinity as `whichones` each terminate CASA's
Python process with signal 11 before the placeholder can return. The method
otherwise warns and returns `False`. casa-rs detects record cycles and returns
the placeholder result; for cyclic or non-finite index arguments it raises a
catchable `ValueError`, as for component selection (#1176). No component is
changed.

`componentlist.asciitocomponentlist('a', 'b', direction=record)` likewise
crashes while converting a self-referential record, even though CASA's
placeholder ignores that record. `tools/simulation/componentlist_ascii_oracle.py`
records the crash in an isolated process. casa-rs returns the placeholder's
zero and warning without reading a file or changing the list.

## Invalid component direction frames use an uninitialized reference

- Status: CASA uses an uninitialized frame after a parse failure; casa-rs rejects it before mutation (#1053).
- Owner decision: Correct CASA crashes and corruption as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_setrefdirframe_invalid_oracle.py` and `frontends/casars-python/python/tests/data/casa_componentlist_setrefdirframe_invalid.json`, CASA 6.7.6-14 on the Mac mini.

`componentlist.setrefdirframe(0, "bad")` logs that the direction frame was
not changed, but the C++ code continues with `newFrame` uninitialized after
`MDirection::getType` fails. On the tested CASA build, four invalid names and
an invalid byte string each raise an `MDirection` assertion and leave the
direction unchanged; an uninitialized value can behave differently in another
build. casa-rs logs the
parse failure and raises a predictable `RuntimeError` before changing the
component. The error text differs from the observed CASA assertion.

## AW projection chooses frequency cells from averaged channel widths

- Status: CASA 6.7.6.14 divergence; casa-rs uses the actual channel frequency (#1121).
- Affected code: `MSSelection::getChanFreqList`, `CFBuffer::initMaps` and
  `AWVisResampler`.

CASA constructs its per-channel AW convolution-cell map from the first
selected channel frequency and the average channel width, rather than each
selected channel's `CHAN_FREQ`. For irregular channel centres this can pick a
cell on the other side of a frequency boundary. In a controlled three-channel
VLA fixture with centres 1349.88, 1350.01 and 1350.15 MHz, widths of 100 kHz,
and cache cells at 1200 and 1500 MHz, CASA maps the second channel using
1349.98 MHz. That selects the 1200 MHz cell even though its actual 1350.01 MHz
centre is closer to the 1500 MHz cell.

A CASA control using 125 kHz widths maps that channel to the latter cell. Its
start was adjusted to keep the output coordinates identical; the visibilities,
weights, flags, selected channels and output grid were otherwise the same.
The two CASA results differ by 0.104 normalized RMS in the PSF and 0.158 in the
primary beam. On that control, casa-rs agrees with CASA on all compared
products, masks and metadata, with worst normalized RMS 5.50e-7. The width
metadata really differs between the controls; the comparison isolates the
cell-selection effect on this natural-weighted fixture rather than asserting
that channel widths are generally interchangeable. The per-row frame conversion
can itself move a channel across a cell boundary, so casa-rs recovers the stored
channel frequency for AW cell selection while retaining the converted frequency
for UV placement. Rounding near an exact cell tie remains permitted.


## AW cube interpolation restores the native channel map

- Status: verified CASA 6.7.6.14 bug ([#1121](https://github.com/bglenden/casa-rs/issues/1121#issuecomment-6698483927)).
- Affected code: `FTMachine::interpolateFrequencyTogrid`,
  `AWProjectFT::put` and `setupVBStore`, and `AWVisResampler::DataToGridImpl_p`
  in `synthesis/TransformMachines2`.

`AWProjectFT::put` calls `matchChannel` again after interpolating the data,
weights and flags. The second call restores the map for native channels.
`setupVBStore` supplies native reporting frequencies. The AW loop uses the
length of the interpolated flag axis to index both native vectors.

On `refim_point_linRL.ms` with `start=1, width=1, nchan=2` and linear
interpolation, a trace of CASA's running sampler showed two interpolated
entries and the native map `[-2, 0, 1]`. Only ordinals 0 and 1 were visited.
Plane 1 had zero sum weight. CASA's standard gridder populated both planes
on the same input. With `start=0, width=2, nchan=2`, the trace instead showed
four entries. The AW loop reached ordinal 3 with positive weight and used
the CF selection path even though the map and frequency vectors had length 3.

casa-rs keeps each interpolated sample's output plane and frequency together
through gridding and convolution-cell selection. This is the mapping used by
the shared spectral resampler.

For converted TOPO-to-LSRK sampling, the offset and width-two comparisons
use the executing standard CASA gridder's interpolated samples. Putting
the captured samples on a copy of the measurement set reproduces the
standard linear products. CASA AW nearest then grids those samples with
the original channel count and convolution cache. In the width-two
control, the channel-width metadata is set so CASA selects the cell for
the actual sample frequency, accounting for its averaged-width CF lookup
described above. Both comparisons retain the image grid and check the
output masks and predictions.

For BARY input and a TOPO image, the release AW gridder can segfault in
`AWVisResampler::DataToGridImpl_p`. A trace of the three-channel
`refim_point_linRL.ms` fixture with its test copy tagged BARY shows five
interpolation frequencies before the native AW map is restored. The standard
gridder visits the same five frequencies without the stale native map. Across
14 buffers it flags all but the middle sample. Materializing those samples
reproduces the standard products. CASA AW nearest on those samples and the
original cache agrees with casa-rs AW linear on products and masks. Both
clean runs report three iterations, four major cycles and stop code 1.
The saved MODEL_DATA agrees within 7.6e-7 normalized RMS.

For Briggs and uniform weighting on the same BARY-to-TOPO axis, the
control also captures the density-weighted samples at CASA's weight
interpolation call. The PSF and residual passes give identical weights.
The materialized data reproduce the standard products within 1.64e-4
normalized RMS. Natural-weighted CASA AW nearest on the materialized
weights reproduces the weighted casa-rs AW products within 8.1e-7,
with identical masks and iteration counts. The saved MODEL_DATA
agrees within 7.6e-7 normalized RMS.

The stale map also affects cubic AW cubes. On six buffers of
`refim_point_withline.ms` using LSRK channel frequencies, the release
AW gridder drops planes on aligned and half-channel-offset axes. With
eight selected channels on an aligned grid it can segfault. Capturing
the standard CASA gridder's cubic samples reproduces its dirty
products exactly when the samples are put on a nearest-neighbor grid.
CASA AW nearest on those samples and the original cache reproduces
the native AW dirty products and beam fits. For the offset clean,
the control cubic-interpolates the CASA AW model back to the stored
channels, subtracts it before standard CASA's cubic interpolation,
grids the resulting samples with CASA AW nearest and restores with
CASA. The dirty and final clean products agree within 9e-7 normalized
RMS, the masks and controller counts agree exactly, and MODEL_DATA
agrees within 1.03e-6 normalized RMS. The independent prediction
uses the exact requested 1.275 GHz start and 50 MHz spacing to apply
the strict halo bounds. The 1.65 GHz stored channel equals the lower
bound of the upper halo and remains excluded. CASA's image coordinate
evaluates that boundary one floating-point step lower, which can
admit the equality case.

For native-LSRK cubic cubes with Briggs and uniform weighting, CASA's
standard gridder applies the per-channel density weights by nearest
neighbor while interpolating the data cubically. Capturing both gives
identical standard dirty products when replayed with the weights in
`WEIGHT_SPECTRUM`. CASA AW nearest applies those captured weights
once, with the original cache. The clean comparison again predicts on
stored channels before residual resampling. The two dirty and clean
pairs agree with casa-rs on their masks, beams, controller counts and
MODEL_DATA.

For TOPO input to the same LSRK cubic cube, the measured input spacing
after conversion is slightly smaller than the 50 MHz image spacing.
CASA GridFT builds ten fine-grid samples for the eight image channels.
The control keeps the ten samples on the materialized MeasurementSet
and assigns them to the original eight-channel output axis. This
reproduces all standard dirty products exactly for natural, Briggs
and uniform weighting. The clean control evaluates predictions at
each buffer's converted frequencies before sampling the residuals.

For LSRK input into a tracked BARY cubic cube, CASA's
`BriggsCubeWeightor::getWeightUniform` narrows the visibility buffer's
reporting LSRK frequency divided by c to Float before forming the
density coordinates. Applying the equivalent BARY frequency and scaled
baseline before narrowing moved one sample from v = 619.5 to v =
619.49994. The adjacent cells gave uniform weights of 1/6 and 1/4.
The AW catalog route now undoes the wavelength rescaling for this lookup.
The Briggs and uniform controls each agree across 17 dirty and clean
products and 48 fitted beams. The worst normalized RMS is 9.38e-7
for products and 1.11e-6 for MODEL_DATA (#1121).

With native TOPO rows and a natural-weighted tracked TOPO cubic image,
CASA converts each visibility buffer to LSRK. At 50 MHz spacing the first
buffer's interpolation includes two lower halo frequencies outside the
eight image planes. The later buffers interpolate directly on the eight
centres. Replaying the in-image samples on their LSRK grid through
CASA AW nearest with the original cache gives the same dirty and clean
products as casa-rs. The 17 products and 48 beams agree, the masks
and controller counts match exactly, and the largest product and
MODEL_DATA normalized RMS are 9.16e-7 and 9.41e-7 (#1121).

In the Briggs and uniform variants of this TOPO cube, the density lookup
takes the nearest native weight in LSRK. CASA's unit conversion and
per-hop Doppler arithmetic place plane 5 of the first buffer one Float64
step above the midpoint. The upper channel changes 55 uniform weights
and the resulting PSF. Retaining the LSRK interpolation grid and applying
the per-hop conversion to the native centres reproduces the CASA weights.
When the image and native channel widths coincide, the spacing of the
first two selected native channels determines whether CASA uses a finer
grid or converts each reporting centre directly. The density grid moves
the reporting reference pixel before evaluating its first spacing. Its
lookup converts each LSRK channel back to the reporting frame before
rounding the pixel. A tuned model-column run can select different first
channels, so the clean control uses the tuned CASA iterator. The three
weighted dirty and clean pairs agree across 51 products and 132 beams
with exact masks and controller counts. The largest normalized RMS is
8.80e-7 for products and 8.98e-7 for MODEL_DATA (#1121).

For TOPO input on a tracked BARY axis, CASA refuses a 50 MHz output
width because the selected native width converts to 50.0024 MHz. At
50.01 MHz, all six buffers have two cubic halo samples before the
eight in-band LSRK frequencies. CASA AW nearest with those in-band
samples and the original cache reproduces the dirty and clean
natural-weighted products. The reported BARY WCS comes from direct
CASA, and the clean control predicts on the original channels before
resampling the residual. All 17 products and 48 beam comparisons pass,
with exact masks and controller counts. Maximum normalized RMS is
9.72e-7 for products and 9.26e-7 for MODEL_DATA (#1121). Briggs and
uniform on that grid use the captured CASA density weights. All 34
weighted products and 96 beams pass, with exact masks and controller
counts and maxima of 9.00e-7 product NRMS and 1.23e-6 MODEL_DATA NRMS.

For BARY input on a tracked TOPO axis, each of the six buffers has the
same native LSRK frequencies. On the eight-plane, 50.01 MHz grid, the
two lower cubic halo samples are outside the image. The same-cache
CASA AW control uses the eight in-band frequencies. The three
weightings pass all 51 dirty and clean products and 144 beams, with
exact masks and controller counts. Maximum product normalized RMS is
9.32e-7 and MODEL_DATA normalized RMS is 1.32e-6 (#1121).

The BARY-to-tracked-BARY cubic case uses the same BARY data and
50.01 MHz width. Each buffer again places eight LSRK samples inside the
image after two lower halo samples. The matching-cache AW replay agrees
for natural, Briggs and uniform weighting across 51 products and 144
beams, with exact masks and controller counts. The largest normalized
RMS values are 9.62e-7 for products and 1.08e-6 for MODEL_DATA (#1121).

## AW pointing can read an uninitialized frame on an ephemeris field

CASA 6.7.6.14's `PointingOffsets` owns a default-constructed
`VisBufferUtil`. With `usepointing=False`, its first field direction
lookup falls through to `getEphemBasedPhaseDir`. That function resets
the epoch on the empty frame, raising `Attempt to reset non-existent frame
member Epoch`. Initializing only the epoch exposes a missing observatory
position. A local comparison control initializes both from the epoch
already passed to the call and the VLA observatory used by the normal
buffer-based constructor. The remaining CASA imaging code is unchanged.

On the three-channel VLA AW fixture with an attached test ephemeris,
`specmode='cubesource', interpolation='nearest'` maps channels with the
source-shifted frequencies from `FTMachine::matchChannel`. The executing
`AWProjectFT::setupVBStore` supplies the stored 1.5 and 2 GHz frequencies
to the UVW and phase calculation. casa-rs follows both rules. The dirty
and clean pairs with the frame-initialized CASA control agree on all
17 products, masks and clean counts, with maximum product normalized RMS
6.16e-7 and saved MODEL_DATA normalized RMS 5.09e-7. The unscaled native
comparison had PSF normalized RMS 2.24e-3.

For linear interpolation on this fixture, CASA shifts the input channel
centres and widths before regridding. A frequency-valued start and width
already describe the REST grid. The 500 MHz width is below CASA's
converted 500.028 MHz minimum. At 500.1 MHz, direct CASA reports the
requested 1.30 GHz start and 500.1 MHz spacing. Its AW resampler
restores the native channel map after interpolation, which associates
in-band values with the wrong native ordinals. The unmodified AW path
with the frame initialized gives PSF NRMS 0.844 against the shared
resampler's output.

The comparison takes the two in-band samples from CASA GridFT, replays
them with the original AW cache and preserves the wavelength products
at each epoch. The clean control predicts on the stored channels,
resamples the native residual, and restores with CASA. All 17 products
and 12 beams agree with exact masks and controller counts. Maximum
product normalized RMS is 3.29e-7 and MODEL_DATA is 3.54e-7 (#1121).

The same native-ordinal problem affects an eight-plane REST cube with
cubic interpolation. The 20-channel VLA fixture selects channels 3–14
and asks for a 1.275 GHz start and 50.01 MHz spacing. The frame-initialized
CASA AW run differs by 0.191 in PSF normalized RMS and 0.549 in residual
normalized RMS. The CASA GridFT capture and wavelength-preserving
same-cache replay agree on all 17 dirty and cleaned products and 48 beams.
Masks and controller counts match exactly. Maximum product normalized
RMS is 4.30e-5 and stored-channel MODEL_DATA is 1.82e-6 (#1121).

For Briggs and uniform weighting of this moving-source AW cube,
`BriggsCubeWeightor` accumulates its density through GridFT at the
rotated baselines and REST wavelengths. Its lookup maps the native
channel to a REST plane and uses the stored baseline and frequency for
the density cell. CASA pads this one-field selection by one plane on
each side. Applying the imaging AW wavelength scale to the density grid
would move its samples to different cells. The native path keeps the
density grid and lookup coordinates of this CASA mode. CASA's captured
weights and original cache give 34 passing dirty and clean products,
96 beam checks, exact masks and controller counts, maximum product
normalized RMS 9.09e-7, and MODEL_DATA below 1.81e-6 (#1121).

## Offset data-frame AW cubes reuse the native channel map

With `specmode='cubedata'`, CASA publishes the native spectral grid as
`Undefined` and leaves frequencies unconverted. The aligned natural
nearest control agrees directly. On the 20-channel TOPO fixture with
`spw='0:3~14', start='1.275GHz', width='50MHz', nchan=8`, raw CASA AW
uses native ordinals after interpolation. Its PSF normalized RMS is
0.557 for both linear and cubic. Capturing CASA GridFT's interpolated
samples and replaying them through the matching AW cache preserves
their frequencies and plane assignment.

The CASA quantity conversion divides by the unit-scale ratio, so the
first centre is 1274999999.9999998 Hz. Rounding it to 1275000000 Hz moves
the strict prediction halo boundary onto the 1.65 GHz stored channel
and incorrectly excludes that channel. The exact conversion matches
CASA without expanding the halo. Together the aligned nearest and
offset linear/cubic comparisons pass 51 products and 132 beams, exact
masks and controller counts, maximum product normalized RMS 9.67e-7
and MODEL_DATA below 1.73e-6 (#1121).

## CASA discards zero-dimensional floating quantity-record values

- Status: CASA silently loses input values; casa-rs preserves them (#1170).
- Owner decision: Correct CASA data corruption as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/casa-compat/quantity_record_zero_dim_oracle.py`, CASA 6.7.6-14 on the Mac mini.

For `qa.quantity({'value': np.array(1.25, dtype='float64'), 'unit': 'm'})`,
CASA returns a one-element array containing `0.0 m`. `qa.convert` likewise
converts zero. CASA handles the same array correctly when passed without a
record. casa-rs preserves `1.25 m` and converts it to `125 cm`, using the
same one-element output shape. Its `getunit`, `getvalue` and scalar arithmetic
still report CASA's wrong-holder error for the record.

## Unsafe component reference-direction inputs

- Status: CASA crashes or corrupts component directions; casa-rs rejects the inputs before mutation (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_setrefdir_oracle.py`, `tools/simulation/componentlist_setrefdir_crashes_oracle.py`, and their recorded CASA 6.7.6-14 fixtures. Crash cases run in isolated processes with core dumps disabled.

On an empty list, `cl.setrefdir(-1, '1rad', '0.5rad')` terminates CASA with
SIGSEGV, as does a cyclic quantity record. A non-finite coordinate returns
`True` but replaces the direction with NaN. Passing `None` or an integer too
large for the binding as the component index raises `SystemError` only after
changing every component's direction. casa-rs rejects these inputs without
changing any components, and reports the crashes as catchable errors.

## Component-list concatenation copies the wrong components

- Status: CASA copies unintended rows; casa-rs copies the requested rows (#1053).
- Owner decision: Correct CASA data loss and contradictions of evident intent as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_concatenate_oracle.py` and `frontends/casars-python/python/tests/data/casa_componentlist_concatenate.json`, CASA 6.7.6-14 on the Mac mini.

For a source list labeled `source0`, `source1`, `source2`, CASA's
`concatenate(source, [2, 0])` appends `source0`, `source1`; the source loop
checks each requested index but copies the component at the index's position
in the request. Duplicated or reordered requests can therefore silently
replace the components the user asked for. casa-rs appends `source2`,
`source0`. A request longer than the source list can also raise an assertion
after appending some wrong rows; casa-rs appends every valid requested row.
CASA also appends components before raising `SystemError` when
the index-vector conversion leaves a Python exception pending (for example
`which=None`); casa-rs reports the error without modifying the destination.

## Unsafe component flux-polarisation conversion

- Status: CASA crashes on an empty list and mutates values before reporting failed index conversion; casa-rs rejects both inputs without mutation (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_convertfluxpol_oracle.py` and its CASA 6.7.6-14 fixture; the crash probe runs in an isolated process with core dumps disabled.

`cl.convertfluxpol(-1, 'Linear')` on an empty list terminates CASA with
SIGSEGV. With components present, passing `None` or an integer too large for
the Python binding as the index raises `SystemError` after changing every
component's flux representation. casa-rs raises catchable errors and leaves
all component values unchanged.

## Unsafe component flux updates

- Status: CASA aborts, crashes, or loses input values; casa-rs preserves the input or rejects it before mutation (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_setflux_oracle.py` and its CASA 6.7.6-14 fixture. Crash cases run in isolated processes with core dumps disabled.

For a component, `cl.setflux(0, 2, error=0.2)` aborts CASA because its
four-element error vector is assigned a one-element array. casa-rs stores
`[0.2, 0, 0, 0]`, preserving the supplied error. On an empty list,
`cl.setflux(-1, 2)` terminates CASA with SIGSEGV. An index of `None` or an
integer too large for the binding causes CASA to change every component and
then raise `SystemError`; casa-rs reports a catchable error without mutation.

CASA accepts complex flux values and four-element errors, silently discarding
the imaginary parts; casa-rs rejects nonzero imaginary parts before mutation,
because the Stokes record interface cannot return them. CASA also accepts NaN
and infinity, and narrows a finite `1e200` to infinity when it temporarily
stores the flux in single precision. casa-rs rejects non-finite inputs and
retains finite double-precision values, consistent with the existing
`addcomponent` precision decision above.

## Component shape changes discard direction errors

- Status: CASA loses direction errors and can modify a component before reporting an argument error; casa-rs preserves them (#1053).
- Owner decision: Correct CASA data corruption as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_setshape_oracle.py` and its CASA 6.7.6-14 fixture.

Given a component with nonzero direction errors, `setshape(0, ...)` copies
only its direction and replaces both errors with zero. casa-rs preserves the
original direction and both errors when changing the shape. Passing
`optionalparms=None` can also update the shape before CASA raises
`SystemError`; casa-rs reports the error without changing the component.
Passing a cyclic `optionalparms` list terminates CASA with SIGSEGV; casa-rs
rejects the cycle before changing the component.
CASA accepts NaN as a Gaussian position angle or shape error and writes NaN;
casa-rs rejects a non-finite shape or error before mutation.

## `image.toworld` and `image.topixel` abort on a multidimensional numeric record

Attach a 4 by 4 float image, then call either method with
`{"numeric": np.array([[1., 2.], [3., 4.]])}`. CASA 6.7.6.14 terminates
with SIGABRT and `Vector<T>: ndim of other array > 1`. The casa-rs tool
raises `RuntimeError` because the numeric field must be one-dimensional.
The direct array form of a pixel position still accepts CASA's flattened
input.

## `image.topixel` can write outside the world vector for a sliced direction measure

Create a CASA image with shape `[1, 8, 6]`, call `child = ia.subimage(dropdeg=True)`,
then call `child.topixel(child.toworld([2, 1], "m"))`. CASA 6.7.6.14 aborts with
`free(): invalid pointer` after assigning the removed longitude through a
negative world-axis index. casa-rs uses the surviving declination and spectral
measure and returns `[2, 1]`, consistent with the numeric, quantity, and
string encodings of the same position.

## CASA uses mass times length for photon momentum

In CASA 6.7.6.14, set `f = qa.constants("HI")` and
`q = qa.convertfreq(f, "kg.m")`. The result is `3.1394104490675e-33 kg.m`.
`qa.checkfreq(q)` returns true and `me.frequency("LSRK", q)` recovers
`1420405751.786 Hz`.

Photon momentum is `h * f / c`. Set `e = qa.convertfreq(f, "J")` and
`p = qa.convert(qa.div(e, qa.constants("c")), "kg.m/s")`. This gives
the same number in `kg.m/s`. Yet `qa.checkfreq(p)` returns false,
`me.frequency("LSRK", p)` returns an empty record, and `qa.convertfreq`
rejects `kg.m/s` as either input or output.

casa-rs preserves the CASA unit check for compatibility. To convert physical
photon momentum to frequency, multiply by the speed of light and pass the
resulting energy in joules to `qa.convertfreq`.

## Measures spectral conversions reject or truncate valid vectors

CASA 6.7.6.14 `me.tofrequency` and `me.toradialvelocity` return only the
first result for a Doppler record whose `m0` contains two velocity values.
`me.torestfrequency` likewise drops values when either input is a vector.
Both elements convert successfully in separate scalar calls. This silently
loses requested scientific results; the C++ helpers contain element loops,
which also show the intended vector behavior.

With no explicit frame, `me.todoppler('BETA', frequency, '1.42GHz')` rejects
a BARY frequency vector `[1.3e9, 2.6e9] Hz` with `No MeasFrame direction
specified for conversion of Frequency`. The same scalar inputs return
valid Doppler values without a frame. This algebraic conversion does not
need a direction; the vector path introduces a frame-dependent conversion.

casa-rs preserves every input element and broadcasts a scalar against a
vector. Its expected values come from independent CASA scalar calls for
each element, including the approaching source at 2.6 GHz. Original CASA
vector outputs and failures remain in the fixture alongside those controls.
Input offsets follow each helper's semantics: `todoppler` reads the raw
frequency/velocity, while conversions from Doppler resolve its reference
offset. The correction follows the standing rule to correct scientific
data loss and behavior that contradicts CASA's evident intent (#1252).

Evidence: `tools/simulation/measures_spectral_oracle.py`,
`frontends/casars-python/python/tests/data/casa_measures_spectral.json`, and
`test_measures_spectral.py` (the `scalar_controls` cases).

### Cyclic spectral arguments terminate the process

CASA 6.7.6.14 terminates with SIGSEGV for a cyclic dictionary or list passed
to `me.doppler(v0=...)`, and for a cyclic record passed to `me.todoppler`.
The first native spectral candidate exposed the same recursion failure in
shared Python value capture. casa-rs now bounds recursive record and sequence
capture at 128 levels and raises `ValueError` naming #1252. Capture state is
restored on failure, so repeated failures and a subsequent valid call work.
The isolated subprocess regressions run with core files disabled.

## Measures geometry constructors lose values and mislabel units

CASA 6.7.6.14 `baseline` and `uvw` accept three metre quantities as
Cartesian coordinates or longitude, latitude and length as spherical
coordinates. Passing the length first, for example
`baseline('ITRF', '3m', '10deg', '20deg')`, causes the binding to reorder
the quantities into an invalid sequence and return a zero baseline.
The angle-first form produces the intended 3 m vector. casa-rs accepts
either order and refuses incompatible dimensions such as three Hz values,
which CASA likewise turns into a zero vector. CASA's quantity conformance
check and angle-first records supply the independent controls.

For `uvw('ITRF', '1m', '2m', '3m', off)` with a valid UVW offset, CASA's
constructor drops the offset, although `measure(absolute, 'ITRF', off)`
computes and returns the correct relative value and reference origin.
casa-rs gives the constructor the same behavior as the generic
conversion. The fixture retains both CASA results.

CASA's spherical `earthmagnetic('ITRF','3nT','10deg','20deg')`
constructor stores a vector of magnitude 3e-9 with units labelled nT.
casa-rs returns the magnitude 3 in nT, checked against CASA's quantity
conversions and an explicit Cartesian magnetic record. CASA also emits
metres as the unit for magnetic `addxvalue` outputs. casa-rs returns those
magnetic components in nT.

## Failed measures geometry calls can expose earlier outputs

After a successful `touvw` or `expand` call, CASA 6.7.6.14 can return
an empty primary record alongside auxiliary coordinates and rates from
an earlier call, even on a fresh tool. casa-rs returns empty records for
all outputs on failure, preserving the tuple layout. For non-geometric
records such as `earthmagnetic`, CASA's `expand` can temporarily change
the type to UVW and return zero coordinates in metres labelled with the
original type. casa-rs refuses the incompatible input.

The inputs, raw outputs and independent controls are in
`tools/simulation/measures_geometry_oracle.py` and
`frontends/casars-python/python/tests/data/casa_measures_geometry.json`.
These corrections follow the standing rule on data loss, unit corruption,
and behavior contradicting evident intent (#1252).

## Magnetic reference changes can corrupt field strength

With a frame of 2020-01-01 UTC at ALMA, CASA 6.7.6.14 converts the
Cartesian field `[10000, 20000, 30000]` nT from B1950 to APP with a
magnitude of 22289.454 nT, down from 37416.574 nT. Supplying that same
Cartesian field in APP and requesting B1950 produces three NaNs.
In `MCEarthMagnetic` the direct FK4 E-term correction can act on an
unnormalized magnetic vector, and `MVEarthMagnetic::adjust()` leaves the
norm unchanged during corrections. The same normalization omission is
visible in diurnal aberration: converting this field from J2000 to ITRF
increases its magnitude by 0.009120 nT. An IGRF output uses the ITRF
coordinates and inherits the same error.

Casa-rs applies the casacore direction corrections to a unit vector,
then restores the input field strength. The geometry fixture retains
the raw CASA magnetic outputs and separately captures CASA's direction
conversion at the same angles. The normalized FK4 controls return
finite vectors in both directions and preserve the input strength
(#1252).

## Comet numeric queries can terminate without an epoch

After loading `Ganymede_55437-56293dUTC.tab` with an empty observing frame,
CASA 6.7.6.14 terminates with SIGSEGV in both `cometdist()` and
`cometangdiam()`. The binding dereferences the frame's epoch without
checking whether one was set. This also applies when `done()` empties
the frame while retaining the active table for the comet queries.

Casa-rs reports the missing epoch and returns the same `-1 AU` or
`-1 rad` sentinel that CASA uses when the table has no sample at a
requested epoch. Setting an epoch enables the queries on the retained
table again. The oracle runs each missing-epoch probe in its own process
with core files disabled (#1252).

## Position angles can collapse to zero near a celestial pole

In CASA 6.7.6.14, use two J2000 direction records with
`me.posangle` and `me.separation`. Set their `m0` longitudes to 0 and π/2
radians. Set both `m1` latitudes to δ = π/2 − π/(180 × 3,600,000)
radians, one milliarcsecond from the north pole. Pass the records with
scalar quantities in radians directly. A preliminary call to
`me.direction` rounds these latitudes to the pole.

The separation is about 1.414 milliarcseconds, yet the position angle is
0°. The east and north components of the second direction in the first
direction's tangent plane are cos δ and sin δ cos δ. The bearing east of
north is therefore `atan2(1, sin δ)`, about 45°. Negating both latitudes
also gives 0° in CASA where the bearing is about 135°. Moving both
directions three milliarcseconds from either pole recovers those bearings.

The C++ `MVDirection::positionAngle` result reproduces this loss. Both
vertical direction cosines round to 1 at the northern test positions or
−1 at the southern ones. Reconstructing the transverse components as
`sqrt(abs(1 - z*z))` then gives zero even though the horizontal vector
components still distinguish the directions. The Rust `MDirection` core
retains the expected bearings. The separate Python measures tool follows
CASA's vertical-component calculation.

## Direction shifts can use the wrong longitude quadrant

CASA 6.7.6.14 derives the longitude increment for `me.shift` from an
inverse sine. This confines that increment to ±90° even when the
requested offset points across either pole or into the other longitude
quadrant. From longitude 0° on the equator, a 120° eastward shift returns
longitude 60°. From longitude 0° and latitude 80°, a 20° northward shift
returns the original direction.

Casa-rs uses both east and meridian components to determine the longitude
quadrant. For a direction starting at a pole, the local north axis
is undefined and casa-rs uses CASA's longitude convention. Independent
CASA direction records at longitude 120° on the equator and longitude 180° at latitude 80° yield separations of 120° and
20° from the respective starting directions. The fixture retains those
controls alongside the raw shift results. This follows the standing rule
for results that contradict the documented operation (#1252).
[CASA measures documentation](https://casadocs.readthedocs.io/en/latest/api/tt/casatools.measures.html)

## A rejected increment edit can leave a singular coordinate system

In CASA 6.7.6.14, create a coordinate tool with `cs.newcoordsys(linear=2)`.
The call `cs.setincrement([3.0, 0.0])` raises a singular-matrix error and
leaves the increments at `[3.0, 0.0]`. Casa-rs validates the edited record
before replacing the active system, so a rejected edit leaves the original
increments and the transform usable.

## A rejected unit conversion can leave some coordinates changed

In CASA 6.7.6.14, create a coordinate system with direction and spectral
coordinates and two linear axes. Applying
`cs.setunits(["deg", "deg", "m", "m", "m"])` raises an incompatible-unit error
for the spectral axis and still converts the direction and linear axes.
Casa-rs validates the entire conversion before replacing the coordinate
record, so a rejected call preserves all units and the transform (#1626).

## Batch coordinate conversion can reshape ragged inputs or misread byte order

CASA 6.7.6.14 can pad or truncate a ragged sequence while converting it to
the coordinate matrix used by `toworldmany` and `topixelmany`. NumPy arrays
with non-native byte order can produce different numeric values from the
same array in native byte order.

casa-rs requires rectangular input and converts the array's byte order
before interpreting its values (#1626).

## Frame display can discard the coordinate conversion context

In CASA 6.7.6.14, `showframe()` fails to display many radial-velocity
references even after the epoch, observatory, and direction have all
been set. For a TOPO velocity of 15.123 km/s at ALMA on
2011-01-03 17:00 UTC with a J2000 direction of (10°, 20°),
it reports that the frame epoch is missing. On that same tool,
`measure(velocity, "LSRK")` returns approximately -12.87952549 km/s.

Casa-rs evaluates the displayed LSRK velocity with the explicit frame,
using the same native conversion as `measure`. The fixture retains
CASA's raw display errors and separately records the direct conversion
for all seven affected references. The missing-frame errors still apply
when the required epoch or direction is absent.

At the same observatory, CASA's display also reports a missing
position for LAST and LMST epochs. Casa-rs uses the explicit position
to display TDB, UT1, and TT. The fixture retains the display errors
and verifies the derived time scales against CASA's direct conversions
(#1252).

## Replacing a comet table can leave the previous frame direction cached

In CASA 6.7.6.14, set an epoch and observatory, attach a COMET
direction, and then call `showframe()` or project a radial velocity.
Replacing the attached ephemeris updates direct COMET conversion
immediately. The frame display and velocity projection can still use
the previous table's direction until `doframe(direction("COMET"))` is
called again. The supplied B1950 and TOPO controls at ALMA differ by
more than 230 m/s in the GEO to TOPO velocity projection.

Casa-rs refreshes the computed direction when a new table is attached.
The recorded fixture retains CASA's stale results and verifies the
refresh against its results after reattaching the direction (#1252).

## Frame display can report UT1 outside the Earth-orientation table

With the bundled measures snapshot and an explicit UTC epoch in 2030
or 2100, CASA 6.7.6.14 displays a UT1 value despite missing
Earth-orientation coverage. Casa-rs displays the raw epoch and the
available TDB and TT values, and writes `UT1 = unavailable`. This keeps
the frame visible after `framenow()` when the Earth-orientation table
does not cover the current date. The fixture retains CASA's exact
display and uses direct TDB and TT conversions as independent controls
(#1252).

## A Saturn conjunction can return a direction before light time converges (#3066)

With the WSRT 2026-04-08 DE200 table, set the frame epoch to TDB MJD
64160.375 and call `me.measure(me.direction("SATURN"), "JNAT")`.
CASA 6.7.6.14 returns a longitude of 2.0307730384677964 rad and a
latitude of 0.3711704979948007 rad.

The [planet loop in MCDirection.cc](https://github.com/casacore/casacore/blob/v3.7.1/measures/Measures/MCDirection.cc#L508-L526)
samples the Sun at reception for Earth and at emission for Saturn.
The sum of the heliocentric distances minus the geocentric range
changes from +60.3525 km to −5.1982 km after the first delay.
The next delay contains the logarithm of a negative number. Comparing
the resulting NaN with the convergence threshold ends the loop, so
CASA applies solar deflection to the last finite relative vector.

The approved casa-rs policy reports an undefined light-time logarithm
when its denominator is nonpositive. The measures tool warns and
returns `{}`. The Sun follows its existing geometric delay path.

## A NaN UTC date can produce an apparent UT1 result

With the bundled IERS tables, CASA 6.7.6.14 accepts
`me.epoch("UTC", qa.quantity(float("nan"), "d"))`. Passing that epoch to
`me.measure(epoch, "UT1")` reports that the date is outside IERS coverage
and returns a UT1 record whose value is NaN.

A NaN date cannot identify two daily samples. In casa-rs the table
returns no sample and the runtime reports an IERS model error during
UTC to UT1 conversion. The Python measures tool logs the error and
returns an empty record. A finite date outside coverage still follows
the ordinary missing-data path. The public Rust regression
`a_nan_epoch_cannot_produce_an_earth_orientation_sample` also checks
that a later valid query succeeds.

## Component spectrum changes can discard data

- Status: CASA clears a frequency error or leaves a partial update after an error; casa-rs preserves existing data (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_setspectrum_oracle.py` and its CASA 6.7.6-14 fixture; the cyclic-input probe runs in an isolated process with core dumps disabled.

Changing a component's spectral model with `setspectrum` resets its existing
frequency error to zero. casa-rs keeps the original frequency error and unit.
A tabulation in TOPO for a component whose reference frequency is LSRK raises
`Cannot transform frequency` only after CASA replaces the old spectrum;
casa-rs validates the frame conversion before mutation. An unconvertible
numeric string in a tabular vector is silently stored as zero in CASA;
casa-rs rejects it without changing the component. CASA also stores NaN
spectral indices, polynomial coefficients and tabular fluxes, and terminates
with SIGSEGV for a cyclic tabular vector. casa-rs rejects these inputs before
mutation. A failed Python conversion can likewise cause CASA to change the
spectrum before raising `SystemError`; casa-rs preserves the original.

## Simulating more than the signed loop range

- Status: CASA's component counter overflows for requests above `INT_MAX`; casa-rs rejects them (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `componentlist::simulate` in CASA's `componentlist_cmpt.cc` uses an `int` loop counter against a `long` request; `test_componentlist_simulate.py` checks refusal without allocating billions of components.

`componentlist.simulate(2147483648)` increments a signed 32-bit counter past
its maximum if it reaches the requested count. Signed overflow is undefined,
and the request is liable to exhaust memory first. casa-rs refuses counts
outside the loop's valid range before changing the component list.

## Stokes spectrum errors can alter existing components

- Status: CASA can discard an error or leave a partial spectrum update; casa-rs preserves existing data (#1053).
- Owner decision: Correct CASA crashes, out-of-bounds reads and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/componentlist_setstokesspectrum_oracle.py` and `casa_componentlist_setstokesspectrum.json`; CASA's `componentlist::setstokesspectrum` reads `index[0]` without checking its length.

`setstokesspectrum` can change a reference frequency before returning false
for a power-log polynomial, or before raising `SystemError` for a failed
vector conversion. A tabulation in TOPO for an LSRK reference can replace the
spectrum before raising a frame-conversion error. CASA also accepts a length
as a reference frequency and silently treats its numeric value as hertz; and
an empty index is read out of bounds. casa-rs validates inputs and preserves
the old component on these failures. Like `setspectrum`, replacing the model
preserves an existing frequency error instead of resetting it to zero.

## Measure-offset inspection can corrupt integers or crash

- Status: CASA truncates large integers in offset metadata and crashes on a cyclic Python record; casa-rs preserves the value or rejects the cycle (#1053).
- Owner decision: Correct CASA crashes and data corruption as classes; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/measures_getoffset_oracle.py` and its CASA 6.7.6-14 fixture; the cyclic-input probe runs in an isolated process with core dumps disabled.

When an otherwise valid direction offset contains an extra integer value of
`2**53 + 1`, CASA's `getoffset` returns `1`. casa-rs returns the supplied
integer exactly. A self-referential input record terminates CASA with SIGSEGV;
casa-rs raises a catchable `ValueError` before conversion. Array-valued and
nested measure offsets remain explicitly unimplemented in casa-rs (#1053).

## Extra-measure value inspection can crash on cyclic input

- Status: CASA crashes; casa-rs rejects the cyclic record (#1053).
- Owner decision: Correct CASA crashes as a class; see [simulation review approvals](https://github.com/bglenden/casa-rs/blob/ae39dee11cbeb5abc505f9f8d09c068f425a5e07/docs/simulation/owner-decisions-20261105.md).
- Evidence: `tools/simulation/measures_addxvalue_oracle.py` and its CASA 6.7.6-14 fixture; the cyclic-input probe runs in an isolated process with core dumps disabled.

Passing a self-referential dictionary to `measures.addxvalue` terminates
CASA with SIGSEGV while converting the input record. casa-rs raises a
catchable `ValueError` before conversion. Excessively nested records are
also refused, and offset, multivalued and unsupported measure kinds are
explicitly unimplemented (#1053).

## An unused ALMA antenna can choose the standard primary beam

- Status: casa-rs chooses the one dish class used by the selected
  cross-correlations for this single-MeasurementSet standard continuum
  case (#1274).
- Affected code: casatools `synthesis/ImagerObjects/SynthesisImagerVi2.cc`
  (`makePB`) and `SynthesisImager.cc` (`makePBImage`).

CASA 6.7.6.14 reads ANTENNA row zero from the first MeasurementSet for its
analytic primary beam. It warns when diameters differ. An ALMA-labelled
observation then uses the ACA beam if that first diameter is below 12 m,
even when that antenna does not appear in a selected cross-correlation.

In public `M100-X220-shortened.ms`, the 264 selected field-6 rows use only
12 m dishes. ANTENNA row zero describes a 7 m dish. Changing only that
unused row's diameter to 12 m in a scratch copy leaves CASA's dirty PSF,
residual, restored image and sum weight numerically identical. The
`.pb.tt0` changes by 0.7893 normalized RMS and the PB-corrected restored
image by 0.6723. The number of pixels above PB 0.2 falls from 16,384 to
12,149. The 12 m reference uses the original visibility rows.

For a single ALMA MeasurementSet with both dish classes in its ANTENNA
table, standard continuum imaging chooses the analytic primary beam
from the selected cross-correlations. It refuses a selection that
requires both classes.

## Invalid leakage solutions become unit leakage

- Status: CASA defect corrected under the standing data-corruption rule (#1053)
- Affected code: `JonesGenLin::setMatByOk` in
  `code/synthesis/MeasurementComponents/Jones.cc`, called by
  `VisJones::syncJones` while `Simulator::corrupt` applies a D table.
- Reference: CASA 6.7.6.14; historical public C++ revision
  `4ebd5b1508a5d31b74e7b5f6b89313368d30b9ef` reproduces the mechanism.

With either receptor flagged, `JonesGenLin::setMatByOk` replaces both
leakage coefficients with complex one. A missing antenna solution has the
same effect. For diagonal gains, one is the neutral coefficient; for linear
leakage, zero is neutral. `JonesGenLin::applyRight/applyLeft` therefore add
the parallel hands into the cross hands. With all correlations initially
`3+4j`, an autocorrelation with one flagged D receptor becomes `9+12j` in
both cross hands. The simulator does not persist the temporary calibration
flags, so those large artificial signals remain unflagged.

casa-rs uses zero for both D coefficients when either interpolated receptor
is invalid, and for an antenna with no solution. Other antennas retain
their requested time interpolation. G tables retain CASA's per-receptor unit
substitution. Both paths preserve the input data flags, weights and sigma.
This corrects fabricated leakage without changing valid D or G solutions.

`tools/simulation/sm_apply_flags_oracle.py` preserves unmodified CASA outputs
and independent CASA controls with explicit zero leakage for the affected
antenna. The native comparison uses those neutral controls only at times
whose interpolated solution is invalid; valid times use the original valid
CASA table control. C++ consumption of native invalid-solution tables is
compared with the unmodified defective CASA outputs separately. The
reference fixture retains both results so this exception cannot silently
become a relaxed numerical tolerance.


## Natural-spline interpolation skips the first interior back-substitution

- Status: corrected under the standing evident-intent rule (#1053)
- Affected code: `InterpolateArray1D<Double,Float>::interpolatePtr`, natural
  spline back-substitution, called by `CTPatchedInterp::resampleInFreq`.
- Reference: installed CASA 6.7.6.14. Historical casacore source
  `083f0509fd76a03d6ec738c60e9dcfaf3e6c56a5` has the same mechanism:
  its backward loop stops at `i > 1`, leaving knot 1 partially eliminated.

A scalar Tf table with four equally spaced, real amplitudes `[1,2,1/2,5/4]`
should have zero endpoint second derivatives and interior second derivatives
`[-49/10,23/5]` in unit-spacing coordinates. The defining equations are
`4*m1+m2=-15` and `m1+4*m2=27/2`. At the first three half knots, the
natural spline is exactly `[289/160,203/160,47/80]`.

CASA leaves the first interior derivative at `-15/4`, rather than `-49/10`,
and evaluates the first half knot as `1.734375`, rather than `1.80625`.
The first derivative is then discontinuous at the first interior knot,
contradicting the stated natural-spline interpolation. With input DATA
`3+4j` and identical antenna gains, CASA writes approximately
`9.02417+12.03223j` instead of `9.78762+13.05016j`. The complete four-channel
visibility result differs by normalized RMS 0.0780.

casa-rs completes back-substitution at every interior knot. The fixture
`sm_apply_frequency_casa.json.gz` keeps the raw CASA output and an independent
CASA control: a nearest-interpolated table explicitly containing the exact
half-knot amplitudes. That control is also checked against the closed-form
receptor equation; the native spline is compared against it. C++ consumption
of the original native spline table is checked separately against the raw
CASA result. This exception changes no numerical tolerance.


## Simulator time-spline setup uses an uninitialized interpolator

- Status: corrected under the standing crash/evident-intent rule (#1053)
- Affected code: CASA 6.7.6.14 `CTTimeInterp1` constructor and
  `interpolate`, with casacore `Interpolate1D<Float,Array<Float>>`.

For G/D/T/B/Tf/Df calibration tables, `sm.setapply(interp='spline')`
selects the spline method before supplying the interpolator's data.
`Interpolate1D::setMethod` accesses the uninitialized sample count and
knot arrays. All eight independent four-time curve/analytic probes terminate
with signal 11 during `setapply`; `corrupt` is never called. The later time
registration supplies data for linear and cubic methods, but has no spline
branch. The same interpolator also skips the first interior back-substitution
identified in the natural-spline defect above.

casa-rs initializes a natural amplitude/continuous-phase spline from the
loaded time series, completes every interior back-substitution and retains
its coefficients. Exact times and queries outside the range retain the
registered knot or endpoint; one knot is constant and two knots form a line.
Flags combine only the adjacent time samples, without removing flagged
knots, as CASA's other time interpolators do.

`sm_apply_time_casa.json.gz` retains each raw CASA termination and separate
nearest-CASA controls. A dense NumPy linear-system solution, independent of
the native tridiagonal solver, samples the corrected amplitude/phase curves
at the requested times and supplies them to CASA's nearest interpolation.
The four real amplitudes `[1,2,1/2,5/4]` additionally give exact half-knot
amplitudes `[289/160,203/160,47/80]`. C++ consumption of the original native
knot tables uses the separate original-table nearest controls, because the
CASA spline setup itself crashes. No numerical tolerance is relaxed.


The same setup crash is confirmed through public `applycal(interp=['spline'])`
on the shifted twelve-time G fixture in `tools/casa-compat/applycal_oracle.py`
(#1518): the isolated CASA process terminates with signal 11. Native task
application additionally checks the independent middle half-knot value
`203/160` for the four-amplitude natural spline above. This is separate from
the same-input CASA comparisons; it does not relax their tolerance.

## Applycal per-scan setup crashes with scans in multiple observations

- Status: corrected under the standing crash/evident-intent rule (#1518)
- Affected code: CASA 6.7.6.14 `CTPatchedInterp` MS constructor and scan lookup.

A two-observation MS/calibration table with scan 1 in observation 0 and scan 2
in observation 1 terminates with signal 11 for `nearestperscan`,
`linearperscan` and `linearperobsperscan`. Each public-task probe runs in an
isolated process. The source sizes the MS scan axis using
`getScanNumbers(0,0)`, although subsequent lookup uses scans from all
observations. Native groups the selected scalar headers by their actual scan
numbers and gives per-scan precedence over per-observation partitioning.
All three native results agree with CASA's working single-observation
controls for the same samples, calibration values and scan numbers. The
original native observation IDs are preserved. These controls are recorded
separately from same-input comparisons.

## Nearest-field ambiguity guard is disabled by sort options

- Status: corrected under the standing evident-intent rule (#1518)
- Affected code: `CTPatchedInterp::setFldMap`, casacore `Sort`/`genSort`.

CASA's nearest-field mapper explicitly intends to reject duplicate minimum
angular separations. Its `genSort` options instead OR `Sort::QuickSort` with
`Sort::Ascending`, whose enum value is -1. This enables every option,
including `NoDuplicates`, so the intended duplicate-minimum check cannot
observe a duplicate. With two calibration FIELD rows having identical
PHASE_DIR/REFERENCE_DIR/DELAY_DIR and different gains, CASA succeeds and
applies an arbitrary tied gain. The public oracle and a fresh CASA process
both reproduce this behavior.

Native restores the explicit ambiguity check, including MS fields outside
the requested selection, and raises a runtime error during setup. DATA,
flags and weights remain unchanged; a newly required CORRECTED_DATA is
initialized from DATA, and no successful-task HISTORY is written. The
oracle records this as an intentional CASA-bug correction, separately from
its matching MAIN/API/state cases. No numerical tolerance changes.

## Applycal nearest-field mapping fails for legacy BPOLY

- Status: corrected under the standing crash rule (#1518)
- Affected code: CASA 6.7.6.14 `BJonesPoly::loadMemCalTable` and the
  subsequent nearest-field mapping of the converted B table.

BPOLY conversion ignores the supplied field selector and assigns
`FIELD_ID=-1` to all converted rows. With `gainfield=['nearest']`, CASA
reports that the converted table has no available calibration and the
isolated public task aborts. Casa-rs applies the field-independent BPOLY
solutions for this input, as it does for explicit field selectors. The
public oracle compares the result against an independent CASA run with
the same polynomial table and default gainfield.

## BPOLY writes nonfinite coefficients when every channel is masked

- Status: corrected in the native polynomial solve (#31)
- Affected code: CASA 6.7.6.14 `BJonesPoly::selfSolveOne` and the CLIC
  `POLYANT` normal equations.

In a 12-channel window, `maskcenter=12` excludes the entire spectrum. CASA
attempts the singular fit and reports the resulting table in `solve_tables`
with nonfinite coefficients. The native task returns an empty `solve_tables`
entry when no interval can be fitted. A singular interval is omitted when
later intervals still produce valid solutions. Output creation and
replacement use the shared calibration table lifecycle. The pinned BPOLY
oracle checks the CASA product, the native return, and retained intervals.

The direct polynomial setter rejects degrees below -1. CASA 6.7.6.14 can
abort in `solve` while constructing a negative-sized coefficient array.

Configuring an existing BPOLY output with `append=False` deletes it
immediately in CASA 6.7.6.14. If the subsequent fit raises, the earlier
table is gone. Casa-rs keeps that table until a new solution replaces it.

## BPOLY reads a second channel from a singleton selection

- Status: corrected in the native polynomial grid (#31)
- Affected code: CASA 6.7.6.14 `BJonesPoly::selfSolveOne`.

The grid spacing calculation indexes the second selected frequency even
when a window contains only one selected channel. With one selected channel
in each of two windows and `combine='spw'`, the tested CASA binary collapses
the fit domain to the first frequency. The native grid uses the underlying
window spacing, keeps both physical frequencies, and stores occupied grid
points only. A degree-zero regression checks the fit against the normal
equations for the two selected channels.

## Simulator short cubic time axes can alter DATA before failing

- Status: corrected under the standing data-loss rule (#1053, #1054)
- Affected code: CASA 6.7.6.14 `CTTimeInterp1::interpolate` and simulator
  corruption writes.

With two calibration times coincident with the first and last data times,
G and scalar-T cubic application first writes the exact-time solution.
The following interior query then asks for a four-time stencil and raises
`RuntimeError`; the already changed DATA remains. The reference fixture
retains both partial-write outcomes. With two or three knots and an initial
interior query, CASA raises before changing DATA. Single-time, exact and
outside-range queries do not need a cubic stencil.

casa-rs preserves those mathematical success/refusal rules, but evaluates
the applied term before staging any DATA writes. A short-axis interior
failure therefore leaves the entire input DATA intact. The regression test
checks both exact-first partial-write cases as well as the initially interior
failures. This preserves the simulator's existing fail-closed write contract.


## Simulator per-scan calibration does not synchronize its scan number

- Status: corrected under the standing crash rule (#1291)
- Affected code: CASA 6.7.6.14 `VisCal::syncMeta(const VisBuffer&)`,
  called by simulator corruption, and `CTPatchedInterp` per-scan lookup.

The old VisBuffer synchronization copies the observation ID but never the
scan number, leaving `currScan` at its initialized value of -1. The newer
VisBuffer2 synchronization copies both. A calibration table with valid scan
numbers activates per-scan lookup; the simulator supplies -1 as the segment
index. All five independent active-per-scan probes terminate with signal11.
Tables whose SCAN_NUMBER is -1 disable the modifier and still work.

casa-rs uses each simulated or opened scan's actual SCAN_NUMBER and retains
OBSERVATION_ID as well. Independent CASA controls explicitly partition the
input table and select the corresponding one-field-per-scan DATA, using the
ordinary nearest/linear/cubic method within each partition. These controls
cover nearest/linear behavior, missing segments, scan-over-observation
precedence and a short cubic-axis refusal. The ordinary per-observation
cases run directly in CASA. No tolerance is relaxed.

### Simulator test troposphere initializes before its times exist

`sm.settrop(mode="test", pwv=0.01)` after four 10-second integrations on
an eight-antenna observation returns False in CASA 6.7.6.14, logging
`logic error in AtmCorr::init() - slot times not initialized.`
`SolvableVisCal::setSimulate` calls `TJones::createCorruptor` before filling
its corruptor's slot times; the test initializer checks that flag immediately.
The source's explicit deterministic ramp is consequently unreachable.

casa-rs implements the source-defined ramp for default integration sampling:
for integration i of N and antenna a of A, its excess is
`(float(i)/N + float(a)/A) * float(pwv) * 10`. It uses the existing corrected
whole wet phase delay at each channel's CHAN_FREQ, then applies the resulting
unit phasors through the ordinary Tf path. Seed, beta and deltapwv do not enter
this debugging formula. Positive custom simint uses CASA's uncombined iterator chunks: a new
chunk starts when an integration reaches the requested interval from the
chunk's first integration, with scan/field/window boundaries preserved.
Saved solutions use the midpoint of each chunk's first and last integration.
`tools/simulation/sm_trop_test_interval_oracle.py` gets those chunks from the
installed CASA iterator and evaluates the source formula through CASA ATM.

This corrects an initialization-order failure that contradicts the defined
mode, under AGENTS.md's standing CASA-bug rule. Evidence:
`tools/simulation/sm_trop_test_oracle.py` records the actual failure and evaluates
the formula through independent CASA ATM;
`libs/casa/casa-simulation/tests/trop_test_ramp.rs` compares native Tf parameters
and DATA to that reference, including repeated corruption and reopened data.
The existing wet-delay and channel-frequency corrections still apply.


### Simulator on-the-fly simple noise crashes on a newly defined window

In CASA 6.7.6.14, observe four integrations, call
`setnoise(mode="simplenoise", OTF=True)`, define another spectral window,
observe it and call `corrupt`: the process exits with signal 11. The same
control succeeds on the original window. The other five combinations of
simple/manual/atmospheric noise and OTF on/off safely skip the added window;
all six combinations apply their original solutions to later integrations
on an existing window.

casa-rs gates the noise term to the windows present when it was created,
preserving the new window's DATA and predictions. This corrects the crash
under the standing crash rule. `tools/simulation/sm_later_noise_oracle.py`
records each control in a separate CASA process; the native regression is
`libs/casa/casa-simulation/tests/later_noise.rs`, with actual Metal coverage in
`tests/backends/offline_noise.rs`.

### Multi-feed observations accumulate the previous feed rotation

CASA 6.7.6.14's `NewMSSimulator::observe` loads a feed's fixed BEAM_OFFSET
before its integration loop, then rotates that same vector in place by each
integration's parallactic angle. Later integrations therefore accumulate
previous rotations instead of rotating the fixed antenna-frame offset once
at their current epoch. Four integrations with two/three feeds and offsets
of a few 1e-4 radians differ from otherwise identical single-integration
calls by up to 0.045/0.092 m in UVW. Feed zero, whose offset is zero, agrees
exactly; equatorial mounts require no rotation.

casa-rs rotates the fixed offset at the current integration's epoch. This
corrects a result that depends on how the same observation is split into
calls and contradicts the fixed BEAM_OFFSET metadata. The independent
reference consists of actual CASA single-integration controls, matched by
TIME, antennas and FEED1/FEED2. FEED/POINTING metadata, row order and scan
numbers still match the combined observation. Evidence is captured in
`tools/simulation/sm_feeds_oracle.py` and `tests/feeds.rs` (#1293).

### Reopened simulator labels appended rows with the physical window ID

CASA 6.7.6.14 accepts an existing MS whose DATA_DESCRIPTION rows map to
spectral windows in a different order. However, `sm.observe` writes the
requested physical SPECTRAL_WINDOW row number into MAIN.DATA_DESC_ID.
With DD window IDs `[1, 0]`, appending window 0 writes DD 0, which labels
the new rows as window 1. With DD window IDs `[1]`, appending window 1
writes DD 1, which is outside the DATA_DESCRIPTION table.
`NewMSSimulator::observe` writes `spWin` to `dataDescId`, without resolving
it through DATA_DESCRIPTION.

casa-rs resolves the requested window to its first existing description,
preserving the window's meaning and producing an in-range foreign key.
It refuses append when the requested window has no description. This
corrects data corruption under the standing CASA-bug rule. The raw CASA
results remain in `sm_data_descriptions_casa.json.gz`; the native and C++
readback checks explicitly validate the corrected appended label against
the input mapping. All other row cells and observation metadata still
compare to CASA. Evidence: `tools/simulation/sm_data_descriptions_oracle.py`
and `libs/casa/casa-simulation/tests/data_descriptions.rs`.

### Simulator gain application ignores a reversed correlation order

CASA 6.7.6.14's supplied G-table corruption produces the same four ordered
products for `[XX, XY, YX, YY]` and `[YY, YX, XY, XX]`, even when an aliased
DATA_DESCRIPTION row selects a POLARIZATION row declaring the latter
CORR_TYPE and CORR_PRODUCT. With constant input DATA `3+4i` and receptor
gains `2+0.1i` and `3-0.2i`, its first product remains the XX result
`(3+4i)*|2+0.1i|²` instead of the declared YY result.

casa-rs applies `g[a,p] * conj(g[b,q])` according to each description's
actual receptor pair, correcting mislabeled science under the standing
CASA-bug rule. The oracle retains the raw CASA result; the native and C++
readback checks reverse each channel's four G products explicitly for
that case. Other descriptions, unselected rows and metadata still match
CASA directly. Evidence: the `alias_polarization_gain` case in
`tools/simulation/sm_data_descriptions_oracle.py` and `tests/data_descriptions.rs`.

### Simulator image direction conversion changes the physical sky

In CASA 6.7.6.14, a J2000 image with only its direction display conversion
changed to B1950 produces different simulated DATA. The pixels, native
direction coordinate, spectral coordinate and observation remain identical.
`DirectionCoordinate::toWorld(MDirection&)` calls the world-value overload,
which applies the conversion layer, then tags those converted angles with
the native `type_p`. `FTMachine::initMaps` uses that mislabeled direction
for its image tangent and UVW rotation.

A display conversion changes coordinate presentation rather than physical
pixel directions. casa-rs predicts from the native direction coordinate,
ignoring that presentation layer. The oracle retains the raw CASA result
and separately predicts an independent CASA control that clears only the
display conversion. Native and C++ readback comparisons require that
control's science while retaining the raw case's metadata and quality
checks. Evidence: `frame_conversion_b1950` in
`tools/simulation/sm_image_layouts_oracle.py` and
`libs/casa/casa-simulation/tests/image_layouts.rs`.

## Simulator field selection drops the configured focus distance

CASA 6.7.6.14 `simulator.setdata(fieldid=[0], msselect=...)` changes the
simulator's `nField` to the length of the field selection without updating its
configured `distance_p` vector. `Simulator::createSkyEquation` then skips the
focus distance when `distance_p.nelements() > nField`. The same rows selected
using only `msselect="FIELD_ID == 0 && ..."` retain the configured focus and
produce different simulated DATA. A row selection must not change the physical
sky's finite distance.

casa-rs retains the last configured nonzero field distance for image prediction,
independently of the selected fields. `tools/simulation/sm_field_distance_oracle.py`
records the raw CASA field-selection result and an independent CASA control
selecting exactly the same rows through TaQL alone. The regression compares
corrected DATA to that control and keeps raw quality and geometry checks. The
ordinary zero-distance selection behavior is unchanged.

## AWP2 includes an MJD-zero angle for a fully flagged integration

`AWPLPG::init` surveys every selected visibility buffer before the major
cycle checks row validity. `Utils::getCurrentTimeStamp` returns zero when a
buffer contains no unflagged cross-correlation. CASA then computes a feed
angle at MJD zero and uses it when sizing the parallactic-angle lattice.
This can change the kernels used to grid the unflagged data.

On CASA 6.7.6-14, a three-integration field-1 selection from
`vla_wideband_2ptg_w_squint.ms` gives a maximum PA of 1.11158 rad. Setting
`FLAG_ROW` on the first integration's 351 rows changes that maximum to
1.60999 rad. The native Measures model rejects the MJD-zero conversion.
casa-rs refuses this combination with a diagnostic before allocating its
convolution kernels. [Issue #1071](https://github.com/bglenden/casa-rs/issues/1071).

## AWP2 can shift a PA plane when the convolution holder grows

`AWConvFuncHolder::appendConvFuncs` saves the old holder shape in
`newshp`. When a new PA needs more support, it grows and centres the
old data but copies the incoming PA using that old shape. This can
place the new plane away from the centre used by gridding and
degridding.

On the three-integration unflagged field-1 selection described above,
the holder grows from 306 to 360 fine pixels. The second PA's W=0 tap
peak stays at (153, 153) instead of the grid origin (180, 180). Before
the repair the raw CASA and casa-rs residual images differ by 0.99856
NRMS. An independent CASA control that grows the holder before
`appendConvFuncs` takes its working shape places the peak at (180,
180). All eight products then agree with casa-rs within 2.50e-7 NRMS,
with exact masks and sum of weights. casa-rs always centres the PA
planes. [Issue #1071](https://github.com/bglenden/casa-rs/issues/1071).

## AW projection can use another antenna group's pointing

`BaselineType::findAntennaGroups` writes group means into an array indexed
by the antennas' positions in the sorted selection. `makeVBRow2BLGMap`
passes the two baseline group ordinals to
`PhaseGrad::ComputeFieldPointingGrad`, which indexes that antenna array
with them. A one-group selection works because every antenna holds the
same mean. With several groups, a group's ordinal can select an antenna
from another group.

The CASA 6.7.6-14 four-corner MT-MFS test on
`refim_heterogeneous_pointings.ms` selects even-even and odd-odd
baselines at two times, with `usepointing=True` and
`pointingoffsetsigdev=[20,20]`. In the first time's image the even
antennas point at (924,1124), but CASA sends (924,924) to
`PointingOffsets::gradPerPixel` for their baseline. Odd-antenna baselines
receive (924,1124). Both groups' y coordinates are likewise exchanged at
the second time, at x=1124. Casa-rs takes the group mean of each baseline's
actual antenna pair.

A local CASA debugger control substitutes only the correct per-baseline
pointing pixels at `gradPerPixel`. Using the original saved CASA
convolution functions, the principal dirty PSF goes from 1.33 NRMS
against casa-rs to 1.08e-7. Seventeen dirty products pass, with exact
masks and sums of weights. The near-zero odd Taylor weight still fails
its existing pointwise comparison. When both runs use the corrected
CASA dirty inputs and the saved standard-gridder PSFs, all 19 CLEAN
products agree to 5.02e-7 NRMS or better, with exact masks, ten iterations
and one major cycle. [Issue #1070](https://github.com/bglenden/casa-rs/issues/1070).

## AW Float tap products perturb cancelling Taylor sensitivities

`AWVisResampler::DataToGridImpl_p` multiplies the saved weight
convolution tap by a Float complex pointing phasor, then by a Float
imaging weight. Both products round before the double-complex grid
accumulation. `PhaseGrad::ComputeFieldPointingGrad` also stores the
product of the rounded axis phasors as Float complex. The higher Taylor
orders can expose this rounding where frequency contributions nearly
cancel, and the principal sensitivity can round across a sharp PB cut.

In CASA 6.7.6-14, the original one-group MT-MFS case on
`refim_heterogeneous_pointings.ms` has 40 Taylor moment matrices
outside PB support that fail the PSD bound. One pixel crosses the
original `abs(pblimit)=0.01` when compared with casa-rs. In the
four-corner case with CASA's baseline group assignment corrected, the
odd weight misses its existing pointwise limit by a factor of 88.
Both differences are already present in the grids before the FFT.

An independent replay using the saved CASA kernels, measured Taylor
frequencies and source Float arithmetic reproduces the three captured
grids to at most 5.8e-8 NRMS. A second replay retains the Taylor
coefficients and widens the pointing and weighted tap products to
double. Feeding only its weight grids back through CASA's FFT and
product pipeline clears both failures at the original frequency and
cutoff. Against this control, casa-rs agrees on all 18 dirty products
for each selection, with exact masks, sums of weights and controller
counts. Worst product NRMS is 2.25e-6. The odd weight passes the same
pointwise and PSD checks. The native operator retains its double
arithmetic. [Issue #1070](https://github.com/bglenden/casa-rs/issues/1070).

The same four-corner selection can move one PB cutoff pixel when both
imagers generate their own convolution functions. The 512-square CASA
kernel transforms use SIMD FFTW, while the native comparison used the
scalar build. The six imaging and six weight cells differ by at most
2.37e-7 NRMS. Their PBs at (662,1443) are 0.0099999797 and 0.0100000488
after controlling the tap rounding described above. Setting only CASA's
FFTW thread count to one reproduces its original kernels exactly.
Setting `FFTW_NO_SIMD` only for the 24 kernel transforms makes all
12 CASA kernel arrays equal to the independently generated native
arrays. With those CASA kernels and the widened sensitivity control,
all 18 products pass at the original cutoff, with exact masks and
controller counts and worst NRMS 2.53e-6. This is a rounding difference
between FFT plans. Native retains its strict cutoff and its configured
FFT backend.

## AWP2's Float sensitivity FFT can flip the primary-beam cutoff

AWPLPG accumulates the sensitivity grid in double precision.
`MosaicFT::finalizeToSky` converts that grid to Float for its inverse FFT.
`SIImageStore::makePBFromWeight` and `divideResidualByWeight` then apply the
strict `abs(pblimit)` cut. CASA's single-precision FFT can move a value
across that cutoff by rounding alone.

The named CASA 6.7.6-14 `test_widefield_mvc_squint_awp2` clean uses two fields
of `vla_wideband_2ptg_w_squint.ms`, a 2000-square Stokes I image, uniform
weighting, four W planes, a 15° PA step, and `pblimit=-0.1`. Four of
20 million cube PB mask pixels differ between the release and native runs.
The uncut beams at those pixels are within 1.3e-7 of 0.1. In output
channel 3 (zero-based), one cutoff pixel raises the clean residual error
to 1.132e-3 NRMS. Its error away from the cutoff crossings is 1.84e-4.

A local CASA C++ control replaces only the Float inverse sensitivity FFT
with CASA's own `FFT2D::c2cFFTInDouble`, preserving Float image storage
and the strict cutoff. It reproduces all four PB mask flips within CASA,
including the residual difference in channel 3. Native keeps its existing
double-precision transform and the same cutoff. It agrees with this CASA
control on all 25 clean products, with exact masks and cube sum of weights,
the same 20 iterations, two major cycles and stop code 1, and a maximum
per-plane NRMS of 1.60e-5. The channel-3 residual agrees within 7.58e-6.
[Issue #1071](https://github.com/bglenden/casa-rs/issues/1071).

## Simulator image prediction retains the first window's polarization map

CASA 6.7.6.14 image prediction over windows with different `CORR_TYPE` arrays
can route later windows using the first window's map. For example, an IQUV
image predicted into XX/YY followed by YY/XX retains XX/YY values in the
second window's slots; circular and two/four-correlation combinations also
misroute or lose image values. `FTMachine::initMaps` builds `polMap` from the
initial buffer, while `GridFT::get` refreshes channel mappings at window changes
without refreshing that polarization mapping.

casa-rs prepares the existing forward operator for each selected correlation
setup and uses only the matching setup for a scan. The mixed-correlation oracle
retains the raw combined-window CASA result and independently predicts each
window through a fresh CASA simulator to obtain the correct per-window map.
Seeded flags, quality and untouched-window cells still use their raw references.
Combined image/component controls additionally reuse the independent image-only
plus component-only correction for the flagged-component duplication documented
above. No CASA tolerance is relaxed.

## Zero observer radius creates spurious diurnal aberration

- Status: CASA defect; casa-rs uses the zero-radius limit (#1295).
- Affected code: casacore `MeasMath::applyTOPOtoHADEC` and
  `MVPosition::readjust`; CASA `FTMachine`'s default reference position.

The simulator's unset reference position is the geocentre. Its diurnal
aberration factor is zero, but `MVPosition::readjust(0)` scales the unit
correction direction by `1e-6`. The resulting spurious aberration changes
HADEC, horizon and terrestrial image prediction. The same C++ calculation at
an ITRF radius of one micrometre has negligible physical aberration and
removes the discontinuity. For the image-frame control's first baseline,
C++ gives path delays of -14.597005554443669 m at exactly zero radius and
-14.597027123114067 m at the one-micrometre limit. Direct C++ calls reproduce
this without the Python position-record conversion.

The casa-rs simulator retains zero aberration at zero radius. The horizon-frame oracle in
`tools/simulation/sm_image_layouts_oracle.py` prepares and predicts images in
the same limit frame; it records this correction in the fixture. Separate
nonzero-delay C++ UVWMachine controls at two visibility epochs check both the
rotation refresh and the retained construction-time phase centre. The
end-to-end controls keep the existing 1e-3 tolerance.

## Unconfigured setjy observer shifts cross-frame point spectra

- Status: [limited CASA compatibility approved for #3000](https://github.com/bglenden/casa-rs/issues/3000#issuecomment-8108005428).
- Affected code: CASA imager `setjy`, casacore `MCFrequency` and
  `MVPosition::readjust`.

CASA 6.7.6.14 evaluates manual point spectra with an unconfigured imager at
the Cartesian origin, even when the MS names an observatory. At that origin
the physical rotation speed is zero. During the GEO ↔ TOPO conversion,
`MVPosition::readjust(0)` gives the diurnal velocity vector a spurious
dimensionless magnitude of `1e-6`. For J2000 (0, −π/6) radians at UTC
5084555502.4983425 seconds since MJD 0, C++ converts 1.4 GHz TOPO to
1400001155.5331535 Hz GEO. Its radial velocity conversion similarly changes
1000 m/s TOPO to 752.5571561288832 m/s GEO.

To reproduce the CASA flux and MODEL_DATA, casa-rs applies that magnitude only
to frequency conversion for manual point spectra with no configured imager
location. It keeps the actual Cartesian origin. Setting a location, including
an explicit origin, restores the physical calculation. An inherited location
remains in force until cleared. Shared measures at the origin and all radial
velocities retain zero rotational speed. This exception does not change image
or ephemeris models. The controls are `test_manual_point_observer` and
`setjy_default_applies_only_to_frequency_until_a_position_is_supplied`.

## Polarized setjy virtual models can retain the wrong frequency frame

CASA 6.7.6.14 can store the first channel's frequency with the frame of
`reffreq`. For a manual point source with `fluxdensity=[2.4, 0.12, -0.20, 0.03]`,
`spix=-0.74`, `scalebychan=True` and `usescratch=False`, a 1.4 GHz TOPO
first channel and `reffreq='1.41GHz'` produce a virtual spectral index
anchored at 1.4 GHz labelled LSRK. Regridding to LSRK and using
`reffreq='TOPO 1.41GHz'` labels the 1.400138151795137 GHz LSRK channel TOPO.

`Imager::sjy_makeComponentList` samples the polarized flux at the first
channel. `FluxStandard::makeComponentList` passes only the numeric
`MVFrequency` to `ComponentList::setRefFrequency`, which retains the
spectrum's previous frame. A reader interpreting that label would assign
the flux to a different physical frequency.

casa-rs keeps the measured channel's value and frame together.
`verify_polarized_frames` in `tools/casa-compat/setjy_manual_oracle.py`
checks both labels in each direction and both same-frame controls.
The returned fluxes, scratch visibilities and virtual model subtraction
retain their usual comparisons. This metadata difference is independent
of the unconfigured observer correction above.

## GridFT's visibility phase uses a single-precision pi constant

- Status: CASA defect; casa-rs retains double-precision phase arithmetic (#1295).
- Affected code: `synthesis/fortran/fgridft.f`, `locuvw`.

`locuvw` declares `pi` double precision but initializes it with the
default-real literal `data pi/3.14159265358979323846/`. The literal is rounded
to single precision before conversion. Calling the shipped CASA 6.7.6.14
Fortran routine directly with a 100 m delay and 100 GHz frequency returns
`(-0.8458330035, -0.5334478021)`; double-precision pi gives
`(-0.8427074474, -0.5383717657)`. The returned phasor agrees with pi first
rounded to float32. Large absolute delays can therefore exceed the usual
DATA tolerance even when the C++ and Rust UVW and physical path delays agree.

casa-rs keeps the double-precision constant. The image-frame DATA controls
use matching observer frames and a small initial phase offset; an independent
C++ projection control also checks a nonzero delay. This avoids assigning
CASA's phase-constant error to the direction conversion.

## The simulator mosaic beam axis mislabels irregular frequencies

- Status: CASA defect; casa-rs evaluates beams at the actual frequencies (#1295).
- Affected code: `synthesis/TransformMachines/HetArrayConvFunc.cc`,
  `findConvFunction`.

`findUsefulChannels` preserves an irregular selected frequency vector, but
`findConvFunction` constructs the beam image's spectral coordinate with only
its first frequency and first spacing. For `[100, 150, 210, 300]` GHz the
beam planes are consequently evaluated at `[100, 150, 200, 250]` GHz. A
four-plane image with a central source and an offset source reproduces the
error even in J2000, independently of direction-frame conversion.

casa-rs builds each beam at its actual frequency. The oracle retains CASA's
raw DATA and obtains the 210 and 300 GHz DATA and CORRECTED_DATA columns from
independent constant-frequency CASA predictions of the same sky. The first
two channels, model column, unselected rows and quality columns retain their
ordinary CASA references. These controls agree with native prediction at
5.4e-7 NRMS in the J2000 case, without changing the 1e-3 threshold. Reproduce
a frequency control with `sm_image_layouts_oracle.py --case
frame_j2000_mosaic --constant-frequency 210000000000 --out OUT --fixture FILE`.

## MVC restoration can drop a newly generated higher-term residual mask

In CASA 6.7.6.14, seed standard, two-term MVC on field 0 of
`refim_oneshiftpoint.mosaic.ms` with 512 pixels per axis, 10 arcsec cells,
three channels and `pblimit=0.1`. Remove both saved Taylor residual
default masks, scale the residual planes independently, and set a 50 Jy
off-axis pixel in term zero. Resume with `calcpsf=False, calcres=False`,
five iterations and a 2 Jy threshold.

The first major cycle replaces both Taylor residual tables and their
masks in `PyMtmfsViaCubeSynthesisImager.cube2tt`. Tracing table identity
and mask support shows 62,955 valid pixels on both terms immediately
before `SDAlgorithmMSMFS::restore`. After restoration, term one's table
header has been replaced again and its default mask is absent. Term
zero retains all 62,955 valid pixels. The restored term one likewise
has no mask. Restoration is meant to copy each residual's mask to its
image and preserve the underlying residual. The observed mask loss
occurs during restoration after the Python helper has recreated tables
that the minor cycle also accesses.

casa-rs retains the freshly generated residual mask and copies its
support to the corresponding restored image. The masked and unmasked
initial convergence controls follow CASA's saved term-zero mask,
including all valid pixels when that initial mask is absent. The
additional both-unmasked probe agrees on the controller and numeric
products. Only the two term-one masks differ, by 199,189 pixels. Reinstating
just those masks in CASA after restoration gives all 24 products,
exact masks and a maximum normalized RMS of 8.309e-6.
See [#944](https://github.com/bglenden/casa-rs/issues/944) and
[#1414](https://github.com/bglenden/casa-rs/pull/1414).

## Opposite baseline coordinates give full disk flux in ft and uvmodelfit

CASA 6.7.6.14 treats nonzero `u = -v` as zero spacing for disk
components. For a 2.5 Jy circular disk of diameter 3 arcsec at the
phase centre, use 44 GHz and `(u, v) = (b, -b)` metres. At
`b = 404.0166004823677` the first Fourier null should give zero.
At `b = 492.42579500141625` the signed visibility should be
−0.29194 Jy. The `imager.ft` scratch model gives +2.5 Jy at both.
Reversing the baseline gives the same error. Using `(b, b)` at the
same lengths gives the expected response.

This also biases a flux-only fit. Use the same disk with 120 equally
weighted cross-correlation rows alternating `(b, -b)` and `(-b, b)`,
`b = 84.43479092297196` metres, and eight channels starting at 44 GHz
spaced by 128 MHz. Set the parallel hands to the analytic disk
visibilities. With all parameters but flux fixed, an initial flux of
2 Jy and five iterations, CASA's legacy `calibrater.modelfit` returns
2.301 Jy. The other diagonal recovers 2.5 Jy.

The scalar and vector visibility methods in `DiskShape` and
`LimbDarkenedDiskShape` test `near(u + v, 0)` before rotating the
baseline. Opposite coordinates cancel even when the disk is resolved.
casa-rs checks the two projected coordinates separately and otherwise
uses the existing disk transform. For a circular uniform disk this is
`2 J₁(r)/r`, with `r = π × diameter_rad × frequency_Hz × hypot(u,v) / c`.
The zero-spacing limit is one. The corrected fit recovers 2.5 Jy.

## Simulator component-list copies lose the limb-darkening exponent

CASA 6.7.6.14 accepts a limb-darkened disk through a component record/table.
`ComponentList::readTable` applies `Optional_Parameters` to its shape, but
`SimpleComponentFTMachine::get` then copies each partition through a record.
`SkyCompRep::fromRecord` saves `optionalParameters` without applying them to the
shape. Prediction therefore uses the default exponent 0.05 even when the table
requests 0, 1, 2.5 or 8. This contradicts the persisted component model.

casa-rs retains the requested exponent, rounded to the shape's stored float32,
and evaluates `Γ(η+1) (2/r)^η Jη(r)`, with `η=1+n/2`. The simulation oracle
retains raw CASA DATA. Its corrected reference combines actual CASA point-source
DATA with the requested shape evaluated by CASA's bundled GSL, using independent
Cartesian tangent-plane geometry. That same GSL/geometry control first agrees
with the actual default-exponent CASA prediction at 3.7e-7 NRMS. Native CPU
W1/W3 predictions agree with these controls below 1e-6 NRMS, including polarized
spectra, selected replacement/increments and unchanged scratch/quality cells.
The uniform-disk and projected-sphere analytic limits are checked separately.

## Simulation numerical diagnostics fail before returning their calculations

- Status: CASA defects; casa-rs corrects these simulation diagnostics (#1303).
- Affected code: CASA 6.7.6.14 `casatasks/private/simutil.py`, `sfBeam1d` and `sensitivity`.

`sfBeam1d` passes the length-one arrays returned by `qa.getvalue` to Python
scalar operations. Under NumPy 2 this raises `TypeError: only 0-dimensional
arrays can be converted to Python scalars`. The reference control explicitly
extracts just the three scalar quantities (beam, cell and sampling); its
SciPy spheroid, convolutions and spline calculation remain unchanged. Native
widths agree with seven such controls to 1e-9 relatively. Units, invalid
quantity messages, zero support, support below -1 and absent sampling are
covered too. CASA's literal default support -1 has negative c; SciPy returns
a constant angular profile there, so native preserves that box-kernel result.

`sensitivity` without an antenna list leaves `padnames` undefined and raises
`UnboundLocalError`, even with a valid telescope, dish diameter and antenna
count. Native returns the identical-dish radiometer estimate at the requested
elevation: the existing Tsys baseline sigma divided by
`sqrt((time/integration) * nant*(nant-1)/2 * 2)` for two polarizations. It
uses the existing receiver and manual/ATM models without inventing antenna
positions. Nonfinite inputs and invalid Tsys are refused before the noise
model can neutralize a bad gain into a plausible estimate. Independent controls
use the previously validated radiometer
equations, CASA receiver efficiencies and CASA's ATM tool. Image noise needs
a configuration, since diameter/count alone do not define an image's UV coverage.

With a configuration, native follows the task's synthetic-track and middle
unflagged T-solution calculation through the existing simulator. Its accepted
UTC, per-row noise and physical-channel atmosphere corrections still apply.
Six ALMA/ACA/VLA references, including manual/atmospheric noise and the ALMA
high-frequency double-sideband case, agree within the ordinary 1e-3 tolerance.
An additional equivalent-unit/time/bandwidth case also agrees. With manual
noise and omitted `tau0`, CASA instead fails inside `setnoise` with a negative
Tsys and a Python `SystemError`; native requires an explicit manual opacity
and reports that cause. This does not choose a new scientific default.

`doimnoise=True` calls `imclean` without its `psfmode` argument, raising
`TypeError` for missing `stokes`. Inserting that argument exposes the removed
legacy `clean` function (`NameError`). Native carries out the declared small
128-square, natural-weighted Stokes-I Clark calculation with the existing
imaging application and returns `(theoretical_noise, image_rms)` in Jy. The
reference uses CASA `tclean` on exactly the same native-written noisy MS;
the native image never constructs its reference. The two 128x128x1x1 Jy/beam
images agree at 1.905e-7 NRMS, and their measured RMS agrees at about 1e-9
relatively. This completes the numerical diagnostic without completing the
general `imclean` wrapper or introducing a new task.

The raw errors, controlled calculations and reproduction commands are kept
with the simulation diagnostic evidence and
`tools/simulation/simutil_diagnostics_oracle.py`. These apply the standing
policy to correct CASA failures that contradict the calculation's evident
intent; ordinary successful configurations and scientific tolerances are retained.

## Public simutil ephemeris compares a quantity record with an integer

- Status: CASA 6.7.6.14 raises with its default duration; casa-rs accepts the quantity (#1304).
- Owner decision: Correct behavior that contradicts documented or evident intent under the standing AGENTS.md CASA deviations rule (owner #1054).
- Evidence: `tools/simulation/simutil_graphics_oracle.py`, `casa_simutil_graphics.json.gz` and `test_simutil_graphics.py`.

Without an `ms`, `simutil.ephemeris` tests `self.totaltime > 0` before
converting it to hours. The constructor's own default is a quantity record,
`{'value': 0.0, 'unit': 'h'}`, so Python 3 raises `TypeError: '>' not
supported between instances of 'dict' and 'int'`. A supplied quantity such
as `{'value': 40.0, 'unit': 's'}` fails the same way, after drawing only
part of the figure.

casa-rs checks the quantity's value and converts a positive duration to
hours before drawing its observation bar. The default zero duration draws
no bar. The fixture retains CASA's raw failures separately from successful
numeric-zero controls. The positive-duration regression checks the full
curve and transit against the independent CASA control, and the bar's
width against the analytic 40 seconds. This corrects the default call and
the intended quantity input without changing the elevation calculation.

## `tsdimaging` crashes after gridding an empty POINTING table

- Status: corrected in the native task (#938 part 2)
- Affected code: CASA 6.7.6.14 `task_tsdimaging.set_beam_size`

With the POINTING rows removed from the total-power oracle's MS, CASA grids
from the FIELD direction and writes both image products. Its subsequent
raster-sampling step raises `ValueError: not enough values to unpack
(expected 2, got 0)`, leaving the image without the normal weight mask.
The native task completes the FIELD fallback, writes the weight-median mask,
and leaves the restoring beam unset when there is no measurable raster.
`tsdimaging_pointing_oracle.py` retains the raw exception and raw image, then
calls CASA's unchanged `do_weight_mask` as a completion control. Native image
and weight agree with that control to 2.1e-7 normalized RMS.

## `tsdimaging`'s empty antenna selector can include cross-correlations

- Status: the accepted simulation core selects autocorrelations (#938)
- Affected code: CASA 6.7.6.14 `task_tsdimaging` data selection

CASA forwards an empty antenna selection to the imager without the `&&&`
autocorrelation restriction; a nonempty antenna receives that restriction.
Later beam estimation explicitly selects autocorrelations. The native
single-dish task consistently grids autocorrelations, including when the
antenna parameter is empty. A cross-correlation is not a total-power
spectrum. This follows the approved core's autocorrelations-only decision;
interferometric imaging remains the separate tclean operator.

## An overflowing FIELD ID can select field zero

CASA's `MSFieldGram.yy` converts decimal FIELD ID tokens using `atoi`.
On the two-field selection fixture, stock CASA 6.7.6.14 reads the 322
rows of FIELD_ID 0 for `field='4294967296'`, which exceeds the column's
signed 32-bit range. Native tclean rejects an overflowing ID before
looking it up in FIELD, so it cannot select an unrelated field.
[Issue #54](https://github.com/bglenden/casa-rs/issues/54) and
[the casacore FIELD grammar](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/ms/MSSel/MSFieldGram.yy).

## A reversed feed interval aborts MeasurementSet selection

With FEED_ID 0 and 2 present, CASA 6.7.6.14 `split(feed="2~0&&")` aborts
the Python process. The feed grammar builds an array with negative length
and the uncaught `ArrayShapeError` terminates the process.

The native transform checks the range before reading MAIN. It returns a
feed selector error and leaves the input and output paths untouched (#1614).

## Transform correlation arrays can disagree with their polarization metadata

On a MeasurementSet with correlations XX, XY, YX and YY, CASA 6.7.6.14
`split(correlation="YY,XX")` and `mstransform(correlation="YY,XX")` write
visibility and flag arrays in YY, XX order while POLARIZATION labels them
XX, YY. `getCorrMaps` sorts the metadata indices, and the visibility
iterator gets its slices from the parser's original order.

CASA 6.7.6.14 `hanningsmooth(datacolumn="data", correlation="YY,XX")`
also swaps the parallel hands under unchanged XX, YY labels. A 120-row,
32-channel test used constant XX = 10 + 2i and YY = 6 − 2i. CASA's
`ms.selectpolarization(["Q"])` followed by `getdata(["data", "flag"])`
reads −2 − 2i in all 3,600 unflagged samples. The expected (XX − YY) / 2
is 2 + 2i. The wrong sign persists in all 320 unflagged samples after
`split(datacolumn="data", width=2, timebin="60s")`. CASA with `"XX,YY"`
and the native task with either order give the expected sign before and
after averaging.

Selecting XX, XY and YY can leave CORR_TYPE and CORR_PRODUCT undefined in
an otherwise readable output. `fillPolTable` returns early for a partial
selection of more than two products, and the caller continues writing.

The native transform uses the original stored axis order for both metadata
and arrays and writes complete metadata for every selected subset (#1614).

## Transforming an MS can omit defined FLAG_CATEGORY arrays

CASA 6.7.6.14 `split` and `mstransform` leave FLAG_CATEGORY undefined for
an input with defined cells of shape (four correlations, eight channels,
two categories). The rank check in
`MSTransformManager::checkFillFlagCategory` compares the entire shape with
the scalar 3.

The native transform preserves defined category flags and slices their
correlation and channel axes with the other MAIN arrays (#1614).

## A bare FIELD escape can silently change the selection

Outside a quoted pattern or slash regex, the casacore FIELD scanner prints
the backslash and consumes the next non-newline byte without adding it to
the selector.
On the two-field selection fixture with names `Alpha.1` and `Alpha2`,
stock CASA 6.7.6.14 reads the same 322 rows for `\xAlpha.1` as it does
for `Alpha.1`. It likewise reads the same 736 rows for `\qAlpha2` as it
does for `Alpha2`. Stock tclean proceeds to image the first selection.

Native tclean explicitly rejects the invalid bare term before selecting any
rows. This keeps an unintended prefix from changing the user's selection.
[Issue #54](https://github.com/bglenden/casa-rs/issues/54) and
[the casacore FIELD scanner](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/ms/MSSel/MSFieldGram.ll#L63-L69).

## Roundoff in direction regridding can enlarge a CLEAN mask

On `refim_eptwochan.ms`, use a standard natural-weighted 32 × 32 Stokes I
MFS image with 8 arcsec cells and the binary mask
`box[[10pix,10pix],[21pix,21pix]]`. Shift only the saved mask's first
reference pixel from 16 to 16.5. The direction map is exactly
`(x, y) → (x + 0.5, y)`. Linear interpolation then gives 156 positive
pixels, at `x=9..21` and `y=10..21`.

Stock CASA 6.7.6.14 produces 172 positive pixels. Its default
decimation-10 direction mapping and linear interpolation give 16 samples
from 6.39e-14 to 2.03e-12 just outside that rectangle, on analytically
zero rows. `SDMaskHandler::fillMask` includes every positive sample.
Calling CASA's same linear image regrid with decimation 1 changes the
extra support and leaves 166 positives.

Native tclean uses the exact affine direction map for a shared tangent
plane. It samples signed mask values before taking positive support.
Both native solvers match CASA when CASA reads the analytically aligned
156-pixel support. The direct CASA result with the rounding-only pixels
leaves the Högbom products other than the mask unchanged within rounding.
It changes the two-iteration MEM model by 0.315 normalized RMS and the
restored image by 0.00389. The added pixels have zero analytical support and their locations follow
roundoff in the coordinate grid.

[Issue #823](https://github.com/bglenden/casa-rs/issues/823) and
[the casacore coordinate-grid interpolation](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/images/Images/ImageRegrid.tcc#L1392).

## Expanding a CLEAN mask can drop its direction and validity

For a continuum mask used on a cube, CASA's
`SDMaskHandler::expandMask` creates a temporary image with the output
direction coordinates, then copies the input mask's raw pixels into it.
Casacore's `Lattice::copyDataTo` leaves the input coordinates and default
pixel mask behind.

In the natural-weighted two-channel `refim_eptwochan.ms` cube, stock CASA
6.7.6.14 expands the half-pixel shifted continuum mask to 144 pixels per
channel. These are exactly the unshifted rectangle. When an aligned
input contains one default-invalid positive pixel, CASA keeps that pixel
on both channels.

Native tclean uses the saved direction grid and default validity before
expanding support. Its shifted result contains the 156 analytically
positive pixels on each channel, exact against CASA given the aligned
156-pixel support. It excludes the default-invalid pixel on both channels.

[Issue #823](https://github.com/bglenden/casa-rs/issues/823) and
[the casacore pixel-copy implementation](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/lattices/Lattices/Lattice.tcc#L290).

## A sky polygon just outside the image can mask its first column

On the natural-weighted 32 × 32 Stokes I MFS `refim_eptwochan.ms` fixture,
a saved J2000 polygon projects wholly left of the image. Its vertices in
pixel coordinates are `(-0.6, 2.2), (-0.2, 2.5), (-0.2, 9.7), (-0.5, 10.2)`.
No pixel centre lies inside. Stock CASA 6.7.6.14 nevertheless fills
column zero at rows 3 through 10 and performs five Högbom iterations.

`LCPolygon::truncateEnd` converts its fractional upper coordinate to an
integer toward zero. When the upper crossing lies between −1 and 0, it
becomes 0 and admits the first column. The near-integer branch also
converts a crossing near −1 toward zero after adding 0.1. Native
tclean floors both upper-bound branches before clipping. A wholly outside polygon therefore produces
an empty mask and stops with code 7, as stock CASA does when the polygon
is farther outside. Ordinary off-grid, partially clipped and
pixel-boundary polygons retain CASA's exact support.

The same clipping defect affects fractional CRTF pixel boxes. For
`box[[-0.6pix,5.2pix],[-0.2pix,10.7pix]]` and one whose upper x bound
is −0.999999, stock CASA paints column zero at rows 6 through 10.
Both native masks are empty and return stop code 7. The ordinary
fractional, near-integer and partly clipped controls retain CASA's support.

The same truncation can include a pixel outside a polygon wholly inside
the image. For `poly [[0.25pix,0.25pix],[2.25pix,0.25pix],[0.25pix,2.25pix]]`,
the right crossing on row 2 is at x = 0.5, or −0.5 relative to the
polygon's first candidate column at x = 1. CASA 6.7.6.14 admits pixel
(1, 2) by truncating −0.5 to 0. On the transposed image fixture it reports
20 samples, including ten across the Stokes and frequency planes at
(1, 2). Native `imstat` selects the ten samples at (1, 1), the only
direction pixel centre within the polygon.

[Issue #823](https://github.com/bglenden/casa-rs/issues/823),
[Issue #1021](https://github.com/bglenden/casa-rs/issues/1021), and
[casacore's upper crossing bound](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/lattices/LRegions/LCPolygon.cc#L198-L208).

## PCO pixel to world returns NaN on the central meridian

- Date noted 2026-11-15
- Status corrected in casa-rs (#1101, #1494)
- Affected code WCSLIB 8.2.2 `pcox2s` in CASA 6.7.6.14

Run `tclean` on `refim_twochan.ms` with `projection="PCO"`, a 100 × 100
image, 8″ cells and phase centre `J2000 19:59:28.500 +40.43.37.50`. The dirty
peak is at pixel [50, 53]. CASA's `coordsys.toworld` returns NaN in both
sky coordinates there. Pixel [50, 50] and the off-meridian [50.001, 53]
have finite coordinates. CASA's `coordsys.topixel` places the known
sky direction, the reference longitude at the reference declination plus
24″, at [50, 53]. CASA shows this behaviour when reading either a CASA
or a casa-rs image with the same PCO record.

At zero intermediate x, WCSLIB initializes both residuals to zero and
divides one by their difference in the first weighted interval step.
The native inverse solves for the same sky with a finite latitude. On
the central meridian the projected latitude is the native latitude.
The frozen PCO checks verify both offset signs using CASA's finite
world-to-pixel direction and compare ordinary pixels in both directions.
The projection and parameters remain CASA-readable and image products
agree at the original tolerance. [WCSLIB 8.2.2 source](https://www.atnf.csiro.au/computing/software/wcs/wcslib-releases/wcslib-8.2.2.tar.bz2)


## WCSLIB versions choose different longitudes at an exact native pole

For CAR and CEA with celestial reference `[0°, -1°]`, the sky direction
`[180°, -89°]` is the native south pole. WCSLIB 8.4 returns native
longitude 0° for this input, and 8.9 returns 180°. The grouped
degree-to-radian factor in 8.9 changes the sign of a roundoff residual
in the longitude calculation. Both pixels represent the same pole on
the sky. casa-rs uses the grouped factors and tests that the casacore
pixel from either convention maps back to the same sky direction.
Points on either side of the pole still match casacore in both pixel
coordinates at the original tolerance.

[WCSLIB 8.4 source](https://www.atnf.csiro.au/computing/software/wcs/wcslib-releases/wcslib-8.4.tar.bz2)
and [WCSLIB 8.9 source](https://www.atnf.csiro.au/computing/software/wcs/wcslib-releases/wcslib-8.9.tar.bz2).

## Mosaic and W projection drop negative Taylor moments with empty cross-hands

In CASA 6.7.6.14, `MosaicFT::getImage` and `WProjectFT::getImage` check
`max(weights) == 0.0`
to decide whether all gridded weights are zero. The imaging weights start
nonnegative, but `MultiTermFTNew` multiplies by a signed spectral offset
for odd Taylor terms. Negative parallel-hand sums and zero sums on
unobserved cross-hands have a maximum of zero. This skips the FFT and
drops the whole dirty or PSF moment. The signed sum of weights still reaches disk, as does the separate
sensitivity image in a mosaic.

For `mtmfs_polarized.mosaic_IQUV` (`refim_mawproject.ms`, SPW 1,
two terms), stock CASA writes a zero `.psf.tt1` and `.residual.tt1`
despite a negative `.sumwt.tt1`. The same request in IV retains both
terms and gives a central PSF first moment of about −8.01e−8. The
narrowband principal spectral coefficient is poorly constrained. The
same behavior also occurs across SPWs 0, 1 and 2, where the IV run has
usable frequency coverage and the central PSF first moment is about
−0.0196. A reference frequency of 1.4 GHz makes the total first moment
positive on those three SPWs and the stock IQUV run retains it.

The same SPW 1 request with `gridder='wproject', wprojplanes=16` drops
the odd PSF and residual moments in IQUV and retains them in IV. The
native I and V Taylor products and controller agree with that stock IV
run. With four observed correlations, the W-projection IQUV control on
`refim_point_linRL.ms` agrees directly with stock CASA.

casa-rs keeps nonzero signed moments for both gridders, so
requesting additional empty Stokes planes cannot erase valid data. Its
I and V products agree with stock CASA's IV controls, and it leaves Q and
U data and models zero. The shared PSFs, sensitivities and sum-of-weights
tables still cover all four Stokes planes. [Imaging issue #1112](https://github.com/bglenden/casa-rs/issues/1112)


## Polarized AW projection publishes the first correlation sensitivity

CASA 6.7.6.14 computes the mean of the complex weight transforms across
polarizations in `AWProjectWBFT::makeWBSensitivityImage`. The accumulator
is a separate matrix. It never replaces the first plane of the input
lattice, so the subsequent loop takes the magnitude of the original
first plane and copies it into every output polarization.

With `refim_mawproject.ms` (RR and LL), `gridder='awproject'`,
`wbawp=True`, `conjbeams=True`, `psterm=False`, both PA steps at 360,
`imsize=512`, `cell='10arcsec'`, two Taylor terms, `reffreq='1.4GHz'`,
`stokes='IQUV'` and `pblimit=0.1`, this changes the common weight image
by about 4.4% NRMS and changes the valid PB support. The request uses the
phase centre and field selection of `test_widefield_wbaproj_mtmfs`. A native probe that
takes only the first correlation reproduces the stock products and
controller with the same cache. The same first-correlation behavior is
also verified on the four-correlation `refim_point_linRL.ms` fixture.

The native AW path combines the parallel-hand transforms for the common
IQUV sensitivity. Its Stokes I images, normalized weights and masks
agree with a separate stock Stokes I run, which combines both parallel
hands on one grid plane. The first-correlation rule for the published
Taylor sum of weights follows CASA. It makes the IQUV sum of weights
half the Stokes I sum for the equal-weight RR and LL case. Compare the shape
of higher weight terms after dividing by their published sums.
[Imaging issue #1112](https://github.com/bglenden/casa-rs/issues/1112)

## Linear mosaicking counts weights for masked restored pixels

In CASA 6.7.6.14, `LinearMosaic::addOnToImage` applies the restored image's
mask to the weighted signal and uses the primary beam's mask for the
coverage. With a constant 1.5 restored image and a primary beam of 0.5,
masking only the restored pixel gives zero signal and a coverage weight of
0.25. In an overlap, that weight dilutes the flux from a valid pointing.
With a 6 × 5 pointing aligned in a 10 × 6 output, CASA's copy path can
carry both values through a pixel masked in both inputs. At the masked
pixel in the same constant example it wrote 3 and 0.25.

casa-rs uses both masks for both contributions. A pixel masked in either
input contributes neither signal nor coverage, and valid pointings still
contribute there. [Imaging issue #1515](https://github.com/bglenden/casa-rs/issues/1515)

## Linear mosaicking loses coverage on the same sky grid

The [R1.1 decision](https://github.com/bglenden/casa-rs/blob/main/suites/perf/imager/evidence/issue1517-linearmosaic.md#r11-decision)
retains the union of valid coverage on equivalent grids. Silent removal
of valid pixels changes the scientific result.

CASA 6.7.6.14's five `test_tool_linearmosaic.py` cases use two pointings
with the same 1024 × 1024 × 3 grid. Both image masks equal their beam
masks. The tests sample the source centre, where both implementations
agree. The full images expose two separate problems.

* In a fresh mosaic, `LinearMosaic::makeEmptyImage` represents the
  reference right ascension as −1.0494882958398402 rad. The input uses
  5.233697011339746 rad. These denote the same longitude, but the
  coordinate comparison in `ImageRegrid` sends the inputs through linear
  interpolation. At mask edges it rejects 2,646 and 2,572 valid beam
  samples respectively. Summing the two regridded beams reproduces
  CASA's flat-noise weights to 2.51e-8 normalized RMS. Adding exactly
  2π to the output longitude before regridding restores every sample.
  Forcing interpolation with the corrected longitude reintroduces losses.
  The fresh mosaics lose 3,294 samples with positive combined coverage.
* Adding the second pointing to a copy of the first produces accurate
  stored values but leaves the first mask on the signal and weight
  images. It conceals 156,155 samples with positive combined coverage.
  CASA also omits the brightness unit on new signal and Sault images.

casa-rs adds valid contributions directly on the common grid, exposes
the combined weights and preserves Jy/beam on signal and Sault images.
All 15 arrays match independent double-precision sums within 5.84e-8
normalized RMS, with identical nonzero support. The
[reproducer](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/linearmosaic_oracle.py) records the raw
CASA comparisons and the longitude control for
[#1517](https://github.com/bglenden/casa-rs/issues/1517).

## `bandpass` suppresses its runtime exceptions

- CASA version: 6.7.6.14
- Affected code: `casatasks/private/task_bandpass.py`, `bandpass`

Calling `bandpass` with `field='missing-field'` on an otherwise valid MS
logs the C++ selection exception but returns a dictionary with an empty
`solve_tables` instead of raising it.
The task's `finally` block returns `mycb.returndict()`, suppressing any
exception from selection, solving or writing. The existing caltable survives
this selection failure. casa-rs preserves that product and raises its existing
execution error so a failed calibration is visible to a calling script.
`tools/casa-compat/calibration_lifecycle_oracle.py` exercises both outcomes.

## `gaincal` can append rows without storing their gain parameters

- CASA version: 6.7.6.14
- Affected code: `SolvableVisCal::storeNCT`, `TableCopy::copyRows`

Create a G table with ten rows, remove `CPARAM` with the table tool, then
run `gaincal(append=True)` on the same input. CASA succeeds and leaves twenty
rows without a `CPARAM` column: copying common columns silently discards the
new gain solutions. casa-rs refuses this incompatible append schema and
preserves the previous product. Losing scientific values is not a useful
compatibility behavior. `calibration_lifecycle_oracle.py` reproduces both
outcomes; `output_lifecycle` checks the native refusal and preservation.

## Appending a first gain or B table tries to open nonexistent spectral metadata

- CASA version: 6.7.6.14
- Affected code: `SolvableVisCal::discernAndSetSolnFrequencies`

With `append=True` and an absent caltable, the frequency precheck opens
`caltable/SPECTRAL_WINDOW` unconditionally and fails. This precedes
`storeNCT`, whose append logic checks whether the destination is readable
and otherwise writes a new table. casa-rs follows that latter intent:
append creates a first table, then requires compatible metadata for later
appends. A solve without successful solutions still creates nothing.
`calibration_lifecycle_oracle.py` records CASA's failure (suppressed by the
bandpass wrapper) and native creation on otherwise identical valid inputs.

## `table.summary(recurse=True)` use-after-free and `statistics` `NaN` ordering

In CASA 6.7.6.14, calling `tb.summary(recurse=True)` on a table with a `Table:`
subtable keyword passes a destroyed `String` buffer when recursing into subtable
paths in `TableProxy::printValueHolder`, aborting with a `UnicodeDecodeError` or
corrupted path. Calling `tb.statistics` on floating columns containing `NaN` also
violates strict weak ordering in casacore's `GenSort::kthLargest`, making `median`,
`medabsdevmed`, `quartile`, `min`, and `max` depend arbitrarily on input array index
positions.

casa-rs safely canonicalizes and deduplicates `Table:` keyword subtable paths in
`tb.summary(recurse=True)` without invalid memory access, and in `tb.statistics`
ignores `NaN` for `min`/`max` while returning `NaN` deterministically for moments
and order statistics on `NaN` inputs. [Table tool issue #1028](https://github.com/bglenden/casa-rs/issues/1028)

## Calibration append accepts NumPy booleans in validation but rejects them in C++

- CASA version: 6.7.6.14

`gaincal(..., append=numpy.bool_(True))` passes the generated `cBool`
validator, which explicitly accepts `bool` and `numpy.bool_`. The unchanged
scalar reaches `calibrater.setsolve`, whose SWIG bool conversion raises
`TypeError` instead of appending. The existing calibration table is unchanged.
The same call with builtin `True` succeeds.

casa-rs converts the valid NumPy scalar to a native boolean and appends the
same solutions as builtin `True`. This follows the validator's declared
domain. `tools/casa-compat/calibration_lifecycle_oracle.py` reproduces the
CASA error and compares the two native append products. Invalid boolean
arguments retain the native exception policy documented in
`docs/python/api.md`.

## `polfromgain` can leave an incomplete corrected gain table

CASA 6.7.6.14 copies the input gain table to the requested destination before
correcting it. With an unflagged nonfinite gain in a fitted antenna, the task
raises `Spurious fractional polarization!` and leaves the copied table behind.
Casa-rs stages the correction and publishes the result only after it succeeds.
The paired regression checks the exception and the native destination state.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/polfromgain_oracle.py)

## Leakage application can correct the wrong correlations or abort on a malformed table

CASA 6.7.6.14 applies the linearized leakage correction to positional slots
in a four-product visibility vector. With `CORR_TYPE=[XX, YY, XY, YX]` and
consistently reordered MAIN cells, it modifies `YY` and leaves `YX` without
its correction. Casa-rs resolves the products from `CORR_TYPE` and applies
the correction and flag dependencies to the corresponding cells.

A `D Jones` table with one receptor in each `CPARAM` and `FLAG` cell causes
CASA to abort with `ArrayShapeError`. Casa-rs returns a catchable error with
the offending calibration row and shape.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibration_leakage_apply_oracle.py)

## `polcal` can change the measured cross-hands when referencing a singular leakage fit

CASA 6.7.6.14's `Dlls` solver calls `LSQFit::invert` with rank-deficient
factorization disabled and continues to solve if the factorization fails.
It then subtracts the reference antenna's first leakage term and adds its
conjugate to the second receptor. This offset can change the fitted visibilities
when the parallel-hand model amplitudes differ.

For the paired linear-feed `solint='int'` fixture, the CASA table gives a
cross-hand normalized RMS residual of 0.209 against the planted measurements.
Casa-rs resolves the rank deficiency with the requested first-receptor
reference constraint in the fit and gives a residual of 8.60e-7. Both fits
preserve the requested zero first receptor on the reference antenna.
CASA also shifts the numeric values of flagged cells when changing
reference antennas. Casa-rs writes zero to flagged cells. The paired
test compares flags and valid coefficients and applies both products.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/polcal_leakage_solve_oracle.py)

## The last cross-hand model can suppress a `polcal` position angle solution

CASA 6.7.6.14's joint leakage and angle modes fit a complex source multiplier
across all usable measurements in an interval. `DJones::guessPar` uses it
only if the final inspected model correlation has nonzero amplitude. A
`Df+X` or `Dfgen+X` interval with polarized source information in seven
channels reports a zero angle when an eighth channel has zero cross-hand
model and comes last. Reversing the same data and model reports the fitted
angle again.

Casa-rs applies the phase from the constrained fit in both orders. An empty
fit retains the identity angle correction.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/polcal_joint_leakage_oracle.py)
· [Full Jones oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/polcal_general_leakage_oracle.py)

## A flagged channel shifts Stokes-I normalization to other channels

In CASA 6.7.6.14, `VisEquation::divideByStokesIModel` advances the visibility,
model and weight pointers only when a channel has unflagged parallel hands
and positive model intensity. A skipped channel shifts which samples the
later channels' normalization factors modify. In a circular-feed
`polcal(poltype='PosAng')` solve with channel-dependent flux and position
angle changing in time, flagging channel 0 changes the fitted position
angles on channels 1 and 2.

Casa-rs computes Stokes I from each channel's own model and scales only that
channel's data and weights. Changing the flag on channel 0 leaves the
solutions in the other channels unchanged in this fixture.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/polcal_position_angle_oracle.py)

## Linear polarization fitting can report a solution without angle coverage

In CASA 6.7.6.14, a linear-feed `Xfparang+QU` solve with equatorial antenna
mounts and a constant source model can pass the count of time segments even
though every segment has the same feed parallactic angle. In this case the
least-squares fit can report zero Q and U and write unflagged channel phases
that depend on rounding in the cross-hand averages. The same constant-angle
case in the circular basis already raises a singular-fit error.

Casa-rs detects the rank deficiency of the linear source fit and raises a
catchable error before writing an unconstrained calibration table.

The separate `gaincal` `XY+QU` modes accept two preaveraged segments in
CASA, which can produce a numerical Q/U estimate even though the source
model has three unknowns. Casa-rs reports the same singular-fit error when
those two segments leave the source model underdetermined.

If only one usable segment survives in a gaincal solution channel, CASA can
write an arbitrary unflagged phase and use it in both channel ambiguity
tracking and the source fit. Casa-rs flags that channel and estimates the
source polarization and phase continuity from the constrained channels.

In the direct VI1 calibrater, default preaveraging can leave a single
measurement for the XY phase fit. CASA writes unflagged phases from the
underconstrained line fit, with zero Q and U. Casa-rs retains the table and
flags its unconstrained channels. In the VI2 amplitude-only circular-feed
case with constant cross-hand magnitudes, CASA's fitted phase depends on
roundoff in the complex division used to remove the input phase. Casa-rs
reports a neutral phase. The amplitude-only comparison with varying
magnitudes agrees with CASA. [Direct tool oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_xy_tool_oracle.py)

With broad angle coverage and a real polarized input, the shallow or steep
line fit can also receive an exactly constant imaginary or real component.
CASA's `Xfparang+QU` returns a phase 90 degrees away from the planted one
and near-zero Q and U for horizontal and vertical tracks in the paired
fixture. Casa-rs recovers the phase from the component with nonzero
variance.

In the circular basis, a single channel with both cross hands set to zero
can produce an unflagged NaN phase in CASA. The same NaN propagates into the
spectral window's fitted and returned Q and U. Casa-rs flags the
unconstrained channel and estimates Q and U from the remaining channels.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/polcal_parallactic_oracle.py)

## Direct position angle calibration aborts with an open MeasurementSet

CASA 6.7.6.14's `calibrater.posangcal([12.], tablein, tableout)` aborts with
an uncaught C++ string after opening a circular-feed MeasurementSet. The
failure occurs with valid G and D calibration tables on both visibility
iterators. An unattached tool returns `False`.

Casa-rs returns `False` while unattached and raises a catchable
`RuntimeError` while attached, before modifying or creating a calibration
table. The public `polcal(poltype='PosAng')` task is available for solving
and applying a position angle correction.
[Paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibration_polarization_workflow_oracle.py)

## Fitting through the legacy calibrater can crash without CORRECTED_DATA

In CASA 6.7.6.14, use `calibrater.setvi(old=True)`, open a MeasurementSet
without `CORRECTED_DATA` with `addcorr=False`, and select one populated field.
Calling `calibrater.modelfit([], niter=0)` exits with a segmentation fault.
The `uvmodelfit` task opens with `addcorr=True` and initializes the column.

The native fitter reports an error when the corrected samples are missing.
The task initializes the column before fitting, as CASA does (#1520).

## Fluxscale negative and underdetermined spectral-fit orders

CASA 6.7.6.14 `fluxscale` allocates coefficient arrays with `fitorder+1`
entries before checking a negative order. With three valid spectral windows,
`fitorder=-1` logs "Using fitorder=1", then writes outside the zero-width
array and segfaults (isolated Python oracle exit 139). casa-rs implements the
advertised fallback to order 1 and allocates the corresponding two entries.

With two valid windows and `fitorder>1`, `SolvableVisJones::fluxscale`
advertises order 1 but leaves `myfitorder` at its initializer, zero. It fits a
constant instead. With three windows and degree 3 or 5 it returns an
underdetermined solution, including negative covariance diagonals; one probe
returned a cubic coefficient of 1560 and a covariance diagonal of -2.95e20.
casa-rs reduces the fitted degree to the number of valid windows minus one,
warns, and pads the requested coefficient/error vectors with zeros. Valid,
determined fits retain the requested degree and CASA's covariance convention.
The existing singular order-one behavior is retained.

For exactly determined fits, casacore `LSQFit::solve` subtracts accumulated
moments (`sum(w*y*y) - x*b + x*(N*x-b)`) and divides by at least one when
estimating residual scatter. Roundoff can become a positive uncertainty
although the data determine every coefficient exactly. A five-window degree-4
probe returned coefficient 24697.456405169 and uncertainty 0.0038844, and a
flux-density error of 6.1e-7. casa-rs retains zero residual uncertainty when
there are no residual degrees of freedom, extending its existing two-window
linear-fit convention. The oracle separately bounds these CASA artifacts to
1e-3 of the corresponding coefficient/flux scale and checks native zeros;
determined coefficients, covariance, and overdetermined uncertainties retain
their direct numerical comparisons. Existing stricter order-one checks remain.

Source: `synthesis/MeasurementComponents/SolvableVisCal.cc`,
`SolvableVisJones::fluxscale`, coefficient allocation and `myfitorder` branches.
Reproduction: `tools/casa-compat/fluxscale_oracle.py` builds the three-window
input; the negative-order crash must be run in a separate Python process.
Regression: `casa-calibration`'s spectral-fit tests and captured CASA gain data.

## Explicit gencal wildcards can index outside the calibration array

In CASA 6.7.6.14, `gencal(vis, caltable, 'amp', antenna='*', parameter=2.0)`
passes `-1` as an antenna index and aborts in `ArrayBase`. With `spw='*'`
CASA similarly passes a negative window index and segfaults. A negated
antenna clause such as `A1;!A3` can pass `-3` and abort after processing A1.

For the specified gain, phase, delay and opacity types, casa-rs treats each whole-axis
`*` as that axis's empty selector, which broadcasts the value. It refuses a
negative antenna index before publishing the table, preserving any existing
product. The paired `calibration_gencal_specify_oracle.py` compares the wildcard
results to CASA's empty selectors and checks safe rejection of the negated
clause (#32).

The legacy `antposvla` path also aborts with an empty antenna selector when
logging an element of the empty antenna array. Casa-rs safely rotates the
first offset triple and broadcasts it to all antennas. Explicit antenna
selections retain CASA's repeated in-place rotations when the parameter
vector cycles. The paired
`tools/casa-compat/calibration_gencal_antpos_oracle.py` checks both forms (#32).

## A one-receptor SYSPOWER shape aborts switched-power calibration

On CASA 6.7.6.14, `gencal(caltype='rq')` with one receptor per SYSPOWER
array aborts in `ArrayBase::validateConformance`. Casa-rs validates each
input shape and raises an error before publishing the calibration table.
The switched-power oracle checks the isolated CASA abort and native refusal
on the same MeasurementSet (#1535).

CASA also uses the first scan from an empty selection when a SYSPOWER
timestamp falls between visibility scans. The reference case records scan 0.
Casa-rs records the calibration table's unknown scan value, `-1`, and keeps
the power sample and its original time.

## Opacity priors can index a nonexistent second receptor

CASA 6.7.6.14 constructs a scalar solution for `gencal(caltype='opac')`.
Selecting the second receptor with `pol='L'` or both with `pol='X,Y'`
terminates the Python process in the calibration array slicer. Casa-rs raises
a task error and preserves an existing table. The empty selector, `R` and
`X` select the scalar value.

Source: `synthesis/MeasurementComponents/SolvableVisCal.cc`,
`SolvableVisCal::specify`. The paired
`tools/casa-compat/calibration_gencal_opacity_oracle.py` runs the CASA probes
in isolated processes and checks native table preservation (#32).

## Legacy iterative leakage solving can terminate the Python process

CASA 6.7.6.14 accepts `calibrater.setsolve(type='D')` and `type='Dgen'`
with `setvi(old=True)`, then segfaults in `solve()` on the circular-feed
cross-hand fixture. The direct leakage oracle verifies that setup succeeds
before each isolated CASA crash. Casa-rs uses its native iterative solver
on the same selected dataset, and verifies the solutions, flags and formal
errors against CASA's working VI2 path. CASA's `DLLS` and `DfLLS` solvers
produce tables in both iterators.

## Fluxscale history can contain uninitialized object identifiers

`MSHistoryHandler::addMessage` writes every required HISTORY column except
`OBJECT_ID`. Repeated CASA 6.7.6.14 fluxscale calls return arbitrary integers
there (one run produced -1045601744 and 32549); freshly allocated storage can
instead read as zero. casa-rs initializes this required field to zero. The
oracle compares all other history content, checks the native zero, and treats
the current timestamp and implementation version as process-specific metadata.

CASA 6.7.6.14 also accepts `refspwmap=[]` at the Python boundary but indexes
element zero unconditionally in `SolvableVisJones::fluxscale`, causing a
segfault. Native empty mapping means identity, as `refspwmap=[-1]` does.

## Fluxscale listfile can overwrite scientific table files

CASA 6.7.6.14 opens `listfile` with `ofstream` truncation without checking
whether it names a file inside the input MS, input caltable or output product.
Such a path can overwrite a scientific table file. Stream failures are also
unchecked, so the task can report success without producing the listing.
casa-rs refuses overlapping listing/product paths before mutation and reports
listing write errors. This preserves data and implements the requested file
output rather than silently losing it. Source: `SolvableVisJones::fluxscale`,
the `oListFile` stream blocks. The direct calibrater writes the listing before
publishing or appending to the caltable, so retrying after a listing error
does not duplicate rows. The direct oracle checks the pinned success with a
directory as the listing path and native preservation of an existing table.

## `tablerow.__getitem__` process abort in CASA 6.7.6.14

In CASA 6.7.6.14, indexing a `tablerow` accessor via `r[rownr]` (including valid
and out-of-range row indices, e.g. `r[0]` or `r[10]`) terminates Python with
segmentation fault (signal 11, exit code 139) inside the SWIG `casac::tablerow`
wrapper (`__getitem__`), even though `r.get(rownr)` and `len(r)` succeed.

casa-rs implements `tablerow.__getitem__` safely under the GIL-detached Rust
table accessor, supporting negative indices, slices, and sequences of row
indices, and raising `IndexError` cleanly on out-of-range indices.
[Table tool issue #1028](https://github.com/bglenden/casa-rs/issues/1028)

## `table.fromASDM` can report success after discarding XML values

In CASA 6.7.6.14, call `table().fromASDM("out.table", "Scan.xml")` with
`<ScanTable><row><scanNumber>12</scanNumber></row></ScanTable>`. The
table contains one row but its `scanNumber` is 0. The legacy SAX code
only enables its value callback for fields listed in a working directory
file named `taglist.txt`; even with the tag in that file, this build
did not store the value. With a nonexistent XML file CASA returns
`True` and creates no table.

casa-rs uses the same ordered column descriptions and converts the XML
values directly. It reports invalid or unreadable input before replacing
the destination. The ASDM XML converter reads one table at a time; it
does not import ASDM datasets or their binary data. See #1028.

## FITS `TNULL` cards can disappear from `table.fromfits` output

CASA 6.7.6.14 preserved the integer -32768 in a FITS `1J` column but
did not add a `NULL` column keyword for its `TNULL2 = -32768` card.
`FITSTabular::nullsFromHDU` looks up each indexed card with a
zero-based column index. casa-rs preserves both the unscaled integer
cell and the matching null marker so readers can interpret it. See #1028.


## The Python callibrary reader executes calibration-library file contents

CASA 6.7.6.14 builds and executes a Python statement from each record line in
`casatasks.private.callibrary.callibrary.read`. A file can run arbitrary
Python in the calling process. The casa-rs helper accepts the historical
record literals and rejects executable expressions. It clears any partial
records and reports the line using the malformed-library error path.

## Callibrary joint scan maps mark other observations unavailable

- Status: corrected under the standing evident-intent rule (#1518)
- Affected code: CASA 6.7.6.14 `CLPatchPanel` MS constructor, missing-scan catch.

With scan 1 in observation 0 and scan 2 in observation 1 in both the MS and
G table, `obsmap='self' scanmap='self'` skips all calibration. The constructor
tries each requested scan within each calibration observation. When a scan
is absent in the current observation, it calls `recordBadMSIndices(reqMSobs,
theseMSscan, ...)`, marking that scan bad in every requested observation,
including the observation where the scan exists. With an existing corrected
column, CASA leaves its values and weights unchanged; ordinary calflag adds
no flags. This contradicts the explicitly independent observation/scan maps.

casa-rs checks availability within the actual joint mapped context and
calibrates its valid buffers. The public task oracle retains the raw CASA
result and compares native output to an independent CASA control with two
explicit library slices, `obs='0' scan='1'` and `obs='1' scan='2'`, retaining
both self maps and the identical input MS/calibration table. That control
matches native corrected data, flags and weight/sigma columns. Missing joint
contexts still use the ordinary unavailable-calibration rules. No tolerance
is relaxed, and this correction is separate from same-input task matches.

## Gaincal can crash while opening a tracked virtual image

On Linux, CASA 6.7.6.14 saved a virtual GridFT image with
`tclean(phasecenter='TRACKFIELD', savemodel='virtual')` on an MS with an
attached Uranus ephemeris. Calling `gaincal` on that MS terminated Python
with signal 11. CASA wrote a nonconstant prediction to `MODEL_DATA` when
`savemodel='modelcolumn'` used the same image settings and visibilities.

casa-rs reads the saved source, tracking epoch and image direction and
evaluates the tracked prediction in the visibility buffer. The
`gaincal_oracle.py --case ephemeris` fixture compares native gains and
downstream application from the virtual image to CASA gains and
application from its scratch prediction. It also covers a tracked mosaic,
an external ephemeris table and moving-field parallactic angles. See #30.

## Empty or ragged nested sequences in quantity records crash or corrupt values

- Status: CASA crashes or truncates/zero-pads data; casa-rs refuses the inputs (#1170).
- Affected code: `casatools` Python-to-`Variant` / `QuantumHolder` record conversion.

In CASA 6.7.6.14, `qa.quantity({'value': [[]], 'unit': 'm'})` terminates Python
with a segmentation fault (exit code 139). For ragged nested floating-point
lists, CASA silently discards trailing elements in longer rows (`[[1.0, 2.0],
[3.0]]` becomes `array([[1.], [3.]])`) or zero-pads shorter rows (`[[1.0], [2.0,
3.0]]` becomes `array([[1., 0.], [2., 3.]])`).

casa-rs checks nesting depth and row shapes in `frontends/casars-python/src/convert/mod.rs`
and rejects empty or ragged nested Python sequences with CASA's catchable
`Illegal Quantum record in QuantumHolder::fromRecord` `RuntimeError` instead of
crashing or corrupting values (#1252, #1170).


## Component record imports announce Stokes but store an unknown polarization

CASA 6.7.6.14 `cl.add` and `cl.fromrecord` accept a flux record with four
values and no `polarisation` or `error` field. `FluxRep::fromRecord` logs
"Using the default of Stokes", then overwrites that default with its local
`UNKNOWN_POLARISATION` enumerator. `getcomponent` consequently reports
`polarisation='Unknown'`. A real-valued error vector instead makes the import
fail because the local enumerator is still unknown.

casa-rs retains the announced Stokes basis for accepted records, preserving
all four flux values. It preserves CASA's rejection of the real error-vector
form. This avoids storing an unusable polarization label or losing the
component's numerical values. The correction follows the standing owner
rule in `AGENTS.md` for behavior that contradicts CASA's evident intent;
there is no new owner exclusion.

Evidence: `tools/simulation/componentlist_record_spectra_oracle.py`,
`casa_componentlist_record_spectra.json` (`missing_pol_no_error`), and
`test_componentlist_records.py` (#1252).

### Gaussian component record imports abort on invalid axes or position angles

CASA 6.7.6-14 `cl.add(record)` terminates the process with SIGABRT when a
Gaussian record has zero or negative axes, a minor axis longer than its major
axis, or a position angle outside ±360 degrees. `GaussianShape::fromRecord`
constructs the shape before rejecting these values, and its constructor's
`AlwaysAssert(ok())` escapes the tool boundary.

casa-rs rejects the invalid component with a catchable `RuntimeError` before
appending it. Valid components retain CASA's geometry and position-angle
normalization. This follows the standing rule to correct CASA crashes; callers
retain their existing list and Python session. The isolated CASA subprocess
receipts are in
`frontends/casars-python/python/tests/data/casa_componentlist_record_validation.json`,
regenerated by `tools/simulation/componentlist_record_validation_oracle.py`.
## Duplicated `imstat` axes crash CASA

- Status: CASA aborts; casa-rs refuses the request (#977).
- Affected code: `casatools` image statistics, `ImageStatsCalculator::statistics`.

In CASA 6.7.6.14, `imstat(imagename, axes=[0, 0])` aborts the Python process
(SIGABRT, exit 134) inside the statistics calculation; the same happens for any
duplicated axis. An out-of-range or negative axis is refused with the catchable
`Invalid cursor axes: [4].` instead, so the crash on duplicates is an
uncontrolled path, not a policy.

casa-rs refuses a duplicated axis with `Invalid cursor axes: [0, 0]: an axis
is named twice; CASA 6.7.6.14 aborts on it` (libs/casa/casa-imageanalysis/src/analysis/regions.rs,
`parse_axes`), keeping every other axes form CASA accepts, including the
minimum-forms `-1` for all axes (#977).

## Replacing one Multi-MS model can remove another partition's Fourier grid

In CASA 6.7.6.14, split an MS with `partition(separationaxis='baseline', numsubms=2)`,
then write an image with `ft(mms, field='0', model=...)`. The two physical
SOURCE records can name the same Fourier image. Replacing the model on the
first partition removes that image. A subsequent `uvsub` on the other
partition fails to open the image its record names.

casa-rs gives independent SOURCE or MAIN records their own Fourier grids.
Replacing one record leaves the other partition's grid and recipe
readable in CASA and casa-rs. Replacement also preserves retired grids
in SOURCE. SOURCE does not identify every MAIN that can still name an
older grid, including a MAIN with stale metadata after a failed write.
A replacement can remove a retired grid in its own MAIN directory after
checking the current model records. The standalone
`calibration_ft_oracle.py` fixture exercises the replacement sequence.

## `msmetadata.datadescids` drops earlier IDs for repeated setups

In `mssel_test_small.ms`, copy row 1 of `DATA_DESCRIPTION` to a new row 3.
Both rows describe spectral window 1 and polarization 0. CASA 6.7.6.14
returns only `[3]` for `msmetadata.datadescids(spw=1, pol=0)`. Selecting
MAIN by that ID misses all 529 rows that still reference ID 1.

casa-rs intentionally returns `[1, 3]`. Each matching row is a distinct
data description ID, even if MAIN does not yet reference it. Returning
all matches in row order agrees with `spwfordatadesc` and `polidfordatadesc`
and preserves the full selection. See
`test_msmetadata_datadescids_keeps_repeated_pairs_in_row_order`.

## TaQL derived geometry treats an ephemeris field offset as a direction

CASA 6.7.6.14 `msmetadata.phasecenter(field, epoch)` follows the attached
body and applies the field offset. The TaQL `mscal.hadec1()` and
`mscal.azel1()` functions use the stored `PHASE_DIR` directly for the same
field. For the Uranus fixture, `mscal.hadec1()` reports a declination of
0.00190 rad while the attached phase centre is near 0.20677 rad.

The calibration engine and diagnostics read the attached direction at the
requested epoch. The `calibration_ephemeris_geometry_oracle.py` fixture obtains
the per-epoch phase centres from CASA and evaluates CASA geometry on fixed
snapshots of those directions (#989).

## Rejected Tsys weight initialization can leave empty spectra

CASA 6.7.6.14 can add `WEIGHT_SPECTRUM` and `SIGMA_SPECTRUM` to a
MeasurementSet before rejecting `initweights(wtmode='tsys', dowtsp=True)`
with an invalid `gainfield` or interpolation setting. On that failure the
new columns have undefined cells and the original weights are unchanged.

casa-rs validates the setup before it creates either column, so a rejected
call leaves the original spectrum schema available for retry. The paired
`calibration_initweights_tsys_oracle.py` cases cover both setup errors
and the unchanged weight, sigma and flag values (#1524).

The public `calibrater.initweights('ones', spwmap=None)` call can also set
every weight to one before raising `SystemError`. casa-rs rejects the
malformed window map before updating any columns. The direct-tool oracle
checks both outcomes (#1524).

## `immath(mode="pola")` crashes with `UnboundLocalError` on unitless `polithresh`

- Status: CASA crashes with an uncaught Python `UnboundLocalError`; casa-rs accepts unitless thresholds in image brightness units (#977).
- Affected code: `casatasks/private/task_immath.py`, `_immath_new_pola`.

In CASA 6.7.6.14, when `mode="pola"` and `polithresh` is given without a unit
(e.g. `polithresh="0.1"`), `_immath_new_pola` skips creating the temporary
linear-polarization image `lpol` because `if (myqa.getunit(polithresh) != ""):`
wraps both unit conversion and `mypo.linpolint(..., outfile=lpol)`, yet the
later `if (polithresh):` block unconditionally evaluates `lpol` and raises
`UnboundLocalError: cannot access local variable 'lpol'`.

casa-rs parses `polithresh` as an optional-unit quantity (`libs/casa/casa-imageanalysis/src/analysis/immath/pol.rs`),
treats a unitless `polithresh` as already expressed in the input image's
brightness unit, and thresholds linear polarized intensity normally (#977).

## `immath` polarization debiasing ignores non-conforming `sigma` units

- Status: CASA silently corrupts/masks output; casa-rs rejects non-conforming or missing units when the image carries a brightness unit (#977).
- Affected code: `casatools/casacore` quantity conversion in `task_immath.py`, `_immath_new_poli`.

In CASA 6.7.6.14, `_immath_new_poli` converts a positive `sigma` via
`myqa.convert(qsigma, iunit)` and reads `.getvalue()` without verifying that
`sigma`'s unit conforms to the input image's `bunit` (for example passing
`sigma="1K"` or unitless `sigma="10"` on a `"Jy/beam"` image). On mismatch
`qa.convert` leaves the value/unit invalid so downstream `imagepol` debiasing
silently over-thresholds and masks the entire output plane.

casa-rs validates unit conformance via `get_conformant_value` when `sigma > 0`
(`libs/casa/casa-imageanalysis/src/analysis/immath/pol.rs`) and refuses non-conforming or
unitless `sigma` against non-empty image `bunit` with a clear error (#977).

## Median fringe smoothing wraps delay values as phase

In CASA 6.7.6.14, `smoothcal(smoothtype='median')` on a `Fringe Jones`
calibration table applies phase wrapping to every FPARAM component. The
condition `ipar == 0 || 4` in `FringeJones::smooth` is always true. A
valid 8 ns delay therefore became about 1.717 ns in a window with only
that sample. The same branch also skips the median filter for delays and
dispersive delays.

casa-rs wraps only the two phase parameters and applies the numerical
median to the delay, rate, and dispersive delay parameters. The use of
fringe rates for predicting phase wraps and the phase outputs follow
CASA (#1525).

## Re-referencing a delay table crashes CASA

In CASA 6.7.6.14, `rerefant(refantmode='strict', refant='A0')`
terminates the process when the input is a `K Jones` delay table.
`SolvableVisJones::applyRefAnt` reads CPARAM before dispatching on the
table type. Delay tables use FPARAM, and only Fringe overrides the
reference calculation for real-valued parameters.

casa-rs raises a task error for unsupported table types before publishing
a result. The paired oracle runs this CASA check in a child process (#1525).

## `statwt` creates spectra then fails on an explicitly selected subset

CASA 6.7.6.14 initializes a required `WEIGHT_SPECTRUM` or `SIGMA_SPECTRUM`
column for the original MS when `chanbin` requests channel bins. When the
selected table predates the new column, CASA then raises a `RuntimeError`
and asks the caller to rerun the selection. The first call writes the
initial spectrum across the MS and leaves the original flags and scalar
columns intact.

casa-rs initializes the physical MAIN tables and subsequently applies
statistical weights to the requested rows in one call. Unselected rows
retain the spectrum obtained by expanding their original scalar values.
The paired fixture compares this result with CASA's documented two-call
sequence and checks unselected rows (#1524).

## `statwt` can leave unflagged NaN weights after an empty half fit

CASA 6.7.6.14 `statwt(statalg="fit-half", center="zero", lside=True,
chanbin=4)` can receive enough finite visibilities in a bin but have no
nonpositive values for one component. In an eight-channel test the real
parts of the first four XX samples were 1, 2, 3 and 4. The imaginary
parts and both components in the other bin alternated between −1 and 3.

CASA wrote unflagged NaN weights for the first bin and unit weights for
the second. Its preview and saved weight summaries were NaN. Averaging
all eight channels with `split` then flagged the entire XX average.

The native estimator requires both component variances. If either fit
has no samples on the selected side, it assigns zero weight and flags
that bin. CASA `split` then recovers 1 + 1i from the four usable channels.

## Column statistics change when the same NaN moves between rows

CASA 6.7.6.14 derives `table.statistics` and `calstat` quantiles from
an ordering that includes NaN. The rows `[0, 3, 1, NaN, 4, 8, 9]`
gave a finite interquartile range of 7 and a NaN median. Moving that
NaN to the start gave an interquartile range of 8, a median of 3 and
NaN for both bounds. The sum and variance were NaN in each case.

casa-rs returns deterministic bounds from the non-NaN samples, counts
all samples and returns NaN for the moments and quantiles when a NaN
makes those quantities undefined. This preserves the existing native
table tool behavior in the public calibration task (#1526).

## Accumulating a bandpass updates a fraction of the Jones cells

CASA 6.7.6.14's `calibrater.accumulate` is available with
`setvi(old=True)`. In the paired eight-channel B Jones fixture it
changed 20 of 160 valid complex cells. At each of two solution times,
only the first five channels of antenna 0 received the Jones product.
The other valid factors remained as they were.

casa-rs multiplies the per-receptor, per-channel factors for every
antenna. The analytic self-accumulation check squares all 160 valid
factors and checks flags separately (#1525).

## Accumulation depends on the physical order of overlapping field times

In CASA 6.7.6.14, the old accumulation method passes the incremental
table's time column to `CTTimeInterp1`. The interpolator uses binary
search on those times. Physically grouping rows by field can leave that
column out of chronological order when time ranges overlap.

CASA changed valid gains when the paired fixture was sorted by time.
casa-rs orders its time series before interpolation and matches the
time-ordered CASA control. It preserves the prior numerical payload
at flagged cells. In a selected gain-field comparison, CASA replaced
one flagged payload with complex unity. The flags and valid values
matched (#1525).

## `applycal` can select the wrong gains when solution rows are out of time order

CASA 6.7.6.14's public `applycal` shows a row-order dependence related
to the accumulation case in #1525. The test uses five antennas, eight
channels, XX/XY/YX/YY and twelve epochs ten seconds apart. At zero-based
epoch `i`, give every antenna and receptor the same real, unflagged gain
`g = 1 + i/4` in a G or T Jones table. At these exact solution times,
each baseline should have `CORRECTED_DATA = DATA / g²` and, with
`calwt=True`, `WEIGHT = g⁴ / SIGMA²`.

Both implementations match those values with chronological rows.
Reverse the solution epochs and use `interp=['nearest']`. CASA applies
the last epoch's factor 0.0711111 at the first epoch instead of unity.
All 3,840 corrected samples differ from the analytic result by more
than 0.1%. In a separate test with alternating field IDs, grouping
the epochs by field changes 1,600 samples at the same threshold.

Both CASA and casa-rs `split` show the effect when averaging the CASA
outputs over 60 seconds and pairs of channels. Reversing the solution
epochs changes the averaged data by 0.720 normalized RMS relative to
the chronological control. With antenna 0's final T solution flagged
and `interp=['linearPD']`, 64 averaged flags change and the averaged
timestamps shift by up to five seconds.

casa-rs orders each selected time series chronologically before lookup.
Its valid corrected data, flags and weights match the analytic controls.
For each `split` reader, the averaged data, flags, weights and timestamps
from the native outputs are identical across the two epoch orders.

## Selecting a field in simultaneous calibration rows modifies other fields

The old CASA 6.7.6.14 accumulation method groups rows by spectral
window and time. It uses the first row's FIELD_ID to decide whether
to modify the entire group. In a fixture that divides antenna
solutions at the same timestamp between two fields, selecting FLUX
also changes PHASE rows. Selecting PHASE skips all the rows.

casa-rs applies the correction within each selected field. The paired
fixture checks the product on every eligible row and checks the
unselected rows byte for byte (#1525).

## Accumulation repairs a legacy input even when a separate output is requested

CASA 6.7.6.14's old accumulation path upgrades a pre-4.1 cumulative
table when it opens the source. The paired input lost its original schema:
CASA added OBSERVATION_ID and OBSERVATION before publishing the requested
separate product.

casa-rs applies the same legacy upgrade inside the output snapshot.
The result matches the upgraded CASA product and a separately named original
retains its legacy schema (#1525).

## Accumulation can terminate during contextual time interpolation

With the old CASA 6.7.6.14 visibility iterator, accumulation terminated
the process on the test fixtures for `spline` and `linearperscan`.
`linearperobs` completed when there was one observation and terminated
on the two-observation probe.

casa-rs uses the calibration application's time interpolator with the
cumulative rows' scan and observation metadata. In local comparisons,
the per-scan output matched two independent single-field CASA controls.
An independent SciPy natural spline matched 52 valid complex factors
in the spline comparison (#1525).

The public `calibrater.accumulate(t=None)` call can leave a Python
conversion error pending and terminate CASA 6.7.6.14. casa-rs raises
`TypeError` before touching the input or output table (#1525).

## Image record restore can crash or damage an existing output

CASA 6.7.6.14 segfaults in `ia.fromrecord` if an otherwise valid image
record has an empty outer `coordsys` record. A native restore of a record
with a two-axis coordinate system and `shape=[2, 3, 2]` throws
`Failed AlwaysAssert setCoordinateInfo` after replacing the output with
an unreadable directory. Casa-rs reports both errors in Python and
preserves the prior native image and its history (#1625).

## Direct image methods and gzip-compressed FITS

CASA 6.7.6.14 reads gzip-compressed FITS through `image.fromfits` and
`image.newimagefromfits`. The same file raises an unable-to-open error in
`open`, `newimage`, `newimagefromfile`, `fromimage`, and
`newimagefromimage`.

casa-rs also accepts these files through the direct FITS attachment and copy
methods. They preserve the FITS pixels, blank mask, coordinates, unit, and
history through CFITSIO. The explicit import methods agree with CASA.
See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

## A FITS attachment can report a different name after an environment change

In CASA 6.7.6.14, open `$IMAGE_DIR/source.fits` and change `IMAGE_DIR`
to another directory containing a different `source.fits`. The attached
image continues reading from the first file. `image.name()` reports the
second path. casa-rs keeps the attachment name and pixel reads tied to
the resolved input from the original open. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

## Named image creation can overwrite a lexical destination without permission

With `left/alias` pointing to `right/nested`, create `left/product.im`
and leave `right/product.im` absent. In CASA 6.7.6.14,
`image.fromshape("left/alias/../product.im", shape=[2, 3])` can replace
`left/product.im` with the default `overwrite=False`. CASA checks the
path through the symlink for a collision, then creates the image at
the lexical path. casa-rs checks both paths and preserves the existing
product unless overwrite is enabled. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

## An unbraced environment variable at the end of a path can duplicate the directory

With `IMAGE_FILE=source.fits`, CASA 6.7.6.14 can open `/dir/${IMAGE_FILE}`
while `/dir/$IMAGE_FILE` fails with a missing-file error. Casacore's path
expansion can repeat the preceding directory components when it finds the
unbraced variable in a later component. casa-rs opens the same `source.fits`
with either spelling. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

## A bracketed FITS attachment can read a different file from the supplied path

Place distinct valid FITS images at `source.fits` and `source.fits[0]`.
In CASA 6.7.6.14, `image.open("source.fits[0]")` requires the bracketed
file to exist, then reports and reads `source.fits`. Both explicit import
methods read the literal bracketed file. casa-rs consistently treats
brackets as part of the filename and uses `whichhdu` for explicit HDU
selection. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

## FITS import can abort on an empty primary HDU

CASA 6.7.6.14 aborts in `ia.fromfits(infile=path, whichhdu=0)` when the FITS
primary HDU has `NAXIS=0` and a later extension contains the image. The same
file imports successfully when `whichhdu=-1` selects the first image or
`whichhdu=1` selects its extension. casa-rs returns `RuntimeError` for the
empty HDU and accepts both ways to select the extension. See
[#1625](https://github.com/bglenden/casa-rs/issues/1625).

## `importfits` can remove an existing image before import succeeds

CASA 6.7.6.14 removes `imagename` as soon as it sees `overwrite=True`. A
subsequent validation error, such as a beam whose major axis is smaller
than its minor axis, leaves the old image gone. A beam position angle
given in time units can fail after publishing the replacement image.
The task and both explicit image methods (`fromfits` and `newimagefromfits`)
also delete the output path early when it contains the input FITS file.
casa-rs stages the native image and exchanges it only after the new
product is complete. It refuses output paths containing the FITS input
and nonempty directories that are not native images (#977, #1625).

## `exportfits` drops characters when wrapping long `HISTORY` cards

- Status: CASA silently loses history text; casa-rs wraps losslessly (#977).
- Affected code: casacore `ImageFITSConverter` FITS `HISTORY` card continuation writer.

In CASA 6.7.6.14, `exportfits(..., history=True)` wraps logtable lines across
80-byte FITS `HISTORY` cards by placing 72 characters on the first card and
`>` followed by 71 characters on continuation cards, but skips character index
143 on card 3 and subsequent continuation cards when the wrapped line spans
more than 143 characters. On `cube_i.im` (`libs/casacore/casa-images/tests/data/exportfits/cube_i.im`),
CASA drops `'y'` from `csys={...}` in the 202-character `ia.fromshape(...)`
message and drops the closing `')'` of the 144-character
`ia.setrestoringbeam(...)` message (emitting 47 `HISTORY` cards instead of 48);
on a synthetic 160-digit `"0123..."` history entry, CASA drops `'3'` at index
143 between `>...012` and `>456...`.

casa-rs (`libs/casa/casa-imageanalysis/src/analysis/exportfits/mod.rs`, `wrap_fits_history_text`)
splits at 72 characters on the first card and `>` plus 71 characters on each
continuation card without skipping characters, emitting all 48 cards on
`cube_i.im` so both casa-rs and CASA 6.7.6.14 `ia.history(list=False)` read back
all 17 original history entries intact (#977).

## Duplicate `immoments` requests can leave a partial set of images

CASA 6.7.6.14 writes the first output directory for a repeated moment
number before the second occurrence reports that the same directory
already exists. For example, `moments=[0,0]` leaves the `.integrated`
directory after a failed task. casa-rs checks the destination names
before writing and refuses the duplicate without publishing a product
(#977).

## imsubimage aborts for an out-of-range keepaxes index

On a four-axis image, CASA 6.7.6.14 aborts the process with
`itsAxes(i) >= naxes` for `imsubimage(dropdeg=True, keepaxes=[4])`.
The check is in casacore's `AxesSpecifier::apply`. casa-rs returns an
out-of-range error before creating or replacing the output image. With
`dropdeg=False`, CASA and casa-rs ignore `keepaxes`.

The same abort occurs with the image tool's `ia.subimage(dropdeg=True,
keepaxes=[5])` on a three-axis image. The shared casa-rs selection returns a
Python `RuntimeError` and leaves any existing output intact.

## An image subimage can replace its source history table

CASA 6.7.6.14 can replace the source image's `logtable` when that path is
passed to `ia.subimage(overwrite=True)`. The source history then fails to
read because the table lacks the `TIME` column. If the history table is
already open, CASA reports that it is in the table cache. Casa-rs rejects
overwriting existing entries inside the source image before staging the
cutout. The same replacement through `ia.fromimage` or
`ia.newimagefromimage` succeeds in CASA and leaves the source history
unreadable. Casa-rs protects the source before staging either copy.

## Paged image concatenation can remove a source image or mask

CASA 6.7.6.14 accepts `imageconcat(overwrite=True)` with an existing output
directory that contains an input. It removes the nested image before failing
to read its pixels. Replacing an input's mask subtable as the output can also
succeed, leaving the input mask unreadable because the new table has no
`PagedArray` column. Casa-rs raises a Python error before either replacement.
A new output directory inside a source image is supported when no existing
subtable is replaced.

## imsubimage permutes coordinate labels after dropping transposed axes

In CASA 6.7.6.14, take a cube in RA, Dec, Stokes, frequency order and
apply `imtrans(order="3012")`. Then run
`imsubimage(box="1,2,4,5", chans="2", stokes="Q", dropdeg=True, keepaxes=[0])`.
The resulting shape is `[1, 4, 4]`, with pixels in frequency, RA, Dec order.
CASA labels the axes Dec, frequency, RA. In
`CoordinateUtil::dropRemovedAxes`, the permutation passed to
`CoordinateSystem::transpose` maps from creation order to pixel order,
while `transpose` expects the inverse. casa-rs keeps the coordinates on
their original pixel axes as it removes Stokes.

## plotbandpass passes a fractional platforming channel to range

CASA 6.7.6.14 raises `TypeError` while checking a wide bandpass for
platforming. The check computes the two interior channel offsets with
floating-point division, then passes those offsets to Python `range()`.
The paired 64-channel fixture enters this branch.

casa-rs evaluates the check at integer channel indices. In the fixture,
a step at channel 32 produces a platforming report at the 10 percent
threshold and a clean result at the 100 percent threshold (#1526).

## PlotMS disabling selection calls the selection setter with a missing argument

The installed CASA PlotMS wrapper raises `Exception("updateImmediately must
be a boolean")` for `selectdata=False`. The wrapper's no-selection call omits
a selector argument before the update flag. casa-rs applies the requested
unfiltered selection and leaves the caller's selector expressions inactive
(#1526).

## plotbandpass references an undefined name when WEATHER is absent

An atmospheric overlay on the paired bandpass with no associated WEATHER
table raises `NameError` in CASA 6.7.6.14 when it tries to read
`needToClose_mymsmd`. casa-rs evaluates the native atmospheric profile
with the station defaults and plots the original calibration spectra
with the resulting curve (#1526).


## Listing an incomplete antenna integration can terminate CASA

CASA 6.7.6.14's `listcal` reshapes each spectral window's solution
rows into complete antenna integrations. Removing the last antenna
row from an otherwise regular G Jones table terminated the paired
CASA subprocess after opening the requested listing file.

casa-rs validates the antenna blocks before publishing a listing. The
same input raises a recoverable error and leaves the destination absent.
Complete integrations retain their original order, even when two have
the same time and field (#1526).

## Beam removal can delete metadata before rejecting a record

In CASA 6.7.6.14, `ia.setrestoringbeam(remove=True, beam={'junk': 2})`
on a native image with a restoring beam raises `RuntimeError` because the
record has no `major` field. Reopening the image shows the beam was already
removed. The call validates the record while preparing history after deleting
the beam, even when history is disabled.

casa-rs validates the supplied record before it saves any changes, so a
rejected call preserves the restoring beam and history. See
[#1625](https://github.com/bglenden/casa-rs/issues/1625).

## A refused `image.setmiscinfo` can change what the caller reads

On Linux with CASA 6.7.6.14, save `{"prior": 42}` in a native image,
close it, reopen it and make its `table.dat` read-only. Calling
`setmiscinfo({"attempt": 1})` returns `False`. The caller reads the
attempted record while a second handle and the table retain the old
record. History stays unchanged. A handle that already wrote the image
can instead return `True` and persist the update.

Casa-rs keeps its existing write checks. When a save fails, it reports
the I/O error and restores the previous keyword. Handles share the
native image, so leaving the attempted record in memory could expose it
to another reader or publish it on a later, unrelated save. See
`test_failed_misc_info_does_not_leak_to_shared_readers_or_later_saves`.

## Naming a removed coordinate axis can terminate CASA

CASA 6.7.6.14 can terminate when `coordsys.setnames` is called with
`type="linear"` and two names for a linear coordinate whose world and
pixel maps are `[0, -2]`. casa-rs raises `RuntimeError` before applying
either name. Passing the one visible axis name without a coordinate type
renames that axis and preserves the stored removed-axis name (#1626).

## Time averaging LAG_DATA and mixed FLOAT_DATA loses visibility information

CASA 6.7.6.14 leaves LAG_DATA undefined while time averaging, and a LAG_DATA-only
product can also have undefined FLAG cells and zero spectral weights. The
native average retains the lag axis. It averages defined lag values using
scalar weights, preferring rows with an unflagged frequency sample for the
same correlation. It computes the frequency flags and statistics from the
input frequency cells.

With `datacolumn="all"` on a MeasurementSet containing both FLOAT_DATA and
complex visibilities, `VbAvg::accumulateElementForCubes` can accumulate
calibrated and single-dish weights into the same buffer. The resulting
denominators attenuate CORRECTED_DATA, MODEL_DATA, and FLOAT_DATA. The same
layout can substitute FLOAT_DATA for complex DATA. Native averaging uses
the calibrated weights for corrected and model samples and the observed
variance for DATA and FLOAT_DATA. The oracle verifies the independent lanes
against CASA runs on the separate layouts and against an analytic lag sum.
[Owner decision](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7020003055)

## SPW-partitioned mstransform can drop a channel qualifier from a window range

With `createmms=True`, `separationaxis='spw'`, and `spw='0~1:1~5'`,
CASA 6.7.6.14 can retain every channel in both windows. Its partition helper
matches each numeric window to expressions with a literal window ID and
drops the channel qualifier on the range. casa-rs resolves the complete
selector and writes channels 1 through 5 for both windows.

## Automatic Multi-MS partitioning can keep flagged rows with keepflags disabled

CASA 6.7.6.14 can publish automatic or baseline Multi-MS members containing
rows with `FLAG_ROW=true` when the task uses `keepflags=False`. Its worker
prepends the flag predicate to an OR-separated partition expression without
parenthesizing the partition expression. Later alternatives can bypass the
flag predicate. casa-rs selects the partition and applies the flag filter to
every row. The paired Multi-MS probe includes an input with every row flagged.

## A nonzero mstransform DDI start can leave dangling row references

With CASA 6.7.6.14, a standalone `mstransform(ddistart=3)` of an MS
with one selected data description writes MAIN rows with
`DATA_DESC_ID=3` while the DATA_DESCRIPTION table contains one row.
That offset is intended for subsequent Multi-MS assembly. The native
task publishes the requested MAIN IDs and reserves the preceding
data-description entries as flagged rows with valid spectral window
and polarization references. The native output remains readable as a
standalone MeasurementSet (#1615).

## Channel-width argument variants can crash both MeasurementSet tasks

CASA 6.7.6.14 `split` and `mstransform` leave a partial MeasurementSet after
crashing on a zero-dimensional NumPy integer array or an active width list
with a zero or negative width. `mstransform` also crashes on an empty
`chanbin` list when `chanaverage=True`.

The native tasks interpret a zero-dimensional integer array as its scalar
value. They reject invalid active lists before creating output. The public
channel-averaging oracle runs the crash cases in separate processes and checks
the native outcomes. [Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7018325259)

## Channel averaging can leave the weights of FLOAT_DATA or LAG_DATA undefined

With only FLOAT_DATA or LAG_DATA selected, the CASA 6.7.6.14 channel-averaging
writer can leave required WEIGHT and SIGMA cells undefined. The spectral
statistics writer branches on DATA, CORRECTED_DATA and MODEL_DATA.

The native tasks derive defined weights and sigmas from calibrated input
weights and channel flags. LAG_DATA retains its independent lag axis. The
channel-averaging oracle checks the derived numbers against the input.
[Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7018429826)

The same spectral statistics writer is used with `mstransform(hanning=True)`.
The native task retains defined WEIGHT and SIGMA using the calibrated noise
and the Hanning coefficients. It smooths FLOAT_DATA on the frequency axis
and preserves LAG_DATA on its independent axis (#1618).

Regridding FLOAT_DATA likewise leaves those cells undefined in CASA. The
native regrid uses the selected calibrated noise spectrum and the output
flags for the scalar reductions (#1618).

## Averaging across frequency gaps includes the gaps in CASA's channel widths

In a copy of `ms_trial.ms`, set spectral window 0's `CHAN_FREQ` to
`[44000, 44128, 44256, 44404, 44532, 44680, 44808, 44936]` MHz. Keep the
128 MHz widths. Run CASA 6.7.6.14 `split(width=4)` or
`mstransform(chanaverage=True, chanbin=4)` with `spw="0"` and
`datacolumn="data"`. Each complete bin spans one 20 MHz gap.

CASA and the casa-rs MSv2-only path label each bin at the midpoint of its
first and last channel centres and use the full outer-edge span. The
centres are 44202 and 44734 MHz, the widths 532 MHz and the total bandwidth
1064 MHz. With MSv4 input or output, casa-rs averages the four measured
centres and sums their signed widths. This gives 44197 and 44739 MHz,
512 MHz each and 1024 MHz total, also after `split(width=1)` export to MSv2.
Reversing the centres and negating the input widths reverses each output
axis and negates its widths. Both conventions keep `REF_FREQUENCY` at
44202 MHz in either order, the lower of the two end bins' nominal midpoints.

With two channels per bin the centres agree. CASA's widths are 256, 276,
276 and 256 MHz in ascending order. The MSv4 writer stores one scalar
`channel_width` for the partition, so it cannot encode these varying spans.
The choice of 256 MHz throughout preserves the sampled bandwidth
([#3201](https://github.com/bglenden/casa-rs/issues/3201)). See
`test_split_gapped_channel_bandwidth`.

## A spectral stride can shift the frequency assigned to each visibility

On `ms_trial.ms`, run CASA 6.7.6.14 `split` or `mstransform` with
`datacolumn="data"`, no averaging and `spw="0:0~7^2"`. Repeat with
`spw="0:0;2;4;6"`. Both outputs contain the exact input visibilities and
flags from channels 0, 2, 4 and 6. The stride shifts every `CHAN_FREQ`
up by 64 MHz and doubles the reported `CHAN_WIDTH` to 256 MHz. Its first
centre is 44.064 GHz even though the visibility comes from 44 GHz. The
explicit list keeps the sampled frequencies and 128 MHz widths.

The shift follows the sign of the frequency increment. On the descending
ALMA window in `mssel_test_small.ms`, `spw="1:5~60^2"` shifts the centres
down by 15.625 MHz relative to the selected odd channels. The same samples
listed explicitly retain their original centres. For this CASA comparison
a copy of the fixture omitted links to absent ASDM subtables.

With MSv4 input or output, casa-rs preserves the selected channels' centres
and widths. The skipped channels contribute no data to those samples.
The MSv2-only task path follows CASA's stride convention. See
`msv4_channel_stride_keeps_the_sampled_frequencies_and_widths`.

## A terminal channel stride can leave an incomplete SPECTRAL_WINDOW

CASA 6.7.6.14 accepts `mstransform(spw="0:0~8^2", hanning=True)` on a
nine-channel MS, but its SPW writer attempts to use channel nine when
computing the last stride's footprint. It logs an error and leaves the SPW
metadata incomplete. The native transform uses the available final channel
as the last footprint and writes metadata for all five selected channels
(#1618).

## Spectral-window combination can ignore weights when exposures differ

For simultaneous overlapping windows with unequal EXPOSURE, CASA 6.7.6.14
`mstransform(combinespws=True)` reports that it will use spectral weights.
`MSTransformManager::combineCubeOfData` modifies a local coefficient during
its first pass but reloads the original geometric coefficient when it adds
the visibility. With equal bandwidth and observed weights of 4/9 and 4,
overlapping real samples 16 and 1000 yield 508. The native task applies
the matching observed weights in the sum and normalization, giving 901.6.
Both tasks record the mean input exposure (#1618).

## Combining spectral windows can copy the last row's FLAG_ROW

With simultaneous windows whose row flags disagree, CASA 6.7.6.14
`mstransform(combinespws=True)` can mark a usable combined row flagged
when the last input row is flagged. The loop in
`MSTransformManager::mapAndAverageVector` never increments its count,
so the branch that combines flags with AND is skipped. The native task
marks the row flagged only if all participating rows are flagged (#1618).

When spectral windows are combined, CASA also leaves the input's category
flags undefined and can leave an association to a deleted spectral window.
The native task preserves category flags through the channel mapping and
removes associations between windows that no longer exist separately. It
refuses to combine distinct LAG_DATA cells when requested, since a merged
frequency window has no mapping for their independent lag grids (#1618).

## Regridding can read beyond a final partial averaging bin

In CASA 6.7.6.14, an odd channel count with `chanaverage=True`, a
two-channel bin and `regridms=True` leaves a one-sample bin before
interpolation. `MSTransformManager::average` iterates over all output bins
using the full bin width, reaching past the input on the final bin.
With Hanning enabled, this can change the neighbouring channel's
visibility and noise. The native task averages only samples present in
the final bin. The paired regridding oracle also checks that result
against independent inverse-variance averaging, smoothing and linear
interpolation (#1618).

## Channel-bounds regridding can read past the upper band edge

CASA 6.7.6.14 can publish a fictitious 0 Hz channel after
`mstransform(regridms=True, mode='channel_b', start=7, nchan=3, width=1)`
on a nine-channel ascending input. Its upper-bound check admits index
nine even though the last channel is index eight. The native task clips
the bounds to the available channels. The oracle checks the native
result against a CASA request for the two valid channels (#1618).

## Frame conversion after time averaging can use an unrelated input epoch

CASA 6.7.6.14 `MSTransformManager::initFrequencyTransGrid` reads the
selected input's TIME column using the current visibility buffer's row
ID. After time averaging, `AveragingTvi2` generates output row IDs
sequentially, so those IDs no longer identify contributing input rows.
In the paired 20-second averaging case, the next group begins at input
time +20 seconds but CASA reads the integration at +10 seconds. The
native task uses the first contributing input row's epoch. The paired
case compares flags exactly and checks values at the project's 0.001
normalized RMS tolerance (#1618).

## Splitting a regridded spectrum can write oversized noise spectra

With nine channels and `mstransform(regridms=True, nspw=2)`, CASA
6.7.6.14 writes SPWs of five and four channels. The noise spectra in the
shorter window are padded to five with weight zero and sigma −1. When
all samples in that window are flagged, the padding also enters the
scalar statistic. The native task writes four values for every
channel-indexed column and computes statistics from those four values.
It rejects partitions that would leave an empty final window before
creating output. CASA can abort when attempting that final slice
(#1618).

## Selecting defined spectra or several channel ranges can crash channel averaging

Both CASA 6.7.6.14 tasks can terminate with SIGSEGV and leave an incomplete MS
when physical row zero has undefined weight spectra and the selection starts
with defined spectra. The output structure checks the physical first row for
spectral columns, and the writer checks the first selected row.

An active per-SPW width vector can also crash when an expression selects more
than one channel range in a window. The upstream data handler compares the
number of widths with the number of ranges, even when the vector covers every
selected window.

The native tasks allocate output columns for the selected spectra and apply
the requested width to each selected SPW. The oracle verifies both crashes in
subprocesses and compares native products against equivalent CASA selections.
[Owner approval](https://github.com/bglenden/casa-rs/issues/978#issuecomment-7019329916)

## Transforming an MS with FLOAT_DATA can replace the requested complex DATA

For an input with separately populated DATA and FLOAT_DATA, CASA 6.7.6.14
can fill output DATA from FLOAT_DATA, with zero imaginary components, when
the requested layout includes DATA. This occurs with `datacolumn="all"`,
`"float_data,data"`, and `"lag_data,data"` in the physical layout oracle.

The native tasks select each requested physical column and preserve its own
values through row, channel, and correlation selection (#1614).

## Transforming LAG_DATA leaves its cells undefined

CASA 6.7.6.14 creates the LAG_DATA descriptor for `split` and `mstransform`
but the visibility writer skips the column. Selecting only LAG_DATA can
also leave FLAG cells undefined.

The native tasks preserve the selected rows and correlations of LAG_DATA
with its independent lag axis. The frequency-channel selection applies to
the visibility and flag columns on the spectral axis (#1614).

## Transforming all columns can crash an MS with one scratch column

On an MS with a single physical visibility column, either CORRECTED_DATA
or MODEL_DATA, CASA 6.7.6.14 `split(datacolumn="all")` and
`mstransform(datacolumn="all")` terminate Python with SIGSEGV in the pinned
Linux build.

The native tasks keep the original visibility column and its weights in
these sparse layouts (#1614).

## Image removal can delete an open table through a symbolic link

In CASA 6.7.6.14, open a native image by its table path with `table.open()`.
`image.removefile()` refuses to delete that path while the table is open.
Calling it with a symbolic link to the same path can succeed and remove both
the link and the table. The open table handle then refers to a deleted table.

casa-rs resolves aliases before checking whether the table is in use and
preserves both names when it refuses removal. After the last handle closes,
removing through the link deletes the link and table as CASA does. See
[#1625](https://github.com/bglenden/casa-rs/issues/1625).

When `table.open()` holds the native image's `logtable`, CASA can also remove
the parent image and its log. casa-rs checks live subtables before deleting
the image.

An external directory move can also leave an attached tool pointing at a
pathname that now contains another image. CASA can delete that replacement
image through `ia.remove()`. casa-rs checks the directory identity captured
at open and refuses the removal if the pathname was rebound.

When a symbolic link lies inside a read-only directory, CASA can delete the
linked image and leave the link dangling. casa-rs checks that directory
before deleting the image and preserves both entries when it refuses.

## Image rename can move an open table before failing to reattach

In CASA 6.7.6.14, open one native image in two image tools in the same process
and call `rename()` on the first tool. CASA can move the table, then raise
`RuntimeError` while reopening it under the new name. The second tool keeps
the old name and can abort while closing that stale handle. casa-rs refuses
the move before changing either path while another tool holds the image.
See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

A lazy `imagecalc` result provides another reproduction. CASA 6.7.6.14
permits renaming the native operand while the result is attached. Its next
pixel read fails because the original tile path no longer exists. casa-rs
retains the operand while the lazy result is open and refuses the rename
before moving either path.

When a native table moves across filesystems, CASA 6.7.6.14 copies it and
then deletes the original entries in place. If a child directory is readable
but denies deletion of its contents, CASA raises after copying the image
and can leave a partial table at the original name. casa-rs moves the
original table to a private staging directory before copying, keeps the
published image readable, and reports the staging path if cleanup fails.
See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

With `parent/source.im` attached, calling
`ia.rename("parent", overwrite=True)` can delete the source table and
unrelated files in `parent` before CASA 6.7.6.14 reports an error. The same
loss occurs when `parent` is itself a native image table. casa-rs rejects
the relationship before deleting either path. The failed call closes the
attachment as CASA does. See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

When a rename destination contains a symbolic link followed by `..`,
CASA 6.7.6.14 can move a native table or FITS file into the directory
reached through the link, then remove `..` lexically and fail to reopen
the image from a different directory. casa-rs refuses the destination
before moving the source when the two directory paths resolve differently.
It also refuses a destination ending in `..` because the argument does
not identify a named replacement entry.
See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

### MIRIAD directory rename and replaced source paths

With `parent/source.mir` attached, `ia.rename("parent", overwrite=True)`
in CASA 6.7.6.14 can delete the source image and other entries in `parent`
before reporting an error. casa-rs rejects the ancestor destination before
moving or removing either path. The failed call detaches the tool, as in CASA.

Open `source.mir` without reading a pixel, move its directory to `saved.mir`,
and create a different image at `source.mir`. CASA can read the replacement
pixels through the original attachment's coordinates. `ia.rename("target.mir")`
can also move the replacement directory. casa-rs checks the image entry it
originally opened, so the first pixel read and the rename report that the
entry has changed. Both images stay at their existing names. A peer that has
already read a pixel keeps its original stream after a rename, as in CASA.

For moves across filesystems, casa-rs checks that it can remove the original
tree before publishing the copy. A directory with readable contents whose
permissions prevent removal causes a refusal with both public names preserved.
See [#1955](https://github.com/bglenden/casa-rs/issues/1955).

### A MIRIAD channel change can look like a polarization change

Open a MIRIAD image of shape `[33, 17, 2, 2]` with axes `RA---SIN`,
`DEC--SIN`, `STOKES` (I, Q) and `FREQ-LSR`. Set `crpix4=3.75`,
`crval4=1.41012321` GHz and `cdelt4=-0.000125` GHz. CASA 6.7.6.14
preserves the shape and pixel values but reports frequency on the third
axis and Stokes on the fourth. Moving from `[1, 1, 0, 0]` to `[1, 1, 0, 1]`
in `ia.toworld()` changes I to Q at a fixed 1,410,466,960 Hz.

[Casacore's MIRIAD reader](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/images/Images/MIRIADImage.cc#L1036-L1069)
adds the spectral coordinate before Stokes and disables the axis reorder.
casa-rs keeps the coordinates in file order. Both samples are Stokes I,
and the second frequency is 1,410,341,960 Hz, one channel lower.
See [#1955](https://github.com/bglenden/casa-rs/issues/1955).

### Copying a MIRIAD image with incomplete coordinates can leave a partial table

Open a MIRIAD image whose header describes fewer coordinate axes than its
stored shape, for example two Stokes planes whose MIRIAD codes both map to
fractional linear polarization. CASA 6.7.6.14 reports the shape and decoded
coordinates, but a named `fromimage` call creates a partial native table
before raising `Failed AlwaysAssert setCoordinateInfo`. casa-rs reports
the shape and decoded coordinates and rejects the copy before publication.
See [#1955](https://github.com/bglenden/casa-rs/issues/1955).

### Moving a concatenation can rebind MIRIAD data links

Set `source/a.mir/image` to the relative symbolic link `../b.mir/image`.
Concatenate `source/a.mir` with a different `b.mir`, using `mode="move"`.
CASA 6.7.6.14 can resolve the link to the newly adjacent `b.mir` and return
its pixels in both sections without reporting an error. Casa-rs checks the
projected bindings of the linked payload and metadata before moving either
input. If a binding would change, the call preserves both inputs and any
previous output. `mode="copy"` preserves the linked file contents in the
owned MIRIAD copy. See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

### A failed nested concatenation lock can retain a table lock

Nest a virtual concatenation containing a MIRIAD image and a native table
inside another virtual concatenation, with `tempclose=False` at both levels.
Unlock the outer image and take a read lock on its final native member in
another process. CASA 6.7.6.14 returns `False` from `lock(writelock=True)`
but can retain the write lock on the earlier native table. Casa-rs restores
each member's physical lease independently of the MIRIAD advisory flags.
See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

### A virtual concatenation beam edit can abort when a member cannot publish

Concatenate two native images with `tempclose=False`. Remove `table.lock`
from the second image and make its directory read-only while keeping the
table files writable. CASA 6.7.6.14 reports success from
`setrestoringbeam`, then aborts on `done()` when casacore cannot create
`table.dat_tmp`. Casa-rs checks every native member's write access before
the beam edit, so the call returns an error and the earlier member keeps
its original beam. See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

### A null field in saved image-expression metadata can crash `image.open`

Create a saved Float expression with `"MiscInfo": {"unknown": null}` in
its `imageexpr.json` and open the directory. CASA 6.7.6.14 can segfault
while opening the manifest. Casa-rs rejects the null field with a
catchable error. An absent `MiscInfo` field still inherits the operand
record, and a present empty record still overrides it. See
[#1959](https://github.com/bglenden/casa-rs/issues/1959).

### A relative saved-expression name can point at another directory after `chdir`

Open a saved expression with a relative manifest path, then change the
working directory. CASA 6.7.6.14 continues reading the original operands,
but `image.name()` reports the manifest path relative to the new directory.
Casa-rs records the manifest's absolute name at attachment so the name
continues to identify the same image. See
[#1959](https://github.com/bglenden/casa-rs/issues/1959).

### Cyclic saved expressions can crash `image.open`

Create two saved image-expression directories whose `ImageExpr` fields
refer to each other, then open either directory. CASA 6.7.6.14 recurses
until the Python process segfaults. Casa-rs resolves aliases to the same
directory and raises an error on the cycle before publishing an output.
The same active path check covers a saved expression reached through a
virtual concatenation.
See [#1959](https://github.com/bglenden/casa-rs/issues/1959).

### Copying a saved expression can delete one of its manifests

Use a native table directory as a saved expression by adding
`imageexpr.json`, or put an expression directory inside a native table
directory. Use that expression in an outer saved expression and copy the
outer expression with `fromimage` or `newimagefromimage`, naming the
native table as the destination and setting `overwrite=True`. CASA
6.7.6.14 succeeds and deletes the inner manifest, breaking the original
outer expression. Casa-rs rejects an overwrite that overlaps any
captured operand and preserves the receiver and source files.
See [#1959](https://github.com/bglenden/casa-rs/issues/1959).

### Updating saved-expression metadata can overwrite another manifest

Open `expression.im` by relative name, then change into a directory that
also contains `expression.im`. CASA 6.7.6.14 writes `setmiscinfo` to the
second directory while the tool still reads from the first expression. An
external replacement at the original pathname can also receive the write.
Casa-rs updates the original directory after a working-directory change.
It refuses a stale write when the directory or manifest was replaced,
even if the replacement contains the same expression.
See [#1959](https://github.com/bglenden/casa-rs/issues/1959).

### Writing some saved-expression metadata can break reopen or lose values

CASA 6.7.6.14 accepts NaN, infinity, empty arrays, and multidimensional
arrays in `setmiscinfo` on an open saved image expression. Reopening can
segfault for the non-finite values or reject the arrays. Casa-rs refuses
these writes before changing the manifest or the live record. CASA can also
omit a NumPy `int64` scalar or truncate the elements of an `int64` vector.
Casa-rs stores wider integers without truncation in the same JSON fields,
which both implementations can read. See
[#1959](https://github.com/bglenden/casa-rs/issues/1959).

### Renaming a saved expression can move a replacement or erase an operand

Open a named saved expression and move its directory outside the image
tool. If another expression is then created at the old pathname, CASA
6.7.6.14 renames and opens the replacement. A relative name can also
point at a different directory after `chdir`. Casa-rs preserves the
captured directory and rejects an external replacement.

Rename a saved expression with `overwrite=True` to the native table
it reads, or to its own containing directory. CASA can replace the
operand before segfaulting or delete the containing directory before
reporting a move error. Casa-rs refuses overlapping destinations and
moves that would remove a captured operand's pathname, including an
alias stored inside the expression directory. This includes an alias
reached through another alias to the expression directory. CASA can
move the directory and then fail to reopen its operand, leaving the old
pathname absent.

If `imageexpr.json` links to `../manifest.json`, moving the image under a
different parent can make the link resolve to a different manifest.
CASA accepts the move and attaches the replacement's metadata. Casa-rs
preserves the referent and restores the original directory entries if
the move would switch to a different manifest with the same expression.
See [#1959](https://github.com/bglenden/casa-rs/issues/1959).

### Linked saved-expression writes can follow a changed referent

Open a saved expression whose `imageexpr.json` is a symbolic link. Replacing
that link or the file it points to after attachment makes CASA 6.7.6.14
write to the replacement on `setmiscinfo`, even when the live graph still
uses the original expression. Casa-rs checks the captured link and file
identities, rejects a stale update, and preserves the live metadata on
failure. A successful update atomically replaces the file through its
captured parent directory and leaves the link in place.

On a move between two APFS filesystems, CASA copies the resolved file
into a regular `imageexpr.json`. Casa-rs copies the link, verifies its
referent at the final location, and keeps metadata writes directed to that
referent. An internal relative link moves with its file. An external
absolute link continues to share the existing file.
See [#1959](https://github.com/bglenden/casa-rs/issues/1959).

## Uncached component-list images can count a point source twice

Create a temporary component-list image of shape `[6, 8]` with a 2 Jy
point source at the default direction reference and `cache=False`.
In CASA 6.7.6.14, the first full read returns 2 Jy at `[3, 4]`. The next
read returns 4 Jy there. The cached case returns 2 Jy on both reads.
Casa-rs samples the same owned component model for each requested
section and returns 2 Jy in either cache mode.
See [#1691](https://github.com/bglenden/casa-rs/issues/1691).

## A scalar spectral index can give invalid polarized component-image pixels

In CASA 6.7.6.14, create a point component with Stokes flux
`[2, 1, 0, 0]` Jy, reference frequency 1.415 GHz and scalar spectral
index `-3`. Sample a component image with Stokes I and Q and frequencies
1 kHz to either side of the reference. The Q values can depend on other
allocations in the Python process. `SpectralIndex::sampleStokes` indexes
four parameters in its matrix overload when the scalar input supplied
one. The explicit vector `[-3, 0, 0, 0]` produces the expected power law
in both planes. Casa-rs returns that same power law for the scalar form.
See [#1691](https://github.com/bglenden/casa-rs/issues/1691).

## A renamed component-image mask can retain its previous table path

In CASA 6.7.6.14, create a native component-list image with a mask,
copy the mask, select the copy as the default and rename it.
`maskhandler("default")` returns the new name, but reading the mask
through that attachment can fail with a file error for the old
directory. Reopening the image reads the renamed table. Casa-rs
in the same attachment reads the mask from its new path when the
rename succeeds.
See [#1691](https://github.com/bglenden/casa-rs/issues/1691).

## `ia.putchunk` can abort while repeating a partial tile

On Linux with CASA 6.7.6.14, create a temporary Float image with
`ia.fromshape(shape=[4, 6, 1, 3])` and call `ia.putchunk` with a
`[3, 2]` Float array and `replicate=True`. The second tile on axis zero
would span pixels 3 through 5. A `casacore::ArrayError` aborts Python
because the last valid pixel is 3.

casa-rs checks for a whole number of tiles on each sampled axis before
writing. It reports an error and leaves the pixels intact. See
`test_putchunk_rejects_partial_tiles_before_writing`.

## An attached virtual concatenation can write to a retargeted input symlink

Create a `nomove` concatenation using a symlink as one input, then retarget
that symlink to a second image of the same shape while the tool is still
attached. CASA 6.7.6.14 reads the new image and sends `putchunk` writes to it
under both `TempClose` settings. casa-rs pins the physical input for the
attachment, so the write reaches the original image. A new open resolves the
manifest paths again. This prevents an existing handle from modifying an
unrelated image.

See [#1749](https://github.com/bglenden/casa-rs/issues/1749).

## A strided write to a virtual concatenation can abort at a skipped member

In CASA 6.7.6.14, concatenate three `[3, 4]` Float members along
axis zero with `mode="nomove"` and `relax=True`, with the first
member repeated in the third position. A `[2, 1]` write from
`blc=[0, 0]` with `inc=[6, 1]` aborts Python. The middle member
intersects the bounding interval but has no selected samples.
Casa-rs skips members with no requested samples and writes the two
samples in order to the single physical member.
See [#1749](https://github.com/bglenden/casa-rs/issues/1749).

## Failed virtual concatenation can leave inputs and a previous output displaced

In CASA 6.7.6.14, concatenate images with shapes `[2, 3]` and `[2, 4]`
along axis zero. With `mode="copy"` the shape error leaves partial copies
in the output. With `mode="move"` the error can leave both operands in that
directory, with the original paths gone. A pre-existing destination can be
removed before validation. casa-rs checks shape and path constraints first,
publishes the complete output, and restores original names if a later step
fails. Same-filesystem moves and rollback rename entries without duplicating
pixel data. Across filesystems the move makes the necessary destination copy
once and holds the original until publication succeeds.

Distinct operands from different directories can also have the same
basename. CASA's copy can replace the first copy and bind both sections
to the second operand. Move can remove both originals and retain only the
second. casa-rs refuses the conflict before transferring either image.

An input can itself be a virtual image whose manifest refers to sibling
images. Copying or moving it together with other images of those same
basenames can silently substitute the other images in the nested product.
casa-rs checks the manifest graph and symbolic links in the proposed
directory layout before transferring the inputs. A chain of relative symlinks
can move together when it continues to resolve to the same image.

With a saved expression and its referenced native image as operands,
`mode="move"` can displace both inputs and leave a product whose expression
still points to the old pathname. Using the expression's referenced table
as the output can also crash Python in `mode="nomove"`. Casa-rs checks the
transitive operands and the proposed storage layout before publication.
See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

See [#1749](https://github.com/bglenden/casa-rs/issues/1749).

## Renaming a sibling-relative virtual image can displace a readable image

Create a `nomove` concatenation of two sibling images in CASA 6.7.6.14
and rename it into a new parent directory. The operands remain in the old
parent, so reopen fails after CASA moves the virtual directory. casa-rs
checks operand resolution before rename and refuses a destination that
changes the bindings, including an owned member linked to an external
relative target. Renaming a self-contained tree preserves its nested
member paths across parent directories.

See [#1749](https://github.com/bglenden/casa-rs/issues/1749).

## A strided image-expression read can shift the INDEXIN mask

On CASA 6.7.6.14, create a Float image `a.im` of shape `[7, 5, 1, 9]` with
all pixels valid. Open `ia.imagecalc(pixels='"a.im"[indexin(0,[0,2,4,6])]')`
and read its mask with `getchunk(getmask=True)`. The first axis alternates
true and false starting with true. Selecting every second pixel of that
result gives four true values. A direct mask read with `blc=[0,0,0,0]`,
`trc=[6,4,0,8]` and `inc=[2,2,1,2]` instead gives true, false, true, false.
The equivalent selector `indexin(0,[0:6:2])` gives the same discrepancy.

The INDEXIN branch of casacore's `LELFunctionBool::eval` uses the section
start and length and advances the selected index by one regardless of the
read increment. The existing casa-rs `MaskExpression::eval_section_for_shape`
contract uses the sampled lattice positions. Both forms select positions
0, 2, 4 and 6 in this example. This keeps a section consistent with the
corresponding pixels of the full mask.

## `calcmask` can crash on decisive Boolean validity

In CASA 6.7.6.14, create `source.im` as a float image with values
`[[1, 2], [3, 4]]` and default mask `"source.im" > 2`. On another
image of shape `[2, 2]`, `calcmask('mask(("source.im" > 0) || T)')`
and `calcmask('mask(("source.im" > 0) && F)')` terminate Python with
SIGSEGV. Reversing the operands also crashes. An unmasked image predicate
can trigger the same failure, for example
`mask(("source.im" > 2) || (value("source.im") <= 2))`.

casa-rs evaluates validity per pixel. A known true operand makes OR valid,
and a known false operand makes AND valid. Where neither operand determines
the result, both operands must be valid. The resulting validity mask is
all true in these reproductions. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

## `calc` can crash on a mixed-precision vector

With a temporary float image of shape `[3]`, CASA 6.7.6.14 terminates Python
with SIGSEGV when evaluating `calc("[1, 2.5, 4] + 1", False)` or
`calc("[-1.25, -2e1, +3.2]", False)`. The inputs mix single and double
precision scalars in an array literal.

casa-rs promotes those elements using the expression's numeric types and
stores the results `[2, 3.5, 5]` and `[-1.25, -20, 3.2]` as float pixels.
[#1625](https://github.com/bglenden/casa-rs/issues/1625)

## `imagecalc` can publish pixels before rejecting the metadata source

In CASA 6.7.6.14, evaluate
`imagecalc('out.im', '"source.im" * 3', True, 'missing.im')` with a valid
float `source.im` and a missing metadata image. CASA raises `RuntimeError`
after writing the calculated pixels to `out.im`. If `out.im` already held
an unrelated image, the same failed call replaces its original pixels.

casa-rs validates the metadata source and stages the product before
publication. The failed call preserves an existing output and leaves a new
output path absent. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

The same staging protects inputs of a saved metadata expression. For
`out.im` containing `leaf.im`, use a saved `imagemd` expression that reads
`out.im/leaf.im` and request `imagecalc(..., outfile='out.im', overwrite=True)`.
CASA deletes the nested input before failing to open the metadata. Casa-rs
rejects the overlap and keeps both tables. An exact reference to `out.im`
is valid and reads the new staged output.

## An analysis output can remove an entry needed by its mask expression

Use a saved expression as the `mask` operand of `subimage` and replace an
existing native `out.im`. In CASA 6.7.6.14, the replacement can delete a
symbolic link inside `out.im` used to reach the saved image or one of its
leaves. It can also delete the referent of a linked `imageexpr.json` inside
`out.im`. A leaf read can then fail after the original directory is gone.
Casa-rs checks the entries used by the mask before publication and keeps
the original table. A disjoint sibling reached through the same directory
link is still writable. See [#1627](https://github.com/bglenden/casa-rs/issues/1627).

## A saved `imagecalc` operand can return a stale cached section

With `imagecalc(pixels='"expr.im" + 1')`, where the saved `expr.im` contains
`"leaf.im" * 3`, read a one-pixel section, unlock the result, and add 50 to
the underlying `leaf.im` with another tool. CASA 6.7.6.14 can return its
previous value on the next read of the same section. Casa-rs returns the
updated value on that read. See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

## `imagecalc` can read a different FITS operand after a directory change

Create two directories with an `input.fits` of the same shape in each. Give
the first image pixel value 2 and the second image pixel value 21. In the
first directory, create a lazy CASA 6.7.6.14 result using
`imagecalc(pixels='"input.fits" * 3')`. Change to the second directory before
the first pixel read. CASA returns 63 while keeping the first file's
metadata. With a native image operand, CASA returns 6 in this sequence.

casa-rs resolves the operand paths when creating the result and returns 6
with the original FITS metadata. The FITS handle is opened on the first pixel
read and retained for subsequent reads. [#1625](https://github.com/bglenden/casa-rs/issues/1625)

## `image.addnoise` can erase pixels or fail to return on unusable input

Fill an image with nonzero pixels and call
`ia.addnoise("normal", [0, -1], zero=True, seeds=[1, 2])`. CASA 6.7.6.14
zeros the region before reporting an illegal variance. An unknown
distribution such as `"bogus"` has the same destructive order. casa-rs
validates the distribution before writing the existing image.
Passing `seeds=None` explicitly can also change the image before the Python
wrapper raises `SystemError`. casa-rs rejects that argument before changing
pixels.

CASA also fails to return for a one-pixel image with
`ia.addnoise("geometric", [0], seeds=[1, 2])` or
`ia.addnoise("poisson", [800], seeds=[1, 2])`. The geometric rejection loop
cannot draw a uniform zero with those seeds. The Poisson bound underflows to
zero, leaving its product loop true after the product reaches zero. casa-rs
returns a Python error for these inputs.

## PlotMS leaves calibration-table header values blank

CASA 6.7.6.14 with casaplotms 2.9.1 exports labels such as `File:` and
`Observation date:` when `headeritems` is set on a current bandpass table.
The corresponding values are blank even in a wide export with only
`headeritems='filename'`. Casa-rs reads available values from the table and
lays them out within the requested figure dimensions. Wildcard row IDs leave
the matching metadata values blank. [Calibration diagnostics #1526](https://github.com/bglenden/casa-rs/issues/1526)

## PlotMS can fail when a calibration-table transform is enabled

With CASA 6.7.6.14 and casaplotms 2.9.1, enabling `freqframe='BARY'` or
`freqframe='TOPO'` on the same bandpass table failed in the headless plotting
process before completing the export. `CalCache::loadIt` documents the
calibration-table behavior with its warning that transformations are ignored.
Casa-rs emits that warning and exports the stored spectral coordinates.
Both engines produced identical text when `transform=False` with nondefault
frame, rest frequency and velocity convention. [Calibration diagnostics #1526](https://github.com/bglenden/casa-rs/issues/1526)

## Mixed averaged flagdata can leave row flags clear

On the public `Four_ants_3C286.ms` fixture, CASA 6.7.6.14's stock mixed
Clip, TFCrop, RFlag, and antint list test starts from cleared flags. The
shared iterator averages pairs of integrations and groups channels in
bins of eight. The task flags 591,808 samples and leaves `FLAG_ROW` false
for 26 of the 486 rows whose samples are all flagged in the repeated
stock replay. The same 26 rows occur with the Clip, TFCrop, and RFlag
prefix alone. An interleaved timing replay returned another row mask
with identical sample flags. CASA's
`AveragingTvi2::writeFlag` derives the row flag from the propagated
sample mask. Casa-rs preserves that rule after projecting the final
shared mask to the input rows. The stock test passes and every sample
flag agrees with CASA.

## Calibration quack can flag the whole scan when times are out of order

With CASA 6.7.6.14, two Tsys time blocks in the same scan stored in reverse
order are both flagged by `quackinterval=1.0` with either `quackmode='beg'`
or `quackmode='endb'`, even though their timestamps are ten seconds apart.
The calibration handler uses the first and last eligible stored rows to
derive the scan boundaries. Casa-rs uses the eligible timestamps and flags
the chronological beginning or end as requested.

## Calibration flagdata ignores a channel stride

CASA 6.7.6.14 manually flags channels 1 through 5 on current CPARAM
bandpass and FPARAM Tsys tables for `spw='0:1~5^2'`. The channel stride
selects channels 1, 3, and 5. Casa-rs flags those channels and preserves
channels 2 and 4. The calibration flagdata oracle checks both outcomes.

## Calibration RFlag can extend flags outside the selected channels

In CASA 6.7.6.14, `flagdata(mode='rflag', spw='0:3~7')` with automatic
extension can flag channel 0 in both CPARAM bandpass and FPARAM Tsys
tables. The corresponding selected channels agree with casa-rs, which
preserves every flag outside the requested slice on both calibration tables
and MeasurementSets.

On a calibration table or MeasurementSet, `winsize=0` and `winsize=-1`
abort the CASA process with an out-of-range vector access. Casa-rs rejects
nonpositive window lengths before running the agent.

Using a positive explicit time or frequency threshold with a zero or
negative scale can also crash CASA while applying flags on either a
calibration table or a MeasurementSet. Casa-rs rejects these combinations
before writing flags. Calculate mode ignores the scale factors and reports
the unscaled calculated thresholds.

## Calibration flagdata summary can crash on a wildcard field

CASA 6.7.6.14 `flagdata(mode='summary')` can segfault on a delay table
created by `gencal(caltype='sbd')`, whose FIELD_ID is -1. Casa-rs counts
the flags and uses the literal `-1` key for the wildcard field. The
calibration flagdata oracle runs the CASA call in a separate process and
verifies the native report and unchanged input.

## Calibration command lists can abort or flag beyond an unmatched selector

CASA 6.7.6.14 aborts with a vector allocation error when an antenna
integration command names the physical CPARAM or FPARAM column in a
calibration flag list. Casa-rs raises a ValueError identifying the required
visibility input and preserves the table's flags. The single-task
`mode='antint'` call on these tables raises CASA's agent-configuration error.

In a multi-command list, an antenna or field name that matches no calibration
rows can cause CASA to flag the whole table. Casa-rs rejects the selector
before publishing staged edits. The calibration command-list oracle verifies
both the unmatched-antenna refusal and the antenna-integration crash case.

On an FPARAM table, a local `antenna='!A1' spw='0:1'` command followed by a
summary can flag only A1. Used alone, the same command can leave all flags
unchanged. Casa-rs flags the selected channel for antennas other than A1 in
both cases. The oracle checks each mask against the original table.

The direct `agentflagger` tool can abort when its antenna-integration agent
names a physical CPARAM or FPARAM column. In casa-rs, `run()` raises a
RuntimeError and leaves the stored flags intact, including when an earlier
agent staged a flag edit. An unmatched local antenna selector also raises
before publication. The direct calibration agent oracle checks both paths
and verifies that the next run starts without the consumed agents.

With a direct manual calibration agent configured with `array='9'` and
`antenna='A2'`, CASA cancels filtering and flags every antenna. Casa-rs keeps
the valid antenna restriction to avoid changing flags on unrelated rows. The
direct oracle checks both masks on CPARAM and FPARAM tables.

## PlotMS shows the excluded antenna on a GSPLINE plot

On a GSPLINE table with antennas A0 through A4, CASA 6.7.6.14 and
casaplotms 2.9.1 plot only A2 for `antenna="!A2"`. The legacy selector
excludes A2 from the source row query, then passes the excluded ID to the
plot cache as an antenna to display. The cache evaluates and plots that ID.
casa-rs applies the exclusion to the source rows and plots A0, A1, A3, and
A4. The legacy calibration PlotMS oracle checks both outcomes.

## PlotMS averages disjoint channel selections on a compressed sample grid

With CASA 6.7.6.14, a callibrary, `spw='0:0~2;5~7'` and
`avgchannel='2'`, PlotMS retains frequency bins for original
channels 0–1 and 5–6. It averages visibility samples from original
channels 0–1 and 2 and 5, in the order of its compressed channel
buffer. casa-rs preserves the paired text coordinates and sample
values so existing PlotMS diagnostics can be compared directly (#1526).

## `impv` can lose overlap on small rotated strips

In CASA 6.7.6.14, a 12-by-12 direction plane can report that the input and
rotated output do not overlap even when both endpoints are at least two
pixels from the edges. Examples are a reversed horizontal cut from
`[8,6]` to `[3,6]` and a vertical cut from `[5,3]` to `[5,8]`. Padding the
input direction plane before the same sky-coordinate cut restores the CASA
result. casa-rs interpolates only the requested strip and agrees with the
padded CASA reference without requiring callers to pad the input (#1024).

## `impv` masks early validation errors during cleanup

CASA 6.7.6.14 raises `UnboundLocalError` when `outfile` is empty, when
coordinate mode lacks an endpoint, or when length mode lacks a center,
length, or position angle. The task raises its validation error before
assigning `myia`, then the `finally` block references that local. casa-rs
identifies the missing parameter or mode-specific selection and leaves no
output. The upstream suite checks each implementation's error (#977).

## imregrid drops brightness units and the beam when broadcasting a channel

In CASA 6.7.6.14, `imregrid` with a one-channel input, an explicitly selected
spectral axis and a multi-channel output replicates the data and mask. During
that copy it loses the brightness unit and restoring beam. The `singleton`
case in `libs/casacore/casa-images/tests/data/imregrid/expected.json` records a
`Jy/beam` image with a 4 by 3 arcsec beam becoming a unitless image without a
beam. casa-rs matches the samples, mask and template frequency grid and retains
the original units and beam. Copying channels does not change the calibration
of the pixels being copied.

## `imregrid` can terminate when shifting a sliced direction

CASA 6.7.6.14 on macOS returns the original pixels and mask when regridding
the unchanged direction axis of the 3 × 2 × 5 `dropdeg_ra.image` fixture.
Increasing the retained axis's reference pixel by 0.25 in the same template
record makes the task terminate with SIGBUS. The casacore regrid path
treats a direction coordinate as a two-axis plane even when an axis has
been removed. Casa-rs preserves the unchanged slice directly. It refused
the shifted fixture with an all-masked result and published no output.

## `imregrid` can attach new linear coordinates to unshifted data

CASA 6.7.6.14 can copy pixels and masks unchanged when regridding a leading
axis of a three-axis linear coordinate at the same shape. The
`same_shape_linear_shift` case in
`libs/casacore/casa-images/tests/data/imregrid/expected.json` changes the first
axis's reference value by 0.25 m on a 7 × 6 × 5 image. CASA reports the new
reference value but retains the source samples. In casacore's
`LinearCoordinate::near`, the exclusion loop marks consecutive entries
instead of the indexes in the supplied exclusion list. The comparison can
therefore skip the axis being regridded.

Casa-rs samples the shifted grid and updates the mask. For unit-spaced
pixels, the first two samples with values 0 and 1 yield 0.25 at output pixel
zero. The last sample lies outside the input and is masked. The fixture
records both CASA's actual product and the independently calculated shift.

## Legacy MosaicFT rejects split voltage-pattern image records

The CASA 6.7.6.14 legacy `HetArrayConvFunc::findAntennaSizes` checks
for `realimage` and `imagimage` in a custom `IMAGE` record. It reads
the imaginary image from `imagim`. `vpmanager.setpbimage` saves the
standard field `imagimage`. The public `imager.ft` then reports that
`imagim` is unknown and returns false.

The same responses packaged as complex Jones images work through the
public legacy imager. Adding `imagim` as an alias in the split records
also works and gives the same CASA prediction. casa-rs reads the standard
field for native prediction. For virtual interoperation, the Fourier grid
owns a copy of the voltage-pattern table with the alias. A real-only
pattern uses a zero-valued imaginary image owned by the same grid.
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520) ·
[`imager_custom_mosaic_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_custom_mosaic_oracle.py)

## Image collapse can abort or shift a wrapped longitude by 180 degrees

CASA 6.7.6.14 aborts for negative or duplicate axes, for example
`ia.collapse("sum", [-1])` and `ia.collapse("sum", [0, 0])`. casa-rs
raises a Python error before replacing the output.

On a default 4 × 4 direction image, `ia.collapse("sum", [0, 1])` also
averages longitudes on opposite sides of the 0-degree meridian as ordinary
numbers. CASA reports a longitude near 180 degrees for a footprint centered
about half an arcminute from the meridian. casa-rs unwraps both endpoints around the interior sky position before
averaging, so the result remains on the selected footprint. This also
keeps the midpoint on fields broader than 180 degrees.

CASA 6.7.6.14 also segfaults collapsing a Stokes–Frequency image whose
native record puts Frequency at pixel axis 1 and world axis 0. casa-rs
resolves `axes="Frequency"` through the native world-to-pixel map and
collapses the corresponding pixel axis.

## Continuum subtraction leaves a partial product for aliased outputs

CASA 6.7.6.14 accepts the same initially absent path for `outline` and
`outcont` in `image.continuumsub`. It writes the continuum model before
raising an error while publishing the residual. With overwrite enabled,
CASA still reports an error after writing the model. casa-rs rejects
aliased destinations before fitting and verifies both destinations before
publishing either image.

## A zero-stride region aborts `image.modify`

CASA 6.7.6.14 terminates with SIGABRT and an uncaught
`casacore::ArraySlicerError` when `image.modify` uses an LCSlicer record
whose increment is zero. A scratch probe used a 7 × 7 float image and a
point component, with the first increment of a region covering [1, 1]
through [5, 5] set to zero. Casa-rs raises a Python error during region
validation and preserves the stored pixels and history (#1625). The same
zero-stride record also aborts CASA when passed to `ia.fromimage` or
`ia.newimagefromimage`. Casa-rs reports a Python error before copying.

## Legacy imager single-dish Gaussian settings and virtual recipes

CASA 6.7.6.14 constructs the default single-dish imager with an empty
`convertfirst` string. An explicit `setsdoptions(convertfirst='NEVER')`
allows `imager.ft` to proceed. casa-rs starts with that default.

The legacy `SDGrid` copy constructor omits the Gaussian widths and
cutoff that `CubeSkyEquation` needs when it initializes the live model.
On a smooth ALMA model with off-centre recorded pointings, pinned SF and
BOX produce nonzero scratch models. The pinned GAUSS control returns
zero even with an explicit positive cutoff. casa-rs evaluates GAUSS and
GJINC from their kernel equations. The paired oracle uses the pinned
pointing coordinates and independent Gaussian and Bessel evaluations.

CASA publishes an `SDGrid` record for `sd` without the kernel settings.
For `both`, `GridBoth::toRecord` writes its two transforms into the same
record, leaving the SDGrid name and image with some GridFT fields.
Pinned `uvsub` rejects the records for both modes. casa-rs saves the
single-dish settings with the complex SDGrid image and gives GridFT its
own entry for `both`. The CASA image tool opens both backing images, and
native `uvsub` reopens the models. An incomplete CASA recipe raises an
error that identifies the missing settings.

Standalone SDGrid uses the interpolator selected by `freqinterp` for
scratch prediction. Its native saved recipe retains that choice and the
original channel span on reopen, including the single-channel bypass.
GridBoth delegates prediction to its two child transforms. The legacy
frequency setter updates the parent, so both children use nearest
neighbour. In the pinned five-plane test, all four methods produce identical
mixed-grid outputs. The native mixed-grid prediction follows that behavior.

With `setvp(dovp=True)`, pinned scratch prediction applies the field's sky
voltage pattern as it advances through the visibility buffers. Its virtual
recipe stores the first apparent sky for the selected fields. The beam oracle
compares the stored sky pixels with CASA, then uses that pinned image as input
to a separate CASA scratch prediction to verify native readback. Standalone
SDGrid takes custom gridding beams. GridBoth keeps its default gridding beam
and can still apply a custom sky voltage pattern. The legacy voltage-pattern
lookup uses the first concrete table row for the telescope. A later row
marked as the VPManager default does not change that choice.

SDGrid can include a cross-correlation when all of its UVW components
are nonpositive. casa-rs applies the single-dish contribution to
autocorrelations. In `both`, the ordinary GridFT path predicts the
cross-correlations.

For fast scans, CASA normally fits a natural cubic through each antenna's
pointings. Its linear fallback can take neighboring rows from another
antenna when the short sequence is interleaved. casa-rs interpolates over
the recorded samples of the requested antenna. With an empty POINTING
table, casa-rs applies the first feed's offset to the field direction.
The paired test uses pinned measures to shift the field in its reference.
The pinned SDGrid copy also drops the requested conversion order and
disables the pointing cache. casa-rs retains both controls. In the
conversion-order test, pinned CASA measures convert each AZEL control
point at its recorded epoch. A second pinned run samples that converted
track in the image frame.
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520) ·
[`imager_single_dish_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_single_dish_oracle.py) ·
[`imager_single_dish_options_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_single_dish_options_oracle.py) ·
[`imager_single_dish_spectral_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_single_dish_spectral_oracle.py) ·
[`imager_single_dish_beam_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_single_dish_beam_oracle.py)

## Legacy `pbwproject` virtual recipes lack a machine name

CASA 6.7.6.14 predicts nonzero complex model visibilities in the legacy
VLA single-W-plane case with a new or existing convolution cache.
`nPBWProjectFT::toRecord` saves an image and
transform geometry. It omits the Fourier-machine name and the convolution
needed to repeat the prediction. Pinned `ms.uvsub` refuses that record
with `field name is unknown`. Its virtual-model reader also lacks an
`nPBWProjectFT` constructor.

Casa-rs shares the cache generator with the legacy EP workflow and
retains the Fourier image and its convolution in a native recipe.
The CASA image tool opens both images. Native `ms.uvsub` reopens the model
after the original cache is removed from its path. Both readers refuse
the incomplete pinned recipe before subtracting a visibility model.
[`imager_legacy_pbw_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_legacy_pbw_oracle.py) ·
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520)

## FITS export can change axis lengths or abort while removing axes

With CASA 6.7.6.14, export a float image of shape `[3, 4, 2, 1]` with a
two-plane Stokes axis and one spectral channel using `image.tofits` with
`deglast=True` and `stokeslast=True`. The output declares two spectral
channels and two Stokes planes even though the source has only 24 pixels.
The degenerate-axis pass uses the input extents after the Stokes pass has
already changed their order. casa-rs writes `[3, 4, 1, 2]` and preserves
all pixel values and their coordinates.

CASA also raises `Unknown error copying image to FITS file` when moving a
leading singleton axis in a linear image of shape `[1, 4, 2]` with
`deglast=True`. casa-rs writes `[4, 2, 1]` with the data in the matching
axis order, readable in CASA.

On the pinned Linux build, `dropdeg=True` on a `[1, 1, 1, 1]` float image
can terminate Python with SIGFPE. casa-rs raises `RuntimeError` because no
image axes would remain. See [#1625](https://github.com/bglenden/casa-rs/issues/1625).

## Image region collapse can select the first pixel or abort

With a 5×4×2 image whose coordinate is linear, CASA 6.7.6.14
`image.getregion(axes=[0])` can return shape `(1, 1, 2)` with the first
two input pixels. With the standard coordinates and double-complex
pixels, the same call can terminate the process.

casa-rs averages valid pixels over the requested axes and retains all
other axes, for every supported image pixel type (#1627).

## Empty integer selectors can abort MeasurementSet metadata queries

On an attached `msmetadata` tool, CASA 6.7.6.14 aborts the process when
`namesforfields`, `namesforspws`, `bandwidths`, `rxbands`, or `subwindows`
receives a zero-length NumPy integer array, such as
`numpy.array([], dtype=numpy.int64)`. Its integer-vector path computes a
minimum on the empty array and the resulting casacore exception escapes
the Python binding. An empty Python list selects all values through the
default path.

casa-rs treats an empty integer array as an empty selector and returns
the same result as the corresponding omitted argument (#1029).

## Explicit observation and array IDs can select an uninitialized scan key

On an attached CASA 6.7.6.14 `msmetadata` tool, get a valid scan number
from `scannumbers(0, 0)` and call
`fieldsforscans([scan], obsid=0, arrayid=0)` or
`timesforscans([scan], obsid=0, arrayid=0)`. The vector selection
initializes the scan number but leaves the observation and array IDs
uninitialized. CASA can report an unknown scan with unrelated IDs. The
single-scan and `asmap=True` variants do use the supplied IDs.

casa-rs uses the requested observation, array, and scan number for the
vector selection too, and reports an error for a missing scan (#1029).

## Scan queries can abort on an empty MeasurementSet

Create a valid MeasurementSet with no MAIN rows and open it with
`msmetadata`. In CASA 6.7.6.14, calling `narrays()` or `scannumbers()`
then terminates the process with an uncaught casacore exception. The
array-ID check calls `max` on the empty MAIN column.

casa-rs reports zero arrays and returns an empty scan-number array
(`numpy.int64`) for the default query, consistent with `nscans()`
returning zero on the same MeasurementSet (#1029).

## Unsupported scan-selector array types can select every scan

With CASA 6.7.6.14, pass a nonempty `numpy.float16` or `object` array to
`msmetadata.fieldsforscans`. CASA emits a conversion message, discards
the supplied scan numbers, and returns fields for every scan. casa-rs
raises `TypeError` so the unsupported array type cannot silently widen
the selection (#1029).

## Field time selection can include the first field after the time window

In CASA 6.7.6.14, open a MeasurementSet whose first MAIN time is after
zero and call `msmetadata.fieldsfortimes(0.0, 0.0)`. The result includes
the first observed field because the loop collects fields before testing
the upper bound. casa-rs includes only fields with an observation time
inside the requested inclusive interval (#1029).

## Empty or out-of-range time selectors can terminate CASA

For an attached CASA 6.7.6.14 `msmetadata` tool, passing
`numpy.array([], dtype=numpy.int64)` to `timesforscans` can segfault
because the binding dereferences the minimum of an empty vector.
Passing the same array to `timesforspws` can abort with an empty-array
exception. In `timesforspws`, a positive scalar outside the spectral
window table can also segfault because that path indexes without a
bounds check.

casa-rs interprets the empty integer vector as the full in-scope set
and raises `RuntimeError` for the out-of-range spectral window (#1029).

## An unsigned scalar can widen a spectral-window time selection

In CASA 6.7.6.14, open a MeasurementSet with more than one spectral
window. `msmetadata.timesforspws(numpy.uint32(0))` returns a dictionary
covering all windows. A Python integer, signed NumPy integer, or
one-element unsigned integer array returns the requested window.
casa-rs treats the unsigned scalar as the requested window too, so its
numeric value cannot be lost and the selection widened (#1029).

## Image coordinate frequency conversion can use the wrong physical direction

Create a CASA 6.7.6.14 image with shape `[20,20,20]` and the default J2000
direction `(0,0)` at the reference pixel. Set the direction conversion
to B1950 and the spectral conversion to CMB. The converted direction
coordinates then enter the frequency measures frame labeled as J2000.
The returned frequency is wrong regardless of the direction reporting
frame requested by the caller.

For the reference pixel's LSRK frequency of 1.415 GHz, the pinned
`image.coordmeasures` tool returns approximately 1,416,700,650.518 Hz in CMB,
1,414,142,155.337 Hz in LGROUP and 1,415,002,053.555 Hz in BARY. CASA's
independent measures tool reproduces these results when fed the mislabeled
coordinates. Both casa-rs and the independent conversion with the actual
J2000 direction agree within 0.001 Hz on 1,416,697,167.835 Hz,
1,414,138,758.484 Hz and 1,415,001,368.979 Hz respectively. The native
frequency context uses the physical position, independently of the
direction chosen for the returned record.

## The 45-degree image rotation fixture assumes prior floating-point rounding

The CASA 6.7.6.14 upstream `ia_rotate_test.test_basic` rotates `prerot.im`
by 45 degrees and compares every pixel with the archived `postrot.im`.
It requires a maximum absolute difference below 1e-21. Pinned CASA
reproduced the archive within 4.24e-22 on the validation host.

Both backends preserve the float32 image pixel type, 200-by-200 shape,
float64 Python chunk dtype, and exact 33,272-pixel validity mask. On
valid pixels, casa-rs differs from the archive by 9.52e-9 normalized
RMS and at most 5.96e-8. The largest difference is between adjacent
float32 values near 0.64. Returning those values in a float64 array
does not increase the accuracy of the stored pixels. The companion
test checks the image types, dimensions, mask, and numerical agreement
at float32 precision. The upstream assertion remains unchanged.

## Image statistics can report an extremum outside the sampled pixels

In CASA 6.7.6.14, `ia.statistics(region=...)` on a box starting at
`[1, 1, 0]` with stride `[2, 1, 1]` can report `maxpos=[2, 2, 1]`
for the maximum at image pixel `[3, 2, 1]`. The first coordinate omits
the region's sampling stride, so the reported position was never selected.
casa-rs maps extrema to absolute image pixels using the original stride.
The same reporting issue affects the plane indices written to a statistics
logfile. With a channel selection of `1, 3, 5`, CASA prints `1, 2, 3`.
casa-rs reports the actual selected channel indices next to their world values.

An unfiltered `ia.statistics()` on a 5×4×2 image created with
`linear=True` and pixel values 0 through 39 reports `npts=2` and `sum=1`,
even though `ia.getchunk()` reads the full image. Casa-rs measures all
40 pixels and reports `sum=780` and `trc=[4, 3, 1]`.

On a three-axis image, `ia.statistics(axes=[0, 0])` can also terminate the
process. casa-rs raises an error for the duplicate axis.

The pinned biweight algorithm can also terminate when every selected
pixel is masked. casa-rs returns a recoverable error for the empty sample.

## Image statistics can fail after dropping one direction axis

In CASA 6.7.6.14, create a Float image with shape `[9, 1, 1, 5]`, fill it
with `x + 10 * channel`, and call `subimage(dropdeg=True)` to retain one
direction axis and the frequency axis. `statistics` on an `LCSlicer` from
`[1, 1]` through `[7, 4]` with stride `[2, 2]` raises a WCSLIB `wcsp2s`
error while formatting the selected coordinates. The same region is
readable with `getregion`. Casa-rs returns the pixel statistics, including
the analytic sample count of 8 and sum of 192.

## Multi-beam imstat can reject a valid masked cube or report flux in incompatible units (#2818)

On CASA 6.7.6.14, create a 2 × 2 × 1 × 3 Jy/beam cube with values
1 through 12 in Fortran order. Give the three channels beams with major
axes of 180, 210 and 240 arcsec and minor axes of 120 arcsec. Mask values
below 5. The first channel is empty. Global `imstat(algorithm="fit-half")`
reports no valid data. Selecting only channels 1 and 2 instead gives
the valid integrated flux. For the global integral casa-rs skips empty
channels and obtains the same result as that explicit selection. This
also agrees with CASA's zero contribution for an empty channel in
classical statistics.

On a 9 × 9 × 1 × 4 cube with one central pixel per channel set to 1,
2, 3 and 4, extend the beam sequence to 270 arcsec. Set the unit to
`W/beam` or `K/beam`. With a single channel selected, CASA omits flux.
Across the four channels it reports zero for `W/beam` or treats
`K/beam` as plain kelvin. Neither is a valid conversion to flux.
For multi-beam images casa-rs omits flux for these incompatible
brightness units, consistent with its image tool. Plain `K`, `Jy/beam`
and scaled units such as `mJy/beam` remain supported.

## Image statistics can use the wrong beam for a selected channel

On a direction, Stokes and spectral cube with distinct beams for I and Q,
select one channel and compute `ia.statistics(axes=[0, 1], region=...)`.
CASA 6.7.6.14 can divide both polarization sums by the beam area for I.
The selected channel is degenerate, and the beam lookup assigns the
polarization index to the channel dimension. casa-rs maps each result to
its original channel and Stokes beam.

## Image statistics can remove channels when selecting polarizations

In CASA 6.7.6.14, call `statistics(axes=[0, 1], region=...)` on a
`[3, 4, 8, 4]` direction, spectral and Stokes image. Select all eight
channels and only Stokes I and V with `regionmanager.frombcs`. CASA returns
arrays of shape `(6, 4)` because it removes channel planes 1 and 2 while
leaving the excluded polarizations in the result. Casa-rs returns shape
`(8, 2)` with the eight original channels and only I and V. It applies
each region exclusion to the corresponding display axis.

## Setting the pixels of a complex image can terminate CASA

On the pinned Linux build of CASA 6.7.6.14, `image.fromshape(shape=[3, 4],
type="c")` followed by `image.set(pixels=2)` terminates Python with SIGSEGV.
casa-rs raises `RuntimeError` and preserves the complex image. See
[#1625](https://github.com/bglenden/casa-rs/issues/1625).

## Legacy AW prediction needs a usable sensitivity image for PB correction

With CASA 6.7.6.14, the legacy `imager.ft` routes `awproject` and
`mawproject` predict the same visibilities on the original VLA fixture.
A `tclean` CFS cache works directly when `dopbgriddingcorrections=False`.
With correction enabled, the legacy imager fails in its sensitivity-image
lattice setup if the cache contains no `avgPB`. Supplying an `avgPB` image
with the model's axes permits the corrected prediction. The cold legacy
run on the same fixture fails while setting up its convolution cells.

The legacy writer emits the model image and the `AWProjectWBFT` name but
omits its convolution cache. Its own `ms.uvsub` reports `Unsupported
FTMachine`. Casa-rs retains the kernel images with the model. CASA can
open the backing images, and native `ms.uvsub` uses them after the source
cache has moved. The native reader reports an error if the saved recipe
has no retained kernel images.
[`imager_legacy_aw_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_legacy_aw_oracle.py) ·
[Calibration model outcome](https://github.com/bglenden/casa-rs/issues/1520)

## Legacy A/W can read beyond its channel-to-kernel map

With wideband legacy `awproject` or `mawproject` in CASA 6.7.6.14,
`selectvis(spw='0:0;3')` spans four visibility channels. `CFBuffer::initMaps`
overwrites each spectral window's map with the last range's entries. Here
the last range defines one entry. `AWVisResampler::GridToData` indexes the
map with the compact visibility channel number, leaving indices beyond
the first entry without a defined kernel selection.

Casa-rs follows the last range for indices within the map and looks up
the cell nearest the physical channel frequency for later indices.
Perturbing the two cache frequencies independently confirms that both
engines use the last range's kernel at index zero in either range order.
[`imager_legacy_aw_oracle.py`](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/imager_legacy_aw_oracle.py)

## `image.insert` can skip a source that covers the entire target

In CASA 6.7.6.14 on Linux, create two float images with the default
direction coordinates. Give the 11 × 9 source the value `9*x + y + 1`
at zero-based pixel `[x, y]` and a default mask for values above 50.
Fill the 3 × 3 target with −1 and give it an all-false default mask.
With the target open, `ia.insert(source)` returns `True`. After reopening,
all nine values remain −1 and all nine mask bits remain false.

The reference pixels are `[5, 4]` and `[1, 1]`. Each target pixel has
the same sky position as source pixel `[x + 4, y + 3]`. Inserting that
section with `region=rg.box([4, 3], [6, 5])` and `locate=[0, 0]` writes
all nine pixels, sets the center to 50 and marks four pixels valid.

Casa-rs reproduces both results. Its overlap check skips the copy when
neither endpoint of the source lies inside the target on any axis. This
also skips a source that extends beyond both edges on every axis.

## `image.insert` aborts for a source that misses along one axis

CASA 6.7.6.14 terminates with SIGABRT and `Slicer error:end<start` for a
`[2, 2]` source inserted into a `[4, 4]` target at `locate=[10, 1]`
or `[-10, 1]`. One axis overlaps. The other yields an empty clipped interval.
The casa-rs tool raises a Python `RuntimeError` before writing pixels or mask
bits.

## `image.insert` can replace unread source pixels during a self-insert

Create a native float image from a 1510 by 1510 ramp in NumPy row order and
insert the source region `box([0, 0], [1508, 1508])` into the same image at
`locate=[1, 1]`. CASA 6.7.6.14 returns success and persists 27,063 wrong
pixels. For example, `(2, 152)` contains 150 instead of the original value
1661 from `(1, 151)`. The cursor writes overlap pixels that a subsequent
cursor reads. casa-rs snapshots the selected pixels and validity before
writing, using scratch storage when the overlap exceeds its memory budget.

## A non-finite scalar coordinate order can terminate CASA

Create a one-axis Linear coordinate system and pass a bare `float("inf")`
to `transpose` or `reorder`. Both calls terminate the CASA 6.7.6.14 process
on macOS arm64. With `[float("inf")]`, CASA raises its ordinary axis error.
Casa-rs applies the arm64 axis conversion to either form and rejects the
axis with an ordinary Python exception, preserving the coordinate system.
See [#1626](https://github.com/bglenden/casa-rs/issues/1626).

## `coordsys.setrestfrequency` can store an infinite frequency

CASA 6.7.6.14 accepts `cs.setrestfrequency(float('inf'))` and writes an
infinite active rest frequency. That value cannot produce meaningful Doppler
velocities. casa-rs raises `RuntimeError` and retains the previous frequency
list, active frequency and coordinate transform.

## `coordsys.setrestfrequency` can crash on a whitespace-only string

CASA 6.7.6.14 terminates with `SIGSEGV` when `cs.setrestfrequency('  ')`
tokenizes the string and tries to read the first quantity from an empty
list. casa-rs raises `RuntimeError` and retains the existing list.

## `coordsys.setreferencelocation` can crash when an axis is masked

On a two-axis linear coordinate, CASA 6.7.6.14 terminates with `SIGSEGV`
for `cs.setreferencelocation([2, 3], [8.0, 9.0], [True, False])`. The same
failure can occur with a Stokes axis because the method excludes Stokes
from the edit. casa-rs changes both reference values on each enabled
non-Stokes axis and preserves both values on the other axes. It publishes
the updated coordinate state only after the complete edit succeeds.

## `imager.ft` can crash after a refused duplicate image with a new component

With the same live CASA 6.7.6.14 imager, predict an image, then submit that
image again together with an unused component list. `ft` reports a duplicate
image. A subsequent call with just the component reports that the component
is already present, and a no-input `ft()` can terminate with `SIGSEGV`.
casa-rs refuses the mixed duplicate request before adding the component.
The same imager can repeat the original image prediction and can subsequently
add the component alone.

## Coordsys relative conversions can abort on missing values

On a two-axis coordinate system, CASA 6.7.6.14 aborts for
`cs.toabs(isworld=0)` and `cs.toabs(isworld=1)`. casa-rs interprets the
omitted values as zero offsets and returns the reference position in the
requested domain. CASA also aborts when `toabsmany` or `torelmany` receives
a matrix with fewer rows than the number of coordinate axes. casa-rs
raises `RuntimeError` for these matrices.

## Coordsys spectral velocity conversions can crash on missing input

In CASA 6.7.6.14, calling `frequencytovelocity` or `velocitytofrequency`
with an empty vector on a spectral coordinate exits with `SIGSEGV`.
Calling `velocitytofrequency([1.0])` without a spectral coordinate also
exits with `SIGSEGV` when it looks up the default frequency unit. casa-rs
returns an empty `float64` array for empty vectors on a spectral coordinate
and raises `RuntimeError` when the spectral coordinate is missing.

## Coordsys Doppler conversion can misread byte-swapped arrays

On a little-endian host, CASA 6.7.6.14 treats a big-endian `float64` NumPy
array such as `np.array([1.0, 2.0, 3.0], dtype='>f8')` as native-endian
bytes in `frequencytofrequency`. The values become tiny subnormal numbers
even at zero velocity. casa-rs respects the array dtype's byte order.

## Coordsys linear transform input can abort or make a record unreadable

CASA 6.7.6.14 can abort in `setlineartransform('linear', value)` on a
three-dimensional numeric array. It can also accept a zero transform for
a sampled tabular or spectral coordinate, then write constant lookup
values that its record reader refuses to reopen. casa-rs raises
`RuntimeError` before editing the coordinate in these cases. It also
rejects non-finite matrix coefficients and reads byte-swapped arrays
according to their declared byte order.

## Coordsys tabular samples can leave an unreadable coordinate

CASA 6.7.6.14 accepts `settabular([0, 0, 2], [5, 6, 7])` and then raises
`Interpolate1D::operator() data has repeated x values` in `torecord()`.
The interpolator also treats adjacent pixels within `1e-13` as repeated.
It also accepts nonfinite samples, which can turn even finite input
positions into `NaN`. casa-rs rejects these samples before changing the
coordinate. Finite one-sample tables still define constant mappings.

CASA also replaces the samples when either argument is a tuple, then raises
a Python `SystemError` after the replacement. casa-rs raises the Python
error before changing the coordinate.

## `image.statistics` can overwrite a logfile omitted from the current call

With CASA 6.7.6.14, call `ia.statistics(logfile='report.txt')`, replace
the file contents, then call `ia.statistics(append=False)` on the same
image tool. The second call truncates the previously selected file even
though `logfile` was omitted. casa-rs uses a logfile only on calls that
explicitly supply its path.

## Unequal rebin factors can shift a rotated sky image

On an 8 × 8 SIN image with reference pixel `[0, 0]`, increments
`[-1, 1]` arcmin and stored PC matrix `[[0, -1], [1, 0]]`, run
`image.rebin("", [2, 1])`. Output pixel `[1, 0]` averages input pixels
`[2, 0]` and `[3, 0]`. Its center `[2.5, 0]` has declination about
−2.5 arcmin. CASA 6.7.6.14 labels the output pixel about −1.25 arcmin.

The factors scale pixel axes. Scaling only the world increments moves the
bin centers when the sky axes are coupled. Casa-rs adjusts the rotation
matrix and increments together so the sky coordinates follow the bins.

## `image.rebin` can raise after writing an output with tuple factors

CASA 6.7.6.14 writes the named output of `ia.rebin("output.im", (2, 2))`
and then raises a Python `SystemError`. A list with the same values succeeds.
casa-rs reads the factors as integers and returns the rebinned image for
either sequence.

## Coordinate setters and measure input with a removed world axis

CASA 6.7.6.14 accepts a two-axis linear coordinate record with
`worldmap0=[-1,0]` and both pixel axes retained. Its reference measure
correctly retains both local quantities. Passing that measure to
`coordsys.topixel` aborts the process. Giving the same record to
`coordsys.setreferencevalue` with `type="linear"` also aborts when the tool
addresses the removed world slot. The typed setter can abort for a
direction coordinate with the same map.

casa-rs decodes the complete measure and uses the coordinate record's
replacement when conversion needs the hidden world component. A typed
numeric edit accepts the visible components in local order or the full
local vector. Edits from either representation update visible axes and
retain the hidden value and its replacement. The mapped inspection and
conversion tests exercise these cases. See #1002 and #1819.

## Typed coordinate units with different pixel and world orders

CASA 6.7.6.14 indexes the world-unit vector with pixel positions in
`coordsys.units(type=...)`. In a record whose direction pixel axes are
`[1,0]` and world axes are `[0,2]`, CASA reports direction units
`["","rad"]` and Stokes units `["rad"]`. The empty unit belongs to Stokes.
casa-rs uses the coordinate's world axes and reports `["rad","rad"]`
for direction and `[""]` for Stokes. See #1002 and #1819.

## FITS headers for a rotated sky plane with independent axis orders

On a 35 by 23 J2000 SIN image, set the zero-based reference pixel to
`[12.25, 7.375]`, the reference sky position to `[34.1, 14.2]` degrees
and the increments to `[-0.07, 0.13]` degrees per pixel. Pass
`[[0.8, -0.6], [0.6, 0.8]]` to `coordsys.setlineartransform("direction", ...)`.
Set `worldmap0` to `[1, 0]` and leave `pixelmap0` at `[0, 1]`.

CASA 6.7.6.14 returns declination and right ascension of
`[11.837856, 33.129055]` degrees from `ia.toworld([34, 1])`. Both the
dictionary and the card string from `ia.fitsheader` give the FITS PC
matrix `[[0.6, 0.8], [0.8, -0.6]]`. Interpreting that header at the same
pixel gives `[15.228657, 32.559994]` degrees.

Reversing only the world axes must exchange the rows of PC and keep
its pixel columns in place. casa-rs returns `[[-0.6, 0.8], [0.8, 0.6]]`,
which reproduces the image's sky positions. With an identity transform
either exchange gives the same matrix and hides the error.

## FITS import with independently placed spectral and Stokes axes

CASA 6.7.6.14 writes a two-axis image with Stokes followed by frequency
in pixel order and frequency followed by Stokes in world order. The
FITS PC matrix has zero diagonal and unit off-diagonal terms. The
same CASA build segfaults in `image.fromfits` when opening its output.

casa-rs pairs the world rows with their pixel columns using the PC
matrix before parsing the local coordinate models. Imported pixels
keep the FITS array order and the native record retains the original
world order. The regression reads files written by CASA and by casa-rs
and independently checks which pixel step moves each world coordinate.
See #1002 and #1823.

## Coordinate subimage with a sampled frequency axis in units other than Hz

CASA 6.7.6.14 resamples a tabulated spectral axis in the input coordinate's
display units, then uses those values to construct a coordinate in Hz. For
example, a sample at `1020 MHz` becomes `1020 Hz` in the returned record.
The rest frequency also loses its unit scale. casa-rs converts the samples
and rest frequency to Hz before building the subimage record.

An explicit negative length for a sampled spectral axis can abort CASA
when the signed length is used for an unsigned allocation. casa-rs raises
`RuntimeError` before allocating sample storage.

When the spectral axis is in different positions in pixel and world order,
CASA indexes the world increment vector with the spectral pixel position.
Cropping a `[10, 11, 13, 18] Hz` table to its final two pixels can change a
linear axis's increment from `2` to `5` and leave the spectral samples at
`[13, 15.6667] Hz`. casa-rs preserves the linear increment and stores the
sampled spectral values `[13, 18] Hz`.

CASA also reads byte-swapped NumPy origin arrays as native-endian bytes.
For example, `np.array(1.5, dtype=">f8")` applies a zero-pixel shift on a
little-endian host. casa-rs reads the declared byte order.

## FITS export shifts the zenithal polynomial coefficients

CASA 6.7.6.14 starts the `ZPN` coefficients at latitude-axis `PV i_1`
when it exports an image. FITS WCS defines the constant coefficient at
`PV i_0`. For a polynomial beginning `[0.02, 1, 0.1, -0.02]`, reopening the
export in CASA changes the sky positions. A zero constant can cause CASA
to reopen the file as a linear coordinate. casa-rs writes the coefficients
from `PV i_0`. Both readers recover the original sky positions from that
header.

## A rejected latitude edit can leave a projected coordinate unusable

In CASA 6.7.6.14, a CEA coordinate with zero reference latitude and
`LONPOLE=0°` cannot move its reference to `-0.5` radians with the same
pole. `coordsys.setreferencevalue` raises for this edit but leaves the new
latitude in the coordinate record. The same failure occurs for other
projections when the requested latitude cannot use the existing pole.
casa-rs checks the pole before committing the reference edit and preserves
the usable coordinate if the edit fails.

## A display frame can shift an adjusted native coordinate reference twice

CASA 6.7.6.14's `coordsys.setreferencecode` can pass the displayed
reference position into the conversion as if it were still in the native
frame. For a J2000 reference of `[24°, 32°]`, adjusting to ECLIPTIC
gives about `[0.597567, 0.356488]` radians. With a Galactic display layer
active, it instead gives about `[2.582935, -0.784427]` radians. An active
BARY display layer also changes the result of an LSRK-to-GEO adjustment
of the same spectral reference pixel. casa-rs uses the native direction
and native reference-pixel frequency, then resets the display layer on
the coordinate whose native code changed.

## A rejected combined conversion-frame request changes the direction frame

CASA 6.7.6.14 applies the direction conversion in `coordsys.setconversiontype`
before it validates the requested spectral frame. With `direction="GALACTIC"`
and `spectral="invalid"`, the call raises after changing the direction
conversion. casa-rs preserves both conversion layers when the call fails.

## Sampled spectral frequencies can depend on NumPy byte order and stride

On a little-endian host, CASA 6.7.6.14 accepts
`cs.setspectral(frequencies={"value": column, "unit": "MHz"})` with a
big-endian Float32 FITS table column containing `[1400, 1401, 1402]`.
It stores the middle channel at about `3.00160934e-33 Hz`. This matches
reading the same bytes as native-endian floats. The error persists after
saving and reopening an image. casa-rs stores `1401000000 Hz`.

A packed NumPy record with a native Float64 frequency followed by a
Float32 weight gives the frequency column a 12-byte stride. With
`[1400, 1400.052, 1400.104]` MHz and weights of `0.5`, both CASA and
casa-rs store the middle channel near `7062.5 Hz`, consistent with an
8-byte stride. The expected value is `1400052000 Hz`. Using
`np.ascontiguousarray(column, dtype=np.float64)` as the frequency values
preserves the expected frequencies in both cases.

## Rebuilding a sampled spectral axis can relabel its rest frequency

CASA 6.7.6.14 passes the old rest-frequency number to the new `setspectral`
table in Hz. If the old coordinate declares MHz, a rest frequency of
`1420.405751786 MHz` becomes `1420.405751786 Hz`. casa-rs converts the active
rest frequency to Hz before building the new frequency or velocity table.

The same setter accepts a positive rest quantity with incompatible units,
such as `21cm`, and records it as `0.21 Hz`. It can also store an infinite
rest frequency. casa-rs rejects these inputs while preserving the prior
spectral coordinate.

## Reflected Quality pixels keep their original labels in CASA

For a Float image of shape `[3, 2]` with a linear axis and a Quality axis
ordered `DATA, ERROR`, CASA 6.7.6.14's `image.transpose(order="-10")` places
the error pixels first but labels them `DATA`. casa-rs reverses the labels
with the pixels and retains their association after reopening the image.

## FITS export can abort on an image with a native Quality coordinate

Exporting a Float native image with a two-plane Quality coordinate
(`DATA` and `ERROR`) with `image.tofits` terminates pinned CASA 6.7.6.14
with a floating-point exception. With the Quality axis removed from the
public layout and the `ERROR` plane fixed in the record, export terminates
with a segmentation fault. casa-rs raises a Python error and preserves the
image in both cases. Its single-HDU FITS writer cannot represent the data
and error semantics of a native Quality coordinate.

## Mixed conversion of a nested coordinate system can crash

CASA 6.7.6.14 restores a two-axis Linear coordinate system stored as an
outer `coordsys0` coordinate. With child units `m` and `s`, both
`coordsys.convert([6.0, 7.0], unitsin=['pix', 'pix'], unitsout=['cm', 'ms'])`
and the equivalent `convertmany([[6.0], [7.0]], ...)` segfault. Casa-rs
raises a Python error and leaves the coordinate record usable. Scalar and
batched `toworld` and `topixel` continue to use the nested transform.

The same CASA version can also segfault in `coordsys.summary(list=False)`
when a nested Linear system retains two pixel axes but its inner
`worldmap0` removes one world axis. Casa-rs reports the incompatible
axis counts and leaves the coordinate tools usable for transformation.

## An empty nested list crashes `coordsys.convertmany`

CASA 6.7.6.14 exits with a segmentation fault when a two-axis coordinate
system receives `convertmany([[], []])`. The equivalent NumPy array with
shape `(2, 0)` returns an empty double array of that shape. casa-rs returns
the same empty array for both representations.

## Invalid slice indices can terminate `image.getslice`

On a `[7, 8, 3]` image, CASA 6.7.6.14 aborts on `getslice([0, 2],
[0, 2], coord=[0, 0, 100])`. Its axis-vector reader also accesses the
second entry when an explicit list contains only the first axis. casa-rs
raises a Python error for an out-of-range fixed coordinate or a missing
second axis and preserves the attached image. An explicit `npts=None` also
aborts CASA. casa-rs raises a type error for that argument.

## `image.transpose` can change the metadata of a reflected sample

In CASA 6.7.6.14, reflecting an axis negates the corresponding world
increment. In a `[4, 6, 5]` image with a direction matrix
`[[1, 0.2], [-0.3, 1]]`, `transpose(order="2-01")` moves the sample at
`[1, 2, 3]` to `[3, 2, 2]` and changes its reported direction. casa-rs
reflects the matching pixel column of the coupled transform and preserves
the sample's world position.

For a `[4, 5, 2, 6]` image, `transpose(order="-30-21")` reverses the
spectral and Stokes samples but retains the original beam grid and Stokes
labels. casa-rs moves each sampled plane with its original label and
restoring beam.

For a six-pixel tabular axis with pixels `[0, 1, 3, 5]` and worlds
`[100, 101, 111, 120]`, the reflected pixel 1 represents the original
pixel 4. CASA reports 119 there. casa-rs reflects the lookup grid and
reports the original interpolated value of 115.5.

If an image has pixel axes `[Stokes, Frequency]` and world axes
`[Frequency, Stokes]`, CASA 6.7.6.14 reflects Stokes pixels for the named
order `["-Frequency", "Stokes"]`. casa-rs resolves the names through the
world-to-pixel mapping, so this order reflects the frequency planes.

## Unequal image-section strides can shift coupled sky coordinates

On a SIN direction plane with reference pixel `[0, 0]` and PC matrix
`[[0, -1], [1, 0]]`, CASA 6.7.6.14 applies a stride of `[2, 1]` by doubling
the first world increment. It reports about one arcminute of declination change
between output pixels `[0, 0]` and `[1, 0]`. The selected input pixels
`[0, 0]` and `[2, 0]` are about two arcminutes apart. This affects the
section geometry used by `image.subimage`, `image.pad`, and `image.pbcor`.
casa-rs scales the PC matrix with the increments so that each selected
pixel retains its sky position.

## Fluxscale dictionaries can select the wrong windows in `setjy`

CASA 6.7.6.14 documents `spw` as a selector for valid windows in a
`fluxdict`. Its Python wrapper calls `ms.msseltoindex` on the class when
`spw` is explicit, raising `AttributeError` before writing. With an implicit
selection, all `fluxd=-1` and a nonzero fitted flux, the wrapper passes an
empty window list. The imager interprets it as every window and can replace
an existing model. casa-rs applies the intersection of the selected window
IDs and the valid dictionary entries. An empty intersection leaves the
scratch and virtual models intact.

A `fluxscale(fitorder=0)` dictionary can also contain only the fitted
intercept in `spidx`. CASA's wrapper indexes the first element after
removing that intercept and can raise `IndexError`. casa-rs uses zero
spectral index for this constant fit. The local oracle compares the
corrected cases with equivalent CASA manual models and checks preservation
of the input model. [#1519](https://github.com/bglenden/casa-rs/issues/1519)

## Listing the Butler–JPL Horizons 2010 objects in setjy raises before displaying them

With `listmodels=True` and `standard="Butler-JPL-Horizons 2010"`, CASA
6.7.6.14 calls an unavailable `logsink.posta` method and raises
`AttributeError`. The object names are already defined in the task.
casa-rs displays that list and returns the empty listing result without
opening a MeasurementSet. [#1519](https://github.com/bglenden/casa-rs/issues/1519)

## A resolved setjy model uses the wrong manual spectral law

In CASA 6.7.6.14, `setjy(standard="manual", model="3C286_L.im",`
`fluxdensity=2.4, spix=-0.74, reffreq="1.41GHz")` writes zero
visibilities in the 1.413 GHz VLA band. With `spix=0`, `scalebychan=True`
and the default 1 GHz reference, CASA incorrectly gives the image a
frequency-dependent amplitude. The resolved-image branch evaluates the
spectral polynomial at a frequency in Hz and uses the result as a power
of the frequency ratio. casa-rs evaluates the documented polynomial in
`log10(f / f0)`, as used by the manual point-source model. It normalizes
the existing image morphology to that intensity per channel or at the
representative frequency for constant scaling. [#1519](https://github.com/bglenden/casa-rs/issues/1519)

## CASA uvsub drops the second feed basis of a resolved virtual model

In CASA 6.7.6.14, an MS with RR/LL on one window and XX/YY on the next can
hold two valid `SetJyGridFT` records for a resolved IQUV image. `ms.uvsub`
uses the first window's circular model and subtracts zero on the linear
window, even when CASA itself wrote both records. Scratch `setjy` predicts
nonzero visibilities on both windows. casa-rs reads either writer's
records and applies the matching Fourier grid on each window.
[#1519](https://github.com/bglenden/casa-rs/issues/1519)

## getcalmodvla rejects a documented calendar reference date

CASA 6.7.6.14 accepts a `YYYY-MM-DD` observation date but raises
`TypeError` for the same `refdate` format. It parses the date into MJD
and then tests the original string against zero. casa-rs uses the
parsed MJD to decide whether to include `refdate` in the request and
keeps the supplied calendar date in the component list provenance.
[#1519](https://github.com/bglenden/casa-rs/issues/1519)

## Convolution can produce isolated infinities in an otherwise undefined plane

CASA 6.7.6.14 spreads an unmasked NaN through the FFT axes in
`image.convolve`. The validity mask and planes along degenerate kernel
axes are independent. For an unmasked infinity, a four-pixel input
`[1, 1, 1, inf]` with kernel `[1, 0, 0]` and `scale=1` produces
`[nan, nan, inf, nan]`. The surviving infinity depends on the transform
and padding. Casa-rs returns NaN throughout the affected plane when
convolution mixes a valid nonfinite value, so the result is consistent
across direct accumulation, FFT blocks, and tile sizes. A kernel with no
active axes still applies the scalar coefficient with IEEE arithmetic.
Masked samples contribute zero and the output retains the selected input
validity.

## Solar System setjy drops a scan or time restriction

CASA 6.7.6.14 uses the requested scan to choose the epoch for
`setjy(standard="Butler-JPL-Horizons 2012")` but omits the scan when writing
`MODEL_DATA`. Even when one scan has been selected, the task replaces
existing models in other scans of that field and spectral window. With a
time range, it writes the correct rows but calculates the spectrum at the
first timestamp outside the requested range because it passes `timerange`
where the CASA tool expects `time`.

casa-rs uses the scan and time selection both for the model epoch and for
writing. A pinned comparison checks the selected scan against CASA and
verifies that unselected model cells retain their previous values. A
second comparison physically selects the requested time range in the CASA
reference MeasurementSet and checks both the returned flux and complex model
visibilities.

## Solar System setjy changes the integrated flux for reversed channel widths

CASA 6.7.6.14 passes the two channel edges in reverse order to its
brightness integrator when `CHAN_WIDTH` is negative. For a Titan channel
centered at 345.9 GHz with a 1 GHz bandwidth, the reported flux changes
by more than ten percent when only the width's sign is reversed. A
one-channel spectrum also changes its reference edge.

casa-rs integrates the physical band from its lower to its higher
frequency. A paired one-channel check compares both signed widths with
CASA's positive-width result, including the model published to the
MeasurementSet.

## setjy fails to read an observation selector supplied as a string

CASA 6.7.6.14 assigns its local observation selector only for non-string
values when `usescratch=True`. For example, `observation="1"` raises before
selecting a row, while `observation=1` reaches the same documented selector.
casa-rs resolves either form. The 2012 Solar System comparison uses the
integer form in CASA and the string form in casa-rs against an MS with two
observatory rows.

## imager.setjy can abort when the manual reference frequency is omitted

CASA 6.7.6.14 can terminate the Python process when
`imager.setjy(fluxdensity=[5, 0.6, 0.2, 0.1], standard="Perley-Butler 2017")`
uses the declared empty `reffreq` default. The binding constructs a spectrum
with a zero reference frequency, which the component library rejects.

casa-rs supplies the task's 1 GHz reference when the tool parameter is
omitted. The fixed-flux comparison uses that explicit frequency in CASA
and the default in casa-rs.

## An empty imager.setjy selection can widen the next ft

In CASA 6.7.6.14, `imager.setjy(field="0", scan="999", ...)` returns
a format-only record when the scan matches no data. The call also
rebuilds the visibility iterator over the full MeasurementSet. A subsequent
`ft` can then replace model cells outside the preceding `selectvis`.

casa-rs preserves the existing selection when the new scan matches no rows.
A paired test verifies the format-only return, unchanged model cells for the
empty call, and the scope of the following `ft`.

## Image decomposition counts masked emission and fits empty backgrounds

CASA 6.7.6.14 counts masked samples in `image.decompose`. On a 9 × 11
Float image with peaks 7 at [1, 2], 1 at [3, 4], and 4 at [5, 6],
`decompose(simple=True, threshold=1, fit=False)` returns three islands
after its default mask excludes [1, 2]. An expression mask accepting
only the 7 peak also leaves all three bounds. The native
decomposer reads raw pixels from the selected subimage. Casa-rs combines
the default and requested masks with the selected region before
thresholding so excluded samples cannot become sources.

On an 11 × 13 zero image, CASA reports zero regions with
`decompose(simple=True, fit=True, threshold=0.7)`, then starts fitting
143 components to the background. Casa-rs returns empty component and
bound matrices when the detection set is empty.

A fit can also be underdetermined. Three samples with values 9, 3, and 1
at [7, 7], [8, 7], and [8, 8] constrain fewer than the six parameters
returned for a 2D Gaussian. With `threshold=0.7`, `maxretry=0`, and
`maxrms=0.0001`, each implementation reconstructs all three samples to
within 0.00001. The independent solvers can select different centers,
widths, and angles from the valid solutions. Casa-rs also uses a fixed
retry sequence so fits with identical inputs are reproducible.

### predictcomp leaves requested figures unwritten

With CASA 6.7.6.14, a valid `antennalist`, `showplot=True` and a nonempty
`savefig` return a component list and `savedfig=None`. The task produces
no figure. This also leaves the documented marker, axis and legend controls
without an effect. casa-rs projects the specified array at the observation
epoch, evaluates the model's visibility amplitudes at the requested
frequencies, and renders the requested figure.

### predictcomp 2012 scales the disk position angle as arcseconds

The Horizons 2012 helper passes the ephemeris `NP_ang` model angle, in
degrees, to `componentlist` as arcseconds. For Jupiter at MJD 60000 this
stores an angle of about 0.0931 degrees instead of about 335.11 degrees.
casa-rs uses the ephemeris angle in degrees, as for the 2012 `setjy` model.
This preserves the projected disk orientation when the table is used to
predict visibility amplitudes.

### predictcomp can reuse stale task output for a rounded epoch

The CASA task removes a previous component list using a filename formed
from the full Python frequency and epoch strings. The imager generates
its filename with six significant digits. For repeated 3C286 predictions
at MJD 58000.25 with the same first frequency, changing the final
frequency can leave the old spectrum in place while the task reports the
new frequency grid. The casa-rs task replaces a prior component list at
the generated path after completing its new table.

## A circular deviation window with an all-true footprint can abort

On a 15 × 17 Float direction image, CASA 6.7.6.14 terminates the Python
process with a segmentation fault during
`image.deviation(xlength=3, ylength="", stattype="npts")`. The 1.5-pixel
radius includes all nine pixel centers of the bounding square, so there
is no footprint mask. The diagnostic assumes it exists when reporting
the circle size. Casa-rs computes the documented circular statistic
and clips the window at the image's edges, returning counts of 9 in
the interior, 6 at an edge, and 4 in a corner for an unmasked image.

## Image FFT can lose precision on real Double input

In CASA 6.7.6.14, create an 8 × 8 Double image with `1 + 2^-25` at
`[4, 4]`, `-1` at `[5, 4]` and zeros elsewhere. Both values survive a
native image round trip. The central coefficient of `image.fft` is the
sum of the pixels, yet the real and complex outputs both give zero.
This agrees with rounding the input to Float before transforming it.
With the same values stored as DComplex, CASA returns `2^-25`.

Casa-rs promotes real Double pixels directly to DComplex for the
transform and returns `2^-25` for both double-precision input types.

## Image FFT can use the wrong explicit axis or abort on a coupled coordinate

CASA 6.7.6.14 indexes its array of requested FFT axes with the requested
axis value itself. On a 7 × 8 linear image, `image.fft(axes=[1], complex=...)`
can transform the first axis. The requested value 1 is outside the one-entry
list. Casa-rs transforms the requested second axis and rejects axes outside
the image's rank before creating outputs.

CASA can also terminate the process when only one axis of a coupled
linear coordinate is selected. A 7 × 8 image with linear transform
`[[1, 0.2], [0.5, 1]]` and `fft(axes=[0], complex=...)` reproduces it.
The linear-coordinate Fourier operation rejects the partial inversion,
after which the tool dereferences the absent coordinate. Casa-rs returns
the coordinate error and leaves the output destinations untouched.

For a Fourier transform of a linear frequency or time coordinate, CASA
6.7.6.14 labels the output in seconds or hertz and uses the input's
unconverted increment. A four-pixel axis with 2 MHz spacing produces
`0.125 s`, while the same axis expressed as 2,000,000 Hz produces
`1.25e-7 s`. A four-pixel axis spaced by 2 ms likewise produces
`0.125 Hz` instead of 125 Hz. Casa-rs converts the spacing to hertz or
seconds before taking the reciprocal so equivalent inputs give the same
Fourier coordinates.

### `image.findsources` can abort on a transposed plane or an invalid source count

On a Float image of shape `[21, 23]` with a compact off-center source,
CASA 6.7.6.14 finds the source in the original sky plane.
After `transpose(order="10")`, the default point search aborts with a heap
error in a separate process. `SkyComponentFactory::encodeSkyComponent`
swaps flux and the first position on a latitude-first sky plane and accesses
the sixth parameter even for a three-parameter point source. A transposed
four-axis image with two singleton axes can instead return an incorrect sky
position. Casa-rs maps both pixel positions and ellipse endpoints through the
direction coordinate's axis order. The search area still uses the selected
image's pixel order.

A search on a Float image with an unselected third nondegenerate axis aborts
with `Slicer error:IPosition-lengths differ` in CASA, which uses a
two-dimensional slice after dropping singleton axes. Casa-rs requires a
two-dimensional sky plane and reports a Python error before reading pixels if
more than two nondegenerate axes remain. Selecting one channel or polarization
before the search still works.

`nmax=0` crashes CASA because the search accesses an empty result matrix.
Casa-rs returns an empty component list. A negative count aborts on CASA's
negative matrix dimension and raises a Python error in casa-rs.

The first two mask rows initialize `inDone` from the mask instead of its
inverse. On a 16 × 17 Float image with a compact peak centered at row 1 or
2, CASA finds no source with an all-true mask. When the first two rows are
masked off, CASA reports the source anyway. Casa-rs preserves the regular
scan starting at row 3 for both masks, so rows excluded by the mask cannot
contribute to these detections.

For a native J2000 sky coordinate with its conversion type set to Galactic,
`findsources` returns Galactic longitude and latitude, approximately
`(1.68201, -1.05039)` radians for an off-center point in a synthetic image
centered at J2000 zero. CASA tags these values as J2000, so a component list
using that record interprets a different sky position. Casa-rs tags the
angles with the frame used to compute them. Gaussian directions and their
position angles are computed in that same frame.

### `image.fitcomponents` writes fitted estimates in the wrong pixel grid

In CASA 6.7.6.14, fitting a Gaussian centered at pixel `[14.2, 17.7]` in a
31 × 34 image with the default sky coordinates reports the correct
`pixelcoords` in the fit record. The same call writes `14.9998, 17.0002`
in the `newestimates` file. `ImageFitterResults::writeNewEstimatesFile`
inserts the component direction in radians into a coordinate system whose
world values use the visible direction units. Casa-rs writes the fitted
center in the original input pixel grid, which is what the estimates-file
reader expects.

The detailed fit record also inherits the direction-label mismatch described
for `findsources`. With a J2000 sky coordinate and a Galactic conversion
frame, CASA returns the fitted direction near `(1.68200, -1.05040)` radians
tagged J2000. Casa-rs labels the fitted direction with its conversion frame.

The optional summary labels the frequency column `GHz` but writes raw world
values. The default spectral axis reports channel 1 as `1.415e+09` under that
heading, while the component's frequency record correctly reports
`1.415 GHz`. Casa-rs converts the summary column to GHz.

A masked value of 100 next to a 7 Jy/pixel Gaussian gives a reported peak
uncertainty of 1.7604 Jy/pixel without a `residual` output in CASA 6.7.6.14.
Requesting that output gives about `3.4e-9 Jy/pixel` for the same fit. CASA
uses all entries in its anonymous residual image for the first RMS and
honors the source mask for the second. Casa-rs computes fit uncertainties
from valid pixels whether or not a residual image is written.

When fitting Stokes Q or U in a multi-Stokes cube, CASA 6.7.6.14 reports the
selected polarization's fitted flux but writes its model and residual pixels
to the first polarization plane. A rank-five image with an ancillary axis
selected at pixel 1 shows the same mismatch. The output write position is
initialized to zero and only the spectral position is updated. Casa-rs
writes the fitted result to the selected polarization and ancillary position.
The input grid and validity mask remain present in both requested images.

### `image.fitprofile` can leave a model after refusing the residual

Fit a Gaussian to a 2 × 2 × 31 Float cube with `multifit=True`, a new
model name and an existing residual image. CASA 6.7.6.14 raises
`already exists` and leaves the new model on disk. The original residual
is intact. `ImageProfileFitter::fit` writes the model before attempting
the residual. Both use the default `overwrite=false`. The separate
solution and normalized sigma writers allow replacement.

The shared casa-rs fitter checks both spectrum paths before publishing
any images. A collision preserves the input and existing residual and
leaves no partial model. This also protects callers of `specfit` and
`spxfit`. [The regression tests](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_image_fitprofile.py)
check rollback and the distinct replacement rules.

### A fully fixed Gaussian can crash `image.fitprofile` on Linux

Start with a 3 × 2 × 31 Float cube filled with 7. Call CASA 6.7.6.14
with `axis=2, multifit=True, chans="4", pampest=7, pcenterest=0,`
`pfwhmest=4, pfix="pcf", logresults=False`. The Linux x86-64 wheel
segfaults with or without an amplitude output. Selecting channels
`4~5` also crashes. With those two channels and `pfix="cf"`, both
engines fit amplitude 7.54860507. Both reject fitting a free amplitude
to a single sample.

With no free parameters, `GenericL2Fit<double>::buildMatrix` still
calls `LSQFit::makeNorm`. It requests row zero before looping over the
unknowns. The Linux trace at `buildMatrix+0x1ee` showed zero unknowns,
a null matrix and a load from address `0x20`. This happens before
writing an image. Earlier [paired checks](https://github.com/bglenden/casa-rs/pull/2098)
completed on another build.

Casa-rs evaluates the supplied Gaussian and reports zero parameter
errors. In `test_fully_fixed_gaussian_evaluates_the_selected_channel`,
both readers recover the six valid amplitudes and model values of 7,
zero errors and residuals, and the selected frequency of 1,414,989,000 Hz.

### `image.fitprofile` can mislabel or leave part of a fitted spectrum

In CASA 6.7.6.14, collapsing the spatial axes of a cube centered on
J2000 zero can place the averaged spectrum near the antipode. On a
5 × 7 × 27 synthetic line cube the direction record reports a right
ascension of 12 hours. With default detailed logging the inverse
projection can fail and the call raises even though the spectral fit
converged. Casa-rs uses the original direction coordinate evaluated
at the selected spatial pixel midpoint, including for its model and
residual products.

In the same process, fit an 11-channel spectrum with a model image and
then reject a fit to a 23-channel spectrum using an amplitude range.
CASA's failure buffer keeps the first call's 11-channel shape. Only the
first 11 channels of the rejected model are NaN and masked. A later
shorter fit can instead attempt a slice larger than its output.
Casa-rs uses the current spectrum's shape to mark every rejected
channel invalid. Profiles skipped by `minpts` still retain the input
pixels and mask in the products.

A log-transformed polynomial with every coefficient fixed crashes
CASA during fitting. Casa-rs evaluates the given coefficients in log
space and reports their zero parameter errors without trying to estimate
a covariance. Pixels outside the log function's domain remain masked.

For an explicit direction-axis fit on a spectral cube, CASA rejects
the fit with `The X vector must have some elements` even though the
box supplies 23 pixels on the requested axis. The spectral-axis branch
precomputes its abscissa and the alternate-axis branch fails to supply
one. Casa-rs derives the fit abscissa from the requested pixel axis and
reports its center and width in that axis's world units.

With a Galactic conversion frame on a J2000 image, the angles in the
`fitprofile` direction record are Galactic but CASA labels and formats
them as equatorial. Casa-rs reports the conversion frame and displays
its longitude and latitude in degrees.

CASA calculates the reported integral uncertainty by multiplying
relative errors by the signed line integral. A fitted absorption
line therefore has a negative uncertainty. Casa-rs preserves its
negative integral and reports the standard error as a nonnegative
magnitude.

For a Gaussian multiplet with tied peaks of 6 and 3 and an accepted
amplitude range of 4 to 7, CASA accepts both peaks because its
constraint loop repeatedly examines the first peak. Casa-rs checks
the range against every component of the multiplet.

A synthetic Gaussian centered at channel 15 with its peak and width
fixed gives a different center in CASA after its peak and sample values
are scaled from 1 to 10⁻¹⁵. The velocity center shifts by about
0.0175 km/s. Casa-rs scales the solver's damping to its curvature and
fits the same physical center at both intensities.

### `image.getprofile` can return values on a different axis than requested

On a 4 × 5 × 1 × 7 image, CASA 6.7.6.14 returns the right pixels for
a region selecting channels 1 through 5, but with `frame="BARY"` its
reported frequencies come from channels 0 through 4. The conversion
uses the original coordinate system with channel numbers starting at
zero. Casa-rs converts the actual selected channels and pairs their
coordinates with the corresponding reduced samples.

A declination profile on the same image can fail an
`AlwaysAssert newWorldOrder.nelements() == nWorldAxes()` when a world
unit is requested. Casa-rs keeps the selected declination axis and
evaluates its coordinates along the spatially collapsed image grid.

With `spectype="beta"` and `unit="m"`, CASA reports its unchanged
frequency values while labeling them as meters. Casa-rs rejects
relativistic velocity with a wavelength unit, as it does for radio
and optical velocity.

For a region retaining channels 1, 3 and 5, CASA returns samples at
those channels but numbers the `planes` array 1, 2 and 3. The same
contiguous numbers appear in `coords` when pixel units are requested.
Casa-rs reports the original sampled pixel numbers.

### `image.histograms` can abort on duplicate axes

On a 5 × 3 Float image with `axes=[1, 1]`, CASA 6.7.6.14 aborts
inside the lattice collapse. It checks each axis in isolation and
passes a duplicated axis to the tile iterator. Casa-rs raises a Python
error for duplicate axes and keeps the image attached and its pixels
intact.

### `image.maxfit` can select the wrong channel or crash on an all-masked image

On a direction cube with peaks of +6 in one channel and +2 and −12 in
another, CASA 6.7.6.14 returns the weaker positive source with
`negfind=False` and the +6 source with `negfind=True`. The
plane-selection branch applies the opposite sign policy to the one
documented, and the subsequent source search can miss a negative peak.
Casa-rs ranks positive peaks by value by default and ranks both signs
by magnitude with `negfind=True`, retaining the fitted peak's sign.
It ranks fit-eligible peaks by their sampled pixel values. A broad
source with a larger fitted height cannot replace a sharper source
whose sampled peak is stronger. The fit can resolve an extremum
between two equally bright adjacent pixels.

### `image.moments` can report an extreme channel in the wrong Doppler convention

On a spectral cube with nine monotonically increasing channel intensities,
a rest frequency of 1.1 GHz and observed frequencies near 1.415 GHz, CASA
6.7.6.14 uses optical velocities for the weighted coordinate with
`doppler="OPTICAL"`. The median, maximum and minimum coordinates still
use radio velocities. Casa-rs converts the selected channel to the
requested Doppler convention for every coordinate-valued moment.

On a one-axis tabular image with world coordinates `[3, 4, 10, 14, 64, 80]`,
a region retaining pixels 1, 3 and 5 should carry world coordinates
`[4, 14, 80]`. CASA 6.7.6.14 uses different coordinates for the
weighted and maximum-coordinate moments and the output reference
pixel. Casa-rs preserves the world coordinates evaluated at the
original selected pixels.

Collapsing the Stokes axis of a cube with distinct restoring beams
per polarization raises a restoring-beam error in both implementations.
CASA can create the named output directory before it raises. Casa-rs
checks the beam count before publishing any output image.

With a Gaussian smoothing width of zero and an inclusion interval,
CASA can produce a moment image with no valid samples because the
smoothing kernel is undefined. Casa-rs rejects the zero width before
allocating or publishing an output.

With automatic noise estimation and an all-zero spectrum, the CASA
noise histogram can fail to fit. Its caller then uses a noise variable
that the fit did not assign. The pinned build masks the zero spectrum
for `method=["fit"]` and `method=["window", "fit"]`. Casa-rs rejects a
spectrum with no signal before calculating its SNR. Plain clipping
still returns a valid zero.

On an entirely masked Float direction image, default `image.maxfit`
can dereference an absent maximum and terminate the CASA Python
process. Casa-rs raises a Python error and preserves the image.

### `image.pv` can reject a strip with reversed endpoints

In a `[24, 26, 2, 5]` Float cube with the default sky coordinate,
CASA 6.7.6.14 accepts `start=[4, 7], end=[16, 7]`. Interchanging the
endpoints enters the 180-degree rotation path and raises a no-overlap
error even though the strip lies entirely inside the image. Casa-rs
samples the strip in the specified order, yielding the same values
in reverse along the offset axis.

With the same input axes transposed to `[Spectral, Dec, RA, Stokes]`,
CASA raises a coordinate assertion at output creation. Casa-rs writes a
readable result with axes `[Spectral, Offset, Stokes]` and the same
sampled values projected into that order.

When the native world-axis map is permuted independently of the pixel
axes, CASA removes the world axis with the same *index* as the collapsed
pixel axis. Some permutations reorder the output, omit an unrelated
coordinate such as Stokes, or fail an assertion. Casa-rs removes the
world axis associated with the collapsed sky axis and retains the order
of the other world axes.

In a diagonal strip centered exactly on a half pixel, CASA rounds the
two transverse endpoints separately. On a default `[60, 52, 1, 3]`
cube, `[8, 9]` to `[45, 40]` includes both equidistant rows with
`width=1`. Changing the second image axis to length 54 changes the
selection to one row. Other half-pixel centers can construct an
inverted region and fail. Casa-rs includes both equidistant boundary
rows, making the cut independent of low-order rounding and image
extent outside the strip.

### `image.regrid` can extrapolate just outside an integer-aligned region

On a default `[31, 33, 1, 7]` Float cube, regridding the inclusive box
`[3, 4, 0, 1]` through `[14, 19, 0, 5]` onto the original coordinate
record can mark adjacent rows or columns valid in CASA 6.7.6.14. A
sky-coordinate round trip moves those samples across the linear
interpolator's boundary by a fraction of a pixel at floating-point
precision. Casa-rs uses the exact integer shift on the same tangent
plane, preserving the selected region's validity boundary.

### `image.rotate` can reject an overlapping right-angle sky rotation

For a default `[24, 26]` direction image, CASA 6.7.6.14 rejects
`rotate(pa="90deg", method="nearest")` with a no-overlap error.
The longitude and latitude grids still overlap after a right-angle
rotation about the reference pixel. Casa-rs samples the actual
overlapping pixels and masks the portions outside the source.

At `pa="180deg"` on the same grid, CASA's linear and cubic interpolators
can include pixels just outside the top or left edge. A sky-coordinate
round trip moves some positions back inside the interpolation cutoff.
Casa-rs checks the sky projection and reflects the pixel about the exact
reference pixel, so those positions remain outside the grid.

### `image.rotate` can permute the coordinate axes when dropping a singleton

For a Float `[24, 26, 1, 7]` cube transposed with `order="2301"`,
CASA 6.7.6.14 returns shape `[7, 24, 26]` from `rotate(pa="35deg",
dropdeg=True, replicate=True)` but assigns Direction, Direction and
Spectral coordinates in that order. With per-channel restoring beams,
it fails because the spectral dimension no longer agrees with the beam
record. Casa-rs retains Spectral, Direction and Direction in pixel order
and keeps each beam on its original channel.

On a default direction image of shape `[1, 26]`, CASA 6.7.6.14
can also terminate when `rotate(pa="35deg", dropdeg=True)` removes one
axis of the required two-axis plane. Casa-rs rejects the resulting
coordinate geometry with an error.

### `image.rotate` can replace the only pixel of a linear plane with zero

On a linear `[1, 1]` image whose pixel is 5, CASA 6.7.6.14 returns zero
from `rotate(pa="35deg", method="linear")`. Both singleton axes are
removed from the interpolation pass, leaving the initialized output pixel
instead of copying the input. Casa-rs preserves the original pixel, mask
and coordinates when the rotation has no sampled axis.

### `image.sepconvolve` can replace an explicitly selected kernel axis

On a `[13, 15]` Float image with an impulse at `[6, 7]`, the pinned
CASA 6.7.6.14 call `sepconvolve(axes=[1], types=["boxcar"], widths=[4])`
spreads the impulse along pixel axis 0. The parser assigns `-1` while
checking the sole axis, so the request takes the default branch.
Casa-rs respects the supplied axis and applies the kernel to axis 1.

The Python wrappers for `image.sepconvolve` and
`image.twopointcorrelation` also raise a `SystemError` for tuple-valued
axes, such as `axes=(0, 1)` when the rest of the call is valid. Casa-rs
reports a `TypeError` before creating or replacing an output.

### `image.sepconvolve` accepts undefined kernel coefficients

CASA 6.7.6.14 fills the processed profiles with NaN for a zero-pixel
Gaussian width. With width `[-2]` on a `[10, 12]` image it can terminate
while trying to allocate the kernel. Casa-rs rejects a nonpositive
Gaussian pixel width before publishing an output.

For an even profile length, the Hanning generator assigns symmetric
coefficients around the lower middle sample and leaves its trailing
coefficient uninitialized. Casa-rs assigns zero to the unused final
coefficient. The assigned coefficients retain CASA's normalization and
indexing.

### `image.twopointcorrelation` can terminate the Python process on invalid axes

For a `[5, 7]` Float image, CASA 6.7.6.14 can fault when a selected
axis is negative, such as `axes=[-2, 1]`. It can also abort on
`axes=[0, 0]` for a linear image. Casa-rs validates that the axes are
in range and strictly increasing before creating or replacing an output.

### `image.twopointcorrelation` can ignore a selected mask or region

On an unmasked `[11, 11]` Float image whose value is its first pixel
index, an external mask selecting values below 5 leaves 189 lags with
at least one valid pair. CASA 6.7.6.14 reports all 441 lags as valid. Its
correlation loop only checks the combined mask when the selected image
has a physical pixel mask. Adding an all-true pixel mask makes CASA
honor the selection. The same behavior occurs for a polygon region.
Casa-rs applies the combined validity to both endpoints of every pair.

For a direction image of shape `[1, 7]` with an all-false pixel mask,
repeated CASA 6.7.6.14 calls can also report valid samples near the zero
lag. Casa-rs reports every lag as masked because the input contains no
valid pairs.

## WVR global phase reversal can miss sparse spectral-window selections

CASA 6.7.6.14's `wvr.gcal(reverse=True, spw=[1])` uses the position of each selected window to build the reversal mask. Its writer then looks up that mask by spectral-window ID. A selection containing only window 1 therefore leaves that window's phase unchanged.

casa-rs applies the global reversal to each selected spectral-window ID. The compact ALMA comparison confirms that the corrected gain for window 1 is the complex conjugate of the ordinary gain, while the installed CASA result retains the ordinary sign. [Pinned CASA WVR tool source](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/tools/wvr/wvr_cmpt.cc?at=refs%2Ftags%2F6.7.6.14)

## Seeded WVR proposals vary across CASA C++ standard libraries

CASA 6.7.6.14 uses `std::normal_distribution` for LibAIR's proposal
sampler. With the same seed, Linux libstdc++ and macOS libc++ return each
Gaussian pair in opposite order. The projected draws change the accepted
fits. On the original ALMA `uid___A002_X8ca70c_X5_shortened.ms` fixture with
`segsource=False, nsol=5, rseed=27, refant='DA41'`, Linux CASA accepts three
fits and macOS CASA accepts four.

casa-rs uses a fixed draw order on both platforms. The Mac and Linux native
posterior rows agree, and the seeded fit agrees with the pinned Linux CASA
reference. This keeps native seeded calibration reproducible across hosts.
[Pinned CASA proposal sampler](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/bnmin1/src/metro_propose.h?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2)

## WVR can move successful atmospheric fits into earlier segments

On the recorded ALMA test MeasurementSet `uid___A002_X8ca70c_X5_shortened.ms`,
CASA 6.7.6.14 and casa-rs recover the same two successful atmospheric fits.
The other two fits have zero Bayesian evidence. LibAIR's
`doALMAAbsRet` advances its segment-boundary index only when a fit succeeds.
`SimpleMultiple` consequently attaches those two successful fits to the
first and second segments even though they measured the second and fourth.

casa-rs keeps both successful fits at their original times. The oracle
reconstructs the CASA and corrected gain tables independently from the
coefficients logged by CASA and the recorded radiometer temperatures.
The native output agrees with the correctly assigned gains within
`2.5e-5` normalized RMS. The incorrect CASA assignment produces a gain
difference of approximately `0.123` normalized RMS.

## WVR can dereference a missing single retrieval

For the same recorded ALMA observation, CASA 6.7.6.14 with
`segsource=False, toffset=-1.0` retries after a zero-evidence fit. In that
retry the only selected measurement is flagged. LibAIR's
`ALMAAbsProcessor` returns a null pointer when no fits remain and the
tool dereferences it while calculating gains. The paired oracle
reproduces the segmentation fault in a subprocess.

casa-rs returns a failed retrieval with `rval=1` and publishes no table.
The nearby two-retrieval case with the same time offset has a valid fit
and produces the same gains in both engines.


## Replacing a native image alias can mix a peer's pixels and history

Open a Float native image through a symbolic link using one image tool.
Then rename a different image over that link using a second tool with
`overwrite=True`. In CASA 6.7.6.14, a first tool that already read pixels
keeps reading the original table's pixels, while `history()` reads the
replacement table's history. When its first pixel read happens after the
rename, it can also read the replacement's pixels. With the pixel reader
already open, the renaming tool can continue reading the peer's cached
pixels. Casa-rs binds the peer to its original table and the renaming tool
to the moved table. The peer retains the name supplied when it was opened.

CASA 6.7.6.14 also permits replacing a destination link inside a native
table that an image or table tool has open. Casa-rs applies its existing
containing-table ownership checks before changing a link. The call returns
a busy-table error and preserves both paths, since a link under a table
can participate in its live subtable layout.

## Invalid Jy/K factors can publish unflagged nonfinite gains

The pinned CASA 6.7.6.14 `gencal(caltype='jyperk')` and `getjyperkalma`
convert factors to antenna gains with `1/sqrt(factor)`. A zero factor writes
an unflagged infinite gain. A negative factor writes an unflagged NaN.
Casa-rs rejects a factor that cannot yield a finite positive single-precision
gain, and any accumulation that overflows or underflows to zero. If the caller supplied a calibration table
to update, the original table remains intact. The Jy/K oracle tests the two
invalid factors and checks the existing table after the rejection.

## A flagged F Jones coefficient can leave unflagged visibilities

In CASA 6.7.6.14, a flagged TEC coefficient for the last antenna in a circular-feed
`F Jones` table leaves that antenna's Jones matrix at its nominal identity with
both receptors marked valid. Applying the table leaves its baselines
unflagged even though a correction is missing. Casa-rs flags the affected
correlations when the apply mode writes flags and retains the valid antenna's
correction. The TEC oracle exercises this difference using a CASA-written table.

## An empty EOP result can delete an existing calibration table

With an existing `Fringe Jones` destination, CASA 6.7.6.14 starts by creating a
fresh destination. If an input EOP file contains no updates or cannot be read,
CASA removes the destination during cleanup. Casa-rs stages a replacement only
when it has finished generating a nonempty product. The existing table survives
both a missing file and a file with no matching updates.

## EOP interpolation can ignore later daily samples

CASA 6.7.6.14 bounds the interpolation index by the number of columns in
its Python EOP dictionary. The bound is always three, so an observation
after the fourth sample can use two earlier values even when the input
covers the observed time. Casa-rs brackets the epoch by the available
samples. The seven-epoch EOP oracle checks the resulting delay against an
independent ERFA matrix calculation and measures the difference from CASA.

## A zero single-dish sky reference can write an unflagged infinity

CASA 6.7.6.14 divides the sky-subtracted visibility by a zero reference
spectrum and can publish infinite corrected values with the original
channel flag still clear. Casa-rs retains the value entering the sky step when the
sky spectrum cannot provide a finite correction and flags the channel
in modes that write flags. The paired sky-application oracle checks the
zero reference alongside usable channels.

## Position-switch sky calibration can include a flagged OFF row

In CASA 6.7.6.14, `sdcal(calmode="ps")` uses an OFF integration with
`FLAG_ROW=True` when its individual `FLAG` cells are clear. Calling the
C++ calibrater directly with `setsolve(type="sdsky_ps")` produces the same
result for both `DATA` and `FLOAT_DATA`. In a two-receptor, three-channel scan,
OFF powers of 32 and 2 with exposures of 1 and 4 seconds give a sky estimate
of 8 even when the first row is flagged. Applying that
reference with nearest interpolation to an ON power of 6 gives
`(6 - 8) / 8 = -0.25` in all six cells. All six remain unflagged.

Setting every cell flag on the first OFF row instead gives a reference of
2 and a corrected value of `(6 - 2) / 2 = 2` in CASA. Casa-rs treats either
mask as excluding those samples for both MSv2 and MSv4. The usable row
supplies the reference time and four-second interval. If every row in a
group is masked, the solution remains flagged and retains the mean time
and summed exposure of the entire group.

## Raster sky calibration can skip the last strip

CASA 6.7.6.14's raster gap detector tests the next element of an
uninitialized boundary array before adding the final integration count.
Repeated runs on the same 22-strip map can publish either 44 or 42
solutions. In the 42-solution result both references from the last strip
are missing. Casa-rs always includes the last strip and checks its
solutions against the selected integrations and the complete CASA runs.
[Pinned CASA raster source](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/synthesis/MeasurementComponents/SingleDishSkyCal.cc?at=refs%2Ftags%2F6.7.6.14)

## Double-circle gain calibration can abort on several selected channels

CASA 6.7.6.14 uses a scalar gain cell while copying the selected spectrum
into the solve buffer. On the paired total-power map, `sdgaincal` with
`spw='0:1~2'` terminates with `ArrayShapeError` because a one-channel
cell receives two channels. The same map with `spw='0:1'` produces scalar
solutions at the selected frequency. Casa-rs reports a catchable
single-channel requirement before publishing an output. The paired oracle
runs the CASA crash case in its own process.

With the field reference moved outside the mapped region, the same CASA
release can segfault when no integration passes the central-region filter.
Casa-rs returns a catchable solve error and preserves an existing
destination.

The filter interpolates pointings in time order and applies the resulting
selection mask in input order. This can shift the reference samples for
physically shuffled input rows. Casa-rs follows that selection and emits
solutions in the same spectral-window and time order as CASA.

## Single-dish smoothing can publish an incomplete MeasurementSet

CASA 6.7.6.14 creates the output of `sdsmooth` before it validates the
convolution. A partial channel selection whose width has no configured
convolver raises an error and can leave a MeasurementSet with zeroed spectra.
Casa-rs stages the output, reports the convolution error, and preserves an
existing MeasurementSet on a failed overwrite. A successful retry publishes
the completed replacement.

## Single-dish baseline tables can contain malformed singleton mask ranges

CASA 6.7.6.14 writes an isolated fitted channel as one endpoint when the
channel starts a spectrum's mask. Its own `apply_baseline_table` requires
start/end pairs and rejects an odd-length list. Casa-rs writes both
endpoints for singleton ranges. The paired baseline oracle applies the
resulting casa-rs table with CASA.

## Single-dish baseline mask padding can include channel zero in a weight

In CASA 6.7.6.14, use one 96-channel row in SPW 1. For channel
indices `c` from 1 to 95, set real XX and YY in `DATA` to `4 + c/32` and
`-3 - c/16`. Add 1 to both on odd channels and subtract 1 on even ones. Set
channel zero to 132 and -131 respectively. Flag XX channels 8 and 19–23
and YY channel 78. Run `sdbaseline('in.ms', spw='1:2~35;60~93',
reindex=False, blfunc='poly', order=1, blformat='table', bloutput='fit.bl')`.

XX has four fitted ranges. CASA pads YY's three ranges to
`MASKLIST=[2,35,60,77,79,93,0,0]`. With `in.ms` open in `singledishms`,
`apply_baseline_table('fit.bl', spw='*', outfile='out.ms',
updateweight=True, sigmavalue='stddev')` counts the final pair as
channel zero. The YY weight falls from the
inverse residual variance of the 67 fitted samples, `1.00122720`, to
`0.00419715`, as predicted by including that extra sample.

Casa-rs repeats the last range for fixed-family fits. Changing only the
padding to `[79,93]` in CASA's table restores the YY weight to `1.00122714`
with the same CASA reader. The XX weight stays at `1.00012231`.

## Single-dish baseline weight updates can fail when removing two columns

When both spectral noise columns exist, CASA 6.7.6.14 runs the baseline
calculation, then passes the space-separated string
`WEIGHT_SPECTRUM SIGMA_SPECTRUM` as a single column name to
`table.removecols`. The task raises after writing the MeasurementSet.
Casa-rs's task publishes the recalculated scalar weights and leaves out
both spectral columns. The direct tool retains the undefined spectral
columns in its output schema.

## Single-dish baseline reports accumulate clipped-channel counts

CASA 6.7.6.14 carries the clipped-channel count from earlier spectra in a
visibility buffer into a spectrum's CSV and text report. With one rejected
channel per spectrum and two polarizations, successive records can show
`1,1,2,2,3,3`. Casa-rs reports the number rejected in each spectrum.

## Single-dish baseline fitting accepts negative iteration counts in CASA

The CASA 6.7.6.14 task passes `clipniter+1` to the tool, which converts it
to an unsigned 16-bit fit count for the solver. A count of zero leaves the
input real spectra in the output and can write coefficients and RMS values
without performing a fit. Smaller values can wrap to very large fit counts.
Casa-rs requires a nonnegative `clipniter` and a positive direct-tool
`num_fitting_max`.

## Dense single-dish cubic splines can lose numerical accuracy in CASA

CASA 6.7.6.14 solves a normal system for the spline coefficients. On a
96-channel input with seeded Gaussian samples, the fitted residuals differed
from an independent B-spline least-squares calculation by RMS 0.0557 with
47 pieces and 0.5401 with 93 pieces. Casa-rs solves the design matrix with
an SVD. Its fitted residuals agreed with the independent calculation
within RMS (2.2\times10^{-8}) on both inputs.

## Single-dish automatic line masks can access invalid channels in CASA

CASA's line finder can call its median helper with zero searchable bins.
Its wing extension can also decrement an unsigned index at channel zero.
Casa-rs stops an averaging level when it has fewer than two eligible bins
and stops the wing at the start of the spectrum.

## Excluded channels can dominate a single-dish line fit

CASA 6.7.6.14's `SingleDishMS::fitLine` masks the solver samples but
estimates the peak, center and width from every channel in the range.
On the four-row `time-polarization.ms` regression fixture, negate YY,
set XX channel 45 and YY channel 70 to 50, and flag XX channel 45.
With `sdfit(spw='1:9~85^4', nfit=[1])`, neither spike is a fit sample.
The first XX center returned by CASA is about `-4.95e19` and the first
YY center is 2118. Both input Gaussians are centered at channel 43
with FWHM 8.

For each component with usable samples, casa-rs seeds the fit from
those samples. It integrates across internal gaps by linear interpolation
and converts the resulting area divided by peak to a starting FWHM
using the Gaussian or Lorentzian profile integral. Only measured,
selected channels enter the solver. The fully masked case retains
CASA's initial estimate.

## Single-dish line fitting can exceed its time bin on descending rows

CASA 6.7.6.14 iterates `fit_line` by data description and the uncombined
scan, state, and field keys. `SDMSManager::setIterationApproach` omits
`TIME` from this sort. The averaging iterator compares later time
stamps with its first buffer's time. With physical rows at 6, 4, 2, and
0 seconds and `timebin='1s', timespan='scan'`, CASA combines the four
spectra per hand into one. The same input in chronological order
produces four spectra per hand. casa-rs sorts the integrations by time
inside each grouping key so the requested interval holds for either row
order. The paired oracle verifies both CASA results and the native
chronological grouping.

## Single-dish polarization averaging can abort for one selected hand

In CASA 6.7.6.14, `PolAverageTVI::configurePolAverage` obtains its two
hand indices from the full POLARIZATION table setup. With an XX/YY MS
and `sdfit(pol='YY', polaverage='geometric', nfit=[1])`, CASA uses the
original pair to slice an array with just one selected hand and aborts
with `ArrayBase::operator()(b,e,i) - incorrectly specified`. casa-rs
resolves the two hands after correlation selection. When there is no
complete pair it uses the selected spectrum unchanged, as the
iterator's own skip message describes. The value agrees with fitting
the same selected hand without averaging.

## Single-dish line fitting aborts for negative component counts

CASA 6.7.6.14 uses `std::stoi` on the comma-separated list counts and
stores them in an unsigned vector. In list mode, `nfit=[-1]` reaches a
negative array shape and aborts outside the task exception handler.
casa-rs reports the invalid component count before allocating a fit and
keeps the auto-mode interpretation, where the line finder determines
component counts.

## A failed line fit can delete the previous report

CASA 6.7.6.14 removes an existing `sdfit` report at the beginning of an
overwrite. If a later selection or fit fails, the older report is
lost. casa-rs stages the text report and replaces the existing file
after successful processing.

## Atmospheric correction can remove an unrelated output directory

CASA 6.7.6.14 uses recursive directory removal for an existing
`sdatmcor` destination when `overwrite=True`. A nonempty directory
containing unrelated files is deleted before output is written.
casa-rs replaces a readable MeasurementSet or an empty placeholder
after preparing the new product. It preserves a nonempty directory
that contains no MeasurementSet.

## An empty atmospheric correction window selection raises a record-type error

CASA 6.7.6.14 resolves the windows to process separately from the windows
to output. With `spw='19', outputspw='23'` on the upstream total-power
fixture, the work list is empty. NumPy infers a floating-point array
for the empty list, and the `atmcor` record conversion rejects
`processspw` before it can write the requested data. casa-rs passes a
typed empty list and writes window 23 with its spectra unchanged.

## Atmospheric correction can substitute FLOAT_DATA for an explicit DATA selection

With both columns present, CASA 6.7.6.14 writes the same spectra for
`sdatmcor(datacolumn='data')` and `datacolumn='float_data'`, converting
the latter to complex values with zero imaginary parts for the DATA
output. On the atmospheric regression fixture, set the two DATA imaginary
parts to 0.125 and −0.25 and FLOAT_DATA to half the real part of DATA.
An off-source pair of 3+0.125i and 3−0.25i comes out as 1.5+0i in both
hands. Removing only FLOAT_DATA restores the original pair.

CASA's `VisibilityIteratorImpl2::visibilityObserved` reads FLOAT_DATA
when that column exists. This happens before atmospheric subtraction.
casa-rs reads the explicitly requested column so that the real correction
preserves the complex data's imaginary part and leaves off-source samples
unchanged.

## Atmospheric correction can index a cropped window from channel zero

On `X320b_sel2.ms`, `sdatmcor(spw='19', outputspw='19:370~407^2',
scan='7')` writes the requested channels. CASA 6.7.6.14 subtracts
corrections for original channels 0 through 18 from their data. The
paired oracle recovers that exact offset from the uncropped CASA
product. casa-rs uses the correction at each selected original
channel. Its cropped spectra equal the same channel slice of its
full-window correction, including reordered and overlapping ranges.

## Atmospheric correction can publish unflagged nonfinite spectra

With the recorded total-power fixture and CASA 6.7.6.14, a gain table
with zero amplitude for window 19 produces an infinite reciprocal-square
factor. A scalar factor of `1e40` also exceeds the Float32 range of the
corrected spectra. Both inputs write unflagged nonfinite samples.
casa-rs rejects either result before publishing the output, preserving
an existing product on overwrite.

## ASAP import writes observation times in days to a seconds column

CASA 6.7.6.14 copies the scan table's MJD day range into
`OBSERVATION.TIME_RANGE`, whose unit is seconds. The same import converts
the MAIN integration times to seconds. On the upstream ALMA ASAP test
fixture, the observation range starts at `56839.91554` and the first
integration is `4910968702.656` seconds from MJD zero. casa-rs converts
both tables to MJD seconds and preserves the original observation bounds.

## The single-dish filler can write inconsistent receptor metadata

CASA 6.7.6.14 writes two receptor names to `FEED.POLARIZATION_TYPE` with
`NUM_RECEPTORS=0`. It fills `POLARIZATION.CORR_PRODUCT` with zero pairs
even for YY, LL and cross-hands. The imported spectra themselves are in
the order indicated by `CORR_TYPE`. casa-rs writes the receptor count and
maps directly measured linear and circular products to the corresponding
ordered pairs. Derived Stokes products retain their placeholders.

## NOSTAR import writes FEED rows only for the first beam

On the upstream Orion KL NOSTAR file, CASA 6.7.6.14 writes MAIN spectra
for antenna IDs 0 through 3, but FEED rows only for antenna ID 0. The
other three beams reference feeds with no corresponding metadata.
casa-rs writes one FEED row for each beam and spectral window referenced
by MAIN.

## NOSTAR import discards the imaginary part of cross-hand spectra

In a four-plane NOSTAR integration, the third and fourth planes encode
the real and imaginary components of the cross-hands. CASA 6.7.6.14
always writes `FLOAT_DATA`. A test with the instrument planes
`[XX=1, YY=2, XY=3, YX=4]` produces `[1, 3, 3, 2]`.
casa-rs writes complex `DATA` with both components in the conjugate
products `[1, 3+4i, 3-4i, 2]`.

## Single-dish averaging can label two time-averaged hands as Stokes I

After `fit_line(timebin='8s', timespan='scan', polaverage='geometric')`
CASA 6.7.6.14 uses its time-averaging iterator for subsequent operations
on the same attachment. Smoothing, baseline subtraction and atmospheric
correction produce both XX and YY samples, but link the output data
description to a one-correlation Stokes I setup. casa-rs preserves the
XX/YY setup that describes the actual samples.

## Applying a single-dish baseline can abort after polarization averaging

On an XX/YY attachment, CASA 6.7.6.14 can save a one-correlation baseline
table after `fit_line(polaverage='stokes')` or
`fit_line(polaverage='geometric')`. Applying that table on the same
attachment terminates the process with a casacore matrix row error.
casa-rs applies the model to the projected correlation. The paired
oracle reads both saved tables through casacore and applies both in
casa-rs.

## Single-dish polarization averaging can clear a rejected integration's row flag

On an XX/YY spectrum with `FLAG_ROW=true` and clear per-channel `FLAG`
cells, `fit_line(polaverage='geometric')` followed by `atmcor` in CASA
6.7.6.14 produces a row with clear flags. casa-rs retains the rejection
in the output row and channels. The baseline fitter also excludes that
integration from its fit.

## GSPLINE append overwrites the previous field's fit

In CASA 6.7.6.14, `gaincal(gaintype='GSPLINE', field='FLUX')` stores the
FLUX fit under every FIELD_ID, including unselected fields. Solving
`field='PHASE', append=True` into that table then replaces the fit under
each existing FIELD_ID. With disjoint field time ranges, applying the
updated table to the original field loses its corrections.

casa-rs publishes rows for selected fields and updates only those fields on
append. Added fits can have different knot counts. The stored arrays share
a shape so CASA can read them, and each row keeps its actual count. The
[paired oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/gspline_oracle.py) compares the original
rows to a saved copy of the initial solve and the new rows to CASA. It then
applies the combined table through both implementations.

The direct `calibrater.setsolvegainspline` and `solve` workflow uses the same
selected-field publication policy. Its paired oracle checks the new field's
coefficients against CASA and verifies that append preserves the prior field.

## GSPLINE fit logs give the RMS for the wrong baseline

The `gaincal(gaintype='GSPLINE')` diagnostic log indexes residuals as if
only cross-correlations occupied the array. The solver's storage includes
autocorrelation slots. A noisy fit therefore displays a zero RMS for the
first baseline, then assigns its residual to a different baseline.
casa-rs reports the weighted fit RMS for the stated baseline. The paired
oracle recomputes it from the visibility data and saved coefficients.

## GSPLINE can abort when every channel has a rejected correlation

CASA 6.7.6.14 uses common channel flags for the time-spline solve. An
XX/YY input with all YY channels flagged therefore has no usable shared
samples. CASA can terminate while attempting this fit. Casa-rs returns
the insufficient-sampling result without publishing a calibration table.

## GSPLINE can publish nonfinite phases for a disconnected antenna

When all baselines to one antenna are flagged, CASA 6.7.6.14 attempts to
fit that antenna along with the connected array. The singular fit can
publish nonfinite coefficients, including for antennas that have data.
Casa-rs fits the connected array and omits antennas without accepted data.
Both legacy readers then flag visibilities with a missing antenna gain.
This rule also applies to generic `calibrater.setsolve(type='GSPLINE')`,
which publishes the fitted antennas across every attached field.

## `fringefit` can abort with one selected channel per spectral window

With `combine='spw'`, CASA 6.7.6.14 can abort if every selected window
contributes only one channel. In a test with two windows 48 MHz apart and
`spw='0:0,1:0'`, the concatenated FFT tried to address channel zero on an
array with a zero-length frequency axis. CASA raised `ArrayError` and
terminated before publishing the table. Casa-rs derives the grid spacing
from the separation of the selected frequencies and checks the FFT memory
requirement before allocating the grid. Its two-band regression exercises
both search modes.

## `accor` rejects TaQL selections because the wrapper uses the ANTENNA table name

CASA 6.7.6.14 adds `ANTENNA==ANTENNA2` when the caller supplies a nonempty
`msselect`. A valid predicate such as `ANTENNA1<3` fails because `ANTENNA`
is a subtable. The default task path already uses `ANTENNA1==ANTENNA2`.
Casa-rs intersects the caller's predicate with `ANTENNA1==ANTENNA2` in both
cases. Its test compares the result to CASA selecting those same antennas
through `antenna`.

## `pccor` can fail after creating an empty calibration table

Selecting no spectral windows in CASA 6.7.6.14, for example with
`spw='!0'` on a one-window MeasurementSet, reaches the table constructor
before the first attempt to index an empty set of solutions. The task
raises `IndexError`. Casa-rs checks the selected windows before
publication and returns the same exception.

CASA can also raise `UnboundLocalError` when the first selected reference
antenna has pulse data only outside the reference interval. Casa-rs
reports the missing reference data with a `RuntimeError`. The paired
PCCOR oracle covers both cases and checks destination preservation.

## `appendantab` attaches new subtable links to the child tables

CASA 6.7.6.14 creates `SYSCAL` and `GAIN_CURVE` under the copied
MeasurementSet and writes each keyword on the corresponding child table.
The embedded gain-curve consumer reads the `GAIN_CURVE` link on MAIN.
Casa-rs attaches both links on MAIN. The paired oracle compares the
subtable contents and gives the CASA reference copy the same MAIN links
before checking its independent `gencal` consumer.

With `overwrite=True` on a copy that has no gain rows, CASA also indexes
the first receptor of an empty sensitivity array and raises `IndexError`.
Casa-rs imports the gain records and publishes the completed copy. Its
test compares the output with the default CASA import.

CASA uses the position of an ANTAB gain record as a channel index when
overwriting a gain row. This raises `IndexError` when the second antenna
has a gain record for a one-channel window. Casa-rs tests the window's
frequency coverage against the gain record's range. The oracle checks
both antennas' replaced sensitivities.

CASA assembles Tsys temperatures in spectral-window number order, then
writes row identifiers in data-description order. The temperatures can
follow the wrong SPW when those orders differ. Casa-rs assembles each row
using its stated spectral-window identifier. It also ignores an unknown
station's GAIN record while preserving the following GAIN header. CASA
can consume that header while skipping to the next slash.

## Baseline Mueller calibration assumes ordered antennas

CASA 6.7.6.14 computes its `M Mueller` and `Mf Mueller` baseline index
assuming the first antenna ID is at most the second. For five antennas,
`(0,3)` uses slot 3, while `(3,0)` uses slot 9, the slot for `(2,2)`.
This can select or update the wrong baseline response. Exchanging antennas
also conjugates the parallel-hand visibilities. Casa-rs stores the response
for the ordered pair and conjugates it when solving or applying a reversed
row. The [paired BLCAL oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/blcal_oracle.py) checks
the reversed-input solve and apply against the known sky model.

When cross-hands carry weight and both parallel hands have zero weight,
CASA can attempt the interval and publish unflagged NaNs from a zero-weight
division. Casa-rs retains the interval and flags the unavailable
parallel-hand responses, with the same zero coefficients as other absent
solutions. The oracle compares the attempt and checks the output flags.

## Calibrater reports antenna IDs from the last visibility buffer

CASA 6.7.6.14 collects field, observation and scan IDs throughout the
`calibrater.returndict()` visibility iteration. It fetches the antennas
after iteration, from the last buffer. With antennas 0 and 1 in the first
selected scan and 2 and 3 in the second, the record lists both scans and
only antennas 2 and 3. Casa-rs reports the four antennas in the selected
rows. The [paired calibrater oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_apply_tool_oracle.py)
checks both records on the disjoint baselines.

## Calibrater can reuse inverse Jones terms when corrupting a model

CASA 6.7.6.14 applies a constant antenna gain of 1.2 correctly in a
fresh `calibrater.corrupt()`, multiplying the physical model by 1.44.
After `correct('trial')` on the same tool and selection, it divides the
model by 1.44 on each `corrupt()` call. `VisCal::corrupt2` requests forward
application even in this sequence. Casa-rs evaluates the forward Jones
terms on every model corruption. The [paired tool oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_apply_tool_oracle.py)
checks both sequences against the constant-gain product law. Both engines
retain the previous single-term activity counts across the corruption.

## Calibrater's legacy iterator can crash during a gain solve

With CASA 6.7.6.14, `setvi(True, True)` followed by a selected G Jones
solution can terminate Python with a segmentation fault in `solve()`.
The [direct solve oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_solve_tool_oracle.py)
reproduces the crash with the legacy gain case. The same legacy fixture
returns normally when `minblperant=99` blocks the fit. Casa-rs completes the
fit using its shared solver and checks the resulting table and activity
against the successful CASA modern-iterator solve. Legacy return records
retain their original layout without `solvestats`.

## Direct FRINGE can terminate Python with an empty mask and default windows

In CASA 6.7.6.14, use the [direct FRINGE fixture](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_fringe_tool_oracle.py), set a valid reference antenna, and call `setsolve(type='FRINGE')` with the default empty `paramactive`, `delaywindow`, and `ratewindow` lists. On unflagged selected data, `solve()` can terminate Python. The same empty mask with explicit search bounds raises `Error in Calibrater::solve.`. Casa-rs reports that error for a nonempty gather that requires global refinement with no active parameters. An empty gather still completes and reports zero attempts. [#2012](https://github.com/bglenden/casa-rs/pull/2012)

## Direct specifycal aborts for literal wildcard selectors

With CASA 6.7.6.14, call `calibrater.specifycal(caltable='gain.cal', caltype='amp', parameter=[1.5], antenna='*')` on the [direct fixture](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_specifycal_tool_oracle.py). CASA passes antenna index `-1` into a parameter-array slice and aborts. A literal `spw='*'` likewise reaches an invalid spectral-window index. Casa-rs broadcasts over the requested wildcard axes and verifies the resulting table against CASA's empty-selector form, which expresses the same prescription. [#2015](https://github.com/bglenden/casa-rs/pull/2015)

## `mstransform` silently skips requested continuum fitting

CASA 6.7.6.14 `mstransform` sends the public `fitspw` argument to its continuum
visibility iterator under the key `fitspw`. `UVContSubTVI::parseFitSpec` reads
`fitspec`, so the iterator receives no fit windows and copies each visibility
unchanged. Reproduce with `douvcontsub=True` and `fitspw="0:1~4"` on a dataset
with a varying spectrum. The same task with `douvcontsub=False` writes the
same visibility values.

casa-rs fits the requested polynomial on the unflagged line-free channels and
writes residuals, or the estimate when `want_cont=True`. The paired oracle in
`tools/casa-compat/ms_transform_continuum_oracle.py` reproduces the public
wrapper bug and independently compares the native result with CASA's compiled
fitter after correcting only the configuration key. The native task also
discards its staged product when fit selection fails, which allows the caller
to correct the selection and retry at the same path.

The compiled denoising fitter has a second defect in
`GslMultifitLinearBase::calcFitModelCore`. It replaces the model vector for
each coefficient instead of adding the polynomial terms. That helper
evaluates the stored float output and the residuals used to reweight both
the real and imaginary data during later iterations. For example, a linear
float spectrum with nonzero offset retains the full offset after CASA
subtraction. casa-rs evaluates the whole polynomial in both places. The
oracle compares those cases with a separate NumPy weighted fit.

When the compiled fitter follows time averaging, its line-channel mask is
written through a reference to the averaging iterator's cached visibility
flags. It can replace valid flags and change scalar weights and sigmas. The
native fit reads the flags and applies the mask only to the fit samples.
The oracle takes the averaged flags and noise from CASA's public task, where
the misnamed configuration key leaves the mask inactive.

The compiled path can also try to change the shape of an allocated
`WEIGHT_SPECTRUM` cell when the original task selects only part of a spectral
window. For the selection case, the oracle applies CASA's channel selection
first and fits using the equivalent local channel indices. The native task
computes the intersection on the selected grid in one transform.

## Direct fluxscale can terminate Python with an empty window map

In CASA 6.7.6.14, use the [direct fluxscale fixture](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_fluxscale_tool_oracle.py), attach the MS, and transfer from `FLUX` to `PHASE` with `refspwmap=[]`. The reference process can terminate with SIGSEGV. Casa-rs treats an empty map as no remapping and compares its returned record, caltable and HISTORY against CASA's default `refspwmap=[-1]`. [#2017](https://github.com/bglenden/casa-rs/pull/2017)

## Direct opacity solves can terminate Python

CASA 6.7.6.14 accepts `calibrater.setsolve` for `TOpac` and `TfOpac`. With usable data, the first fit in either visibility iterator terminates the process with SIGSEGV and leaves no calibration table. An otherwise equivalent VI2 `T` solve completes. If every selected sample is flagged, both opacity families return success and preserve the configured solver. They record zero attempted and successful intervals and publish no table.

Casa-rs preserves the setup, state and no-result behavior. When the selected data would reach a fit, it raises a recoverable solve error and clears the equation. The oracle runs the reference fits in child processes. [Direct opacity solve oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_opacity_solve_oracle.py)

## An additive polynomial window can keep a degenerate frequency basis

With a one-channel selection in each of two combined spectral windows, flagging one window throughout the first scan makes CASA 6.7.6.14 record the remaining channel's frequency as both domain endpoints. A later scan can have usable samples at both frequencies, but the saved basis still has coincident endpoints. Casa-rs derives the domain from both selected frequencies and retains a solvable linear fit in the later scan. [Additive Mueller polynomial oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_additive_polynomial_oracle.py)

## Generic BPOLY setup can terminate Python

CASA 6.7.6.14 can terminate with SIGSEGV during `calibrater.setsolve(type='BPOLY')` on an attached MeasurementSet in either visibility iterator. Casa-rs raises a recoverable setup error. The dedicated `setsolvebandpoly` entry point supplies the polynomial controls and supports the legacy fit. [Generic polynomial oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_generic_polynomial_oracle.py)

## Generic GSPLINE phase wrapping can vary between CASA processes

With the same data and generic `calibrater.setsolve(type='GSPLINE')` arguments, CASA 6.7.6.14 produced different phase coefficients in separate processes. One process was terminated during phase fitting under the local memory limit. The dedicated `setsolvegainspline` call uses explicit wrapping controls. Casa-rs uses 7,200-second spacing, two phase points, and a zero wrap threshold for the generic path. These controls reproduced the pinned phase coefficients in the dedicated reference and in three isolated generic preaveraged fits. [Generic polynomial oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_generic_polynomial_oracle.py)

## Competing VI1 callibrary slices can mix antenna gains in one buffer

In CASA 6.7.6.14, `calibrater.corrupt()` with the old iterator looks up a callibrary buffer with wildcard scan and intent. Competing scan-specific entries for one table can therefore resolve to the earlier selected scan for both scans of a field. On a fixture with two scan-specific mappings and an additional explicitly scoped field, CASA combined unity and calibrated antenna gains within the same scan. This produced distinct baseline factors of 1, 1.2, and 1.44 from a single intended antenna gain of 1.2. Casa-rs selects one slice consistently for both antennas in each legacy buffer. Scan-filtered input, other fields, correction, and modern corruption retain their applicable mappings. [Paired calibration-library oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_legacy_callibrary_priority_oracle.py)

The selected slice uses its registered calibration scan even when the current visibility belongs to a different scan. Mixed scan and intent wildcards can also give the CASA ordered index a cyclic comparison. The one-antenna probe with three distinct gains found an insertion-order-dependent result. The native lookup uses one ordered context throughout a buffer. The oracle records the two registration orders where the pinned CASA result differs.

## Some direct calibration factories gather data without a usable fitting stage

CASA 6.7.6.14 accepts generic `calibrater.setsolve` for J, Jf, A Noise, F Jones, B TSYS, gain curve, and legacy power curve. With all input flagged, the tool reports the expected intervals and does not produce a table. When four-correlation usable data reaches the fitting stage, the pinned legacy J/Jf and both B TSYS iterators terminate. The tested modern J/Jf, A Noise, F Jones and curve configurations return a solve error. Modern power curve returns a setup error. Casa-rs retains the available gather stage and uses a recoverable error for the unavailable fit. These limits concern solving. Existing table application and specification are separate operations. [Paired factory oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_gather_only_oracle.py)

## Direct KAntPos can abort when a solution combines multiple buffers

CASA 6.7.6.14 uses its antenna delay fitter for direct `calibrater.setsolve(type='KAntPos')`. Both iterators write the two fitted terms in a three-term `KAntPos Jones` table. The unused third term is zero, valid for the reference antenna and flagged for the others. Two overlapping windows with `combine='spw'` or two fields with `combine='field'` terminated in both iterators when the multi-buffer fitter assigned two terms to a three-term array. Casa-rs reports a recoverable error when this fit is reached. Windows separated into single-buffer scan or integration intervals produce tables. [Paired antenna-position oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_antenna_position_oracle.py)

## A Noise baseline indexing assumes ordered antenna columns

With eight antennas, both CASA 6.7.6.14 calibrater iterators applied the `A Noise` coefficients of `(0, 7)` to a deliberately reversed `(1, 0)` visibility. Casa-rs uses the coefficients of `(0, 1)`, conjugates them, and exchanges the cross hands to preserve the visibility's orientation. The ordinary ordered-baseline inputs agree with CASA. [Paired A Noise oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_anoise_oracle.py)

## Direct EVLASWP can gather data and fail at fitting

CASA 6.7.6.14 accepts direct `calibrater.setsolve(type='EVLASWP')` when the MeasurementSet links readable `SYSPOWER` and `CALDEVICE` tables. Both iterators record expected intervals and write no table for fully flagged input. Both terminate on the isolated usable visibility fit. Casa-rs retains the gather stage and returns a recoverable solve error for usable data. [Paired switched-power and KMBD oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_kmbd_oracle.py)

## Joint KMBD fitting can abort with single-correlation buffers

When `calibrater` combines spectral windows for a KMBD fit, both CASA 6.7.6.14 iterators refuse a mix of single- and dual-hand buffers. Two single-hand buffers instead terminate when the one-hand answer is assigned to the two-hand table array. Casa-rs reports a recoverable solve error in each case. [Paired KMBD oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_kmbd_oracle.py)

## A calibrater gain matrix can keep its correction direction during corruption

In CASA 6.7.6.14, a VI2 session that calls `correct` and then `corrupt` with the same single-slot gain table can apply the inverse gain to both visibility columns. Casa-rs applies the inverse gain to `CORRECTED_DATA` and the forward gain to `MODEL_DATA`. The same planted session with VI1 terminates during its direct amplitude G fit in an isolated CASA process. The native VI1 session completes the fit and both visibility operations. [Paired session oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calibrater_session_oracle.py)

## `calanalysis.get` can terminate on a restricted feed

In CASA 6.7.6.14, open one of the two-feed, multi-window tables in the [selected-series oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calanalysis_get_oracle.py) and call `get(feed='1')`. On both complex and real tables, the reference process terminates with SIGSEGV after opening the table successfully. Casa-rs filters the selected feed by its table index and verifies that the returned records equal the same feed's series from the unrestricted query.

## `calanalysis.fit` can terminate on an empty or singleton fit input

In CASA 6.7.6.14, use the [fit oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calanalysis_fit_oracle.py) to fit a fully flagged channel with `type='ROBUST'`. Both AVERAGE and LINEAR terminate when the robust estimator asks for a median of an empty array. With one timestamp and `axis='F'`, a successful AVERAGE fit can also terminate while calculating the variance of one residual. Casa-rs returns the input series with an invalid fit when every sample is flagged and reports zero residual variance for a successful singleton fit.

## `calanalysis.get` can invent phase wraps on descending frequencies

In CASA 6.7.6.14, the [group-delay oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calanalysis_get_oracle.py) supplies eight descending channels with constant complex gains. Default group-delay unwrapping searches a signed interval away from zero and inserts wraps into a zero-delay solution. Casa-rs searches a symmetric interval using positive spacing between distinct frequencies. It removes the common carrier from the power calculation and refines peaks at the bandwidth scale, preserving the original channel order. The oracle checks ascending and descending zero-delay and planted-delay series, including 1 kHz channels at 100 GHz.

## `calanalysis.fit` can overestimate a nearly exact fit's reduced chi-square

In CASA 6.7.6.14, the [fit oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/calanalysis_fit_oracle.py) supplies an almost exact linear series over eight channels near 100 GHz with uncertainty 0.001. CASA reports a reduced chi-square of about 0.0365. Its returned residuals and uncertainties imply about `2.33e-8`. The normal-equation calculation subtracts much larger quadratic terms. Casa-rs sums the squared, weighted residuals directly, after the existing flags and uncertainty exclusion, and uses that metric for reduced chi-square and unweighted covariance.

## Layer absorption queries can terminate Python on an invalid layer

With CASA 6.7.6.14, initialize a profile and spectral window, then call
`getAbsTotalDry(getNumLayers(), 0)`. The C++ wrapper checks the window and
channel but lets the layer's `std::out_of_range` escape, terminating Python.
casa-rs raises `RuntimeError` for an invalid layer and preserves the tool state.
The paired atmosphere oracle isolates the CASA call and checks all nine native
layer getters, including a valid query after each error.

## Intent wildcards can lose literal punctuation

In CASA 6.7.6.14, give a STATE row the intent
`OBSERVE+TARGET#ON_SOURCE` and use that row in MAIN.
`msmetadata.fieldsforintent("OBSERVE+*")` then returns no fields, although
the exact intent and `"OBSERVE*"` match. The shared wildcard helper uses
a replacement that refers to a nonexistent regex capture, dropping
characters such as `+`. casa-rs treats `*` as the wildcard and matches
all other characters literally in field, scan, and spectral-window
intent selectors (#1029).

## MSCAL predicates can crash or hang in `applycal`

On the synthetic MeasurementSet in the [applycal oracle](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/applycal_oracle.py),
CASA 6.7.6.14 terminates with SIGSEGV when `msselect` calls `mscal.scan("2")`
or `mscal.time(">2019/12/31/21:53:15")`. An `mscal.uvdist("<40m")` predicate
returns rows in a direct table query but times out with the MeasurementSet
open for `applycal`. casa-rs evaluates these expressions through the shared
scan, time and UV-distance grammars. The oracle uses equivalent ordinary CASA
TaQL predicates to compare the calibrated and untouched rows and their flags.

## A metadata tool borrowed from `ms` can crash or follow a different attachment

In CASA 6.7.6.14, a child returned by `ms.metadata()` can terminate
the process when its `name()` is called. The borrowed constructor
initializes the metadata reader without initializing the table pointer
used by `name()`. For example, open the upstream `ngc5921_ut.ms`,
obtain a child with `cachesize=0`, and call `name()` on it.
The child can also start reading the rows of an unrelated MS after
the parent closes and reopens, as seen when reopening a seven-row
reference view. casa-rs gives the child the logical name of its
original attachment. The same child continues to see selections and
reset from that attachment and keeps its last selection after the
parent detaches. It also drops cached scan metadata when its selection
changes. In CASA, calling `scannumbers()` before selecting scans 3–5
in `ngc5921_ut.ms` can keep returning all seven scans even though
`nrows()` reports the selected row count. If the original directory
is removed or replaced, casa-rs reports an unavailable attachment on
queries that need its data (#1030).

## Out-of-range TaQL array indices can abort MS selection

In CASA 6.7.6.14, open an MS with ordinary visibility arrays and pass
`abs(DATA[999,1]) > 0` as `msselect`'s TaQL predicate.
`msseltoindex` and `msselect(onlyparse=True)` accept the predicate
without reading cells. Applying it can terminate the process with an
uncaught array-slicing exception. casa-rs validates the expression
without reading visibility cells and reports a failed selection when
evaluation reaches an invalid index. The previously selected rows
remain accessible (#1030).

## A Multi-MS metadata count can omit newly published member rows

Open a genuine CASA Multi-MS and obtain its metadata with
`cachesize=0`. Append a complete row to the last member and close its
writer. CASA 6.7.6.14's child count can stay at the original total and a
summary can abort. The casa-rs child counts the published member rows
and reports the same total in its summary (#1030).

## Concatenated FIELD tables can hide their ephemerides

Create a Multi-MS with two members carrying FIELD ephemerides and list
FIELD among the tables to concatenate. CASA 6.7.6.14 can search a
transient, nonexistent table directory for both members' ephemerides.
`ms.getfielddirmeas()` then returns an empty direction and
`ms.metadata().phasecenter()` raises an error. casa-rs finds each
ephemeris beside its physical FIELD table. Each combined direction
matches CASA's direction for the corresponding member opened on its
own (#1030).

## An unobserved antenna name can return every antenna station

With CASA 6.7.6.14, attach a MeasurementSet whose ANTENNA table includes
`A4` but whose observation 0 uses only `A1` through `A3`.
`msmetadata.antennastations("A4", obsid=0)` and
`antennastations(["A4"], obsid=0)` return every station. The name-selection
branch passes its empty intersection to an accessor where an omitted ID
list means every station. The numeric selection of the same antenna
returns an empty list. casa-rs returns an empty list for both forms
because no selected antenna participated in the observation (#1029).

## Unsupported antenna scalars can silently select unrelated antennas

With CASA 6.7.6.14, pass `numpy.uint32(1)` or `numpy.bool_(True)` as
the selector for `msmetadata.antennaids`, `antennastations`, or
`antennaposition`. CASA discards the scalar. It returns all antenna IDs,
all stations, or the position of antenna zero, respectively, just as for
an omitted selector. casa-rs uses the unsigned antenna ID in the two
methods that accept IDs and raises `RuntimeError` for unsupported selector
types. An unsupported value cannot silently widen the selection or return
the position of a different antenna (#1029).

## A cached cross-correlation row count can underflow

In CASA 6.7.6.14, call `msmetadata.summary()` and then
`nrows(autoc=False, flagged=True)` on an attached MeasurementSet
containing cross-correlations. CASA's cached row-statistics path subtracts
the total row count from the autocorrelation count in an unsigned type.
For example, a 30-row MeasurementSet with 18 cross-correlations can return
a float equal to 2⁶⁴. casa-rs counts the actual MAIN rows whose antenna
IDs differ, independently of which metadata method was called first (#1029).

## MeasurementSet row counts and effective exposure can ignore FLAG_ROW

In CASA 6.7.6.14, set `FLAG_ROW=True` on a MAIN cross-correlation row
while leaving that row's `FLAG` array clear. `msmetadata.nrows(flagged=False)`
counts the row and `effexposuretime()` includes its exposure. Setting the
entire `FLAG` cell instead excludes both. casa-rs treats the row flag as
marking all samples in the row bad, as the MeasurementSet defines it.
This leaves total row counts and the effective-exposure bandwidth
denominator unchanged (#1029).

## Apparent sensitivity can include row-flagged data in the weight density

In CASA 6.7.6.14, run `apparentsens` on a 100 m square of four VLA
antennas with six 10 s integrations, 16 channels from 1.1 to 1.85 GHz,
and RR and LL weights of 2 and 6. Flag every other cross-correlation row
starting with the second. For Stokes I, 128 pixels, 20 arcsec cells and
Briggs weighting at robust 0.5, setting only `FLAG_ROW` gives
0.02193917 Jy/beam. Flagging every element of those rows' `FLAG` cells
or removing those rows gives 0.02122666 Jy/beam.

With only the row flags set, `getweightdensity` returns the unflagged
grid, with total weight 4608 instead of 2304. Multiplying only those
rejected rows' weights by 32 raises the result to 0.02459658 Jy/beam.
Tapered Briggs, uniform and superuniform also retain that dependence.
Natural weighting gives 0.02083333 Jy/beam with either flag encoding.

[MeasurementSet MAIN](https://casacore.github.io/casacore/classcasacore_1_1MSMainEnums.html)
defines `FLAG_ROW` to flag all data in the row. casa-rs excludes those
samples from both the density grid and the sensitivity sums. Either flag
encoding gives the same result as removing the rows.

## Row-flagged weights can change a superuniform tclean image

In CASA 6.7.6.14, run Stokes I `tclean` on one 100 GHz channel with
`specmode='mfs'`, `gridder='standard'`, `weighting='superuniform'`,
`npixels=3`, `imsize=[128, 96]`, `cell='2arcsec'`, `niter=0` and
`restoration=False`. Place 12 cross-correlation rows at each of 15 UV
cells whose 7 by 7 density boxes and conjugates do not overlap. Give
XX and YY unit weights and real visibilities of 1 Jy, except at one cell
where the signal is 4 Jy. Set `FLAG_ROW=True` on six rows at that cell,
leave their `FLAG` arrays clear and raise their weights to 7.

CASA gives `sumwt=28.25` and a central residual pixel of 1.026549.
Changing only the rejected rows' data leaves both results unchanged.
With the same weighting settings, `synthesisimager.getweightdensity()`
shows a density of 48 at that cell. The six good rows contribute
`6 / (6 + 6 × 7) = 1/8` per hand, giving `2 × (14 + 1/8) = 28.25`.
Flagging every element of those six rows or removing them gives
a density of 6, `sumwt=30` and a central pixel of 1.200001. casa-rs
gives these values in all three cases because the MeasurementSet row
flag excludes the entire row from both density estimation and gridding.

## Interpolated MS pointings can land on the opposite side of the sky

In CASA 6.7.6.14, take an MSv2 MAIN row with a one-second interval,
centered at time t. For each antenna put two absolute J2000 samples in
POINTING at t − 4 s and t + 4 s, with eight-second intervals and
NUM_POLY = 0. Use longitude +179.995° then −179.995°, both at latitude
0°. Store DIRECTION in radians. Running
`msmetadata.pointingdirection(row, interpolate=True)` returns a longitude
of 0° at the midpoint. For this 36 arcsecond scan along the equator,
the midpoint is 180°. Reversing the scan or using 180.005° for the
second longitude gives the same error.

The C++ [MSMetaData::_getInterpolatedDirection](https://github.com/casacore/casacore/blob/v3.7.1/ms/MSOper/MSMetaData.cc#L4663-L4669)
subtracts signed angles directly and therefore interpolates over 359.99°.
For absolute samples in the same coordinate frame, casa-rs takes the
shorter longitude step when the signed difference exceeds half a turn
in magnitude. It compares the separation in the stored angular unit.
For example, −172° and +8° in degrees are exactly half a turn apart
and keep their signed midpoint of −82°. Different references, dynamical
source labels and relative directions with offsets keep the signed step.
Sample selection, latitude interpolation and the default non-interpolating
query are unchanged (#1029).

## Summarizing an empty MeasurementSet can abort CASA

Open a valid zero-row MeasurementSet, for example a disk reference view
made with CASA's `table.selectrows` and an empty integer array.
In CASA 6.7.6.14, `msmetadata.summary()` computes minimum and maximum
times on an empty array and aborts the Python process. casa-rs raises
`RuntimeError` because the summary has no beginning or ending timestamp.
The tool remains attached and reports zero rows (#1029).

## Descending channels can produce negative unflagged counts and effective exposure

CASA 6.7.6.14 weights usable samples by signed `CHAN_WIDTH` in
`msmetadata.nrows(flagged=False)` and `effexposuretime()`. With four
1 MHz channels stored in descending order, negative channel widths,
positive `TOTAL_BANDWIDTH`, and one channel flagged in each correlation,
CASA reports −13.5 unflagged cross-correlation rows and −22.5 s on an
18-cross-row fixture. The ascending ordering gives +13.5 rows and +22.5 s.
casa-rs uses channel-width magnitudes, so either ordering gives the same
positive count and duration (#1029).

## MS selection can reopen subtables through a retargeted symlink

In CASA 6.7.6.14, open an MS through a directory symlink. Retarget the
symlink to a reference view without a local `ANTENNA` subdirectory, then
call `msselect` with a baseline present in the original MAIN. CASA tries
to open `ANTENNA/table.f0` through the new target and returns `False`.
casa-rs keeps the public link name and resolves reads and writes against
the MS captured at open, so changing the link cannot redirect an
attached operation (#1030).

## An invalid FIELD direction column can return the north celestial pole

In CASA 6.7.6.14, call `ms.getfielddirmeas("phase")` on a valid MS.
CASA logs an illegal column name and still returns a J2000 direction
with declination π/2. casa-rs logs the bad column and returns the empty
boolean array also used for other failed direction queries (#1030).

## Empty MS selections can fail the spectral-window summary

In CASA 6.7.6.14, select zero rows from a valid MS with nonempty
DATA_DESCRIPTION and SPECTRAL_WINDOW, then call `getspectralwindowinfo()`.
The scalar range returns an empty record and the summary indexes a
missing field, raising an internal assertion error. casa-rs returns an
empty dictionary because no data descriptions are used (#1030).

## An MS opened read-only can start writing through another handle

In CASA 6.7.6.14, open an MS with `ms.open(path, nomodify=True)` and
call `hanningsmooth("data")`. It initially returns `False` and asks for
`nomodify=False`. Open and close the same path for update with a second
`ms` or `table` tool. The first handle now reports `iswritable() == True`
and `hanningsmooth("data")` writes to MAIN, even after the writer closed.
casa-rs retains the requested access mode per handle. A read-only handle
continues to report `False` and refuses writes (#1030).

## PlotMS can lose its backend on the real axis of FLOAT_DATA

In CASA 6.7.6.14 with casaplotms 2.9.1, select real versus channel on a
float-only MeasurementSet using `ydatacolumn="float"`. The headless backend
can close its RPC stream during export, producing no file. The cache fills
the floating amplitude array. The real axis indexer reads a separate array
that the cache leaves empty. The explicit axis validation permits real-valued plots.
[Pinned cache](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Data/MSCache.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)
[Pinned indexer](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Data/PlotMSIndexer.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)

casa-rs reads the real values directly. The regression checks the same
selected samples against CASA's successful signed amplitude export, which
has the same coordinates for float cells (#1032).

## A writer waits for a retained casa-rs imaging read

With casacore's `AutoLocking`, a waiting writer adds a request to
`table.lock`. A casacore reader can release its lock when it inspects that
list. A casa-rs imaging observation keeps its read locks while it uses the
source catalogue, row index and visibility samples. A separate CASA writer
waits until that observation releases its locks.

Imaging reuses the catalogue and indexed rows across passes. Keeping the
locks prevents a concurrent writer from changing the selected data or its
metadata between those passes. See
[ADR-0008](adr/0008-casacore-storage-and-bounded-measurementset-writes.md)
and [#694](https://github.com/bglenden/casa-rs/issues/694).

## Smoothcal can replace another process's write-locked table

With CASA 6.7.6.14 on Linux, use the gain fixture in
[`calibration_smoothcal_oracle.py`](https://github.com/bglenden/casa-rs/blob/41f192c3dc29d22bcc3c9de1e39331ca4738a004/tools/casa-compat/calibration_smoothcal_oracle.py).
Copy the gain table to a separate output. Open that output for update
with `lockoptions={'option': 'user'}` and take a write lock. In this
process, `smoothcal(vis, gains, output)` rejects the open destination.
In a second CASA process it returns successfully and replaces the
output directory (its inode changes) before the writer unlocks.

`Calibrater::smooth` calls `SolvableVisCal::storeNCT`. In
`NewCalTable::writeToDisk` the sorted table is copied with
`deepCopy(outTableName, Table::New)`. A writer can then finish its
edits on the old table without updating the named output. The native
task queues behind the writer. The test observes the request in
`table.lock`, verifies the original directory and columns while the
lock is held, then releases it and compares all columns with CASA's
uncontended result.

## Clearcal releases a caller's explicit table lock

In CASA 6.7.6.14, open a writable MeasurementSet with
`table.open(vis, nomodify=False, lockoptions={'option': 'user'})` and take an
explicit write lock with `table.lock(write=True)`. Calling
`clearcal(vis, addmodel=True)` writes the scratch columns. The attached
table then reports `haslock(write=True) == False` even though its owner never
released the lock.

CASA also releases automatic locks on unrelated tables open in the same process.
casa-rs yields automatic locks on the input MeasurementSet before its
clearcal provider starts and keeps the caller's table attached. An explicit
or active lock still held by the caller produces a `RuntimeError` before
the task writes. The caller retains ownership of that lock (#1520).

## PlotMS time averaging can dilute complex visibilities when FLOAT_DATA is present

In CASA 6.7.6.14 with casaplotms 2.9.1, plot two Real ordinates from
`CORRECTED_DATA` and `MODEL_DATA` against channel on a MeasurementSet that
also stores `DATA` and `FLOAT_DATA`. With unit visibilities and unit
weights, averaging pairs of integrations produces 0.666667 for both
ordinates. Adding a two-channel average gives the same values.

The mixed-column transform enables time averaging for the float column.
Its accumulator adds observed float weights to the weight spectrum used
to normalize the corrected and model columns. casa-rs accumulates weights
for the requested complex columns and preserves the constant value 1. The
paired fixture checks the selected bins and metadata in both modes (#1032).
[Pinned transform setup](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/mstransform/MSTransform/MSTransformManager.cc?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2)
[Pinned time averager](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/msvis/MSVis/AveragingTvi2.cc?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2)

## PlotMS UV coverage can include a row flagged in FLAG_ROW

In CASA 6.7.6.14, average a whole window in ten-second bins for three
acquisitions at 0, 6 and 11 seconds in one scan, field and ordered
baseline. Their U/V pairs in metres are `(100, 30)`, `(200, 60)` and
`(300, 90)`. Setting every element of the first acquisition's `FLAG`
cell makes PlotMS return `(200, 60)` and `(300, 90)`. Setting only its
`FLAG_ROW` leaves clear elements and produces `(150, 45)` and
`(300, 90)`, the same result as with no flags.

The MSv2 specification applies `FLAG_ROW` to all data in the row.
casa-rs honours that mask as well as the element flags. In either flag
case, its whole-window UV coverage returns `(200, 60)` and
`(300, 90)`. The first occupied acquisition still anchors the time bins
at zero seconds (#1055).
[casacore MAIN columns](https://casacore.github.io/casacore/classcasacore_1_1MSMainEnums.html)
[CASA plotting documentation](https://casadocs.readthedocs.io/en/v6.7.4/notebooks/data_examination.html)

## PlotMS can export native POINTING directions at the wrong angular scale

In CASA 6.7.6.14, export Time versus Antenna Declination as text for one
autocorrelation in J2000 with nearest interpolation. Store the two
axes of the native `POINTING.DIRECTION` coefficients in degrees and
declare `QuantumUnits=["deg","deg"]`. For physical declinations of
−28°, −25° and −32°, PlotMS exports approximately −0.48869, −0.43633
and −0.55851 as degrees. The same synthetic observation encoded in
radians exports the expected declinations.

casa-rs interprets each direction axis using its declared unit before
interpolation. Both encodings of the same physical track therefore
export the same declinations. The installed regression also uses a
radian longitude with a degree latitude to check per-axis units
(#1055).
[Casacore MeasurementSet units and measures](https://casacore.github.io/casacore-notes/264.html)

## PlotMS can terminate while exporting Real from FLOAT_DATA

With CASA 6.7.6.14 and casaplotms 2.9.1, select XX and channels 1 through
3 from a float-only MeasurementSet. Use Channel versus Real with
`ydatacolumn="float"` and `avgchannel="2"`. The CASA plot server
terminates with signal 11 and returns an unavailable RPC without a text
product. The explicit float cache fills the signed amplitude cube for
both amplitude and real, then the Real export requests its own cube.

casa-rs exports the same signed real samples for the Real and Amp axes
on an explicit float column, keeping each axis label. The paired test
reproduces the failed Real request and uses the signed CASA Amp export
to check the corrected native values and point IDs (#1032).
[Pinned PlotMS cache](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Data/MSCache.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)

## PlotMS can stall during a transformed spectral text export

- Status: casa-rs exports the selected reporting grid in both products (#1032)

On the two-window VLA fixture with `xaxis='frequency'`, `yaxis='amp'`,
`transform=True` and active `freqframe='TOPO'` or `'LSRK'`, the pinned
CASA 6.7.6.14 / casaplotms 2.9.1 public task starts its TXT file and leaves
only the selection header. Fresh offscreen servers reproduce the stall
in verbose and compact TXT and when an explicit rest frequency is used.
The LSRK velocity request with `restfreq='95GHz'` also stalls in TXT.
The equivalent PNG requests complete.

casa-rs exports the plotted reporting frequencies and uses the same
channel grid for verbose TXT metadata. The oracle pairs the reference
PNG and the same-selection untransformed TXT, then verifies each active
plotted coordinate with pinned CASA measures and the Doppler or
wavelength formula. It also directly pairs untransformed velocity,
including the upper middle frequency of the selected buffer when the
task uses the implicit rest frequency.

## PlotMS can stall while exporting phase-shifted coordinates to text

In CASA 6.7.6.14 with casaplotms 2.9.1, plot U in metres against observed
phase for selected XX channels on a complex MeasurementSet. Enable
`transform=True` and set `phasecenter="J2000 00h00m02.00s -29d59m40.00s"`.
The headless task writes the PNG and returns. A text export of the same
phase shift can stop after the selection header and fail to return.

casa-rs exports the selected coordinates and flags to text. The paired
test compares them with pinned PlotMS on a separate MS written by the
CASA `phaseshift` task. Both CASA paths use the same phase-shifting
visibility iterator. The test also compares PNG export using the original
MS and active transform in both public PlotMS tasks (#1032).

The composition regression also uses pinned `mstransformer` for a FIELD
table with both constant and polynomial directions. The `phaseshift`
wrapper writes the shifted visibilities, then fails while reading the
mixed-shape FIELD direction column for its final update. The visibility
iterator uses the first selected epoch of each chunk to evaluate the
polynomial.

With `avgtime="20"` alone, the pinned iterator rotates each averaged
baseline and its complex data. With `avgchannel="2"` alone, the channel
reducer runs after the rotation. On the same four selected channels,
combining the two averages with `phasecenter` fails in pinned PlotMS
with `INVALID_ARGUMENT`, for both equal and independent X/Y visibility
columns. casa-rs reports the refused combination before export.

The time-and-phase iterator limits its input chunks to the time bin.
An absent baseline at a chunk's first integration leaves that baseline
with a separate centroid within the chunk. The regression compares its
shifted coordinates using the materialized iterator and verifies the
first-baseline epoch in verbose PlotMS output. The pinned time averager
retains its polynomial phase direction across time chunks within the
same field selection.

[Pinned PlotMS iterator setup](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Data/MSCache.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)
[Pinned phase-shifting iterator](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/code/msvis/MSVis/PhaseShiftingTVI.cc?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2)

## PlotMS can close its server on text export from an offset row

In CASA 6.7.6.14 with casaplotms 2.9.1, put a Channel versus Amp
MeasurementSet plot in a two-by-two grid with `rowindex=1`,
`colindex=0` and `iteraxis="scan"`. The pinned PNG places the first
two scans in the lower row and advances the other scans to the next
page. The equivalent TXT call terminates the server and reports
`UNAVAILABLE` with a closed socket. Field and correlation iteration
show the same offset behavior.

casa-rs writes the selected coordinates to text. The paired test uses
the centered CASA grid to compare the numeric text and the active
offset CASA PNGs to check pagination and placement (#1032).
[Pinned export action](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Actions/ActionExport.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)

## PlotMS writes PDF bytes for a PostScript export

CASA 6.7.6.14 with casaplotms 2.9.1 exports the selected Channel versus Amp
figure as a PDF when `expformat="ps"` or when `expformat=""` and the filename
ends with `.ps`. The bytes begin with `%PDF-1.4` and identify Qt as the PDF
producer. The public format catalog describes these exports as PostScript.

Casa-rs writes the requested PostScript encoding. The paired oracle decodes
both single-page products and compares their visible visibility marks.
[Paired public PlotMS oracle](https://github.com/bglenden/casa-rs/blob/6f642950ee05c792902fcde050d29e973967ac38/tools/casa-compat/plotms_ms_exports_oracle.py)

## PlotMS can ignore the requested major grid color

CASA 6.7.6.14 with casaplotms 2.9.1 draws gray major grid lines for the static
Columns MeasurementSet with `showmajorgrid=True`, `majorstyle="solid"`,
`majorwidth=2` and `majorcolor="red"`. The same export uses gray for
`majorcolor="aa4455"` and `majorcolor="#aa4455"`. The admitted options describe
the color of those lines. With the major stroke disabled and the grid enabled,
the dotted minor grid uses the requested `minorcolor="#338844"`.

Casa-rs applies the requested grid colors. The paired test checks the pinned
gray major stroke and the requested native major color. Both exports show the
dotted minor grid with its requested color. [Paired public PlotMS oracle](https://github.com/bglenden/casa-rs/blob/6f642950ee05c792902fcde050d29e973967ac38/tools/casa-compat/plotms_ms_axes_presentation_oracle.py)

## PlotMS SPW averaging can repeat the first window's channel selection

In CASA 6.7.6.14 with casaplotms 2.9.1, select `spw="0:0,1:2"`
with `avgspw=True` on an MS with two four-channel windows. The second
window contributes channel 0 to the average. With SPW averaging disabled,
the same selection correctly exports channel 2 from that window.

casa-rs pairs channels by their position within each selected window. The
public-task regression checks the original selection against unaveraged
CASA data, then moves the selected sample to the common index in a separate
CASA input. The aligned CASA average matches the native coordinates.
When the selected channel counts differ, CASA can repeat the first count as
well. casa-rs reports that the selected shapes cannot be averaged together
before writing the export (#1032).
[Pinned PlotMS reducer](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Data/PlotMSVBAverager.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)

## PlotMS can terminate on disjoint channel ranges in two averaged windows

With CASA 6.7.6.14 and casaplotms 2.9.1, set
`spw="0:0~2;5~7,1:0~2;5~7"`, `avgspw=True` and `avgchannel="2"` on
an MS with two eight-channel windows. The transform reports a mismatch
between the number of widths and the number of windows, then the PlotMS
backend terminates. Selecting the disjoint ranges in a single window
exports the two physical bins over channels 0–1 and 5–6.

casa-rs runs the same channel transform for both windows and averages
their output samples by bin position. The regression checks the shared
physical grid against the single-window CASA request and verifies the
two-window output against the weighted complex average (#1032).

With two four-channel windows at 90 and 100 GHz, a virtual model, and
`spw="0:1;200GHz,1:2"` with `avgspw=True`, the pinned PlotMS backend
terminates when it receives the unmatched 200 GHz slice alongside valid
channels. casa-rs skips that empty slice and retains the requested valid
channels. Their averaged coordinates match the CASA control using
`spw="0:1,1:2"` (#1032).

## Empty MS visibility strides can abort or change the attachment

On a nonempty MS, `getdata(increment=4294967297)` can admit a
stride using its low 32 bits and select zero rows using the full stride.
CASA 6.7.6.14 returns empty visibility and time arrays. `flag_sum` can
report an arbitrary second extent, and requesting `u` aborts with
`ArrayConformanceError`. An `axis_info` request raises on the missing
row zero and leaves the attachment with zero selected rows.

casa-rs preserves the empty stride result and returns typed empty UVW
components and flag counts of shape `(0, 0)`. The axis metadata query
raises while retaining the prior active row view (#1030).

With `average=True`, CASA also indexes the missing channel and row
dimensions of the rank-one empty visibility array. The pinned control
reported DATA shape `(0, 1)`. casa-rs returns deterministic averaged shapes
`(0, 0)` for data and `(0, 0, 1)` for flags, with typed empty weights.

On the 30-row control, `getdata(['data', 'DATA'], increment=3, average=True)`
raises because the first reduction consumed its temporary field. CASA then
leaves the 10-row stride selected. casa-rs reports the duplicate averaging
error and retains the original active rows.

## MS visibility averaging uses the wrong row and correlation weights

In CASA 6.7.6.14, `ms.getdata(['data', 'flag', 'weight'], average=True)`
advances a flattened WEIGHT pointer once per row and applies that value
to every correlation and channel. WEIGHT instead has a separate cell for
each correlation and row. For six rows with first-channel correlation 0
values `[1, 9, 17, 25, 33, 41]`, weights `[1, 3, 5, 7, 9, 11]`, and the
second value flagged, CASA returns 29.631578. The unflagged weighted mean
is 30.575758. The stock NGC 5921 `test_getdata_args` also records CASA's
flattened-weight result.

casa-rs applies each unflagged visibility's own row and correlation
weight before projecting its amplitude, phase, real, or imaginary part.
The original test stays verbatim, and an independent weighted regression
checks the corrected scientific result (#1030).
[Pinned casacore averaging loop](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/ms/MSSel/MSSelUtil2.tcc#L127-L147)

## Averaging the same MS sigma field twice can exhaust memory

For an ordinary MS with a nonempty SIGMA matrix, CASA 6.7.6.14
`ms.getdata(['avg_sigma', 'sigma'], average=True)` reduces SIGMA twice.
The second call supplies a vector to a routine that indexes dimensions
of a matrix or cube. On the 30-row control the process consumed one CPU
and grew past 5 GiB of resident memory before it was stopped.

casa-rs computes the root sum of squares over the row axis once and
retains the raw array returned for the literal `avg_sigma` item (#1030).

## MS baseline-axis gap metadata can terminate the process

In CASA 6.7.6.14, `ms.getdata(['axis_info'], ifraxis=True, ifraxisgap=1)`
on a view with several first-antenna groups uses the gap sentinel `-1`
as an ANTENNA row index. The pinned CASA process aborted in a casacore
array slice. casa-rs preserves the `-1` baseline number and puts empty
names and a zero length at each gap. The other axis coordinates remain
available (#1030).

The same invalid access occurs in a row-blocked iterator when
`axis_info` is requested with gaps. The baseline numbers and numeric
visibility record remain readable on pinned CASA when `axis_info` is omitted.

## MS baseline-axis singleton integrations can return invalid coordinates or hang

CASA 6.7.6.14 removes the time dimension of visibility arrays when exactly
one integration is available. Its baseline `flag_sum` still reads that
missing extent. The pinned process did not return from the two-row
control within 30 seconds and was terminated. The `UT` coordinate also
reads a second integration in this case. For a 5-second integration
its result was the absolute MJD seconds instead of seconds from midnight.

casa-rs retains the singleton visibility shape, counts the flags at each
baseline's one integration, and uses that integration to determine
midnight for `UT` (#1030).

## Duplicate MS baseline-axis fields can append spurious integrations

CASA 6.7.6.14 appends a baseline/time block each time an item occurs in
`ms.getdata(items, ifraxis=True)`. A two-integration view queried for
`['time', 'data', 'TIME']` reports four times for two data slices. casa-rs
uses one integration axis for each case-insensitive field name and leaves
the attachment selection intact (#1030).

## The legacy MS baseline number can identify two different antenna pairs

CASA 6.7.6.14 uses `1000 * ANTENNA1 + ANTENNA2` as both the displayed
baseline number and the key for placing data on the `ifraxis` grid.
On a valid MS with 1,002 antennas, baselines `(0, 1001)` and `(1, 1)`
at the same time yield one slot numbered 1001. CASA discards the earlier
pair's visibility and derives the label for both from `(1, 1)`.

casa-rs places and labels data by the actual antenna pair. Both
slots and their separate labels remain available even when their
legacy public baseline numbers coincide (#1030).

## MS baseline-axis averaging can weight the wrong cells and collapse baselines

With `ifraxis=True, average=True`, CASA 6.7.6.14 advances its flattened
WEIGHT pointer once per baseline and integration. The stored WEIGHT
has a separate value for each correlation, baseline and integration.
Zero-filled sparse slots also reach the averaging loop with their flag
clear. On the sparse eight-row control, one measured sample of 89 is
halved to 44.5, other measured samples disappear, and seven output flags
disagree with the independent weighted calculation.

With only one integration, the visibility cube has no final time axis.
CASA interprets its baseline dimension as ordinary rows and collapses
four distinct baselines into one result with no baseline dimension.

casa-rs reduces occupied slots within each antenna pair using each
unflagged sample's correlation weight. It retains the baseline axis
for a single integration and marks a sample with no unflagged
observations flagged. Unchanged upstream tests still record the pinned
CASA results (#1030).
[Pinned casacore averaging loop](https://github.com/casacore/casacore/blob/aaf72eb7edd5a5fecefa78ca04713233b7b6ffd6/ms/MSSel/MSSelUtil2.tcc#L127-L147)

## MS averaged sidereal time can fail when multiple fields are selected

CASA 6.7.6.14 derives the common FIELD_ID as `-1` when a time-averaged
selection spans fields. With `ifraxis=True, average=True`, a request for
`axis_info` and `last` then tries to open FIELD row
`18446744073709551615`. Local apparent sidereal time depends on the epoch
and observatory position. casa-rs computes it in the first antenna's
measure frame at the mean epoch, including when no single field describes
the selection (#1030).

## MS channel selection can accept an index one past the window

On a four-channel MS, CASA 6.7.6.14 accepts
`selectchannel(3, 0, 1, 2)`, which requests channels 0, 2 and 4.
A later `getdata` aborts while using the invalid channel. casa-rs
checks every selected bin against the active spectral windows,
returns false at selection time and retains the previous channel
selection (#1030).

## MS channel selection repeats channels when data descriptions share a window

With two active data descriptions for the same spectral window and four input
channels, CASA 6.7.6.14 returns four DATA and FLAG channels for either
`selectchannel(2, 0, 1, 2)` or `selectchannel(2, 0, 2, 2)`. It adds each
range to the iterator once per description. Both frequency and resolution
metadata still describe two selected channels. casa-rs applies each range
once per spectral window so DATA, FLAG and the reported frequencies have the
requested channel count. It preserves the selected rows and their order
(#1030).

## MS channel averaging mistakes data description IDs for visibilities

After `selectchannel(2, 0, 2, 2)`, CASA 6.7.6.14 raises an incorrect-data-type
error for `getdata('data_desc_id')`. Its flagged-visibility cleanup treats
the integer field as complex data because its name contains `data`. casa-rs
preserves the integer row IDs while averaging the visibility channels
(#1030).

## MS time averages use mismatched flags and weights after Stokes conversion

For an MS recording RR and LL, select `I` and call `getdata` with
`average=True`. CASA 6.7.6.14 passes the one-correlation visibility cube
to its averaging loop with the original two-correlation flags and weights.
The loop walks the flags by the converted data shape and does not select a
weight for each output correlation. With unequal recorded weights and flags,
one controlled MS differed from the propagated-variance calculation by 0.059
normalized RMS on ordinary reads and 0.250 when averaging by baseline.
casa-rs projects visibility flags and inverse variances to the selected
Stokes products for the reduction. Public raw weight and sigma fields retain
their recorded correlation axes, as in CASA (#1030).

## MS channel averaging can abort when Stokes conversion changes the axis size

On an MS with four channels and recorded RR and LL, call
`selectchannel(2, 0, 2, 2)`, `selectpolarization(['I'])` and then
`getdata(['data', 'flag', 'axis_info'])`. CASA 6.7.6.14 aborts with an
uncaught `ArrayConformanceError`. Its flagged-data cleanup reshapes the
one-correlation converted data using the two-correlation recorded flag cube.
casa-rs uses the converted flag axis to zero the masked Stokes values and
returns the recorded FLAG shape and the requested Stokes data shape (#1030).

## MS polarization reads can reuse the wrong recorded correlation order

Interleave two data descriptions for the same spectral window. The first
records `[RR, LL]`. The second records `[LL, RR]` with matching receptor
products. In CASA 6.7.6.14, both `selectpolarization(['RR'])` and conversion
to `['I', 'V']` can use the first description's order for a row in the
second description. For a second-description row with real samples
`[9, 10]`, CASA read RR as 9 and Stokes V as −0.5. casa-rs uses each row's
recorded correlation order, giving RR 10 and V +0.5 (#1030).

## MS iteration can reuse stale row blocking after a cursor is replaced

On an MS with ten rows per integration, call `iterinit(maxrows=7)`
and position the cursor. A subsequent `iterinit()` should restore ordinary
chunk traversal. CASA 6.7.6.14 leaves the previous maxrows flag set and
reads only the first integration of the new outer chunk. Ending the blocked
iterator and then requesting a normal read with selected channels or
correlations can also raise “Attempt to advance subchunk past end of
chunk.” casa-rs keeps row blocking with the cursor that requested it.
Reinitialization and ordinary reads use the requested layout (#1030).

## MS iterator argument errors can replace an active cursor

After starting a blocked cursor with `iterinit(maxrows=7)` and
`iterorigin()`, pass an invalid interval such as `None` or the string
`"15"`, or pass `maxrows=None`. CASA 6.7.6.14 reports a Python
`SystemError` but replaces the active cursor before reporting it.
The next `getdata('time')` raises “VisBuffer not positioned to a
subchunk.” casa-rs retains the positioned cursor when Python argument
conversion fails and returns the same exception class (#1030).

## MS row-blocked baseline reads can lose an integration or average across baselines

With ten baselines per integration, call `iterinit(maxrows=12)`,
`iterorigin()`, and `getdata(['data', 'time'], ifraxis=True)`. The first
block contains ten rows from the first integration and two from the second.
CASA 6.7.6.14 replaces the first two baseline samples with the later values
and reports only the first time. casa-rs returns both times on the integration
axis and retains all twelve samples. With `maxrows=3` and `average=True`,
CASA reduces the baseline axis and returns one value per correlation and
channel. casa-rs averages across time for each baseline and retains the
baseline axis, including flags for absent samples (#1030).

## MS iterator frequency metadata can refer to a different data description

On an MS with four channels in the first data description and three in the
second, start ordinary iteration over all rows before requesting any
visibility record. The first read initializes the ordinary attachment view
to the first description, while the iterator still traverses both. CASA
6.7.6.14 reads three-channel data in the second chunk but reports the first
description's four-channel frequencies. casa-rs reports the frequencies of
the iterator's data description while keeping the ordinary attachment
selection separate (#1030).

## A live Stokes conversion can use the wrong stored hand of an MS iterator

For a MeasurementSet recording RR and LL, select LL before starting and
positioning an iterator, then select I before reading the chunk. CASA
6.7.6.14 keeps the one-correlation flag and weight shapes but can read a
contiguous prefix of the original two-correlation data into the one-hand
shape. This mixes recorded correlations, channels, and rows. With RR
selected, the same test also changes the sample amplitudes. casa-rs
applies the live conversion to the captured data and its physical
correlation label, giving half the recorded parallel-hand visibility
for I when only that hand is present. The reduction uses the
corresponding flags and variances (#1030).

## MS visibility ranges can include a zero from an entirely flagged first block

For a reference view with a fully flagged first block and a later
unflagged sample with real values 9 through 16, CASA 6.7.6.14 reports a
real range of `[0, 16]` with `blocksize=1`. The same rows read with
`blocksize=10` report `[9, 16]`. CASA treats the earlier empty block's
zero-initialized extrema as valid measurements. casa-rs initializes the
range from the first included sample, independent of the block size.
An entirely flagged selection still yields CASA's zero extrema (#1030).

## An entirely flagged FLOAT_DATA range can abort CASA

Call `ms.range('float_data')` when every sample is flagged. CASA 6.7.6.14
aborts with an uncaught `ArrayError` from `MaskedArray::minMax`, which
requires an unmasked sample. casa-rs uses the same zero extrema as an
entirely flagged complex visibility range and keeps the tool attached.
Calling again with `useflags=False` returns the recorded extrema (#1030).

## MS writes can overrun a positioned max-row block

Position an MS cursor with `iterinit(['TIME'], 0.0, 10, False)`, advance
to the second block, and pass its ten-row `getdata('data')` array back to
`putdata`. CASA 6.7.6.14 restarts the inner traversal and attempts to
slice rows 10–19 from the ten-row array. The resulting `ArrayError`
aborts the Python process. casa-rs uses the rows of the positioned
block and writes no other rows (#1030).

## An invalid MS write can leave CASA using the previous selection

On a writable MS, pass a Float32 array for `FLAG_ROW` to `putdata`.
CASA 6.7.6.14 rejects its type after creating an internal iterator.
Selecting only row zero and writing one Boolean row plus a weight vector
on the same attachment can then abort. Closing and reopening before the
second selection succeeds. casa-rs validates the record before starting
a mutation. The error leaves the attachment usable for a new selection
and write (#1030).

## A legacy iterator can report an empty final row block

In CASA 6.7.6.14, select eight rows in the same legacy group and call
`ms.iterinitold(['TIME'], maxrows=4, adddefaultsortcolumns=False)`. After
origin, CASA exposes two four-row blocks and then reports one additional
successful advance with zero selected rows. Casa-rs advances through the
two nonempty blocks and restores the pre-iteration selection when the
cursor is exhausted (#1030).

## Legacy iterator sort output can overwrite an input or escape the MeasurementSet

In CASA 6.7.6.14, open a writable MultiMS and start `iterinitold(['TIME'],
adddefaultsortcolumns=False)`. The call can create a stray
`*SORTED_TABLE` reference in the process's working directory, outside the
MultiMS. On a plain MeasurementSet, opening its existing `SORTED_TABLE`
for update and requesting different legacy sort keys rewrites the saved
reference that was opened as input. Casa-rs iterates those views in
memory and leaves the working directory and input reference intact.
Writable plain MeasurementSets and independent writable references
publish the sorted cache in the physical MeasurementSet (#1030).

## The original MS visibility iterator can return the wrong antenna or abort

CASA 6.7.6.14 returns the `ANTENNA1` column for both antenna fields in
`ms.ngetdata(['antenna1', 'antenna2'])`. Casa-rs returns the recorded
second antenna from `ANTENNA2`. On an open MS before initialization,
`niterend()` and `niternext()` dereference the absent cursor in CASA.
`ngetdata('model_data')` and `ngetdata('corrected_data')` also abort when
the requested column is absent. Casa-rs raises a Python `RuntimeError`
in these cases and keeps the attachment available (#1030).

## VI1 can reuse a cached row outside a selected reference

On CASA 6.7.6.14, publish a TIME sort cache, then save a reference with
the same row count as its root by repeating row 1 and omitting row 0.
`ms.niterinit(maxrows=1, adddefaultsortcolumns=False)` can reuse the
full cache for that reference. Its first buffer includes the omitted
row 0 when requesting DATA, and requesting ROWS then fails to convert
the unmapped row number. Casa-rs uses the cache order only when its rows
belong to the captured view, so both records reflect the actual
selection (#1030).

## ASDM path retargeting can change the BDF byte order or write an invalid path

CASA 6.7.6.14 writes the local machine's endian flag when `ms.asdmref()`
retargets a lazy MeasurementSet. Its BDF files remain in their original
byte order, so a cross-endian index can decode the wrong visibility
values. Casa-rs retains the endian flag and the original row descriptors.
CASA also installs a non-UTF-8 bytes path before Python reports a
`UnicodeDecodeError`. Casa-rs raises the error before changing the
index. CASA truncates the original index before writing its replacement,
so an interrupted write can leave the MeasurementSet without a readable
index. Casa-rs stages the update and publishes it atomically. On Linux
and macOS a symbolic link continues to point at the same referent
(#1030). A multiply hard-linked index is refused before publishing,
since replacing one directory entry would split the aliases.

## MS writes can reorder values read from saved views

Read `getdata('data')` from a saved reference whose rows are out of order,
or from a multi-MS whose members cover the same integration times. With
no explicit iterator, CASA 6.7.6.14 can sort the rows for `putdata` even
though it returned the input in view order. Modified samples then go to
different physical rows or members. casa-rs writes each row to its saved
physical location in view order. Where a reference repeats one physical
row, its final supplied value wins (#1030).

For a single integration, `getdata(ifraxis=True)` drops the singleton
time dimension. On the saved row order `[2, 0, 3]`, CASA 6.7.6.14
returned the three baselines in order `[0, 2, 3]` and swapped physical
rows 0 and 2 when the array was written back unchanged. casa-rs resolves
an ambiguous trailing axis using the most recent read of writable
visibility data. A subsequent ordinary row-axis read restores row
ordering for such arrays (#1030).

## Adding an attached ephemeris can delete its source or change FIELD TIME outside the observation

In CASA 6.7.6.14, call `ms.addephemeris()` with an ephemeris table
already installed under the requested ID in FIELD. CASA removes the
original before copying the input. The copy then fails and existing
fields lose their ephemeris. Casa-rs copies the source to a staged FIELD
before publishing the replacement. A selected FIELD on a read-only
attachment fails before replacing any existing ephemeris.

When FIELD TIME falls outside the observation, CASA's bounds test uses
`minimum <= start || start <= maximum`. It can assign an ephemeris start
that also falls outside the observation. Casa-rs updates FIELD TIME only
when the ephemeris start lies within both observation bounds (#1030).

Calling `addephemeris()` on an attached MS with the default empty
`ephemerisname` can abort CASA with an uncaught string-range exception.
Casa-rs raises a Python error before writing FIELD or HISTORY (#1030).

## Uppercase DATA can crash `ms.hanningsmooth()`

In CASA 6.7.6.14, open an MS with DATA and without CORRECTED_DATA for
writing and call `ms.hanningsmooth("DATA")`. The wrapper uses lowercase
to decide against creating scratch columns. The smoothing iterator then
compares the original argument to lowercase `data` and can access the
absent corrected column. Casa-rs uses the same case-insensitive route
for both decisions (#1030).

When an MS already has MODEL_DATA and lacks CORRECTED_DATA, the default
corrected smoothing path in CASA removes the model while initializing
the missing column. A non-unity model is replaced by unity. Casa-rs
initializes the missing corrected column and keeps the existing model
samples (#1030).

## An MS write after baseline downsampling can overwrite omitted rows with zeros

On a writable MeasurementSet, read `getdata('data', ifraxis=True,
increment=2)` and pass its baseline-axis array to `putdata`. CASA
6.7.6.14 restores the full row selection after the read but retains the
sampled baseline axis. It writes zeros to rows on baselines absent from
that axis. In the control, CASA zeros the visibilities in 15 of 30 rows.
casa-rs rejects the sampled baseline-axis record before
mutation. A fresh read with `increment=1` supplies a complete writable
grid (#1030).

## Legacy baseline writes can modify omitted rows and discard the first row

Read a baseline-axis record with `ms.getdataold(..., ifraxis=True,
increment=2)` and write it with `ms.putdataold()`. CASA 6.7.6.14 can
write the first contiguous rows instead of the rows selected by the
stride. Its baseline-axis FLAG_ROW, WEIGHT, and SIGMA writeback also
skips the first row because the inverse mapping tests `row > 0`.
On the stock fixture the first physical WEIGHT and SIGMA cells become
zero even though the supplied baseline record contains nonzero values.
Casa-rs writes only the occupied slots of the captured row projection,
including physical row zero, and rejects a baseline record after that
projection changes (#1030).

## Legacy flag writes can abort on channel bins starting after channel zero

In CASA 6.7.6.14, configure `ms.selectchannelold(2, 1, 2, 3)` and pass
the resulting FLAG shape to `ms.putdataold()`. The legacy writer applies
the starting channel a second time to an already sliced buffer and
aborts. Casa-rs expands each bin into its selected physical channels
once and keeps the channels between bins and outside the selection
unchanged (#1030).

## Legacy Float-data writes can swap recorded correlations

On a MeasurementSet with recorded RR and LL, select `['LL', 'RR']` with
`ms.selectpolarizationold()`. CASA 6.7.6.14 returns FLOAT_DATA in the
requested order but writes an unchanged `getdataold('float_data')`
record in the recorded order. This swaps the two physical correlation
planes. Casa-rs writes each input plane to the recorded correlation
named by the selected order, preserving the original cells on a round
trip (#1030).

## Observed MS statistics take inverse squares of the stored weights

For weighted observed `DATA` and `FLOAT_DATA` statistics, CASA 6.7.6.14's
`Vi2StatsSigmasCubeIterator` computes `1 / sigma²`, but the
`VisBufferImpl2::getSigmaScaled(correlation, channel, row)` it calls reads
`WEIGHT_SPECTRUM` or `WEIGHT`. In a fixture with first-row sigma
`[2, 3]` and weight `[100, 200]`, CASA reports total weight 224.0004
after filtering channel flags. casa-rs reads `SIGMA_SPECTRUM` or `SIGMA`,
reports about 225.19444, and weights the moments by those inverse
variances, as the observed-visibility time-averaging path does (#1030).

## Observed MS statistics time averaging can ignore the flag and weight switches

With `timeaverage=True` in CASA 6.7.6.14, the observed-data accumulator
always reads the FLAG cube and weights data by inverse sigma squared,
regardless of the four `useflags` and `useweights` combinations selected
by the caller. In the controlled three-integration fixture all four
CASA results have mean 126.68421. casa-rs applies both switches before
reducing the averaged samples. With both enabled, it matches CASA.
With both disabled, it reports the analytic unweighted, unmasked
mean 119.5 (#1030).

## MS statistics time averaging can ignore the requested UVW displacement

In CASA 6.7.6.14, `ms.statistics('DATA', 'real', timeaverage=True,
timebin='30s', maxuvwdistance=1.0)` averages integrations whose UVW
positions move by 10 km. The call passes the numeric displacement, but
does not enable the averaging option that uses it. In the three
integration control, CASA reports 80 averaged samples with or without
the limit. casa-rs applies the stated metre limit and returns statistics
for all 240 separate samples (#1030).

## Legacy MS statistics can pad ID columns with invented zero samples

In CASA 6.7.6.14, `ms.statisticsold('FIELD_ID', useflags=False)` appends
one scalar per iterator buffer to an array sized for all selected rows.
The unused elements are zeros. On NGC 5921 the reported mean is about
0.00362 because only 60 buffer IDs contributed to 22,653 array elements.
The same append logic handles `ARRAY_ID` and `DATA_DESC_ID`. casa-rs reads
the physical ID for each selected row and applies the requested row
mask before reducing it (#1030).

## Invalid maximum UVW distance can raise a Python binding SystemError

CASA 6.7.6.14 raises a binding-level `SystemError` for
`ms.statistics('DATA', 'amp', maxuvwdistance='1')`. casa-rs rejects the
nonnumeric argument with `TypeError` and retains the attachment (#1030).

## MS record selection can misread non-native NumPy byte order

In CASA 6.7.6.14 on a little-endian host, `ms.select({'antenna1': v})`
selects antenna 0 from the big-endian Int64 array
`v = numpy.array([1], dtype='>i8')`. On NGC 5921 that gives 1,619 rows
instead of the 1,559 for antenna 1. An exact `times` selection using a
big-endian Float64 array for a known integration selects zero of its 351
rows. casa-rs reads the numeric values according to the array dtype's
byte order and selects the specified antenna and integration (#1030).

## A two-dimensional MS record selection can terminate CASA

In CASA 6.7.6.14, `ms.select({'rows': numpy.array([[1, 2], [3, 4]])})`
can abort with a casacore `ArrayNDimError` when it tries to construct a
vector. casa-rs raises a Python `RuntimeError` when a numeric selection
field has more than one non-singleton axis. It retains earlier successful
fields in the same ordered record. A vector with a singleton axis, such
as shape `(1, 4)`, is accepted (#1030).

## MS summary can return success without writing the report

On an attached MeasurementSet in CASA 6.7.6.14, call
`ms.summary(listfile="missing-directory/report.txt")` with a missing
parent. CASA returns a summary record even though it cannot create the
report. casa-rs raises an I/O error and preserves the attachment so the
caller can retry with a writable path (#1030).

## MS summary misreports a nonnumeric cache-size argument

In CASA 6.7.6.14, calling `ms.summary(cachesize="50")` on a detached
tool raises a Python `SystemError` because the binding returns with a
conversion exception pending. casa-rs reports the invalid argument
with `TypeError`. Numeric arguments, including NumPy floating-point
scalars, remain accepted (#1030).

## A failed visibility listing can leave an output file

In CASA 6.7.6.14, `ms.lister(datacolumn='model', listfile=...)` on a
MeasurementSet without a stored `MODEL_DATA` opens the requested output
before reporting the missing visibility product. The file remains after
the error. casa-rs writes the report to a temporary file beside the
destination and publishes it only after successful rendering, without
replacing an existing output (#1030).

## MS lister can report success for a missing float column or raise a binding error

In CASA 6.7.6.14 on a MeasurementSet without `FLOAT_DATA`,
`ms.lister(datacolumn='float_data', listfile=...)` logs a missing column,
returns true and leaves an empty report. casa-rs reports the missing
product as an error without publishing a report. Passing
`pagerows=numpy.bool_(True)` can also create a report before CASA raises
`SystemError`. casa-rs raises `TypeError` during argument conversion
before touching the output. Python integers, booleans and NumPy integers
retain the usual pagination semantics (#1030).

## MS lister can reject an all-negative float visibility buffer

CASA 6.7.6.14 computes the display amplitude range for
`ms.lister(datacolumn='float_data')` by taking the minimum after masking
negative values. If all samples in a buffer are negative the resulting
empty mask raises an exception. casa-rs prints the signed float samples
with enough space for the sign and magnitude. For example, a visibility
buffer containing only `-7.0` produces a report with `-7.000` for each
sample (#1030).

## MS sorting can overwrite an unrelated output directory

In CASA 6.7.6.14, `ms.sort(newmsname, ['TIME'])` can remove a nonempty
directory at the output name even when it contains unrelated files and
is not a table. casa-rs refuses that destination. It publishes a
complete stage atomically and can replace an otherwise eligible table
or an empty directory (#1030).

## MultiMS creation can destroy a destination or strand moved members

In CASA 6.7.6.14, `ms.createmultims(out, members, [])` can overwrite a
nonempty directory containing unrelated files. Distinct members with
the same basename can abort after moving the first member. A relative
symbolic-link member can also abort after the move, and a saved reference
to an external sibling table can leave a published MultiMS with a broken
parent link. Calling with a writable, permanently locked member already
attached to the same tool can abort while flushing its moved subtables.
An ANTENNA subtable linked by a relative symbolic link can be reported
missing at reopen after CASA has moved its containing member.

casa-rs refuses the destination or basename collision before moving
members, keeps existing outputs until the new table is ready, and puts
members back if publication fails. It preserves a symbolic link's target
and a saved reference's parent across the move. The tool releases its own
affected locks before moving their tables and acquires the requested
locks on the completed MultiMS (#1030).

When copying subtables into a saved reference that points outside the
input members, CASA can first rewrite the external parent's keyword set
and then strand the reference during relocation. casa-rs gives the
staged member its own selected rows and subtable bindings in that case.

## MS sorting a transient selection checks a nonexistent table path

In CASA 6.7.6.14, after `ms.select({'rows': [21, 3, 8, 1]})`,
`ms.timesort('selected.ms')` raises `DOos::freeSpace` for the
unmaterialized table name. casa-rs creates the named copy of the
selected rows and preserves the source attachment. It requires a named
destination for the transient selection to protect unselected rows from
in-place replacement (#1030).

## MS sorting can leave finite keys out of order beside NaNs

In CASA 6.7.6.14, `ms.timesort('sorted.ms')` on TIME keys beginning
`[NaN, 3, NaN, 1, 0, 2]` with the remaining keys equal to `5` can place
`3` and `1` after the `5`s and intermingle them with the NaNs. The
casacore comparator cannot consistently order a NaN against another key.
casa-rs orders the finite keys numerically and places NaNs in deterministic
positions according to their floating-point representation (#1030).

## Legacy MS averaging can apply weights from a different row or baseline

CASA 6.7.6.14 `ms.getdataold('data', average=True)` uses one flat WEIGHT
index for all correlations at each row or baseline and time slot.
`MSSelUtil2::timeAverage` advances that index once per row or slot even
though WEIGHT has a leading correlation axis. For more than one
correlation it therefore uses weights belonging to other inputs. On the
stock `ngc5921_ut.ms`, both engines read identical DATA, FLAG and WEIGHT
arrays, and the error reaches 0.00226 normalized RMS for baseline
averaging. Casa-rs applies the weight belonging to each unflagged
correlation in each row, and matches the independently calculated weighted
average to about 3×10⁻⁸ on that workload (#1030).

For the same legacy baseline reduction, CASA puts the sum of the input
times into the averaged `axis_info.time_axis.MJDseconds`; the main `time`
field already contains their mean. Casa-rs reports the mean in both fields
so the averaged coordinate lies within the observation (#1030).

## Legacy MS polarization selection can abort after channel averaging

On CASA 6.7.6.14 with `ngc5921_ut.ms`, call `ms.selectchannelold(2,0,2,2)`
and then `ms.selectpolarizationold('LL')`. The next
`ms.getdataold(['data', 'axis_info'])` aborts because the legacy selector
retains a sliced channel shape while reinitializing its axis metadata.
Casa-rs clears the old channel slice when initializing polarization
selection and returns the full channel axis for the selected correlation
(#1030).

## A negative gap can crash legacy MS baseline-axis reads

The first call to `ms.getdataold(['data', 'time'], ifraxis=True, ifraxisgap=-2)`
on CASA 6.7.6.14 can segfault. `MSSelector::getData` skips building the
baseline coordinate array for a negative gap, then indexes that array.
Casa-rs treats a negative gap as zero and fills the baseline and
integration axes (#1030).

## Absent visibility columns can abort legacy MS reads

On CASA 6.7.6.14, `ms.getdataold('corrected_data', average=True)`
can segfault when CORRECTED_DATA is absent. Reading
`obs_residual_data` with DATA present and MODEL_DATA absent can also
abort because the subtraction uses incompatible shapes. Casa-rs returns
an empty array of the requested product's type, as CASA does for an
unaveraged read of an absent CORRECTED_DATA column (#1030).

## An unknown legacy polarization can leave empty visibility axes

On CASA 6.7.6.14, `ms.selectpolarizationold('bogus')` returns false but
leaves conversion enabled with an uninitialized converter. The next
visibility read can have no correlation samples while its labels still
identify the recorded correlations. Casa-rs returns false and keeps the
initialized visibility axes usable (#1030).

## A legacy FLOAT_DATA range can abort after polarization conversion

CASA 6.7.6.14 leaves FLOAT_DATA on the recorded correlation axis when
polarization conversion is requested. After `ms.selectpolarizationold('XX')`
on recorded RR and LL, `ms.rangeold('float_data', useflags=True)` aborts
because it tries to apply the converted single-correlation flags to the
two-correlation samples. Casa-rs uses flags on the recorded correlation
axis for these Float samples. It agrees with CASA for `useflags=False`
and returns the extrema of the unflagged recorded samples for
`useflags=True` (#1030).

## Replacing the legacy row selection can abort a complex range

In CASA 6.7.6.14, initialize `ms.selectinitold(1)` for a three-channel
window, replace the selection with a row from a four-channel window via
`ms.selectold({'rows': [0]})` and call `ms.rangeold('real')`. CASA
aborts when assigning the four-channel data to an array sized for three
channels. Casa-rs computes extrema from the actual selected cell.
Spectral metadata still describes the initialized window, as in CASA
(#1030).

## PlotMS exits when adding an atmospheric curve to two visibility ordinates

CASA 6.7.6.14 with casaplotms 2.9.1 terminates its PlotMS process with signal 11 for `xaxis='frequency'`, `yaxis=['real','imag']`, `ydatacolumn=['model','corrected']`, `spw='0:0;3;6'` and `showatm=True` on the paired weather fixture. The public task reports a closed RPC connection and leaves no TXT export. The same failure occurs with two stored ordinates. [Pinned overlay setup](https://open-bitbucket.nrao.edu/projects/CASA/repos/casaplotms/browse/src/code/plotms/Plots/PlotMSPlot.cc?at=e05a21b9b343f67f82b24ec1949ffd9d0367f362)

Casa-rs exports both visibility ordinates and the transmission curve. The paired check compares the visibility axes to CASA's two-ordinate export with transmission disabled and the curve to its single-ordinate transmission export on the same channels. Both checks preserve the virtual model reference and stored visibility cells. [Paired public PlotMS oracle](https://github.com/bglenden/casa-rs/blob/6f642950ee05c792902fcde050d29e973967ac38/tools/casa-compat/plotms_ms_atmosphere_oracle.py)

## The first MS history write can create HISTORY and then fail

With the HISTORY keyword and subtable missing, CASA 6.7.6.14's
`ms.writehistory("first", msname=path)` creates and links a standard HISTORY
table and then raises `NullTable::getColumn - Table object is empty`.
The out-of-date HISTORY handle prevents the first message from being saved.
casa-rs opens the linked table before appending the message. CASA can read
and append to the resulting subtable (#1030).

## An MS TaQL output can erase an unrelated directory

In CASA 6.7.6.14, `ms.selecttaqlold('True GIVING "output.ms"')`
overwrites an existing directory containing ordinary files. A mistyped
output path can therefore destroy unrelated data. casa-rs uses the table
query destination checks and leaves a nonempty non-table directory and the
legacy row selection intact when publication is refused (#1030).

## Legacy MS TaQL can collapse the order of duplicate row IDs

In CASA 6.7.6.14, selecting explicit rows `[3, 7, 8, 3]` with
`ms.selectold()` followed by `ms.selecttaqlold('True ORDERBY ROWID() DESC')`
reports original row numbers `[3, 3, 8, 7]`. Both occurrences of row 3
sort together even though they occupy separate positions in the selector.
casa-rs applies the same view-relative row IDs used by a WHERE predicate
and returns `[3, 8, 7, 3]` (#1030).

## Legacy MS TaQL can publish a dangling subtable keyword

CASA 6.7.6.14 writes the physical child of `GIVING "parent.ms::RESULT" AS PLAIN`
or `AS SCRATCH` but assigns the parent keyword to the temporary selection.
After the tool closes, a reader can open the named child directly but cannot
open the table named by the parent keyword. Repeating a plain copy onto the
source MeasurementSet's own keyword can terminate the pinned process. When
the destination is inside a linked source subtable, the pinned copy attempts
to copy that directory into itself and can leave a partial output.
For a concatenated parent, CASA reports success and leaves the named child,
but the parent drops its newly assigned keyword when it closes.

casa-rs stages the copy outside the source subtable trees and publishes the
child and the keyword naming that child. The keyword uses casacore's relative
path encoding so the parent and result can move together. A keyword with an
incompatible existing type fails before a child is published (#1030).
Concatenated parents are refused before publication because their descriptor
has no persisted keyword record.

An unnamed `selecttaqlold('True LIMIT 5')` leaves a transient selection. A
subsequent `GIVING ".::RESULT"` can abort when CASA tries to create the
result under the transient view's nonexistent directory. casa-rs reports
that the view has no persisted directory and preserves the current selection
(#1030).

For `GIVING "parent.ms::RESULT" AS MEMORY`, CASA returns a usable memory
selection but stores a keyword pointing to a transient directory that no disk
reader can reopen. casa-rs validates the parent and leaves its persisted
keywords intact. An untyped named `GIVING` from an existing memory selection
also creates an unopenable RefTable in CASA. casa-rs persists the selected
rows as an independent table and keeps the memory selection's row IDs
(#1030).

CASA leaves table links inside keyword subrecords pointing to the source
through `AS MEMORY` and a later `AS PLAIN` copy. Moving the source then
breaks those links. casa-rs captures the linked tables in the detached view
and installs the links inside the persisted copy (#1030).

## CASA can retain stale MultiFile data after reacquiring a lock

In CASA 6.7.6.14, make a three-row MS with `selecttaqlold()` and
`GIVING "output.ms" AS [type="plain",storage="multifile"]`. Open it in
`table` with user locking, read `FLAG` and `FLAG_ROW`, and unlock it. After
a second CASA process changes the flags with `putdataold()`, the first
handle can still show the old flags after relocking. Reopening shows the
saved values. The same probe with 64- and 4096-byte blocks refreshed the
flags. The default block size is 4 MiB.

casa-rs keeps the archive and physical member offsets in place for
same-size updates so open CASA handles keep valid offsets. A write that
needs to rebuild the block map fails before publication while another
process has the table open. CASA's retained block cache can require a
reopen to see updates at the default block size (#1030).

## Duplicate observations can interrupt a subtable-only concatenation

With two identical OBSERVATION rows in the attached MeasurementSet and
a matching row in the donor, CASA 6.7.6.14 schedules the donor row for
deletion twice. `ms.testconcatenate()` can fail with a row-index error
after changing FIELD. casa-rs maps the donor observation to the first
equivalent attached row and keeps the existing row numbers so MAIN
references remain valid (#1030).

## Self-concatenation can fill the disk by growing OBSERVATION

With a writable MeasurementSet containing an OBSERVATION row, pass its
own path to `ms.testconcatenate()` in CASA 6.7.6.14. The tool can append
to OBSERVATION while iterating over the same live row count. A probe
was stopped after the private subtable grew to about 15 GiB. Casa-rs
rejects identical input directories, including symbolic aliases, before
changing either table (#1030).

## Metadata-only concatenation can change FIELD before donor HISTORY fails

In CASA 6.7.6.14, call `ms.testconcatenate()` with a donor that has no
HISTORY table, or whose MAIN descriptor lacks write permission. Use
default direction tolerance so the donor field is added. CASA errors
when it reaches the HISTORY step, after persisting the additional
attached FIELD row. Casa-rs checks the donor and stages its HISTORY
append before publishing the attached metadata changes (#1030).

## A partial FEED match can discard a donor feed during concatenation

In CASA 6.7.6.14, place feed IDs 17 and 0 for an antenna at attached
FEED rows 0 and 4. Place donor feed IDs 0 and 19 for the same antenna
at donor FEED rows 0 and 4. CASA matches donor row 0 to attached row 4,
then treats donor row 4 as matched. The result appends a duplicate feed
0 and loses feed 19. CASA can also test the wrong antenna when matching
reordered antennas. Casa-rs compares feeds using the mapped antenna
and records donor and attached row numbers separately (#1030).

## Concatenating distinct MeasurementSets can change their shared FIELD table

Point the attached MeasurementSet's FIELD keyword at the donor's FIELD
and call `ms.testconcatenate()` with default tolerances in CASA 6.7.6.14.
The tool appends a field to the linked table, which also adds it to the
donor. Casa-rs checks the physical destinations against both inputs and
refuses changes to a table used by the other input (#1030).

## Physical MS concatenation can misalign visibility flags when it reverses channels

In CASA 6.7.6.14, concatenate two MeasurementSets that match spectrally
with their channel frequencies in opposite orders. CASA reverses
the DATA channels while FLAG remains in the donor's original channel
order. The same happens with defined FLAG_CATEGORY, WEIGHT_SPECTRUM,
and SIGMA_SPECTRUM cells. When the antenna mapping also reverses a
baseline, CASA swaps correlations and leaves the channel axes out of
step. Casa-rs applies the same channel permutation to the visibility,
flag, weight, and sigma spectra (#1030).

## An invalid named concatenation destination can change the attached MS

With nonempty POINTING tables, call `ms.concatenate()` in CASA 6.7.6.14
with a named output that already exists as an ordinary file or populated
directory. CASA can append donor POINTING rows to the attached MS before
it reports that the output cannot be replaced. Casa-rs checks the
destination before writing and retains the previous table edits for
rollback until the output is published (#1030).

## Concatenating a donor with no MAIN rows can abort CASA

In CASA 6.7.6.14, call `ms.concatenate()` with an empty donor MAIN
created by deep-copying an empty row selection of a valid MeasurementSet.
The scan-offset calculation takes the minimum of the empty SCAN_NUMBER
column. The uncaught casacore ArrayError aborts the process after CASA
has started reconciling subtables. Casa-rs completes the requested
metadata reconciliation and appends zero visibility rows (#1030).

## Physical concatenation can zero manually scaled compressed visibilities

In CASA 6.7.6.14, append a MeasurementSet with MODEL_DATA cells filled
with `3+4j` to a MeasurementSet whose CompressComplex MODEL_DATA uses
per-row scale and offset columns with autoscaling disabled. CASA reports
success and reads back `0+0j` in the appended cells because the new row
scales remain zero. Casa-rs chooses a scale and offset for each new cell,
writes both physical scalar columns and preserves the configured policy
for subsequent writes (#1030).

## Virtual concatenation can scale sigma from the weight spectrum

In CASA 6.7.6.14, call `ms.virtconcatenate()` without reversing a baseline
and with `weightscale=4`. With WEIGHT_SPECTRUM equal to 4 and SIGMA_SPECTRUM
equal to 2, CASA updates the weight to 16 and writes sigma 8 by scaling
the updated weight. Casa-rs scales the original sigma and writes 1 (#1030).

## Virtual concatenation can leave later spectra unscaled

Give CASA 6.7.6.14 `ms.virtconcatenate()` a variable spectrum column whose
first cell is undefined and a later cell is populated. With weight scaling
enabled, CASA scales ordinary weights and sigmas but leaves later spectral
cells unchanged. Casa-rs applies the transformation to defined cells and
preserves undefined cells (#1030).

## Virtual concatenation can leave flags on the wrong channels

Give CASA 6.7.6.14 `ms.virtconcatenate()` a donor with a reversed channel
grid, a reversed baseline, and flags that differ between channels. CASA
reverses both visibility axes but only reorders the correlations in FLAG.
Casa-rs applies the same channel and correlation permutations to the flags
and their visibilities (#1030).

## Virtual concatenation can leave feed IDs on the wrong antennas

Give CASA 6.7.6.14 `ms.virtconcatenate()` a donor baseline that reverses
after antenna remapping, with different feed IDs at its endpoints. CASA
reverses the antennas and visibilities while retaining the old FEED1 and
FEED2 order. The resulting antenna and feed pairs may be absent from the
merged FEED table. Casa-rs swaps the feed IDs with their antennas (#1030).

## Virtual concatenation can retain invalid IDs after removing duplicate rows

Give CASA 6.7.6.14 `ms.virtconcatenate()` two identical attached OBSERVATION
or PROCESSOR rows and a distinct incoming row. CASA removes the duplicate
but can leave attached IDs unchanged when the scan file is omitted, and
can store a donor ID of 2 for a two-row merged subtable. Stale observation
IDs can also refer to the wrong record in HISTORY, EARTH_ORIENTATION, and
a reused scan file. Casa-rs computes the final IDs after removing duplicates,
updates those references, and combines the ranges of observations that
now share an ID (#1030).

## Virtual concatenation can overwrite a truncated auxiliary scan file

Give `ms.virtconcatenate()` in CASA 6.7.6.14 an auxiliary file that declares
two observation ranges and contains only one. CASA warns, discards the
partial scan data, and rewrites the file after changing the MeasurementSets.
Casa-rs reports the invalid auxiliary file and preserves it and both
MeasurementSets (#1030).

## Partition can crash while averaging into time bins

On the upstream `ngc5921_ut.ms` fixture, call CASA 6.7.6.14
`ms.partition(outputms, timebin="120s")`. The process exits with
SIGSEGV and leaves a partial output directory. Casa-rs keeps the legacy
visibility chunk boundaries, averages each processor and feed pair on
its own baseline, and normalizes spectral weights within each integration.
The time-bin calculations are checked against the shared CASA averager
through `ms.split()` and against analytic fixtures. Casa-rs publishes the
output after the write completes (#1030).

## Split can write HISTORY to the input when output is omitted

CASA 6.7.6.14 opens a scratch output for `ms.split()`, then passes the
original empty output name to the HISTORY writer. That writer appends to
the attached input's HISTORY. Casa-rs discards the unnamed scratch result
without changing the input. Named outputs retain the split HISTORY row
(#1030).

When a named split uses an attached working selection, CASA 6.7.6.14
records the generated scratch table in HISTORY. Casa-rs records the
attached input's path so that the provenance survives scratch cleanup
(#1030).

## Split can leave a partial output after a time and channel stride error

With a positive time bin and a channel selection such as `0:0~3^2`, CASA
6.7.6.14 can create the output before raising the unsupported-combination
error. Casa-rs raises the same error and preserves any existing output
(#1030).

## Split can report averaged channels without averaging their visibilities

For four input channels, CASA 6.7.6.14 can give `ms.split(step=[3],
timebin="120s")` two output channel coordinates for bins of three and one
channels, while reading the first two raw channel values. Casa-rs forms
both channel bins within each integration before averaging in time.
The output coordinates, flags, and visibilities describe the same bins
(#1030).

## Split can write an output while returning a step error

With a tuple such as `step=(2,)`, the CASA 6.7.6.14 binding runs the
split before Python raises `SystemError` for the pending conversion
exception. A negative width also leaves a partial output before CASA raises
`RuntimeError`. Casa-rs raises the corresponding error and preserves the
destination. Scalar integers, numeric lists, and NumPy arrays still work
(#1030).

## Channel split can write dangling STATE_ID references

The CASA 6.7.6.14 `ms.split(field=[0], step=[5])` path maps the only
input `STATE_ID` of `-1` to output row zero, even when the STATE subtable
is empty. Casa-rs retains `-1`, the missing-state marker. The output
STATE table remains empty (#1030).

## Split can replace effective bandwidth with spectral resolution

For a channel selection or average, CASA 6.7.6.14 computes each output
channel's effective bandwidth for the total bandwidth, then writes the
resolution array into the EFFECTIVE_BW column. For descending 1 MHz
channels with 0.75 MHz effective bandwidth and 1.2 MHz resolution,
`ms.split(step=[2])` reports 2.2 MHz effective bandwidth per output bin
and a 3 MHz total for two bins. Casa-rs writes the summed 1.5 MHz effective
bandwidth per bin, retains 2.2 MHz resolution, and reports the same 3 MHz
total (#1030).

## Frequency-grid verbosity can change the observatory position

CASA 6.7.6.14 `ms.cvelfreqs()` reads the observatory position in both modes
but assigns it to the frequency-conversion frame only with `verbose=True`.
For a TOPO to BARY conversion this changes the computed grid when logging
is disabled. Casa-rs uses the observatory position with either verbosity
setting (#1030).

## Frequency-grid queries can crash on an empty MeasurementSet

In CASA 6.7.6.14, create a persistent zero-row view of a valid
MeasurementSet with `table.selectrows`, open it in the MS tool, and call
`cvelfreqs()` without an explicit epoch. CASA accesses MAIN row zero
when reading the observation epoch and segfaults. Casa-rs returns the
persisted spectral grid for unframed queries and an empty float64 axis
when conversion needs an observation epoch. The empty view remains
attached (#1030).


## Spectral regridding can leave later fields on the original noise scale

In CASA 6.7.6.14, regrid a MeasurementSet with several fields sharing one
spectral window through `ms.regridspw(mode="chan", chanwidth=2, hanning=False)`
without changing its frequency reference. CASA doubles the per-row and
spectral weights and scales sigma by the inverse square root of two for
the first field. It reuses the same grid for later fields while leaving
their weights and sigma at the original scale. Casa-rs applies the same
bandwidth ratio to all fields that use the same spectral grid (#1030).

## Legacy spectral writers can modify an MS after a read-only open or a failed selection

CASA 6.7.6.14 `ms.cvel(mode="channel", width=2)` can reopen and rewrite a
MeasurementSet after the tool was opened with `nomodify=True`. On the pinned
`ngc5921_ut.ms` fixture the overload changed the source from 63 to 31 channels.
With a row selection active, `ms.regridspw(chanwidth=2)` can change the parent
spectral-window table and then fail while the parent DATA cells still have their
original shape.

casa-rs honors the attachment's write mode and requires the complete attached MS
for a spectral rewrite. It prepares and checks a private output before
publication so a failed operation keeps the original MS usable (#1030).

An LSRK input also reproduces the detached state with
`ms.cvel(outframe="REST", width=2, hanning=False)`. CASA closes the tool
before calling `SubMS::regridSpw`, and the unsupported conversion raises
`No MeasFrame specified for conversion of Frequency`. The caller receives the
same error from casa-rs and can continue using the original attachment (#1030).

On a two-window LSRK input, `ms.cvel(width=2, interp="invalid",
hanning=False)` combines the two windows before SubMS rejects the interpolation.
CASA returns `True` with one combined window and fewer MAIN rows. Casa-rs
keeps both windows and the original rows when it declines the unsupported
interpolation. The same ordering issue occurs with an unknown `outframe`
(#1030).

## A converted regridspw channel midpoint can address a channel past the input band

In CASA 6.7.6.14, `ms.regridspw(outframe="BARY", chanwidth=2,
hanning=False)` on `ngc5921_ut.ms` selects original channel 32 as the
midpoint of the first field's 63-channel band after frame conversion.
`SubMS::regridChanBounds` accepts a 63-channel span centered there and
calculates an inclusive range of 1 through 63, although the last input
index is 62. The reference run logged an upper bound of 0 Hz and a
negative span of about 1.41 GHz.

casa-rs clips the requested range to the available input grid. When the
midpoint would select the same out-of-range endpoint, that field has
31 valid two-channel bins. Explicitly setting `center=31` covers all
63 input channels and yields 32 output channels, including the partial
edge, with valid bounds (#1030).

## Regridspw can flag a new data description that was valid in the input

Run `ms.regridspw(outframe="BARY", center=31, chanwidth=2, hanning=False)`
on pinned CASA 6.7.6.14's `ngc5921_ut.ms`. The one input DATA_DESCRIPTION
record has `FLAG_ROW=False`. SubMS intends to copy that flag when it creates
the three output records, but the persisted flag is `True` on the third
record. Both readers observe the same flag in CASA's output. Casa-rs keeps
all three output data descriptions valid, as in the input (#1030).

## In-place spectral resampling can reverse values on a descending grid

A four-channel MeasurementSet with descending frequencies 1403, 1402,
1401, and 1400 MHz and input visibility samples 0, 1, 2, and 3 exercises
this in CASA 6.7.6.14. A width-two linear regrid through either
`ms.cvel(hanning=False)` or `ms.regridspw(outframe="", hanning=False)`
writes descending output frequencies 1402.5 and 1400.5 MHz, with
visibility samples 2.5 and 0.5 in those slots. In
`SubMS::regridChanBounds`, reversing the casacore Vector used to calculate
bounds also reverses the shared input coordinate array used for
interpolation, while the input visibility array retains its original order.

casa-rs retains the association between frequencies and input samples.
On this input it writes 0.5 at 1402.5 MHz and 2.5 at 1400.5 MHz (#1030).

## Spectral width regridding can widen a table descriptor's permissions

On CASA 6.7.6.14, set a writable MeasurementSet's directory mode to 0700
and its `table.dat` mode to 0600. With umask 022,
`ms.regridspw(outframe="", chanwidth=2, hanning=False)` can recreate
`table.dat` with mode 0644. Casa-rs retains the original directory and table
file modes when publishing the rewritten MeasurementSet (#1030).

## Frame-only regridding can write through a linked MAIN storage file

In CASA 6.7.6.14, bind `DATA_DESC_ID` to an IncrementalStMan file, then
replace that file in the MeasurementSet with a symbolic link to a copy
outside the MS. With two fields sharing one input window,
`ms.regridspw(outframe="BARY", mode="")` returns `True`, preserves the link,
and changes its external target while assigning the new data-description IDs.
Casa-rs requires a private writable payload for the replacement and refuses
this linked layout before changing the original MeasurementSet or its external
file (#1030).

## MS listfits can read beyond a short FITS random group

In CASA 6.7.6.14, `FITSReader::showPrimaryGroup` always accesses 18 values
in each displayed group. The casacore `PrimaryArray` element accessor has
no bounds check, and a valid random group can store fewer than 18 values.
Casa-rs displays up to 18 values from each of the first two groups, bounded
by the group's actual dimensions. A three-value group has three displayed
values (#1030).

## MS listfits can report an extra Primary Table HDU at end of file

CASA 6.7.6.14 lists two Primary Table HDUs for a file containing only
the legacy primary-table marker (`NAXIS1=777777701` and `NAXIS2=0`).
The second listing has an empty header after the file's only `END` card.
Casa-rs emits one listing for the stored HDU, then reports end of file
(#1030).

## `ms.putdata()` can assign reordered Multi-MS view records to the wrong rows

In CASA 6.7.6.14 a persisted reference across two Multi-MS members can
return visibilities in the saved row order through `getdata()`, then assign
an edited cube to different physical rows through `putdata()`. With saved
rows `[43, 2, 30, 1, 43]` on two 30-row members, the pinned `putdata()`
places the third and first logical inputs in rows 1 and 2 of the first
member. Both inputs belong to the second member. Opening with automatic
or permanent locking, or reading the cube before the write, gives the same
result. The monotone view puts the values in the expected cells.

`ms::putdata` advances its visibility iterator and passes consecutive
sections of the input cube to `putitem`. The writer's iterator can visit the
rows in a different order than `getdata()` exposed. casa-rs writes each cube
position through the saved reference to its physical cell. The last logical
position wins when multiple positions address the same physical cell, as in
the CASA monotone case.


## `oldstatwt()` can crash, bypass read-only access and overwrite correlation flags

In CASA 6.7.6.14, `ms.oldstatwt()` defaults to `corrected_data` and requests
that data cube even when `CORRECTED_DATA` is absent. On the stock
`ngc5921_ut.ms` this terminates the Python process. The same method with
`datacolumn='data'` updates `WEIGHT` and `SIGMA` when the tool was opened with
`nomodify=True`. It reopens the attached table with `Table::Update` in the
`Reweighter` constructor, and the tool reports itself writable afterward.

casa-rs raises `RuntimeError` for an absent input column or a read-only
attachment. Both errors preserve the attachment and leave the MAIN table
unchanged. The missing-column case applies to input data required by the fit.

When correlations have different `FLAG` values in the same channel,
`StatWT::apply_variances` writes the collapsed `VisBuffer::flag()` matrix
and broadcasts its flags to every correlation. A pinned paired test with
one flagged correlation confirms that this can flag previously valid
visibility samples. Changes made in that routine to the cached per-correlation
flag cube for insufficient samples do not drive this write. casa-rs leaves
`FLAG` and `FLAG_ROW` intact and marks unavailable estimates through the
same zero `WEIGHT` and `SIGMA=-1` values.

`VisBuffGroupAcc::fillChanMask` also uses the inclusive range width as the
number of elements in a strided casacore slice. `fitspw='0:2~7^2'` reads
channels 2, 4, 6, 8, 10 and 12 instead of 2, 4 and 6. With
`fitspw='0:0~32^2'` on `ngc5921_ut.ms`, the slice overruns the 63-channel
window and raises `Unknown exception caught`. casa-rs selects channels
from the requested start through the inclusive stop, spaced by the step.

CASA can reweight rows outside a saved reference. A four-row RefTable over
`ngc5921_ut.ms` with `fitspw='0:0~32'` and `datacolumn='data'` changed the
first correlation's weight on 12,855 backing rows. `Reweighter::makeSelection`
constructs a visibility iterator to create `SORTED_TABLE` and then chooses
between that table and the attached view. casa-rs fits the attached
projection and writes only its selected physical rows.

An unnamed selection made by `msselect()` or `selecttaql()` also fails in
CASA when `Reweighter` tries to reopen its generated `tab…` name from disk.
A selection of the three rows for baseline `0&1` on a synthetic MS gives
`Table … does not exist`. casa-rs applies the same named-table reweighting
to the active selection. An empty active selection returns `False` and
preserves every weight and sigma.

Two legacy integration edge cases affect scientific output. The triangular
index in `StatWT::hashFunction` assumes antennas are supplied in ascending
order. For four antennas, it pools `(3,1)` with `(2,3)`. With four
unflagged unit visibilities on the first baseline and four visibilities of
magnitude 2 on the second, `dorms=True` yields a pooled weight of 0.75 on
both. casa-rs keys the recorded antenna pair and obtains the independent
weights 1.75 and 0.4375. If a later integration combines incompatible
correlation types, `StatWT::process` reports failure to `GroupProcessor`,
whose return value `Reweighter::reweight` discards. CASA returns `True`
after publishing the earlier integrations. casa-rs raises `RuntimeError`
and leaves the whole update unpublished.


## Legacy continuum scratch fitting and failed output publication

CASA 6.7.6.14 `continuumsubold()` obtains a `WEIGHT` cube with axes
`(correlation, baseline, time)` from `MSSelector::getData`.
`MSSelUtil2<Complex>::timeAverage` advances its weight offset once per
baseline and time, reusing one value for every correlation. This also shifts
weights between baselines and times in the cube. A three-integration fit
with distinct per-hand weights on baseline `0&1` returned real model values
121.285713 and 136.333328. The per-correlation weighted means are 128.031738
and 113.587639, as pinned `continuumsub()` also confirms. casa-rs uses each
sample's own weight with both methods. It keeps the legacy method's
all-flagged channel behavior and its time bins.

`continuumsub()` and `continuumsubold()` pass a negative `fitorder` to
the casacore polynomial constructor. The type expects a nonnegative degree.
CASA 6.7.6.14 terminates the process on the paired four-channel fixture.
casa-rs raises `RuntimeError` and preserves the attached MS. The named-output
`contsub()` deliberately uses a negative degree to copy the selection with
the continuum retained, and casa-rs follows that behavior.

Both in-place methods can also terminate CASA when the attachment is a
saved RefTable over an MMS and its constituents lack scratch columns. The
pinned test used a six-row view spanning two 30-row constituent tables.
CASA completes the same fit if both columns are installed on the constituents
first. casa-rs initializes the visible physical rows under the constituent
locks, publishes the saved column projection, and fits across both members.
Both readers can reopen the fitted cells and the unselected scratch cells
remain undefined.

With `contsub(outputms, fitspw='0', spw='99', whichcol='data')` on a
single-window MS, `SubMS` creates the named output before checking whether
the output window exists. Pinned CASA raises a selection error and leaves a
zero-row MS at `outputms`. casa-rs checks and writes through the MS transform's
private stage. The selection error leaves the requested output unpublished.

On an MS with only one physical scratch column, pinned CASA can replace a
preexisting `MODEL_DATA` with unity when it creates `CORRECTED_DATA`, or
terminate during modelling when only `CORRECTED_DATA` exists. casa-rs
initializes the missing column and preserves the existing cells.

The scratch continuum subtractors in CASA 6.7.6.14 assume a data-description
identifier also identifies its spectral window. When the two DATA_DESCRIPTION
entries reference windows `[1, 0]`, `continuumsubold(fitspw='0', mode='model')`
fits rows from window 1. casa-rs follows the DATA_DESCRIPTION mapping and
fits window 0.

## UVFITS import can lose fully flagged initial visibility rows

CASA 6.7.6.14's column-wise UVFITS importer can leave `FLAG_ROW` false
while every channel and correlation in the row is flagged. Export the
upstream `uvfits_test.ms` with `ms.tofits()` and import the result with
`ms.fromfits()`. In the 630-row export, this happens on rows 1 through 29.
The signed per-sample weights and `FLAG` agree across readers. casa-rs
derives `FLAG_ROW` from all the flags in each persisted visibility cell.

## WSRT UVFITS output can shift channel frequencies and antenna positions

CASA 6.7.6.14 dispatches `ms.tofits()` to `MSFitsOutputAstron` when
`OBSERVATION.TELESCOPE_NAME` is `WSRT`. Its output can contain an extra IF
for a selected single spectral window. For a one-channel stride-two export
of a topocentric window, its frequency reference pixel and AIPS FQ offset
can cancel the absolute frequency. Its private antenna coordinate rotation
also changes the positions obtained by the pinned UVFITS reader.

The repository test reproduces the WSRT dispatch by labelling the upstream
`uvfits_test.ms` as WSRT and selecting `spw='1:0~2^2'`. The pinned reader
reports two windows near −0.0123 Hz and changed antenna positions for the
pinned writer's file. The native file has one window at the mean of the
two averaged channel centres, about 230.508 GHz, in the original
topocentric frame. Antenna positions round-trip in ITRF. The native
writer emits the actual selected windows and uses standard UVFITS antenna
coordinates.

The Astron averaging loop also indexes the selected channels' weights
without the correlation stride. On the two-correlation fixture with a
flagged channel and unequal weights, the native file has independently
weighted means of 1 and 24, with weights 2 and 10. These values are the
means and summed weights of the unflagged samples for each correlation.
## Legacy AIPS visibility tables can fail after preceding metadata

CASA 6.7.6.14 accepts the legacy primary-array marker `NAXIS1=777777701`
and looks for visibility data in an AIPS binary table. If AIPS FQ precedes
AIPS UV in the fixture, its deferred FQ reader can advance to the wrong
HDU and raise `NAXIS keyword missing`. casa-rs locates the visibility
extension independently of the metadata order. It interprets the table's
scaled parameters and signed weights and produces a normal MSv2 that the
pinned reader can open.

## UVFITS import can fail for apparent directions and shift separate subarrays

For a nonzero proper motion in an AIPS SU row, CASA 6.7.6.14 attempts to
convert the apparent direction without an observation frame. It raises
`Missing information in Frame specified for conversion` and removes the
incomplete output. casa-rs supplies the FITS observation epoch and
converts the direction and its rate into the primary direction frame.
The regression compares both coefficients with pinned CASA's measures
tool using an explicit epoch.

The pinned exporter writes a one-based `SUBARRAY` random-group parameter
when antenna station numbers require separate `ANTENNA1` and `ANTENNA2`
parameters. Its importer then uses that parameter as a zero-based MS ID.
On the eight-antenna stock fixture with a station renamed to 300, the
pinned reader imports `ARRAY_ID` 1 for the original array 0. Native
import converts the one-based FITS parameter back to the original MS ID.

## FITS-IDI overwrite can discard the previous MeasurementSet when conversion fails

CASA 6.7.6.14 deletes a detached destination before reading the FITS-IDI
payload when `ms.fromfitsidi(nomodify=False)` is called. Import the upstream
`emerlin_multiuv.IDI1`, close the tool, and attempt to replace its 504-row
MeasurementSet using a copy of the FITS primary header with no UV_DATA
extension. The pinned reader raises and the original table disappears.
casa-rs completes conversion in a private sibling directory and publishes the
replacement atomically. A failed conversion leaves the original table readable.

## FITS-IDI weather can treat missing data as measurements and duplicate electron values

The WEATHER extension of the upstream
`VLBA_TL015A_tl015arecor_BIN0_SRC0_1_201020T164655.idifits` fixture declares
`WVR_H2O` and `IONOS_ELECTRON` as zero-width FITS columns. CASA 6.7.6.14
creates output columns for both and copies values despite the missing FITS
payload. When both inputs contain real values, the same reader attaches the
water-vapor column handle to the electron column and writes the electron value
to both outputs. casa-rs omits zero-width measurements and reads each defined
column independently.

## FITS-IDI channel flags can save an invalid spectral selection

The pinned FITS-IDI importer appends a quote when it finishes a channel
range and a second quote when it finishes the spectral-window expression.
It also replaces a selected frequency setup with a wildcard when all its
bands are flagged. On an upstream e-MERLIN file with a flag extension for
channels 2 through 4 of all four bands in frequency setup 1, casa-rs
persists `spw='0:1~3,1:1~3,2:1~3,3:1~3'` with a single closing quote and
a channel range for each window. The pinned selection parser confirms all
four ranges.

## FITS-IDI interval inference can leave inconsistent centroids and weights

For FITS-IDI visibility rows with no `INTTIM` column, CASA 6.7.6.14 starts
with a one-second integration. When it reaches a later timestamp, it
fills INTERVAL and EXPOSURE with the timestamp difference. The initial
TIME_CENTROID, visibility weights and interval-dependent digital scaling
still reflect one second. The fill can also change durations from an
earlier UV_DATA extension. On two integrations four seconds apart,
the first persisted CASA exposure is four seconds, but the centroid is only
half a second after its start. casa-rs determines each extension's inferred
interval before decoding its visibilities and uses that interval throughout.

## FITS-IDI import can persist inconsistent visibility and FIELD references

Changing only `FREQUENCY.NO_CHAN` from 512 to 511 in the upstream
`emerlin_multiuv.IDI1` file leaves CASA 6.7.6.14 with 512-channel DATA cells
and a SPECTRAL_WINDOW row that declares 511 channels. Changing the first
`UV_DATA.SOURCE_ID` to 311 separately yields MAIN.FIELD_ID 310 with only two
FIELD rows. casa-rs checks each visibility layout against the frequency and
source tables and rejects either file before publishing the result.

## msmetadata counts signed channel widths for partially flagged rows

CASA 6.7.6.14 returns `689.0078125` from `msmetadata.nrows(flagged=False)`
on `mssel_test_small.ms` in the repository's MeasurementSet test fixtures.
It counts `1058` acquired rows. Rows 345 and 346 each have one flag in a
64-channel, four-correlation window with `CHAN_WIDTH=-31250000 Hz` and
`TOTAL_BANDWIDTH=2000000000 Hz`. The change in channel order leaves each
row with `255/256` of its physical bandwidth unflagged.

`MSMetaData::_getUnflaggedRowStats` sums signed widths for the partially
flagged correlation and adds the positive total bandwidth for each fully
unflagged correlation. It counts each affected row as `0.50390625`.
Summing widths by magnitude yields `0.99609375` per affected row and
`689.9921875` row equivalents in both the native fixture and its XRADIO
conversion. Casa-rs uses physical bandwidth for this fraction.

## `IncrementalStMan::create64()` sizes buckets before columns initialize `fixedLength_p`

In casacore 3.7.1, `ISMBase::create64()` calls `ISMBase::init()` before
`ISMBase::recreate()` calls `ISMColumn::doCreate()`, which runs
`ISMColumn::init()`. Because `ISMColumn::ISMColumn` initializes
`fixedLength_p = 0`, `ISMBase::init()` sees `getFixedLength() == 0` for every
column during table creation and applies the variable-length string estimate
(`4 * (nrelem + 1) + 32 * nrelem` bytes) even to fixed-width scalar and
`Direct` fixed-shape numeric/boolean array columns. On scalar tables both the
buggy and intended formulas hit the 32,768-byte minimum (`ISM_MIN_BUCKET_SIZE`),
while on a `Direct Float64[100]` column casacore chooses a 36,128-byte bucket
instead of `8 + 100 * (8 + 800) = 80_808` bytes. `casa-rs` follows casacore's
intended `ISMColumn::init()` semantics; both bucket sizes remain mutually
readable on disk.

## `VisibilityIteratorImpl2` freezes a moving field's geocentric direction for frequency conversion

- Status: CASA quirk casa-rs does not follow (#1512)
- Affected code: `casatools/src/code/msvis/MSVis/VisibilityIteratorImpl2.cc` / `casacore::MSIter` (`phaseDirMeas` during `TOPO` → `LSRK` frequency setup)

### Summary

When imaging an ephemeris-tracked field with `TOPO` channels converted to `LSRK`, CASA 6.7.6.14's `VisibilityIteratorImpl2` / `MSIter` freezes the ephemeris field's **geocentric** `phaseDirMeas(field, first_time)` evaluated once at the chunk's first visibility timestamp (`t0`) for every buffer's frequency conversion, instead of evaluating each integration's instantaneous **topocentric** observing direction.

`casa-rs` converts each integration's channel frequencies to `LSRK` using the field's instantaneous topocentric J2000 observing direction (`batch_geometry::Frames::field_at`), keeping frequency conversions physically consistent with visibility phasing and invariant to MS chunking boundaries. Emulating CASA's chunk-frozen geocentric direction in a controlled probe (`probe_1512_direction_models`) reproduces CASA 6.7.6.14's `.sumwt.tt1` (`1.733966588974`) on `alma_ephemobj_icrs.ms` (`FIELD 1`, `SPW 0`, `TRACKFIELD`) to `-5.69e-6` (down from `+6.01e-3`) and on `venus_ephem_test.ms` (`FIELD 0`, `SPW 0`, `TRACKFIELD`) reproduces CASA's `.sumwt.tt1` (`0.003156576538`) to `-4.06e-11` and `.sumwt.tt2` (`7.58e-10`) to `-4.08e-13`.

### Scientific scope for tracked narrow-band MT-MFS (`nterms=2`)

- **Narrow multi-channel moving mosaics with cancelling odd moments (`alma_ephemobj_icrs.ms`, `FIELD 1`, `SPW 0`, 1024 channels spanning 125 MHz around 230.45 GHz)**: The `+2.13 Hz` (`+9.25e-12`) Doppler difference between instantaneous topocentric and chunk-frozen geocentric LSRK frequencies is amplified by ~60,000x in the nearly-cancelling first Taylor moment (`|sumwt.tt1| / sqrt(sumwt.tt0 * sumwt.tt2) = 1.70e-5`). With `casa-rs`'s physical topocentric direction, `.psf.tt0..2`, `.residual.tt0..1`, `.weight.tt0`, `.weight.tt2`, `.pb.tt0`, and `.sumwt.tt0/tt2` all match CASA in strict raw nRMS (`<= 3.21e-5` on images, `<= 6.0e-8` on `sumwt`); `.sumwt.tt1` agrees on the matrix scale (`|delta| / sqrt(s0 * s2) = 5.91e-8 <= 1e-6`); and `.weight.tt1` satisfies the approved weak-Taylor matrix gate `tclean-weak-taylor-weight-v1` (`rho_l2 = 1.70e-5 <= 1e-3`, `rho_pmax = 1.70e-5 <= 1e-3`, `E2 = 5.92e-8 <= 1e-6`, `Emax = 5.92e-8 <= 1e-6`).
- **Wider-band control (`alma_ephemobj_icrs.ms`, `FIELD 1`, `SPW 0,1`)**: Retains strict raw agreement (`<= 6.12e-7` nRMS across products, `0.0` `sumwt` delta).
- **Single-native-channel MS (`venus_ephem_test.ms`, `FIELD 0`, `SPW 0`, `nchan = 1` at 245.25 GHz)**: Has zero native spectral bandwidth; CASA's `sumwt.tt2 / sumwt.tt0 ≈ 2.1e-16` comes solely from orbital Doppler drift smaller than half a single-precision (`f32`) frequency ULP at 245 GHz (`16,384 Hz`), where two-term spectral-index estimation has no physical lever arm. Zeroth-moment products (`.psf.tt0`, `.residual.tt0`, `.weight.tt0`, `.pb.tt0`, `.sumwt.tt0`) agree with CASA to `<= 6.5e-7` raw nRMS; higher Taylor moments and `.alpha` support on single-channel datasets are outside two-term spectral-index parity scope.


## `listobs` can discard requested selectors

- Status: CASA behavior casa-rs rejects (#2562)
- Affected code: `casatasks/private/task_listobs.py` and `casatools/src/tools/ms/ms_cmpt.cc`
  (`msselect` and `doMSSelection`)

CASA 6.7.6.14's generated wrapper accepts string lists for several selectors.
The MS tool then tries to read each as a scalar, logs a type warning, and
returns control to the task. For example, with `scan=["1"]` on the
`mssel_test_small.ms` fixture, CASA returns all 1,058 rows, including
scan 3. The task also forwards `feed` to the MS tool, whose selector dispatcher
ignores the key. A nonexistent feed such as `feed="999"` gives the same full
listing. casa-rs reports an active nonempty selector list or feed expression as
a parameter error so an apparent successful selection cannot hide either case.

## `hanningsmooth` can smooth all windows for a reversed range

With `smooth_spw="1~0"`, CASA 6.7.6.14 expands the reversed range to an empty
list and smooths every selected window. casa-rs rejects a reversed
`smooth_spw` range before creating the output. An omitted selector still
smooths all selected windows.

## `importasdm` can retain out-of-scan SYSPOWER rows

On the stock EVLA `X_osro_013.55979.93803716435` archive, CASA 6.7.6.14
with `scans="1"`, `ignore_time=False`, and `process_syspower=True` writes
all 5,904 SYSPOWER rows. Its converter tests whether an input chunk contains
selected rows and passes the full chunk to the table filler. The documented
default selects ancillary tables by the scan's time range. casa-rs writes
the 432 rows whose intervals overlap scan 1, comparing the source
nanosecond times before converting them to MeasurementSet seconds.
The selected rows' eight columns agree with CASA's full table.
[CASA 6.7.6.14 converter](https://open-bitbucket.nrao.edu/projects/CASA/repos/casa6/browse/casatools/src/tools/sdm/sdm_cmpt.cc?at=9c42dc103aeed74a4a1af2d42f8ef00dfee4abd2#5021)

## `simanalyze` crashes calling `feather` when combining TP + INT datasets (#2769)

On CASA 6.7.6.14, calling `simanalyze(project="m51c", vis="m51c.aca.i.ms,m51c.aca.tp.sd.ms", ...)` in the ACA Simulation tutorial (`tutorials/sim_aca.py`) fails during the TP + interferometric combination step with:

```text
TypeError: 'module' object is not callable
  File ".../casatasks/private/task_simanalyze.py", line 666, in simanalyze
    feather(imagename+".feather.image",imagename+".image",featherimage)
```

This matches the upstream CASA 6 known-issue warning documented on the CASA Guides page (`ACA_Simulation`, `oldid=36834`). `casa-rs` executes the full `simanalyze` TP + ACA feathering and 12 m combination workflow without error.

## `imagepol.complexlinpol` and `complexfraclinpol` leak output directories on unequal-beam errors

On a multi-beam Stokes cube whose per-channel beams differ across `I`/`Q`/`U`
(`pol_neq_beams.fits`), CASA 6.7.6.14's `ImagePol::complexLinearPolarisation`
and `ImagePol::complexFractionalLinearPolarisation` create the destination
image directory on disk (`hh`) before validating beam equality across Stokes
planes, leaving an empty/incomplete directory behind when the call raises an
exception. `casa-rs` checks restoring-beam equality across the required Stokes
planes before creating the output image directory so failed calls leave no
filesystem artifact. Both original tests fail at `shutil.rmtree('hh')`.
The [independent checks](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/test_r11_native_outputs.py)
require the equal-beam product and verify that unequal beams cause an
exception and leave no output or open tables.

## CASA WCSLIB `90.0 - delta_0` degree subtraction drifts 1–3 ULPs on `n4826_bima.im` (`imval`)

On `n4826_bima.im` (`crval = [3.38915597, 0.37847028] rad`, `crpix = [128, 128]`,
`SIN` projection), CASA 6.7.6.14's WCSLIB `celset` computes
`euler[1] = 90.0 - delta_0` in degrees (already losing `+2 ULPs` at `crpix`)
and adds `dlon` in degrees onto `194.184 deg`. Verified against 60-digit exact
trigonometric evaluation at pixel `[45, 45]`, `casa-rs` (`DirectionCoordinate`)
matches exact math to `0 ULPs` on both RA (`0x1.b1de0cefbe9a6p+1`) and Dec
(`0x1.8324386d1b709p-2`), while CASA WCSLIB drifts `+1 ULP` in RA
(`+4.44e-16 rad`) and `+3 ULPs` in Dec (`+1.67e-16 rad`). Because
`test_task_imval.py` (`test_coord_return`) checks `< 1e-16` against `ia.toworld`
at `[45, 45]` (smaller than `np.spacing(3.39) = 4.44e-16`), `casa-rs` preserves
the more accurate coordinates. The copied test fails unchanged.
The separate regression requires both rounded hexadecimal values exactly.

## `casacore::LSQFit` zero-DOF `chi2` subtraction noise emits nonzero errors (`spxfit`)

On `cubeApF.im` (`spxfit::test_mask_and_pixels`), `59` of the `139` unmasked
pixels have `<= 2` unmasked channels for a `2`-parameter `plp` fit (`dof <= 0`,
where the true statistical variance is zero/undefined). `casacore::LSQFit`
computes `chi2 = sum(y^2) - sol · g`, leaving `+1`-ULP (`~1e-32`) cancellation
noise (`err ~ 1e-16`) on `8` zero-DOF pixels (`[477, 181]`, `[467, 183]`,
`[370, 232]`, `[512, 375]`, `[509, 384]`, `[471, 509]`, `[462, 511]`,
`[472, 512]`) and `0.0` on the remaining `51`, causing `SpectralFitter` to switch
between `10`-decimal (`+/- 0.0000000000`) and `3`-sig-fig (`+/- 0.000`) log
formatting, and shifting `2` underdetermined `1`-channel pixels (`[339, 268]`,
`[496, 179]`) by `1 ULP` of `f32` (`2.384e-7`). `casa-rs` sets exact `0.0` error
when `dof <= 0`. The original pixel check fails unchanged. In the separate
regression only the two named spectral-index pixels can differ by as much
as one binary32 step above the original threshold. All masks and reference
coordinates agree. Both coefficients for each of the eight named pixels
have zero displayed error and agree to the printed three significant digits.
All other log lines except the upstream time and path exclusions match.

## `uvcontsub` leaves a partial `outputvis` directory when `fitspec` validation fails

- Status: CASA defect; `casa-rs` stages and refuses cleanly before publishing
- Affected code: `UVContSubTVI` setup inside CASA's `mstransform` pipeline

In `test_task_uvcontsub.py` (`test_fitspec_multifield_wrong_field` and
`test_fitspec_multifield_wrong_format`), CASA 6.7.6.14 creates the `outputvis`
MeasurementSet directory via `mstransform` before validating `fitspec` field,
SPW, and dictionary keys, leaving a partial/empty MS on disk when the task
raises `RuntimeError`. The upstream test file calls `shutil.rmtree(self.output)`
without `ignore_errors` between sub-cases. `casa-rs` parses and validates
`fitspec` (field IDs, SPW IDs, and channel specifications) against the input
MS before creating `outputvis`, so rejected calls leave no stale directory on
disk. Each original test fails at the first cleanup. The supplementary
check extracts the ten original dictionaries and requires a `RuntimeError`
and absence of `outputvis` after each one.

## ALMA response tests depend on scratch products (#2699)

In CASA 6.7.6.14, `vpmanager_test.test9` requests ALMA responses at
100 GHz for DV, DA, PM and CM. The ALMA aperture calculation leaves
`aperture_pol9.im`, `imaperture_pol9.im` and `reaperture_pol9.im`.
The `createantresp` cases also leave `AntennaResponsesDesc.tabdsc`.
The original class cleanup assumes all four paths exist. All 17 native test
bodies ran successfully, then cleanup failed at the first missing image.
casa-rs resolves the antenna records and writes the requested response
table without these side effects. A separate check reads both output
rows, the three subbands per antenna type and the image records,
and verifies that none of the scratch paths exist.

## The conjugatevis overwrite check compares whole seconds (#2699)

The stock `test_overwriteTrue` calls `conjugatevis` twice on
`gaincaltest2.ms` and compares modification times through `time.ctime`.
Two replacements within one second can produce identical strings.
The pinned test passed on both implementations during the paired M2
replay. A separate regression puts a marker inside the first copy and
checks that replacement removes it and conjugates every DATA sample.

## `msuvbin` omits `UVW` and phase rotation for shifted `phasecenter` when `wproject=False`

- Status: CASA defect; `casa-rs` rotates `UVW` and visibility phases to the target `phasecenter`
- Affected code: `MSUVBin::gridData` vs `MSUVBin::gridDataConv` / `inplaceSmallBW` / `inplaceLargeBW`

In CASA 6.7.6.14, `msuvbin(..., phasecenter='J2000 19h59m38.5s +40d44m01.5s', wproject=False)`
writes the requested `phasecenter` into the output `FIELD.PHASE_DIR` and `MSUVBIN`
coordinate system, yet `MSUVBin::gridData` does not call `VisBufferUtil::rotateUVW`
(which CASA's `gridDataConv` for `wproject=True` and `inplaceSmallBW`/`inplaceLargeBW`
do call), so `UVW` and visibility phases remain referenced to the input `FIELD.PHASE_DIR`
(e.g., first unflagged `ch0` `W = 82.64547715` on `refim_point.ms`, identical to unshifted
`19h59m28.5s`). `casa-rs` applies the `PhaseShiftingTvi` `UVW` and phase rotation to
`options.phasecenter` before binning (`W = 82.61477305`), matching running CASA
`phaseshift` followed by `msuvbin` (`W = 82.61477305`).

## `phaseshift` cross-frame `FIELD.PHASE_DIR` differs from casacore by `2.27e-11` rad (`GALACTIC -> J2000`) and 1 ULP (`ICRS -> J2000`)

- Status: casacore numerical defect (`GALtoJ2000` unnormalized) and `f64` rounding (`ICRS -> J2000`); `casa-rs` retains unit-vector normalization (#850, #2699)
- Affected code: `measures/Measures/MeasData.cc` (`GALtoJ2000`), `measures/Measures/MCDirection.cc` (`doConvert`), `casatasks/tests/tasks/test_task_phaseshift.py:161-166`

As documented in [Direction latitudes come from an unnormalized vector](#direction-latitudes-come-from-an-unnormalized-vector),
casacore's 10-digit `GALtoJ2000` matrix is orthogonal only to `~7e-11` and
`MCDirection::doConvert` does not renormalize the resulting vector before
`MVDirection::getLat()` takes `asin(z)`. In `test_task_phaseshift.py`
(`test_phasecenter_dict_one_out`, `GALACTIC -> J2000`), casacore returns
`Dec = -0.39519368861294` rad whereas unit-normalized `casa-rs` returns
`-0.39519368863563836` rad (`2.27e-11` rad / `~4.7 µas` difference). In
`test_phasecenter_dict_with_field_selection_overlapping` (`ICRS -> J2000`),
`casa-rs` differs in `Dec` by 1 ULP (`0.6998770207257903` vs
`0.6998770207257902`, `1.11e-16` rad / `~0.023 nas`). Because
`test_task_phaseshift.py` compares `PHASE_DIR` with strict `assertEqual` (`0`
tolerance), the unchanged tests fail. The independent replay on
`uid___A002_X1c6e54_X223-thinned.ms` compared all three fields. Both
right ascensions and the unselected field are exact. The other Galactic
latitude difference is 1.49e-11 rad and both ICRS latitude differences
are one binary64 step. FIELD_ID, TIME and FLAG agree exactly for all
15,344 Galactic and 11,536 ICRS rows. DATA and UVW normalized RMS are
1.15e-7 and 6.89e-12 for Galactic, 2.42e-11 and 1.88e-16 for ICRS
(upper bounds). See the [separate checks](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/test_r11_native_outputs.py).

## `sdpolaverage` inverts `keepflags` in `sdutil.do_mst`

- Status: CASA defect; `casa-rs` retains flagged rows (`keep_flags: true`)
- Affected code: `casatasks/private/task_sdpolaverage.py:47-51`, `casatasks/private/sdutil.py:607-609`

In CASA 6.7.6.14, `sdpolaverage` explicitly sets `"keepflags": True` in
`ext_config`, yet `sdutil.do_mst` contains:

```python
taqlstr = ''
if ext_config.get('keepflags'):
    taqlstr = "NOT (FLAG_ROW OR ALL(FLAG))"
```

That inverted condition discards rows with `FLAG_ROW=True` or all channels
flagged instead of retaining them when `keepflags` is true. `casa-rs` passes
`keep_flags: true` into `mstransform_task` so flagged rows are preserved as
intended by `task_sdpolaverage.py` (while `polarization_average` still zeros and
re-flags averaged output cells appropriately).

## `sdfixscan` `mode='model'` discards `convolve2d` and fails on disjoint per-line masks

- Status: CASA dead computation and `numpy.ma.polyfit` limitation; `casa-rs` matches `polyfit` output and handles disjoint masks (#2699)
- Affected code: `casatasks/private/task_sdfixscan.py:198-228`, `casatasks/private/task_sdfixscan.py:315-335`

In CASA 6.7.6.14's `sdfixscan(mode='model')`, `task_sdfixscan.py` validates
angular `beamsize`/`smoothsize`, runs `self.image.convolve2d(...)` and
`ia.imagecalc` (`org - conv`), and then discards `self.convimage` by calling
`self.__polynomial_fit_model(image=self.tmpmskname, ...)` directly on the
unsmoothed input image. Inside `_get_polyfit_model_array`, `numpy.ma.polyfit(x,
mdata, order)` applies `numpy.ma.mask_rows`, restricting the fit across all
perpendicular slices to scan-axis coordinates that are unmasked in every row/column;
if disjoint masks leave no globally unmasked scan-axis coordinate,
`numpy.ma.polyfit` fails.

`casa-rs` (`fix_scan` pressed-out mode) enforces the same `beamsize`/`smoothsize`
angular validation, matches CASA's `mask_rows` behavior whenever shared
unmasked scan coordinates exist, and falls back to per-line unmasked samples when
disjoint masks leave no shared scan coordinate (returning an error only if an
entire individual scan line is masked).

## `sdfixscan` `mode='fft_mask'` crashes on 2D and 3D images with non-zero thresholds

- Status: CASA defect (`TypeError`); `casa-rs` supports 2D, 3D, and 4D images (#2699)
- Affected code: `casatasks/private/task_sdfixscan.py:364-368`, `casatasks/private/task_sdfixscan.py:421-434`

In CASA 6.7.6.14's `sdfixscan(mode='fft_mask')`, `maskedpixel` is allocated with
shape `(nfile, *imshape_out)` (3D for a 2D input image, 4D for a 3D input image),
while the working temporary image is forced to 4D via `create_4d_image`. When
`tmin` or `tmax` is non-zero and any pixel exceeds the threshold, lines 423/427/432
index `maskedpixel[i][ix][iy][iaxis2][iaxis3] = pixmsk[ix][iy]` (5D indexing),
raising `TypeError` on 2D and 3D inputs.

`casa-rs` (`fix_scan` basket-weaving mode) iterates over each direction plane and
accumulates thresholded pixel restorations in `nx * ny` plane coordinates,
supporting 2D, 3D, and 4D images consistently while matching CASA's 4D numerical
results.

## `widebandpbcor` assigns uniform frequencies to non-uniform `spwlist`/`chanlist` and fails on `nterms=1` or zero-sum weights

- Status: CASA defects (`dead Tabular branch`, `ia.imageconcat` `<2` error, NaN/Inf error); `casa-rs` fixes all three (#644, #2699)
- Affected code: `casatasks/private/task_widebandpbcor.py:184-187`, `casatasks/private/task_widebandpbcor.py:353-364`, `casatasks/private/task_widebandpbcor.py:388-486`

In CASA 6.7.6.14's `widebandpbcor`:
1. `_calcTaylorFromCube` checks `csys.axiscoordinatetypes()[3] == "Spectral"`
   first; because `ia.imageconcat` still labels a combined cube's axis 3 as
   `"Spectral"`, the `elif == "Tabular"` branch is dead code. For non-uniformly
   spaced `(spwlist, chanlist)` pairs (for example `chanlist=[2, 10, 17]` on
   `refim_point.ms`), CASA assigns linear `ref + k * inc` frequencies instead of
   the true channel frequencies (treating a `1.50 GHz` beam as `1.475 GHz`,
   shifting `pb.tt0 > 0.2` mask count from `3149` to `3061`). `casa-rs` uses the
   actual LSRK channel frequencies of every `(spw, chan)` pair.
2. When `nterms=1` with a single-element `spwlist`/`chanlist` (`[0]`, `[1]`),
   CASA's `ia.imageconcat` fails because it requires at least two input images;
   `casa-rs` handles single-channel `nterms=1` beam evaluation directly.
3. When `weightlist` sums to zero (`[0.0, 0.0]`), CASA divides by zero in
   `_linfit` (`hess / normval`) and raises `ValueError: array must not contain
   infs or NaNs`; `casa-rs` validates `weightlist` upfront and refuses zero-sum
   or negative weights cleanly at `weightlist`.

## Zero-size synthesis mask pruning (#2754)

On CASA 6.7.6.14 for macOS arm64, call
`synthesismaskhandler().pruneregions("m", 0.0, [False, True, False], "out")`
on an 8 × 6 × 1 × 3 float mask. CASA logs empty region counts and the
process receives SIGSEGV (exit 139). The macOS faulting frame is
`casac::synthesismaskhandler::pruneregions` at offset 1412. With a threshold
of 2 the same input returns normally. In `SDMaskHandler::YAPruneRegions`
the zero-size path copies the image and returns before resizing either
count vector. The tool wrapper indexes both vectors for each channel.

casa-rs preserves the copy, including flagged planes, and returns empty
`N_reg` and `N_reg_pruned` arrays with `prunesize=0.0`. The test
`test_zero_size_copies_all_planes` covers this path without invoking the
unsafe CASA call in the test process.

## Single-precision drift in msuvbinner channel 19 (#2759)

Run CASA 6.7.6.14's `test_tool_msuvbinner.py::msuvbinnerTest::test_fill_1ms`
on `unittest/msuvbinner/refim_point.ms`. Line 54 expects a peak of 0.769271
to five decimal places. The highest input in channel 19 is 0.7692404389381409.
All weights are one, so no mean can exceed that input.

For the 4,984 samples in the bin that produces CASA's peak, sequential
float32 summation gives 0.7692717909812927 after division. Python's
`math.fsum` gives 0.7692399630098817. The maximum of the independently
computed bin means is 0.7692400813102722, matching casa-rs. Keep the
double-precision accumulation and the upstream assertion unchanged. Report
the failure separately and run `test_channel_19_matches_independent_weighted_means`
in the Python package with `CASA_RS_TESTDATA_ROOT` set to check every populated
bin in that channel.

## fixplanets with independent copies of MMS subtables (#2759)

On macOS arm64 with CASA 6.7.6.14, the upstream `test_task_fixplanets.py`
passes 15 of 17 tests on a fixture with materialized subtable directories.
Both failures occur on `uid___A002_X1c6e54_X223-thinned.mms`. The plain MS
passes. In this MMS, the root `FIELD` directory is a separate copy of the
first sub-MS's `FIELD` directory referenced by the table keyword.

* In `test_setDirectionWithSolRef`, `fixplanets(vis, "Titan", False,
  "SATURN 0h0m0s 0d0m0s")` writes reference 36 (SATURN) to the root copy.
  The referenced table still holds 0 (J2000), which `getfielddirmeas` reads.
* In `test_withEphemeris`, passing `Titan_55437-56293dUTC.tab` with
  `fixuvw=True` attaches `EPHEM0_Titan.tab` to the referenced table.
  The test looks for it in the root copy, where it is absent.

The task opens `vis + "/FIELD"` directly for direction writes, while
`ms.addephemeris` follows the table reference. CASA's final
`restoreSubtableAgreement` synchronizes the sub-MSs. It leaves an independent
root copy unchanged. In fresh scratch copies, linking just the root `FIELD`
to the referenced one made both observations agree in CASA. This depends
on the fixture layout. With materialized copies, casa-rs updates the sub-MSs
and synchronizes the root copy, giving 36 at both paths and the ephemeris at
both paths in the respective cases. All 17 unmodified tests pass in casa-rs.

## iterbotsink carries state across independent CLEAN runs (#2757)

In CASA 6.7.6.14, merge an execution record with `iterdone=4` and
`maxcycleiterdone=4`, then call `done()` before `endmajorcycle()`. Both
`getiterationdetails()` and the next `setupiteration()` report four cycle
iterations despite zero total iterations. A run with `fullsummary=True`
also leaves the next run with 17 summary rows when the option is omitted.
A fresh process gives seven rows.

In `grpcInteractiveClean.cc`, `closePanel` calls the shared state's
`reset`, which clears the total and interactive counters but omits
`MaxCycleIterDone` and `FullSummary`. The details record adds the stale
cycle count to the interactive counter. The next setup only assigns
`FullSummary` if supplied. casa-rs starts each run with fresh counters and
the seven-row default so results are independent of earlier jobs.

## SOURCE channel advice depends on the first epoch converted (#2752)

In CASA 6.7.6.14, run the vendored `test_tool_synthesisutils.py` on
`unittest/synthesisutils/alma_ephemobj_icrs.ms`. For `fieldid=1`,
`spwselection='2:251~652'`, `getfreqrange=True` and `freqframe='SOURCE'`,
the attached Uranus table and an external copy agree with each other.

| Frequency in Hz | Stored test reference | CASA on macOS arm64 | casa-rs |
|---|---:|---:|---:|
| Lower | 220295510184.3427 | 220295510184.34296 | 220295510184.34268 |
| Upper | 220344661518.86124 | 220344661518.86148 | 220344661518.8612 |

The assertion on line 478 requires exact equality. The native result is
one binary64 step from the stored reference at each edge. The difference
from live CASA is below 3 billionths of the 122070.3125 Hz channel width.

To isolate the shift, take the two uncorrected edges from CHAN_FREQ and
CHAN_WIDTH, interpolate RadVel at UT1, subtract the TOPO-to-GEO velocity
of a stationary observer, and apply the relativistic Doppler factor.
Use each integration's field direction as in MSUtil::getFreqRangeAndRefFreqShift.
The lower edge comes from field 1 at UTC MJD 57363.00239777777 and the
upper from field 0 at 57363.00202. In a fresh CASA process, converting
the lower-edge epoch first gives UT1 MJD 57363.00239919695 and reproduces
the native lower edge. First converting UTC MJD 57362.99424944445 instead
gives 57363.00239919711 and reproduces CASA's suite result. This is the
effect of reusing UT1−UTC across nearby epochs, also described in
`casa_core::measures::frequency`. The historical run's cache state is
unknown. Keep the per-epoch correction and the original test. A separate
paired test checks both endpoints for the attached table, external table
and named planet.

## Repeated synthesis PSF gathers accumulate stale weights (#2756)

CASA 6.7.6.14, two continuum partitions, `useweightimage=true`, peak
weights 1 and 2 at the same pixel. With an existing full weight of 1,
two calls to `gatherpsfweight()` give 4 and 7. Reopening the normalizer
and repeating gives 10 and 13. Starting at 5 gives 8, 11, 14 and 17.
PSF and sum of weights remain at 12 throughout.

`SIImageStore::resetImages` clears the weight only if the lazy
`itsWeight` pointer is already populated. The on-disk image survives
the reset and `addImages` then opens it and adds the parts. This can
change the normalized sky simply by repeating a gather. casa-rs sums
from zero on every call, reading each part's own weight flag.
`test_synthesisnormalizer.py` compares a blank destination with CASA
and independently checks replacement of a nonzero destination.

The CASA Python wrapper also leaves both store transfer calls commented
out in `getimstore` and `setimstore`. It returns a fresh handle and
reports success even for an empty input. casa-rs preserves those return
types and additionally shares the configured product paths through a
live handle. Consumers retain their own reference after producer cleanup.

## Uninitialized modular imaging state (#2752, #2756)

Two isolated calls on macOS with CASA 6.7.6.14 exited with SIGSEGV
(status 139). Both crash reports show an invalid access at address zero.

* `synthesisutils().updateimpars({"csys": {}, "imsize": [12, 12], "nchan": 7})`
  fails in `SynthesisParamsImage::updateParams`. The wrapper constructs
  a new parameter object and calls this method without loading the record
  into it. The presence of `csys` triggers reads of the object's empty
  `imshape` vector. The code also reads the polarization dimension for
  the channel count. casa-rs requires an explicit positive four-axis
  `imshape` here and uses axes 0, 1 and 3 for size and channels. The
  no-coordinate path returns the input record as in CASA.
* On the 16 by 16 blank PSF fixture in `test_synthesisnormalizer.py`,
  `setupnormalizer({"imagename": prefix})` followed immediately by
  `dividepsfbyweight()` fails in `SynthesisNormalizer::dividePSFByWeight`.
  Its first lock dereferences `itsImages` before initialization.
  Inserting `gatherpsfweight()` initializes it through
  `gatherImages` and `setupImagesOnDisk` and the same PSF then succeeds.
  casa-rs opens and validates the named products for each call.

## Synthesis image parameter checks lose a string reference frequency (#2752)

On CASA 6.7.6.14, call `synthesisutils.checkimageparams` with
`imagename="x"` and `reffreq="1.5GHz"` in the input dictionary.
The returned `reffreq` is empty. An invalid unit string raises an error
and the equivalent record `{"value": 1.5, "unit": "GHz"}` survives
unchanged. In `SynthesisParamsImage::fromRecord`, the string goes into
the quantity `refFreq`. In `toRecord`, the string branch instead reads
the separate `reffreq` member. This loses the chosen reference when the
caller reuses a verified record. casa-rs validates and retains the supplied
string. See `test_reference_frequency_survives` in
`test_synthesis_params.py`.

## Synthesis partitions can omit rows or assign unrelated frequencies (#2752)

Three reproductions with CASA 6.7.6.14 are covered in
`test_synthesis_partitions.py`.

* For `cubeimagepartition`, a field named `x` with seven channels and
  `freqstart="10GHz"` split three ways yields two channels per part
  starting at 1.0, 1.2 and 1.2 GHz. `SynthesisUtilMethods::cubeImagePartition`
  calls this special-case code for two datasets. It uses integer division
  and chooses between literal frequencies by casting the part index to
  Bool. casa-rs requires a grid, shifts the origin of each part, and
  distributes remainders as in CASA's `cubeDataImagePartition`. Seven
  channels split three ways therefore give 3, 2 and 2.
* Select field 1 of `unittest/vishead/ngc5921.ms` and request three
  continuum partitions. CASA's `continuumDataPartition` gets the selected
  row numbers, then replaces them with offsets in the selection. Applied
  sequentially after selecting the field, the ranges return 1765, 1765
  and 1762 rows. Applied simultaneously with the field as returned in
  each dictionary, `ms.msselect` returns 0, 0 and 783 rows. The first
  matching physical row is 4510 (one-based). casa-rs bounds each range
  by the selected physical rows and retains any original TaQL predicate.
* On the same MS, select field 0 and `0:2~4`, and split 1412.65 to
  1414.2 MHz (LSRK) three ways. `mergeSpwSel` clamps the two ends
  independently, yielding `0:2~4`, `0:21~4`, `0:42~4`. It also drops
  channel strides. An empty SPW expression from `checkselectionparams`
  gives no channels even where `*` matches. casa-rs retains strides,
  uses `-1` for empty intersections and treats an unspecified SPW as all
  windows. Input channels straddling an interval boundary can contribute
  to both adjacent image partitions.

## Modular restoration depends on coordinate units and signed flux (#2755)

In CASA 6.7.6.14, use a 16 × 16 image with one arcminute cells, a
circular three arcminute restoring beam, PSF exp(−r²/5) in pixel units
and a unit component at (5, 8). Subtract the residual after restore.

* With direction axes expressed in radians the neighbor at (5, 9) is
  0.73486722. Expressing the same grid in arcminutes gives zero. The
  reported maximum PSF sidelobe changes from 0.15769669 to 0.81873077.
  In StokesImageUtil.cc, Convolve converts the beam to radians while
  MakeGaussianPSF reads the coordinate increments in their stored units.
  casa-rs converts both to radians for restoration and uses first-axis
  pixels for solver beam widths. Both grids give 0.73486727 at the
  neighbor, consistent with exp(−4 ln(2)/9), and a sidelobe of 0.15769669.
* On the radian grid add a −1 component at (11, 8). Both restored
  components disappear. SIImageStore::isModelEmpty tests whether the
  absolute net flux is below 1e−8. This discards spatial information.
  casa-rs convolves both components, giving +0.99998474 and −0.99998474
  at their centers after subtracting the residual, including the small
  contribution from the other component.

See test_physical_beam in test_synthesisdeconvolver.py for the independent
full-plane Gaussian comparison.

## Missing nsigma can change the initial CLEAN mask (#2755)

The 16 × 16 Clark case in test_synthesisdeconvolver.py with no existing
mask and no nsigma field intermittently returned a mask sum of 0 instead
of 256 with CASA 6.7.6.14. The failed run logged Chauvenet noise
estimation followed by initialization from an existing empty mask.
SynthesisParamsDeconv declares a Float nsigma without an initializer.
Its setDefaults omits it, and fromRecord assigns it only if present.
SynthesisDeconvolver copies that value and calls calcRobustRMS when
positive. This path can create the empty mask before setupMask runs.
casa-rs defaults to zero. The paired test specifies zero explicitly so
both implementations start without noise estimation.

## `synthesisimager.setimage` aborts during validation (#2751)

With the CASA 6.7.6.14 Linux x86-64 wheel and Python 3.12.14, select
`unittest/vishead/ngc5921.ms` using `synthesisimager.setdata` with
`field="0"`, `spw="0:3~6"` and `readonly=True`. Use the first row of
`FIELD/PHASE_DIR` as a J2000 direction in radians. In an isolated process,
call `setimage` with a fresh image name, `nx=ny=32`, 10 arcsecond cells,
that phase centre, `stokes="I"` and `nchan=-1`. The process aborts with
`free(): invalid pointer` (SIGABRT, exit 134). Switching the selection
to `selectdata` does not prevent the abort.

In upstream revision `9c42dc103`, the parameter-based
`SynthesisImager::defineImage` in `SynthesisImager.cc` appends the
result of `impars.verify()` to an error string. The zero-argument
`SynthesisParamsImage::verify() const` in `SynthesisUtilMethods.cc`
declares a string result and calls `verify(False)` without returning
it. This is undefined behaviour. In the wheel, the call to delete
at the end of this wrapper has its return address at the start of
`SynthesisParamsDeconv::verify`. That symbol in the abort trace does
not indicate a failure in deconvolution.

The record form `defineimage` calls the boolean overload directly
via `fromRecord`. With either selection API, a one-plane standard MFS
grid and natural weights, CASA writes a PSF with peak 200928.15625
and a weight sum of 200928. On macOS ARM64 (CASA 6.7.6.14 `CASA.app`),
the same `setimage` call traps with `SIGTRAP` (`rc = -5`) at the
missing return. `casa-rs` routes both `setdata`/`selectdata` and
`setimage`/`defineimage` through the shared validation and
coordinate-compilation pipeline, succeeding on valid inputs and raising
`RuntimeError` safely on invalid inputs without leaving partial products
(#2751, #2791).

## `synthesisimager.tuneselectdata`, `estimatememory`, and `setdata(freqbeg)` defects (#2791)

With CASA 6.7.6.14 (`CASA.app` ARM64 Python 3.12):

- Calling `synthesisimager().tuneselectdata()` before `selectdata`/`setdata`
  terminates with `SIGSEGV` (`rc = -11`): the constructor creates a
  `SynthesisImagerVi2` whose `vi_p` is null, bypassing `if (!itsImager)` in
  `synthesisimager_cmpt.cc` and immediately dereferencing
  `vi_p->originChunks()` in `SynthesisImagerVi2::tuneSelectData`.
- Calling `si = synthesisimager(); si.done(); si.estimatememory()` terminates
  with `SIGSEGV` (`rc = -11`): `done()` nulls `itsLog` and `itsImager`, and
  `estimatememory()` dereferences `*itsLog` before checking `if (!itsImager)`.
- Calling `si.setdata(..., freqbeg="1412.8MHz", freqend="1413.2MHz", freqframe="LSRK")`
  followed by `defineimage` leaves `channelSelections_p` empty because
  `SynthesisImagerVi2::selectData` skips `andChanSelection` whenever
  `selpars.freqbeg` is non-empty; `buildCoordinateSystem` then emits a corrupt
  spectral coordinate (`crval = 4.99999999999995e13`, `cdelt = -1.00000000000001e14`).
- `si.estimatememory()` ignores `usedoubleprec` before gridding (charging
  8 bytes/pixel for both FT and IFT), ignores weighting density grids
  completely, adds a fixed `2000` KiB placeholder per `SIImageStore`, and
  clamps uninitialized `facets` / `chanchunks` sub-mapper shapes to `1`
  kilopixel (`4 * 2022 = 8088` KiB for both 2x2 facets and 4 channel chunks).

`casa-rs` raises `RuntimeError` cleanly on invalid call order, resolves
`freqbeg`/`freqend`/`freqframe` channel intersections during selection, and
computes `estimatememory()` in KiB directly from the compiled native imaging
plan (#2791).

## Releasing a synthesisimager store handle aborts CASA (#2751, #2753)

With CASA 6.7.6.14 on macOS, select field 0 and channels 3–6 of
`unittest/vishead/ngc5921.ms`, define a 32 × 32 Stokes I continuum
image with 10 arcsecond cells and natural weighting, then call
`makepsf`, `unlockimages` and `handle = si.getimstore()`. Set up a
normalizer at the same prefix. Its `setimstore(handle)` returns True.
Calling `handle.done()` while the producer is alive aborts the process
with SIGABRT (134). The macOS crash report shows the allocator's
“pointer being freed was not allocated” diagnostic immediately above
`casac::synthesisimstore::done()`.

The wrapper in `synthesisimager_cmpt.cc` passes the address of the
managed image store into a new wrapper. The pointer constructor in
`synthesisimstore_cmpt.cc` sets `containsimage=true`, and `done()`
then calls delete on this borrowed pointer. The normalizer's transfer
code is commented out. casa-rs shares the store through an Arc and
releases only the current reference. The lifetime test in
`test_synthesisimager.py` uses the normalizer after releasing both the
producer and its handle. For live CASA comparisons open the normalizer
by prefix and avoid the unsafe handle.

## Two skipped msuvbinflag tests cannot reach the task (#2759)

CASA 6.7.6.14 unconditionally skips `test_regionalMean_method` and
`test_gradient_method` in `casatasks/tests/tasks/test_task_msuvbinflag.py`.
The fixture is `measurementset/evla/evla_15A-397_spw1_7_scan_4_6.ms`.
For diagnosis only, run each class's `setUp()` in a fresh directory and
invoke `inspect.unwrap(getattr(type(case), name))(case)`, followed by
`tearDown()`. Both implementations stop at the first `flagdata` call
because the fixture defines `gridms` and never defines `ms`.

As a control, assigning `case.ms = case.gridms` gives 355,624 flagged
samples before flagging in both CASA and casa-rs. The tests expect 16,671
and 14,324 respectively. Neither reaches the requested operation.
The two methods are absent from the pinned public task choices. Keep
the original skips visible and count only the two radial methods as
executed task checks. This is a test defect, with no science-code change.

## Standard GridFT loses boundary taps in the PSF (#2751)

Run `test_synthesisimager.py::test_density_exchange` with CASA 6.7.6.14,
`unittest/vishead/ngc5921.ms`, field 0, SPW 0 channels 3–6, uniform
weighting, 32 × 32 Stokes I pixels at 120 arcsec. CASA gives a sum of
weights of 133.74397278 and casa-rs gives 133.74790955. The raw PSFs
differ by 0.00112475 normalized RMS. Reading the other implementation's
density grid reproduces each implementation's direct PSF exactly.

In the inspected CASA 6.7.5.18 source, `TransformMachines2/GridFT.cc`
uses `FTMachine::findGridSector`. Its final sector ends one cell before
the end of the one-based grid. The Fortran `sectggridd` in `fgridft.f`
clips taps to those sectors and accumulates only the retained taps in
the weight. Even a fully fitting kernel can lose taps in the final row
or column. Experimentally applying that crop and weight adjustment in
the Rust CPU gridder reduced the PSF difference to 7.44e-7. At 10 arcsec
both builds gave 1.71e-6.

Keep all valid taps for the standard gridder to preserve the full
support used during prediction. The approved exception bounds only
the 120 arcsec uniform PSF in this fixture at 0.00113. The sum of
weights and other PSFs retain the 0.001 limit. Uniform exchange requires exact agreement in both directions.
For Briggs the native calculation uses a double-precision factor.
Reading the CASA Float factor changes its PSF by 4.20e-7 normalized
RMS for continuum and 1.27e-6 for the 10 arcsec four-channel cube,
bounded at 1e-6 and 2e-6 respectively.

## SDINT multiscale CLEAN reports iterations from another channel (#2750)

In CASA 6.7.6.14, run the copied SDINT single-pointing interferometer
cube test on `papersky_standard.ms` with scales 0, 12, 20, 40, 60, 80,
100 pixels and 50 iterations per minor cycle. Channels 0 and 1 each
clean 50 components. Channel 2 encounters a negative peak of the PSF
convolved twice with a scale. Its model flux stays zero and its peak
residual stays 1.00398, yet the log advances from 100 to 150 iterations.

In `MatrixCleaner::clean`, the negative-peak return precedes the reset
of `itsIteration`. `SDAlgorithmMSClean::takeOneStep` unconditionally
reads `numberIterations()` after this return. The previous channel's
count therefore survives even though no component was fitted.

casa-rs stops the affected plane with zero iterations, keeps its model
and residual unchanged and continues the other planes. The regression
`negative_scale_peak_stops_only_the_current_plane` checks a failing
plane between two cleanable ones. The approved difference concerns the
iteration count for this early return only.

## SDINT cannot extract Stokes I from an absolute input path (#2750)

In CASA 6.7.6.14, repeat the Stokes I call from
`test_sdint_full_pol` with the absolute path to `JCMTsubre.image`
as `sdimage`. This input contains four Stokes planes. The image opens,
but `SDINT_helper.regridimage` fails in `ia.subimage` before it can
regrid Stokes I. The same call with a local basename succeeds and reports
311 iterations and nine major cycles on the Mac mini.

The helper forms the temporary output by concatenating `tmp_`, its
temporary tag, an underscore and the entire input path. The embedded
slashes cause a lookup under a nonexistent directory such as
`tmp_355541_/Users/...`. casa-rs takes a Stokes I subimage view before
direction regridding. It needs no temporary output name and accepts
absolute input paths.

## SDINT leaves a deconvolver active after a grid error (#2750)

In CASA 6.7.6.14, run the two-channel `papersky_standard.ms` call from
`test_sd_channel_mismatch` with the three-channel SD inputs and `niter=0`.
Catch the frequency-axis error. In the same interpreter, run the valid
`papersky_mosaic.ms` call from `test_mosaic_pb_boundary`. CASA returned an
empty dictionary without running CLEAN, even with distinct image names.
The mosaic alone returned 100 iterations and three major cycles.

`task_sdintimaging.py` initializes iteration control in
`setup_deconvolver` before the SD grid check. The exception bypasses
`deconvolvertool.deleteTools()`. The finally block deletes only the
interferometer imager. Tracing the deconvolver confirmed no cleanup
before the exception reached the caller. Calling its missing
`deleteTools()` once after catching the exception restored the
100-iteration, three-major-cycle result in the same interpreter.

The comparison runs the invalid CASA call in a fresh process and
requires the frequency-axis diagnostic. Both casa-rs calls stay in
the same process. Native grid validation rejects the incompatible
cube before publishing products and permits the next valid run.

## W49A concat keeps only the first SYSPOWER and CALDEVICE tables (#177)

Run the four `statwt(datacolumn="data")` calls and `concat` from the
[W49A guide replay](tutorial-parity/w49a.md) with CASA 6.7.6.14. The task
orders the inputs by observing time (B, A, D, C), copies B, then calls
`ms.concatenate` for each donor. The C++ `MSConcat` path merges WEATHER
and SYSCAL. It has no corresponding merge for SYSPOWER or CALDEVICE.

| Table | B | A | D | C | CASA output |
| --- | ---: | ---: | ---: | ---: | ---: |
| SYSPOWER | 290600 | 290600 | 290656 | 290653 | 290600 |
| CALDEVICE | 27 | 27 | 27 | 27 | 27 |
| WEATHER | 180 | 180 | 179 | 180 | 719 |
| FLAG_CMD | 1074 | 1244 | 866 | 897 | 1074 |
| ASDM_RECEIVER | 16 | 16 | 16 | 16 | 16 |

The CASA output contains visibility rows from all four observations.
Dropping the donor measurements leaves incomplete calibration provenance.
For these tables the native comparison uses each original input as the
reference, with antenna and spectral-window IDs translated to output rows.
The output retains the original negative wildcard ID for weather records.
An ID with no valid mapping must prevent publication.

Raw ASDM tables require relational merging. Each W49A input contains
16 `ASDM_RECEIVER` rows (and an empty `ASDM_CALATMOSPHERE` table). CASA
`concat` (`MSConcat`) copies only the first input's `ASDM_*` subtables and
discards donor `ASDM_*` rows (retaining only B's 16 `ASDM_RECEIVER` rows).
`casa-rs` merges all supported `ASDM_*` subtables into a single consistent
set of conventional `ASDM_*` tables, remapping colliding local tags and
integer IDs across scalar and array references, deduplicating genuinely
shared entities, and recording row-level provenance in
`CASA_RS_ASDM_PROVENANCE` (version 2) and `CASA_RS_ASDM_PROVENANCE_ROWS`
([#2765](https://github.com/bglenden/casa-rs/issues/2765),
[Relational ASDM metadata merging](measurement-set/asdm-merge.md)). On
W49A, all 64 `ASDM_RECEIVER` rows survive with distinct remapped
`receiverId` (`0..3`) and unbacked `spectralWindowId`
(`SpectralWindow_0..63`) values.

### Donor loss in the upstream concat fixtures (#2782)

The same missing merge occurs in the [CASA 6.7.6.14 concat
tests](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-ms-tests/6.7.6.14/test_task_concat.py).
Case 18 concatenates three Neptune inputs with a joint ephemeris. Case 19
combines `X1127a.smaller.ms` and `Xd21.smaller.ms` with different processors.

| Case | Table | Input total | CASA | casa-rs |
| --- | --- | ---: | ---: | ---: |
| 18 | FLAG_CMD | 14,743 | 5,830 | 14,743 |
| 19 | CALDEVICE | 50,757 | 26,928 | 50,757 |
| 19 | FLAG_CMD | 8,153 | 4,482 | 8,153 |

The [independent comparison](https://github.com/bglenden/casa-rs/blob/main/tools/casa-compat/test_concat_outputs.py)
uses the inputs as the row-count reference for these tables. Both readers
agree on all 6,895,680 visibility samples and their flags across the two
outputs. On case 18, CASA keeps only the first input's 8 raw ASDM tables,
whereas `casa-rs` merges all three inputs' ASDM tables into a single
consistent conventional set with v2 row-level provenance (#2765). Neither
case requires discarding donor metadata to reproduce CASA's visibility data.

## R1.1 numerical differences accepted for two imaging fixtures

These are rounding and selection effects. Neither establishes a CASA defect.

- [Wave 4 large mosaic](https://github.com/bglenden/casa-rs/blob/main/suites/perf/imager/evidence/issue791-mosaics.md)
  (#791). At (1735, 1634) in 32 channels CASA masks a beam of 0.199999950
  and casa-rs retains 0.200000121. Both apply the 0.2 cutoff to their own
  weights. Preserve that rule and the strict mismatch counts.
- [VLA self-calibration](tutorial-parity/vla-self-calibration.md) (#176).
  In option 2 the independent residuals select (802, 521) and (801, 522)
  respectively at component 419. The scores differ by about four parts
  per million. Keep the native selection and report the four affected
  products and one spectral-index mask pixel. Both solvers agree on the
  shared checkpoint.

## Clark residual position on 3C286 (#164)

On the [250-square dirty images](tutorial-parity/alma-3c286.md) from the
calibrated Band 6 archive, run one iteration of Clark Stokes deconvolution
with gain 0.1. CASA 6.7.6.14 and casa-rs put the 0.03745015 Jy Stokes I
component at (125, 125). Recover the subtracted kernel by dividing the
change in residual by this flux. CASA's kernel peaks at (124, 124).
Over the central 170-square region it matches the saved PSF shifted by
(−1, −1) within 3.71e-7 absolute. Native subtraction matches the
unshifted PSF within 3.19e-7. At the component, CASA subtracts 0.784548
times its flux, leaving 0.345120 Jy/beam. The unit PSF peak implies
0.337051 Jy/beam, which casa-rs returns.

In CASA, `SDAlgorithmClarkClean2` passes a `LatConvEquation` to
`ClarkCleanLatModel::solve`. The residual refresh calls
`LatticeConvolver::linear`. The casacore linear convolution grid has
model width plus half the PSF width, giving 375 here. Native
`LinearRefresh` keeps the PSF peak at the selected component, as
required for a centered point source.

Repeat with fresh CASA dirty images, centering the circle at half the
image width on each axis. For 246 pixels (369 padded), both components
are at (123, 123) and the recovered CASA kernel peaks at (122, 122).
For 248 pixels (372 padded), both kernels and components agree at
(124, 124). The shift tracks odd padded widths in these controls.

The error feeds back into CLEAN. On the 250-square grid the second
component is already too bright. By the fourth, CASA selects a different
pixel. After five major cycles the restored Stokes Q planes differ by
0.04188 normalized RMS. The owner approved a 248-square comparison for
the remaining #164 self-calibration steps on 2026-12-14. Keep the
250-square failure visible and honor the requested image size in
production. The control does not establish a general rule for odd grids.

## Listobs scan mean exposure on G192 (#179)

For scan 6 of [G192-BP.ms](tutorial-parity/vla-bandpass-slope.md),
CASA 6.7.6.14 returns 5.999983120468836 s in
`scan_6/0/IntegrationTime`. Among 704,865 rows there are 1,223
three-second exposures and 703,642 six-second exposures. Their mean
is 5.994794747930455 s, the value reported by casa-rs.

`MSSummary` reads `meanExposureTime` from `MSMetaData`. The latter
splits 1,769,355 rows into chunks of 1,769 rows and computes a mean
for each subscan within each chunk. After the first chunk, it merges
the next mean as if it represented a single row. With N the updated
cumulative row count, replaying `((N-1)*old_mean + chunk_mean)/N`
on the original scan rows reproduces CASA exactly. Changing the chunk
width to 1,770 gives 5.999982535892553 s. Keep the row-weighted mean
so partitioning cannot change the reported exposure.

To reproduce the check, select `SCAN_NUMBER == 6` in the original
MAIN table and sum `EXPOSURE` in seconds. The independent calculation is
`(1223 * 3 + 703642 * 6) / 704865`. To reproduce CASA's result, split
the full table **before** selecting scan 6, skip empty selections and
initialize the mean from the first nonempty chunk. For a chunk with
`k` matching rows, the correct update is
`((N-k)*old_mean + k*chunk_mean)/N`. This affects the reported scan
mean by 5.188 ms. It does not change the stored exposures. The owner
accepted this specific #179 difference on 2026-12-14.

## Noninteractive tclean stops at nmajor without saving the model (#164)

On the [3C286 second phase replay](tutorial-parity/alma-3c286.md),
CASA 6.7.6.14 with `nmajor=2`, `niter=1000`, `cycleniter=10`,
`interactive=False` and `savemodel='modelcolumn'` reports three major
cycles including the initial residual and 40 iterations. The image
model is nonzero, yet a full read of the 4,374,720-row MS finds zero
nonzero MODEL_DATA entries. The subsequent amplitude and phase solve
returns without creating the requested table.

In `imagerhelpers/imager_base.py`, the major cycle gets its
`lastcycle` flag from `cleanComplete(lastcyclecheck=True)`. The
Python major-count limit is a separate convergence test. The final
prediction in `task_tclean.py` covers interactive, auto-multithresh
and positive nsigma runs, leaving this limit uncovered. This finding
concerns the explicit noninteractive cap used to replay the guide.

Rerun CASA on the same prefix with `niter=0`, `calcres=False`,
`calcpsf=False`, `restoration=False` and `savemodel='modelcolumn'`.
This predicts 97,231,680 nonzero entries without further cleaning.
casa-rs writes the requested model on the capped run itself. Keeping
it allows the next solve to use the actual CLEAN components. The
recovered CASA solve agrees on every flag and has complex gain
normalized RMS difference 3.31e-6 or less.

## IRAS16293 scan exposure and field-order-dependent applycal (#162)

On [IRAS16293 Band 9](tutorial-parity/alma-iras16293.md), 229 of
2,132 structured listobs entries differ, all IntegrationTime. The
[G192 chunk weighting defect](#listobs-scan-mean-exposure-on-g192-179)
reproduces all differences within 1.43e-14 s with 52-row chunks.
For scan 74 field 1, CASA 6.7.6.14 reports 28.81588128773503 s on
200 rows. Changing the chunk size to 53 gives 28.947073007603745 s.
The native value is 28.06272 s. All native means match direct row
averages within 1.64e-13 s. Only scans 74, 88 and 102 differ by
more than 1 ns between providers.

After the guide's second phase solve and combined scan/field amplitude
solve, apply the amplitude table alone to fresh copies of the averaged
MS with the original flags restored. Count flagged samples on field 4
of scan 38. CASA reports 3,010 for field selection `4`, 4,644 for
`0,4` and 5,620 for `3,4`. The previous field changes the result.
Using either provider's gain table reproduces the same 7,830 extra
flags across fields 4–6. The second phase table alone agrees exactly.

In `synthesis/CalTables/CTTimeInterp1.cc`, `findTimeRegistration`
maps times before the first solution to index zero with `exact=true`.
A time between the first two solutions also uses index zero, with
`exact=false`. When processing field 3 then field 4 of this scan,
time goes backwards from 160.800 to −84.576 seconds relative to
4,841,284,800 MJD seconds. This crosses the first solution time for
all four windows. The index stays zero. In `interpolate`, the
unchanged-index branch returns early for an exact query even when
the previous result was interpolated. The previous two-solution flag
union and gain then survive instead of the first solution alone.

casa-rs evaluates the endpoint for the requested timestamp. Keep this
behavior so field selection does not affect calibration. As an oracle
control, restore the original flags, then apply both tables in two CASA
calls selecting `0,1,2,3` and `4,5,6`. The split resets interpolation
state before field 4. All flags now match the single native call,
and corrected data agree within 8.07e-7 normalized RMS.

## IRAS16293 replay of the cube density frame mismatch (#162)

The [Band 9 H13CN comparison](tutorial-parity/alma-iras16293.md)
isolates the #712 and #818 coordinate mismatch on a seven-field mosaic.
After fixing native handling of partial flags, the same calibrated MS
gives PSF error 0.004878 and restored image error 0.01825 with
briggsbwtaper. A diagnostic build using GridFT rotation for accumulation
and stored UVW for lookup reduces these to 1.12e-7 and 1.39e-6.
CASA and that control both perform 3,773 iterations. Native imaging
retains one coordinate frame for density and lookup because each
visibility should be weighted using the cell it contributed to.

The [eight 950-channel half-windows](tutorial-parity/alma-iras16293.md#half-window-uvw-controls)
confirm the same defect in CASA 6.7.6.14. CASA accumulates density
after rotating baselines to field 3 but looks up weights using the
original MS coordinates. These positions can fall in different cells.
With consistent coordinates, native FITS crops differ from CASA by
0.01332–0.01873 normalized RMS. Replaying only the mixed frames
reproduces CASA's iteration and major-cycle counts in every window
and brings every FITS error below 1.25e-6.

For R1.1 the owner approved retaining consistent UVW coordinates for
H13CN and all eight half-windows. The exception covers differences
attributable to the frame mismatch. The 514 primary-beam validity
differences and one additional 0b residual outlier that remain in the
control are outside the guide crops. The owner separately accepted
these specific boundary differences for R1.1. All 514 validity
differences are within 3.46e-7 of the 0.2 cutoff. Both masks mark
the additional pixel valid at a CASA PB of 0.20000002.

## Upstream imcontsub test fails to stage images under shell-sensitive paths (#644)

The CASA 6.7.6.14 Python test `test_task_imcontsub.py` line 74 passes
an unquoted input path to `os.system` for `cp -RH`. On a Mac volume
whose name contains spaces and parentheses, the shell reports a syntax
error at the opening parenthesis. The test then requests a missing
`g192_a2.image`. Four CASA cases and two casa-rs cases failed. Negative
tests can appear to pass when the input is missing.

Running the unchanged suite with `--out` under a shell-safe home
directory stages the same data successfully. All ten cases pass on
each implementation. This is a fixture setup defect in the upstream
test. No task behavior or test assertions were changed.

## Unquoted fixture paths in the upstream fixplanets test (#2759)

In CASA 6.7.6.14, lines 112 and 333 of `test_task_fixplanets.py`
pass the paths of the MMS and `titan.eml` to unquoted
`cp` commands. On a Mac volume with spaces and parentheses in its name,
the shell rejected the commands. With shared MMS subtables preserved,
nine cases failed on CASA and eleven on casa-rs. A symbolic link to the
volume did not help because `ctsys.resolve` returned the physical path.

The shared test runner stages data and runs the tests in the system
temporary directory when the report directory resolves to a shell-sensitive
path. It also [preserves shared MMS subtables](#fixplanets-with-independent-copies-of-mms-subtables-2759)
within the scratch copy. On the same volume, all 17 original cases then
passed on both implementations, including the two FIELD cases.

## Python callibrary shares omitted mapping lists across records (#2774)

With CASA 6.7.6.14, create a `callibrary`, call `add("a.cal")` and
append `9` to `cld["a.cal"]["0"]["spwmap"]`. Calling `add("b.cal")`
on a **new** library now gives the second record an unexpected `[9]`.
The same two-call experiment with `parsetorec` reproduces the leak.
The scalar-table path stores the function's default list directly in
the live record. Editing one calibration can therefore alter the
spectral-window mapping of an unrelated calibration.

casa-rs keeps the displayed `[]` defaults and gives each record fresh
omitted obsmap, fldmap, spwmap and antmap lists. Explicitly supplied
lists remain live. The isolation and aliasing cases are covered by
`test_task_defaults.py` and the paired `callibrary_helper_oracle.py`
checks signature and file interoperability.

## Repeated test names hide earlier CASA cases (#2699, #644)

In the pinned CASA 6.7.6.14 Python tests, a later method or class with
the same name replaces its predecessor when Python imports the module.
Even an unfiltered pytest run only sees the final definition. This
affects discovery on both CASA and casa-rs.

- [imrebin](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-image-tests/6.7.6.14/test_task_imrebin.py)
  defines `test_crop` at lines 307 and 520 and `test_box` at lines 367 and
  550. The first pair uses the generated 10×10×10 `gen.im`. The crop
  test compares the two output shapes for factors [3, 3]. The box test
  averages the first two samples on each spatial axis in box
  `0,0,2,2` with factors [2, 2]. The four values 1, 1, 2 and 2 average
  to 1.5 in every plane. The later tests check shapes on other images.
  The 21 distinct names omit both earlier bodies.
- [statwt](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-calibration-tests/6.7.6.14/test_task_statwt.py)
  defines `test_sliding_window_timebin_int` at lines 704 and 777.
  The first body constructs a list without calling statwt or asserting
  a result. The second runs both five- and six-integration windows
  against reference data. There are 23 distinct names.
- [setjy](https://github.com/bglenden/casa-rs/blob/main/resources/casa-compat/upstream-calibration-tests/6.7.6.14/test_task_setjy.py)
  redefines `test_inputs`, `test_conesearch` and `test_fluxscaleStandard`,
  replacing four earlier methods. The first input tests read the old
  exception `.message` attribute and require a truthy listmodels result.
  The later tests use `str(exc)` and check that listing completes.
  The cone-search and fluxscale assertions recur in the later classes.
  There are 32 distinct names.

To reproduce, compare the method definitions above with the case IDs in
each suite's JUnit XML. Keep the upstream files intact. Report any
separate exercise of the earlier bodies outside the collected totals.
The counts describe the source definitions and do not imply that the
hidden cases passed.

## Rotation measure fit statistics can depend on the previous spectrum

On Linux, CASA 6.7.6.14 `rmfit` and `imagepol.rotationmeasure` use
`ImagePolarimetry::_rmPrimaryFit` and `_rmLsqFit`. The
[paired test](https://github.com/bglenden/casa-rs/blob/main/frontends/casars-python/python/tests/test_rmfit.py)
builds a 20 × 20 IQUV image with 20 channels from 1.115 to 1.685 GHz.
It sets Q and U to the cosine and sine of twice the position angle.
The intrinsic angle is 22.5 degrees. The rotation measures span −440
to +440 rad/m² in 20 equal steps, with `rmmax=500` and `sigma=0.01`.

Reversing the first spatial axis and matching the resulting pixels
changed 80 of the 400 CASA reduced chi-squares. At −301.05263 rad/m²
the same spectrum gave 0.0028733935 and zero. Both fits recovered
−301.05261 rad/m². The masks and the signed turn counts agreed.
On this noiseless input the statistic should be very close to zero.

CASA creates one `LinearFitSVD<Float>` and reuses it across candidate
turn counts and pixels. In `LinearFit::fitIt` the last solution becomes
the initial polynomial of the next fit. `GenericL2Fit::buildMatrix`
subtracts that polynomial, then `LSQFit::makeNorm` multiplies the residual
and weight in Float before storing their product in Double. Subtraction
of two nearly equal sums in the chi-square calculation magnifies the
rounding. Replaying these operations with CASA angle and amplitude
images reproduced the returned rotation measures and signed turns
exactly. The normalized RMS difference in reduced chi-square was
5.76 × 10⁻⁸. Resetting the initial polynomial between pixels raised it
to 0.305.

The native task and tool fit each spectrum independently. They retain
CASA's Float wavelength grid, angle errors, signed endpoint turns and
rank test. They accumulate the fit and evaluate the weighted residuals
directly in double precision. Reversing pixel order left all six
products unchanged. An independent NumPy least-squares fit on the same
grid gave reduced chi-squares no larger than 5.37 × 10⁻⁹ and differed
from the stored native values by at most 3.58 × 10⁻¹⁶. Retain the
order-independent result. The original eleven task tests are unchanged.

### Masked turn counts

In the same image, lower Q and U to 10⁻⁵ in all but the two endpoint
channels, retaining only one endpoint in the first column. With
`maxpaerr=3` degrees that column cannot be fitted. In
`_findRotationMeasure` the output scalars are reset except for
`nTurns`. The caller writes the previous fit's turn count into the
rejected pixel. With `rmfg=200` and `rmmax=300` this left the value 2
under 19 of the 20 false mask bits. Both readers agreed on all 380
valid pixels' turns and every mask bit. Native rejected pixels store
zero for every product, as the CASA source comment specifies.

### R1.1 rotation measure decision

On 2026-12-15 the owner approved fitting each spectrum independently
and clearing rejected turn counts. A pixel's fit statistic changing
with the order of unrelated spectra and a masked pixel inheriting a
previous fit's output are correctness defects. Keep the independent
weighted fit and the unchanged upstream comparisons in #2699.

## simanalyze nondeterministic glob skymodel selection during simalma (#2773)

In upstream CASA `casatasks/src/private/task_simanalyze.py` (`lines 217,
244–257`), automatic skymodel discovery strips only `".ms"` from the MS file
name (`skymodel_searchstring = tmpstring.replace(".ms", "")`) without stripping
`".noisy"`, and initializes `skymodel_index = 0` over unsorted
`glob.glob(fileroot + "/" + project + "*.skymodel")` results. On multi-array
`simalma` runs with thermal noise (`pwv > 0`, e.g., the M51 `sim_alma_simalma`
tutorial), both `m51.aca.cycle12.noisy.ms`, `m51.alma.cycle12.3.noisy.ms`, and
`m51.concat.ms` fail to match any `*.skymodel` filename and fall back to
`skymodels[0]` in OS `readdir` order. When filesystem directory iteration
places `m51.aca.tp.skymodel` first, CASA's interferometric `simanalyze` step
overwrites `m51.aca.tp.skymodel.flat.regrid` and
`m51.aca.tp.skymodel.flat.regrid.conv` (already produced during the TP analysis
step) with the interferometric cell size (`-4.848e-7` rad ≈ `0.1"` instead of
the TP cell `-9.512e-6` rad ≈ `1.96"`). Comparing CASA's overwritten
`m51.aca.tp.skymodel.flat.regrid` against `casa-rs`'s interferometric
`m51.aca.cycle12.skymodel.flat.regrid` measured NRMS = `1.87 × 10⁻¹¹`.

`casa-rs` (`casa-simulation::simanalyze::plan`) strips `".noisy"` after the
visibility suffix when matching MS names to skymodels and sorts non-TP
skymodels ahead of `*.tp.skymodel` when imaging interferometric MS inputs
(including `*.concat.ms`), keeping deterministic array skymodel pairing and
preserving the TP `.regrid{.conv}` analysis products.

## Briggs density grid single-precision summation drift on oversampled arrays (#2778)

In upstream CASA `casatools/src/code/msvis/MSVis/VisImagingWeight.h` (`line
165`) and `VisImagingWeight.cc` (`lines 334, 417, 427, 455`),
`VisImagingWeight` allocates and accumulates the Briggs UV weight density grid
`a_gwt_p` in single-precision `Matrix<Float>` (`f32`). On strongly oversampled
compact interferometric arrays — such as the W49A 0.05″ replay (`imsize=1280`,
`weighting='briggs'`, `robust=0`; see
[W49A precision analysis](tutorial-parity/w49a.md#precision-of-the-briggs-density)),
where D-configuration oversamples the synthesized beam by ~150× and millions of
visibilities fall into the central few UV cells — sequential `f32` accumulation
loses low-order bits and drifts monotonically as compactness increases (`A`:
`2.17e-5`, `B`: `3.49e-4`, `C`: `1.85e-3`, `D`: `6.60e-3` relative `sumwt`
difference between single- and double-precision accumulation, matching the
measured CASA vs `casa-rs` `sumwt` errors of `2.18e-5`, `3.48e-4`, `1.85e-3`,
and `6.60e-3`).

The same mechanism dominates the VLA D-configuration S-band 3C75 polarization
replay (`imsize=480`, `cell='3.4arcsec'`, `weighting='briggs'`, `robust=0.5`,
`stokes='IQUV'`, `deconvolver='mtmfs'`, `nterms=2`, `4,512,456` rows; see
[3C75 polarization calibration](tutorial-parity/vla-3c75-polarization.md)):

- On scan 8, spectral window 0 (`62,829` rows), sequential `f32` accumulation
  reproduces CASA's dumped `480×480` `.gridwt` density grid bit-for-bit
  (`0 / 230,400` differing cells, NRMS `0.0`), while exact `f64` accumulation
  differs from CASA's `f32` grid by `9.28e-6` NRMS (`3.01e-5` max relative),
  accounting for the `-9.44e-7` `sumwt.tt0` and `3.24e-6` `psf.tt0` differences.
  Under `weighting='natural'` on the same selection, CPU `f64` matches CASA to
  `0.0` in `sumwt.tt0/1/2` and `1.22e-7` in `psf.tt0`.
- Across all nine 3C75 scans (`4,512,456` rows), the peak inner UV density cell
  reaches `471,651,776.0` (where the IEEE-754 `f32` ULP is `32.0`), causing
  CASA's `a_gwt_p` to drift from exact `f64` by `6.34e-5` NRMS (`52,236.06`
  max absolute, `1.95e-4` max relative). That shifts Briggs `f2` by `-5.01e-6`,
  `sumwt.tt0` by `2.02e-6`, and `psf.tt0` by `1.81e-5` even on CPU `f64`, which
  perturbs multi-scale MT-MFS minor-cycle tie-breaks on the `18`-pixel Taylor
  Hessian (`3C75_initial.model.tt0` NRMS `9.34e-3`, while restored `image.tt0`
  agrees to `2.00e-4`).

The same mechanism accounts for the `-5.6304e-5` combined `sumwt` difference
on the reweighted, CASA-concatenated `ABCD-W49A.ms` (`3,165,318` rows,
`4 × 64` TOPO channels converted to LSRK, post-`statwt` median weights `102.5`
for B, `217.9` for A, `34.2` for D, and `31.6` for C; see
[W49A combined-image causal analysis](tutorial-parity/w49a.md#causal-decomposition-of-the-combined-image-difference-2770)):

- Central density cells `(639, 639)` and `(640, 640)` receive `4,336,741` and
  `4,336,165` visibility hits (including conjugates) and cross `2^28 = 268,435,456`
  where the IEEE-754 `f32` ULP reaches `32.0`, comparable to D- and C-array
  sample weights. CASA's `f32` `a_gwt_p` drifts by `+222,336` at `(639, 639)`
  (`268,727,136` vs exact `f64` `268,504,800`, `3.114e-4` NRMS across `51,361`
  nonzero cells), shifting `sum(gridwt^2)` by `+1.3653e-4`, Briggs `f2` by
  `-1.3652e-4` (`8.973104e-7` vs `8.974329e-7`), and combined `sumwt` by
  `+5.6304e-5` (`1.44404828e10` vs `1.44396698e10`).
- Loading CASA's dumped `.gridwt` into `casa-rs` via
  `synthesisimager.setweightdensity` eliminates the `sumwt` difference
  bit-for-bit (`0.0` relative error) and drops dirty PSF and residual NRMS to
  `2.670e-6` and `2.628e-6` (matching the `weighting='natural'` control at
  `sumwt` error `0.0`, PSF `2.864e-6`, residual `2.180e-6`).

`casa-rs` (`casa-imaging-operator::weighting::DensityGrid`) accumulates the
Briggs density grid in double precision (`f64`) so density sums and derived
Briggs weights are exact and deterministic across parallel chunk orderings
rather than reproducing sequential non-associative `f32` summation drift.

## Mosaic Clark CLEAN chaotic bifurcation on pathological Sunspot Band 6 sidelobes (#2777)

On the 149-pointing Sunspot Band 6 mosaic (`uid___A002_Xae00c5_X2a8d.ms.split.cal`,
`imsize=[512, 512]`, `cell="0.4arcsec"`, `gridder="mosaic"`,
`deconvolver="clark"`, `weighting="briggs"`, `robust=1.0`, `mosweight=True`,
`pbmask=0.73`), `casa-rs` and CASA 6.7.6.14 match tightly on all dirty setup
products (`.pb` NRMS `7.38e-8`, `.psf` `1.52e-5`, `.sumwt` `1.16e-7`), yet
end-to-end 100,000-iteration Clark CLEAN diverges by `0.358` NRMS on `.image`
because CASA triggers stop code 4 (`Peak residual increased by 10% from
minimum`) across minor cycles 2–10 while `casa-rs` cleans monotonically.

Paired controls establish two causes combining into a standard nonlinear tie-break
bifurcation rather than a solver or gridding defect:

1. **Exact solver parity on identical inputs.** Running `deconvolve(deconvolver="clark", niter=10000, gain=0.1, threshold="1.0Jy")` from identical CASA 4-channel dirty `.psf`, `.residual`, and `.mask` produces exact parity across all 4,000 iterations (both hitting stop code 4 and emitting `Slowing down in the minor cycle loop`): `.model` NRMS `7.98e-8`, `.residual` NRMS `1.90e-7`, `.image` NRMS `1.64e-7`, and `0` support pixel differences.
2. **Half-tap boundary quantization on outer pointings + extreme PSF instability.** On outer mosaic pointings (`~162` pixels from image center, `|Δx / n_x| ≈ 0.32`), nearest-neighbor lookup in CASA's `convSampling = 10` convolution table introduces a discrete `11.4°` phase step whenever a visibility crosses a `k + 0.05` half-tap boundary (isolated to `DA41&DA59`, field 3, channel 65 where `u_g × 10 = 120.499996`, `3.3e-8` relative from `120.5`), generating `O(1e-5)`–`5e-5` dirty PSF/residual differences. Perturbing CASA's own dirty residual by `+1e-5` relative Gaussian noise inside CASA `deconvolve` causes CASA itself to bifurcate by `73.7%` restored-image NRMS (`iterDone` `4000 -> 10000`, `modelFlux` `8000 -> 14666` Jy), while `+1e-6` stays locked at `8.76e-7` NRMS.
3. **Rationale.** Per the core scientific-parity contract and CASA's own warning on this dataset (`Could be a PSF with bad sidelobes; Suggest using CS or Hogbom instead`), `casa-rs` preserves the verified Clark CLEAN solver (`casacore`/`ClarkCleanLatModel`) and full-precision `HetArrayConvFunc` reprojection rather than matching `O(1e-8)` half-tap boundary tie-breaks on an ill-conditioned chaotic CLEAN trajectory.

## `importasdm` binary `SysPower.bin` ignores scan-time selection when `ignore_time=False` (#2799)

In upstream CASA `casatools/src/tools/sdm/sdm_cmpt.cc` (`sdm::fillSysPower`,
`lines 5015–5035`), binary `SysPower.bin` slices are filtered by selected scan
intervals using `rowsInAScanbyTimeIntervalFunctor<SysPowerRow>` into
`sysPowers` (`line 5021`), but `line 5033` passes the unfiltered slice
`sysPowerRows` instead of `sysPowers`:

```cpp
const vector<SysPowerRow *>& sysPowers = selector(sysPowerRows, ignoreTime);
...
if (sysPowers.size() > 0)
    fillSysPower_aux(*this, sysPowerRows, msFillers_m);
```

By contrast, CASA's `SysPower.xml` branch (`lines 5046–5053`) and all other
auxiliary table fillers (`Feed`, `FlagCmd`, `Pointing`, `Source`, `SysCal`,
`CalDevice`, `Weather`) pass their filtered `selectedScanRow_v` selection. On
the VLA P-band 3C129 SDM `imag-test-copy.57080.956837025464` with
`ignore_time=False` (`#171`), CASA leaks 5 out-of-scan `SysPower.bin` rows into
`SYSPOWER` (`727,582` rows, causing `gencal(caltype='rq')` to emit `728,001` rows),
whereas `casa-rs` applies the selected scan-time interval filter (`Interval::selected`)
consistently across `SysPower.bin` and all auxiliary tables (`727,577` `SYSPOWER`
rows and `727,947` `rq` rows). `casa-rs` retains scan-time filtering per CASA's
documented `ignore_time=False` contract and `SysPower.xml` behavior.

## `widebandpbcor` ignores tabular frequencies of non-regular `SpectralCoordinate` cubes

In upstream CASA `casatasks/src/private/task_widebandpbcor.py`
(`_calcTaylorFromCube`, lines 353–362), when `ia.imageconcat` stitches
non-contiguous spectral windows into `pb.cube` (e.g., G55 `spwlist=[0, 1, 2, 3]`,
`chanlist=[25, 25, 25, 25]`, true LSRK channel frequencies
`[1.3059686, 1.4339656, 1.6979592, 1.8259561]` GHz), casacore emits a
non-regular tabular `SpectralCoordinate` whose `axiscoordinatetypes()[3]` still
reports `"Spectral"` rather than `"Tabular"`. CASA enters the `== "Spectral"`
branch instead of reading `tabular2.worldvalues`, and reconstructs uniform linear
frequencies `restfreq + chan * freqincrement`
(`[1.3059686, 1.4792978, 1.6526270, 1.8259561]` GHz), misplacing SPW 1 by
`+45.3` MHz and SPW 2 by `-45.4` MHz.

With `weightlist=[0.5, 1.0, 0.0, 1.0]`, `pbmin=0.2`, and `reffreq=1.578964` GHz
on `vla_g55_imaging`, both CASA and `casa-rs` evaluate identical PB cubes
(`SNR_G55_10s.ms.MTMFS.wProj.pb.cube` NRMS `0.0`; pixel `(730, 522)` holds
`[0.34034571, 0.26100349, 0.13156343, 0.0785661]` in both), yet CASA's shifted
frequencies inflate the linear Taylor fit `pb.tt0` at `(730, 522)` from
`0.19718` (`< 0.2`, masked) to `0.20611` (`>= 0.2`, unmasked), creating `1,724`
mask disagreements and `3.4%`–`4.1%` NRMS differences in
`pbcor.image.tt0`/`.tt1`. `casa-rs` retains the fit at the true LSRK channel
frequencies per CASA's evident intent (`lines 361–362`).

## Restarting auto-multithresh with saved cycle masks

The TW Hya automasking guide runs a standard Stokes I cube with
`SAVE_ALL_AUTOMASKS=true`, then restarts the same image with an updated
threshold. CASA 6.7.6.14's `imagerhelpers/imager_base.py`, lines 715–729,
uses `copytree` for the new cycle's mask with the original cycle number.
The first run left `.autothresh1` in place. The restart raises
`FileExistsError` before it can finish. The saved masks are diagnostic
copies, independent of the live mask supplied to the next minor cycle.

The guide retains the first set of snapshots and disables diagnostic
copies for the restart only, restoring the caller's setting on exit.
Both engines resume from the existing mask. The paired mask grows from
39,015 to 40,887 selected pixels, with no differences between engines.
An error from either restart fails the comparison.

## simanalyze changes the input model's brightness unit

In the ACA simulation, use the restored `m51c.aca.i.image` as the
`modelimage` for the next observation. CASA 6.7.6.14
`task_simanalyze.py` around line 618 writes `Jy/pixel` to the supplied
image in place. Its values still match the restored data, including
all 148,187 valid pixels. The original image was in `Jy/beam`. A change
of label without rescaling cannot represent a unit conversion and
invalidates subsequent use of the restored product.

The native workflow keeps the original brightness unit. The guide gives
both engines a disposable copy as input to the later step. The original
restored images then agree in brightness unit, pixel mask and values
(normalized RMS error below 0.0000005). This is separate from the
upstream TP feather exception in the same guide.

## `tclean` drops the last plane of a reversed LSRK cube at a half-channel offset

In CASA 6.7.6.14 use one ascending LSRK spectral window with 16 channels
spaced 1 MHz apart starting at 100 GHz. Set unflagged XX and YY
`CORRECTED_DATA` to 1 Jy at the phase centre and both weights to one.
At 100 GHz put 15 cross-baseline rows at each combination of
`u × 128 × Δx ∈ {7, 13, 21, 27}` and `v × 96 × Δy ∈ {−15, −4, 9}`,
with u and v in wavelengths, signed pixel increments in radians and
w zero. Run `tclean` with `datacolumn='corrected'`, Stokes I,
`gridder='standard'`, `specmode='cube'`, `outframe='LSRK'`,
`start='100008500000Hz'`, `width='-1MHz'`, `nchan=6`,
`interpolation='linear'`, `weighting='uniform'`, `perchanweightdensity=True`,
`imsize=[128,96]`, `cell='2arcsec'`, `pblimit=-0.2`, `niter=0` and
`restoration=False`.

In this LSRK setup CASA gives sums of weights `[12, 12, 12, 12, 12, 0]`
to rounding and zeros the entire PSF and residual at 100.0035 GHz. Changing only
`nchan` to 7 restores that plane and moves the loss to 100.0025 GHz.
A descending input with `start='100003500000Hz'` and `width='1MHz'`
also loses the final plane. Briggs weighting at robustness 0.5 does too.
Matching the axis directions, shifting the start by 1 kHz either way,
or disabling per-channel density preserves all six uniform planes.

Both neighbours of every requested frequency contain the same 1 Jy
signal. Each occupied cell contributes 30 unit samples divided by its
density of 30. `casa-rs` keeps the expected uniform weight sum of 12
and dirty centre of 1 Jy/beam in every plane, including the last.

## Per-channel Briggs cube PSF counts samples rejected from the residual (#2769)

CASA 6.7.6.14, `synthesis/TransformMachines2/FTMachine.cc`,
`interpolateFrequencyTogrid`, lines 820–910, and
`BriggsCubeWeightor.cc`, `getWeightUniform`. The
[3C75 controls](tutorial-parity/vla-3c75-polarization.md#cube-normalization)
separate this defect from the two-frame density lookup in mosaics.

Use a phase-centre 1 Jy point with 16 channels, unit weights and two
parallel hands. Flag both hands in zero-based channels 2, 6, 10 and 14
on every other row. Form a four-plane dirty cube with `width=4`, linear
interpolation, Briggs robustness 0.5 and per-channel weight density.
The test uses five antennas and the simulator's physical baselines.
Run the following command from the checkout with both packages installed
and a fresh output directory.

```sh
python tools/casa-compat/briggs_cube_flag_oracle.py --work target/briggs-flags
```

CASA's PSF pass starts with clear flags, skips data interpolation and
uses the nearest input's flag when interpolating Briggs weights. The
residual pass also rejects a linearly interpolated visibility if either
contributing channel is flagged. For a clear nearer channel and a flagged
farther one, the PSF therefore counts weight for a visibility the residual
cannot use. Its normalization suppresses the point source.

| Engine | Sum of weights per plane | Central dirty value (Jy/beam) |
| --- | ---: | ---: |
| CASA | 138.098099 | 0.576695 |
| casa-rs | 79.640366 | 1.000001 |

Multiplying the dirty image centre by its sum of weights recovers the
same numerator within 0.000002 relative error. Both engines recover 1 Jy
with no flags, with natural weighting, or with nearest interpolation.
`casa-rs` applies one flag decision to the gridded data and PSF. This
preserves point-source flux even when an interpolation neighbour is
flagged. Preserve the independent CASA comparison and its failed metrics.

## `SDBList::aggregateTimeCentroid` rounding drift triggers false neighbor flagging on `solint='int'` (#171)

- Status: CASA 6.7.6.14 bug; `casa-rs` uses an epoch-shifted centroid and does not follow the drift
- Affected code:
  - `casatools/src/code/synthesis/MeasurementComponents/SolveDataBuffer.cc`
    (`SDBList::aggregateTimeCentroid`, lines 639–665)
  - `casatools/src/code/synthesis/CalTables/CTTimeInterp1.cc`
    (`CTTimeInterp1::interpolate`, lines 131–199)

`SDBList::aggregateTimeCentroid` computes the weighted average timestamp as
`sum(wtvD * sdb.timeCentroid()) / sum(wtvD)` in double precision without
subtracting an epoch offset. For 2015 MJD seconds (`~4.93e9 s`, occupying ~32
mantissa bits), summing hundreds of weighted cross-baseline timestamps loses
ULP precision and drifts by up to `±6.7 µs` even when every row in a
`solint='int'` interval has the identical timestamp. Even changing table row
order between `asdm2MS` and `casa-rs importasdm` flips the rounding sign inside
CASA itself.

When downstream solves or `applycal` interpolate that table,
`CTTimeInterp1::interpolate` converts `newtime - timeRef_` to `Float` and
checks exact registration (`exact`). Any non-zero drift takes the non-exact
interpolation branch (`rflag_ = flaglist_.xyPlane(newIdx) ||
flaglist_.xyPlane(newIdx + 1)` at line 198), spuriously flagging valid
integrations adjacent to RFI-flagged intervals.

In the [3C129 P-band controlled replay](tutorial-parity/vla-3c129-pband.md)
from identical post-TFCrop flags, data, and weights (`G0` on `3C147`,
`solint='int'`), only 21 of 149 CASA timestamps in SPW 8 are exact (128 drift
by up to `6.7 µs`), whereas `casa-rs`'s epoch-shifted `WeightedTime` is
`0.000000 s` exact on all 149 intervals. When `G0` is applied pre-solve to
`K0`, CASA's false neighbor flagging drops valid `3C147` integrations in SPWs
2, 3, 8, 9, 11, 14, and 15, shifting `K0` centroids by up to `1.44 s` / `4.24 ns`
in SPW 8 and `2.34 s` / `4.67 ns` in SPW 11. `casa-rs` retains epoch-shifted
time accumulation so constant-timestamp intervals stay exact.

The same defect drives end-to-end differences in `vla_irc10216_spectral_line`,
where `TDRW0001_10s.ms` has interleaved 3-timestamp integrations (`45` baselines
with 10 unflagged antennas at `t − 3 s`, `280` baselines with 26 antennas at
`t`, and `26` baselines at `t + 3 s`). Around `~5.048e9` MJD seconds (ULP
`~0.954 µs`), CASA 6.7.6.14's unshifted `SDBList::aggregateTimeCentroid` drifts
`27/31` SPW 0 and `22/33` SPW 1 timestamps in `cal.pbp` by up to `±4.77 µs`
(`−3.815..+4.768 µs`) and `18,360/26,055` rows in `cal.ign` by up to `±9.54 µs`
(`−5.722..+9.537 µs`) in the frozen Apple M2 `r11-rc1` oracle, whereas
`casa-rs`'s epoch-shifted `WeightedTime` is `0.000 µs` exact. On every `280`-row
timestamp where CASA drifts by even `±0.954 µs` (e.g., `14242.0`, `14266.0`,
`14278.0`), `CTTimeInterp1::interpolate` loses exact registration, unions flags
with the adjacent 10-antenna timestamp, and falsely flags all `280` rows
(`71,680` samples); when CASA happens to land on `0.000 µs` (`14254.0`), `0`
rows are flagged. Because the 1-ULP rounding pattern depends on CASA's
host/build accumulation order, even two frozen CASA 6.7.6.14 oracles differ:
against the Apple M2 `r11-rc1` oracle (`cal.bp` centroid shifted `+15.96 s`
SPW 0 / `+5.09 s` SPW 1, mean `+10.52 s`; `1,111,040` CASA-only + `12,800`
native-only = `1,123,840` flag diffs; `cal.bp` `1.711e-3`, `cal.gn` `2.056e-3`,
`statwt.mean` `3.57933` vs native `3.58327`), all 10 post-`statwt` `.psf`/`.sumwt`
products (`dirty`, `noise`, `interactive`, `autom`, `full`) sit at
`1.057e-3..1.091e-3` (`15/45` passing images, identical across `v1.1.0-rc1`,
`v1.2.0`, and `v1.3.0-rc1`; direct `v1.2.0` vs `v1.3.0-rc1` NRMS is `0.0` on
`dirty.{psf,sumwt,image,residual}` and `<= 3.14e-13` on `cal.bp`/`cal.gn`),
whereas against the Apple M4 oracle (`cal.bp` `+6.95 s`, `1,075,456` CASA-only
= `1,088,256` flag diffs, `cal.bp` `1.242e-3`, `cal.gn` `1.604e-3`), those 10
`.psf`/`.sumwt` products pass at `<= 6.02e-4` (`25/45`). Pre-`statwt`
`IRC+10216_HC3N_cont.{psf,sumwt}` pass at `6.22e-6 / 6.87e-6`. Isolated
`v1.3.0-rc1` controls on frozen M2 CASA intermediates confirm zero `casa-rs`
defect: feeding CASA's `cal.dly` + `cal.pbp` into native `bandpass` drops
`cal.bp` from `1.711e-3` to `2.100e-6` (`0` flag diffs, `mean_dt = +0.0000 s`);
feeding CASA's `cal.dly` + `cal.bp` + `cal.ign` into native `gaincal` drops
`cal.gn` from `2.056e-3` to `2.510e-6` (`0` flag diffs, `mean_dt = +0.0000 s`);
and feeding CASA's `irc10216.ms` into native `uvcontsub` + `statwt` + `tclean`
reproduces `irc10216.ms.contsub` to `1.36e-9..1.91e-9` (`statwt.mean`
`3.579329320207` vs `3.579329320203`, `1.2e-12` rel) and
`IRC+10216_HC3N_dirty.{psf,sumwt,image,residual}` to
`3.00e-6 / 1.15e-7 / 1.87e-6 / 1.87e-6`.

## `SolveDataBuffer::enforceAPonData("P")` leaves unscaled weight on zero-amplitude visibilities (#171)

- Status: CASA 6.7.6.14 bug; `casa-rs` zeroes weight on exact-zero phase-only visibilities
- Affected code:
  - `casatools/src/code/synthesis/MeasurementComponents/SolveDataBuffer.cc`
    (`SolveDataBuffer::enforceAPonData`, lines 205–234)

In phase-only mode (`apmode == "P"`), `enforceAPonData` checks `if (amp > 0.0f)`
before dividing `vC` by `amp` and scaling `wS *= square(amp)`. It has no `else`
branch for an unflagged visibility whose amplitude is identically `0.0f`, so
its raw unscaled weight `wS` remains active in the weighted normal equations
(typically ~200× larger than scaled non-zero baselines when `amp ~ 0.07`).

In the [3C129 P-band controlled replay](tutorial-parity/vla-3c129-pband.md)
(`G0`, `calmode='p'`), exact-zero unflagged cross-baselines occur at SPW 7
`23:03:13` (144 baselines), SPW 7 `23:03:15` (97 baselines), and SPW 13
`23:00:31` (14 baselines). At SPW 7 `23:03:15`, those 97 unscaled weights cause
CASA to fail all 50 antenna/polarization solutions (`34` flag differences
relative to `casa-rs`, plus a `0.77 rad` YY shift on affected antennas).
`casa-rs` sets `wS = 0` when `amp == 0`, matching the continuous limit
`lim_{amp -> 0} amp^2 * wS = 0`.

## `MultiTermMatrixCleaner` double-subtracts earlier step models when `cycleniter >= 5000` (#171)

- Status: CASA 6.7.6.14 bug; `casa-rs` refreshes each step's own delta cleanly and does not follow the double-subtraction
- Affected code:
  - `casatools/src/code/synthesis/MeasurementEquations/MultiTermMatrixCleaner.cc`
    (`setmodel`, lines 267–273; `mtclean`, lines 470–491)
  - `casatools/src/code/synthesis/ImagerObjects/SDAlgorithmMSMFS.cc`
    (`initializeDeconvolver`, lines 161–166; `takeOneStep`, lines 212–240)
  - `casatools/src/code/synthesis/ImagerObjects/SDAlgorithmBase.cc`
    (`deconvolve`, line 244)

This is the multi-term dual of
[MatrixCleaner's step residual forgets earlier steps](#matrixcleaners-step-residual-forgets-earlier-steps).
When `cycleniter >= 5000`, `SDAlgorithmBase::deconvolve` splits the minor cycle
into `2,000`-iteration `takeOneStep` calls. `SDAlgorithmMSMFS::initializeDeconvolver`
records `vecInitialModel_p` once before the step loop and aliases `vecDirty_p`
to `itsMatResiduals`. At the end of each `mtclean()` call, lines 480–489
compute `newModel = vecModel_p - vecInitialModel_p` and overwrite
`vecDirty_p -= PSF ⊛ newModel` in place, but never advance
`vecInitialModel_p = vecModel_p`. Step 1 subtracts `ΔM_1` once (correct); Step 2
subtracts `ΔM_1 + ΔM_2` again (`R_0 - 2·PSF ⊛ ΔM_1 - PSF ⊛ ΔM_2`); Step 3
cleans the resulting double-subtracted negative ghosts into `vecModel_p` and
then subtracts `ΔM_1 + ΔM_2 + ΔM_3` a third time, inflating `peakresidual` and
falsely tripping `stopCode = 4` (`Possible divergence`).

Reproduction on `refim_eptwochan.ms` (`imsize=256`, `cell='8arcsec'`,
`deconvolver='mtmfs'`, `nterms=2`, `scales=[0, 6]`, `weighting='briggs'`,
`robust=0.0`, `gain=0.002`, `threshold='0Jy'`, `nmajor=1`):

| Control | CASA `iterdone` / `stopCode` | CASA minor `peakRes` (true `residual.tt0` max) | `casa-rs` `iterdone` / `stopCode` | `casa-rs` minor `peakRes` (true `residual.tt0` max) | `image.tt0` NRMS |
| --- | --- | ---: | --- | ---: | ---: |
| `niter=2000, cycleniter=2000` (1 step) | `2000` / `1` | `0.109090` (`0.109089`) | `2000` / `1` | `0.109089` (`0.109089`) | `0.00000086` |
| `niter=4000, cycleniter=4000` (1 step) | `4000` / `1` | `0.072832` (`0.072831`) | `4000` / `1` | `0.072833` (`0.072833`) | `0.0000950` |
| `niter=6000, cycleniter=6000` (`2,000`-iter steps) | `4000` / `4` | `0.757170` (`0.072831`) | `5717` / `2` | `0.057108` (`0.057108`) | `0.02626` |

At `cycleniter=6000`, CASA stops at iteration 4,000 with the exact same
`modelFlux = 2.16533` and true post-major-cycle residual peak `0.0728314` as
`cycleniter=4000`, yet reports a 10.4× inflated minor-cycle `peakRes = 0.757170`
and aborts on false divergence. In the
[3C129 P-band controlled replay](tutorial-parity/vla-3c129-pband.md)
(`niter=20000`, `cycleniter=-1`), Major Cycles 1–3 (`23`, `367`, `1,852` iters,
each `< 2,000`) match `casa-rs` to six significant figures; starting at Major
Cycle 4 (`cycleniter = 17,758 >= 5,000`), CASA's Step 2 double-subtraction jumps
`Peak convolved residual` from `0.0126655` to `0.0168105`, Step 3 cleans
spurious negative ghosts into `vecModel_p` (driving Taylor `[1]` flux from
`-46.88` to `-53.23`), and Step 3's triple-subtraction jumps `peakres` from
`0.00867088` to `0.0266478`, falsely tripping `stopCode = 4` (repeating through
Cycles 5–6 and `3C129_clean_sc0` Cycles 4–6).

`casa-rs` (`Taylor::finalize`) performs the full-plane circular FFT residual
refresh `residual[t] -= sum_q (PSF_{t+q} ⊛ step_delta_q)` after each step and
evaluates `max(|residual[0] * mask|)`, carrying each step's exact residual into
the next without double-subtracting earlier steps.

## PlotMS failed multi-plot addition poisons the active session

- Status: CASA 6.7.6.14 (`casaplotms` 2.9.1) leaves a broken plot slot in the
  daemon after a failed `clearplots=False` call, causing subsequent valid
  `plotindex=1, clearplots=False` calls to fail until `clearplots=True`;
  `casa-rs` stages and validates updates transactionally so prior slots stay
  intact (#2768).
- Affected code: `casaplotms/private/task_plotms.py` and the `casaplotms` C++
  gRPC server (`PlotMSApp::save`).

In CASA 6.7.6.14 (`casaplotms` 2.9.1), after a valid `plotindex=0, clearplots=True`
call (`pm.getNumPlots() == 1`), issuing a second call with an invalid MS selection
such as `spw="999", clearplots=False, plotindex=1` mutates the server-side plot
table before `pm.update()` / `pm.save()` validates the selection. The call raises
`grpc._channel._InactiveRpcError: INVALID_ARGUMENT: plot parameters failed`, yet
leaves `pm.getNumPlots() == 2` with an invalid slot 1. A subsequent valid call
with `spw="0:1", clearplots=False, plotindex=1` then also fails with
`INVALID_ARGUMENT: plot parameters failed` instead of succeeding over the intact
`plotindex=0` layer.

`casa-rs` validates and builds the incoming slot and composes the overlay before
committing the update to `PlotOverlaySession` / `PlotMsSession`. Any validation,
selection, axis-compatibility, or output-writability failure leaves prior slots
unmodified so subsequent `clearplots=False` calls recover cleanly without
requiring a full `clearplots=True` reset.

## `SIImageStoreMultiTerm` corrupts zero-weight models with NaN and drops `useweightimage` on facets (#2794)

- Status: CASA 6.7.6.14 bugs; `casa-rs` guards zero-weight planes and preserves `useweightimage` on faceted multi-term stores
- Affected code:
  - `casatools/src/code/synthesis/ImagerObjects/SIImageStoreMultiTerm.cc`
    (`getSubImageStore`, lines 350–435 & 1359–1366; `divideResidualByWeight`,
    lines 892–953; `divideModelByWeight`, lines 955–998;
    `multiplyModelByWeight`, lines 1001–1045)
  - `casatools/src/code/synthesis/ImagerObjects/SIImageStore.cc`
    (`accessImage`, line 1154)

Two independent multi-term normalization defects reproduce on 16 × 16 `mtmfs`
(`nterms = 2`, `useweightimage = true`) fixtures with CASA 6.7.6.14:

* **Zero weight divides by zero (`NaN`/`Inf`):** Unlike single-term
  `SIImageStore::divideModelByWeight`, `multiplyModelByWeight`, and
  `divideResidualByWeight`, `SIImageStoreMultiTerm` does not check
  `if (itsPBScaleFactor <= 0)` after `itsPBScaleFactor = getPbMax()`. With
  `.weight.tt0` identically zero (`itsPBScaleFactor == 0`), `dividemodelbyweight`
  evaluates `sqrt(abs(weight(0))) / 0.0` (`NaN`), turning all `.model.tt0` and
  `.model.tt1` pixels into `NaN`; `divideresidualbyweight` with
  `normtype = "pbsquare"` divides by `0.0`. `casa-rs` skips weighted model and
  residual scaling when the facet/plane `pbmax <= 0` (matching single-term
  `SIImageStore`) and keeps every pixel finite.
* **Faceted multi-term drops `useweightimage`:** `SIImageStore::getSubImageStore`
  forwards `itsUseWeight` to each facet sub-store, whereas
  `SIImageStoreMultiTerm::getSubImageStore` omits `itsUseWeight`, leaving the
  facet sub-store at the default `itsUseWeight = false`. On first access to
  `sumwt()`, `SIImageStore::accessImage` line 1154 calls
  `setUseWeightImage(*parentptr, itsUseWeight)`, overwriting `useweightimage`
  on `.sumwt.tt0` on disk with `false` and skipping weight normalization in both
  `divideresidualbyweight` and `dividemodelbyweight` (on a 16 × 16 `facets = 2`
  store with `weight.tt0 = 9.0`, `sumwt.tt0 = [[2, 4], [8, 16]]`, and
  `residual.tt0 = 32.0`, CASA writes `[16, 4, 8, 2]` instead of dividing by the
  weight image, and leaves `.model.tt0` unchanged). `casa-rs` reads
  `useweightimage` from `.sumwt.tt0` without overwriting it and applies
  per-facet weight normalization consistently.

## `SynthesisNormalizer` rejects 5D `.gridwt` when 4D `.psf` or `.residual` exist and creates stray `.psf`/`.sumwt` when gathering density alone (#2794)

- Status: CASA 6.7.6.14 bug; `casa-rs` opens `.gridwt` directly for density gather and scatter
- Affected code:
  - `casatools/src/code/synthesis/ImagerObjects/SynthesisNormalizer.cc`
    (`setupImagesOnDisk`, lines 562–735)
  - `casatools/src/code/synthesis/ImagerObjects/SIImageStore.cc`
    (`openImage`, lines 597–602)

On `unittest/vishead/ngc5921.ms` (`field = "0,1"`, `spw = "0:3~6"`,
`imsize = [16, 16]`, `multifield = True`, `type = "briggs"`),
`synthesisimager.getweightdensity()` writes a 5D `.gridwt` of shape
`[16, 16, 1, 1, 2]`. If `makepsf()` has already written a 4D `[16, 16, 1, 1]`
`.psf`, `synthesisnormalizer.gatherweightdensity()` fails in `SIImageStore::openImage`
with `There is a shape mismatch between existing images ([16, 16, 1, 1, 2]) and current parameters ([16, 16, 1, 1])`
(CASA's `imager_parallel_continuum.py` works around this by deleting `.psf`,
`.residual`, and `.pb` before gathering density). Conversely, when only
partition `.gridwt` directories exist and the full store is absent,
`setupImagesOnDisk()` calls `itsImages->psf()` and `itsPartImages[0]->sumwt()`,
leaving stray empty `full.psf` and `part0.sumwt` directories on disk alongside
`full.gridwt`. `casa-rs` validates and gathers/scatters `.gridwt` directly
without requiring or creating unrelated `.psf`/`.sumwt` products.

## `synthesisimager.makeimage` silently falls back to `observed` on invalid `type` (#2792)

- Status: CASA 6.7.6.14 bug; `casa-rs` rejects unknown `type` values with a `RuntimeError`
- Affected code:
  - `casatools/src/code/synthesis/ImagerObjects/SynthesisImagerVi2.cc`
    (`SynthesisImagerVi2::makeImage`, lines 2085–2145)

With CASA 6.7.6.14 on `unittest/vishead/ngc5921.ms` (`field="0"`, `spw="0:3~6"`,
`imsize=[32, 32]`, `cell=["10arcsec", "10arcsec"]`, `stokes="I"`, `specmode="mfs"` or
`"cube"`), calling `si.makeimage(type="bogus_type", image=out)` or
`si.makeimage(type="pb", image=out)` returns `True` and writes an image bit-identical to
`type="observed"` (continuum natural `norm=8.0573e-01`, `max=9.1532e-02`; 4-channel
Briggs cube `norm=2.5964e+00`, `max=1.6400e-01`) with no error or warning.

In `SynthesisImagerVi2::makeImage`, `seType` is initialized to
`refim::FTMachine::OBSERVED` and checked against an `if / else if` chain for
`"observed"`, `"model"`, `"corrected"`, `"psf"`, `"residual"`, `"singledish-observed"`,
`"singledish"`, `"coverage"`, `"holography"`, and `"holography-observed"` with no final
`else` branch. Any misspelled or unsupported `type` silently falls through to `OBSERVED`.
`casa-rs` validates `type` strictly against CASA's documented choices and raises
`RuntimeError` on unknown values (and `NotImplementedError` referencing `#2792` for
unsupported `"holography"` / `"holography-observed"`).

## `synthesisimager.makeimage` fails with `UserLocking` error and aborts on multi-channel single-dish cubes (#2792)

- Status: CASA 6.7.6.14 bug; `casa-rs` forms both single-channel and multi-channel single-dish images cleanly
- Affected code:
  - `casatools/src/code/synthesis/ImagerObjects/CubeMakeImageAlgorithm.cc`
    (`CubeMakeImageAlgorithm::task`, lines 118–145)
  - `casatools/src/code/synthesis/TransformMachines2/SDGrid.cc`
    (`SDGrid::getImage`, lines 1620–1670)

With CASA 6.7.6.14 on `map.ms` (`state="OBSERVE_TARGET#ON_SOURCE"`,
`gridder="singledish"`, `convfunc="BOX"`, `imsize=[40, 40]`, `cell=["3arcsec", "3arcsec"]`,
`phasecenter="J2000 18h00m00s -23d00m00s"`, `specmode="cube"`, `nchan=3`, `start=0`,
`width=1`), calling `si.makeimage(type="singledish", image=out)` throws:

```text
RuntimeError: ColumnSet::doLock: table .../sd.compleximage should be locked when using UserLocking
```

Calling `si.makeimage` a second time on the same tool then aborts the process with
`**** inconsistency in SerialTransport::getFromQueue` (exit 245 / SIGSEGV). For
`nchan=1`, `SynthesisImagerVi2::makeImage` bypasses `CubeMakeImageAlgorithm`, calls
`SDGrid::makeImage` directly, and succeeds for `singledish`, `singledish-observed`,
`coverage`, `psf`, `observed`, and `corrected`.

When `nchan > 1`, `CubeMakeImageAlgorithm::task` opens the scratch complex image with
`TableLock::UserNoReadLocking` without acquiring a write lock. Unlike `GridFT::getImage`
(which acquires `LatticeLocker lock1(*image, FileLocker::Write)`), `SDGrid::getImage`
copies directly into `*image` without locking, throwing out of `task()` before queue
handshake completion and leaving `SerialTransport` corrupted. `casa-rs` grids single-dish
cubes natively without `UserLocking` scratch tables, so both single-channel and
multi-channel single-dish `makeimage` calls succeed and agree with CASA's `nchan=1`
`makeimage` and `makesdimage`/`makesdpsf` outputs.

## `synthesisimager` CF-cache reload crash, empty-list and unvalidated blank stubs (#2793)

- Status: CASA 6.7.6.14 bugs; `casa-rs` avoids the crash, treats `cflist=[]` as a no-op, and strictly rejects incomplete/blank/corrupt caches on `reloadcfcache()`
- Affected code:
  - `casatools/src/code/synthesis/ImagerObjects/SynthesisImagerVi2.cc` (`dryGridding`, lines 3130–3220; `fillCFCache`, lines 3223–3265; `reloadCFCache`, lines 3268–3310)
  - `casatools/src/code/synthesis/TransformMachines2/AWProjectFT.cc` (`findConvFunction`, lines 1009–1140)
  - `casatools/src/code/synthesis/TransformMachines2/CFCache.cc` (`initCache2`, `fillCFListFromDisk`)

Three distinct CASA 6.7.6.14 defects appear in low-level `synthesisimager` AW CF-cache workflows (verified on `refim_point.ms`, `imsize=[64, 64]`, `cell='10arcsec'`, `gridder='awproject'`, `wprojplanes=1..2`):

1. **SIGSEGV / SIGBUS when imaging on the same `synthesisimager` after `drygridding()` → `fillcfcache()` → `reloadcfcache()`:**
   `dryGridding()` runs `findConvFunction()`, which latches `paChangeDetector` to the first parallactic angle and binds blank `[2, 2, 1, 1]` `CFCell` stubs (whose pixel storage was released by `initCache(isDryRun=true)`). Calling `reloadCFCache()` on the same imager reloads `cfCache_p` with `setLazyFill(True)` without resetting `paChangeDetector` or invalidating `vb2CFBMap_p`; the subsequent `makepsf()` short-circuits `findConvFunction()` and crashes inside the resampler with `SIGSEGV` (`rc=-11`) or `SIGBUS` (`rc=-10`) for both `aterm=True, psterm=False` and `aterm=False, psterm=True`. Loading the same filled cache into a fresh `synthesisimager` (or calling `reloadcfcache()` on an imager that did not run `drygridding()`) succeeds (`rc=0`). `casa-rs` holds no stale resampler pointers across calls, so both the same imager and a fresh imager reload and image identically.
2. **`fillcfcache([], "awproject", cfcpath, ...)` fails instead of acting as a no-op:**
   Although `SynthesisImagerVi2::fillCFCache` guards `if (cfList.nelements() > 0)`, CASA's SWIG `stringvec` wrapper turns an empty Python list `[]` into `[""]`, causing `CFCache::fillCFListFromDisk` to raise `RuntimeError: Table <cfcpath>/ does not exist`. `casa-rs` treats an empty list `[]` as a clean no-op while still rejecting an explicit empty filename `[""]` (`RuntimeError`).
3. **`reloadcfcache()` silently accepts unfilled `[2, 2, 1, 1]` blank dry-grid stubs:**
   Calling `reloadcfcache()` on an unfilled dry-grid cache returns `False` without checking that `Xsupport`/`Ysupport` fit the cell image shape or that cell pixels are valid. `casa-rs` strictly validates every paired `CFS_`/`WTCFS_` header, support-within-shape bound, optional `uvgrid.im` geometry, PA coverage, and pixel finiteness in `reloadcfcache()`, rejecting incomplete, blank, corrupt, or incompatible caches before imaging.

## Single-dish FFT sigma peak selection takes `sqrt` of negative `float` variance (#3394)

- Status: CASA C++ bug corrected in `casa-rs` (`casa_numerics::baseline::basis::select_fft_peaks_from_amplitudes`)
- Affected code: `casatools/src/code/singledish/SingleDish/SingleDishMS.cc:1126–1137` (`SingleDishMS::select_wavenumbers_via_fft`)

For `fftthresh` in `"sigma"` mode, CASA accumulates `mean` and `mean2` in single precision and computes `float(sqrt(mean2 - mean * mean))` without clamping negative roundoff. On constant or near-constant FFT amplitude spectra such as `[0.1_f32; 7]`, `mean2 - mean * mean = -9.313e-10_f32`, so `sqrt` produces `NaN` and `thres <= fourier_spec[i]` selects zero waves even at `0.0sigma`. `casa-rs` computes the mean and centered variance in `f64` and clamps the variance to `>= 0.0` before taking `sqrt`.

## `casacore::LSQFit::solveItLoop` evaluates LM predicted reduction at the trial point (#3394)

- Status: upstream casacore defect documented; `casa-rs` preserves opt-in parity via `LmConfig::require_predicted_reduction` for `SpectralFit` / `MomentCalcBase` callers
- Affected code: `casatools/casacore/scimath/Fitting/LSQFit.cc:374–383` (`LSQFit::solveItLoop`)

When checking whether a Levenberg-Marquardt trial step has positive predicted reduction `d0 = 0.5 * sum_i delta_i * (lambda * delta_i * diag_i + g_i)`, `LSQFit::solveItLoop` reads `norm_p->diag(i)` and `known_p[i]` after `buildMatrix` has already overwritten them with the new trial point instead of reading the saved current-point system `nar_p->norm_p` / `nar_p->known_p`. When a Gauss-Newton step slightly overshoots a minimum while strictly reducing chi-square (for example `atan(p) = 0` from `p0 = 1.1` stepping to `-0.7407`, reducing cost from `0.6939` to `0.4064`), `delta_i * known_p[i] < 0` makes `d0 <= 0` and rejects the improving step. `casa-rs` leaves `require_predicted_reduction` off by default and documents its post-step casacore parity semantics for `SpectralFit` and `MomentCalcBase`.

## `DenoisingLib` residual reweighting drops exact-fit and all-tied samples (#3394)

- Status: CASA C++ bug corrected in `casa-rs` (`casa_numerics::continuum::fit_polynomial_row`)
- Affected code: `casatools/src/code/mstransform/TVI/DenoisingLib.cc:548–570` (`IterativelyReweightedLeastSquares::updateWeights`)

In `DenoisingLib`, `updateWeights` stores each active sample's absolute residual into `weights(idx)` and then normalizes only entries with `weights(idx) > 0` via `(maxResidual - weights(idx)) / maxResidual`. Any active sample that lands on the fitted polynomial (`residual == 0`) is left with weight `0.0` (dropped from subsequent passes instead of receiving weight `1.0`). Furthermore, when all active samples tie at `maxResidual` (for example symmetric observations `[(0, 101, 1), (1, 99, 1)]`), every weight becomes `0.0`, wiping a `100` continuum estimate to `0.0` on pass 2. `casa-rs` tracks active channels separately so zero-residual active samples receive weight `1.0`, and stops early returning the prior pass's coefficients whenever no active samples survive a tie at `maxResidual`.

## `immoments` moment 2 (`weighted_dispersion_coord`) suffers catastrophic cancellation at large coordinate offsets (#3387)

- Status: CASA 6.7.6.14 numerical defect; owner approved centered `f64` dispersion in `casa-rs` (original reference snapshots and tolerances preserved)
- Affected code: `casatools/src/code/imageanalysis/ImageAnalysis/MomentCalcBase.tcc` (`MomentCalcBase<T>::setCalcMoments`, lines 663–677 in the inspected CASA 6.7.5.18 source checkout; runtime verified against pinned CASA 6.7.6.14)

`MomentCalcBase<T>::setCalcMoments` computes the intensity-weighted coordinate dispersion (`IM::WEIGHTED_DISPERSION_COORDINATE`, moment `2`) as `(s2 / s0) - mean_f32 * mean_f32`, where `mean_f32 = T(s1 / s0)` is narrowed to `float32` before squaring, then takes `abs()` and `sqrt()` if `> 0.0`. At large coordinate offsets (such as radio velocities near `10,000` km/s, where `mean_f32^2 ~ 10^8` has an `f32` ULP of `8`), subtracting two large nearly equal numbers destroys the true variance.

Verified on pinned CASA 6.7.6.14 with synthetic `[1, 1, 2]` `float32` spectral cubes (`restfreq = 1.0e9 Hz`, radio velocity convention `v = c * (1 - f / restfreq)`, `dv = 0.2 km/s`, `Jy/beam`, equal unmasked intensities `[1.0, 1.0]` except as noted; analytic population standard deviation `0.1 km/s`):

| Case | Channel offset (km/s) | CASA 6.7.6.14 moment 2 (km/s) | Mask | `casa-rs` (centered `f64`) | Analytic |
| --- | ---: | ---: | --- | ---: | ---: |
| Equal `[1.0, 1.0]`, `dv = +0.2` | `0` | `0.09999999403953552` | `True` | `0.1` | `0.1` |
| Equal `[1.0, 1.0]`, `dv = +0.2` | `10,000` | `2.831960439682007` | `True` | `0.1` | `0.1` |
| Equal `[1.0, 1.0]`, `dv = +0.2` | `11,621` | `3.6359317302703857` | `True` | `0.1` | `0.1` |
| Equal `[-1.0, -1.0]`, `dv = +0.2` | `10,000` | `2.831960439682007` | `True` | `0.1` | `0.1` |
| Reversed `[1.0, 1.0]`, `dv = -0.2` | `11,621` | `3.3436508178710938` | `True` | `0.1` | `0.1` |
| Single valid `[1.0, masked]`, `dv = +0.2` | `10,000` | `0.00032296768040396273` | `True` | `0.0` (masked) | `0.0` (masked) |
| Mixed `[1.0, -0.5]`, `dv = +0.2` | `10,000` | `0.1999991536140442` | `True` | `0.2828427` | `sqrt(abs(-0.08)) = 0.2828427` |

`casa-rs` (`libs/casa/casa-imageanalysis/src/analysis/immoments/collapse.rs::calculate`) previously mirrored CASA's raw `(squares / sum - mean_f32^2)` difference and reproduced `2.8319604` at `10,000` km/s. It now centers coordinates in `f64` on the first nonzero-weight sample (`origin`), computes `mean_offset = sum(v_i * (x_i - origin)) / sum` and `centered = sum(v_i * ((x_i - origin) - mean_offset)^2)`, and evaluates `variance = (centered / sum).abs()` in `f64` before `variance > 0.0` and `sqrt()`.

Rationale: dispersion is physically translation-invariant. Centering in `f64` restores exact `0.1 km/s` across arbitrary offsets and masks single-sample / identical-coordinate profiles cleanly, while preserving CASA's `abs(variance)` convention for negative-variance mixed-sign weights (verified on `[1.0, -0.5]` at `0` km/s, `dv = 1.0`, where CASA returns `1.4142135381698608 = sqrt(abs(-2.0))`, mask `True`), as well as moment 0/1, units, masks, `includepix`/`excludepix`, and output naming.

This same defect corrupts the preserved `libs/casacore/casa-images/tests/data/immoments/expected.json` CASA 6.7.6.14 snapshot for `all_positive.out.weighted_dispersion_coord` (`cube.im`, `restfreq = 1420405751.7860003 Hz`, channel velocities `1141.366..1140.522 km/s`, `dv = -0.211061 km/s`): the raw `s2/s0 - mean_f32^2` formula yields values ranging from `0.0746042` (pixel `[1, 0, 1]`, true `0.2983504`) to `0.5133170` (pixel `[2, 1, 2]`, true `0.2984617`), and `0.3476677` at `[0, 0, 0]` (true `0.2110611`). With centered `f64` dispersion, all 24 pixels match independent centered `f64` weighted standard deviation to `<= 1.5e-8 km/s`. The original `expected.json` snapshot and global comparison tolerances remain unchanged; `frontends/casars-cli/tests/immoments_casa.rs` and `frontends/casars-python/python/tests/test_immoments.py` verify that `expected.json` matches the raw cancellation formula while native `all_positive.out.weighted_dispersion_coord` matches independent centered `f64` within `1e-6`, keeping the original `1e-5` / `atol=1e-6, rtol=1e-5` comparison against CASA on every other product and metadata field.

## `concat` deletes spectral-line `SOURCE` rows on continuum+line matched fields and orphans multi-SPW rows on unmatched mosaic fields (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_observation::merge::sources`)
- Affected code: casacore `ms/MSOper/MSConcat.cc` (`updateSource`, `sourceRowsEquivalent`)

When concatenating two MeasurementSets where a matched field has a continuum spectral window (`NUM_LINES = 0`, no `SYSVEL`) in one input and a spectral-line window (`NUM_LINES = 1`, `REST_FREQUENCY = 230.5 GHz`, `SYSVEL = 600 km/s`) in the other, CASA 6.7.6.14's `concat` deletes the spectral-line `SOURCE` row (`SOURCE` retains only 1 row, `SPW_ID = [0]`), permanently dropping line rest frequencies and systemic velocities. Likewise, when an unmatched mosaic field in input 1 shares a redundant `SOURCE` row in SPW 0 with input 0 while carrying a second `SOURCE` row in SPW 1 (`CO(2-1)`), CASA 6.7.6.14 redirects `FIELD.SOURCE_ID` to `[0, 0]` while leaving `SOURCE` row 1 (`SPW_ID = 1`) orphaned under `SOURCE_ID = 1` with no referencing field.

`casa-rs` gates `num_lines` and `systemic_velocities` under `compared.lines` in `casa_observation::merge::sources::equivalent` so line-blind reattachment preserves spectral-line metadata, propagates redirections transitively in `redundant()` while re-attaching remaining non-redundant rows across windows, and restricts `stray()` to attach orphans only to field-referenced sources.

## `casacore::UnitDim` wraps `signed char` dimension exponents modulo 256 (#3394)

- Status: upstream casacore defect documented; `casa-rs` mirrors wrapping `i8` exponents in `casa_core::quanta::dim::UnitDim` for casacore `J2000` parity without debug panics
- Affected code: `casatools/casacore/casa/Quanta/UnitDim.cc:62,74,86` (`UnitDim::operator*=`, `operator/=`, `pow`)

Because `casacore::UnitDim` stores each base-unit exponent in an 8-bit `signed char` (`-128..=127`) without overflow checking, CASA 6.7.6.14's `qa.canonical("1 m256")` and `qa.canonical("1 m100.m156")` wrap modulo 256 to `""` (dimensionless), so `qa.compare("1 m256", "1")` returns `True`; `qa.canonical("1 m100.m100")` wraps to `m-56`, and `J2000` (parsed as `J^2000`) wraps to `m-96.kg-48.s96`.

`casa-rs` uses explicit wrapping `i8` arithmetic in `UnitDim::pow`, `combine`, and `combine_inv` so debug builds never panic while preserving casacore's `J2000` unit-parsing parity, and rejects `i8::MIN / -1` sign-flip overflow in `UnitDim::root` with `UnitError::IndivisibleRoot`.

## `casacore::MVTime::print` shifts negative sub-epsilon MJD dates back by 24 hours (#3394)

- Status: upstream casacore defect documented; `casa-rs` `quanta::format::format_time` preserves `qa.time` parity while `MvTime::format_dmy` avoids wrapping back to `00:00:00`
- Affected code: `casatools/casacore/casa/Quanta/MVTime.cc:379` (`MVTime::print`)

In CASA 6.7.6.14, `qa.time(qa.quantity(-1e-20, 'd'), prec=7, form=['dmy'])` outputs `'16-Nov-1858/00:00:00.0'` — 24 hours earlier than MJD 0 (`17-Nov-1858/00:00:00.0`) — because `locday = ifloor(-1e-20) = -1`, `(loctmp - loc.val)` rounds to `1.0`, and `atmp(0.0)` wraps `2π` to `0.0` without advancing `locday`.

In `casa-rs`, `casa_core::quanta::format::format_time` mirrors `MVTime::print` for `qa.time` compatibility, whereas `casa_core::quanta::time::MvTime` formats whole and fractional seconds in carry-safe `u128` without wrapping `24:00:00` back to `00:00:00` on the preceding day.

## `casacore::UnitName::operator<<` underflows unsigned padding width on names longer than 10 characters (#3394)

- Status: upstream casacore quirk preserved in `casa-rs` (`casa_core::quanta::registry::UnitName::format_map_entry`) for `qa.map` parity
- Affected code: `casatools/casacore/casa/Quanta/UnitName.cc:66` (`operator<<(ostream&, const UnitName&)`)

In CASA 6.7.6.14, defining a user unit with a name longer than 10 characters (for example `qa.define("my_long_unit_name", "1m")`) causes `10 - name.basicTag.length()` to underflow unsigned `size_t`, which `FillString` clamps to 32 spaces. `casa-rs` preserves the 32-space padding for names of 10 or more bytes in `UnitName::format_map_entry` so `qa.map` output matches CASA 6.7.6.14 verbatim.

## `qa.quantity` strips `^` power markers before a second unit validation pass (`m^0` rejected, `MS^02` re-parsed as `kg2`) (#3394)

- Status: upstream CASA/casacore quirk documented; `casa-rs` resolves `UnitVal` before stripping `^` in `Unit::from_casa` (`casa_core::quanta::unit`)
- Affected code: `casatools/casacore/casa/Quanta/Unit.cc` (`Unit::check`) and `casatools` `qa.quantity` wrapper

In CASA 6.7.6.14, `qa.quantity(1.0, "m^0")` fails with `Illegal unit string 'm0'`, and `qa.quantity(1.0, "MS^02")` resolves to `kg2` (`(MS0)^2`, mega-solar-mass squared) because explicit `^` characters are stripped before a second unit validation pass re-parses the resulting string. `casa-rs`'s `Unit::from_casa` parses the unit expression into `UnitVal` before removing `^` from the displayed name, keeping distinct dimensions and cache keys for `MS^02` versus `MS02`.

## `MSTransformRegridder::combineSpwsCore` emits out-of-order duplicate channels on gapped/1-ULP overlaps and overwrites interior channels on prepend (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_ms::spectral_selection::combine`)
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformRegridder.cc:614–696` (`MSTransformRegridder::combineSpwsCore`)

When combining two overlapping spectral windows where the second window has a channel gap straddling the first window's upper edge `uboundj` (for example `[(1.0, 0.1), (1.1, 0.1)]` GHz + `[(1.05, 0.1), (1.35, 0.1)]` GHz) or a 1-ULP IEEE-754 rounding gap between touching channels (`width = 1e8 / 3`), `lboundk < uboundj && uboundj < uboundk` is false, so `combineSpwsCore` fails to increment `k` and appends channel `k` out of order after `j`, causing downstream `calcChanFreqs` to fail in CASA 6.7.6.14 `mstransform(combinespws=True)`. In addition, line 633 indexes `mergedChanFreq[j]` using the pre-prepend index `j = newNUM_CHAN - 1`, overwriting an interior channel whenever channels were prepended before `axis[0]`.

`casa-rs` validates finite monotonic windows, advances `k` past any channel with `lower_k < upper_axis` and `upper_k <= upper_axis`, and widens `merged.last_mut()` instead of `merged[last_axis]`.

## `regridChanBounds` accepts up-then-down non-monotonic SPWs and mis-reverses them (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_ms::spectral_selection::regrid`)
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformRegridder.cc:1214–1226`, `casatools/src/code/msvis/MSVis/SubMS.cc:2900` (`regridChanBounds`)

Both `MSTransformRegridder::regridChanBounds` and `SubMS::regridChanBounds` track only `isDescending` without tracking `isAscending`. On a non-monotonic up-then-down SPW such as `[1.0, 1.2, 1.1] GHz`, CASA 6.7.6.14 `ms.cvelfreqs` accepts the input, sets `isDescending = true` on the final pair, and reverses the band to `[1.1, 1.2, 1.0] GHz`, while asymmetrically rejecting descending equal-frequency pairs (`[1.2, 1.1, 1.1]`). `casa-rs` rejects non-finite or non-monotonic channel arrays cleanly via `validate_monotonic_channel_order`.

## `MSTransformRegridder::regridChanBounds` doubles `vopt` unset-width channel spans (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_ms::spectral_selection::regrid`)
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformRegridder.cc:1703–1704` (`MSTransformRegridder::regridChanBounds`)

When `mode="velocity"` with `veltype="optical"` specifies `nchan` and `start` with an unset `width=""`, `regridChanBounds` estimates the default velocity channel width as `vopt(f - w) - vopt(f + w)` (a `2 * w` frequency span, missing `/ 2.0`) evaluated at the band edge. Requesting `nchan = 4, start = -60,000 km/s, width = ""` outputs 10 channels in CASA 6.7.6.14 `ms.cvelfreqs`. `casa-rs` evaluates the default optical width across `±width_hz / 2.0` near the grid midpoint so the resulting grid matches the requested `nchan`.

## `regridChanBounds` `truncate` fallback substitutes `transCHAN_WIDTH` for the last channel frequency (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_ms::spectral_selection::regrid`)
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformRegridder.cc:2137–2142`, `casatools/src/code/msvis/MSVis/SubMS.cc:3415` (`regridChanBounds`)

When symmetrical truncation around `theRegridCenterF` leaves less than one channel width, `regridChanBounds` writes `transCHAN_WIDTH[oldNUM_CHAN - 1]` where it meant `transNewXin[oldNUM_CHAN - 1]`. On a 1.0–1.95 GHz band, CASA 6.7.6.14 `ms.cvelfreqs` jumps the band centre down to `550 MHz` with negative bandwidth `-950 MHz` (and breaks `tclean` PSF setup). `casa-rs` uses `last_hz` (`transNewXin[oldNUM_CHAN - 1]`) so the fallback covers the full data band cleanly.

## `MSTransformRegridder::regridChanBounds` hangs near the `vopt = -c` pole and silently falls back on `vrad >= c` (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_ms::spectral_selection::regrid`)
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformRegridder.cc:1540–1750` (`MSTransformRegridder::regridChanBounds`)

In CASA 6.7.6.14 `ms.cvelfreqs`, requesting `veltype="optical"` with `start="-299792km/s", width="20000km/s"` crosses the `1 + v/c = 0` pole and enters a CPU-bound hang (`> 79 s` until killed), while `veltype="radio"` with unphysical `start="400000km/s"` (`> c`) yields a negative frequency that is silently treated as an unset start and falls back to the band's lower edge. `casa-rs` validates velocity bounds upfront and rejects `vrad >= c` and `vopt <= -c` (including shifted half-width edges) with `MsError::InvalidInput`.

## `SynthesisParamsImage::buildCoordinateSystemCore` misses 1-ULP default-start cuts and skips negative-width LSB SPWs (#3394)

- Status: 1-ULP rounding bug corrected in `casa-rs`; signed-width LSB parity preserved (`casa_ms::spectral_selection::default_start`)
- Affected code: `casatools/src/code/synthesis/ImagerObjects/SynthesisUtilMethods.cc:3002–3015` (`SynthesisParamsImage::buildCoordinateSystemCore`)

When determining default `start` / `nchan` channel cuts from a selected frequency band, `buildCoordinateSystemCore` compares `diff_fmin <= dataChanWidth[ichan] / 2.` with zero rounding tolerance and uses the signed `dataChanWidth`. At high frequencies where `w / 2` has bits below `ulp(freq)` (for example `100 GHz` with `w = 1e5 / 3 Hz`), `freq - (freq - w / 2) > w / 2` by 1 ULP, causing CASA 6.7.6.14 `tclean` with `spw="0:1~6"` to miss the cut on every channel and output all 20 channels instead of 6. For negative-width LSB SPWs, `dataChanWidth / 2 < 0` makes the positive-distance test fail on every channel.

`casa-rs` adds a `2 * |freq| * f64::EPSILON` tolerance for positive channel widths so high-frequency `spw` cuts succeed cleanly, while preserving CASA's signed-width LSB parity as pinned by `default_start::tests`.

## `HingesFencesStatistics::_setRange` silently disables filtering for `NaN` fence (#3100)

- Status: intentional divergence in `casa-rs` (`casa_lattices::robust_statistics::compute_robust_stats_with_cancellation`, `casa_imageanalysis::tool::statistics::parse_statistics_algorithm`, `casa_imageanalysis::analysis::parse_imstat_algorithm`)
- Affected code: `casatools/casacore/scimath/StatsFramework/HingesFencesStatistics.tcc:552` (`HingesFencesStatistics<CASA_STATP>::_setRange`, verified in `casa-6.7.5.18-source`; runtime verified on pinned CASA 6.7.6.14)

In `HingesFencesStatistics::_setRange`, casacore sets `_hasRange = _f >= 0;`. When `fence` is `NaN`, `_f >= 0` evaluates to `false`, so CASA skips hinges-fences filtering and falls back to unfiltered classical statistics. On `np.array([10,31,0,20,-11,-10,3,30,1,7,8,9], np.float32)[:, None]` with `ia.statistics(algorithm="hinges-fences", fence=float("nan"), robust=True, force=True)`, CASA 6.7.6.14 keeps all 12 points with sum `98.0` (matching `fence=-1.0`, `-inf`, and `+inf`; `fence=0.0` keeps 7 points with sum `38.0`; `fence=1.0` keeps 9 points with sum `48.0`), and empty selections (`mask="F"` or `includepix=[100.0, 200.0]`) return empty arrays without error.

`casa-rs` previously checked `if *fence < 0.0` (also `false` for `NaN`), which computed `NaN` bounds and returned 0 points / empty vectors. `casa-rs` now explicitly rejects `NaN` `fence` multipliers with `RobustStatsError::InvalidHingesFence` (`"hinges-fences fence must not be NaN"`) in the native reducer, the Rust image tool parser, and the `imstat` parser — including on empty selections — while preserving cancellation priority (`check(cancellation)` runs first) and all existing ordered-fence (`fence < 0.0`, `fence == 0.0`, `fence > 0.0`, `-inf`, `+inf`), sample, and clipping semantics.

Rationale: `NaN` is not a valid fence multiplier; silently falling back to classical statistics masks invalid caller input (and the Python `imstat` task already rejects nonfinite parameter values).

## `MSSpwGram`/`MSSpwIndex` unchecked `sscanf`, `Float`-to-`Int` cast UB, and mixed-list heap OOB write (#3394)

- Status: casacore C++ UB/OOB defects corrected in `casa-rs` (`casa_ms::selection::spw_expr`)
- Affected code: casacore `ms/MSSel/MSSpwGram.yy:111,187,194,222,330,350,370`, `ms/MSSel/MSSpwIndex.cc:424,533-535,651,658-675` (`aaf72eb7`)

In `MSSpwGram.yy:111`, `sscanf($1, "%f", &f)` ignores its return value so malformed `{FNUMBER}` tokens (such as `.`, `+`, `-`, `e5`) read uninitialized stack memory `Float f`. Multiple grammar and index sites cast out-of-range `Float` values directly to `Int` (C++ UB; x86/ARM diverge) and perform unchecked signed `Int` increments. In `MSSpwIndex::convertToSpwIndex`, mixing frequency ranges and explicit indices replaces `localFreqList` without resetting `pos`, writing past the end of the shortened heap buffer when a later index exceeds its length.

`casa-rs` rejects malformed numbers, out-of-range integer conversions, and out-of-bounds mixed-list writes cleanly while preserving in-bounds CASA parity.

## `MSTimeParse`/`Time` pre-MJD-0 unsigned day wrap, unchecked `Int` casts, and no-op `toTAIInSec` (#3394)

- Status: unchecked casts corrected in `casa-rs`; pre-MJD-0 wrap and `toTAIInSec` no-op preserved for CASA parity (`casa_ms::selection::time_expr`)
- Affected code: casacore `ms/MSSel/MSTimeParse.cc:339-344,390`, `ms/MSSel/MSTimeGram.yy:97-104`, `casa/OS/Time.cc:63,372,380` (`aaf72eb7`)

`MSTimeParse::validate` admits dates in `1858/01/01..1858/11/16` (before MJD 0), where `uInt mJulianDay = md - 2400001` in `Time::modifiedJulianDay` wraps modulo `2^32` to `~4.29e9` days (`~11.7M` years); `MSTimeParse::toTAIInSec` leaves its `MEpoch::Convert(..., TAI)` call commented out and performs no TAI conversion. Meanwhile `MSTimeGram.yy` (`splitSec`) and `Time::Time(double)` / `Time::setDate` cast out-of-range doubles to `Int` with signed overflow UB.

`casa-rs` rejects overflowing date/clock fields cleanly in `time_expr::{grammar,clock}` while preserving CASA's oracle-verified behavior for `1858/01/01..1858/11/16` and `toTAIInSec`.

## WCSLIB 8.4 `szps2x` overlap check rejects valid points and accepts folded back-hemisphere points (#3394)

- Status: WCSLIB 8.4 bug; currently preserved in `casa-rs` pending owner decision (`casa_coordinates::projection::szp`)
- Affected code: WCSLIB 8.4 `prj.c` (`szps2x`), reproduced via `astropy.wcs._wcs.Prjprm`

`szps2x` tests `w[3]*zp - 1 + s²` (`a² + a - 1 + t²`) instead of `a² + t²` for visibility overlap. This rejects valid near-hemisphere points such as `SZP(-2, -35, 70)` at `(-52°, 50°)` (true limb `10.975°`) and `SZP(3, 0, 30)` at `(180°, 40.8°)` (true limb `40.529°`), while failing to reject back-hemisphere overlap for `SZP(-1.5, 0, 90)` (`a*zp - 1 = -0.25 < 0`, accepting `30°` and `-10°` past limb `41.81°`) and accepting folded points such as `SZP(3, 0, 0)` at `(180°, 70.0°)`.

`casa-rs` currently preserves WCSLIB's formula at `projection/szp.rs` (pinned by `szp_matches_wcslib_for_displaced_projection_points`) pending an explicit parity-vs-fix decision.

## WCSLIB 8.4 `pcox2s` collapses all off-meridian pixels at `|y| = 90°` to the native pole (#3394)

- Status: WCSLIB 8.4 bug corrected in `casa-rs` (`casa_coordinates::projection`)
- Affected code: WCSLIB 8.4 `prj.c` (`pcox2s`), reproduced via `astropy.wcs._wcs.Prjprm`

Separate from the WCSLIB 8.2.2 central-meridian `x = 0` NaN bug, `pcox2s` short-circuits to `(phi = 0°, theta = ±90°)` whenever `||y| - 90°| < 1e-12` without checking `x`. For example, `project_pco(124.64°, 34.38°) = (78.88°, 90°)` deprojects to `(0°, 90°)` (`124.64°` error in `phi`, `55.62°` in `theta`), and out-of-bounds pixels such as `(100 rad, pi/2)` are silently accepted as the pole.

`casa-rs` restricts the pole short-circuit to `|x| < tol`, recovering exact round-trip inverse coordinates and rejecting off-axis out-of-domain pixels.

## WCSLIB 8.4 `molx2s` and `mols2x` lose arcminutes/arcseconds near the native poles (#3394)

- Status: WCSLIB 8.4 numerical defect corrected in `casa-rs` (`casa_coordinates::projection`)
- Affected code: WCSLIB 8.4 `prj.c` (`mols2x`, `molx2s`), reproduced via `astropy.wcs._wcs.Prjprm`

In `molx2s`, when `2 - y² <= 1e-12` the branch drops `+ y * sqrt(2 - y²)` and rejects off-meridian pixels inside the Mollweide ellipse: at `(0, sqrt(2 - 5e-13))` it returns `theta = 89.9543°` instead of `89.9993°` (`2.70 arcmin` error) and rejects `(1e-7, sqrt(2 - 5e-13))` (`phi = 12.7°`). In `mols2x`, Newton iteration in `2*gamma + sin(2*gamma) = pi*sin(theta)` suffers triple-root cancellation near the poles, losing up to `13″` at `dtheta = 1e-7 rad`.

`casa-rs` checks the exact ellipse boundary `x²/4 + y² <= 2 + 1e-12` and solves the cancellation-free complementary equation `delta - sin(delta) = pi*(1 - |sin(theta)|)` near the poles.

## WCSLIB 8.4 `hpxs2x` jumps by a full facet at `phi = +180°` on even-K odd-H polar caps (#3394)

- Status: WCSLIB 8.4 bug corrected in `casa-rs` (`casa_coordinates::projection::healpix`)
- Affected code: WCSLIB 8.4 `prj.c` (`hpxs2x`), reproduced via `astropy.wcs._wcs.Prjprm`

Independent `floor()` rounding in the polar-cap facet selection causes `hpxs2x` for `H = 13, K = 2` at `(phi = +180°, theta = -89.9°)` to jump `27.64°` to `(152.356°, -20.745°)` (whose `hpxx2s` returns `(NaN, NaN)`), whereas `phi = 179.999999°` projects to `+180.000°`.

`casa-rs` computes the facet center with a single unified `facet_offset` formula, keeping `phi = ±pi` continuous across all `(H, K)` combinations.

## WCSLIB 8.4 `sinx2s` returns `(0, NaN)` in its `r² < 1e-10` branch for large slant `eta` (#3394)

- Status: WCSLIB 8.4 bug corrected in `casa-rs` (`casa_coordinates::projection`)
- Affected code: WCSLIB 8.4 `prj.c` (`sinx2s`), reproduced via `astropy.wcs._wcs.Prjprm`

For slant orthographic `SIN` with `xi = 0, eta = 1e6` at `(x = 0, y = -2e-6 rad)`, `r² = 4e-12 < 1e-10` enters the small-angle branch where `1 + x*xi + y*eta = -1.0`, evaluating `sqrt(r² / (1 + xy)) = NaN` and returning `(0.0, NaN)`; even inside the visible domain at `dtheta = 1e-6`, the shortcut incurs `2.93e-7 rad` error (~30%).

`casa-rs` replaces the small-angle shortcut in both `SIN` and `SZP` with a cancellation-free Citardauq + Lagrange-discriminant solver in `z = 1 - sin(theta)`.

## WCSLIB 8.4 `coox2s` rejects the valid convergent north pole of `COO` (#3394)

- Status: WCSLIB 8.4 bug corrected in `casa-rs` (`casa_coordinates::projection::conic`)
- Affected code: WCSLIB 8.4 `prj.c` (`coox2s`), reproduced via `astropy.wcs._wcs.Prjprm`

For `COO(45°, 15°)` (`cone > 0`), `coos2x(0°, 90°)` succeeds with `(0°, 54.6774°)` (`r = 0`), but `coox2s(0°, 54.6774°)` rejects `r = 0` and returns `(NaN, NaN)`.

`casa-rs` maps `r == 0.0` directly to `FRAC_PI_2.copysign(self.cone)`, making `COO` round-trip cleanly at its convergent pole in both hemispheres.

## WCSLIB 8.4 `zpnset` stops stationary-point search at `179°` and `zpnx2s` quadratic ignores `self.limit` (#3394)

- Status: WCSLIB 8.4 bugs corrected in `casa-rs` (`casa_coordinates::projection::zpn`)
- Affected code: WCSLIB 8.4 `prj.c` (`zpnset`, `zpnx2s`), reproduced via `astropy.wcs._wcs.Prjprm`

`zpnset` scans `1..180` degrees and never inspects `180°`, missing stationary points in `(179°, 180°]` (for example `P1 = 1, P2 = -1/(2 * 179.5°)`). In `zpnx2s`, the quadratic branch accepts roots up to `pi` rather than the monotonic stationary limit: for `ZPN([0.5, 1, -0.5])`, `zpnx2s(0, -0.2 rad)` returns `(0°, -39.77°)` (`distance = 2.265 > limit = 1.0`), which `zpns2x` then rejects.

`casa-rs` scans inclusively through `180°` (`PI`) and enforces `distance <= self.limit + TOLERANCE` in all `ZPN` inverse branches.

## WCSLIB 8.4 `cypx2s` collapses all `y` to `theta = 0` when `mu = -1` (#3394)

- Status: WCSLIB 8.4 bug corrected in `casa-rs` (`casa_coordinates::projection::cylindrical`)
- Affected code: WCSLIB 8.4 `prj.c` (`cypx2s`), reproduced via `astropy.wcs._wcs.Prjprm`

For `CYP(mu = -1, lambda = 2)`, `cyps2x(0°, 60°) = (0°, -99.2392°)`; however, `cypx2s` always selects the degenerate `theta = 0` root when `mu = -1`, returning `(0°, 0°)` for every finite `y`.

`casa-rs` solves the non-trivial second branch `2 * atan(y / lambda)` for `mu == -1` so `CYP(-1, lambda)` round-trips accurately.

## `CoordinateUtil::makeFourierCoordinate` uses `PC⁻¹` with diagonal `1/(N*cdelt)` on rotated/anisotropic grids (#3394)

- Status: casacore convention preserved in `casa-rs` for CASA 6.7.6.14 parity (`casa_coordinates::coordinate_system::fourier`)
- Affected code: casacore `coordinates/Coordinates/CoordinateUtil.cc` (`makeFourierCoordinate`)

Casacore forms the Fourier coordinate transform with `PC⁻¹` and diagonal `cdelt_i' = 1 / (N_i * cdelt_i)` rather than the exact physical dual matrix `D⁻¹ (PC⁻¹)ᵀ N⁻¹` when axes are both rotated and anisotropically scaled. `casa-rs` preserves casacore's convention for CASA 6.7.6.14 parity (`test_image_fft.py`).

## `MCDirection::doConvert` `R_COMET` cancels ~99.7% of topocentric parallax on geocentric `ICRS`/`J2000`/`B1950` ephemeris tables (#3394)

- Status: casacore bug; `DirectionRef::APP` parallax fixed in `casa-rs`, `ICRS`/`J2000` CASA parity preserved pending owner decision (`casa_core::measures::ephemeris`)
- Affected code: casacore `measures/Measures/MCDirection.cc:440-445`, `measures/Measures/MeasComet.cc:273-295` (`5db71fff`)

`MeasComet::initMeas` sets `mtype_p` to the table's `posrefsys` (`ICRS`, `J2000`, or `B1950`) even when the table is geocentric (`GeoDist == 0`). `MCDirection::doConvert` only skips `deapplyAPPtoTOPO` when `comID == MDirection::APP`, so for geocentric `ICRS`/`J2000`/`B1950` comet tables it adds `+observer_app / distance` in `posrefsys` before converting to `APP` and subtracting `-observer_app / distance`, cancelling ~99.7% of physical topocentric parallax.

`casa-rs` skips `+observer_app` when `reference == DirectionRef::APP` (matching `MCDirection.cc:441` and physical parallax) while retaining the existing `ICRS`/`J2000` route for CASA T41 oracle parity pending an owner decision.

## `UVWMachine` cross-frame `rot4_p` (`project=true`) mixes raw angles across frames and omits zero-denominator guard (#3394)

- Status: casacore bug; currently preserved in `casa-rs` pending owner decision (`casa_core::measures::uvw_machine`)
- Affected code: casacore `measures/Measures/UVWMachine.cc:258-265` (`5db71fff`)

When `project=true` and `in` and `out` have different reference frames, `UVWMachine::init` forms `rot4_p` from raw `out_p.ra - in_p.ra` without first converting `in_p` to `out_p`'s frame (`outin_p`), yielding `x(2, 2) = -0.054872` (~18× blowup and sign flip) instead of `1.0` for the identical sky point expressed in `J2000` vs `GALACTIC`, and divides by `x(2, 2)` without checking for `0` at 90° separation.

`casa-rs` currently preserves casacore's `rot4_p` arithmetic for CASA 6.7.6.14 parity and documents the 90° singularity pending an explicit owner decision.

## `MeasMath::applyJ2000toB1950` unbounded fixed-point loop hangs on extreme epochs (#3394)

- Status: casacore bug corrected in `casa-rs` (`casa_core::measures::casacore_frames`)
- Affected code: casacore `measures/Measures/MeasMath.cc:490-495` (`5db71fff`)

`applyJ2000toB1950` iterates `do { ... } while (VPOS4.radius() > 1e-12);` without an iteration cap. At extreme epochs such as `epo = 420_000` Julian centuries, the iteration enters a permanent limit cycle and hangs indefinitely.

`casa-rs` caps `j2000_to_b1950` at 64 iterations (astronomical epochs converge in 2–19 iterations), guaranteeing termination while keeping identical results across all physical epochs.

## `MeasMath::applyETerms`/`deapplyETerms` default argument `epo = 2000.0` inflates E-terms 12× on `B1950 <-> APP` (#3394)

- Status: casacore bug preserved in `casa-rs` for CASA parity (`casa_core::measures::casacore_frames`)
- Affected code: casacore `measures/Measures/MeasMath.h:174-175` (`5db71fff`)

`applyETerms` and `deapplyETerms` declare `double epo = 2000.0` even though the parameter is in Julian centuries from J2000 (`0.0`), not calendar years. Callers such as `applyPrecNutatB1950` / `deapplyPrecNutatB1950` that omit `epo` evaluate E-terms at `+200,000` years, inflating them by ~12× (`4.1″` instead of `0.34″`). `casa-rs` preserves this value where required for casacore parity.

## `PBMath::WSRT`/`WSRT_LOW` evaluates `cos^4` voltage (`cos^8` power) instead of physical `cos^3` (`cos^6`), plus `IRAM30M` and `0.5 GHz` quirks (#3394)

- Status: CASA 6.7.6.14 bug and dispatch quirks preserved in `casa-rs` for parity (`casa_numerics::primary_beam`)
- Affected code: CASA `synthesis/TransformMachines/PBMath.cc` (`initByTelescope`, `whichCommonPBtoUse`), `PBMath1DCosPoly.cc` (`fillPBArray`)

`PBMath.cc` constructs `WSRT` and `WSRT_LOW` with 4-element `coeff = [0, 0, 0, 1]` and `scale = [0, 0, 0, 0.01891]` (high) / `0.01830` (low) with `isThisVP = True`, while `PBMath1DCosPoly::fillPBArray` raises each cosine to power `j + 1` (1-based) instead of `j` (0-based). Index `j = 3` therefore evaluates `cos^4(scale * r)` in voltage (`cos^8` in power) rather than WSRT's physical `cos^3` voltage / `cos^6` power beam (~15% power difference at `r = 19.668 arcmin*GHz` at `1.4 GHz`, confirmed on the pinned CASA 6.7.6.14 fixture `sm_default_beams_casa.json.gz`: CASA gives `P = 0.56768`, matching quantized `cos^8 = 0.56761` vs physical `cos^6 = 0.65382`). In addition, CASA assigns `IRAM30M` the 15 m / 1 m `IRAMPDB` Airy profile and routes exact `0.5 GHz` `WSRT` to `WSRT` high while `< 0.5 GHz` and `(0.5, 0.8) GHz` route to `WSRT_LOW`.

`casa-rs` reproduces all three behaviors in `primary_beam::{defaults,mod,tabulated}` for CASA 6.7.6.14 parity.

## `CasaImageBeamSet::_transformEllipseByScaling` produces `0/0 = NaN` and severe cancellation near `r == t` (#3394)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs` (`casa_numerics::elliptical_gaussian`)
- Affected code: casatools `imageanalysis/ImageAnalysis/CasaImageBeamSet.cc` (`_transformEllipseByScaling`)

`_transformEllipseByScaling` computes `j1 = (signed + disc) / disc / 2` and `k1 = (j1*r + j1*t - t) / (2*j1 - 1)`. When `r == t` (for example, a `45°` beam scaled against a circular reference, or any pair with `a / x_scale² == c / y_scale²`), `2*j1 - 1 == 0` evaluates `0/0 = NaN`; when `r == t && s == 0` (exact circle), `disc == 0` yields `0/0 = NaN`; at `45° + 1e-16`, catastrophic cancellation yields `8.0 × 5.66` instead of `12.0 × 6.0`.

`casa-rs` preserves CASA's exact formula where well-conditioned (`|2*j - 1| > 1e-8`) and falls back to exact scale-normalized covariance eigen-decomposition at or near the singularity.

## `CasaImageBeamSet::getCommonBeam` unwrapped `relative_angle` mirrors tilt and bloats beams across the `±90°` PA branch cut (#3394)

- Status: CASA 6.7.6.14 bug; fallback-wrapped in `casa-rs` (`casa_numerics::elliptical_gaussian`), unconditional wrap pending owner decision
- Affected code: casatools `imageanalysis/ImageAnalysis/CasaImageBeamSet.cc` (`getCommonBeam`, `_transformEllipseByScaling`)

`getCommonBeam` passes unwrapped `diff = pa2 - pa1 ∈ (-π, π)` to `_transformEllipseByScaling`, which chooses the sign of `acos(sqrt(j))` using `theta >= 0`. Whenever `|diff| > π/2` (such as beams at `-70°` and `+70°`, only `40°` apart across East–West), the scaled ellipse tilts the opposite way (`-45.3°` instead of `+85.3°`) and CASA's unbounded `1.001` growth loop bloats it up to 490× (`21.63" × 11.21"` vs optimal `13.27" × 6.88"`, `2.66×` excess area; confirmed on CASA 6.7.6.14 `casa_test_638` at `rel = +96.48°`).

`casa-rs` retains CASA parity when `growth <= 8` succeeds and falls back to `normalize_position_angle(relative_angle)` whenever CASA's wrong-sign branch exhausts `growth_left = 8`, eliminating spurious `Err(NoEnclosure)` failures across `±90°`.

## WCSLIB 8.4 `celset` polar shortcut (`fabs(cos_dp * cos_d0) < 1e-10`) causes 60°–180° RA errors near poles (#3394)

- Status: WCSLIB 8.4 bug corrected in `casa-rs` (`casa_coordinates::direction`)
- Affected code: WCSLIB 8.4 `cel.c` (`celset`), reproduced via `astropy.wcs`

When `|cos(delta_p) * cos(delta_0)| < 1e-10`, WCSLIB 8.4 `celset` switches prematurely to the exact polar shortcut even when neither `delta_p` nor `delta_0` is `±90°`. For `COD(89.9995°, 0.0001°)` at `CRVAL = [45°, 89.9995°], LONPOLE = 60°, LATPOLE = 0°`, `cos_dp * cos_d0 = 7.62e-11` trips the shortcut and maps `CRPIX` to `RA = 345.0°` (60.0° error); for `CAR` at `CRVAL = [45°, 89.999999999°], LONPOLE = 0°`, `CRPIX` maps to `RA = 225.0°` (180.0° error).

`casa-rs` checks exact `cos_d0 == 0.0` / `cos_dp == 0.0` and evaluates Calabretta & Greisen eq. (10) in homogeneous cancellation-free `atan2` form.

## WCSLIB 8.4 `celset` ignores `LATPOLE ∈ (-90°, +90°)` when `theta_0 = 0°, delta_0 = 0°, LONPOLE = ±90°` (#3394)

- Status: WCSLIB 8.4 bug avoided in `casa-rs` (`casa_coordinates::direction`)
- Affected code: WCSLIB 8.4 `cel.c` (`celset`), reproduced via `astropy.wcs`

For `CAR` with `CRVAL = [0°, 0°], LONPOLE = 90°, LATPOLE = 30°`, WCSLIB 8.4 returns `euler = [270°, 0°, 90°]` (`delta_p = +90°`, `latpreq = 1`), contradicting Calabretta & Greisen (2002) §2.3 (`delta_p = LATPOLE = 30°`, `latpreq = 2`). `casa-rs` (`compute_native_pole`) follows Paper II §2.3 directly.

## casacore `DirectionCoordinate::setLinearTransform` rejects invertible 90°-rotated non-unit PC matrices (#3394)

- Status: casacore bug preserved in `casa-rs` for `coordsys` parity (`casa_coordinates::direction`)
- Affected code: casacore `coordinates/Coordinates/DirectionCoordinate.cc` (`setLinearTransform`)

Because casacore normalizes PC rows using `sign(pc(i, i))`, valid invertible 90°-rotated non-unit matrices such as `[[0, 2], [1, 0]]` (`det = -2`) fail with `"Linear transformation matrix is singular"` (reproduced in CASA 6.7.6.14 `test_coordsys_linear_transform.py`). `casa-rs` preserves this check in `with_normalized_pc_matrix` for `coordsys` API parity.

## `VisModelData::putModel` double-counts overlapping entries on shared `SOURCE` rows and `addToRec` uses substring/single-pass relabeling (#3394)

- Status: CASA 6.7.6.14 bugs corrected in `casa-rs`; `clearModel` dangling MAIN pointer preserved for parity (`casa_ms::virtual_model`)
- Affected code: CASA `synthesis/TransformMachines2/VisModelData.cc` (`putModel`, `addToRec`, `removeFTFromRec`, `clearModel`, `deleteDiskImage`)

When `incremental = false` writes a new model key onto a `SOURCE` row shared by multiple fields, `VisModelData::putModel` (`firstSourceRowRecord`) appends without pruning overlapping entries from the shared row, causing 2× flux double-counting. In addition, `addToRec`/`removeFTFromRec` match fields by substring `contains("ft_")` / `contains("cl_")` and relabel in a single pass that can collide on out-of-order entries, and `deleteDiskImage` deletes any `diskimage` path regardless of directory. `casa-rs` prunes overlapping entries on non-incremental shared-SOURCE puts, matches exact `ft_<digits>`/`cl_<digits>` prefixes with two-pass collision-free relabeling, and restricts grid deletion to non-symlink `FT_MODEL*` tables inside MS/SOURCE directories while preserving CASA's `clearModel` dangling MAIN pointer behavior for parity.

## `DerivedMC::MSCalEngine` converts dynamic non-model `FIELD.PHASE_DIR` at MJD 0 on row 0 and omits negative ID bounds checks (#3394)

- Status: casacore bugs corrected in `casa-rs` (`casa_ms::derived`)
- Affected code: casacore `derivedmscal/DerivedMC/MSCalEngine.cc:216,220,232,238-248` (`5db71fff`)

For dynamic non-model direction references (`AZEL`, `HADEC`, `APP`, `TOPO`, `ITRF`), `dir.isModel()` is `false`, so `MSCalEngine::setData` converts `FIELD.PHASE_DIR` to J2000 at line 241 before calling `itsFrame.resetEpoch(epoch)` at line 254, evaluating the first row against the default `MEpoch()` = MJD 0 (1858-11-17). Separately, `AlwaysAssert(antId < int(itsAntPos[calInx].size()))` and `AlwaysAssert(fieldId < int(itsFieldDir[calInx].size()))` omit `>= 0` checks, permitting out-of-bounds negative indexing into `std::vector`.

`casa-rs` converts non-model dynamic field directions using `FIELD.TIME` (in `FIELD.TIME`'s own `EpochRef`) and rejects negative `FIELD_ID`, `ANTENNA1`, and `ANTENNA2` values cleanly. Note also that `MSCalEngine::getNewUVW` (`UVW_J2000`) uses baseline sign `pos2 - pos1`, opposite to `MAIN.UVW` / `MSUVWGenerator` / `FixVis::calc_uvw` (`pos1 - pos2`); `casa-rs` preserves both conventions.

## `MSDerivedValues::setRestFrequency` off-by-one OOB read and broken `operator=` (#3394)

- Status: verified upstream casacore bugs (not ported to `casa-rs`)
- Affected code: casacore `ms/MSOper/MSDerivedValues.cc:49-59,135-139` (`5db71fff`)

`MSDerivedValues::setRestFrequency` checks `static_cast<unsigned int>(whichline) <= restFreqVec.nelements()` instead of `<`, allowing an out-of-bounds read at `restFreqVec[restFreqVec.nelements()]`. `MSDerivedValues::operator=` copies only `antenna_p`, `mount_p`, and `radialVelocityType_p` before calling `init()`, silently dropping antenna positions, observatory position, field center, MS handle, and rest frequency.

## `AntennaResponses` uses signed `fmod` on 0°-crossing azimuth sectors and `VPManager`/`PBMath` have `DEFAULT`, `NRAO140FT`, `setpbgauss`, and `vpRecIsIdentical` defects (#3394)

- Status: CASA 6.7.6.14 bugs corrected in `casa-rs` (`AntennaResponses` modulo, `DEFAULT`, `vpRecIsIdentical`), with `setpbgauss` halving and `NRAO140FT`->`UNKNOWN` canned list preserved for parity (`casa_ms::voltage_pattern`)
- Affected code: CASA `synthesis/MeasurementComponents/AntennaResponses.cc:338-347,612-616`, `synthesis/TransformMachines/PBMath.cc:90-95,785-922,1138-1730`, `synthesis/MeasurementComponents/VPManager.cc:549-552,1648-1663`, `gcwrap/tools/synthesis/vpmanager_cmpt.cc:1011`

- `AntennaResponses::getRowAndIndex` and `getAntennaTypes` evaluate C `fmod(azel(0) - azelMin(0), 360.)` and `fmod(azelMax(0) - azelMin(0), 360.)`, returning negative remainders whenever `azel(0) < azelMin(0)` or `azelMax(0) < azelMin(0)`. Any 0°-crossing azimuth sector such as `[350°, 10°]` yields `modAzMax = -340°`, making `0. <= modAz && modAz <= modAzMax` unsatisfiable for every azimuth. `casa-rs` uses Euclidean modulo (`rem_euclid(TAU)`).
- `PBMath::pbMathInterfaceForCommonPB` omits `case PBMath::DEFAULT:` even though `VPManager::setcannedpb` stores `commonpb = "DEFAULT"`, throwing `AipsError("Unrecognized CommonPB Type")`; `casa-rs` resolves `"DEFAULT"` to `telescope`.
- `PBMath::nameCommonPB` omits `case PBMath::NRAO140FT:`, falling into `"UNKNOWN"`, so `VPManager::reset` registers `"UNKNOWN"` rather than `"NRAO140FT"`.
- `VPManager::setpbgauss` halves `halfwidth` (documented as HWHM) when `isthispb == "PB"`, evaluating a 20′ HWHM power beam as 10′ HWHM; `casa-rs` preserves this halving for parity with saved CASA `.vp` tables.
- `VPManager::vpRecIsIdentical` reads `Int` field `"isVP"` via `rec0.asBool("isVP")`, coercing all nonzero `PBClass` codes (`AIRY=2`, `GAUSS=3`, etc.) to `true`; `casa-rs` compares full record equality. `vpmanager_cmpt.cc:1011` also compares `currObsName == obsnameV(iIm)` to itself instead of `obsnameV(iIm - 1)`, making `currBeamId` increment monotonically across observatories.

## `MSFitsOutput` conflates `DATA_DESC_ID`/`SPECTRAL_WINDOW_ID`, reads OOB on 1-channel ALMA SPWs, and corrupts packed `BASELINE` on high subarrays (#3394)

- Status: casacore bugs corrected in `casa-rs` (`spwidMap`, 1-channel ALMA/bandwidth, `handleSysCal` row skip, non-destructive staging, `separate_baselines`); `AIPS GC` header quirks and `MEpoch::UTC` GST input currently preserved for CASA parity (`casa_ms::fits_visibility`)
- Affected code: casacore `msfits/MSFits/MSFitsOutput.cc:154,176-179,441,449,849,885,1251-1252,1261,1395,1445-1450,1498-1502,2120,2198,2240,2245,2780-2790` (`b9d4b79a`)

- `MSFitsOutput` constructs `spwidMap` keyed by `SPECTRAL_WINDOW_ID` and then indexes it by `DATA_DESC_ID` in `_writeMain`, corrupting or reading out of bounds whenever `DATA_DESC_ID != SPECTRAL_WINDOW_ID`. `casa-rs` maps `DATA_DESC_ID -> SPECTRAL_WINDOW_ID` explicitly.
- `_writeFQ` reads `freqs(1) < freqs(0)` without checking `freqs.nelements() > 1` for `ALMA`, reading out of bounds on 1-channel SPWs; `_writeMain` single-channel fallback reads `totalbw(0)` instead of `totalbw(s)`. `casa-rs` checks `window.increment < 0.0` and reads each SPW's own bandwidth.
- Packed `BASELINE = ant1 * 256 + ant2 + array * 0.01` written as `f32` overflows into `ANTENNA2` for `array >= 100` or `array < 0` and loses subarray precision on 24–29% of subarrays when `ant1 >= 128 && array > 0`. `casa-rs` switches to separate `ANTENNA1`/`ANTENNA2`/`SUBARRAY` parameters when `max_antenna >= 256 || max_array >= 100 || (max_array > 0 && max_antenna >= 128)`.
- `handleSysCal` applies an unfiltered row index `i` (`syscal.nodeRownr() >= int(i)`) after antenna filtering, skipping the wrong rows when unused antennas precede row `i` (`casa-rs` computes `skip` before filtering), and `MSFitsOutput::writeFitsFile` deletes an existing destination before writing on `overwrite=true` (`casa-rs` writes to a sibling staging file before atomic rename).
- `_writeGC` writes `REF_PIXL = double(1 + refPixelFreq)` despite `refPixelFreq` already being 1-based (making `REF_PIXL = CRPIX4 + 1`), hardcodes `STK_1 = -5`, and writes unselected `NO_CHAN`; `_writeAN` passes `MEpoch::UTC` where its comment says `IAT=0` for `GSTIA0`. `casa-rs` currently preserves these header conventions for CASA parity.

## `TabularCoordinate` monotonicity off-by-one and `StokesCoordinate`/`QualityCoordinate` truncation of negative pixels (#3394)

- Status: casacore quirks; reversed-first-interval and `(-1.5, -0.5] -> 0` truncation preserved for CASA parity while rejecting flat `world[0] == world[1]` (`casa_coordinates::{tabular,stokes,quality}`)
- Affected code: casacore `coordinates/Coordinates/TabularCoordinate.cc`, `StokesCoordinate.cc`, `QualityCoordinate.cc`

- `TabularCoordinate`'s monotonicity check loop begins at interval `i = 1`, permitting the first interval `(0 -> 1)` to run opposite to the rest of the table (`[0, 2, 5] -> [10, 7, 30]`) and failing to reject `world[0] == world[1]` on tables of length `>= 3`. `casa-rs` preserves reversed-first-interval parity (`test_coordsys_tabular.py`) while rejecting exact duplicate `world[0] == world[1]`.
- `StokesCoordinate::toWorld` and `QualityCoordinate::toWorld` compute `Int(pixel + 0.5)` (truncation toward zero), mapping negative pixels in `(-1.5, -0.5]` (such as `-1.0`) to index `0` instead of out-of-range. `casa-rs` preserves this truncation for CASA 6.7.6.14 parity while rejecting negative values below `-0.5` after truncation (`< 0.0`) and non-finite inputs cleanly.

## Vendored CFITSIO `ffgcls2` stack buffer overflow on `-TSTRING`, `ffmbyt(IGNORE_EOF)` zero-fill, and `ffainit` `rowlength == 0` bypass (#3394)

- Status: upstream CFITSIO bugs mitigated in `casa-rs` (`casa_images::fits_table`)
- Affected code: vendored `fitsio-sys-0.5.7/ext/cfitsio/getcols.c:808,838-849,916`, `fitscore.c:4892,4902,5655-5694`, `buffers.c:804`

- `ffgcls2` allocates a fixed 28,800-byte stack buffer `cbuff[DBUFFSIZE / sizeof(double)]`. For `-TSTRING` (`1PA`/`1QA` variable-length heap strings), `ffgcprll` sets `*twidth = nelem = 1`, bypassing the `COL_TOO_WIDE` check (`(DBUFFSIZE - 1) / 1 != 0`). `ffgcls2` then overwrites `twidth = repeat` and copies `repeat` bytes straight into `cbuff`, smashing the C stack whenever any heap string exceeds 28,800 bytes. `casa-rs` bypasses `ffgcvs`/`ffgcls2` for heap strings in `Column::text`, validating the heap descriptor and reading raw bytes directly into a Rust `Vec<u8>` via `ffgextn`.
- `ffgextn` seeks using `ffmbyt(..., IGNORE_EOF)`, silently zero-filling reads past physical EOF rather than reporting EOF on truncated/corrupt FITS tables. `casa-rs` probes the final declared HDU/cell byte with `ffghadll` + `ffmbyt(..., REPORT_EOF)` before allocating buffers.
- `ffainit` guards ASCII table `BAD_TBCOL` and `COL_TOO_WIDE` checks with `(fptr->Fptr)->rowlength != 0`, admitting huge `TFORM` widths on `NAXIS1 = 0` ASCII tables, and `ffgtbb` divides by `rowlength` (`SIGFPE`) when `NAXIS1 = 0` on binary tables. `casa-rs` validates both binary and ASCII column byte extents against `NAXIS1` in `Column::read`.

## `CoordinateSystem` `Coordinate::toMix`, `makeWorldAbsolute`, and `Projection` short-vector quirks (#3394)

- Status: casacore quirks preserved for CASA 6.7.6.14 parity (`casa_coordinates::coordinate_system::{edit,mapped}`)
- Affected code: casacore `coordinates/Coordinates/Coordinate.cc::toMix`, `CoordinateSystem.cc::makeWorldAbsolute`, `Projection.cc`

- `Coordinate::toMix` ignores off-diagonal `PC` linear coupling: for mixed pixel/world inputs on a coupled `LinearCoordinate`, it substitutes `crval` on unknown world axes, calls `toPixel`, and overwrites known pixel axes rather than solving the coupled linear system. Preserved in `mapped::mixed` (`test_coordsys_mixed_transform.py`).
- `CoordinateSystem::makeWorldAbsolute` injects absolute `worldReplace` values into hidden direction axes when converting relative offsets to absolute coordinates. Preserved in `mapped::offsets` (`test_coordsys_transform_relative.py`).
- `Projection(type, params)` resizes short parameter vectors to default length without preserving supplied prefix elements. Preserved in `edit::apply_casa_projection_defaults` (with `CYP`, `CEA`, and `HPX` defaults added).

## Casacore LEL `D`-exponent mantissa truncation and `ImageOpener` manifest leniency (#3394)

- Status: casacore quirks preserved in CASA tool-parity modes (`casa_images::{expr_file,expr_parser}`)
- Affected code: casacore `images/Images/ImageExprGram.ll`, `ImageOpener.cc::openImageExpr`

- Casacore's LEL lexer recognizes `d`/`D` exponent markers as double-precision literals, but its numeric conversion consumes only the leading mantissa (e.g., `1.5d2` evaluates to `1.5` instead of `150.0`). Preserved in `casa_scalar_literals = true` mode for CASA tool parity; native `expr_parser::parse_image_expr` evaluates `1.5d2` as `150.0`.
- `ImageOpener::openImageExpr` ignores unknown `Version` and `DataType` fields in `imageexpr.json`, consuming only `ImageExpr` and optional `MiscInfo`. Preserved in `expr_file::read_tool_manifest` (`test_image_saved_metadata.py`, `test_image_mixed_masks.py`), while `expr_file::read_info` validates `Version == 1` and `DataType`.

## Renaming a shared paged mask leaves dangling region references (#3020)

- Status: CASA 6.7.6.14 bug avoided in `casa-rs`
- Affected code: `casatools/casacore/images/Regions/RegionHandlerTable.cc`, `casatools/casacore/lattices/LRegions/LCPagedMask.cc`

In CASA 6.7.6.14, renaming a paged mask that is referenced by multiple region/image entries can leave dangling table references pointing at the old mask name. `casa-rs` updates/validates paged mask references consistently so renames do not orphan shared mask entries.

## `image.setmiscinfo` aborts and desynchronizes `logtable` on read-only `0444` images (#3392)

- Status: CASA 6.7.6.14 crash/desync avoided in `casa-rs`
- Affected code: `casatools/casacore/tables/Tables/Table.cc` / `image.setmiscinfo`

In CASA 6.7.6.14, calling `image.setmiscinfo` on a POSIX `0444` read-only image triggers a deferred `table.dat` flush abort (`libc++abi`) and can leave `logtable` desynchronized from the image metadata. `casa-rs` refuses mutation of POSIX `0444` read-only tables cleanly up front without leaving partial writes or aborting the process.

## `phaseshift` fails in `ArrayColumn::setShape` on channel selection (#2959)

- Status: CASA 6.7.6.14 bug corrected in `casa-rs`
- Affected code: `casatools/src/code/mstransform/MSTransform/MSTransformManager.cc` (`ArrayColumn::setShape`)

When `phaseshift` is invoked with a channel selection that changes the per-row spectral shape, CASA 6.7.6.14 can fail inside `ArrayColumn::setShape`. `casa-rs` writes the selected channel shape consistently when constructing the output MeasurementSet.

## `FRACTILE` with a `NaN` fraction invokes C++ UB via `size_t(NaN)` (#3215)

- Status: casacore C++ UB avoided in `casa-rs` (`casa-tables` TaQL `FRACTILE`)
- Affected code: `casatools/casacore/lattices/LatticeMath/LatticeFractile.tcc` / TaQL `FRACTILE`

Passing `NaN` as the fraction argument to `FRACTILE` casts `NaN` to `size_t` in C++ (undefined behavior). `casa-rs` rejects non-finite `FRACTILE` fractions cleanly with an error before index conversion.

## `qa.quantity("2020-01-01T")` falls back to numeric `2020` with unit `"-01-01T"` (#3071)

- Status: CASA 6.7.6.14 parsing bug rejected in `casa-rs` (`casa_core::quanta::read`)
- Affected code: `casatools/casacore/casa/Quanta/Quantum.tcc` / `Quantity::read`

In CASA 6.7.6.14, calling `qa.quantity("2020-01-01T")` with an incomplete ISO timestamp falls back to parsing the leading digits as numeric value `2020` with bogus unit `"-01-01T"` instead of failing. `casa-rs` uses checked signed calendar arithmetic (`calendar_mjd`, `get_uint_checked`) and rejects incomplete ISO strings and trailing garbage cleanly.

## `MeasJPL::doInitMeas` conflates `RADS`/`ASUN` bounds and truncates `MJD0`/`dMJD` (#3065)

- Status: casacore bug corrected in `casa-rs` (`casa_measures::planet`)
- Affected code: `casatools/casacore/measures/Measures/MeasJPL.cc:174-194` (`MeasJPL::doInitMeas`)

`MeasJPL::doInitMeas` tests `RADS > 6e5 || ASUN > 6e5` but then uses `RADS` unconditionally, and truncates `MJD0` and `dMJD` through `Int(...)`. `casa-rs` validates bounds explicitly, requires `Rows == 3` and `Columns == 13`, and performs O(1) endpoint-only ISM MJD validation without truncating floating-point epochs.

## `MeasIERS::get` drops `dUT1` on the exact final predicted row (#3070)

- Status: parity handoff documented in `casa-rs` (`casa_measures::interp`)
- Affected code: `casatools/casacore/measures/Measures/MeasIERS.cc:103` (`MeasIERS::get`)

`MeasIERS::get` uses a strict `< mjds.last()` comparison, returning `dUT1 = 0.0` on the exact final predicted EOP row (for example MJD `61438.0`). For the last measured UTC day, `casa-rs` retains a single inline predicted-bracket handoff matching CASA 6.7.6.14's `MeasIERS::get` transition while preserving prior-day measured interpolation and hashing the handoff in `scientific_state_identity`.

## `ScalarMeasColumn` leaks last-row frames and mishandles malformed variable-offset descriptors (#3323)

- Status: casacore bugs corrected in `casa-rs` (`casa_ms::columns::frequency_columns`)
- Affected code: `casatools/casacore/measures/TableMeasures/ScalarMeasColumn.tcc` (`RefOffMsr` / variable-offset resolution)

On integer-reference variable-offset columns, CASA 6.7.6.14's `ScalarMeasColumn` reuses a shared handle so a later row's frame can leak into earlier lookups. It also crashes (exit 255) on self-referential offset cycles, silently falls back from `BOGUS` to `LSRK` in `RefOffMsr`, and silently ignores non-record nested descriptors such as `offset: 42`. `casa-rs` isolates variable-offset frames per row with zero-clone borrowed `MEASINFO`/`QuantumUnits` parsing and rejects cycles and malformed descriptors cleanly.

## `BiweightStatistics` leaves the iteration-1 cutoff range stale after initial scale refinement (#3394)

- Status: upstream casacore C++ bug; preserved in `casa-rs` (`casa_lattices::robust_statistics::biweight_location_scale`) for CASA scientific parity pending owner decision
- Affected code: `casacore/scimath/StatsFramework/BiweightStatistics.tcc` (verified on CASA 6.7.7-19 `image.statistics(algorithm="biweight", ...)` on Float64 images)

`BiweightStatistics` initializes `location_0 = median(x)`, `scale_0 = 1.482602218505602 * MAD(x)`, and cutoff half-width `spread_0 = 6.0 * scale_0`. For `niter >= 0`, it refines `scale_1 = _computeScale(loc_0, scale_0, spread_0)` before iteration 1 but does not update `spread` to `6.0 * scale_1` until the end of iteration 1. Consequently, iteration 1 filters samples against `|x - loc| < 6.0 * scale_0` while normalizing weights by `u = (x - loc) / (6.0 * scale_1)`. When `scale_1 < scale_0`, outliers with `|u| > 1` (such as `40.0` in `[0.0]*10 + [0.125, -0.125] + [5.0]*5 + [-5.0]*5 + [20.0, 30.0, 40.0]`, where `|u| ≈ 1.183`) pass the stale filter and receive positive Tukey weight `(1 - u^2)^2 ≈ 0.159` (`niter=1`: CASA `mean = 0.7289141671327312`, `sigma = 4.391034467785838` vs consistent-window `location = 0.4458363539479293`, `scale = 4.617274825001643`). When `scale_1 > scale_0`, inliers with `|u| < 1` (such as `55.0` in `[-10.0, -5.0, -1.0, 0.0, 0.0, 0.0, 1.0, 5.0, 10.0, 20.0, 25.0, 55.0]`, where `|u| ≈ 0.855`) are excluded on iteration 1 (`niter=1`: CASA `mean = 3.330444960586367`, `sigma = 11.011415673289978` vs consistent-window `location = 3.6877242032731763`, `scale = 12.426203946599`). `casa-rs` matches CASA 6.7.7-19 to `< 3e-15` across `niter = -1, 0, 1, 2, 3, 10` for scientific parity.

## `MCDirection::doConvert` (`R_PLANET`) double-counts Earth–EMB offset for the Moon (#3394)

- Status: upstream casacore C++ bug; preserved in `casa-rs` (`casa_measures::planet`) for CASA scientific parity pending owner decision
- Affected code: `casatools/casacore/measures/Measures/MCDirection.cc` (`R_PLANET` branch for `MeasJPL::MOON`; verified on CASA 6.7.7-19 with DE200)

In JPL DE200, body 9 (`MOON`) is stored as the geocentric vector `r_M - r_E`, while body 2 (`EARTH` / EMB) is the solar-system-barycentric Earth–Moon barycenter `r_EMB = r_E + (r_M - r_E) / (1 + EMRAT)`. To form the Moon's barycentric position at emission time, casacore adds `moon + emb` instead of `moon + earth`. Subtracting `earth` at reception leaves an extra `1 / (1 + EMRAT) ≈ 1.215%` (~4,700 km) of geocentric distance, shifting topocentric parallax by ~31–40 arcseconds (reproduced on CASA 6.7.7-19 at VLA: TDB MJD `58001.0` shifts `TOPO` by `40.4998"`, and TDB MJD `60000.5` shifts `TOPO` by `31.3337"` relative to `moon + earth`; at WSRT perigee UTC MJD `55418.55`, CASA yields `0.012597 rad` vs physical `0.012752 rad`, a `32"` deficit). `casa_measures::planet` retains `body + barycentre` for exact DE200 CASA parity (`~2e-14` rad in `JNAT`, `< 1e-4"` in `TOPO`), while `casa_core::measures::direction::named` (`resolve_solar_system_body_with_distance`) uses `sofars::eph::moon98`'s true geocentric vector directly.

## `MCDirection::doConvert` (`R_PLANET`) solar gravitational deflection limb guard has inverted sign (#3394)

- Status: upstream casacore C++ bug; non-singular conjunction parity preserved in `casa-rs` (`casa_measures::planet`) with exact-alignment zero-denominator guard
- Affected code: `casatools/casacore/measures/Measures/MCDirection.cc` (`R_PLANET` relativistic solar deflection guard; verified on CASA 6.7.7-19 with DE200)

With `earth_unit` pointing Sun to Earth and `direction` pointing Earth to Body, a body behind the Sun has `dot(direction, earth_unit) ≈ -1`, whereas a body at opposition has `dot(direction, earth_unit) ≈ +1`. Casacore guards solar deflection with `abs(dot(direction, earth_unit) - 1.0) > 1.0 - cos(rads / earth_dist)` instead of `abs(dot + 1.0) > ...`. This skips deflection at opposition (where it is already zero) and applies divergent deflection straight through the solar disk where `1 + dot(body_unit, earth_unit) -> 0` (reproduced on CASA 6.7.7-19: `VENUS` at TDB MJD `57545.9`, 0.0146 deg from Sun center, receives `1.439e-4` rad = `29.68"` of deflection; `MARS` at `60266.25`, `JUPITER` at `60850.65`, and `MERCURY` at `58973.9` similarly receive `4.9e-6`–`1.3e-5` rad inside the 0.266 deg solar disk). `casa-rs` retains `(projection - 1.0).abs()` for exact CASA parity on non-singular conjunctions while adding a `1.0 + dot(body_unit, earth_unit) > 0.0` guard so exact alignment cannot divide by zero into `NaN`.

## `vishead` (`vishead_util.dict2direction_strs`) flattens 2-D polynomial `FIELD.PHASE_DIR` in C-order (#3394)

- Status: upstream CASA Python bug corrected in `casa-rs` (`casa_ms::header::format_digest`)
- Affected code: `casatasks/private/vishead_util.py` (`dict2direction_strs`, verified on CASA 6.7.7-19)

`dict2direction_strs` runs NumPy's default C-order `val = val.flatten()` with the comment `# So we don't have to do val[0][0][0] and val[1][0][0] for arrays`, then formats `val[0]` as longitude and `val[1]` as latitude. For a `FIELD.PHASE_DIR` cell with `NUM_POLY >= 1` (shape `(2, NUM_POLY + 1, 1)`), C-order flattening places `val[0, 1, 0]` (the first-order RA polynomial derivative) at index `1` instead of `val[1, 0, 0]` (the zero-order Declination), corrupting displayed Declinations in `vishead(mode='list')`. `casa-rs` indexes `[0, 0]` and `[1, 0]` directly for 2-D `PHASE_DIR` cells, matching CASA's documented intent.

## `MVPosition` corrupts WGS84 heights below `-10,000 m` and the geocenter (#3394)

- Status: upstream casacore C++ bug corrected in `casa-rs` (`casa_core::measures::position`)
- Affected code: `casatools/casacore/casa/Quanta/MVPosition.cc` & `measures/Measures/MCPosition.cc` (verified on CASA 6.7.7-19 `casatools.measures`)

`MVPosition` encodes negative WGS84 heights in `(-7e6, 0)` as vector length `h / 1e7 + 743.569` ∈ `(742.869, 743.569)` while `getLength()` only decodes `(743.568, 743.569)` = `(-10,000 m, 0)`. Consequently, `me.position('WGS84', '0rad', '0rad', '-50000m')` converted to `ITRF` returns `r = 6,378,880.564 m` (off by `50.74 km` from `6,328,137 m`), and `ITRF(0, 0, 0) -> WGS84` returns `h = +742.931186 m` instead of `-b = -6,356,752.314 m`. `casa-rs` stores signed WGS84 heights directly without sentinel corruption, computes exact `h = 0.0 m` at both poles and `h = -b` at the geocenter (round-tripping to ITRF `[0, 0, 0]`), and falls back to exact 60-step convex bisection near the equatorial evolute cusp where fixed-point iteration stalls.

## `MCDoppler` cancels large `GAMMA`, overflows large `RATIO`, and silently zeroes negative `RATIO` (#3394)

- Status: upstream casacore C++ bug corrected in `casa-rs` (`casa_core::measures::doppler`)
- Affected code: `casatools/casacore/measures/Measures/MCDoppler.cc` (verified on CASA 6.7.7-19 `casatools.measures`)

In CASA 6.7.7-19, `me.measure(me.doppler('GAMMA', '1e9'), 'RATIO')` cancels to `0.0 m/s` (true `5e-10 * c`) and `-> 'Z'` returns `inf` (true `(2e9 - 1) * c`); `me.measure(me.doppler('RATIO', '1e200'), 'BETA')` overflows `ratio * ratio` to `nan` (true `-c`) and `-> 'GAMMA'` returns `inf` (true `5e199 * c`); and unphysical inputs `me.measure(me.doppler('RADIO', '2.0'), 'BETA')` and `me.measure(me.doppler('RATIO', '-1.0'), 'BETA')` silently return `0.0 m/s` because `ratio = -1` squares to `+1` in `(1 - r^2) / (1 + r^2)`. `casa-rs` uses rationalized `GAMMA -> RATIO` and overflow-safe `RATIO -> BETA`/`GAMMA` formulas and rejects unphysical/non-finite Doppler domains with `MeasureError::ModelError`.

## `MeasMath::applyTOPOtoHADEC` shifts diurnal aberration along local zenith instead of local east (#3394)

- Status: upstream casacore C++ quirk; preserved in `casa-rs` (`casa_core::measures::direction::conversion`) for CASA scientific parity
- Affected code: `casatools/casacore/measures/Measures/MeasMath.cc` (`applyTOPOtoHADEC` / `deapplyTOPOtoHADEC`; verified on CASA 6.7.7-19 at WSRT MJD `55418.55`)

Casacore's `TOPO <-> HADEC` diurnal aberration shifts along the local zenith `s2c(LAST, geocentric_lat)` with amplitude `(2 * pi * r / 86400) * 1.0027379 / c` rather than along local east `cos(lat) * (-sin(LAST), cos(LAST), 0)` (differing from physical east by `~0.35"`). `casa-rs` retains casacore's formulation and agrees with CASA 6.7.7-19 to `~1e-6"` (1 µas).

## `qa.formxxx` wraps negative digit counts to `'00:00:nan'` (#3394)

- Status: upstream casacore C++ bug corrected in `casa-rs` (`casa_core::quanta::casacore::formxxx`)
- Affected code: `casatools/src/tools/quanta/quanta_cmpt.cc` (`ang_as_formatted_str`, `Int ndig = 6 + precision` passed as unsigned; verified on CASA 6.7.7-19)

In CASA 6.7.7-19, `qa.formxxx('12h', 'hms', -7)` wraps `6 + (-7) = -1` to an unsigned digit count and produces `'00:00:nan'`. `casa-rs` clamps `6 + precision + extra` via saturating arithmetic to `0..=300` (mapping negative counts to `0` = `STREAM_PRECISION`, matching `precision = -6` for `hms` / `-7` for `dms` without overflow or multi-gigabyte allocations).

## Casacore LEL drops invalid-scalar masks with unmasked lattices, asserts on scalar `iif` persistence, and has order-dependent `NaN` reductions (#3394)

- Status: upstream casacore C++ bugs corrected in `casa-rs` (`casa_images::image_expr::compiled`)
- Affected code: `casatools/casacore/lattices/LEL/LELCoordinates.cc:67`, `LELFunction1D.tcc`, and LEL scalar-lattice mask propagation (verified on CASA 6.7.7-19 `casatools.image.imagecalc`)

Reproduced in CASA 6.7.7-19 with 1-D float images `z = [1.0, -1.0]` (mask `[False, False]`), `x = [5.0, 6.0]` (unmasked), and `m = [5.0, 6.0]` (mask `[True, False]`):
1. `ia.imagecalc('iif((mean("z") > 0) && ("m" > 0), 1.0, 2.0)')` returns `mask = [False, False]`, whereas replacing masked `"m"` with unmasked `"x"` returns `vals = [1.0, 1.0], mask = [True, True]` (`hasmask = False`), dropping the invalid scalar mask of `mean("z") > 0`; similarly `mean("z") + "x"` and `iif(mean("z") > 0, "x", -"x")` silently produce unmasked zeros. `casa-rs` propagates 0-D scalar invalidity through Kleene 3-valued logic consistently regardless of whether the lattice operand carries a mask.
2. Persisting `iif(mask(mean("z") > 0), 1.0, 0.0)`, `iif(!(mean("z") > 0), 1.0, 2.0)`, or `iif(isnan(mean("z")), 1.0, 2.0)` to `outfile` aborts with `Failed AlwaysAssert !isNull()` at `LELCoordinates.cc:67`. `casa-rs` evaluates and persists scalar-derived `iif` expressions cleanly.
3. On unmasked `[1.0, NaN, 5.0]` vs `[NaN, 1.0, 5.0]`, CASA's `min`/`max`/`median` return `(1.0, 5.0, 5.0)` when `NaN` is in the middle vs `(NaN, NaN, NaN)` when `NaN` is first, because running extrema initialize to pixel 0 and use C++ `<`/`>`. `casa-rs` uses order-independent IEEE `minNum`/`maxNum` and `f64::total_cmp`.

## `importvla` archive framing and record-decoding defects (`nreal.cc`, `VLASDA`, `VLAADA`, `VLABaselineRecord`) (#3394)

- Status: `nreal.cc` framing bug corrected in `casa-rs` (`casa_vla::disk`); `VLASDA`/`VLAADA`/`VLABaselineRecord` quirks preserved in `casa_vla::record` for CASA parity
- Affected code: `casatools/src/code/nrao/VLA/nreal.cc:352-360`, `VLASDA.cc:765,791`, `VLAADA.cc:1392-1415`, `VLABaselineRecord.cc:640-644`

1. `nreal.cc::diskread_` computes `LastSize` from `LRSize % 26620` while omitting the 4-byte `TapeHeader`, under-reading valid records whose final payload satisfies `payload % 2048` in `2045..=2048` and mis-sizing exact multiples of `26620` as `26620` instead of `26624` (breaking 2048-byte sector alignment). `casa-rs` includes `PHYSICAL_RECORD_HEADER_SIZE` (4 bytes) in `disk_physical_record_size_for_payload` and validates `header.total == logical_len.div_ceil(26620)` (verified with 0 mismatches across `6,737` logical records in 3 real NRAO `AG189` archives).
2. `VLASDA::correlatedBandwidth` and `VLASDA::filterBandwidth` write `if ((cda == VLAEnum::CDA0) || (VLAEnum::CDA2))`, evaluating enum constant `CDA2` (`2`) as always true and always extracting the upper nibble `(byte & 0xf0) >> 4` even for `CDA1` and `CDA3`.
3. `VLAADA::u`/`v`/`w` read overlapping 8-byte ModComp `Double`s at 4-byte `Float` word offsets (words 28, 30, 32), incorporating the next coordinate's bytes into the lower 32 mantissa bits.
4. `VLABaselineRecord::ant1` combines `(byte[0] & 0xe0) >> 5` (bits `2..0`) with `(byte[1] & 0x03) << 2` (bits `3..2`), overlapping bit 2 instead of shifting by 3 and capping `ant1` at 15 rather than 31 (unused by `VLAFiller` and `casa-vla::importer`).

## `AtmProfile` humidity threshold, unbounded `hx`/`px` `SIGSEGV`, `rwat` boiling-point `NaN`, and `wgr0` overflow (#3394)

- Status: `relativeHumidityThreshold_ = 100%` quirk preserved in `casa-rs` (`casa_atmosphere::session::site_changed`) for `at.updateAtmProfile` parity; `mkAtmProfile` OOB read / `wgr0` overflow and `rwat` boiling-point `NaN` corrected in `casa-rs` (`casa_atmosphere::profile`)
- Affected code: `atmosphere/ATM/ATMProfile.cc:615`, `:1131-1133`, `:1653`, `:1698`, `:1738-1761`, `:1787` (verified on CASA 6.7.7-19 `casatools.atmosphere`)

1. `AtmProfile::updateAtmProfile` initializes `relativeHumidityThreshold_` to `Humidity(100., Percent::UnitPercent)` (`1.0`), so humidity-only updates within `±100%` (e.g., `20% -> 55%` or `20% -> 120%`) do not trigger a profile rebuild unless another weather parameter exceeds its threshold (reproduced: `ΔRH = +100.0%` did not rebuild; `ΔRH = +100.1%` rebuilt to `120.1%`). `casa-rs` preserves this threshold for `at.updateAtmProfile` parity.
2. `AtmProfile::mkAtmProfile` writes `if (fabs(next > 1.05 * px[typeAtm_ - 1][k]) && ...)` (misplacing the closing parenthesis of `fabs` around the boolean comparison), and advances `j` past the 20-element `hx`/`px` tables with no upper-bound check: at low ground pressure (`0.001 mbar`, `altitude = 90 km`, `maxAltitude = 100 km`), CASA 6.7.7-19 terminates with `SIGSEGV` (`rc = -11`). `casa-rs` aligns the comparison to `next > 1.05 * level` and bounds `reference_level < HX.len()`.
3. `AtmProfile::rwat` computes `e = 1.0 - (1.0 - u/100) * es / p`, which goes negative above water's boiling point at `ground_pressure` (e.g., `T = 400 K, P = 560 mbar, RH = 20%`), yielding negative ground water vapour and turning `log(v_layerWaterVapor)` and `getGroundWH2O()` into `NaN`. `casa-rs` refuses negative/non-finite ground water with `AtmosphereError::InvalidParameter`.
4. `AtmProfile::mkAtmProfile` computes `wgr0 = wgr * exp(alti / h0)` before multiplying by `exp(-height / (1000 * h0))`: when `alti / h0 > 709.78` (e.g., `altitude = 5000 m, h0 = 0.001 km`), `wgr0` overflows to `+inf` and `+inf * 0.0 = NaN` poisons thicknesses, temperatures, and water vapour from layer 1 onward. `casa-rs` falls back to overflow-free `ground_water * exp((altitude_m - height_m) / (1000 * h0))`.

## `FluxRep::isPhysical` / `SkyCompRep::isPhysical` returns `True` for real `NaN`, `±Inf`, and overflowing unphysical Stokes fluxes (#3394)

- Status: upstream casacore/CASA C++ bug corrected in `casa-rs` (`casa_components::Flux::is_physical`)
- Affected code: `casatools/src/code/components/ComponentModels/Flux.tcc` / `SkyCompRep.cc` (verified on CASA 6.7.7-19 `casatools.componentlist.isphysical`)

In CASA 6.7.7-19, `cl.isphysical` returns `True` for real Stokes `[nan, 0, 0, 0]`, `[1, nan, 0, 0]`, `[inf, 0, 0, 0]`, Linear complex `[complex(nan, 0), 0, 0, complex(nan, 0)]` / `[complex(inf, 0), 0, 0, complex(inf, 0)]`, and overflowing unphysical fluxes `[1e200, 1e200, 1e200, 0]` (`141%` polarized, $I^2 < Q^2 + U^2$), because squaring overflows both sides of `i*i < q*q + u*u + v*v` to `+inf` (`inf < inf` and `nan < x` are `false`). `casa-rs` requires all real Stokes components to be finite alongside `im.abs() <= 1e-13` and normalizes by `max(|I|, |Q|, |U|, |V|)` before checking $I^2 \ge Q^2 + U^2 + V^2$.

## `LimbDarkenedDiskShape::fromRecord` aborts CASA (`SIGABRT`) when `minoraxis > majoraxis` (#3394)

- Status: upstream casacore/CASA C++ crash corrected in `casa-rs` (`casa_components::Ellipse::new` / `SkyComponent::from_record`)
- Affected code: `casatools/src/code/components/ComponentModels/LimbDarkenedDiskShape.cc:108` (verified on CASA 6.7.7-19 `casatools.componentlist.fromrecord`)

Passing a `Limbdarkeneddisk` record with `minoraxis > majoraxis` (e.g., `majoraxis = 1.0 arcmin`, `minoraxis = 1.0 arcmin + 5e-18 rad`) aborts CASA 6.7.7-19 with `terminating due to uncaught exception of type casacore::AipsError: (LimbDarkenedDiskShape.cc : 108) Failed Assertion: ok()` (parallel to the already-documented `GaussianShape.cc:101` abort). `casa-rs` rejects `minor_axis > major_axis` cleanly with `ComponentError::Axes`.

## `ComponentList::readTable` (`cl.open`) crashes on malformed tables, aborts on non-positive `Reference_Frequency`, and drops `Int64` `Spectral_Record` fields (#3394)

- Status: upstream CASA/casacore C++ crashes and silent data loss corrected in `casa-rs` (`casa_components::table`)
- Affected code: `casatools/src/code/components/ComponentModels/ComponentList.cc` (`readTable`), `TwoSidedShape.cc:180,198`, `SpectralIndex.cc:273,398`, `SpectralModel::fromRecord` / `SpectralIndex::fromRecord` / `TabularSpectrum::fromRecord` (verified on CASA 6.7.7-19 `casatools.componentlist.open`)

1. When `cl.open(path)` encounters a malformed component-list table that triggers an exception during `readTable` — including negative or `NaN` `Shape_Error`, length-4 `Shape_Parameters` or `Shape_Error`, length-2 `Spectral_Parameters` on `SpectralIndex`, negative `Spectral_Record.error`, wrong-type `Spectral_Record` arrays (`stokesindex`, `tabFreqVal`, string `qval`), mismatched `Tabular` `qval` length, missing `MEASINFO.VarRefCol` or `VariableUnits` companion column on a 0-row table, or `VariableUnits` / missing `QuantumUnits` on `Reference_Frequency` — CASA logs `Exception Reported: ...` and then terminates the process with `SIGSEGV` (`-11`), `SIGBUS` (`-10`), or `libc++abi: Pure virtual function called!` (`-6`) instead of raising a catchable Python `RuntimeError`. `casa-rs` returns structured `Err(ComponentListError)` cleanly.
2. Opening a table with a `Spectral Index` component whose `Reference_Frequency` cell is `-1.4e9` aborts CASA 6.7.7-19 with `SIGABRT` (`uncaught exception of type casacore::AipsError: The reference frequency is zero or negative! at SpectralIndex.cc:398`), while silently accepting `NaN` and `+inf`. `casa-rs` never aborts on non-positive/non-finite reference frequencies and cleanly rejects them in `SpectralModel::sample_stokes` with `ComponentError::Spectrum`.
3. When `Spectral_Record` stores `Int64`-typed scalars such as `frequency.m0.value = int64(3_000_000_000)` (`unit = "Hz"`), `index = int64(-2)`, or `minFreq`/`maxFreq` as `Int64`, CASA's `fromRecord` fails silently (`readTable` ignores the `false` return) and resets `stokesindex` to `[0.0]` or `minFreq`/`maxFreq` to `0.0`. `casa-rs` accepts `Int64`/`UInt32` scalars and arrays when reading `Spectral_Record` (harmonizing with `record_decode.rs` for integer Hz > 2.15 GHz) while always writing canonical `Float64` values for CASA interop.

## `concat` / `concatephem` silently mixes incompatible ephemeris `QuantumUnits` and skips metadata checks (#3394)

- Status: upstream CASA Python/C++ data-corruption bug corrected in `casa-rs` (`casa_mstransform::concat::physical::ephemeris`)
- Affected code: `casatasks/private/concatephem.py` (`concatephem`, invoked by `concat(..., forcesingleephemfield=...)`; verified on CASA 6.7.7-19)

Calling `concatephem([e1.tab, e2.tab], eout.tab)` where `e1.tab` has `RA` in `deg` (`[180.0, 180.0]`, MJDs `[50000, 50001]`) and `e2.tab` has `RA` in `rad` (`[3.14159, 3.14159]`, MJDs `[50002, 50003]`) succeeds without warning in CASA 6.7.7-19 and writes `RA = [180.0, 180.0, 3.14159, 3.14159]` with column keyword `QuantumUnits = ['deg']` — corrupting the appended moving-target coordinates by ~177°. `concatephem` likewise skips validating matching `QuantumUnits` on `DEC`, `Rho`, `RadVel`, `diskLong`, and `diskLat`, and skips checking `NAME`, `obsloc`, `posrefsys`, and `Geo*` keywords. `casa-rs` validates matching table metadata keywords and matching `QuantumUnits` across all seven ephemeris columns in `physical::ephemeris::join`, rejecting incompatible units before publication.

## `BPOLY` (`BJonesPoly::selfSolveOne`) solves rank-deficient antenna polynomials into `~1e16` runaway coefficients and shares VI1 flags under `corrdepflags=True` (#3394)

- Status: upstream CASA C++ numerical-corruption bug corrected in `casa-rs` (`casa_calibration::bandpass::bpoly`; extends `#31`)
- Affected code: `casatools/src/code/synthesis/MeasurementComponents/BJonesPoly.cc` (`BJonesPoly::selfSolveOne` / CLIC `POLYANT`; verified on CASA 6.7.7-19 `casatasks.bandpass`)

1. On a 5-antenna, 12-channel dual-pol MS (`XX YY`, `smodel=[1.]`) where all baselines to antenna `A4` are flagged on every channel except channel `5` (1 unflagged channel), `bandpass(..., bandtype='BPOLY', degamp=3, degphase=3, maskedge=0, solnorm=True)` attempts the algebraically rank-deficient normal equations (4 polynomial unknowns for `A4` constrained by 1 channel), succeeds via floating-point roundoff, and writes `POLY_COEFF_AMP` of `[9.465e14, 1.607e16, -1.005e15, 2.089, -9.413e14, -1.599e16, 9.991e14, -2.078]` whose `exp()` overflows to `+Inf` elsewhere when applied. `casa-rs` requires every solved antenna to span at least `deg + 1` distinct unflagged channels and omits rank-deficient intervals cleanly.
2. On a 5-antenna, 12-channel dual-pol MS with `XX` unflagged across all 12 channels and `YY` flagged on all channels except channel `5`, `bandpass(..., bandtype='BPOLY', degamp=3, degphase=3, maskedge=0, corrdepflags=True, smodel=[1.])` shares flags across polarizations in VI1 (leaving 1 unflagged channel) yet still writes a `BPOLY` table with wild unconstrained degree-3 coefficients (`ant1`: `[-32.56, 98.23, -0.57, -1.43, ...]`). `casa-rs` rejects the underdetermined interval cleanly (`occupied channels < deg + 1`) and writes no corrupt table.

## `image.fitprofile` / `spxfit` (`spxtype="ltp"`) skips `ln(x)` whenever the abscissa divisor equals `1.0` (#3394)

- Status: upstream CASA C++ bug corrected in `casa-rs` (`casa_imageanalysis::analysis::imsubimage::fitprofile`)
- Affected code: `casatools/src/code/imageanalysis/ImageAnalysis/ImageProfileFitter.cc` (`_abscissaDivisor != 1` guard; verified on CASA 6.7.7-19 `casatools.image.fitprofile`)

On a 1 × 1 × 21 Float cube with spectral axis in `GHz` (`1.3..1.9 GHz`, `cdelt = 0.03 GHz`) and exact power-law spectrum $y = 7.5 (f / 1\text{ GHz})^{-0.61}$, calling `ia.fitprofile(multifit=True, spxtype="ltp", spxest=[1.0, -0.5])` (automatic divisor `D = 1.0 GHz`) — or an `Hz` cube with explicit `div=1.0` — skips the `log(x)` abscissa transform inside CASA's `if (_abscissaDivisor != 1)` guard and fits $\ln(y) = c_0 + c_1 x$ linearly in $x$, returning `solution = [2.34696158, -0.38423926]` instead of `[ln(7.5), -0.61] = [2.01490300, -0.61]`, contradicting both `spxtype="plp"` on the same GHz cube (`[7.500000, -0.610000]`) and `spxtype="ltp"` with `div="1GHz"` on an equivalent `Hz` cube (`[2.014903, -0.610000]`). `casa-rs` applies `ln(x / D)` unconditionally for `LogTransformed` (`ltp`) regardless of whether `D == 1.0`, recovering `[ln(7.5), -0.61]` to `< 1e-5`.

## `image.fitprofile` automatic Gaussian estimation (`ngauss=1`) is poisoned by masked RFI spikes and masked `NaN` channels (#3394)

- Status: upstream CASA C++ bug corrected in `casa-rs` (`casa_imageanalysis::analysis::imsubimage::fitprofile::estimates`)
- Affected code: `casatools/src/code/components/SpectralComponents/SpectralEstimate.cc` / `ProfileFit1D.tcc` (verified on CASA 6.7.7-19 `casatools.image.fitprofile`)

On a 1 × 1 × 31 Float cube with `10.0 + 5.0 * exp(-4 ln(2) ((x - 15) / 4)^2)` and a single masked channel (`mask[0, 0, 8] = False`) containing `1e6`, `ia.fitprofile(ngauss=1, poly=0)` passes masked pixel values into `SpectralEstimate` and returns `valid = True` with bogus parameters `amp = 12098.55`, `center = -inf`, `fwhm = 1.6066e19`; placing a masked `NaN` at channel 8 or 14 causes `ia.fitprofile(ngauss=1)` to fail to find the line (`attempted = False`, `valid = False`). `casa-rs` linearly interpolates across masked/non-finite channels solely when computing the Savitzky–Golay initial peak seed (while excluding masked channels from the least-squares fit), recovering `amp ≈ 5.0`, `center ≈ 15.0`, `fwhm ≈ 4.0`.

## `statwt` writes unflagged `NaN` weights for Chauvenet on fast-dump data (`sum(EXPOSURE) <= 1.0`) and fails to reject `NaN` under `wtrange` (#3394)

- Status: upstream CASA/casacore C++ bugs corrected in `casa-rs` (`casa_calibration::statwt::{robust,compute,observation}`)
- Affected code: `casatools/casacore/scimath/StatsFramework/ClassicalStatistics.tcc` and `casatools/src/code/mstransform/TVI/StatWtTVI.cc` (verified on CASA 6.7.7-19 `casatasks.statwt`)

1. On a 3-antenna, 8-channel MS with Gaussian `DATA`, `FLAG=False`, and `EXPOSURE=0.01 s` (`total_weight = 0.08 <= 1.0`), `statwt(vis, datacolumn="data", statalg="chauvenet")` divides `sum_sq / (total_weight - 1.0) < 0`, takes `sqrt(negative) = NaN`, and leaves all rows unflagged (`FLAG=False, FLAG_ROW=False`) with `SIGMA=[nan, nan]` and `res={'mean': nan, 'variance': nan}`. `casa-rs` preserves casacore's `squared_deviation / (total_weight - 1.0)` for `total_weight > 1.0` and uses the scale-invariant unbiased weighted sample variance `(squared_deviation / total_weight) * (count / (count - 1))` when `total_weight <= 1.0`, yielding finite positive weights on fast-dump observations.
2. On a 4-correlation, 8-channel MS with `DATA[0, 0, 0] = nan + 0j` (`FLAG=False`), `statwt(vis, datacolumn="data", wtrange=[0.1, 1000.0])` leaves correlation 0 unflagged (`FLAG=False, FLAG_ROW=False`) with `WEIGHT[0] = nan` and `res={'mean': nan, 'variance': nan}` because C++ `wt < min || wt > max` evaluates `false` for `NaN`. `casa-rs` checks `!(low..=high).contains(&f64::from(weight))`, rejecting and flagging `NaN` weights whenever `wtrange` is specified (while preserving unconstrained zero-exposure `NaN` parity when `wtrange` is unset).

## `setjy` / `SetJyGridFT`, `FluxStdSrcs`, `FluxCalc_SS_JPL_Butler::quadInterp`, and `solar_system_setjy.py` defects (#3394)

- Status: upstream CASA C++/Python bugs — crashes, negative frequencies, and boundary wrap-around corrected in `casa-rs` (`casa_calibration::ft::setjy::*`); deliberate parity retained on `AltNames`, `quadInterp`, and `DiskLat`
- Affected code: `casatools/src/code/synthesis/TransformMachines/SetJyGridFT.cc`, `casatools/src/code/components/ComponentModels/{FluxStdSrcs.cc,FluxCalc_SS_JPL_Butler.cc}`, and `casatasks/src/private/solar_system_setjy.py` (verified on CASA 6.7.7-19)

1. On a 2-channel LSRK SPW with `CHAN_FREQ = [100, 200] MHz` and `CHAN_WIDTH = 100 MHz` (`min = 50 MHz`, `step = 100 MHz`, `intervals = 2`), `setjy(..., standard='Perley-Butler 2017', model='3C286_t.im', usescratch=False, scalebychan=True)` writes `freqscale = [-5.0e7, 5.0e7, 1.5e8]` Hz (`min - step < 0`) and `scaleamp = [nan, 14.14103222, 15.01019096]` into the virtual `SetJyGridFT` record. `casa-rs` keeps CASA's `[min - step, min, min + step]` stencil whenever `min > step` and falls back to `[min, min + 0.5 * span, max]` when `min <= step`.
2. Calling `im.predictcomp(objname=alias, standard='Perley-Butler 2017', epoch='58000.0d', freqs=[1e9])` returns `''` (unrecognized) for all 8 mixed-case aliases published in `fluxcalibrator.data` `AltNames` (`CasA`, `CygA`, `VirA`, `TauA`, `ForA`, `PicA`, `HyaA`, `HerA`) because `FluxStdSrcs` uppercases input names before comparing verbatim against mixed-case table strings. `casa-rs` retains CASA's verbatim matching so synthetic names such as `'CASA_TEST'` are not misclassified.
3. On a 6-row Mars ephemeris with non-uniform `MJD = [55000, 55001, 55002, 55004, 55008, 55010]` and exact quadratic `Rho(t) = 1 + 0.1 * (t - 55000)^2`, `im.predictcomp(objname='Mars', standard='Butler-JPL-Horizons 2010', epoch='55002.5d', freqs=[100e9])` computes `Rho = 1.325` instead of `1.625` because `quadInterp` only reproduces Lagrange quadratic interpolation when `L == R`. `casa-rs` preserves CASA's formula for exact parity on uniform JPL-Horizons ephemerides.
4. In `solar_system_setjy.py` (`Butler-JPL-Horizons 2012`), `solar_system_fd` raises `ZeroDivisionError` on zero-width channels (`[345.9e9, 345.9e9]`), raises `IndexError` within 10 rows of the end of `Ceres_fd_time.dat` (`61405.9`) and `Mars_Tb_time.dat` (`62866.9`), and wraps Python negative indices `range(-9, 11)` onto year-2030 tail rows (`62866.x`) near the start of `Mars_Tb_time.dat` (`55197.05`, shifting brightness from `6.02369154e-16` to `6.02368996e-16`). `casa-rs` returns exact point values when `low == high` and clamps spline windows strictly inside `[0..count]`.
5. `solar_system_setjy.py` passes `DiskLat` (tabulated in degrees, e.g., `18.41 deg` in `Mars_55197-59214dUTC_J2000.tab`) directly to `math.sin`/`math.cos` without converting to radians when computing apparent polar radius `Rpap`. `casa-rs` preserves CASA's formula to maintain `rtol=2e-6` oracle parity (`setjy_solar2012_oracle.py`).

## `agentflagger` / `flagdata` `mode="clip"` unflag with averaging clears `FLAG_ROW` while leaving all `FLAG` cells `True` (#3394)

- Status: upstream CASA C++ flag-corruption bug corrected in `casa-rs` (`casa_flagging::flagging::{clip,clip_quack,clip_time}`)
- Affected code: `casatools/src/code/flagging/Flagging/FlagAgentClipping.cc` (verified on CASA 6.7.7-19 `casatools.agentflagger`)

On a 3-antenna, 4-channel, 4-timestamp (`10 s` step) `XX YY` MS with uniform `DATA = CORRECTED_DATA = 2.0 + 0j`, all `FLAG = True`, and all `FLAG_ROW = True`, running `agentflagger` with `mode="clip"`, `apply=False`, `clipminmax=[1.5, 2.5], clipoutside=False` (or `[0.0, 1.0], clipoutside=True`) unflags matching cells cleanly when unaveraged (`flag_sum = 0/96`), but with either `channelavg=True, chanbin=2` or `timeavg=True, timebin="20s"` (across `DATA`/`CORRECTED` and `spw=""`/`"0:0~1"`), CASA clears `FLAG_ROW = False` on all 12 rows while leaving `96/96` `FLAG` cells `True` — producing an inconsistent `FLAG`/`FLAG_ROW` table with zero unflagged visibilities. `casa-rs` evaluates averaged visibilities with `skip_flagged = false` under `Unflag`, unflagging matching cells and clearing `FLAG_ROW` only on timerange-selected bins.

## `imagepol` (`ImagePolarimetry`) stale cross-Stokes `itsOldClip` cache, unmasked `NaN`/`Inf`, negative errors, and wrong `sigmafractotpol` Stokes label (#3394)

- Status: upstream CASA C++ numerical/metadata bugs corrected in `casa-rs` (`casa_imageanalysis::polarization::{cache,sigma,stokes}`)
- Affected code: `casatools/src/code/imageanalysis/ImageAnalysis/ImagePolarimetry.cc` (`_sigma`, `fracLinPol`, `fracTotPol`, `depolRatio`, `sigmaFracLinPol`, `sigmaFracTotPol`, `sigmaDepolRatio`; verified on CASA 6.7.7-19 `casatools.imagepol`)

1. On a 10 × 10 × 4 × 1 Float IQUV cube (`U = linspace(-1, 1, 100) + 20.0`, `Q = U` with `Q[0, 0] = 100.0`), calling `po.sigmastokesu(10.0)`, `po.sigmastokesq(1.0)`, and `po.sigmastokesu(1.0)` on one open `imagepol` tool returns `0.58609074` (the stale `clip=10.0` value, 72% too high) instead of `0.34114903` because `ImagePolarimetry::_sigma` shares one scalar `itsOldClip` across all four cached Stokes sigmas. `casa-rs` stores `(normalized_clip, sigma)` independently per Stokes slot in `PolCache`.
2. On a 10 × 1 × 4 × 1 Float IQUV cube with pixels `(I=10, Q=0.3, U=0.4, V=0)`, `(I=10, Q=0, U=0, V=0)`, `(I=0, Q=3, U=4, V=0)`, and `(I=-10, Q=3, U=4, V=0)` at `sigma=1.0`, `fraclinpol`/`fractotpol(debias=True, sigma=1.0)` emit unmasked `NaN` (`mask=True`) where `p < sigma` and unmasked `Inf` at `I == 0`; `sigmafraclinpol`/`sigmafractotpol(sigma=1.0)` emit unmasked `NaN` at `P == 0`, unmasked `Inf` at `I == 0`, and negative standard error `-0.1118034` at `I < 0`; and `sigmafractotpol` labels the output Stokes axis `['PFlinear']` instead of `['PFtotal']`. `casa-rs` masks `d2 < 0`, `I == 0`, and non-finite results, evaluates `(sig / |I|) * sqrt(1 + (P/I)^2)` without `0/0` or negative errors, and writes `StokesType::PFtotal`.

## `ms.getdata` / `ms.getdataold` / `ms.putdataold` non-uniform `RESOLUTION` bug and `FLOAT_DATA` `SIGSEGV` crashes (#3394)

- Status: upstream CASA C++ crash and scientific bugs corrected in `casa-rs` (`casa_mstransform::tool_visibility::{channel_axis,mod,write_rows}`)
- Affected code: `casatools/src/code/msvis/MSVis/MSSelector.cc` and `casatools/src/tools/ms/ms_cmpt.cc` (verified on CASA 6.7.7-19 `casatools.ms`)

1. On a 4-channel MS with non-uniform `CHAN_FREQ = [1.0e9, 1.0e9+1500, 1.0e9+5000, 1.0e9+12500]` Hz and `RESOLUTION = [1000, 2000, 5000, 10000]` Hz, `ms.selectchannelold(2, 0, 2, 2); ms.getdataold("axis_info")` reports `freq_axis.resolution = [3000.0, 13000.0]` Hz instead of `[3000.0, 15000.0]` Hz because bin 1 uses channel 0's width (`widths[0]`) instead of bin 1's starting channel width (`widths[2]`). `casa-rs` uses `widths[span.start]` per bin while agreeing identically with CASA on uniform SPWs.
2. Calling `ms.getdata("data")` on a valid single-dish MS containing `FLOAT_DATA` without `DATA` crashes CASA 6.7.7-19 with `SIGSEGV` (`rc = -11`). `casa-rs` returns a clean missing-`DATA` error while serving `ms.getdata("float_data")` cleanly.
3. Calling `ms.putdataold({"float_data": np.zeros((2, 4, nrow), dtype=np.float32)})` on a writable MS lacking a `FLOAT_DATA` column crashes CASA 6.7.7-19 with `SIGSEGV` (`rc = -11`). `casa-rs` refuses the write cleanly without mutating the table.

## `simobserve` RA=0h pointing overlap typo, empty-array crash, negative-`integration` loop, non-finite noise corruption, and empty `ptgfile` error (#3394)

- Status: upstream CASA Python/C++ bugs corrected in `casa-rs` (`casa_simulation::simobserve::{antennas,noise,parameters,pointings,schedule}`)
- Affected code: `casatasks/src/private/task_simobserve.py` (lines 393, 622, 661, 1021, 1303, 1389; verified on CASA 6.7.7-19; extends `#841` Phase 5c `integration='0s'` loop)

1. `task_simobserve.py:661` checks `abs(mra['value']-360.) < 10` twice instead of checking `ra`, falsely failing with `RuntimeError: No overlap between model and pointings` for a valid pointing at `RA = 359°` (`23h56m`) inside a 32° × 32° sky model centered at `RA = 12°` (`00h48m`). `casa-rs` wraps RA differences via `wrap_angle`.
2. An antenna config with `# observatory=ALMA`, `# coordsys=LOC`, and 0 antenna rows crashes `obsmode='sd'` with `IndexError: list index out of range` (`task_simobserve.py:393`) and fails `obsmode='int'` later on `"nanarcsec"`. `casa-rs` refuses `"antennalist contains no antennas"` upfront.
3. Negative `integration='-5s'` with `totaltime='20s'` infinite-loops in `while (sttime - scanstart) < totalsec` (`task_simobserve.py:1021`, extending the `integration='0s'` loop above) until killed. `casa-rs` rejects negative integration times upfront.
4. `leakage=float('inf')` succeeds and poisons `.fullpol.ms` `DATA` with `NaN`/`Inf` (`DATA finite=False, std=nan`), while `thermalnoise='tsys-manual', tau0=float('nan')` silently succeeds with unit-gain noise (`std=1.069`). `casa-rs` refuses non-finite `leakage`, `tau0`, `t_sky`, `t_ground`, and `user_pwv` before copying or corrupting any MS.
5. `setpointings=False, ptgfile=''` raises `IsADirectoryError: [Errno 21] Is a directory` (`task_simobserve.py:622`). `casa-rs` immediately returns `"Can't find pointing file "`.

## `image.decompose` and `image.fitcomponents` crashes (`SIGSEGV`/`SIGABRT`), rectangular-pixel axis swap, negative absorption `flux.error`, and `NaN` handling (#3394)

- Status: upstream CASA C++ crash and numerical bugs corrected in `casa-rs` (`casa_imageanalysis::analysis::imsubimage::{decompose,fitcomponents}`)
- Affected code: `casatools/src/code/imageanalysis/ImageAnalysis/{ImageDecomposer.tcc,ImageFitter.cc}` and `casatools/src/code/components/ComponentModels/TwoSidedShape.cc:52` (verified on CASA 6.7.7-19 `casatools.image`)

1. `ia.decompose(simple=True, threshold=1.0, fit=False)` on a 1 × 1 image crashes CASA 6.7.7-19 with `SIGSEGV` (`rc = -11`); unmasked `NaN`/`+Inf` pixels emit `[0, nan, nan, nan, nan, 0]` for `NaN` and 46 spurious components for `+Inf`. `casa-rs` cleanly rejects rank-0 images with `ImageError::CasaSelection` and excludes non-finite pixels.
2. `ia.fitcomponents(estimates=...)` with pixel units (`"8pix"`) aborts the CASA process with `SIGABRT` via uncaught `casacore::AipsError` in `TwoSidedShape.cc:52 Failed Assertion: ok()`. `casa-rs` cleanly rejects non-angular estimate axes.
3. On rectangular pixels (`cdelt = [-1", 4"]`) with fixed `abp` estimates where `major_px < minor_px` (`8" × 6" PA = 0°`), `ia.fitcomponents` swaps pixel widths without rotating PA by 90°, distorting the fixed model to `24" × 2" PA = 0°` (`peak: 5.0 -> 2.995`, `sum -> 2.24e-43`). `casa-rs` preserves exact `8" × 6" PA = 0°` (`peak = 5.000`).
4. On negative (absorption) Gaussians, `ia.fitcomponents` returns `peak.error = +0.052` alongside **negative** `flux.error = -0.187` (with beam) and `-0.524` (without beam). `casa-rs` emits non-negative `flux.error`.
5. With `includepix=[-1, 10]` on an image containing an unmasked `NaN` pixel, `ia.fitcomponents` converges but emits `peak.error = nan` because residual RMS reads unmasked `NaN`. `casa-rs` excludes non-finite pixels from `selected_rms`, `statistics`, and `ellipse_sum`.
6. On a transposed `[Dec, RA]` image with peak `5.0` at `[20, 12]`, `ia.fitcomponents` scrambles the fit to `Peak = 20.0, pixelcoords = [5.0, 12.0]`. `casa-rs` fits and round-trips `[Dec, RA]` estimates cleanly.

## `uvmodelfit` (`UVMod::dModel`) uniform-disk Jacobian calculus bug, `ms.contsub` boundary-timestamp SPW blending, and `ms.continuumsub` high-order / zero-weight `NaN` corruption (#3394)

- Status: upstream CASA C++ mathematical/data-corruption bugs corrected in `casa-rs` (`casa_calibration::{continuum,uvmodelfit}`)
- Affected code: `casatools/src/code/synthesis/MeasurementComponents/UVMod.cc` (`UVMod::dModel`), `casatools/src/code/msvis/MSVis/MSContinuumSubtractor.cc`, and `casatools/src/code/msvis/MSVis/VisBufferUtil.cc` (verified on CASA 6.7.7-19 `casatools.{calibrater,ms}`)

1. `UVMod::dModel()` multiplies uniform `Disk` axis derivatives `-2 J_2(r)/r` by the shaped visibility `model = I * shape * exp(i*phi)` instead of `I * exp(i*phi)`. On a 4-antenna simulated MS (`1.00–1.03 GHz`, 4 ch, `XX YY`, `WEIGHT=4`) of a resolved disk `[I=5 Jy, x=0.5", y=-0.3", a=1000", r=0.6, p=30°]` (`max R = 6.822 > 3.8317`, past the first Bessel zero), `cb.modelfit(compshape='D', niter=0)` inflates formal errors by 11×–15× (`a = 1000 ± 1683.37"` vs true Fisher `110.99"`), and starting 10% away stalls permanently at iteration 1 (`a = 931.21"`, `chi2_red = 0.1848`) because `shape < 0` flips the gradient sign. `casa-rs` differentiates `2 J_1(r)/r` directly without the spurious `shape` factor, converging quadratically with exact Fisher errors.
2. On a 3-antenna 2-SPW MS (`SPW 0 = 10+0j` at `t = [0, 10, 20] s`; `SPW 1 = 100+0j` at `t = [20, 30, 40] s`, `SCAN_NUMBER=1`), `ms.contsub(out, fitspw='0,1', spw='0,1', unionspw='0,1', fitorder=0, combine='', whichcol='DATA')` blends SPW 0 and SPW 1 at the shared boundary timestamp `t = 20 s` into `55+0j`, leaving `±45.0 Jy` residual corruption despite `combine=''`. `casa-rs` chunks by both the non-combined pre-time axis tuple and `TIME`.
3. Calling `ms.continuumsub` or `ms.continuumsubold` with `fitorder=39` or `40` on a 40-channel MS (or `fitorder=100` on an 8-channel MS) returns `True` while writing `MODEL_DATA = (nan+nanj)` across the entire spectrum. `casa-rs` fits locally normalized Chebyshev polynomials (recovering high degrees cleanly), returns `0+0j` when `order + 1 > fit_channels`, and rejects `order > 64` upfront.
4. A single cross-correlation row with `WEIGHT = [0.0, 0.0]` and `CORRECTED_DATA = NaN+NaNj` poisons `cb.modelfit` (`reduced chi2 = nan`, `[nan, nan, nan]`) and `ms.continuumsub`/`continuumsubold` (`MODEL_DATA = nan+nanj` across all channels for that baseline). `casa-rs` filters non-positive/non-finite weights and non-finite visibilities before accumulation.

## `flagcmd` (`inpmode='xml'`) crashes in Python 3 when filtering by `ants` or `reason` (#3394)

- Status: upstream CASA Python 3 task crash corrected in `casa-rs` (`casa_flagging::flagging::commands::xml`)
- Affected code: `casatasks/src/private/task_flagcmd.py:1303` (`selectXMLFlags`; verified on CASA 6.7.7-19 `casatasks.flagcmd`)

Calling `flagcmd(..., inpmode='xml', ants='EA01', reason='FOCUS_ERROR')` (invoking `selectXMLFlags` whenever `ants != ''` or `reason != 'any'`) crashes in Python 3 with `AttributeError: 'dict_keys' object has no attribute 'sort'`. `casa-rs` parses ASDM `Flag.xml` and filters by `ants` and `reasons` natively without error.
