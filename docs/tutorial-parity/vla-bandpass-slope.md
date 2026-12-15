# VLA G192 bandpass slope

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

[Guide revision 42408](https://casaguides.nrao.edu/index.php?oldid=42408) ·
[Public archive](https://casa.nrao.edu/Data/EVLA/G192/G192-BP.ms.tar.gz) ·
[Issue 179](https://github.com/bglenden/casa-rs/issues/179)

Use two fresh copies of `G192-BP.ms`. The 3,556,577,469-byte archive
has SHA-256 `40a27f81c5cfaa7b8499447524bd5a712b0348052594ea361a9845a29d33cb61`.
The VLA `3C147_A.im` model has 11 files and 1,190,441 bytes excluding
table locks. Its [tree hash](https://github.com/bglenden/casa-rs/blob/main/suites/perf/imager/perf_harness/tree_identity.py)
is `2a9822d30c51d72f261a45f83a2aa368f07dcdd6923556f8c849728b30439a3d`.
Keep the MS and model outside routine tests.

## Calibration sequence

Import the six tasks from `casatasks` for CASA 6.7.6.14 and
`casars.tasks` for the native replay. Run the following in a fresh
directory for each provider. The guide's editing, antenna plot,
PlotMS and Matplotlib steps are excluded from this numerical control.

```python
visbase = "G192-BP"
id_ms = visbase + ".ms"
listobs(vis=id_ms, listfile=visbase + "_list.txt")
id_flx = "3C147"
id_bp = "3c84-J0319+413"
id_ref = "ea05"
setjy(
    vis=id_ms,
    field=id_flx,
    scalebychan=True,
    standard="Perley-Butler 2017",
    model=id_flx + "_A.im",
    usescratch=True,
)
gaincal(
    vis=id_ms,
    caltable="cal.ign",
    refant=id_ref,
    minsnr=3,
    field=id_bp,
    gaintype="G",
    spw="*:60~68",
    solint="int",
    calmode="p",
)
gaincal(
    vis=id_ms,
    caltable="cal.dly",
    refant=id_ref,
    minsnr=3,
    gaintable=["cal.ign"],
    field=id_bp,
    gaintype="K",
    spw="*:5~122",
    solint="inf",
)
bandpass(
    vis=id_ms,
    caltable="cal.bp",
    refant=id_ref,
    gaintable=["cal.ign", "cal.dly"],
    field=id_bp,
    solnorm=False,
    bandtype="B",
    solint="inf",
)
gaincal(
    vis=id_ms,
    caltable="cal.ign2pha",
    refant=id_ref,
    minsnr=3,
    gaintable=["cal.dly", "cal.bp"],
    field=id_flx + "," + id_bp,
    gaintype="G",
    solint="int",
    calmode="p",
)
gaincal(
    vis=id_ms,
    caltable="cal.ign2",
    refant=id_ref,
    minsnr=3,
    gaintable=["cal.dly", "cal.bp", "cal.ign2pha"],
    field=id_flx + "," + id_bp,
    gaintype="G",
    solint="inf",
    calmode="ap",
)
flux_bp = fluxscale(
    vis=id_ms,
    caltable="cal.ign2",
    fluxtable="cal.bpflx",
    reference=id_flx,
    transfer=id_bp,
    listfile=visbase + "_" + id_bp + "_fluxinfo.txt",
    fitorder=1,
)
setjy(
    vis=id_ms,
    field=id_bp,
    scalebychan=True,
    standard="fluxscale",
    fluxdict=flux_bp,
    usescratch=True,
)
gaincal(
    vis=id_ms,
    caltable="cal.ign.redo",
    refant=id_ref,
    minsnr=3,
    field=id_bp,
    gaintype="G",
    spw="*:60~68",
    solint="int",
    calmode="p",
)
gaincal(
    vis=id_ms,
    caltable="cal.dly.redo",
    refant=id_ref,
    minsnr=3,
    gaintable=["cal.ign.redo"],
    field=id_bp,
    gaintype="K",
    spw="*:5~122",
    solint="inf",
)
bandpass(
    vis=id_ms,
    caltable="cal.bp.redo",
    refant=id_ref,
    gaintable=["cal.ign.redo", "cal.dly.redo"],
    field=id_bp,
    solnorm=False,
    bandtype="B",
    solint="inf",
)
```

## Reference fit

CASA's independent fit gives 27.1658484 ± 0.0318190 Jy at
32.5128043 GHz and spectral index −0.6257194 ± 0.0096584. The guide
reports 27.1658 Jy at 32.5128 GHz and −0.625721. Use the measured
`fluxscale` dictionary in the second `setjy` call, including its
reference frequency. The guide values are rounded display values.

The native fit is 27.1658395 ± 0.0318181 Jy with index
−0.62571946 ± 0.00965809. Reference frequencies differ by 0.000134 Hz.
Across all 64 spectral windows and all four Stokes entries, solution
counts match exactly. Flux and flux uncertainty have normalized RMS
differences of 2.24e-6 and 2.75e-6 respectively. The largest flux
difference is 0.000172 Jy.

## Calibration products

Read both outputs using CASA's table tool. Compare row counts,
`ANTENNA1`, `FIELD_ID`, `SPECTRAL_WINDOW_ID` and flags exactly.
Compare `TIME` in seconds. For the remaining columns, use the L2
norm of the difference divided by the CASA norm on jointly unflagged
samples, converting to double precision before subtraction. The delay
parameter is real (`FPARAM`), the others complex (`CPARAM`).

| Table | Rows | Unflagged samples | Parameter normalized RMS | SNR normalized RMS |
| --- | ---: | ---: | ---: | ---: |
| cal.ign | 123136 | 205572 | 1.56e-6 | 6.99e-7 |
| cal.dly | 1664 | 2778 | 4.62e-6 | 0 |
| cal.bp | 1664 | 354886 | 1.81e-6 | 2.00e-6 |
| cal.ign2pha | 204672 | 341694 | 1.36e-6 | 6.63e-6 |
| cal.ign2 | 3328 | 5556 | 1.07e-6 | 9.40e-6 |
| cal.bpflx | 3328 | 5556 | 1.54e-6 | 9.40e-6 |
| cal.ign.redo | 123136 | 205572 | 1.53e-6 | 1.09e-6 |
| cal.dly.redo | 1664 | 2778 | 4.32e-6 | 0 |
| cal.bp.redo | 1664 | 354886 | 1.71e-6 | 2.56e-6 |

All nine tables agree on the exact checks above. The largest time
difference is 36.24 µs, in the corrected bandpass. Of 40 structured
`listobs` entries, 39 match exactly. Scan 6's mean exposure differs
because of [CASA's chunk weighting](../CASA%20%28C%2B%2B%29%20bugs.md#listobs-scan-mean-exposure-on-g192-179).

## Plot controls

Run `plotants` with antenna indices, separately with logarithmic and
linear positioning. The linear PDFs agree byte for byte after removing
the creation date. The logarithmic page streams have 34,057 matching
tokens by position with numeric differences below 1.01e-10.

For `plotms` export text with the GUI disabled. Compare all columns
other than the ordinate exactly in output order. All 2,778 delay
points against antenna number and all 1,210,048 model amplitude
points against frequency for 3c84-J0319+413 on ea05&ea02 match those
keys. The ordinate normalized RMS values are 4.61e-6 and 1.11e-6.

Export all antennas together for the calibration plots, retaining both
antenna IDs and names on every point. The abscissa and every non-ordinate
column match in order on these additional exports.

| Table and selection | Points per ordinate | Amplitude normalized RMS | Phase normalized RMS |
| --- | ---: | ---: | ---: |
| cal.ign | 205572 | — | 1.30e-6 |
| cal.ign2, 3C147 | 2778 | 1.75e-6 | 0.00490 |
| cal.ign2, 3C84 | 2778 | 2.06e-6 | 0.13899 |
| cal.bp, SPWs 0–31 | 175956 | 1.61e-6 | 1.64e-5 |
| cal.bp, SPWs 32–63 | 178930 | 1.48e-6 | 1.34e-5 |
| cal.bp.redo, SPWs 0–31 | 175956 | 1.42e-6 | 1.44e-5 |
| cal.bp.redo, SPWs 32–63 | 178930 | 1.42e-6 | 1.34e-5 |

The two cal.ign2 phase comparisons exceed 0.001 normalized RMS.
The corresponding RMS differences are 0.00008611° and 0.00002477°
(maxima 0.00099714° and 0.00028971°). For 3C84 the standard deviation
of CASA's phase is only 0.00017781°. Sorting each provider's exported
phases and comparing with the sorted angles of its own unflagged complex
gains gives normalized RMS below 1.28e-6 in all four checks. The small
absolute differences already exist in the gains.

[Flux transfer and bandpass comparison panels](artifacts/g192-bandpass.pdf)
show both receptors before and after the slope correction. Differences
are native minus CASA with phase wrapped to ±180°. Each pair shares the
CASA 1st and 99th percentile limits. Difference panels use the 99th
percentile of absolute error. The numerical comparisons include all
unflagged values.

## Accepted differences

On 2026-12-14 the owner accepted the scan 6 exposure discrepancy and
the two near-zero `cal.ign2` phase differences above for this replay.
Keep the relative errors visible. The approval leaves the comparison
threshold unchanged for other products.

As an independent check on the model plots, read unflagged complex
`MODEL_DATA` from both measurement sets. The 16,588,166 values on
3C147 baselines to ea03 agree within 3.32e-6 normalized RMS. For
3C84 across all baselines, 271,971,756 values agree within 3.26e-7.

## Guide figure index

The [side-by-side review](artifacts/g192-guide-review.pdf) pairs the
17 guide figures with fresh plots and difference panels. Page 21
compares the guide's abridged observation listing and fitted spectrum.
The oracle is the repository's CASA 6.7.6.14, newer than the ticket's
6.7.5-9. No numerical result here is attributed to the older build.

For Figure 2, use `field='3C147'`, `antenna='ea03'`,
`xaxis='freq'`, `yaxis='amp'`, `ydatacolumn='model'` and
`coloraxis='ant2'`. Concatenate 64 CASA text exports in SPW order.
The single CASA export was stopped after the partitioned check finished.
Every frequency and all metadata match the full native export in order
over 16,588,166 points. Amplitude normalized RMS is 2.225e-6 or less.
The two model panels display every 257th and 23rd point respectively.
Colors identify the second antenna in the model panels. The guide
uses that grouping in Figure 2. Comparisons use every point.

The [calibration diagnostic panels](artifacts/g192-diagnostics.pdf)
use a common ordinate range for each CASA and native pair. The right
column shows native minus CASA in the same units with an independent
scale. Each color denotes a spectral window.

| Guide | Evidence |
| --- | --- |
| 1a–b | Logarithmic and linear antenna PDF comparisons above |
| 2 | Review page 3, 3C147 on baselines to ea03 |
| 3a–c | Diagnostic pages 1–6, all populated antennas grouped by ID, elapsed time from the first plotted sample |
| 4 | Diagnostic page 7, delay in ns by antenna ID |
| 5a–b and 6a–b | Diagnostic page 8, ea06 (ID 4), amplitude and phase for windows 0–31 and 32–63 |
| 7 | [Flux transfer](artifacts/g192-bandpass.pdf), page 1, in spectral window order |
| 8 | Review page 16, 3C84 on ea05 & ea02 |
| 9a–b and 10a–b | Diagnostic page 9, same ea06 selection after correction |

Diagnostic page 10 covers the additional gain amplitude and phase
inspection for both calibrators. All calibrations ran sequentially
within each provider. The twelve timed calls above totalled 560.276 s
for CASA and 676.628 s for casa-rs, excluding diagnostic plots.
The Mac was concurrently processing other
measurement sets, so these runs do not establish relative speed.
