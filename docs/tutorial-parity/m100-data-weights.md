# M100 visibility weights

Truth class: current descriptive
Last reality check: 2026-12-05
Verification: just docs-check

The M100 checks use the ALMA Data Weights and Combination guide at
revision 42056. They replay the guide's line-free channel weighting on
small slices of the public full-resolution archives. Both CASA 6.7.6.14
and native Python `e83622248` used the same input slices.
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=42056) ·
[Issue #168](https://github.com/bglenden/casa-rs/issues/168)

| Public archive | SHA-256 |
| --- | --- |
| `M100_Band3_12m_CalibratedData.tgz` | `cc44820a6f1b6262b909aade2f9c13eafa4956e7de34949e8e0599a2adac35d1` |
| `M100_Band3_7m_CalibratedData.tgz` | `c1f2ff5971eaa6697e56b86ed7ca0e0f4ef9fe784855a9f617440b26e047dece` |

The 12 m control uses field ID 1 in scan 11. The 7 m control uses field ID 1
in scans 11 and 47, so the two line windows retain their original IDs 3 and 5.
The archived CASA 3.3 `M100all.ms` has 480 channels per spectral window.
The selected full-resolution 12 m and 7 m inputs have 3,840 and 4,080
channels per window, respectively. They provide a same-input task comparison
with their delivered calibration. The guide's historical starting weights
for the relative-scaling and `calwt=False` illustrations remain a separate
provenance question. The Figure 6 caption also records that `statwt` in
CASA 4.4 and earlier produced weights about half the intended scale.
[NRAO 12 m archive](https://bulk.cv.nrao.edu/almadata/sciver/M100Band3_12m/) ·
[NRAO ACA archive](https://bulk.cv.nrao.edu/almadata/sciver/M100Band3ACA/)

## Reweighting

Both engines ran `statwt(datacolumn='data')` on independent copies of each
control. For the 12 m input they used `spw='0'` and
`fitspw='0:0~1700;2100~3839'`. For the 7 m input they used `spw='3,5'` and
`fitspw='3:0~1800;2200~4079,5:0~1800;2200~4079'`.

The exact matches below count all post-task values, including the windows
outside the `statwt` selection.

| Control | Total rows | Selected rows | Exact WEIGHT values | Exact SIGMA values | Exact channel flags |
| --- | ---: | ---: | ---: | ---: | ---: |
| 12 m | 1,500 | 390 | 3,000 | 3,000 | 11,520,000 |
| 7 m | 810 | 270 | 1,620 | 1,620 | 6,609,600 |

A channel-200 export applies the guide's no-averaging convention with
`xaxis='uvdist'`, `yaxis='wt'`, and coloring by spectral window. Both
engines selected the same 780 points for 12 m window 0 and 294 points for
7 m windows 3 and 5. The multisets of spectral window, UV distance, and
weight match at CASA's six significant digits. The following common-scale
panels use the two TXT exports. CASA also generated its PNGs. The native
binding refused direct PNG export for this axis combination at the tested
revision.

![Paired M100 12 m and 7 m visibility weights from CASA and native PlotMS exports](artifacts/m100-post-statwt-weights.png)

## Concatenation

The archived controls contain optional POINTING columns with zero rows.
The native concat request stops at that schema. An isolation run used
copies on a path without spaces, where both engines received the same inputs
after the four empty optional columns were removed. CASA wrote the
`visweightscale=[1, 0.193]` output and the unscaled concat after `statwt`.
Native concat refused the remaining preservation gaps in the ASDM and
ancillary subtables, the FIELD direction reference columns, and
SPECTRAL_WINDOW BBC_NO. The two concat products and the guide's combined
plots remain open.
[Native concat scope](https://github.com/bglenden/casa-rs/issues/939) ·
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=42056)

### R1.1 writer checks on the full-resolution controls

The earlier POINTING schema refusal was resolved in
[the MSv2 concatenation change](https://github.com/bglenden/casa-rs/commit/98d55ff47).
For the current comparison, select `FIELD_ID==1 && SCAN_NUMBER IN [11]`
from the 12 m MS and `FIELD_ID==1 && SCAN_NUMBER IN [11,47]` from the
7 m MS with a deep, value-copy table selection. This retains all four
and six data descriptions respectively. The two 7 m windows selected
by `statwt` are a subset of the windows in the concatenation.

Compare the 2,310 output rows through CASA 6.7.6.14 table reads. The
7 m MS stores autocorrelations before cross-correlations in each
integration. Restoring the input order within each integration removes
792 apparent ANTENNA1 mismatches. Match the arrays in that order, with
no sorting during comparison.

| Writer control | DATA, flags, weights, UVW, IDs and times | SIGMA |
| --- | --- | --- |
| Original inputs with scales 1 and 0.193 | Exact | 344 values differ, normalized RMS 3.86e-8 |
| Independently reweighted inputs, unit scales | Exact | Exact |

These comparisons exercise the shared creation writer directly. Both
providers' `statwt` outputs agree on all 18,129,600 channel flags and
all 4,620 values each of WEIGHT and SIGMA. The CALDEVICE input counts
are 1,828 and 36. CASA keeps only the 12 m table. The writer retains
1,864 rows and remaps the 7 m antenna and spectral-window IDs. The
public task's metadata checks and the combined plots still need
qualification under [#168](https://github.com/bglenden/casa-rs/issues/168).

### Public Rust concat with ASDM preservation

Both full-resolution controls above also passed through the public Rust
concat entry point. The same 344 SIGMA differences remained on the scaled
run. All compared MAIN columns matched exactly on the reweighted run.
The task reported its existing HISTORY, OBSERVATION SCHEDULE and
SCHEDULE_TYPE omissions.

On the scaled output, CASA 6.7.6.14 reopened six 12 m and eight 7 m raw
tables through the [ASDM provenance record](w49a.md#raw-asdm-tables).
All files except table locks matched the input bytes. The 12 m observation
0 maps to output 0. The 7 m observations 0 and 2 map to 3 and 5.
