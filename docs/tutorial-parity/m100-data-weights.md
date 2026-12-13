# M100 visibility weights

Truth class: current descriptive
Last reality check: 2026-12-13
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

## Guide output inventory

The links in the first column open the original figures from
[revision 42056](https://casaguides.nrao.edu/index.php?oldid=42056).
The full-resolution examples start from different files than the
introductory CO-only example. Keep their spectral-window numbers separate.

| Guide output | Selection and interpretation | Replay status |
| --- | --- | --- |
| [Combined CO weights](https://casaguides.nrao.edu/images/1/19/Combine_CO_WT_6.1.png) and [velocity spectrum](https://casaguides.nrao.edu/images/3/3a/M100_combine_vel_6.1.png) | Three CO windows, channel 200 for weights, LSRK at 115.271201800 GHz for velocity | Historical CO-only inputs required. The associated individual plots and combined amplitude versus baseline also use those inputs. |
| [Figure 1](https://casaguides.nrao.edu/images/c/c0/12m_WT_4.2.1.png) and [Figure 2](https://casaguides.nrao.edu/images/c/c1/7m_WT_4.2.1.png) | Windows 0–2, channel 200, each array and a two-colour overlay | Historical CASA 4.2.1 reduction. The delivered archive weights cannot establish its starting calibration. |
| [Figure 3](https://casaguides.nrao.edu/images/7/71/Intcombo_0.193_WT.png) | Scaled concat, windows 0–2 and 4–6, channel 200 | Use both delivered inputs and scale the 7 m weights by 0.193. |
| [Figure 4a](https://casaguides.nrao.edu/images/2/2c/12m_amp_ch_Spw0.png) and [Figure 4b](https://casaguides.nrao.edu/images/2/24/7m_amp_ch.png) | Amplitude by channel, per window, averaged across scans | Paired panels on the scan selections below check the line-free channel choices. |
| [Figure 5a](https://casaguides.nrao.edu/images/8/86/12m_calwtF_WT.png) and [Figure 5b](https://casaguides.nrao.edu/images/0/08/7m_calwtF_WT.png) | Weights after amplitude calibration with `calwt=False` | Requires the pre-application calibration state. Already calibrated data do not reconstruct this illustration. |
| [Figure 6](https://casaguides.nrao.edu/images/f/f3/M100_statwt.png) | Reweighted concat, windows 0, 7 and 9 | The channel-200 control samples the guide selection. The original caption records the old factor-of-two difference. |

The guide also requests `listobs` for the two inputs and both combined
outputs. Compare the structured observation and scan summaries independently
of path formatting and textual precision.

### Combined visibility weights

Run `concat` on the two extracted MS directories, in 12 m then 7 m
order, with `visweightscale=[1.,0.193]`. The CASA run used the path
tokenization workaround for spaces in the working directory. For Figure 3
use the full archives. For the Figure 6 control use the independently
reweighted 2,310-row selection above, unit scales and a single channel
per window. Both Python implementations use the same plotting calls.

```python
plotms(vis=scaled, xaxis="uvdist", yaxis="wt", spw="0~2:200,4~6:200",
       coloraxis="spw", showgui=False, plotrange=[0.,250.,0.,2.5],
       width=900, height=600, dpi=100, plotfile="scaled.png")
plotms(vis=reweighted, xaxis="uvdist", yaxis="wt", spw="0:200,7:200,9:200",
       coloraxis="spw", showgui=False, plotfile="unit.png")
```

| Original guide | CASA 6.7.6.14 | casa-rs |
| --- | --- | --- |
| [Figure 3](https://casaguides.nrao.edu/images/7/71/Intcombo_0.193_WT.png) | ![CASA scaled weights](artifacts/m100-scaled-casa.png) | ![Native scaled weights](artifacts/m100-scaled-native.png) |
| [Figure 6](https://casaguides.nrao.edu/images/f/f3/M100_statwt.png), control | ![CASA statwt control](artifacts/m100-unit-casa.png) | ![Native statwt control](artifacts/m100-unit-native.png) |

The renderers use different palettes. Compare TXT exports by counting
each triple of window, UV distance in metres and weight at CASA's six
significant digits, retaining duplicates. All 491,674 scaled points and
all 1,074 reweighted control points match. On the smaller scaled control,
the previous native export included 480 flagged points. Excluding
fully flagged bins as for UV distance in wavelengths gives the same
2,508 points as CASA. Both axes now support direct PNG export.

With `verbose=True`, the structured `listobs` results agreed recursively
on the original 12 m, original 7 m and combined scaled MS (273,441,
177,120 and 450,561 records). Compare dictionary keys and array shapes
exactly, text exactly and numerical fields with absolute tolerance 1e-6.

### Full archive comparison

Use independent writable copies of the extracted MS directories for
each engine's `statwt` run, retaining every field and scan. Apply the
same window and fit selections as in the controls, then pass both MSs
to `concat` without scaling. The scaled route uses the unmodified inputs.
The structured reweighted `listobs` result also matched (450,561
records and 122 top-level entries).

The two combined MSs on each route have 449,706 rows at different
physical positions. CASA preserves input order. The shared writer
visits partitions in turn. For this guide the owner accepted comparison
by the unique key `(TIME, FIELD_ID, DATA_DESC_ID, ANTENNA1, ANTENNA2)`.
Check key uniqueness on each side before pairing rows. Consumers that
address rows by number must account for this difference.
[Physical row order follow-up #2766](https://github.com/bglenden/casa-rs/issues/2766)

For the scaled run, all 3,545,326,080 DATA values and as many channel
flags agreed exactly. Of 901,122 SIGMA entries, 69,122 differed with
normalized RMS 3.745e-8. WEIGHT matched exactly. On both routes, the
keys, scan, observation, state, processor and array IDs, UVW, time
centroids, intervals, exposures and row flags matched exactly. All
901,122 WEIGHT and SIGMA values on the reweighted route also matched,
as did every DATA and FLAG value on that route.

The public API and stored formats are unchanged by the PlotMS fix.
The full inputs stay outside routine test gates. For the small
synthetic comparison run `tools/casa-compat/plotms_ms_coordinate_pairs_oracle.py`
with CASA Python, the native package on its import path, `--only uv`
and `--work` set to a new directory.

### Locating the line channels

On the original field and scan controls, run the guide's amplitude
selection with `xaxis="channel"`, `yaxis="amp"`, `avgtime="1e8"`,
`avgscan=True`, `iteraxis="spw"`, `exprange="all"` and `showgui=False`.
Both engines generated all four 12 m and six 7 m PNGs. Compare their
corresponding TXT exports in file order. Each exported field except
amplitude agreed exactly. The 12 m and 7 m files contained 572,832
and 210,168 points with amplitude normalized RMS 5.19e-7 and 5.66e-7.
These are scan controls, so the displayed amplitude ranges need not
reproduce the historical full-data figures.

| Guide and selected window | CASA 6.7.6.14 | casa-rs |
| --- | --- | --- |
| [Figure 4a](https://casaguides.nrao.edu/images/2/2c/12m_amp_ch_Spw0.png), 12 m window 0 | ![CASA 12 m amplitudes](artifacts/m100-12m-amp-casa.png) | ![Native 12 m amplitudes](artifacts/m100-12m-amp-native.png) |
| [Figure 4b](https://casaguides.nrao.edu/images/2/24/7m_amp_ch.png), 7 m window 3 | ![CASA 7 m amplitudes](artifacts/m100-7m-amp-casa.png) | ![Native 7 m amplitudes](artifacts/m100-7m-amp-native.png) |

### Delivered weights before concatenation

Run `plotms` on each complete archive with `spw="0~2:200"`,
`xaxis="uvdist"`, `yaxis="wt"`, `coloraxis="spw"` and no averaging.
At the TXT export precision all 414,120 points in the 12 m plot and
77,554 in the 7 m plot match, including multiplicities. These panels
compare the delivered weights on identical inputs. The guide labels
its example as a CASA 4.2.1 reduction.

| Original guide | CASA 6.7.6.14 | casa-rs |
| --- | --- | --- |
| [Figure 1](https://casaguides.nrao.edu/images/c/c0/12m_WT_4.2.1.png) | ![CASA 12 m weights](artifacts/m100-12m-wt-casa.png) | ![Native 12 m weights](artifacts/m100-12m-wt-native.png) |
| [Figure 2](https://casaguides.nrao.edu/images/c/c1/7m_WT_4.2.1.png) | ![CASA 7 m weights](artifacts/m100-7m-wt-casa.png) | ![Native 7 m weights](artifacts/m100-7m-wt-native.png) |
