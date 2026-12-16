# M100 visibility weights

Truth class: current descriptive
Last reality check: 2026-12-16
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

## Initial concatenation checks at `e83622248`

The archived controls contain optional POINTING columns with zero rows.
The native concat request stopped at that schema. An isolation run used
copies on a path without spaces, where both engines received the same inputs
after the four empty optional columns were removed. CASA wrote the
`visweightscale=[1, 0.193]` output and the unscaled concat after `statwt`.
Native concat refused the remaining preservation gaps in the ASDM and
ancillary subtables, the FIELD direction reference columns, and
SPECTRAL_WINDOW BBC_NO. This first run left both concat products and the guide's combined
plots open. See the [updated full guide run](#full-guide-channel-plots) below.
[Native concat scope](https://github.com/bglenden/casa-rs/issues/939) ·
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=42056)

## Full guide channel plots

The [data weights guide](https://github.com/bglenden/casa-rs/blob/700500667044b036abb045d4025b1ca7cf2914f7/tutorials/alma_m100_data_weights.py) now
runs through both concatenations and the plots on the full archives.
The 1.0 RC3 native rehearsal took 2,614 s on the Mac mini, peaked at
10.62 GiB resident memory and reported no task gaps or plotting errors.
The CASA 6.7.6.14 reference took 5,621 s. The runs used different
scratch storage, so the elapsed times are descriptive.

All seven MeasurementSets passed the keyed comparison. The combined
CO, scaled and reweighted tables differ in physical row order. DATA,
FLAG and WEIGHT agree exactly, including all 3,545,326,080 samples of
the scaled output. SIGMA differs there by 3.75 × 10⁻⁸ normalized RMS
and agrees exactly elsewhere. The structured listobs comparison and
all 491,674 weight-overlay coordinates match. The 25 PNG pairs passed
the presence and nonblank checks, which do not test pixel identity.

For amplitude against channel, the guide sets `avgtime='1e8'`,
`avgscan=True`, `iteraxis='spw'` and `exprange='all'`. Reproduce the
small 12 m control with `antenna='2&3;2&12'`, `field='1,2'` and
`spw='0:78~105,1:78~105'`. This selection spans three observations.
The first panel used to contain 200 points where CASA exported 600.
A long time bin may span scans but must still respect observation and
array boundaries. With the same time groups for export and plotting,
the text matches all 1,200 channel and amplitude pairs at CASA's text
precision. The unrounded coordinates sent to the renderer have identical
channels and 0.00000109 normalized RMS or less in amplitude against that
export across the two windows.

The final rendering check repeated just the two full-size plots after
correcting automatic margins. All ten spectral-window pages contained
data. It used 10.92 GiB peak resident memory for the two calls together.

| Input | Pages | Points rendered | Coordinate file in bytes |
| --- | ---: | ---: | ---: |
| 12 m | 4 | 273,378,600 | 4,374,057,600 |
| 7 m | 6 | 81,285,668 | 1,300,570,688 |

For this unthinned path, the time plan scales with selected rows. Each
batch accumulates up to 1,048,576 correlation-channel values or one
larger time group. Each point uses two 64-bit coordinates on disk.
The renderer draws at most one million markers per batch, preserving
point order, plot limits and a single legend entry per layer.
