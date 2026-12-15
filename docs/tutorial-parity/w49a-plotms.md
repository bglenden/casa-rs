# W49A visibility plots

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

CASA 6.7.6.14 with casaplotms 2.9.1 and the native Python PlotMS task
rendered all 13 visibility plots in the W49A combination script. This
replay shares the data and `statwt` checks of the X-band work.
[Guide revision 42192](https://casaguides.nrao.edu/index.php?title=VLA_Data_Combination-W49A-CASA6.7.2&oldid=42192) ·
[W49A imaging and reweighting](https://github.com/bglenden/casa-rs/pull/2612)

The weight plots select channel 32 of window 0 in each configuration.
The horizontal axis is UV distance in wavelengths. The ordinate is the
stored MSv2 row weight for each correlation. The selected channel's flag
controls whether the point is shown, and the first antenna sets its color.
All four original pairs use the same original inputs. The adjusted pairs
use each engine's `statwt` outputs. Their `WEIGHT`, `SIGMA`, `FLAG` and
`FLAG_ROW` values agree across all 3,165,318 rows.

A separate paired case used two baselines, two correlations, distinct row
weights and partial channel flags. All 180 selected CASA coordinates agree
with the points rendered in the two native antenna groups. The guide
figures below preserve their axes, units and explicit limits. CASA and
native use distinct color palettes and axis rendering.

## UV coverage

Figures 1a–1d select channel 32 of window 0 and use limits ±1,000,000
wavelengths on both axes. Figure 5 selects channel 32 across all windows
of the same CASA-concatenated input on both engines. The native
concatenation and later imaging are tracked under #177.
[Open issue #177](https://github.com/bglenden/casa-rs/issues/177)

![Paired CASA and casa-rs UV coverage for the four configurations and their CASA combination](w49a-plotms/coverage.png)

The independent Figure 5 replay below uses each engine's own public
`concat` result from the common reweighted inputs. Run `plotms` with
`xaxis="Uwave"`, `yaxis="Vwave"`, `spw="*:32"` and `showgui=False`.
Both tables have identical UVW, flags and spectral-window frequencies.
This panel checks rendering. The [combined CLEAN comparison](w49a.md#concatenation-checks)
still exceeds the image tolerance.

| CASA 6.7.6.14 | casa-rs |
| --- | --- |
| ![CASA combined coverage](w49a-plotms/casa-uvcov.png) | ![Native combined coverage](w49a-plotms/native-uvcov.png) |

## Visibility weights

![Paired CASA and casa-rs original visibility weights for configurations A through D](w49a-plotms/original-weights.png)

![Paired CASA and casa-rs recalculated visibility weights for configurations A through D](w49a-plotms/adjusted-weights.png)

## Individual UV exports

Repeat Figures 1a–1d on freshly unpacked inputs before `statwt`. Keep
`xaxis="Uwave"`, `yaxis="Vwave"`, `spw="0:32"` and the ±1,000,000
wavelength limits on both axes. Use `showgui=False` and a text output
suffix. Compare the complete files with `cmp`, including the headers,
point order, coordinates and correlation labels. All four pairs match
byte for byte at the exported precision.

| Array | Points excluding headers | Bytes per export |
| --- | ---: | ---: |
| A | 724,569 | 58,290,867 |
| B | 739,123 | 59,900,079 |
| C | 714,532 | 58,278,270 |
| D | 732,352 | 59,691,010 |

These checks cover the point data behind the four plots. The script's
`listobs(vis="A-W49A.ms")` also returned the same nested keys and 149
exactly equal leaf values using both task providers.
