# IRAS 16293 Band 9 imaging

Truth class: current descriptive
Last reality check: 2026-12-05
Verification: just docs-check

The Band 9 replay uses the CASA 6.6.6 guide at revision 41617. CASA 6.7.6.14
and native Python ran the same fixed visibility preparation and the published
moment requests. The native provider was revision `e83622248`, which adds a
VLA X-band beam rule to the tested base and uses the same ALMA code.
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=41617) ·
[Issue #162](https://github.com/bglenden/casa-rs/issues/162)

## Inputs

NRAO provides the calibrated measurement set, continuum and line masks, and
frozen FITS products. Both visibility runs started from independent copies of
the same calibrated measurement set. The moment runs used the same published
H13CN cube and clean mask. The original archives stay outside the default test
gates. [NRAO archives](https://bulk.cv.nrao.edu/almadata/public/casaguides/IRAS16293_Band9_6.6.6/)

| Archive | SHA-256 |
| --- | --- |
| `IRAS16293_Band9.calibrated.tavg.ms.tgz` | `70e1864ae4422e987075f212d4211e1b8356f271a77e7c2eae7e880e4342ec3d` |
| `IRAS16293_Band9_masks.tgz` | `0029dc8ace41d2efa5187a9f49e6853fe665551129628c9f9da24fd4ff1a1d4b` |
| `IRAS16293_Band9.ReferenceImages.tgz` | `87eaa8bcfc7c746d7ba9c3af62547d64823fc612b2e4388867e260f422255861` |

## Visibility preparation

Both engines ran `listobs`, saved the original flags, flagged the line
channels listed in the guide, averaged channels 20 through 3819 in each
spectral window in groups of 200, and restored the original flags. Ordered
time, antenna, field, data description, scan, and observation IDs match in
all 52,996 rows of both the original and averaged measurement sets.
Both restored sets agree in all 407,009,280 channel flags and 52,996 row flags.
The averaged sets agree in all 2,013,848 complex DATA values and their channel
flags, all 105,992 WEIGHT and SIGMA values per column, and all 158,988 UVW
components.

## Visibility-domain continuum subtraction

CASA ran the guide's `uvcontsub`. That task name is unavailable on the native
Python surface at the tested revision. The native `mstransform` continuum
fit used the same input and the guide's channel selection, fitting a constant
independently for each spectrum.

```python
from casars.tasks import mstransform

mstransform(
    vis="IRAS16293_Band9.calibrated.tavg.ms",
    outputvis="IRAS16293_Band9.calibrated.tavg.ms.contsub",
    datacolumn="data",
    douvcontsub=True,
    fitorder=0,
    fitspw=(
        "0:20~1700;2500~3820,1:20~400;500~1100;1900~3000;3450~3800,"
        "2:20~1700;2200~3100,3:800~1600;2900~3300"
    ),
)
```

All 52,996 row keys, weights, sigmas, UVW components, row flags, and channel
flags match. Of 407,009,280 complex residual samples, 67 differ by at most
`1.49e-8 Jy`, with normalized RMS `3.77e-13`.

## H13CN moment maps from the published cube

The published FITS places frequency before Stokes. After import, both routes
permuted those axes with `imtrans(order='0132')` to align with the published
clean mask, then cropped the mask to pixels 221,160 through 493,430. They
integrated channels 10 through 44 and used the published positive
`[0.4, 100]` and absorption `[-100, -0.4]` thresholds for moments 1 and 2.
The 273 × 271 product grids, brightness units, and validity masks agree in
the published FITS, the CASA replay, and the native replay. All three use
J2000 and a SIN projection. Their center and corner sky coordinates agree
within `8.89e-16 radians` per axis.

| Product | Valid pixels | Native vs. CASA normalized RMS | CASA vs. published FITS normalized RMS |
| --- | ---: | ---: | ---: |
| Integrated intensity | 73,983 | 0 | 0 |
| Positive emission velocity | 3,111 | 2.52e-12 | 1.69e-8 |
| Positive emission dispersion | 3,111 | 1.37e-12 | 1.00e-4 |
| Absorption velocity | 719 | 2.38e-12 | 9.37e-9 |
| Absorption dispersion | 719 | 1.18e-7 | 3.68e-4 |

![Published Band 9 FITS maps, CASA replay, native replay, and differences](artifacts/band9-frozen-moments.png)

The moment images represent the same sky and units within each row. The
difference panels use their own scale. The guide's CARTA illustrations show
continuum contours and a display stretch. The panel here uses the numerical
FITS maps and common per-product scales.

## Remaining guide steps

The continuum self-calibration, final continuum imaging, and H13CN cube
example specify interactive cleaning. The supplied masks set the spatial
support. The guide also calls for a person to stop after inspecting the
residuals, and the line calibration consumes tables produced by that process.
The full-resolution spectral-window cubes depend on the same calibration.
The guide's Analysis Utilities and PlotMS panels, the three image-dependent
calibration rounds, and the final continuum and line images remain open.
[Guide revision](https://casaguides.nrao.edu/index.php?oldid=41617)
