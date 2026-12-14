# Sunspot Band 6 image-domain comparison

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: CASA 6.7.6.14 and native image products read independently by CASA

The initial control starts from the published Sunspot FITS images and the
coordinate and brightness operations in guide revision 41508.
The archive supplies a synthesized interferometer image and an
unrescaled total-power image. Its published combined image also used
the unrescaled total-power data. The guide's synthesized primary-beam
image and rescaled total-power image were unavailable for this run.
[Guide revision and archive caveat](https://casaguides.nrao.edu/index.php?oldid=41508) ·
[Reference FITS archive](https://bulk.cv.nrao.edu/almadata/public/casaguides/Sunspot_Band6_6.6.6/Sunspot_Band6_Referenceimages.tgz) ·
[Issue #165](https://github.com/bglenden/casa-rs/issues/165)

| Input | SHA-256 |
| --- | --- |
| Published `Sunspot_Band6_Referenceimages.tgz` | `1b9df888fe609eab511a26fd02c387b8a0a08a5884f404598b3466c0749f833e` |
| Published `Sunspot_Band6_CalibratedData.tgz`, used for the replay beam | `7f472ec825a9e851d6c6070a89f9df7ed0362915c421200c27fe01d35d2c6080` |

Both engines imported the same FITS inputs. For the total-power image,
they divided its Kelvin values by `0.027871518117419163`, using the FITS
frequency and beam axes and the guide's formula. They assigned the guide's
solar center of 266.01898° right ascension and −23.38648° declination,
regridded axes 0 and 1 to the synthesized image, and cropped both images
to box `100,100,400,400`. CASA independently read the image tables and
both 301 × 301 FITS exports.

| Product | Normalized RMS difference | Mask differences |
| --- | ---: | ---: |
| Imported total-power and synthesized images | `0` | 0 |
| Total power in Jy/beam with shifted coordinates | `4.00e-8` | 0 |
| Regridded total power | `4.03e-8` | 0 |
| Cropped total power, image and FITS | `4.14e-8` | 0 |
| Cropped synthesized image, image and FITS | `0` | 0 |
| Feathering control using both CASA crops | `2.80e-7` | 0 |

Both engines' regridded and cropped total-power image tables agreed in
beam, reference values, increments and pixel masks. CASA returned their
coordinate codes in direction, Stokes, spectral order for the CASA
tables and direction, spectral, Stokes order for the native tables.
The cropped FITS files agreed in all checked coordinate fields and beams.

The feathering control reads the same two CASA-generated crops with
`sdfactor=1`. The total-power input to this control has no primary-beam
scaling. Its output beam and coordinate metadata match between engines.
The following replay covers the remaining steps on the rescaled map.

## Rescaled feathering replay

The [single-dish recipe, revision 41652](https://casaguides.nrao.edu/index.php?oldid=41652)
specifies `imstat(region="circle[[400pix,400pix],80pix]")` followed by
`immath(expr="IM0*"+str(5900./res["mean"][0]))`. Follow that executable
recipe for reproducibility. The nearby prose describes an 80 arcsec square.
The command selects a circle of radius 240 arcsec on this 3 arcsec grid.
The two apertures differ. This comparison tests the published command
with the tutorial's `sdfactor=1`. Science calibration and tuning that
factor are outside the feathering exercise.

Use the two hash-verified archives above. Each implementation starts
with its own `importfits` of the original 800² single-dish map and the
512² synthesized map. CASA 6.7.6.14 and native Python both measured
20,081 pixels and 6,276.95217098 K. A separate double-precision mean
over FITS pixels satisfying (x − 400)² + (y − 400)² ≤ 80² gave
6,276.952170978 K. The shared image-region reader now accepts single
CRTF circles inline and from files, using the same parser and inclusion
test as `imsubimage`. No public signatures, file formats, provider
contracts or dependencies changed.

Use the [dirty mosaic recipe](sunspot-band6.md#dirty-interferometer-mosaic)
on the calibrated interferometer MS ending in `X2a8d.ms.split.cal` to
generate the common beam. The FITS archive does not include that table.
Starting with each rescaled disk, follow the
[conversion and feathering sequence](sunspot-band6.md#feathering-and-kelvin-export).
Each engine now computes its own regrids, crops, beam multiplication,
feathered image, primary-beam correction and Kelvin FITS file. To apply
one dimensionless beam at both header frequencies, copy each operand's
coordinate grid and replace its pixels with that engine's cropped beam.
CASA's image tool performs this fixture step for both runs. No reference
sky pixels enter the native computation.

| Product | Normalized RMS against CASA |
| --- | ---: |
| Disk after scaling | 4.84e-8 |
| Converted disk | 7.38e-8 |
| Regridded disk | 6.88e-8 |
| Disk crop and FITS | 6.74e-8 |
| Regridded beam and crop | 0 |
| Beam-weighted disk | 7.02e-8 |
| Interferometer input, crop and crop FITS | 0 |
| Feathered image | 3.22e-7 |
| Corrected image | 3.24e-7 |
| Final Kelvin table and FITS | 3.25e-7 |

All twelve image tables agreed in shape, units, masks and finite-pixel
locations. CASA reported the cropped disk beam as 26.7224109999984
versus 26.722410999998402 arcsec. All three FITS pairs agree in BUNIT,
direction axis types, reference pixels and values, increments and beam
parameters (relative tolerance 1e-8, absolute 1e-11). The difference
panels use independent symmetric scales in each product's units.

Three fresh-directory runs alternated engine order on the same host.
Summing import through crop export and beam regrid through Kelvin export
per trial gave 454, 405 and 410 ms for CASA and 556, 748 and 543 ms for
casa-rs. Median elapsed times were 410 and 556 ms. Both include the
coordinate fixture step. These exclude interpreter startup and the
common beam generation. The native final stage took about 356 ms
versus 186 ms for CASA. The timing includes table copies and I/O and
does not isolate the FFT.

### Guide panels

Each link opens the corresponding original figure. The paired images
below it use a common colour scale for CASA and casa-rs, followed by
the signed difference. Axes follow FITS pixel order. CARTA display
controls and annotation styling are illustrative.

#### [Figure 1 · Disk scaling and coordinates](https://casaguides.nrao.edu/images/8/89/Sunspot_singledish_coordinate_unit_CASA_6.5.4.png)

![Disk scaling and coordinates, scaled comparison](sunspot-band6/scaled.png)

![Disk scaling and coordinates, jyb comparison](sunspot-band6/jyb.png)

#### [Figure 2 · Direction regrid](https://casaguides.nrao.edu/images/3/3d/Sunspot_singledish_regrid_CASA_6.5.4.png)

![Direction regrid, rg comparison](sunspot-band6/rg.png)

#### [Figure 3 · Disk crop](https://casaguides.nrao.edu/images/e/e9/Sunspot_singledish_regrid_trim_CASA_6.5.4.png)

![Disk crop, rgsub comparison](sunspot-band6/rgsub.png)

#### [Figure 4 · Primary beam](https://casaguides.nrao.edu/images/a/a6/Sunspot_PB_trim_CASA_6.5.4.png)

![Primary beam, pbgrid comparison](sunspot-band6/pbgrid.png)

![Primary beam, pbsub comparison](sunspot-band6/pbsub.png)

#### [Figure 5 · Beam multiplication](https://casaguides.nrao.edu/images/7/72/Sunspot_singledish_regrid_trim_PBcorrect_CASA_6.5.4.png)

![Beam multiplication, low comparison](sunspot-band6/low.png)

#### [Figure 6 · Interferometer crop](https://casaguides.nrao.edu/images/4/4e/Sunspot_synth_trim_CASA_6.5.4.png)

![Interferometer crop, hi comparison](sunspot-band6/hi.png)

![Interferometer crop, hisub comparison](sunspot-band6/hisub.png)

#### [Figure 7 · Combination and brightness](https://casaguides.nrao.edu/images/b/b1/Sunspot_final_6.5.4.png)

![Combination and brightness, combined comparison](sunspot-band6/combined.png)

![Combination and brightness, corrected comparison](sunspot-band6/corrected.png)

![Combination and brightness, kelvin comparison](sunspot-band6/kelvin.png)
