# Sunspot Band 6 image-domain comparison

Truth class: current descriptive
Last reality check: 2026-12-05
Verification: CASA 6.7.6.14 and native image products read independently by CASA

This comparison starts from the published Sunspot FITS images and the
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
| Published `Sunspot_Band6_CalibratedData.tgz`, inventoried for the remaining replay | `7f472ec825a9e851d6c6070a89f9df7ed0362915c421200c27fe01d35d2c6080` |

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
The primary-beam multiplication, the final primary-beam correction,
the rescaled total-power steps and the guide's combined image in Kelvin
remain open.
