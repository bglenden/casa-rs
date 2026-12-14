# ALMA Band 6 Sunspot imaging and feathering

Truth class: current descriptive
Last reality check: 2026-12-14
Verification: just docs-check

The original two paired runs compare the production native Python tasks with CASA 6.7.6.14
on the public ALMA AR12470 data. The first images the calibrated interferometer
visibilities through a zero-iteration mosaic. The second combines the archived
interferometer image and unrescaled total-power image on a common grid and
exports the primary-beam-corrected brightness in Kelvin. The controls follow the
published imaging and feathering recipes. [ALMA imaging recipe][imaging] ·
[CASA Guide revision 41508][feathering]

The [rescaled replay and figure comparisons](sunspot-band6-images.md#rescaled-feathering-replay) cover the full feathering sequence through Kelvin FITS export.

## Public inputs

| Input | SHA-256 |
| --- | --- |
| `Sunspot_Band6_CalibratedData.tgz` | `7f472ec825a9e851d6c6070a89f9df7ed0362915c421200c27fe01d35d2c6080` |
| `Sunspot_Band6_Referenceimages.tgz` | `1b9df888fe609eab511a26fd02c387b8a0a08a5884f404598b3466c0749f833e` |
| ALMA imaging recipe PDF | `6d3d48294d3bb05a0ba74df7d3ed14e37d3c9ec256f85319bdbdc05f98d62508` |

The calibrated archive contains
`uid___A002_Xae00c5_X2a8d.ms.split.cal`. The image archive contains
`AR12470_B6AllSpw_I.fits` and `uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.fits`.
The archive's total-power map lacks the rescaling required for scientific use.
[NRAO public data][data] · [Guide caution][feathering]

## Dirty interferometer mosaic

Apply the recipe's manual flag to a scratch copy of the calibrated MS once with
`flagdata(mode="manual", timerange="2015/12/18/20:02:35~20:08:20", flagbackup=False)`.
Pass that same table to both `tclean` implementations, with separate output
prefixes. Use `field="0,3~150"`, `spw="0,1,2,3"`, `phasecenter=0`,
`datacolumn="data"`, `stokes="I"`, `specmode="mfs"`, `imsize=[2048,2048]`,
`cell="0.15arcsec"`, `gridder="mosaic"`, `weighting="briggs"`, `robust=1`,
`mosweight=True`, `pblimit=0.3`, `interactive=False`, `parallel=False`,
`niter=0`, `deconvolver="clark"`, `pbcor=False`, `threshold="1Jy"`, `gain=0.1`,
and `savemodel="none"`. CASA reached its process open-file limit
on the first attempt and completed after its shell limit increased to 8,192.
[ALMA imaging recipe][imaging]

| Product | Normalized RMS difference |
| --- | ---: |
| Dirty image | 4.09 × 10⁻⁶ |
| Residual | 4.09 × 10⁻⁶ |
| PSF | 1.26 × 10⁻⁵ |
| Sum of weights | 0 |
| Primary beam | 9.50 × 10⁻⁸ |
| Weight | 4.70 × 10⁻⁷ |

## Feathering and Kelvin export

1. Import the two archived FITS files with `importfits`. Use `immath` to
   convert the total-power map to Jy/beam with the Guide's frequency and beam
   formula and `imhead` to set its brightness unit and direction reference to
   RA 266.01898°, Dec −23.38648°. Regrid direction axes `[0,1]` onto the
   archived 512² interferometer image and crop both images to
   `box="100,100,400,400"`. The two independent preparations matched to a
   normalized RMS difference below 4.14 × 10⁻⁸ for conversion, regrid and crop.
   The regridded and cropped total-power tables differed in the order of
   their coordinate codes.
2. Regrid the CASA dirty mosaic beam in direction onto the same archived grid
   and apply the same crop. This 301² beam had all valid pixels and ranged from
   0.7869561 to 0.9999864. Use the prepared CASA inputs for both final runs
   to isolate the downstream operations.
3. CASA `immath` rejected the original combination of the 247.990 GHz
   total-power header and 238.991 GHz interferometer beam header. Build two
   beam images with identical dimensionless pixels, one carrying the
   total-power operand's coordinates and one carrying the interferometer's.
   Both providers then multiply the total-power image by the first beam,
   `feather` with `sdfactor=1.0`, and divide by the second beam with `impbcor`.
4. Multiply by 5.555297373385269, calculated from the interferometer reference
   frequency (238.9906664214 GHz) and beam (2.2383003″ × 1.7234309″) using the
   Guide's brightness conversion. Set `BUNIT` to `K` with `imhead` and write
   the final FITS with `exportfits`. [CASA Guide revision 41508][feathering]

| Product | Normalized RMS difference |
| --- | ---: |
| Total power multiplied by the primary beam | 0 |
| Feathered image | 3.01 × 10⁻⁷ |
| Primary-beam-corrected feathered image | 3.03 × 10⁻⁷ |
| Kelvin CASA image | 3.04 × 10⁻⁷ |
| Kelvin FITS | 3.04 × 10⁻⁷ |

The dirty mosaic and final feathering pairs had exactly matching pixel masks
and passed unit, coordinate and beam comparisons. The native build used main at
`f7b7c987991ecb083b15de9273d87d00da25e5e4` with a local EVLA X-band beam change.
The Band 6 observations exercise the ALMA beam path.

![CASA, native and signed difference maps for the dirty mosaic primary beam and final Kelvin image table](sunspot-band6/paired-images.png)

The Guide's figures 1–3 illustrate the total-power unit and coordinate change,
regrid and crop. Figures 4–6 show the cropped primary beam, its multiplication
into the total-power map and the interferometer crop. Figure 7 shows
the combination and Kelvin export. The panels above show numerical controls
with the public unrescaled reference and a measured dirty mosaic beam. Generating
the calibration, reproducing the full interferometer deconvolution, and
determining a science-ready total-power scaling remain open. [Published figures
and recipes][feathering]

[data]: https://bulk.cv.nrao.edu/almadata/public/casaguides/Sunspot_Band6_6.6.6/
[imaging]: https://almascience.nrao.edu/alma-data/science-verification/sunspot-imaging
[feathering]: https://casaguides.nrao.edu/index.php?title=Sunspot_Band6_Feathering&oldid=41508
