# MG0414 continuum weighting and self-calibration

The first continuum image differs by 0.107854 normalized RMS. The [independent replay](mg0414-controls.json) reproduced a difference of 0.107855 from **one** calibrated MeasurementSet. The largest difference between either reconstructed image and its corresponding guide image was 0.00000519. The guide compared CASA 6.7.6.14 with the [1.0 rehearsal build](https://github.com/bglenden/casa-rs/commit/700500667044b036abb045d4025b1ca7cf2914f7). These measurements extend the [Briggs density observation in #2778](https://github.com/bglenden/casa-rs/issues/2778). They leave the 0.001 test result unchanged.

## Why a rounding difference has this size

The [guide](https://github.com/bglenden/casa-rs/blob/700500667044b036abb045d4025b1ca7cf2914f7/tutorials/vla_mg0414_pband_line.py) uses a 256 by 256 grid with one arcsecond pixels at about 390 MHz, Briggs weighting and robustness 0.2. It selects channels 4–50, 60–147, 156–250 and 350–460 inclusive. The first continuum image has 905,179 input rows and 308,666,039 usable channel and row pairs. Both correlations must be usable. The density calculation adds each weight at its UV position and its conjugate. It counts 22,904,288 autocorrelation pairs. They influence the density before the imaging grid rejects autocorrelations.

One cell receives 57,118,585 additions. Near 2⁴¹ the spacing of consecutive single-precision values is 262,144. A weight of 124,999, typical of the sampled autocorrelations, is then less than half that spacing. Adding it leaves the accumulator unchanged. The largest single-precision density is 4.39243 × 10¹². With double precision it is 8.55356 × 10¹². The sum of squared densities enters the Briggs scale factor. A change in that cell therefore changes the weights of baselines across the image. See CASA’s `VisImagingWeight.cc` density accumulation and normalization, the autocorrelation exclusion in `GridFT.cc`, and the native [density grid](https://github.com/bglenden/casa-rs/blob/700500667044b036abb045d4025b1ca7cf2914f7/libs/imaging/casa-imaging-operator/src/weighting.rs).

## Independent controls

1. On the same 2,458 rows at eight epochs with CLEAN disabled, the PSF errors were 0.00000121 for natural, 0.00000937 for uniform and 0.000113 for Briggs weighting. All three are below tolerance on that subset.
2. On the complete first continuum input, use CASA’s calibrated DATA and the flag version saved before the first self-calibration application. Calculate the LSRK frequencies at 201 epochs and interpolate the frame ratio to each row. Form both density grids in row and channel order. For each non-autocorrelation sample, apply the Briggs weight and grid the parallel-hand mean with a seven-tap spheroidal kernel at 100 subpixel offsets per pixel. Transform the padded 320 by 320 grid, crop and correct for the gridding kernel.
3. Independently select Högbom components above 1.5 Jy with gain 0.1. Each path stops after five iterations with flux in two pixels, (131, 131) and (132, 131), using zero-based indices. Predict the component visibilities directly with the Fourier phases and interpolation kernels. Subtract them from the common observed data and regrid. Restore with the Gaussian beams fitted by one CASA deconvolution procedure on the two independently gridded PSFs. No saved component amplitudes or MODEL_DATA enter that prediction.
4. As a separate check, use each engine’s own saved DATA and MODEL_DATA. Both major-cycle residuals agree with the observed residuals to within 0.00000069. A minor-cycle residual alone misses the final visibility update and differs by about 0.03.

| Quantity | Single precision compared with CASA | Double precision compared with casa-rs |
| --- | ---: | ---: |
| Measured sum of weights | 37,476,487,921,664 | 51,064,795,561,984 |
| Relative error in replayed sum | 2.34 × 10⁻⁹ | 2.16 × 10⁻⁸ |
| PSF normalized RMS | 8.76 × 10⁻⁸ | 5.46 × 10⁻⁸ |
| Model normalized RMS | 6.08 × 10⁻⁷ | 7.63 × 10⁻⁷ |
| Residual normalized RMS | 4.87 × 10⁻⁷ | 6.62 × 10⁻⁶ |
| Restored image normalized RMS | 4.69 × 10⁻⁷ | 5.19 × 10⁻⁶ |
| Measured peak, Jy/beam | 2.41183 | 2.44952 |

The measured peaks differ by 1.56%. The larger normalized RMS includes the change in beam shape. Retaining double precision avoids losing the small weights. The calculation isolates weighting in the initial image and makes no assumption about later flagging or the spectral cube.

## Propagation through self-calibration

The first nine calibration tables have identical flags. The largest solution error is 0.000166. Bandpass SNR differs by 0.00104 and is reported separately from the guide’s solution criterion. The first two phase-only self-calibrations differ by 0.001447 and 0.001379. The amplitude and phase calibration agrees to 0.0000366. All three have identical solution flags.

| Continuum product | Sum of weights | PSF | Model | Restored image |
| --- | ---: | ---: | ---: | ---: |
| Initial | 0.36258 | 0.11696 | 0.01536 | 0.10785 |
| After phase calibration 1 | 0.36258 | 0.11696 | 0.00193 | 0.06742 |
| After phase calibration 2 | 0.36256 | 0.11697 | 0.00151 | 0.06142 |
| After amplitude and phase calibration | 0.26651 | 0.09144 | 0.000917 | 0.05178 |

Each entry is normalized RMS relative to CASA. The primary beams and masks agree in all four comparisons.

### Separating the gains from the solver

Use the complete first and last target scans, 8 and 15, with the flags saved before each application. Scan 15 had the largest errors in both gain tables. Restore the original model, data, weights and flags. Solve twice on those identical inputs, once in CASA and once in casa-rs. Then change only the model in CASA. Finally substitute the native data, weights and sigma as well and repeat the paired solve. These are the guide’s phase-only solves with reference antenna ea04 and 60 s and 30 s intervals. Match by scan, time interval, antenna and spectral window. Time centroids differ by less than 0.001 s. All matched flags agree.

| Scan and solve | Guide difference | CASA with only model changed | Further change from data and weights | Largest solver difference on matched inputs |
| --- | ---: | ---: | ---: | ---: |
| 8, first | 0.00089939 | 0.00089599 | 0.00001373 | 0.00000082 |
| 15, first | 0.00187860 | 0.00187876 | 0.00000461 | 0.00000075 |
| 8, second | 0.00083785 | 0.00005913 | 0.00087874 | 0.00000077 |
| 15, second | 0.00179006 | 0.00008789 | 0.00186681 | 0.00000083 |

Each column is a norm of a difference, so adding columns does not recover the net difference. On these scans the first effect tracks the initial model. In the second solve the incoming data have already had those first gains applied. The largest change comes from replacing those data. Neither full-table failure is counted as a pass.

The saved WEIGHT column of the second phase-calibrated MeasurementSet has already been modified by the **next** amplitude and phase application. Using that column for the earlier image gives a CASA PSF error of 0.0553. Reconstructing the original weights from inverse squared SIGMA reduces it to 0.0000000982. The control record retains both results.

### Checking all four continuum images

For the last three continuum images, reconstruct each major-cycle PSF and residual from that engine’s saved data and model. Use the flag version preceding the next application or flagging step, and the weights effective at the time of imaging. The six replays have sum-of-weights relative error below 0.00000005, PSF normalized RMS below 0.00000014 and residual normalized RMS below 0.00000070. This tests the gridding and final subtraction with the chosen models. Only the first image has the additional common-input and independently selected component test above.

## Flagging and spectral line

The full unmodified guide compared 842,646,364 flags in the last MeasurementSet. All flags agreed before RFLAG. The 31.69 million differences in the earlier #2805 report arose when RFLAG did not run. In this run, both tasks executed.

| Flag version | Autocorrelation differences | Cross-correlation differences |
| --- | ---: | ---: |
| Before RFLAG | 0 | 0 |
| After RFLAG | 15,248 | 22 |
| After flagging ea09 | 15,248 | 20 |
| After flagging ea14 | 15,248 | 12 |

CASA’s RFLAG on a private copy of the native DATA with the pre-RFLAG flags restored matched every native flag and row flag. The changes follow the data supplied to RFLAG. The final visibility DATA, WEIGHT and SIGMA have normalized RMS of 0.00007752, 0.00003110 and 0.00001680, respectively. The remaining flag differences fail the exact comparison.

The final line cube did not start on the 24 GiB Mac. Its `tclean` settings include `niter=10000000` and no major-cycle limit. The resource check estimated 483,484,505,035 bytes for product creation with 11,738,321,329 bytes available. This is a memory estimate for a worst-case history of cycles, not the observed memory use. The CASA log shows a threshold stop at 18,760 iterations in five major cycles. The unmodified run retains the task error and the eight missing cube products.

A 32 by 32 cube on the small Linux installation fixture also fails the estimate with the 10-million-iteration ceiling on both the installed RC3 and a main development build. Setting `nmajor=32` in that diagnostic lets it stop at the high test threshold after zero minor iterations. See the [full controls](mg0414-controls.json) for the exact parameters. A successful capped control cannot satisfy the unmodified guide test.
