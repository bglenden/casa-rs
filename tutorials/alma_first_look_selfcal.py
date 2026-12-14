# ---
# jupyter:
#   jupytext:
#     formats: py:percent
#     text_representation:
#       extension: .py
#       format_name: percent
#       format_version: '1.3'
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# SPDX-License-Identifier: LGPL-3.0-or-later
"""First Look at Self Calibration CASA 6.6.6 (CASA Guide oldid=41720)."""
# %% [markdown]
# # First Look at Self Calibration CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [First Look at Self Calibration CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=First_Look_at_Self_Calibration_CASA_6.6.6&oldid=41720) (revision `oldid=41720`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

# %%
import glob
import json
import os
import shutil
from pathlib import Path
from typing import Any

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE not in ("native", "casa"):
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}; expected 'native' or 'casa'")

if ENGINE == "casa":
    from casaplotms import plotms  # type: ignore[import-not-found]
    from casatasks import applycal, gaincal, listobs, split, tclean  # type: ignore[import-not-found]
else:
    from casars.tasks import applycal, gaincal, listobs, plotms, split, tclean

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)


def _rm_prefix(prefix: str) -> None:
    for match in glob.glob(f"{prefix}.*"):
        p = Path(match)
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        elif p.exists():
            p.unlink()


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if hasattr(value, "tolist"):
        return _json_safe(value.tolist())
    return value

# %% [markdown]
# ## About this Guide
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python; see the source CASA Guide for GUI visualization details.*
#
# This guide steps you through continuum imaging and self calibration
# of the science data for our science target, TW Hydra.
#
# ## Getting the Data
# You should have downloaded the data package as part of the previous imaging tutorial.  If you haven't done that yet, check the [First Look at Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging) Guide for instructions.
#
# In the previous tutorial, you made a first continuum image. We start here by repeating that step, and then we iteratively self-calibrate the
# data, focusing on short-timescale phase corrections.
#
# First, copy the calibrated and flagged data from the working directory of the data tarball. Remember that this is our best version of the data.
#
# ```bash
# # In bash - ignore these if you are continuing from First Look at Imaging
# rm -rf twhya_calibrated.ms
# tar -xvf ../working/twhya_calibrated.ms.tar
# ```
#
# Run a quick listobs to get oriented:

# %%
listobs_summary = listobs("twhya_calibrated.ms")

# %% [markdown]
# ## Summary
#
# Below is a table to preview and summarize the general selfcal process, which we follow in this guide. When calibration tables are applied to an MS, the result is saved in the Corrected column, which is used for imaging. The goal is to incrementally improve the model; `gaincal` solves for calibrations using the Data and Model columns.
#
# :- D indicates data in the Data column, which doesn't change.
# :- M0, M1, M2, and M(N) are the incrementally improved models which are transformed into uv data and stored in the Model column.
# :- P1, P2, and P(N) are the incrementally improved phase-only calibration tables with decreasing solution intervals.
# :- AP is the amp and phase calibration table made at the end.
#
# | Step | Data | Corrected | Model | Description |
# | --- | --- | --- | --- | --- |
# | Selfcal prep | D |  | M0 | - Make an initial image from D - Save the initial model image M0 into the MS Model column |
# | Round 1 | D | D*P1 | M1 | - Solve for phase corrections P1 with long solint, using D and M0 - Apply P1 and save result to Corrected - Create a new image from Corrected - Save new model image M1 to Model |
# | Round 2 | D | D*P2 | M2 | - Solve for phase corrections P2 with shorter solint, using D and M1 - Apply P2 and save result to Corrected - Create a new image from Corrected - Save new model image M2 to Model |
# | Round N | D | D*P(N) | M(N) | - Solve for phase corrections P(N) with shorter solint, using D and M2 (or M(N-1)) - Apply P(N) and save result to Corrected - Create a new image from Corrected - Save new model image M(N) to Model |
# | Final Round | D | D*P(N)*AP | M(N) | - Solve for phase AND amp corrections AP using D and M(N) while applying P(N) on-the-fly - Apply P(N) AND AP and save result to Corrected - Create a new image from Corrected |
#
# The following sections will dive into each individual step in the rightmost column and walk through the mechanics necessary to perform, apply, and iterate the solutions necessary to improve our model of the data.
#
# ## Creating a Model for Self Calibration in tclean
#
# Now, use tclean to make a continuum image of TW Hydra (field 5). This call is interactive, but the automated approach that we used
# in the last lesson would also work. See the last lesson for details. Remember that the spectral window that we will image here as continuum also contains a N2H+ emission line.
# In this case, the N2H+ emission is faint enough that neglecting to flag the line channels before imaging makes no difference to the final continuum image.
# For this and the other continuum first look tutorials, we have thus ignored the line to focus on the basic steps of imaging and self-calibration.
# In general, however, you should flag channels containing emission lines in your own data prior to imaging the continuum.
# To see how to flag line emission prior to imaging the continuum in a spectral window, please see the more advanced tutorial at [IRAS16293Band9](https://casaguides.nrao.edu/index.php/IRAS16293Band9).
#
# Clean until the residuals near TW Hydra are comparable
# to those in the rest of the image.  For example, you might place your clean mask over the central feature, only, and clean with two major cycles.
# That is, use the green arrow twice, and then click the red X to finish tclean. **Please note ** that in general, it is good procedure to clean conservatively prior to the initial iterations of self-cal. Conservatively here means shallowly, erring on the side of missing some real flux instead of including flux that might be spurious. TW Hydra, being dominated by bright, compact emission, is relatively forgiving in that respect.  For detailed discussion of these points see [the TW Hydra CASA Guide](https://casaguides.nrao.edu/index.php/TWHydraBand7_Imaging_4.3#Create_Initial_Clean_Image) and the self-calibration section of [the guide to the NA Imaging Template Script](https://casaguides.nrao.edu/index.php/Self-Calibration_Template_CASA_6.6.6).
#
# [[File:Imaging-tutorial-selfcal-1_6.5.4.jpeg|thumb|<caption>Figure 1: Residuals from the first tclean after final cycle of cleaning.
# Image Statistics: Beam 0.560", 0.416", -55.974°, RMS = 6.6 mJy  </caption>]]

# %%
# Headless parity run uses the TW Hya box mask and threshold='10mJy' in place of interactive stopping
_rm_prefix("no_selfcal")
tclean(
    vis="twhya_calibrated.ms",
    imagename="no_selfcal",
    field="5",
    spw="",
    specmode="mfs",
    deconvolver="hogbom",
    nterms=1,
    gridder="standard",
    imsize=[250, 250],
    cell=["0.1arcsec"],
    mask="box[[100pix,100pix],[150pix,150pix]]",
    weighting="briggs",
    threshold="15mJy",
    niter=5000,
    interactive=False,
    savemodel="modelcolumn",
)

# %% [markdown]
# In addition to creating an image, TCLEAN saves the cleaned "model" of the science target with
# the measurement set if the parameter savemodel="modelcolumn". This model is required for later self-calibration steps. Of
# course this model for our science target is not perfect; It's only as good as the first clean, but it's a
# good starting point. Look for the line in the log that says 'Saving model column' to be sure that the model has been saved.
#
# ## Round 1
# Now that we have our model set up, we can begin the first round of phase self-calibration on the data.
#
# ### Creating the First Phase Calibration Table
# With a model in place, we are in a position to calibrate the science
# target directly. We use `gaincal`, which is the task used both for general gain calibration using an external calibrator,  and for self-calibration.  We will focus here on phase corrections - generally good practice
# for self calibration - because amplitude self calibration has a
# larger potential to change the source characteristics (i.e. introduce artifacts).
# Figuring out the best averaging parameters is often the key to good
# self-calibration.  You would like the solution interval to be short enough so that it tracks changes in the atmospheric phase with high accuracy, but long enough so that you measure phases with good signal-to-noise.
# Also, ideally you'd like to keep solutions separate for difference spw's and polarizations, but for faint sources when you need to boost SNR, it may be necessary to average over these parameters to achieve good
# solutions. Using 30 seconds for the solution interval turns out to be a good choice for TW Hydra, but we'll start with the longest solution, solint='inf' (i.e. the full length of a scan).

# %%
shutil.rmtree("phase_1.cal", ignore_errors=True)
gaincal(
    vis="twhya_calibrated.ms",
    caltable="phase_1.cal",
    field="5",
    solint="inf",
    calmode="p",
    refant="DV22",
    gaintype="G",
)

# %% [markdown]
# Gaincal does the following: it looks at your ‘data’ column, looks at your ‘model’ column, and figures out what
# correction needs to be applied to ‘data’ in order to make it look like ‘model.’ It produces a calibration table (‘*.cal’
# file) with these corrections for each antenna and time, but it does not actually apply these corrections. Applying the
# corrections is done with the `applycal` task (see below).
#
# Figuring out the best averaging parameters is often the key to good self-calibration. You would like the solution
# interval to be short enough so that it tracks changes in the atmospheric phase with high accuracy, but long enough
# so that you measure phases with good signal-to-noise. Also, ideally you’d like to keep solutions separate for different
# spws and polarizations. For faint sources when you need to boost SNR, however, it may be necessary to average over
# these parameters to achieve good solutions.
#
# Solint Values: In gaincal, the parameter ’solint’ determines the time interval over which gaincal will derive phase
# solutions. Ideally this should be an integer multiple of your integration time (i.e. if your integration time is 3s, your
# solint values might be solint=3s, solint=6s, solint=9s, etc.). Solint can range from ‘int’ at minimum (i.e., ‘integration,’
# your integration time for a single integration) to ‘inf’ at maximum (i.e. ‘infinity,’ which is not actually infinity but
# rather the maximum time interval allowed.). If you have combine=‘’ set, setting ‘inf’ will be equivalent to combining
# all integrations within a single scan, but will not combine across scans (i.e. if your integration time is 3s, and each
# scan was 2 minutes long, setting solint=‘inf’ is equivalent to setting solint=‘120s’). If you set combine=‘scan,’ the
# effective value of solint=‘inf’ will likewise increase.
#
# Gaintype: ‘gaintype’=‘G’ will cause gaincal to derive solutions for each polarization independently. This becomes
# more important if you have a polarized source or a source whose polarization state you do not know. If your source
# is unpolarized, it is still a good idea to use ‘gaintype=G’ if you can, as this will yield the most accurate solutions.
# However, if you need to increase the S/N of your solutions, ‘calmode’=‘T’ will combine the data across polarizations
# and derive a single solution for both.
#
# In the gaincal example above, the first choice of solint is entirely arbitrary. Try it and see what you get. Our goal
# is to have no failed solutions at all, and to have good S/N on the solutions we do get. (Always S/N > 3, but ideally
# S/N>5 or better.)
#
# Try playing around with different solution intervals or averaging
# options. Bear in mind that you want the shortest possible interval
# while also retaining separate SPW and polarizations. However, none
# of this helps you if you don't get good solutions. So you generally
# will experiment with the following options: (1) combine="scan" or "spw" to
# allow solutions to cross SPW/scan boundaries, or you can do both using combine="scan,spw"; (2) increase solint to set the
# solution interval; and (3) toggling gaintype between "G" and "T" (the former generates solutions independently for each polarization, and the latter averages two polarizations before determining the solutions).
#
# It maybe helpful to graph the signal-to-noise ratio (SNR) vs. time or the phase vs. time for different settings using plotms. Note the differences in the SNR for different solint values.

# %%
if os.environ.get("CASA_RS_TUTORIAL_PLOTS") == "1":
    plotms(vis="phase_1.cal", xaxis="time", yaxis="SNR", plotfile="twhya_selfcal_1_snr.png", showgui=False, overwrite=True)

# %%
if os.environ.get("CASA_RS_TUTORIAL_PLOTS") == "1":
    plotms(vis="phase_1.cal", xaxis="time", yaxis="phase", plotfile="twhya_selfcal_1_phase.png", showgui=False, overwrite=True)

# %% [markdown]
# Plot the resulting solutions. We are finding nontrivial, though not
# enormous, solutions (a few 10s of degrees) with the two correlations
# tracking one another pretty well. If the data were already perfectly
# calibrated, these values would solve to be zero.
#
# *[Guide figure: Imaging-tutorial-selfcal-plotcal-1_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-plotcal-1_6.5.4.jpg)*

# %%
plotms(
    vis="phase_1.cal",
    xaxis="time",
    yaxis="phase",
    gridrows=3,
    gridcols=3,
    iteraxis="antenna",
    plotrange=[0, 0, -30, 30],
    coloraxis="corr",
    titlefont=7,
    xaxisfont=7,
    yaxisfont=7,
    plotfile="twhya_selfcal_1_phase_scan.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# ### Apply the First Phase Calibration
# We are happy with this solution. So let's apply it to the data using
# `applycal`. We only care about field 5 (the science target).

# %%
# In CASA
applycal(
    vis="twhya_calibrated.ms",
    field="5",
    gaintable=["phase_1.cal"],
    interp="linear",
)

# %% [markdown]
# At this point the self-calibrated data are stored in the MS in the "corrected data"
# column. Because we will want to try more rounds of self calibration,
# it's often useful (though not strictly necessary) at this point to
# split out the corrected data into a new data set. If you are restarting this tutorial, you need to first delete the output .ms and .flagversions file.

# %%
shutil.rmtree("twhya_selfcal_1.ms", ignore_errors=True)
shutil.rmtree("twhya_selfcal_1.ms.flagversions", ignore_errors=True)
split(
    vis="twhya_calibrated.ms",
    outputvis="twhya_selfcal_1.ms",
    datacolumn="corrected",
)

# %% [markdown]
# ### Create an Improved Model
#
# Now clean the self-calibrated data. Again, clean until the residuals
# on TW Hydra resemble those in the surrounding image.  We can clean a little deeper this time.
#
# *[Guide figure: Imaging-tutorial-selfcal-2_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-2_6.5.4.jpg)*

# %%
_rm_prefix("selfcal_1")
tclean(
    vis="twhya_selfcal_1.ms",
    imagename="selfcal_1",
    field="5",
    spw="",
    specmode="mfs",
    deconvolver="hogbom",
    nterms=1,
    gridder="standard",
    imsize=[250, 250],
    cell=["0.1arcsec"],
    mask="box[[100pix,100pix],[150pix,150pix]]",
    weighting="briggs",
    threshold="10mJy",
    interactive=False,
    niter=5000,
    savemodel="modelcolumn",
)

# %% [markdown]
# Image Statistics: Beam 0.559", 0.415", -55.877°, RMS = 2.4 mJy
#
# The residuals do look better this time around.  Use CARTA to
# compare the first and second images.  If you are using NRAO machines, you can navigate to your working directory in a terminal, and then type:
#
# ```bash
# # In bash
# carta --no_browser
# ```
#
# *[Guide figure: Imaging-tutorial-selfcal-comp_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-comp_6.5.4.jpg)*
#
# Copy the URL it returns and paste into a browser window to view your CARTA session.  Load the first image and then "append" the second image to bring up both (or ctrl+click in the "Open Image" dialog box to select the second image along with the first).  Create a region using the rectangle, ellipse, or polygon tool at the top.  You can save the region using "Export Regions" from the "File" menu and load it on the second image, if you like, using "Import Regions".  Then click the button at the top that looks like a calculator to view the statistics. You should see a noticeable
# improvement in the noise and some improvement in the signal, so that
# the overall signal-to-noise (dynamic range) is much improved.  If you match the raster scaling between images (by clicking the R in the Matching column for the second image in the Image List at the lower right of the CARTA window), you can also see that the noise is much more uniform in the second (i.e. post self-cal) image.  (To view the images side by side, as in Figure 4, click the "switch to multipanel" button just above the panel displaying the image in CARTA - it looks like a square.)
#
# This second clean also produces a model (if the savemodel parameter is set!), hopefully a mildly better one this time.
#
# ## Round 2
# Using our improved model, we can start the second iteration of phase self-calibration. We will continue the iterative process until improvements to the model become minimal or zero.
#
# ### Create Second Phase Calibration Table
#
# Now we will run a second round of phase-only self calibration using the improved model and a shorter time interval (solint).

# %%
shutil.rmtree("phase_2.cal", ignore_errors=True)
gaincal(
    vis="twhya_selfcal_1.ms",
    caltable="phase_2.cal",
    field="5",
    solint="170s",
    calmode="p",
    refant="DV22",
    gaintype="G",
)

# %% [markdown]
# This time we see a number of failed solutions that gaincal has flagged due to insufficient signal to noise (compared to the threshold set by minSNR). A small number of failed solutions may be expected depending on the solution interval, especially for more extended antennas in the configuration, although ideally you will find a solint that gives you no failed solutions. Failed solutions mean that those data will get flagged (i.e. no longer used)
# automatically. It is important to take into account how the resultant flagged baselines affect the beam size and image
# fidelity after each gaincal iteration.
#
# Let's plot the calibration table again.   At this point, we see much smaller phase scatter
# relative to the model, so we don't expect more phase-only self calibration to
# do much.
#
# *[Guide figure: Imaging-tutorial-selfcal-plotcal-2_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-plotcal-2_6.5.4.jpg)*

# %%
plotms(
    vis="phase_2.cal",
    xaxis="time",
    yaxis="phase",
    gridrows=3,
    gridcols=3,
    iteraxis="antenna",
    plotrange=[0, 0, -30, 30],
    coloraxis="corr",
    titlefont=7,
    xaxisfont=7,
    yaxisfont=7,
    plotfile="twhya_selfcal_2_phase_scan.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# ### Apply the Second Phase Calibration
# Apply the solutions again:

# %%
# In CASA
applycal(
    vis="twhya_selfcal_1.ms",
    field="5",
    gaintable=["phase_2.cal"],
    interp="linear",
)

# %% [markdown]
# Split the data off again.   Here you can see the work flow for heavily iterative
# self-calibration. We progressively calibrate, split.

# %%
shutil.rmtree("twhya_selfcal_2.ms", ignore_errors=True)
shutil.rmtree("twhya_selfcal_2.ms.flagversions", ignore_errors=True)
split(
    vis="twhya_selfcal_1.ms",
    outputvis="twhya_selfcal_2.ms",
    datacolumn="corrected",
)

# %% [markdown]
# ### Improve the Model Further
#
# Clean a third time.
#
# *[Guide figure: Imaging-tutorial-selfcal-3_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-3_6.5.4.jpg)*

# %%
_rm_prefix("selfcal_2")
tclean(
    vis="twhya_selfcal_2.ms",
    imagename="selfcal_2",
    field="5",
    spw="",
    specmode="mfs",
    deconvolver="hogbom",
    nterms=1,
    gridder="standard",
    imsize=[250, 250],
    cell=["0.1arcsec"],
    mask="box[[100pix,100pix],[150pix,150pix]]",
    weighting="briggs",
    threshold="10mJy",
    interactive=False,
    niter=5000,
    savemodel="modelcolumn",
)

# %% [markdown]
# Image Statistics: Beam 0.580", 0.439", -57.771°, RMS = 2.3 mJy
#
# ## Round 3
# We are still getting improvements in the model after a second round of phase self-calibration, so that provides enough impetus to begin a third round. Typically, most data that needs self-calibration will stop improving after only one or two cycles, and as mentioned above this dataset is no different. Nevertheless, we show a third iteration here to highlight the cyclical nature and demonstrate the ongoing process.
#
# ### Create the Third Phase Calibration Table
# Run a third round of phase-only self calibration using the improved model and a still-shorter time interval (solint).

# %%
shutil.rmtree("phase_3.cal", ignore_errors=True)
gaincal(
    vis="twhya_selfcal_2.ms",
    caltable="phase_3.cal",
    field="5",
    solint="30s",
    calmode="p",
    refant="DV22",
    gaintype="T",
)

# %%
# Plot the phase solutions.
plotms(
    vis="phase_3.cal",
    xaxis="time",
    yaxis="phase",
    gridrows=3,
    gridcols=3,
    iteraxis="antenna",
    plotrange=[0, 0, -30, 30],
    coloraxis="corr",
    titlefont=7,
    xaxisfont=7,
    yaxisfont=7,
    plotfile="twhya_selfcal_3_phase_scan.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# *[Guide figure: Imaging-tutorial-selfcal-plotcal-3_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-plotcal-3_6.5.4.jpg)*
#
# ### Apply the Third Phase Calibration
#
# Apply the solutions again:

# %%
# In CASA
applycal(
    vis="twhya_selfcal_2.ms",
    field="5",
    gaintable=["phase_3.cal"],
    interp="linear",
)

# %% [markdown]
# Split the data off again:

# %%
shutil.rmtree("twhya_selfcal_3.ms", ignore_errors=True)
shutil.rmtree("twhya_selfcal_3.ms.flagversions", ignore_errors=True)
split(
    vis="twhya_selfcal_2.ms",
    outputvis="twhya_selfcal_3.ms",
    datacolumn="corrected",
)

# %% [markdown]
# ### Improve the Model Again
#
# Clean for a fourth time.  Remember to set savemodel='modelcolumn' if you want to continue iterating on the self-calibration.

# %%
_rm_prefix("selfcal_3")
tclean(
    vis="twhya_selfcal_3.ms",
    imagename="selfcal_3",
    field="5",
    spw="",
    specmode="mfs",
    deconvolver="hogbom",
    nterms=1,
    gridder="standard",
    imsize=[250, 250],
    cell=["0.1arcsec"],
    mask="box[[100pix,100pix],[150pix,150pix]]",
    weighting="briggs",
    threshold="10mJy",
    interactive=False,
    niter=5000,
    savemodel="modelcolumn",
)

# %% [markdown]
# *[Guide figure: Imaging-tutorial-selfcal-image-4_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-image-4_6.5.4.jpg)*
#
# Image Statistics: Beam 0.599", 0.444", -54.643°, RMS = 2.1 mJy
#
# ## Round 4: Amplitude Self Calibration
#
# In many cases, it would be perfectly fine to stop self-calibrating once we are satisfied with our phase-only self-calibration
# solutions. In this case, however, we will move on to demonstrating amplitude+phase self-cal. This type of self-cal is potentially
# dangerous as it has much more potential to change the characteristics of the source than phase self-calibration. We
# mitigate this somewhat by setting solnorm=True, so that the solutions are normalized.
#
# ### Create an Amplitude Calibration Table

# %%
shutil.rmtree("amp.cal", ignore_errors=True)
gaincal(
    vis="twhya_selfcal_3.ms",
    caltable="amp.cal",
    field="5",
    solint="inf",
    calmode="ap",
    refant="DV22",
    gaintype="G",
    gaintable=["phase_3.cal"],
    solnorm=True,
)

# %% [markdown]
# Note that we have increased our solint back to ’inf.’ This is common for amplitude self-cal: you will want a solint
# for the amplitude self-cal that is larger than the solint for your best round of phase-only self-cal. We have also added
# the line ’gaintable=...’ This is because we don’t want to let ap self-cal have too many degrees of freedom. Instead, we
# force it to use our phase-only solutions first, before it is allowed to calculate amplitude+phase solutions.
#
# Plot the calibration table again:

# %%
plotms(
    vis="amp.cal",
    xaxis="time",
    yaxis="amp",
    gridrows=3,
    gridcols=3,
    iteraxis="antenna",
    plotrange=[0, 0, 0, 0],
    coloraxis="corr",
    titlefont=7,
    xaxisfont=7,
    yaxisfont=7,
    plotfile="twhya_selfcal_amp_scan.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# *[Guide figure: Imaging-tutorial-selfcal-plotcal-4_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-plotcal-4_6.5.4.jpg)*
#
# We see a good deal of scatter and some offsets between
# correlations. This can be easily visualized within the plotms viewer by selecting the "Display" tab, checking the "colorize" box, and selecting "corr" to colorize the data by correlation. It is at least worth looking at what the effects of applying this will be. So let's apply these solutions.
#
# ### Apply the Amplitude Calibration

# %%
# In CASA
applycal(
    vis='twhya_selfcal_3.ms',
    field='5',
    gaintable=['phase_3.cal', 'amp.cal'],
    interp='linear'
)

# %% [markdown]
# At this point the self-calibrated data live in the corrected
# column. Let's split out the corrected data once again, to preserve this calibration.

# %%
shutil.rmtree("twhya_selfcal.ms", ignore_errors=True)
shutil.rmtree("twhya_selfcal.ms.flagversions", ignore_errors=True)
split(
    vis="twhya_selfcal_3.ms",
    outputvis="twhya_selfcal.ms",
    datacolumn="corrected",
)

# %% [markdown]
# ### Create the Final Image
#
# Clean a fifth time to view our results.  Since we don't plan to do another round of calibration, no need to use savemodel='modelcolumn' here.
#
# *[Guide figure: Imaging-tutorial-selfcal-4_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-selfcal-4_6.5.4.jpg)*

# %%
_rm_prefix("selfcal_amp")
tclean(
    vis="twhya_selfcal.ms",
    imagename="selfcal_amp",
    field="5",
    spw="",
    specmode="mfs",
    deconvolver="hogbom",
    nterms=1,
    gridder="standard",
    imsize=[250, 250],
    cell=["0.1arcsec"],
    mask="box[[100pix,100pix],[150pix,150pix]]",
    weighting="briggs",
    threshold="10mJy",
    interactive=False,
    niter=5000,
)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(_json_safe({"listobs": listobs_summary}), indent=2) + "\n",
        encoding="utf-8",
    )

# %% [markdown]
# Image Statistics: Beam 0.598", 0.446", -54.912°, RMS = 2.0 mJy
#
# This time, notice from the residuals that you can clean more deeply. After 4 main cycles, the background residuals look very random on
# the scale of the beam size. This is good!
#
# Compare the fourth and fifth images (you can use an `imstat` command or inspect the images in CARTA). The noise level is better, while the flux has not changed markedly (this is very
# good, it's what we worry about with amplitude self calibration).
#
# By assuming that the previous cleans represent good models we have
# managed to improve the signal-to-noise on the data by over a factor of 3. Not bad!
#
# Whether you are satisfied with the apcal self-calibration in this case or not, it is very important to understand that
# amplitude+phase self-cal is not always successful, nor is it always necessary. If you can get good solutions with apcal
# self-calibration, you will likely have improved your S/N ratio by an order of magnitude or more over the non-self-
# calibrated data. Likewise, if you have had a significant improvement with phase-only self-cal, and you can’t get good
# solutions for amplitude+phase, that’s okay - you have still significantly improved your data!
#
# In this case the fifth image is our best continuum image. We can use the data
# set (twhya_selfcal.ms) to proceed with later work.  In the next lesson we'll do UV
# continuum subtraction and line imaging.
#
# (ASIDE: Note that you would need to do the primary beam correction on this data
# in the same way as you corrected the previous continuum image before
# making science measurements).
#
# Now that the continuum has been fully imaged, we can move on to [First Look at Line Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Line_Imaging) to image the N2H+ line in this data.
#
# ## References
#
# The following references are useful for this guide:
# - [Summer School Imaging Workshop](https://web.cvent.com/event/90ae72df-7675-41b5-b056-48af11e1aa7f/websitePage:6bbf1462-9f9f-4204-bd93-36032f793bc4)
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
#
# **[Return to the Main Page](https://casaguides.nrao.edu/index.php/Guide_NA_ImagingTemplate)**
