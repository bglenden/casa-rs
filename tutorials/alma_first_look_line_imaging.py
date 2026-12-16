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
"""First Look at Line Imaging CASA 6.6.6 (CASA Guide oldid=41726)."""
# %% [markdown]
# # First Look at Line Imaging CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [First Look at Line Imaging CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=First_Look_at_Line_Imaging_CASA_6.6.6&oldid=41726) (revision `oldid=41726`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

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
    from casatasks import impbcor, listobs, tclean, uvcontsub  # type: ignore[import-not-found]
else:
    from casars.tasks import impbcor, listobs, plotms, tclean, uvcontsub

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
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python (`interactive=False` with a fixed central box mask replaces manual viewer masking); see the source CASA Guide for GUI visualization details.*
#
# This lesson steps you through imaging of spectral lines, and picks up where [First Look at Self Calibration](https://casaguides.nrao.edu/index.php/First_Look_at_Self_Calibration) left off.
#
# We start here with the self-calibrated data from the previous tutorial. We could just as easily begin with the non self-calibrated data, but we would not then benefit from the improvements that the self calibration provided.
#
# If you have not completed the previous tutorial, you'll need the self-calibrated data. You can download the full package for these First Look tutorials following the instructions at [First Look at Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging). The full package contains `twhya_selfcal.ms.tar`, or you can download `twhya_selfcal.ms.tgz` separately at https://bulk.cv.nrao.edu/almadata/public/casaguides/FirstLook_TWHya_Band7_6.6.6/twhya_selfcal.ms.tgz .
#
# Note that it often makes good sense to self-calibrate on the continuum source, even when the main science goal is to image spectral line emission. This is especially true when the continuum is bright and not overly complex. Sometimes, though, it can make better sense to self-calibrate on a spectral line, and apply those solutions to the entire data set. For now, we will apply the continuum self-cal solutions to our spectral line data to optimize our spectral line images.
#
# First, copy the self-calibrated measurement set to the current directory. This measurement set contains both spectral line and continuum data for our science target. Note that if you would like to use your own self-calibrated measurement set from the previous tutorial here, you will need to change the filename in the commands from `'twhya_selfcal.ms'` to your best result (i.e., `'twhya_selfcal_4.ms'`) throughout this tutorial.
#
# ```bash
# # In bash - ignore these two lines if you created your own selfcal.ms from First Look at Self Calibration
# rm -rf twhya_selfcal.ms
# tar -xzvf ../working/twhya_selfcal.ms.tgz
# ```
#
# The untarred measurement set will be automatically placed in your current directory, which can be verified with an `ls` command. We inspect the MS metadata first with `listobs`.

# %%
listobs_summary = listobs(vis="twhya_selfcal.ms")

# %% [markdown]
# ## Continuum subtraction
#
# Our first step is to remove the continuum emission from the UV data. Here, continuum emission means broadband emission that spans all spectral channels. The continuum may have some mild frequency dependence, and that's OK. The cleanest way to do the continuum subtraction is to operate on the UV data, fitting the amplitudes using only those spectral channels that are free from spectral line emission. We will do so using the CASA task `uvcontsub`.
#
# The main subtlety in the UV continuum subtraction is that we want to be sure to fit the continuum using only channels that contain mostly continuum (and not line) emission. To this end, the first thing that we will do is plot the integrated spectrum of the science target using the `plotms` task. We specify the science source (field 5) and plot the amplitude as a function of channel number, averaging the data over time. (The parameter `avgscan=True` tells CASA to allow time averaging across scans.)
#
# *[Guide figure: Imaging-tutorial-line-plotms-1_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-line-plotms-1_6.5.4.jpg)*

# %%
plotms(
    vis="twhya_selfcal.ms",
    xaxis="channel",
    yaxis="amp",
    field="5",
    spw="0",
    avgspw=False,
    avgtime="1e8",
    avgscan=True,
    avgbaseline=True,
    plotfile="twhya_n2hp_spectrum_before.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Inside the `plotms` tabs, you can toggle the axis to frequency and then back to channel — the N2H+ line is at 372.67249 GHz and you can see that there are several high amplitudes around channel 250 representing a weak but still visible spectral line. The rest of the spectrum seems reasonably clear for measuring the continuum. To be sure that we exclude all spectral line emission, let's avoid channels 240-280 in our continuum fit.
#
# **NOTE:** The `uvcontsub` task in CASA 6.6.6 is different than the `uvcontsub` in previous versions. The input parameters have changed, and this new task currently does not support combining spws for fitting. If you need this functionality, you can use the old version of `uvcontsub` by calling `uvcontsub_old`.
#
# In our call to `uvcontsub`, we specify the line-free regions by setting `fitspec='0:0~239;281~383'`. In this case we'll fit only a constant amplitude (flat) continuum by setting the `fitorder` to `0`. We target only `field='5'`, the science source. We want to write out the continuum-subtracted measurement set to `"twhya_selfcal.ms.contsub"`. On a larger ALMA dataset, this step may take some time depending on your computing resources.

# %%
shutil.rmtree("twhya_selfcal.ms.contsub", ignore_errors=True)
uvcontsub(
    vis="twhya_selfcal.ms",
    outputvis="twhya_selfcal.ms.contsub",
    field="5",
    spw="",
    datacolumn="data",
    fitspec="0:0~239;281~383",
    fitmethod="gsl",
    fitorder=0,
    writemodel=False,
)
contsub_listobs = listobs(vis="twhya_selfcal.ms.contsub")

# %% [markdown]
# The output is a continuum-subtracted UV data set that has the file extension `.contsub`. We can now plot that using `plotms`, similar to what we did before, and look at the spectrum, which should now contain only the spectral line. Note that `uvcontsub` preserves the field number, unlike `uvcontsub_old`.
#
# *[Guide figure: Imaging-tutorial-line-plotms-2_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-line-plotms-2_6.5.4.jpg) — A plot of amplitude vs. channel number, after continuum subtraction. Note that because the amplitude is positive definite, you don't expect the line-free channels to go entirely down to zero. They should just average to a very small value that reflects the noise.*

# %%
plotms(
    vis="twhya_selfcal.ms.contsub",
    xaxis="channel",
    yaxis="amp",
    field="5",
    spw="0",
    avgspw=False,
    avgtime="1e8",
    avgscan=True,
    avgbaseline=True,
    plotfile="twhya_n2hp_spectrum_after.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# The continuum subtraction looks reasonably good. We'll see better when we image the cube.
#
# ## Imaging the spectral line
#
# Line imaging is like continuum imaging with (as you would expect) the additional dimension of spectral information. In the call to `tclean`, we now need to set `specmode="cube"`. Further, we need to specify the third axis onto which the data will be gridded by setting appropriate values (and units) for the `start`, `width`, and `nchan` parameters. This third axis can be specified in units of channel, velocity, or frequency. Any of these choices would be valid for these data. Here, we image 15 channels in the output data cube, each 0.5 km/s in width, starting at 0 km/s in the LSRK reference frame by setting `start="0.0km/s"`, `nchan=15`, and `width="0.5km/s"`. The velocity is defined relative to the N2H+ rest frequency (`372.67249GHz`), which can be looked up in [splatalogue](http://www.cv.nrao.edu/php/splat/).
#
# We first inspect the un-deconvolved dirty cube (`niter=0`) on the `LSRK` velocity grid with `restoringbeam='common'`, `weighting='briggsbwtaper'` (`robust=0.5`, available since CASA 6.2), and `perchanweightdensity=True`.

# %%
restfreq = "372.67249GHz"
_rm_prefix("twhya_n2hp_dirty")
tclean(
    vis="twhya_selfcal.ms.contsub",
    imagename="twhya_n2hp_dirty",
    field="5",
    spw="0",
    datacolumn="corrected",
    imsize=[250, 250],
    cell="0.1arcsec",
    stokes="I",
    projection="SIN",
    specmode="cube",
    nchan=15,
    start="0.0km/s",
    width="0.5km/s",
    outframe="LSRK",
    veltype="radio",
    restfreq=restfreq,
    interpolation="linear",
    perchanweightdensity=True,
    gridder="standard",
    deconvolver="hogbom",
    restoration=True,
    restoringbeam="common",
    pbcor=False,
    weighting="briggsbwtaper",
    robust=0.5,
    niter=0,
    threshold="0.0Jy",
    interactive=False,
)

# %% [markdown]
# Next we will use `tclean` to make the cleaned cube, targeting the continuum-subtracted data. Notice the location of the emission shifts from channel to channel, showing velocity structure from the rotating disk. Since the line emission has fairly low signal-to-noise, cleaning for a few hundred iterations inside the emission region (`box[[105pix,105pix],[145pix,145pix]]`, `threshold="0.045Jy"`) captures the rotating disk signal without over-cleaning noise.
#
# *[Guide figure: Imaging-tutorial-line-clean_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-line-clean_6.5.4.jpg)*
#
# > *Headless note:* Replacing `interactive=True` manual viewer masking with `interactive=False`, `mask="box[[105pix,105pix],[145pix,145pix]]"`, and `threshold="0.045Jy"` for deterministic automated parity.

# %%
_rm_prefix("twhya_n2hp")
tclean(
    vis="twhya_selfcal.ms.contsub",
    imagename="twhya_n2hp",
    field="5",
    spw="0",
    datacolumn="corrected",
    imsize=[250, 250],
    cell="0.1arcsec",
    stokes="I",
    projection="SIN",
    specmode="cube",
    nchan=15,
    start="0.0km/s",
    width="0.5km/s",
    outframe="LSRK",
    veltype="radio",
    restfreq=restfreq,
    interpolation="linear",
    perchanweightdensity=True,
    gridder="standard",
    deconvolver="hogbom",
    restoration=True,
    restoringbeam="common",
    pbcor=False,
    weighting="briggsbwtaper",
    robust=0.5,
    mask="box[[105pix,105pix],[145pix,145pix]]",
    niter=5000,
    threshold="0.045Jy",
    interactive=False,
)

# %% [markdown]
# The output of the `tclean` task is a data cube. You can use CARTA to inspect the cube, plot spectra, estimate the noise, and overlay this result with the earlier continuum image:
#
# ```bash
# # In bash
# carta --no_browser
# ```
#
# *[Guide figure: Imaging-tutorial-line-profile_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-line-profile_6.5.4.jpg)*
#
# ## Primary beam correction
#
# As with continuum imaging, the line data cubes produced by CASA do not have the primary beam correction by default. Remember that to form an astronomically correct image of the sky, the output of `tclean` needs to be divided by this primary beam (or, in the case of mosaics, the combination of primary beam patterns used to make the mosaic). For final calculations you will therefore want to produce a primary beam-corrected version of your cube. You can create the primary beam-corrected cube in `tclean` by setting the parameter `pbcor=True`. This will produce an additional file with the extension `.image.pbcor`, which is the cleaned cube corrected for the primary beam.
#
# If you've already cleaned your data and don't want to rerun `tclean`, CASA stores the primary beam information needed to make this correction in the file with the `.pb` extension. The CASA task `impbcor` can be used to combine the `.pb` image with the output image from `tclean` to produce a primary-beam corrected image. First remove the old primary beam corrected image if it exists, then apply `impbcor`:

# %%
shutil.rmtree("twhya_n2hp.pbcor.image", ignore_errors=True)
impbcor(
    imagename="twhya_n2hp.image",
    pbimage="twhya_n2hp.pb",
    outfile="twhya_n2hp.pbcor.image",
    overwrite=True,
)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            _json_safe({"listobs": listobs_summary, "contsub_listobs": contsub_listobs}),
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

# %% [markdown]
# With the line imaging complete, we can now examine the images to get some useful information about the emission. [First Look at Image Analysis](https://casaguides.nrao.edu/index.php/First_Look_at_Image_Analysis) will take you through the conclusion of this series.
#
# ## References
# - [Imaging Algorithms](https://casadocs.readthedocs.io/en/stable/notebooks/synthesis_imaging.html#Imaging-Algorithms)
# - [beam-fitting](https://help.almascience.org/kb/articles/what-changes-were-made-to-the-psf-beam-fitting-algorithm-in-casa-6)
# - For more general resources, see [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources).
