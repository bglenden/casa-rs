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
"""AntennaeBand7 Imaging 6.6.6 (CASA Guide oldid=41615)."""
# %% [markdown]
# # AntennaeBand7 Imaging 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [AntennaeBand7 Imaging 6.6.6](https://casaguides.nrao.edu/index.php?title=AntennaeBand7_Imaging_6.6.6&oldid=41615) (revision `oldid=41615`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

# %% [markdown]
# *(Verified upstream for CASA checked_6.6.6)*
#
# ## Overview
#
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python (`interactive=False` with the fixed iteration limits stated in the guide replaces manual red-X stopping, and `plotms(..., showgui=False)` saves PNGs directly); see the source CASA Guide for GUI visualization details.*
#
# Details of these observations are provided at [AntennaeBand7](https://casaguides.nrao.edu/index.php/AntennaeBand7). This tutorial picks up where [AntennaeBand7_Calibration](https://casaguides.nrao.edu/index.php/AntennaeBand7_Calibration) leaves off, with fully calibrated measurement sets of the split out science target. If you wish to skip the Calibration guide, you may obtain the calibrated data *Antennae_Band7_CalibratedData.tgz* from [AntennaeBand7#Obtaining_the_Data](https://casaguides.nrao.edu/index.php/AntennaeBand7#Obtaining_the_Data). Extract it and cd to the extracted directory:
#
# ```bash
# # In bash
# tar -xvzf Antennae_Band7_CalibratedData.tgz
# cd Antennae_Band7_CalibratedData
# ```
#
# ## Confirm your version of CASA
#
# This guide has been written for CASA release 6.6.6-17.  Please confirm your version before proceeding.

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
    from casatasks import applycal, exportfits, gaincal, immoments, imstat, listobs, tclean, uvcontsub  # type: ignore[import-not-found]
else:
    from casars.tasks import applycal, exportfits, gaincal, immoments, imstat, listobs, plotms, tclean, uvcontsub

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)

DATA_SUBDIR = WORK_DIR / "Antennae_Band7_CalibratedData"
NORTH_MS = str(DATA_SUBDIR / "Antennae_North.cal.ms") if (DATA_SUBDIR / "Antennae_North.cal.ms").is_dir() else "Antennae_North.cal.ms"
SOUTH_MS = str(DATA_SUBDIR / "Antennae_South.cal.ms") if (DATA_SUBDIR / "Antennae_South.cal.ms").is_dir() else "Antennae_South.cal.ms"
NORTH_CONTSUB_MS = "Antennae_North.cal.ms.contsub"
SOUTH_CONTSUB_MS = "Antennae_South.cal.ms.contsub"


def _rm_prefix(prefix: str, *, include_mask: bool = True) -> None:
    for match in glob.glob(f"{prefix}.*"):
        if not include_mask and match.endswith(".mask"):
            continue
        p = Path(match)
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        elif p.exists():
            p.unlink()


def _rm_dir(path: str) -> None:
    shutil.rmtree(path, ignore_errors=True)


def _rm_file(path: str) -> None:
    p = Path(path)
    if p.exists():
        p.unlink()


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if hasattr(value, "tolist"):
        return _json_safe(value.tolist())
    return value


listobs_summary = listobs(vis=NORTH_MS, listfile="Antennae_North.cal.listobs.txt", overwrite=True)
listobs_south = listobs(vis=SOUTH_MS, listfile="Antennae_South.cal.listobs.txt", overwrite=True)

# %% [markdown]
# ## Imaging Mosaics
#
# <div style="background-color: #E0FFFF; padding: 10px; font-family: 'Consolas', monospace;>
# If you are unfamiliar with the concepts of basic radio imaging and mosaicking, pause here and
# review, for example, [Imaging Basics](http://www.aoc.nrao.edu/events/synthesis/2022/slides/siw2022_imaging_wilner.pdf) and [Mosaicking](http://www.aoc.nrao.edu/events/synthesis/2022/slides/bsmMosaicking2022.pdf) lectures from a Synthesis Imaging Workshop.
# </div>
#
# Mosaics like other kinds of images are created in the CASA task `tclean`. To invoke mosaic mode, you simply set the parameter **gridder='mosaic**'. This is a joint deconvolution algorithm that works in the uv-plane. A convolution of the primary beam patterns for each pointing in the mosaic is created, known as the "primary beam response function." The corresponding image of the mosaic PB response function will be called *<imagename>.pb*.
#
# Additionally, for mosaics it is essential to pick the center of the region to be imaged explicitly using the **phasecenter** parameter. Otherwise it will default to the first pointing included in the **field** parameter -- since this is often at one corner of the mosaic, the image will not be centered. For the Northern mosaic, the center pointing corresponds to field 12. Note that during the final `split` in the calibration section that selected only the Antennae fields, the field IDs were renumbered, so that the original centers (shown in the [Overview](https://casaguides.nrao.edu/index.php/AntennaeBand7#ALMA_Data_Overview)) have changed: field 14 becomes 12 for the Northern mosaic and field 18 becomes 15 for the Southern mosaic. You can also set an explicit coordinate (see the `tclean` help for syntax).
#
# ## Continuum Imaging
#
# #### Determine Line-Free Channels
# *[Guide figure: Antennae_North-AMPvsCH_6.1.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North-AMPvsCH_6.1.png)*
# *[Guide figure: Antennae_South-AMPvsCH_6.1.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_South-AMPvsCH_6.1.png)*
#
# We will make 345 GHz continuum images for the two regions. We use the task `tclean` over the channels that are free of the line emission; we avoid the edge channels which tend to be noisier due to bandpass rolloff effects. The line-free channels are found by plotting the average spectrum (all fields). We find the CO(3-2) line from channels 50 to 100 in the southern mosaic (Figure 1), and from 70 to 100 in the northern mosaic (Figure 2).

# %%
_rm_file("Antennae_North-AMPvsCH.png")
plotms(
    vis=NORTH_MS,
    xaxis="channel",
    yaxis="amp",
    avgtime="1e8",
    avgscan=True,
    plotfile="Antennae_North-AMPvsCH.png",
    overwrite=True,
    showgui=False,
)

# %%
_rm_file("Antennae_South-AMPvsCH.png")
plotms(
    vis=SOUTH_MS,
    xaxis="channel",
    yaxis="amp",
    avgtime="1e8",
    avgscan=True,
    plotfile="Antennae_South-AMPvsCH.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# The **avgtime** is set to a large value so that it averages over all the integrations, and **avgscan** is set to allow averaging of the different scans.
#
# Next we create continuum images from the line-free channels.
#
# #### Northern Continuum Mosaic
#
# *[Guide figure: Antennae_North.Cont.Dirty.image.File.Info.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.Cont.Dirty.image.File.Info.png)*
# *[Guide figure: Antennae_North.Cont.Dirty.image.CARTA.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.Cont.Dirty.image.CARTA.png)*
# *[Guide figure: Antennae_North.Cont.Clean.residual.tclean.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.Cont.Clean.residual.tclean.png)*
#
# For illustrative purposes we first make a dirty image to see if there is emission and what the exact beam size is. It should be on the order of 1" but this will vary a bit according to the uv-coverage in the actual data. We will start with a **cell** size of 0.2" to oversample the beam by a factor of 5. The **imsize** needs to be large enough given the cell size to comfortably encompass the mosaic. From the mosaic footprints shown in the [Overview](https://casaguides.nrao.edu/index.php/AntennaeBand7#ALMA_Data_Overview), we can see that the Northern mosaic **imsize** needs to be about 1 arcmin. With 0.2" pixels, this requires **imsize=300**.
#
# Other essential `tclean` parameters for this case include:
# ***vis='Antennae_North.cal.ms' **: The calibrated dataset on the science target. `tclean` will always use the CORRECTED DATA column (if it exists).
# ***imagename='Antennae_North.Cont.Dirty' **:  The base name of the output images:
#   - <imagename>.image # the final restored image
#   - <imagename>.pb # the primary beam response
#   - <imagename>.image.pbcor # the primary beam-corrected image (if **pbcor=True**)
#   - <imagename>.weight # the primary beam coverage (**gridder=’mosaic’ or 'awproject' ** only)
#   - <imagename>.model # the model image
#   - <imagename>.residual # the residual image
#   - <imagename>.psf # the synthesized (dirty) beam
# ***spw='0:1~50;120~164' **: To specify only the line-free channels of spectral window 0.
# ***specmode='mfs' **: Multi-Frequency Synthesis: The default mode, which produces one image from all the specified data combined. This will grid each channel independently before imaging. For wide bandwidths this will give a far superior result compared to averaging the channels and then imaging.
# ***restfreq='345.79599GHz' **: The rest frequency of CO(3-2) can be found with [splatalogue](http://www.splatalogue.online/).
# ***niter=0**: Maximum number of tclean iterations. (**niter=0 will do no cleaning**)
#
# In CASA 5.4 and later, `tclean` calls with **gridder=mosaic** have an additional parameter **mosweight** with a default of **True**. When **mosweight=True**, the gridder weights each field in the mosaic independently. The **mosweight** parameter is particularly important for mosaics with non-uniform sensitivity, with rectangular shapes, or when using more uniform values of robust Briggs weighting.
#
# Starting in CASA 6.2, the [beam-fitting](https://help.almascience.org/kb/articles/what-changes-were-made-to-the-psf-beam-fitting-algorithm-in-casa-6) algorithm has been updated.

# %%
_rm_prefix("Antennae_North.Cont.Dirty")
tclean(
    vis=NORTH_MS,
    imagename="Antennae_North.Cont.Dirty",
    field="",
    phasecenter=12,
    specmode="mfs",
    deconvolver="hogbom",
    restfreq="345.79599GHz",
    spw="0:1~50;120~164",
    gridder="mosaic",
    mosweight=True,
    imsize=300,
    cell="0.2arcsec",
    interactive=False,
    niter=0,
)

# %% [markdown]
# After tclean has finished, you should now open the image in CARTA. If using NRAO machines, you can open a new terminal tab, cd to the working directory, then type:
#
# ```bash
# # In bash
# carta --no_browser
# ```
#
# Copy the output URL into a browser to view your CARTA session. Select *Antennae_North.Cont.Dirty.image*. Before clicking Load, you will see File Information displayed. The restoring beam size is about 1.23" x 0.72", with a position angle (P.A.) of 85.4 degrees. Once you load the image, you can see this information again by opening the Header dialog and selecting the File Information tab (see Fig 3).
#
# Yes, there is definitely a detection in the vicinity of the Northern nucleus. Draw a region near (but not including) the center and open the Statistics widget. The rms noise is about 0.5 mJy/beam in the dirty image (see Fig 4).
#
# Next we switch to refined values of **cell='0.13arcsec' ** and **imsize=500** based on the observed beam size. We also switch to interactive mode so that you can create a clean mask using the polygon tool (note you need to double click inside the polygon region to activate the mask). We have included an example mask to use in Antennae_Band7_CalibratedData.tgz. If you would like to use your own mask, make sure to removed the mask file before running the command below. Otherwise, you can edit the mask within the clean GUI.
#
# ***niter=1000**: Maximum number of clean iterations -- **we will stop interactively**
# ***threshold='0.4mJy' **: Stop cleaning if the maximum residual is below this value (the dirty rms noise)
# ***interactive=True**: Clean will be periodically interrupted to show the residual clean image. Interactive clean mask can be made. If no mask is created, no cleaning is done.

# %%
_rm_prefix("Antennae_North.Cont.Clean")
tclean(
    vis=NORTH_MS,
    imagename="Antennae_North.Cont.Clean",
    field="",
    phasecenter=12,
    deconvolver="hogbom",
    specmode="mfs",
    restfreq="345.79599GHz",
    spw="0:1~50;120~164",
    gridder="mosaic",
    mosweight=True,
    imsize=500,
    cell="0.13arcsec",
    interactive=False,
    niter=32,
    threshold="0.4mJy",
)

# %% [markdown]
# <div style="background-color: #E0FFFF; padding: 10px; font-family: 'Consolas', monospace;>
# If you get an error using `rmtables` similar to "Cannot delete file <filename> because table is still open in this process," you may need to close CASA and/or CARTA to unlock the files.
# </div>
#
# Click the green circular arrow to start a major cycle. The residuals are "noise-like" after only 1 major cycle of ~32 iterations (minor cycles) (see Figure 5), so hit the red X symbol in the interactive window to stop cleaning here.
#
# Note that if you run the `tclean` task again with the same **imagename**, without deleting the existing <imagename>.* files, `tclean` assumes that you want to continue cleaning the existing images. We put an `rm` command before the `tclean` command to guard against this, but sometimes this is what you want.
#
# #### Southern Continuum Mosaic
#
# *[Guide figure: Antennae_South.Cont.Clean.residual.tclean.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_South.Cont.Clean.residual.tclean.png)*
#
# For the southern mosaic we modify the **phasecenter**, mosaic **imsize**, and the line-free channels (**spw**) to be consistent for this mosaic. We also bypass the dirty image step we did above for the Northern mosaic. As above, the mosaic size can be judged from the [Overview](https://casaguides.nrao.edu/index.php/AntennaeBand7#ALMA_Data_Overview). We expect the beam to be about the same and use the same **cell** size. Again, you can use the provided mask or make your own.

# %%
_rm_prefix("Antennae_South.Cont.Clean")
tclean(
    vis=SOUTH_MS,
    imagename="Antennae_South.Cont.Clean",
    field="",
    phasecenter=15,
    specmode="mfs",
    restfreq="345.79599GHz",
    spw="0:1~30;120~164",
    gridder="mosaic",
    mosweight=True,
    deconvolver="hogbom",
    imsize=750,
    cell="0.13arcsec",
    interactive=False,
    niter=31,
    threshold="0.4mJy",
)

# %% [markdown]
# The beam size is reported in the logger as 1.14"x0.66" with P.A.=61.5 deg, which is a little better than the North beam due to better uv-coverage.
#
# Click the green arrow to run one major cycle. We hit the stopping threshold after ~31 iterations (minor cycles). The residuals now look noise-like and we can stop cleaning (see Figure 6). Hit the red X to close the tclean GUI.
#
# <br clear="all">
#
# #### Continuum Image Statistics
#
# *[Guide figure: Antennae_North.Cont.Clean.image.rms.polygon.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.Cont.Clean.image.rms.polygon.png)*
# *[Guide figure: Antennae_North.Cont.Clean.image-Antennae_South.Cont.Clean.image.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.Cont.Clean.image-Antennae_South.Cont.Clean.image.png)*
#
# You can determine statistics for the images using the task `imstat`:

# %%
imstat_north_cont = imstat("Antennae_North.Cont.Clean.image")
imstat_south_cont = imstat("Antennae_South.Cont.Clean.image")

# %% [markdown]
# From this we find that for the Northern continuum image the peak (max) is 3.80 mJy/beam and the rms (sigma) is 0.49 mJy/beam. For the Southern continuum we find a peak (max) of 4.78 mJy/beam and an rms (sigma) of 0.47 mJy/beam.
#
# However, the calculation of the rms comes with a couple of caveats. First, the mosaic primary beam response rolls off toward the edges of the mosaic, as do correspondingly the flux density and rms. Thus if you don't restrict the measurement to areas of full sensitivity, the apparent rms is skewed downward. Second, since there is real emission in the image, the rms will be skewed upward (with the error increasing with brighter emission). Both can be solved by picking boxes that exclude the edges of the mosaic and the real emission. It is often easier to use CARTA to display the image and then interactively use the region tools to get the statistics.
#
# Open* 'Antennae_North.Cont.Clean.image' *in CARTA. Draw a region that avoids the edges and emission (see Figure 5), and view the Statistics widget. You may measure an rms that differs by a few percent from the value reported by `imstat`. Repeat this for* 'Antennae_South.Cont.Clean.image'.* Again, you may measure an rms slightly different than what we got from using `imstat` with no constraints.
#
# How does this compare to theory? You can find out using the [ALMA sensitivity calculator](https://almascience.nrao.edu/proposing/sensitivity-calculator). The continuum bandwidth of the Northern mosaic is about 1 GHz and about 0.85 GHz for the Southern mosaic. The number of antennas is about 12 and the time on a single pointing is about 300s. This yields an expected rms of about 1 mJy/beam. However, this needs to be decreased by about a factor of 2.5 near the center of the mosaic due to the hexagonal Nyquist sampling of the mosaic (radial spacing~0.37*HPBW) for a theoretical rms of about 0.4 mJy/beam, in good agreement with observation.
#
# Finally, use CARTA to export .png images of both the North and South mosaics. You can view the images side by side by enabling multi-panel view in the image viewer, and you may wish to enable "Raster scaling matching."
#
# <br clear="all">
#
# ## Continuum subtraction
#
# In these data, the continuum emission is too weak to contaminate the line emission (i.e. the peak continuum emission is less than the rms noise in the spectral line channels). Nevertheless, for illustrative purposes we demonstrate how to subtract the continuum emission in the uv-domain using the task `uvcontsub`.

# %%
_rm_dir(NORTH_CONTSUB_MS)
uvcontsub(
    vis=NORTH_MS,
    outputvis=NORTH_CONTSUB_MS,
    fitspec="0:1~50;120~164",
    fitorder=1,
)
_rm_dir(SOUTH_CONTSUB_MS)
uvcontsub(
    vis=SOUTH_MS,
    outputvis=SOUTH_CONTSUB_MS,
    fitspec="0:1~30;120~164",
    fitorder=1,
)

# %% [markdown]
# Here, **fitspec** specifies the line-free channels to fit. Higher fit order than 1 are not recommended. If you do not have line-free channels on both sides of the line **fitorder=0** is  recommended.
#
# ## CO(3-2) Imaging
#
# #### Choose Frame and Velocity Channels
#
# *[Guide figure: North_CO3_2_vel_6.1.png](https://casaguides.nrao.edu/index.php/File%3ANorth_CO3_2_vel_6.1.png)*
# *[Guide figure: South_CO3_2_vel_6.1.png](https://casaguides.nrao.edu/index.php/File%3ASouth_CO3_2_vel_6.1.png)*
#
# Now we are ready to make cubes of the line emission. The imaging parameters are similar to the continuum except for
# those dealing with the spectral setup: **specmode**, **start**, **width**, **nchan**, **restfreq**, and **outframe** parameters.
#
# As noted above, setting **specmode='mfs**' gives an output image with only one channel, and is used for continuum imaging. **specmode='cube**' creates output data cubes with one or more channels.
#
# Data are taken using constant frequency channels.
# For spectral line analysis it's often more useful to have constant velocity channels, and this is also the best way to make images of multiple lines with the exact same channelization for later comparison.
# For **specmode='cube**', the desired **start** and **width** also need to be given in velocity units for the desired output frame.
#
# It is important to note that ALMA does not do on-line Doppler Tracking and the native frame of the data is TOPO. If you do not specify **outframe** the output cube will also be in TOPO, which is not very useful for scientific analysis.
# The Doppler Shift is taken out during the regridding to the desired outframe in `tclean` or alternatively it can be done separately by the `cvel2` task which would need to be run before `tclean`.
#
# To see what velocity parameters you want to set in `tclean`, it is useful to make a plot in `plotms` in the desired output frame. Note these plots take a little longer because of the frame shift. In order to compare with recent SMA data, we chose LSRK, but it should be noted that many papers of this source are in the BARY frame.

# %%
_rm_file("North_CO3_2_vel.png")
plotms(
    vis=NORTH_CONTSUB_MS,
    xaxis="velocity",
    yaxis="amp",
    avgtime="1e8",
    avgscan=True,
    transform=True,
    freqframe="LSRK",
    restfreq="345.79599GHz",
    plotfile="North_CO3_2_vel.png",
    overwrite=True,
    showgui=False,
)

# %%
_rm_file("South_CO3_2_vel.png")
plotms(
    vis=SOUTH_CONTSUB_MS,
    xaxis="velocity",
    yaxis="amp",
    avgtime="1e8",
    avgscan=True,
    transform=True,
    freqframe="LSRK",
    restfreq="345.79599GHz",
    plotfile="South_CO3_2_vel.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# <br clear="all">
#
# #### Northern Mosaic Cube
#
# Similar to continuum, it is very important that you make a clean mask. For this example we will create a single clean mask that encompasses the line emission in every channel and apply it to all channels. This is much better than no clean mask, though not quite as good as making an individual mask for each channel.
#
# *[Guide figure: North_interact_6.1.png](https://casaguides.nrao.edu/index.php/File%3ANorth_interact_6.1.png)*
# *[Guide figure: Antennae_North.CO3_2Line.Clean.image.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.CO3_2Line.Clean.image.png)*
#
# Notable parameters included in the `tclean` call are:
# ***specmode='cube**', **outframe='LSRK**', **restfreq='345.79599GHz**'. We use 'cube' mode to create an output data cube. We set the velocity information in the Local Standard of Rest frame (kinematic definition), and use the rest frequency of the CO(3-2) line.
# ***nchan=70**, **start='1200km/s**', **width='10km/s**': To produce a data cube with 70 channels, starting at 1200 km/s, and with velocity widths of 10 km/s. That will include all the CO(3-2) emission in both mosaics.
# ***imsize=500**, **cell='0.13arcsec**': An image size of 65 arcsec, with pixels of 0.13 arcsec (about one-fifth the minor axis of the synthesized beam). We make the imsize larger than the mosaic to increase the dirty beam image size, as the emission is quite extended along the mosaic.
# ***weighting='briggsbwtaper**', **robust=0.5**: Weighting to apply to visibilities. Weighting has been changed to 'briggsbwtaper'. This is a new weighting scheme available starting in CASA 6.2. See [Imaging Algorithms](https://casadocs.readthedocs.io/en/stable/notebooks/synthesis_imaging.html#Imaging-Algorithms) for more information. We use robustness parameter 0.5 (in between natural and uniform weighting).
# ***niter=20000**: Maximum number of clean iterations. With complex emission structure like that found in the Antennae CO data, we will need a large number of iterations to clean the emission. Note that you can increase the number of iterations allowed on-the-fly in the interactive `tclean` window.
# ***threshold='5.0mJy**': Stop cleaning if the maximum residual is below this value.
# The threshold is set to roughly the rms of a single line-free channel for each dataset.
# ***savemodel='modelcolumn**': This saves the clean model to the ms file. We will need this for self-calibration later.

# %%
_rm_prefix("Antennae_North.CO3_2Line.Clean")
tclean(
    vis=NORTH_CONTSUB_MS,
    datacolumn="data",
    imagename="Antennae_North.CO3_2Line.Clean",
    spw="0",
    field="",
    phasecenter=12,
    specmode="cube",
    outframe="LSRK",
    restfreq="345.79599GHz",
    nchan=70,
    start="1200km/s",
    width="10km/s",
    gridder="mosaic",
    mosweight=True,
    deconvolver="hogbom",
    imsize=500,
    cell="0.13arcsec",
    pblimit=0.2,
    restoringbeam="common",
    interactive=False,
    weighting="briggsbwtaper",
    robust=0.5,
    niter=5000,
    threshold="5.0mJy",
    savemodel="modelcolumn",
)

# %% [markdown]
# Figure 10 shows what the final clean box should look like. Cycle through the channels until you reach ~1650 km/s, where you can more easily see where to draw the clean box around the CO emission. Be sure to check the circle next to 'All Channels' when making your clean mask. Now clean using the green circle arrow. You can watch the progress in the logger. When the first ~650 iterations are done, the viewer will show the residual map for each channel. Cycle through the channels and see whether you are still happy with the clean box in each channel with significant signal. The "Erase" button can help you fix mistakes. If necessary, adjust. It is often useful to adjust the colorscale with the "plus" (crossing arrows) icon. To make it go a bit faster, you can increase **iteration** interactively to 200 or 300, but don't overdo it.
#
# These data are pretty severely *dynamic range* limited, in part due to the sparse uv coverage. In other words, the noise in bright channels is set by a maximum signal-to-noise. This effectively prevents us from stopping clean based on an rms based **threshold** because the effective rms changes as a function of the brightest signal in each channel. Thus, in this case we need to stop clean interactively. Below an approximate number of **iterations** is given to help you decide when to quit. The **threshold** that is set in the CO(3-2) clean commands are about equal to the noise in a line-free channel and is only there to prevent clean running forever if you fail to stop it. You are not intended to clean to this **threshold**.
#
# Also, we are going to self-calibrate the data so it's best to be conservative here - it can be difficult in images like these to discern real features from artifacts. If in doubt, don't include it in the clean mask. Keep cleaning and see if the feature becomes weaker. You cannot lose real emission by not masking it, but you can create a brighter feature by masking an artifact.
#
# Stop cleaning after ~5000 iterations (Red X), when the artifacts start to look as bright as the residual. Note again that we are not cleaning to the theoretical noise level.
#
# Inspect the resulting data cube in CARTA (Fig 11):  
#
# *Antennae_North.CO3_2Line.Clean.image*
#
# <br clear="all">
#
# #### Southern Mosaic Cube
#
# *[Guide figure: South_interact.png](https://casaguides.nrao.edu/index.php/File%3ASouth_interact.png)*
# *[Guide figure: Antennae_South.CO3_2Line.Clean.image.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_South.CO3_2Line.Clean.image.png)*
#
# Repeat the process for Southern mosaic.

# %%
_rm_prefix("Antennae_South.CO3_2Line.Clean")
tclean(
    vis=SOUTH_CONTSUB_MS,
    datacolumn="data",
    imagename="Antennae_South.CO3_2Line.Clean",
    spw="0",
    field="",
    phasecenter=15,
    specmode="cube",
    outframe="LSRK",
    restfreq="345.79599GHz",
    nchan=70,
    start="1200km/s",
    width="10km/s",
    gridder="mosaic",
    mosweight=True,
    deconvolver="hogbom",
    imsize=750,
    cell="0.13arcsec",
    pblimit=0.2,
    restoringbeam="common",
    interactive=False,
    weighting="briggsbwtaper",
    robust=0.5,
    niter=17000,
    threshold="5.0mJy",
    savemodel="modelcolumn",
)

# %% [markdown]
# Clean until the residuals become noise-like, ~17000 iterations before stopping. Inspect the resulting data cube in CARTA (Fig 13):  
#
# *Antennae_South.CO3_2Line.Clean.image*
#
# <br clear="all">
#
# #### Cube Statistics
#
# For each mosaic, in CARTA, draw regions in both a line-free channel and the channel with the strongest emission, and evaluate using the Statistics widget.
#
# The line-free channel rms for the northern and southern mosaics are about 4.0 mJy/beam and 3.5 mJy/beam, respectively. However, in a bright channel, this degrades to about 18 mJy/beam and 9 mJy/beam, respectively. This is the aforementioned dynamic range limit.
#
# Using the [ALMA sensitivity calculator](https://almascience.nrao.edu/proposing/sensitivity-calculator), a bandwidth of 10 km/s, dual polarization, 12 antennas, and the time on a single pointing of about 300s yields an rms of about 9.0 mJy/beam. As described above, the Nyquist sampled hexagonal mosaic improves this by a factor of about 2.5, for an expected rms noise of about 3.6 mJy. In line-free channels, our image is close to this theoretical rms.
#
# <br clear="all">
#
# ## Self Calibration
#
# #### Strategy
#
# Next we attempt to self-calibrate the uv-data. The process of self-calibration tries to adjust the data to better match the model image that you give it. When `tclean` is run, it saves a uv-model of the resulting image in the MODEL column of the measurement set if **savemodel='modelcolumn**'. This model can be used to self-calibrate the data using `gaincal`. That is why it is important to make the model as good as you can by making clean masks.
#
# Mosaics can be tricky to self-calibrate. The reason is that typically only a few of the pointings may have strong emission. The stronger the signal, the stronger the signal-to-noise will be for a given self-calibration solution interval (**solint**). This means that typically only a few fields are strong enough for self-calibration, though it can still bring about overall improvement to apply these solutions to all fields. The fine tuning of each field in the mosaic over small solutions intervals is often impossible. Indeed fine-tuning only a few fields in the mosaic on small time scales can result in a mosaic with dramatically different noise levels as a function of position. Below, we will simply attempt to self-calibrate on the strongest field in the mosaic, obtaining one average solution per original input dataset.
#
# Here, the continuum is far too weak so we will use the CO(3-2) line emission.  To increase signal-to-noise it is often helpful to limit solutions to the range of channels containing the strongest line emission.
#
# We will also use **gaintype='T**' to tell CASA to average the polarizations before deriving solutions which gains us a sqrt(2) in sensitivity.
#
# #### Northern Mosaic Selfcal and Cube Image
#
# *[Guide figure: north_selfchan_6.1.png](https://casaguides.nrao.edu/index.php/File%3Anorth_selfchan_6.1.png)*
# *[Guide figure: North_selfchan_model_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3ANorth_selfchan_model_6.5.4.png)*
#
# The strongest emission in the Northern mosaic comes from the center pointing, already identified above as **field='12**'. Below we make a uv-plot of the spectral line emission from this field to choose only the strongest channels to include in the self-calibration.  *It is essential that the self-calibration channel range be chosen based on the UV data and not on the image cube.*  This is because the channels in the image cube were modified by the velocity/channel specifications in the first invocation of clean.  This plot shows the channel range of the uv data.

# %%
plotms(
    vis=NORTH_CONTSUB_MS,
    spw="",
    xaxis="channel",
    yaxis="amp",
    field="12",
    avgtime="1e8",
    avgscan=True,
    ydatacolumn="data",
    plotfile="North_selfchan_data.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# We also want to check the channel amplitudes in the model column of the measurement set.  The depth of the initial clean will determine what model channels have emission.  (A very shallow clean could potentially produce a model with emission over a small range of channels.)  Self calibration will attempt to make the data look like the model.  Therefore, it is important that we select a channel range where the model is realistic.

# %%
plotms(
    vis=NORTH_CONTSUB_MS,
    spw="",
    xaxis="channel",
    yaxis="amp",
    field="12",
    avgtime="1e8",
    avgscan=True,
    ydatacolumn="model",
    plotfile="North_selfchan_model.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# While the model looks reasonable across the channels where we imaged the data, the model amplitudes are set to 0 elsewhere by default. We will perform self-calibration only on the channels we imaged in the first cube, with significant signal in the line emission.
#
# Next, we remind ourselves of the timing of the various observations. Examine the `listobs` output, *Antennae_North.cal.listobs.txt*. Each dataset has 2 or 3 observations of field 12. Each time, it's observed for about 25 seconds. We set **solint='3600s**' to get one solution per dataset.
#
# *[Guide figure: north_pcal1_phase_6.1.png](https://casaguides.nrao.edu/index.php/File%3Anorth_pcal1_phase_6.1.png)*

# %%
_rm_dir("north_self_1.pcal")
gaincal(
    vis=NORTH_CONTSUB_MS,
    caltable="north_self_1.pcal",
    solint="3600s",
    combine="scan",
    gaintype="T",
    field="12",
    refant="DV09",
    spw="0:82~89",
    minblperant=4,
    calmode="p",
    minsnr=2,
)

# %% [markdown]
# Plot the calibration solutions. Note that when **iteraxis** is set, `plotms` appends the axes being iterated over to the output filename specified in **plotfile**; this can make for rather unwieldy filenames but is useful for ALMA pipeline purposes.

# %%
plotms(
    vis="north_self_1.pcal",
    xaxis="time",
    yaxis="phase",
    spw="",
    field="",
    antenna="",
    iteraxis="antenna",
    gridrows=5,
    gridcols=3,
    plotrange=[0, 0, -80, 80],
    plotfile="north_pcal1_phase.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Apply the solutions to all fields and channels with `applycal`, which will overwrite the corrected data column:

# %%
applycal(
    vis=NORTH_CONTSUB_MS,
    field="",
    gaintable=["north_self_1.pcal"],
    calwt=False,
)

# %% [markdown]
# Re-image the data with the selfcal applied. Remember that `tclean` uses the corrected data column by default if it exists. We will start with the same mask that we ended with before.
#
# *[Guide figure: North_interact2.png](https://casaguides.nrao.edu/index.php/File%3ANorth_interact2.png)*

# %%
_rm_prefix("Antennae_North.CO3_2Line.Clean.pcal1")
tclean(
    vis=NORTH_CONTSUB_MS,
    datacolumn="corrected",
    imagename="Antennae_North.CO3_2Line.Clean.pcal1",
    spw="0",
    field="",
    phasecenter=12,
    specmode="cube",
    outframe="LSRK",
    restfreq="345.79599GHz",
    nchan=70,
    start="1200km/s",
    width="10km/s",
    gridder="mosaic",
    mosweight=True,
    deconvolver="hogbom",
    imsize=500,
    cell="0.13arcsec",
    pblimit=0.2,
    restoringbeam="common",
    interactive=False,
    mask="Antennae_North.CO3_2Line.Clean.mask",
    weighting="briggsbwtaper",
    robust=0.5,
    niter=5000,
    threshold="5.0mJy",
    savemodel="modelcolumn",
)

# %% [markdown]
# After each major cycle, inspect each channel to see if there is more emission that needs to be included in the mask. Remember to select the "all channels" toggle. Stop when the residuals become noise like, after ~5000 iterations.
#
# Compare the original and self-calibrated images in CARTA to determine if there has been improvement:  
#
# *Antennae_North.CO3_2Line.Clean.image*  
#
# *Antennae_North.CO3_2Line.Clean.pcal1.image*
#
# *[Guide figure: Antennae_North_selfcal_compare_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North_selfcal_compare_6.5.4.png)*
#
# The images may look quite similar at first. Examining the image statistics, the peak flux density should have increased substantially while the rms noise is about the same. This is reasonable for this self-calibration case because we have mostly adjusted relative position offsets between the datasets and not taken out any short-term phase variations which would reduce the rms.
#
# Note that attempts to push the selfcal to shorter solint (for example to each scan of field=12) did not yield additional improvement.
#
# <div style="background-color: #E0FFFF; padding: 10px; font-family: 'Consolas', monospace;>
# If you used **standard='Butler-JPL-Horizons 2012**' when running `setjy` during the calibration process, you may see an increase of approximately 20% in the peak flux density of bright channels.
# </div>
# <br clear="all">
#
# #### Southern Mosaic Selfcal and Cube Image
#
# *[Guide figure: south_selfchan_6.1.png](https://casaguides.nrao.edu/index.php/File%3Asouth_selfchan_6.1.png)*
# *[Guide figure: South_selfchan_model_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3ASouth_selfchan_model_6.5.4.png)*
#
# Now repeat the self-calibration process for the Southern mosaic. It is a bit tougher in this case to pick the best field. The most compact bright emission is toward Field 11 in the [Overview](https://casaguides.nrao.edu/index.php/AntennaeBand7#Science_Target_Overview). Adjusting for the renumbering of Field IDs after the final calibration split, this becomes Field 7.
#
# From the plots of data and model amplitude, we can assess the brightest channels to selfcal and image:

# %%
plotms(
    vis=SOUTH_CONTSUB_MS,
    spw="",
    xaxis="channel",
    yaxis="amp",
    field="7",
    avgtime="1e8",
    avgscan=True,
    ydatacolumn="data",
    plotfile="South_selfchan_data.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %%
plotms(
    vis=SOUTH_CONTSUB_MS,
    spw="",
    xaxis="channel",
    yaxis="amp",
    field="7",
    avgtime="1e8",
    avgscan=True,
    ydatacolumn="model",
    plotfile="South_selfchan_model.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Examine the `listobs` output, *Antennae_South.cal.listobs.txt*. The timing in the 6 Southern datasets is similar to the North, with each lasting about 1 hour.
#
# *[Guide figure: south_pcal1_phase_6.1.png](https://casaguides.nrao.edu/index.php/File%3Asouth_pcal1_phase_6.1.png)*
#
# Solve for the self-calibration phase corrections:

# %%
_rm_dir("south_self_1.pcal")
gaincal(
    vis=SOUTH_CONTSUB_MS,
    caltable="south_self_1.pcal",
    solint="3600s",
    combine="scan",
    gaintype="T",
    field="7",
    refant="DV09",
    spw="0:70~85",
    minblperant=4,
    calmode="p",
    minsnr=2,
)

# %% [markdown]
# Plot the selfcal solutions:

# %%
plotms(
    vis="south_self_1.pcal",
    xaxis="time",
    yaxis="phase",
    spw="",
    field="",
    antenna="",
    iteraxis="antenna",
    gridrows=5,
    gridcols=3,
    plotrange=[0, 0, -80, 80],
    plotfile="south_pcal1_phase.png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Apply the solutions:

# %%
applycal(
    vis=SOUTH_CONTSUB_MS,
    field="",
    gaintable=["south_self_1.pcal"],
    calwt=False,
)

# %% [markdown]
# *[Guide figure: South_interact2.png](https://casaguides.nrao.edu/index.php/File%3ASouth_interact2.png)*
#
# Clean a new cube using the newly corrected data. We will start with the South mosaic mask from before selfcal, and don't forget to select All Channels if modifying the mask:

# %%
_rm_prefix("Antennae_South.CO3_2Line.Clean.pcal1")
tclean(
    vis=SOUTH_CONTSUB_MS,
    datacolumn="corrected",
    imagename="Antennae_South.CO3_2Line.Clean.pcal1",
    spw="0",
    field="",
    phasecenter=15,
    specmode="cube",
    outframe="LSRK",
    restfreq="345.79599GHz",
    nchan=70,
    start="1200km/s",
    width="10km/s",
    gridder="mosaic",
    mosweight=True,
    deconvolver="hogbom",
    imsize=750,
    cell="0.13arcsec",
    pblimit=0.2,
    restoringbeam="common",
    interactive=False,
    mask="Antennae_South.CO3_2Line.Clean.mask",
    weighting="briggsbwtaper",
    robust=0.5,
    niter=20000,
    threshold="5.0mJy",
    savemodel="modelcolumn",
)

# %% [markdown]
# After each major cycle, inspect each channel to see if there is more emission that needs to be included in the mask. Stop when the residuals become noise-like, after ~20000 iterations.
#
# Compare the before and after selfcal images in CARTA, and examine the rms and peak flux density of a couple bright channels:  
#
# *Antennae_South.CO3_2Line.Clean.image*  
#
# *Antennae_South.CO3_2Line.Clean.pcal1.image*
#
# *[Guide figure: Antennae_South_selfcal_compare_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_South_selfcal_compare_6.5.4.png)*
#
# <div style="background-color: #E0FFFF; padding: 10px; font-family: 'Consolas', monospace;>
# If you used **standard='Butler-JPL-Horizons 2012**' when running `setjy` during the calibration process, you may see an increase of 20% or greater in the peak flux density of bright channels.
# </div>
# <br clear="all">
#
# ## Image Analysis
#
# #### Moment Maps
#
# *[Guide figure: Antennae_North.CO3_2Line.Clean.pcal1.image.contours.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.CO3_2Line.Clean.pcal1.image.contours.png)*
# *[Guide figure: Antennae_South.CO3_2Line.Clean.pcal1.image.contours.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_South.CO3_2Line.Clean.pcal1.image.contours.png)*
#
# Next we will make moment maps for the CO(3-2) emission.
#
# ```text
# Moment 0 = integrated intensity
# Moment 1 = intensity weighted velocity field
# Moment 2 = intensity weighted velocity dispersion
# ```
#
# Above we determined the rms noise levels for both the North and South mosaics in both a line-free and a line-bright channel. We want to limit the channel range of the moment calculations to those channels with significant emission. One good way to do this is to overlay the cubes with 3-sigma contours, sigma corresponding to the line-free rms (North ~ 4.0 mJy/beam, South ~ 3.5 mJy/beam).
#
#   
#  Open the cubes in CARTA:  
#
# *Antennae_North.CO3_2Line.Clean.pcal1.image*  
#
# *Antennae_South.CO3_2Line.Clean.pcal1.image*
#
# Open the Contour tool, choose a cube from the "Data source" drop-down, and enter the value of 3*sigma for that cube into the "Levels" box. Click Apply. You can also change the color and thickness of contours in the Styling tab. Now page through the channels to see which contain obvious contours. For North, we find a channel range for significant emission of 35~60. For South, we find a channel range for significant emission of 13~62.
#
# For moment 0 (integrated intensity) maps you do not typically want to set a flux threshold because this will tend to noise bias your integrated intensity.

# %%
_rm_dir("Antennae_North.CO3_2Line.Clean.pcal1.image.mom0")
immoments(
    "Antennae_North.CO3_2Line.Clean.pcal1.image",
    moments=[0],
    chans="35~60",
    outfile="Antennae_North.CO3_2Line.Clean.pcal1.image.mom0",
)

# %% [markdown]
# For higher order moments it is very important to set a conservative flux threshold. Typically something like 3sigma, using sigma from a bright line channel works well (North ~ 14 mJy/beam, South ~ 4 mJy/beam). We do this with the **mask** parameter in the commands below. When making multiple moments, `immoments` appends the appropriate file name suffix to the value of **outfile**.

# %%
for ext in (".weighted_coord", ".weighted_dispersion_coord"):
    _rm_dir("Antennae_North.CO3_2Line.Clean.pcal1.image.mom" + ext)

immoments(
    "Antennae_North.CO3_2Line.Clean.pcal1.image",
    moments=[1, 2],
    chans="35~60",
    mask="Antennae_North.CO3_2Line.Clean.pcal1.image>0.014*3",
    outfile="Antennae_North.CO3_2Line.Clean.pcal1.image.mom",
)

# %% [markdown]
# Open your North moment maps in CARTA and export to .png (Figure 24):  
#
# *Antennae_North.CO3_2Line.Clean.pcal1.image.mom0*  
#
# *Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_coord*  
#
# *Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord*  
#
# *[Guide figure: Antennae_North.CO3_2Line.Clean.pcal1.image.moments.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_North.CO3_2Line.Clean.pcal1.image.moments.png)*

# %%
_rm_dir("Antennae_South.CO3_2Line.Clean.pcal1.image.mom0")
immoments(
    "Antennae_South.CO3_2Line.Clean.pcal1.image",
    moments=[0],
    chans="13~62",
    outfile="Antennae_South.CO3_2Line.Clean.pcal1.image.mom0",
)

# %%
for ext in (".weighted_coord", ".weighted_dispersion_coord"):
    _rm_dir("Antennae_South.CO3_2Line.Clean.pcal1.image.mom" + ext)

immoments(
    "Antennae_South.CO3_2Line.Clean.pcal1.image",
    moments=[1, 2],
    chans="13~62",
    mask="Antennae_South.CO3_2Line.Clean.pcal1.image>0.004*3",
    outfile="Antennae_South.CO3_2Line.Clean.pcal1.image.mom",
)

# %% [markdown]
# Open your South moment maps in CARTA and export to .png (Figure 25):  
#
# *Antennae_South.CO3_2Line.Clean.pcal1.image.mom0*  
#
# *Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_coord*  
#
# *Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord*
#
# *[Guide figure: Antennae_South.CO3_2Line.Clean.pcal1.image.moments.png](https://casaguides.nrao.edu/index.php/File%3AAntennae_South.CO3_2Line.Clean.pcal1.image.moments.png)*
#
# #### Exporting Images to Fits
#
# If you want to analyze the data using another software package it is easy to convert from CASA format to FITS.

# %%
# In CASA
exportfits(imagename='Antennae_North.Cont.Clean.image',
     fitsimage='Antennae_North.Cont.Clean.image.fits', overwrite=True)
exportfits(imagename='Antennae_North.CO3_2Line.Clean.pcal1.image',
     fitsimage='Antennae_North.CO3_2Line.Clean.pcal1.image.fits', overwrite=True)
exportfits(imagename='Antennae_North.CO3_2Line.Clean.pcal1.image.mom0',
     fitsimage='Antennae_North.CO3_2Line.Clean.pcal1.image.mom0.fits', overwrite=True)
exportfits(imagename='Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_coord',
     fitsimage='Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_coord.fits',
     overwrite=True)
exportfits(imagename='Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord',
     fitsimage='Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord.fits',
     overwrite=True)

# %%
# In CASA
exportfits(
    imagename='Antennae_South.Cont.Clean.image',
    fitsimage='Antennae_South.Cont.Clean.image.fits', overwrite=True)
exportfits(
    imagename='Antennae_South.CO3_2Line.Clean.pcal1.image',
    fitsimage='Antennae_South.CO3_2Line.Clean.pcal1.image.fits', overwrite=True)
exportfits(
    imagename='Antennae_South.CO3_2Line.Clean.pcal1.image.mom0',
    fitsimage='Antennae_South.CO3_2Line.Clean.pcal1.image.mom0.fits', overwrite=True)
exportfits(
    imagename='Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_coord',
    fitsimage='Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_coord.fits',
    overwrite=True)
exportfits(
    imagename='Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord',
    fitsimage='Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord.fits',
    overwrite=True,
)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            _json_safe(
                {
                    "listobs": listobs_summary,
                    "listobs_south": listobs_south,
                    "imstat_north_cont": imstat_north_cont,
                    "imstat_south_cont": imstat_south_cont,
                    "imstat_north_mom0": imstat("Antennae_North.CO3_2Line.Clean.pcal1.image.mom0"),
                    "imstat_south_mom0": imstat("Antennae_South.CO3_2Line.Clean.pcal1.image.mom0"),
                }
            ),
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

# %% [markdown]
# Although "FITS format" is supposed to be a standard, in fact most packages expect slightly different things from a FITS image. If you are having difficulty, try setting **velocity=True** and/or **dropstokes=True**.
#
# ## Comparison with previous SMA CO(3-2) data
#
# We compare with SMA CO(3-2) data (Ueda, Iono, Petitpas et al. 2012, ApJ, 745, 65). Figure 28 shows a comparison plot between the moment 0 maps of ALMA and SMA data using the `imview`. The fluxes, peak locations, and large scale structure are consistent. Both southern and northern components have been combined.
#
# *[Guide figure: alma_sma_compare.png](https://casaguides.nrao.edu/index.php/File%3Aalma_sma_compare.png)*
#
# ## References
# The following CASA tasks are used or mentioned in this guide:
# *`cvel2`
# *`gaincal`
# *`immoments`
# *`imstat`
# *`listobs`
# *`rmtables`
# *`setjy`
# *`split`
# *`tclean`
# *`uvcontsub`
#
# The following references are mentioned in this guide:
# *[CARTA](https://cartavis.org/)
# *[CARTA section of the CASA docs](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/carta.html)
# *[AntennaeBand7](https://casaguides.nrao.edu/index.php/AntennaeBand7)
# *[AntennaeBand7_Calibration](https://casaguides.nrao.edu/index.php/AntennaeBand7_Calibration)
# *[AntennaeBand7#Obtaining_the_Data](https://casaguides.nrao.edu/index.php/AntennaeBand7#Obtaining_the_Data)
# *[Imaging Basics from the Synthesis Imaging Workshop 2022](http://www.aoc.nrao.edu/events/synthesis/2022/slides/siw2022_imaging_wilner.pdf)
# *[Mosaicking from the Synthesis Imaging Workshop 2022](http://www.aoc.nrao.edu/events/synthesis/2022/slides/bsmMosaicking2022.pdf)
# *[Antennae Band7 Overview](https://casaguides.nrao.edu/index.php/AntennaeBand7#ALMA_Data_Overview)
# *[splatalogue](http://www.splatalogue.online/)
# *[beam-fitting](https://help.almascience.org/kb/articles/what-changes-were-made-to-the-psf-beam-fitting-algorithm-in-casa-6)
# *[ALMA sensitivity calculator](https://almascience.nrao.edu/proposing/sensitivity-calculator)
# *[Imaging Algorithms](https://casadocs.readthedocs.io/en/stable/notebooks/synthesis_imaging.html#Imaging-Algorithms)
#
# Some additional resources that may be helpful:
# *[The ALMA Primary Beam](https://www.youtube.com/watch?v=FzOCsraxQ1k)
# *[ALMA Primer Series: Introduction to CLEAN](https://www.youtube.com/watch?v=fF3KetPUyFE)
# *[ALMA Primer Series: CLEAN masking](https://www.youtube.com/watch?v=50ouWFLOWaw)
# *[ALMA Primer Series: Image and Cell Size](https://www.youtube.com/watch?v=OC3IWpRRtEQ)
# *[ALMA Primer Series: Largest Angular Scale and Maximum Recoverable Scale](https://www.youtube.com/watch?v=9iDNq82t7gs)
# *[ALMA Primer Series: Weighting in Imaging](https://www.youtube.com/watch?v=EVY7000zAD4)
# *[ALMA Primer Series: An Introduction to Self-Calibration](https://www.youtube.com/watch?v=_stkPfQrcFI)
# *[Synthesis Imaging](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/synthesis_imaging.html)
# *[Image Analysis](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/image_analysis.html)
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
