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
"""IRAS16293 Band9 - Imaging for CASA 6.6.6 (CASA Guide oldid=41617)."""
# %% [markdown]
# # IRAS16293 Band9 - Imaging for CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [IRAS16293 Band9 - Imaging for CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=IRAS16293_Band9_-_Imaging_for_CASA_6.6.6&oldid=41617) (revision `oldid=41617`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

# %% [markdown]
# ## Overview and Setup
#
# > *Note (original guide): CARTA / interactive viewer setup and optional third-party `analysisUtils` (`au.plotmosaic`) are omitted in headless Python (`interactive=False` with the provided masks and `plotms(..., showgui=False)` saves PNGs directly); see the source CASA Guide for GUI visualization details.*
#
# This section of the CASAguide continues from [IRAS16293 Band9 - Calibration](https://casaguides.nrao.edu/index.php/IRAS16293_Band9_-_Calibration) . If you completed the calibration section, then you already have the final calibrated dataset. If you just started to work on this IRAS16293 Band 9 data, you can download the fully calibrated dataset **IRAS16293_Band9.calibrated.tavg.ms.tgz** [here](https://bulk.cv.nrao.edu/almadata/public/casaguides/IRAS16293_Band9_6.6.6), as well as two mask files **IRAS16293_Band9.cont.mask** and **H13CN_8_7.mask** within **IRAS16293_Band9_masks.tgz** to be used for the selfcal/continuum imaging and cube imaging, respectively.  We also provide as a reference the final imaging products in **IRAS16293_Band9.ReferenceImages.tgz**.
#
# This CASAguide covers imaging of both continuum and spectral lines of IRAS16293 Band 9. Details of the ALMA observations are provided at [IRAS16293 Band9](https://casaguides.nrao.edu/index.php/IRAS16293_Band9).  **This guide requires CASA 6.6.6**. Please confirm your version before proceeding.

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
    from casatasks import (  # type: ignore[import-not-found]
        applycal,
        exportfits,
        flagdata,
        flagmanager,
        gaincal,
        immath,
        immoments,
        imstat,
        listobs,
        split,
        tclean,
        uvcontsub,
    )
else:
    from casars.tasks import (
        applycal,
        exportfits,
        flagdata,
        flagmanager,
        gaincal,
        immath,
        immoments,
        imstat,
        listobs,
        plotms,
        split,
        tclean,
        uvcontsub,
    )

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)

MS_PATH = "IRAS16293_Band9.calibrated.tavg.ms"
CHAVG_MS = "IRAS16293_Band9.calibrated.tavg.chavg.ms"
CONTSUB_MS = "IRAS16293_Band9.calibrated.tavg.ms.contsub"
MASK_DIR = Path("IRAS16293_Band9_masks")
RUN_FULL_SPWS = os.environ.get("CASA_RS_TUTORIAL_RUN_FULL_SPWS") == "1"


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


def _copy_mask(src_name: str, dst_name: str) -> None:
    src = MASK_DIR / src_name
    if not src.exists():
        src = Path(src_name)
    if not src.exists():
        raise FileNotFoundError(f"Missing guide mask: {MASK_DIR / src_name}")
    _rm_dir(dst_name)
    shutil.copytree(src, dst_name)


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if hasattr(value, "tolist"):
        return _json_safe(value.tolist())
    return value


# %% [markdown]
# This CASAguide also uses Analysis Utilities (or analysisUtils for short), which is a small set of Python scripts that provide a number of analysis and plotting utilities for ALMA data reduction. They are very easy to install (just download and untar). See [here](https://casaguides.nrao.edu/index.php/Analysis_Utilities) for a full description and download instructions. Analysis Utilities are updated frequently so if its been a while since you installed it, its probably worth doing it again. If you are at an ALMA site or ARC, the analysis utilities are already installed and up to date.
#
# Before we start with the imaging itself, do a `listobs` to the calibrated dataset, so you can check that everything is ok. Make sure there are 4 observations, 7 fields, and 4 spectral windows (spws).

# %%
# listobs to check data
listobs_summary = listobs(
    vis=MS_PATH,
    listfile="IRAS16293_Band9.calibrated.tavg.ms.listobs",
    verbose=False,
    overwrite=True,
)

# %% [markdown]
# You should see the next information in the .listobs file.
#
# ```text
#   Telescope Observation Date    Observer       Project
#   ALMA      [                   4.84128e+09, 4.84129e+09]dgarcia        uid://A002/X3cd6b2/X53
#   ALMA      [                   4.84135e+09, 4.84136e+09]dgarcia        uid://A002/X3cd6b2/X53
#   ALMA      [                   4.84137e+09, 4.84137e+09]dgarcia        uid://A002/X3cd6b2/X53
#   ALMA      [                   4.84137e+09, 4.84138e+09]dgarcia        uid://A002/X3cd6b2/X53
# Data records: 52996       Total elapsed time = 98524.9 seconds
#    Observed from   16-Apr-2012/08:27:40.4   to   17-Apr-2012/11:49:45.3 (UTC)
#
# Fields: 7
#   ID   Code Name                RA               Decl           Epoch   SrcId      nRows
#   0    none IRAS16293-2422-a    16:32:22.992000 -24.28.36.00000 J2000   0           7812
#   1    none IRAS16293-2422-a    16:32:22.479253 -24.28.36.00000 J2000   0           7821
#   2    none IRAS16293-2422-a    16:32:22.735626 -24.28.36.00000 J2000   0           7821
#   3    none IRAS16293-2422-a    16:32:22.735626 -24.28.32.50000 J2000   0           7821
#   4    none IRAS16293-2422-a    16:32:22.479253 -24.28.29.00000 J2000   0           7439
#   5    none IRAS16293-2422-a    16:32:22.735626 -24.28.29.00000 J2000   0           7141
#   6    none IRAS16293-2422-a    16:32:22.992000 -24.28.29.00000 J2000   0           7141
# Spectral Windows:  (4 unique spectral windows and 1 unique polarization setups)
#   SpwID  Name                           #Chans   Frame   Ch0(MHz)  ChanWid(kHz)  TotBW(kHz) CtrFreq(MHz) BBC Num  Corrs
#   0      ALMA_RB_09#BB_1#SW-01#FULL_RES   3840   TOPO  703312.744       488.281   1875000.0 704250.0000        1  XX  YY
#   1      ALMA_RB_09#BB_2#SW-01#FULL_RES   3840   TOPO  692237.256      -488.281   1875000.0 691300.0000        2  XX  YY
#   2      ALMA_RB_09#BB_3#SW-01#FULL_RES   3840   TOPO  690437.256      -488.281   1875000.0 689500.0000        3  XX  YY
#   3      ALMA_RB_09#BB_4#SW-01#FULL_RES   3840   TOPO  688437.256      -488.281   1875000.0 687500.0000        4  XX  YY
# Antennas: 13 'name'='station'
#    ID=   0-3: 'DA41'='A003', 'DA43'='A075', 'DA47'='A026', 'DV02'='A077',
#    ID=   4-8: 'DV03'='A137', 'DV07'='A076', 'DV09'='A046', 'DV10'='A071',
#    ID=  9-13: 'DV12'='A011', 'DV13'='A072', 'DV14'='A025', 'DV17'='A138',
#    ID= 14-14: 'DV18'='A053'
# ```
#
# ## Continuum Emission Imaging
# As shown in Figure 2 of [IRAS16293 Band9](https://casaguides.nrao.edu/index.php/IRAS16293_Band9), these observations have a 7 pointing mosaic, which you can visualize with `au.plotmosaic` (see Figure 1 in the web guide; skipped here because `analysisUtils` is not bundled).
#
# *[Guide figure: Mosaic_pattern_6.1.png](https://casaguides.nrao.edu/index.php/File%3AMosaic_pattern_6.1.png)*
#
# You might wonder which of these pointings or fields have stronger line emission. You can determine this by running the next command. We set spw='1' which contains CO (6-5), and you can check all the plots for all the fields by just hitting the arrow for "next". Also see Figure 2 for an example of the output.
#
# *[Guide figure: IRAS16293_Band9.AVG.ms_uvamp_f0_spw1_6.1.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293_Band9.AVG.ms_uvamp_f0_spw1_6.1.png)*

# %%
# See which mosaic fields have the brightest line emission
plotms(
    vis=MS_PATH,
    field="",
    xaxis="uvdist",
    yaxis="amp",
    spw="1",
    avgchannel="3840",
    coloraxis="field",
    iteraxis="field",
    yselfscale=True,
    plotfile="IRAS16293_Band9.AVG.ms_uvamp_f0_spw1.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Another way to visualize the uv-amp distribution is with the next `plotms`. This will load all the fields for pointing into the plot, and you can change interactively between the spws using the appropriate button in plotms. See Figure 3 for a plot of spw 0. Remember you can use the locate and zoom features to find more information about each plotted point.
#
# *[Guide figure: IRAS16293_Band9.AVG.ms_uvamp_allf_spw0_6.1.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293_Band9.AVG.ms_uvamp_allf_spw0_6.1.png)*

# %%
# Iterate over spws all fields
plotms(
    vis=MS_PATH,
    field="",
    xaxis="uvdist",
    yaxis="amp",
    spw="",
    avgchannel="3840",
    coloraxis="field",
    iteraxis="spw",
    plotfile="IRAS16293_Band9.AVG.ms_uvamp_allf_spw0.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# In order to properly measure the amount of CO(6-5) emission, we need to note the channels that do not present line emission. We will use these channels to image the continuum and subtract the continuum prior to line imaging. To identify them we can plot the amplitude vs frequency for all the spectral windows.
#
# Figure 4 shows the output from the next command for spw 0 (field 3). Note: If you are using the calibrated data from the science portal, or if you calibrated the raw data yourself following the steps in the
# [IRAS16293_Band9_-_Calibration](https://casaguides.nrao.edu/index.php/IRAS16293_Band9_-_Calibration) CASA Guide, you now have a set of data which were split, so the calibrated data now reside in the "data" column of the new measurement set. Therefore the following call to plotms must specify ydatacolumn = "data". If you never performed the split, the calibrated data would have been accessed from the "corrected" column of the old, unsplit, measurement set. Those who have used previous versions of CASA should note that in those older versions, plotms would default to using the "data" column if there were no data in the "corrected" column and one specified ydatacolumn="corrected".
#
# *[Guide figure: Amp_vs_channel.spw1_6.1.png](https://casaguides.nrao.edu/index.php/File%3AAmp_vs_channel.spw1_6.1.png)*

# %%
# Select Channels for uvcontsub.
plotms(
    vis=MS_PATH,
    xaxis="channel",
    yaxis="amp",
    field="3",
    spw="",
    avgtime="1e8",
    avgscan=True,
    coloraxis="corr",
    avgchannel="",
    iteraxis="spw",
    ydatacolumn="data",
    xselfscale=True,
    yselfscale=True,
    plotfile="Amp_vs_channel.spw0.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Using the plots from the previous command you can select a block of channels that are free of strong line emission. To do this in the most rigorous way, you would first need to make dirty image cubes and then examine the spectra on and near the continuum sources, because many more weaker lines will become apparent in the cubes. See [Image_Continuum#Create_an_Averaged_Continuum_MS](https://casaguides.nrao.edu/index.php/Image_Continuum#Create_an_Averaged_Continuum_MS) for more detailed instructions and commands to do this. Here we provide you with the channel selection we used for continuum emission.
#
# The next `flagmanager` command will save the flags state in case you might need to re-do the steps from this point.

# %%
flagmanager(
    vis=MS_PATH,
    mode="save",
    versionname="Original",
)

# %% [markdown]
# Now we will flag the channels identified to have line emission, so we will be ready to proceed with the continuum imaging.

# %%
flagdata(
    vis=MS_PATH,
    spw="0:1700~2500,1:400~500;1100~1900;3000~3450,2:1700~2200;3100~3839,3:0~800;1600~2900;3300~3839",
    action="apply",
    flagbackup=False,
)

# %% [markdown]
# To help `tclean` to be faster, you can average 200 channels, as you do not need to have a high spectral resolution for continuum imaging. See [Image_Continuum#Create_an_Averaged_Continuum_MS](https://casaguides.nrao.edu/index.php/Image_Continuum#Create_an_Averaged_Continuum_MS) for more information on choosing the ideal width to average over while avoiding bandwidth smearing.

# %%
_rm_dir(CHAVG_MS)
split(
    vis=MS_PATH,
    outputvis=CHAVG_MS,
    field="",
    datacolumn="data",
    width=200,
    spw="0~3:20~3819",
)

# %% [markdown]
# ### Selfcal Round 1
#
# Now we proceed with the cleaning itself. For the `tclean` task you will need to choose the right cell size, map size, etc. Below are the parameters that were used in this CASAguide. For further discussion on imaging parameters, see [Image_Continuum#Image_Parameters](https://casaguides.nrao.edu/index.php/Image_Continuum#Image_Parameters). Note that the command will be interactive and you will have to set the cleaning masks. For a basic guide to cleaning, see [First_Look_at_Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging).
#
# Since we will be self-calibrating this dataset, we will be conservative in this first `tclean` run. Mask only the brightest emission, and only run for one or two major cycles to create a first, initial model of the source emission. We have provided a mask in IRAS16293_Band9.calibrated.cont.mask.tgz, which you should untar with tar -xvzf if you wish to use it. If you would rather create your own mask, delete or change the name of the provided mask if you have downloaded it.
#
# Using `tclean` with **gridder** = 'mosaic' allows us to set an additional parameter **mosweight** with a default of True. When **mosweight** = True, the gridder weights each field in the mosaic independently. The **mosweight** parameter is particularly important for mosaics with non-uniform sensitivity, with rectangular shapes, or when using more uniform values of robust Briggs weighting. For more information on **mosweight**, please see the `tclean` documentation.
#
# Note that starting in CASA 6.2, the [beam-fitting](https://help.almascience.org/kb/articles/what-changes-were-made-to-the-psf-beam-fitting-algorithm-in-casa-6) algorithm has been updated.

# %%
# Cleaning 1:
_rm_prefix("IRAS16293_Band9.calibrated.cont")
_copy_mask("IRAS16293_Band9.calibrated.cont.mask", "IRAS16293_Band9.calibrated.cont.mask")

tclean(
    vis=CHAVG_MS,
    imagename="IRAS16293_Band9.calibrated.cont",
    spw="0~3",
    field="",
    phasecenter=3,
    specmode="mfs",
    gridder="mosaic",
    mosweight=True,
    imsize=720,
    cell="0.028arcsec",
    interactive=False,
    deconvolver="hogbom",
    nterms=1,
    weighting="briggs",
    robust=0.5,
    savemodel="modelcolumn",
    niter=1000,
    threshold="75.0mJy",
)

# %% [markdown]
# It is important to check if all fields have some emission in the model data column.  If there is no emisison, or if it is very weak, you would want to exclude those fields from the gaincal below. Because the bright Source B is within the primary beam of all the observed fields, all fields have strong emission present in the image model. In Figure 5 you can see an example for the output from next command. If there was no signal for one of the fields, you would see values at 0 amplitude.
# *[Guide figure: IRAS16293_Band9.AVG.ms_tamp_f2_allspw_6.1.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293_Band9.AVG.ms_tamp_f2_allspw_6.1.png)*

# %%
# Checking the model data for all the fields
plotms(
    vis=CHAVG_MS,
    xaxis="time",
    yaxis="amp",
    field="",
    iteraxis="field",
    spw="",
    avgchannel="4000",
    coloraxis="field",
    ydatacolumn="model",
    xselfscale=True,
    yselfscale=True,
    plotfile="IRAS16293_Band9.AVG.ms_tamp_f0_allspw.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# Now we proceed with `gaincal` to perform self calibration (for phases) on the data. Even with minsnr=3.0 there will be some failed solutions. For more information on self-calibration see [First_Look_at_Self_Calibration](https://casaguides.nrao.edu/index.php/First_Look_at_Self_Calibration).

# %%
# Get one scan per field
_rm_dir("cont_pcal1")
gaincal(
    vis=CHAVG_MS,
    caltable="cont_pcal1",
    gaintype="T",
    refant="DV14",
    calmode="p",
    combine="",
    spw="",
    field="",
    solint="inf",
    minsnr=3.0,
    minblperant=4,
)

# %% [markdown]
# The solutions for five antennas are shown in Figure 6, and are produced with the next `plotms`. Be sure to check all the antennas. Look for apparent large corrections or wrapping. Remember these are the corrections, not the data. Note any antennas that seem concerning.
#
# *[Guide figure: Cont_pcal1_6.1.png](https://casaguides.nrao.edu/index.php/File%3ACont_pcal1_6.1.png)*

# %%
plotms(
    vis="cont_pcal1",
    xaxis="time",
    yaxis="phase",
    spw="",
    iteraxis="antenna",
    gridrows=5,
    gridcols=1,
    plotrange=[0, 0, -80, 80],
    antenna="",
    timerange="",
    plotfile="Cont_pcal1.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# The phases are remarkably stable for Band 9!
#
# Before applying the calibrations to the data, we will again save the flags state in case we want to re-do the steps from this point. To restore the flags, set 'mode='restore'.

# %%
flagmanager(
    vis=CHAVG_MS,
    mode="save",
    versionname="Original",
)

# %% [markdown]
# We then apply the table to the data. We will check the solutions by cleaning the data again and comparing the self-calibrated and non-self-calibrated data.

# %%
applycal(
    vis=CHAVG_MS,
    spwmap=[],
    spw="",
    gaintable=["cont_pcal1"],
    calwt=False,
    flagbackup=False,
)

# %% [markdown]
# ### Selfcal Round 2
#
# Now you are ready for the second cleaning. For this one we are using the mask resulting from the previous cleaning. In the next blocks of commands we will repeat this process (clean, carta, gaincal, plotms, applycal, clean, etc.) to improve the overall quality of the image. You can add to your clean mask as you go, but be careful to avoid adding sidelobe emission as real structure.

# %%
# cleaning 2
_rm_prefix("IRAS16293_Band9.calibrated.cont_p1")

tclean(
    vis=CHAVG_MS,
    imagename="IRAS16293_Band9.calibrated.cont_p1",
    mask="IRAS16293_Band9.calibrated.cont.mask",
    spw="0~3",
    field="",
    phasecenter=3,
    specmode="mfs",
    gridder="mosaic",
    mosweight=True,
    imsize=720,
    cell="0.028arcsec",
    interactive=False,
    deconvolver="hogbom",
    nterms=1,
    weighting="briggs",
    robust=0.5,
    savemodel="modelcolumn",
    niter=1000,
    threshold="50.0mJy",
)

# %% [markdown]
# After tclean has finished, you should now open the image in CARTA.
#
# The image "IRAS16293_Band9.calibrated.cont_p1.image" should have 2 very clearly defined regions of emission, moreso than the first clean run "IRAS16293_Band9.calibrated.cont.image," following self-calibration.
#
# Second `gaincal` step for self calibration:

# %%
# second self-cal
_rm_dir("cont_pcal2")
gaincal(
    vis=CHAVG_MS,
    caltable="cont_pcal2",
    gaintype="T",
    refant="DV14",
    calmode="p",
    combine="",
    spw="",
    field="",
    solint="inf",
    minsnr=3.0,
    minblperant=4,
)

# Checking the table
plotms(
    vis="cont_pcal2",
    xaxis="time",
    yaxis="phase",
    spw="",
    iteraxis="antenna",
    gridrows=5,
    gridcols=1,
    plotrange=[0, 0, -80, 80],
    antenna="",
    timerange="",
    plotfile="Cont_pcal2.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# Applying results to the data
applycal(
    vis=CHAVG_MS,
    spwmap=[],
    spw="",
    gaintable=["cont_pcal2"],
    calwt=False,
    flagbackup=False,
)

# %% [markdown]
# ### Selfcal Round 3
#
# We continue with the next cleaning.

# %%
# Cleaning 3
_rm_prefix("IRAS16293_Band9.calibrated.cont_p2")

tclean(
    vis=CHAVG_MS,
    imagename="IRAS16293_Band9.calibrated.cont_p2",
    mask="IRAS16293_Band9.calibrated.cont_p1.mask",
    spw="0~3",
    field="",
    phasecenter=3,
    specmode="mfs",
    gridder="mosaic",
    mosweight=True,
    imsize=720,
    cell="0.028arcsec",
    interactive=False,
    deconvolver="hogbom",
    nterms=1,
    weighting="briggs",
    robust=0.5,
    savemodel="modelcolumn",
    niter=1000,
    threshold="40.0mJy",
)

# %% [markdown]
# Open "IRAS16293_Band9.calibrated.cont_p2.image" in CARTA. There is very little change; the bold could try another iteration of phase self-cal using a shorter solint. For now, let's move on to amplitude.
#
# *[Guide figure: cont_apcal.png](https://casaguides.nrao.edu/index.php/File%3Acont_apcal.png)*
#
# Next iteration with gaincal, now using amplitude and phase for "calmode".

# %%
# For amplitude self-cal we only want to get one solution per spw, per dataset
_rm_dir("cont_apcal")
gaincal(
    vis=CHAVG_MS,
    caltable="cont_apcal",
    gaintype="T",
    refant="DV14",
    calmode="ap",
    combine="scan,field",
    spw="",
    field="",
    solint="inf",
    minsnr=3.0,
    minblperant=4,
    gaintable="cont_pcal2",
)

# Plotting the table
plotms(
    vis="cont_apcal",
    xaxis="time",
    yaxis="amp",
    spw="",
    iteraxis="antenna",
    gridrows=5,
    gridcols=1,
    plotrange=[0, 0, 0.5, 2],
    antenna="",
    timerange="",
    plotfile="cont_apcal.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# Applying to the data
applycal(
    vis=CHAVG_MS,
    spwmap=[],
    spw="",
    gaintable=["cont_pcal2", "cont_apcal"],
    calwt=False,
    flagbackup=False,
)

# %% [markdown]
# A large correction is present for the 2nd dataset. This amplitude error was causing many of the artifacts noticeable in the previous images.
#
# ### Final Aggregate Continuum Image
#
# Continuing the final cleaning step. We will re-use the mask from the cont_p2 image, and also set pbcor=True to output a pb-corrected image.

# %%
# Cleaning 4
_rm_prefix("IRAS16293_Band9.calibrated.cont_ap")

tclean(
    vis=CHAVG_MS,
    imagename="IRAS16293_Band9.calibrated.cont_ap",
    spw="0~3",
    field="",
    phasecenter=3,
    specmode="mfs",
    gridder="mosaic",
    mosweight=True,
    imsize=720,
    cell="0.028arcsec",
    interactive=False,
    deconvolver="hogbom",
    nterms=1,
    mask="IRAS16293_Band9.calibrated.cont_p2.mask",
    weighting="briggs",
    robust=0.5,
    savemodel="modelcolumn",
    niter=1000,
    threshold="40.0mJy",
    pbcor=True,
)

# %% [markdown]
# Open "IRAS16293_Band9.calibrated.cont_ap.image" in CARTA.
#
# We will use `immath` to cut out a sub-region of the cube because the area covered is large compared to the area of interest, and we want to keep the file size of the result as small as possible.

# %%
_rm_dir("IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor")
immath(
    "IRAS16293_Band9.calibrated.cont_ap.image.pbcor",
    outfile="IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor",
    box="221,160,493,430",
    expr="IM0",
)
imstat_cont_subim = imstat("IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor")

# %% [markdown]
# Note that the default outfile is immath_results.im, if you do not specify an outfile name. Check the image in CARTA.
#
# In Figure 7 we show the final image of the self-calibration process. Source A is the weaker source to the SE and Source B is the stronger source to the NW. The rms noise is about 18 mJy/beam, and the restoring beam is 0.30 x 0.16 arcsec, PA=-70 deg with robust=0.5 weighting. The peak intensities for the two components are about 3.07 (B) and 1.02 (A) Jy/beam, while the flux densities are about 10 (B) and 8.3 (A) Jy.
#
# *[Guide figure: IRAS16293_Band9.fixed.CONTIN_AP.image.pbcor_6.6.6.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293_Band9.fixed.CONTIN_AP.image.pbcor_6.6.6.png)*
#
# Now you can export your final image in FITS format, so you can analyze it in other software packages if desired.

# %%
_rm_file("IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor.fits")
exportfits(
    imagename="IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor",
    fitsimage="IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor.fits",
)

# %% [markdown]
# ## Spectral Line Imaging
# We need to restore the line channels we flagged when creating the continuum.

# %%
flagmanager(
    vis=MS_PATH,
    mode="restore",
    versionname="Original",
)

# %% [markdown]
# Then we need to subtract the continuum, using the line free channels. The line free channels are just the inverse of the line channels identified earlier.  We will use `uvcontsub` to do this.  Note that uvcontsub starting in CASA 6.5.4 is a new implementation, so some of the parameters have changed since CASA 6.4.1.  Also note that currently, the new version of uvcontsub cannot fit the continuum across multiple spws at once.  This functionality will be added eventually, but for now, if you need this option, the old version of uvcontsub which can do this is still available as `uvcontsub_old`.

# %%
# Subtract the continuum from the line data
contspw = "0:20~1700;2500~3820,1:20~400;500~1100;1900~3000;3450~3800,2:20~1700;2200~3100,3:800~1600;2900~3300"

_rm_dir(CONTSUB_MS)
uvcontsub(
    vis=MS_PATH,
    outputvis=CONTSUB_MS,
    fitspec=contspw,
)

# %% [markdown]
# Before we commence with the cleaning, we also need to apply the tables we produced in the self calibration steps to the line data.

# %%
# Apply final self-calibration to the line data
applycal(
    vis=CONTSUB_MS,
    spwmap=[],
    spw="",
    gaintable=["cont_pcal2", "cont_apcal"],
    calwt=False,
    flagbackup=False,
)

# %% [markdown]
# This dataset can produce very large image cubes. To make your work more effective, we recommend you use only a subset of the channels around the line of interest. Also, average every 2 channels since this is the native velocity resolution. If you would like to image the full spws, we recommend splitting them each in half in the tclean calls.  The code to image the full spws (each split in half) is provided at the end of this section for reference.  We will first focus on the H13CN (J=8-7) line velocity cubes and moment maps.
#
# ### Create a velocity cube for H13CN (J=8-7)
#
# In this section we provide an example for how to create a Doppler corrected velocity cube for one of the interesting lines in the data: H13CN (J=8-7). This is a weaker line in spw 1.
# If you need line information, check out the [splatalogue](http://www.cv.nrao.edu/php/splat/) or the 450 micron CSO [survey](http://iopscience.iop.org/0067-0049/132/2/281/) of Orion.
#
# First, determine the velocity range for H13CN 690.552079 GHz with the help of `plotms` and the shortest baselines (50m and smaller) to emphasize the extended emission:

# %%
plotms(
    vis=CONTSUB_MS,
    xaxis="velocity",
    yaxis="amp",
    field="",
    spw="1",
    avgtime="1e8",
    avgscan=True,
    iteraxis="field",
    transform=True,
    freqframe="LSRK",
    restfreq="690.552079GHz",
    avgchannel="8",
    ydatacolumn="corrected",
    uvrange="<50",
    plotfile="IRAS16293_Band9.H13CN_velocity_f0.png",
    height=800,
    width=1000,
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# There are two lines visible (clearest in fields 0 and 2), but since we included the rest frequency for H13CN, the line we want is the weaker one near 0 km/s for this source.
#
# Now do an interactive clean, making clean boxes for the emission. In this case, it is ok to apply the same clean mask to all channels. There is a mask for this cube included in the IRAS16293_Band9_mask data set; if you would like to use it, copy the .mask file to 'IRAS16293_Band9.H13CN_8_7.mask' AFTER the rm command to remove any prior imaging products.  This will automatically pick up the mask as long as you use the 'IRAS16293_Band9.H13CN_8_7' image name. Stop cleaning when noise-like residuals remain. The number of iterations
# between showing the interactive window can be controlled within the
# interactive viewer. We used about 3000 iterations.  Also, note that the weighting scheme is now 'briggsbwtaper' compared to 'briggs' for the aggregate continuum. This is a new weighting scheme for cubes available starting in CASA 6.2. See [Imaging Algorithms](https://casadocs.readthedocs.io/en/stable/notebooks/synthesis_imaging.html#Imaging-Algorithms) for more information.

# %%
_rm_prefix("IRAS16293_Band9.H13CN_8_7")
_copy_mask("IRAS16293_Band9.H13CN_8_7.mask", "IRAS16293_Band9.H13CN_8_7.mask")

tclean(
    vis=CONTSUB_MS,
    imagename="IRAS16293_Band9.H13CN_8_7",
    spw="1",
    field="",
    phasecenter=3,
    specmode="cube",
    outframe="LSRK",
    restfreq="690.55207GHz",
    nchan=60,
    start="-10km/s",
    width="0.5km/s",
    gridder="mosaic",
    mosweight=True,
    imsize=720,
    cell="0.028arcsec",
    interactive=False,
    weighting="briggsbwtaper",
    robust=0.5,
    restoringbeam="common",
    niter=10000,
    threshold="220.0mJy",
    pbcor=True,
)

# %% [markdown]
# Create subset images of the line cubes to center on the sources:

# %%
_rm_dir("IRAS16293_Band9.H13CN_8_7.image.subim.pbcor")
immath(
    "IRAS16293_Band9.H13CN_8_7.image.pbcor",
    outfile="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor",
    box="221,160,493,430",
    expr="IM0",
)

# %% [markdown]
# To enable analysis in other software packages, you can export the data from CASA to FITS format using `exportfits`.

# %%
_rm_file("IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.fits")
exportfits(
    imagename="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor",
    fitsimage="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.fits",
)

# %% [markdown]
# ### Moment Maps for H13CN (J=8-7)
# To proceed with the moment maps generation, you will need to determine the channel range and pixel range for inclusion for higher order moments, which you can do by inspecting the cube in CARTA.  You want to choose only the channels that you are sure have real emission.
#
# Generate the moment 0 map using the `immoments` task. You will see warnings about the convolving kernel. This is ok.

# %%
_rm_dir("IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0")
immoments(
    imagename="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor",
    moments=[0],
    outfile="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0",
    chans="10~44",
)
imstat_h13cn_mom0 = imstat("IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0")

# %% [markdown]
# Figure 8 shows the moment 0 map. Use CARTA to open the image. It also shows contours from the continuum image at the 0.150, 0.175, 0.200, 0.225, and 0.250 level.  This can be done in CARTA by appending the continuum image, matching the image coordinates (XY) to the moment map image, and choosing the contours tool.  The contours here were drawn with no smoothing.  For more information on drawing contours in CARTA, see https://carta.readthedocs.io/en/latest/image_visualization.html#wcsmatching and https://carta.readthedocs.io/en/latest/image_visualization.html#contourrendering.
#
# *[Guide figure: IRAS16293 Band9.H13CN_8_7.image.subim.pbcor.mom0_6.6.6.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293%20Band9.H13CN_8_7.image.subim.pbcor.mom0_6.6.6.png)*
#
# *[Guide figure: IRAS16293_Band9.H13CN_8_7.Pos_mom1_6.6.6.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293_Band9.H13CN_8_7.Pos_mom1_6.6.6.png)*
#
# *[Guide figure: IRAS16293_Band9.H13CN_8_7.Neg_mom1_6.6.6.png](https://casaguides.nrao.edu/index.php/File%3AIRAS16293_Band9.H13CN_8_7.Neg_mom1_6.6.6.png)*
#
# One cannot make higher order moments that simultaneously include
# both positive and negative emission, so we must separate them. Also, we need to restrict the higher order moments to regions
# of real signal. One way to do this is to use your clean mask to limit where
# we calculate the higher order moments.
#
# Here we demonstrate how to use the clean mask for this
# purpose. We must first subimage it to match the primary beam corrected image.

# %%
_rm_dir("IRAS16293_Band9.H13CN_8_7.mask.subim")
immath(
    imagename="IRAS16293_Band9.H13CN_8_7.mask",
    mode="evalexpr",
    expr="IM0",
    box="221,160,493,430",
    outfile="IRAS16293_Band9.H13CN_8_7.mask.subim",
)

# %% [markdown]
# We also limit the pixels used to those with line emission greater than approximately 5-sigma
# (5 times the rms noise value of the image).  Producing the first and second moments in two steps, focusing first on the positive emission,
# and second on the negative (absorption) features:

# %%
_rm_prefix("IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos")
immoments(
    imagename="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor",
    moments=[1, 2],
    outfile="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos",
    mask="IRAS16293_Band9.H13CN_8_7.mask.subim",
    chans="10~44",
    includepix=[0.4, 100],
)

_rm_prefix("IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg")
immoments(
    imagename="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor",
    moments=[1, 2],
    outfile="IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg",
    mask="IRAS16293_Band9.H13CN_8_7.mask.subim",
    chans="10~44",
    includepix=[-100, -0.4],
)

# %% [markdown]
# Use CARTA to visualize the maps.  The moment 1 maps will have ".weighted_coord" appended to the imagename used in the immoments command, while the moment 2 maps will have ".weighted_dispersion_coord" appended.
#
# And finally export the result to FITS format for further analysis:

# %%
for _im_name in (
    "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor",
    "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0",
    "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_coord",
    "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_coord",
    "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_dispersion_coord",
    "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_dispersion_coord",
):
    _fits_name = f"{_im_name}.fits"
    _rm_file(_fits_name)
    exportfits(imagename=_im_name, fitsimage=_fits_name)

# %% [markdown]
# ### Clean each spw (Optional 8 × 950-Channel Full-SPW Reference)
# > *Note (parity runner): The optional eight 950-channel full-SPW half-window reference cubes (`CASA_RS_TUTORIAL_RUN_FULL_SPWS=1`, skipped by default because imaging 7,600 720×720 mosaic channels takes hours) have been verified end-to-end in `docs/tutorial-parity/alma-iras16293.md`.*
#
# Some notes for this section: the threshold was chosen after doing a couple of smaller test images. This is about 3 sigma in channels with weak line emission. The mask was also chosen from a few test images. By setting the mask like this, there is no need to do interactive cleaning. Note however, that this clean mask does not do a good job on the extended emission of CO J=6-5. You may wish to experiment with the `automask` algorithm in `tclean`.
#
# You will see a warning that no rest frequency has been specified. You may wish to modify the rest frequency for each spw in order to have more accurate velocity labeling. A good reference for finding rest frequencies is [splatalogue](http://www.cv.nrao.edu/php/splat/). Another good reference for Band 9 specifically is the 450 micron CSO survey of Orion: http://iopscience.iop.org/0067-0049/132/2/281/
#
# If you would like to look at the initial cube and where the masks are located, use the `tclean` call in the loop to create an interactive clean session for one spw by setting 'interactive=True' and replacing 'str(i)' with the spw number you wish to clean. This will pop up an initial `tclean` window as before. Click through the cube channels using the arrow buttons in the 'Animator' section of the window. You can do one or more rounds of interactive cleaning, and then click the blue arrow under 'Next action' to let `tclean` finish non-interactively. Note that every time `tclean` needs to create a new cube for interactive viewing, it will take a while!
#
# We first clean the first half of each spw, then clean the 2nd half of each spw, create subset images centered on the sources, and export to FITS.

# %%
if RUN_FULL_SPWS:
    spw_list = [0, 1, 2, 3]
    for i in spw_list:
        _rm_prefix(f"IRAS16293_Band9.spw{i}a")
        tclean(
            vis=CONTSUB_MS,
            imagename=f"IRAS16293_Band9.spw{i}a",
            spw=str(i),
            field="",
            phasecenter=3,
            specmode="cube",
            outframe="LSRK",
            nchan=950,
            start=20,
            width=2,
            gridder="mosaic",
            mosweight=True,
            imsize=720,
            cell="0.028arcsec",
            interactive=False,
            restoringbeam="common",
            mask=[
                "circle[[16h32m22.61s,-24d28m32.49s ], 0.75arcsec]",
                "circle[[16h32m22.86s,-24d28m36.57s ], 1.0arcsec]",
            ],
            weighting="briggsbwtaper",
            robust=0.5,
            pbcor=True,
            niter=500,
            threshold="220.0mJy",
        )

    for i in spw_list:
        _rm_prefix(f"IRAS16293_Band9.spw{i}b")
        tclean(
            vis=CONTSUB_MS,
            imagename=f"IRAS16293_Band9.spw{i}b",
            spw=str(i),
            field="",
            phasecenter=3,
            specmode="cube",
            outframe="LSRK",
            nchan=950,
            start=1918,
            width=2,
            gridder="mosaic",
            mosweight=True,
            imsize=720,
            cell="0.028arcsec",
            interactive=False,
            restoringbeam="common",
            mask=[
                "circle[[16h32m22.61s,-24d28m32.49s ], 0.75arcsec]",
                "circle[[16h32m22.86s,-24d28m36.57s ], 1.0arcsec]",
            ],
            weighting="briggsbwtaper",
            robust=0.5,
            pbcor=True,
            niter=500,
            threshold="220.0mJy",
        )

    for i in spw_list:
        for half in ("a", "b"):
            pbcor_name = f"IRAS16293_Band9.spw{i}{half}.image.pbcor"
            subim_name = f"IRAS16293_Band9.spw{i}{half}.image.subim.pbcor"
            _rm_dir(subim_name)
            immath(pbcor_name, outfile=subim_name, box="221,160,493,430", expr="IM0")
            _rm_file(f"{subim_name}.fits")
            exportfits(imagename=subim_name, fitsimage=f"{subim_name}.fits")

# %%
summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            _json_safe(
                {
                    "listobs": listobs_summary,
                    "imstat_cont_subim": imstat_cont_subim,
                    "imstat_h13cn_mom0": imstat_h13cn_mom0,
                }
            ),
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

# %% [markdown]
# ## References
#
# The following CASA tasks are used in this guide:
#
# *`exportfits`
# *`flagmanager`
# *`gaincal`
# *`immath`
# *`immoments`
# *`listobs`
# *`plotms`
# *`tclean`
# *`uvcontsub`
# *`uvcontsub_old`
#
# The following references are mentioned in this guide:
#
# *[here](https://casaguides.nrao.edu/index.php/Analysis_Utilities)
# *`automask`
# *[First_Look_at_Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging)
# *[First_Look_at_Self_Calibration](https://casaguides.nrao.edu/index.php/First_Look_at_Self_Calibration)
# *[Image_Continuum#Create_an_Averaged_Continuum_MS](https://casaguides.nrao.edu/index.php/Image_Continuum#Create_an_Averaged_Continuum_MS)
# *[Image_Continuum#Image_Parameters](https://casaguides.nrao.edu/index.php/Image_Continuum#Image_Parameters)
# *[IRAS16293 Band9 - Calibration](https://casaguides.nrao.edu/index.php/IRAS16293_Band9_-_Calibration)
# *[IRAS16293 Band9](https://casaguides.nrao.edu/index.php/IRAS16293_Band9)
#
# Some additional resources that may be helpful:
#
# *[Synthesis Calibration](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/synthesis_calibration.html)
# *[Data Examination/Editing](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/data_examination.html)
# *[ALMA Primer Series: Intro to Calibration](https://www.youtube.com/watch?v=5RA9klRpvfY&t=1s)
# *[An Introduction to Radio Interferometry (Legacy OVRO Video)](https://www.youtube.com/watch?v=NWARvPvPF-Q)
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
