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
"""M100 Band3 Combine 6.6.6 (CASA Guide oldid=42118)."""
# %% [markdown]
# # M100 Band3 Combine 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [M100 Band3 Combine 6.6.6](https://casaguides.nrao.edu/index.php?title=M100_Band3_Combine_6.6.6&oldid=42118) (revision `oldid=42118`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`) or convert to a notebook via `jupytext --to ipynb`.

# %%
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE == "casa":
    from casatasks import exportfits, feather, imhead, immath, immoments, impbcor, imregrid, imstat, imsubimage, listobs, split, tclean  # type: ignore[import-not-found]
    try:
        from casatasks import sdintimaging  # type: ignore[import-not-found]
    except ImportError:
        sdintimaging = None  # type: ignore[assignment]
    from casatools import image as iatool  # type: ignore[import-not-found]
    ia = iatool()
elif ENGINE == "native":
    from casars.tasks import exportfits, feather, imhead, immath, immoments, impbcor, imregrid, imstat, imsubimage, listobs, split, tclean  # type: ignore[import-not-found]
    sdintimaging = None
    ia = None
else:
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}")

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
DATA_ROOT = Path(
    os.environ.get("CASA_RS_TUTORIAL_DATA_DIR")
    or os.environ.get("CASA_RS_TUTORIAL_DATA_ROOT", str(WORK_DIR))
).resolve()
RUN_INTERACTIVE_PLOTS = os.environ.get("CASA_RS_TUTORIAL_PLOTS", "0") == "1"
RUN_SDINTIMAGING = os.environ.get("CASA_RS_TUTORIAL_RUN_SDINTIMAGING", "0") == "1"
WORK_DIR.mkdir(parents=True, exist_ok=True)
os.chdir(WORK_DIR)

SUMMARY: dict[str, object] = {
    "engine": ENGINE,
    "task_gaps": {},
    "listobs": {},
    "imhead": {},
    "imstat": {},
}


def _find_input(name: str) -> Path:
    for base in (
        DATA_ROOT,
        DATA_ROOT / "M100_Band3_12m_CalibratedData",
        DATA_ROOT / "M100_Band3_7m_CalibratedData",
        DATA_ROOT / "M100_Band3_ACA_ReferenceImages_5.1",
        DATA_ROOT / "M100_Band3_TP_ReferenceImages",
        DATA_ROOT.parent / "m100_band3",
        DATA_ROOT.parent / "m100_band3" / "M100_Band3_12m_CalibratedData",
        DATA_ROOT.parent / "m100_band3" / "M100_Band3_7m_CalibratedData",
        DATA_ROOT.parent / "m100_band3" / "M100_Band3_TP_ReferenceImages",
    ):
        cand = base / name
        if cand.exists():
            return cand
    raise FileNotFoundError(f"Required input {name} not found under {WORK_DIR} or {DATA_ROOT}")


def _stage_symlink(name: str) -> None:
    dst = WORK_DIR / name
    if dst.exists() or dst.is_symlink():
        return
    dst.symlink_to(_find_input(name))


def _stage_copy(name: str) -> None:
    dst = WORK_DIR / name
    if dst.is_dir() and not dst.is_symlink():
        return
    if dst.exists() or dst.is_symlink():
        dst.unlink()
    src = _find_input(name)
    shutil.copytree(src, dst) if src.is_dir() else shutil.copy2(src, dst)


def _remove_products(names: list[str]) -> None:
    for name in names:
        p = WORK_DIR / name
        if p.is_symlink() or p.is_file():
            p.unlink()
        elif p.is_dir():
            shutil.rmtree(p)


_stage_symlink("M100_Band3_12m_CalibratedData.ms")
_stage_symlink("M100_Band3_7m_CalibratedData.ms")
_stage_copy("M100_TP_CO_cube.spw3.image.bl")
_remove_products(
    [
        "M100_12m.ms.listobs",
        "M100_7m.ms.listobs",
        "M100_12m_CO.ms",
        "M100_7m_CO.ms",
        "M100_combine_CO_cube_dirty",
        "M100_combine_CO_cube",
        "M100_TP_CO_cube.regrid",
        "M100_TP_CO_cube.regrid.subim",
        "M100_combine_CO_cube.image.subim",
        "M100_combine_CO_cube.pb.subim",
        "M100_combine_CO_cube.pb.1ch",
        "M100_combine_CO_cube.pb.1ch.subim",
        "M100_TP_CO_cube.regrid.subim.depb",
        "M100_TP_CO_cube.regrid.subim.mom0",
        "M100_TP_CO_cube.regrid.subim.mom1",
        "M100_Feather_CO.image",
        "M100_Feather_CO.image.mom0",
        "M100_Feather_CO.image.mom1",
        "M100_Feather_CO.image.pbcor",
        "M100_Feather_CO.image.mom0.pbcor",
    ]
)

# %% [markdown]
# ## Overview
#
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python; see the source CASA Guide for GUI visualization details.*
#
# This guide describes how to combine the 7m and 12m interferometric data and then how to feather the resulting image with the total power TP image. All of the data for this Science Verification (SV) project can be found at http://almascience.org/alma-data/science-verification. This guide assumes that all calibration tables (Tsys and gain tables) have been applied to the visibility weights using *calwt=True*. If either of these is not the case for your data, do not follow this guide, instead look at [DataWeightsAndCombination](https://casaguides.nrao.edu/index.php/DataWeightsAndCombination) for methods to correct the data weights for data reduced in earlier versions of CASA.
#
# In order to run this guide you will need the following three files:
# - 12m array calibrated data: M100_Band3_12m_CalibratedData.ms
# - 7m array calibrated data: M100_Band3_7m_CalibratedData.ms
# - Total Power image: M100_TP_CO_cube.spw3.image.bl
#
# To obtain the **fully calibrated 12m data** M100_Band3_12m_CalibratedData.ms, either download the file M100_Band3_12m_CalibratedData.tgz or download the uncalibrated 12m data (M100_Band3_12m_UnalibratedData.tgz) and execute the calibration scripts (M100_Band3_12m_CalibrationScripts.tgz). How to obtain the data is described in [M100 Band3#Obtaining the Data](https://casaguides.nrao.edu/index.php/M100_Band3#Obtaining_the_Data). An overview of the 12m data and its calibration is located at [M100 Band3](https://casaguides.nrao.edu/index.php/M100_Band3).
#
# ```text
# WARNING: Note that the imaging presented in this Guide uses the CASA 5.1.1 calibration
# of the 12-m array data that were originally released using CASA 3.3.
#
# Do not use the previously released CASA 3.3 version of the calibrated 12-m data (either downloaded
# before 28 July 2015 or identified by the suffix "_CASA3.3" after 28 July 2015) for this tutorial.
# ```
#
# To obtain the **fully calibrated 7m data** M100_Band3_7m_CalibratedData.ms, either download the file M100_Band3_7m_CalibratedData.tgz or download the uncalibrated 7m data (M100_Band3_7m_UncalibratedData.tgz) and execute the calibration scripts (M100_Band3_7m_CalibrationScripts.tgz). How to obtain the data is described in [M100 Band3#Obtaining the Data](https://casaguides.nrao.edu/index.php/M100_Band3#Obtaining_the_Data). An overview of the 7m data and its calibration is located at [M100 Band3](https://casaguides.nrao.edu/index.php/M100_Band3).
#
# To obtain the **Total Power image** M100_TP_CO_cube.spw3.image.bl, either run the [M100 Band3 SingleDish](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish) guide to calibrate and image the Total Power data or download the image file from [M100_Band3_ACA_ReferenceImages_5.1.tgz](https://almascience.nrao.edu/almadata/sciver/M100Band3ACA/M100_Band3_ACA_ReferenceImages_5.1.tgz).  How to obtain the data is described in [M100 Band3#Obtaining the Data](https://casaguides.nrao.edu/index.php/M100_Band3#Obtaining_the_Data). An overview of the Total Power data and its calibration is located at [M100 Band3](https://casaguides.nrao.edu/index.php/M100_Band3).
#
# ## Combine and Image the 7m+12m Interferometric Data
#
# ### Split off CO spectral windows (SPWs)
# If you calibrated the data yourself using the scripts mentioned above, use the `split` and `concat` commands in M100_Band3_7m_Imaging.py and M100_Band3_12m_Imaging.py available from [M100_Band3#Obtaining the Data](https://casaguides.nrao.edu/index.php/M100_Band3#Obtaining_the_Data) to create the measurement sets to image in this section.

# %%
# In CASA
_lobs12 = listobs(vis='M100_Band3_12m_CalibratedData.ms', listfile='M100_12m.ms.listobs', overwrite=True)
_lobs7 = listobs(vis='M100_Band3_7m_CalibratedData.ms', listfile='M100_7m.ms.listobs', overwrite=True)
SUMMARY['listobs']['M100_Band3_12m_CalibratedData.ms'] = {
    'num_fields': int(_lobs12.get('num_fields', 0)) if isinstance(_lobs12, dict) else 0,
    'nscans': int(_lobs12.get('nscans', 0)) if isinstance(_lobs12, dict) else 0,
}
SUMMARY['listobs']['M100_Band3_7m_CalibratedData.ms'] = {
    'num_fields': int(_lobs7.get('num_fields', 0)) if isinstance(_lobs7, dict) else 0,
    'nscans': int(_lobs7.get('nscans', 0)) if isinstance(_lobs7, dict) else 0,
}

# %% [markdown]
# Running the task "listobs" provides the setups used in the observations at a glance. Below are the first target scans of the 12m and 7m observations and the spectral window tables as generated by listobs; these are excerpts from the complete files obtained in each case. Notice that the six 7m data sets were taken with two slightly different correlator setups (one with four SPWs and the other with two SPWs), so the concatenated data set has six total SPWs.
#
# 12m data:
#
# ```text
# ObservationID = 0         ArrayID = 0
#   Date        Timerange (UTC)          Scan  FldId FieldName             nRows     SpwIds   Average Interval(s)    ScanIntent
#   10-Aug-2011/19:38:05.8 - 19:50:22.8    11      1 M100                      1500  [0,1,2,3]  [6.05, 6.05, 6.05, 6.05] [CALIBRATE_WVR#ON_SOURCE,OBSERVE_TARGET#ON_SOURCE]
#
# Spectral Windows:  (4 unique spectral windows and 1 unique polarization setups)
#   SpwID  Name   #Chans   Frame   Ch0(MHz)  ChanWid(kHz)  TotBW(kHz) CtrFreq(MHz) BBC Num  Corrs
#   0              3840   TOPO  113726.419       488.281   1875000.0 114663.6750        1  XX  YY
#   1              3840   TOPO  111851.419       488.281   1875000.0 112788.6750        2  XX  YY
#   2              3840   TOPO  103663.431      -488.281   1875000.0 102726.1750        3  XX  YY
#   3              3840   TOPO  101850.931      -488.281   1875000.0 100913.6750        4  XX  YY
# ```
#
# 7m data:
#
# ```text
# ObservationID = 0         ArrayID = 0
#   Date        Timerange (UTC)          Scan  FldId FieldName             nRows     SpwIds   Average Interval(s)    ScanIntent
#   17-Mar-2013/04:44:04.3 - 04:50:43.7    11      1 M100                       294  [0,1,2,3]  [10.1, 10.1, 10.1, 10.1] [OBSERVE_TARGET#ON_SOURCE]
#
# Spectral Windows:  (6 unique spectral windows and 1 unique polarization setups)
#   SpwID  Name                           #Chans   Frame   Ch0(MHz)  ChanWid(kHz)  TotBW(kHz) CtrFreq(MHz) BBC Num  Corrs
#   0      ALMA_RB_03#BB_1#SW-01#FULL_RES   4080   TOPO  101945.850      -488.281   1992187.5 100950.0000        1  XX  YY
#   1      ALMA_RB_03#BB_2#SW-01#FULL_RES   4080   TOPO  103761.000      -488.281   1992187.5 102765.1500        2  XX  YY
#   2      ALMA_RB_03#BB_3#SW-01#FULL_RES   4080   TOPO  111811.300       488.281   1992187.5 112807.1500        3  XX  YY
#   3      ALMA_RB_03#BB_4#SW-01#FULL_RES   4080   TOPO  113686.300       488.281   1992187.5 114682.1500        4  XX  YY
#   4      ALMA_RB_03#BB_1#SW-01#FULL_RES   4080   TOPO  111798.250       488.281   1992187.5 112794.1000        1  XX  YY
#   5      ALMA_RB_03#BB_2#SW-01#FULL_RES   4080   TOPO  113673.250       488.281   1992187.5 114669.1000        2  XX  YY
# ```
#
# *[Guide figure: 12m_mosaic_6.1.png](https://casaguides.nrao.edu/index.php/File%3A12m_mosaic_6.1.png)*
# *[Guide figure: 7m_mosaic_6.1.png](https://casaguides.nrao.edu/index.php/File%3A7m_mosaic_6.1.png)*
#
# Examination of the listobs files shows that the CO is in SPW='0' for the 12m data and in SPW='3,5' for the 7m data. There are two SPWs containing CO in the 7m data due to the slightly differing correlator setups.
#
# **Also note that the integration time per visibility (average interval parameter in listobs) is different:**
# 6.05s for the 12m data and 10.1s for the 7m. This will be important to know later when we check the visibility weights.
#
# Next we split out the CO spectral windows.

# %%
# In CASA
_remove_products(['M100_12m_CO.ms'])

split(
    vis='M100_Band3_12m_CalibratedData.ms',
    outputvis='M100_12m_CO.ms',
    spw='0',
    field='M100',
    datacolumn='data',
    keepflags=False,
)

_remove_products(['M100_7m_CO.ms'])

split(
    vis='M100_Band3_7m_CalibratedData.ms',
    outputvis='M100_7m_CO.ms',
    spw='3,5',
    field='M100',
    datacolumn='data',
    keepflags=False,
)

# %% [markdown]
# Also of interest is that the 12m data has 47 fields and the 7m has 23 fields (not shown in the listobs excerpts above). The difference in number of pointings is because the 7m antennas have a FWHP (full width half power) primary beam diameter that is 12/7 times larger than the 12m antennas. **One easy way to see how the mosaics compare is to install the AnalysisUtils package (see [Analysis_Utilities](https://casaguides.nrao.edu/index.php/Analysis_Utilities) for information on how to download and import AnalysisUtils)**. Then with AnalysisUtils you can make the following plots (look at the listobs to obtain the sourceid):

# %%
# In CASA
try:
    import analysisUtils as au  # type: ignore[import-not-found]
except ImportError:
    au = None
if au is not None and RUN_INTERACTIVE_PLOTS:
    au.plotmosaic('M100_12m_CO.ms', sourceid='0', doplot=True, figfile='12m_mosaic.png')
    au.plotmosaic('M100_7m_CO.ms', sourceid='0', doplot=True, figfile='7m_mosaic.png')

# %% [markdown]
# We see that the mosaics cover a common area but that the 7m mosaic is a bit larger. This means that the outer edges of the combined mosaic will be noisier than expected if they overlapped perfectly; this is just something to keep in mind. If you had the case where the mosaic coverages are dramatically different, it would be best to exclude the completely non-overlapping fields from the combination.
#
# NOTE: At this stage one would typically do continuum subtraction (if there is any). However we already know from the individual data reductions that the 3mm continuum emission is quite weak and does not significantly contribute to a 5km/s channel, so we will forgo the the continuum subtraction step. Examples of how to do this if you are so inclined are located in various other ALMA CASAguides.
#
# ### Checking the weights and concatenating the data
#
# If you are using older data, QA2 in CASA 4.2.2 and earlier, please refer to the [DataWeightsAndCombination](https://casaguides.nrao.edu/index.php/DataWeightsAndCombination) Guide.
#
# ### Joint (7m+12m) Image Deconvolution using TCLEAN
#
# The commands below use the built in auto-masking available in `tclean`. For more information, see [Automasking_Guide](https://casaguides.nrao.edu/index.php/Automasking_Guide).
#
# ```text
# Note that even if these data had only been comprised of a single pointing of 7m and 12m-array data, the gridder='mosaic' mode would be needed to correctly image data with different antenna sizes.
# ```
#
# The commands have been split into multiple sections to aid cut and paste. Wait until the current one is done before starting the next section. **If you stop CASA and restart you will need to cut and paste again from the Define Parameters section on down**.
#
# Any time it is necessary to enter a long series of commands, typing **%cpaste** before the start of the series and **--** at the end of the series lets CASA know that there are more commands coming. This can be very helpful when needing to cut and paste a lot of lines at once. In particular, indentations in the code (like loops in the example below) may not be parsed correctly in a straight cut-and-paste. These commands are not explicitly included in any of the sets of commands below, but they can be applicable for any of them.
#
# ### Define Parameters
#
# Note that the parameters used here--- other than the gridder parameter, as noted above--- are by design the same as those used to make the stand-alone 7m-array and 12m-array images.
#
# We set pbmask to minpb=0.2 os that the image cutoff is chosen to be the area where the effective response of the primary beam is larger than 0.2.
#
# Weighting has been changed to 'briggsbwtaper'. See [Imaging Algorithms](https://casadocs.readthedocs.io/en/stable/notebooks/synthesis_imaging.html#Imaging-Algorithms) for more information.

# %%
 # In CASA

# --- Define clean parameters ---
vis = ['M100_12m_CO.ms', 'M100_7m_CO.ms']
prename = 'M100_combine_CO_cube'
imsize = 800
cell = '0.5arcsec'
minpb = 0.2
restfreq = '115.271201800GHz'
outframe = 'LSRK'
spw = ''
width = '5km/s'
start = '1400km/s'
nchan = 70
robust = 0.5
phasecenter = 'J2000 12h22m54.9 +15d49m15'

# --- Setup stopping criteria with multiplier for RMS ---
stop = 3.0

# %% [markdown]
# ### Make Initial Dirty Image and Determine Synthesized Beam area
#
# The dirty image is used to determine the rms and threshold for cleaning.

# %%
# In CASA
# --- Make initial dirty image ---
_remove_products([str(p.name) for p in WORK_DIR.glob(f'{prename}_dirty.*')])

HAS_DIRTY_CUBE = False
try:
    tclean(
        vis=vis,
        imagename=f'{prename}_dirty',
        gridder='mosaic',
        deconvolver='hogbom',
        pbmask=minpb,
        imsize=imsize,
        cell=cell,
        spw=spw,
        weighting='briggsbwtaper',
        robust=robust,
        phasecenter=phasecenter,
        specmode='cube',
        width=width,
        start=start,
        nchan=nchan,
        restfreq=restfreq,
        outframe=outframe,
        veltype='radio',
        restoringbeam='common',
        mask='',
        niter=0,
        interactive=False,
    )
    HAS_DIRTY_CUBE = Path(f'{prename}_dirty.image').is_dir()
except Exception as exc:
    SUMMARY['task_gaps']['tclean_dirty'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# ### Find properties of the dirty image

# %%
# In CASA
# --- Find the peak in the dirty cube ---
myimage = f'{prename}_dirty.image'
rms = 0.011
if HAS_DIRTY_CUBE:
    bigstat = imstat(imagename=myimage)
    peak = bigstat['max'][0]
    print(f'Peak (Jy/beam) in cube = {peak}')

    # --- Find the RMS of line-free channels (expected ≈ 0.011 Jy/beam) ---
    chanstat = imstat(imagename=myimage, chans='4')
    rms1 = chanstat['rms'][0]

    chanstat = imstat(imagename=myimage, chans='66')
    rms2 = chanstat['rms'][0]

    rms = 0.5 * (rms1 + rms2)
    print(f'RMS (Jy/beam) in a channel = {rms}')

# %% [markdown]
# ### Clean the Data
#
# We will use the auto-masking option in `tclean` to non-interactively clean the data. The thresholds used come from the suggested values found in the [Automasking_Guide](https://casaguides.nrao.edu/index.php/Automasking_Guide_CASA_6.6.6).
# The threshold is set to 3 times the dirty cube RMS.
# Note: Auto-masking has not been extensively tested using the deconvolver='multiscale'. If you are using your own data, you may need to modify the threshold parameters and/or use multiscale clean.
#
# mosweight=True is a subparameter of the mosaic gridder which determines whether to weight each field in a mosaic independently (if True) or to calculate the weight density from the average uv distribution of all the fields combined (if False). You should also take care in choosing the Briggs Robust weighting value. For mosaics, robust values less than 0 are not recommended.
# For more information about weighting see `tclean`.

# %%
# In CASA
sidelobethresh = 2.0
noisethresh = 4.25
minbeamfrac = 0.3
lownoisethresh= 1.5
negativethresh = 0.0

_remove_products([str(p.name) for p in WORK_DIR.glob(f'{prename}.*')])
HAS_CLEAN_CUBE = False
try:
    tclean(vis=vis,
        imagename=prename,
        gridder='mosaic',
        deconvolver='hogbom',
        pbmask=minpb,
        imsize=imsize,
        cell=cell,
        spw=spw,
        weighting='briggsbwtaper',
        robust=robust,
        phasecenter=phasecenter,
        specmode='cube',
        width=width,
        start=start,
        nchan=nchan,
        restfreq=restfreq,
        outframe=outframe,
        veltype='radio',
        restoringbeam='common',
        mosweight=True,
        niter=10000,
        usemask='auto-multithresh',
        threshold=str(stop*rms)+'Jy/beam',
        sidelobethreshold=sidelobethresh,
        noisethreshold=noisethresh,
        lownoisethreshold=lownoisethresh,
        minbeamfrac=minbeamfrac,
        growiterations=75,
        negativethreshold=negativethresh,
        interactive=False,
        pbcor=True)
    HAS_CLEAN_CUBE = Path(f'{prename}.image').is_dir()
except Exception as exc:
    SUMMARY['task_gaps']['tclean_combine'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# ## Image Analysis for the 7m+12m Data
#
# ### Moment Maps for 7m+12m CO (1-0) Cube
#
# Start by examining the final image cube. Determine the start and stopping channels for the line emission -- this will be used in the "chans" parameter of immoments.
#
# Next determine the rms noise per channel and use that to exclude pixels from the moment images. All images are shown in the gallery at the end of the following section.

# %%
# In CASA
# --- Measure RMS in line-free channels ---
myimage = 'M100_combine_CO_cube.image'
if HAS_CLEAN_CUBE:
    chanstat = imstat(imagename=myimage, chans='4')
    rms1 = chanstat['rms'][0]

    chanstat = imstat(imagename=myimage, chans='66')
    rms2 = chanstat['rms'][0]

    rms = 0.5 * (rms1 + rms2)
    print(f'RMS in a channel = {rms}')

# %% [markdown]
# Next make the moment maps. For the integrated intensity: moment 0, a 2 sigma cut often considerably improves the appearance of the image with little effect on the integrated intensity as long as emission free channels are excluded. For higher order moments it is necessary to exclude all low S/N data. Typically 5-6 sigma for the higher moments works well. We also apply further masking based on the .pb image because the edges of the combined mosaic are especially noisy because the 7m mosaic is somewhat larger than the 12m mosaic as described above.

# %%
# In CASA
# --- Create Moment 0 (Integrated Intensity) Map ---
_remove_products(['M100_combine_CO_cube.image.mom0', 'M100_combine_CO_cube.image.mom1'])
if HAS_CLEAN_CUBE:
    immoments(
        imagename='M100_combine_CO_cube.image',
        moments=[0],
        axis='spectral',
        chans='9~61',
        mask='M100_combine_CO_cube.pb>0.3',
        includepix=[rms * 2, 100.0],
        outfile='M100_combine_CO_cube.image.mom0',
    )

    immoments(
        imagename='M100_combine_CO_cube.image',
        moments=[1],
        axis='spectral',
        chans='9~61',
        mask='M100_combine_CO_cube.pb>0.3',
        includepix=[rms * 5.5, 100.0],
        outfile='M100_combine_CO_cube.image.mom1',
    )

# %% [markdown]
# If you plan to use your moment 0 image to make measurements, it needs to be primary beam corrected first. First we need to subimage the .pb cube to extract a single plane that can be used to primary beam correct the moment 0 image.

# %%
# In CASA
_remove_products(['M100_combine_CO_cube.pb.1ch'])
if HAS_CLEAN_CUBE:
    imsubimage(imagename='M100_combine_CO_cube.pb',
               outfile='M100_combine_CO_cube.pb.1ch',
               chans='35')

# %% [markdown]
# Next, primary beam correct the moment 0 image. This is the version that would be used for measurements, though the uncorrected one can be useful for figures. The difference is clear in the images seen below in the following section.

# %%
# In CASA
# --- Primary Beam Correction for Moment 0 Map ---
_remove_products(['M100_combine_CO_cube.image.mom0.pbcor'])
if HAS_CLEAN_CUBE:
    impbcor(
        imagename='M100_combine_CO_cube.image.mom0',
        pbimage='M100_combine_CO_cube.pb.1ch',
        outfile='M100_combine_CO_cube.image.mom0.pbcor',
    )

# %% [markdown]
# ```bash
# #Open the images in carta using
# carta --no_browser
# ```
#
# ### Comparison with 7m, 12m Moment Maps
#
# Below the moment maps from the 7m-only and the 12m-only data are shown for comparison. The moment maps were made using clean masks drawn by hand for comparison to the automasking technique; the two appear to be qualitatively similar. Details on the creation of these images (masking, thresholding, and the number of iterations of clean) can be found within the 12m and 7m imaging scripts available with the downloaded package. The range and scaling for the 12m-only figures are the same as that used for the 7m+12m figures for ease of comparison.
#
# As expected, the 7m+12m image shows considerably more extended emission than the 12m-only data and finer detail than the 7m-only data. For comparison, the 7m+12m synthesized beam is 3.80"x2.50", while the 12m-only beam is 3.46"x2.37" and the 7m-only beam is 12.72"x10.12".
#
# <gallery widths=250px heights=200px>
# File:M100_12m_CO.image.mom0_6.5.4.png | Moment 0 for 12m data alone (no primary beam correction).
# File:M100_7m_CO.image.mom0_6.5.4.png| Moment 0 for 7m data alone (no primary beam correction).
# File:M100_combine_CO_cube.image.mom0_6.5.4.png | Moment 0 for 12m+7m data (no primary beam correction).
# File:M100_combine_CO_cube.image.mom0.pbcor_6.5.4.png | Moment 0 for 12m+7m data with primary beam correction.
# </gallery>
#
# <gallery widths=250px heights=200px>
# File:M100_12m_CO.image.mom1_6.5.4.png | Moment 1 for 12m data alone.
# File:M100_7m_CO.image.mom1_6.5.4.png | Moment 1 for 7m data alone.
# File:M100_combine_CO_cube.image.mom1_6.5.4.png | Moment 1 for 12m+7m data.
# </gallery>
#
# ### Convert 7m+12m Images to Fits Format

# %%
# In CASA
_remove_products([str(p.name) for p in WORK_DIR.glob('*.fits')])
if HAS_CLEAN_CUBE:
    exportfits(imagename='M100_combine_CO_cube.image',fitsimage='M100_combine_CO_cube.image.fits')
    exportfits(imagename='M100_combine_CO_cube.pb',fitsimage='M100_combine_CO_cube.pb.fits')
    exportfits(imagename='M100_combine_CO_cube.image.mom0',fitsimage='M100_combine_CO_cube.image.mom0.fits')
    exportfits(imagename='M100_combine_CO_cube.image.mom0.pbcor',fitsimage='M100_combine_CO_cube.image.mom0.pbcor.fits')
    exportfits(imagename='M100_combine_CO_cube.image.mom1',fitsimage='M100_combine_CO_cube.image.mom1.fits')

# %% [markdown]
# ## Feathering the Total Power and 7m+12m Interferometric Images
#
# In this section the interferometric (7m+12m) image produced above is combined with the Total Power (single dish) image.
# The "`feather`" algorithm is employed, in which the two images are combined in the spatial frequency domain, i.e.,
# the low and high spatial frequency components are predominantly taken from the TP and interferometric images, respectively.
#
# ### Prepare Images for Feathering
#
# When feathering, it is important to ensure that the rest frequency used in the creation of the single-dish and array cubes was the same. For pipeline-produced TP cubes, this may not be the case. You can check the rest frequencies for the cubes in CASA using `imhead`:

# %%
#In CASA
SUMMARY['imhead']['tp_restfreq'] = imhead(imagename='M100_TP_CO_cube.spw3.image.bl', mode='get', hdkey='restfreq')
if HAS_CLEAN_CUBE:
    SUMMARY['imhead']['combine_restfreq'] = imhead(imagename='M100_combine_CO_cube.image', mode='get', hdkey='restfreq')

# %% [markdown]
# In this case, the rest frequencies match and we can go ahead with the regridding and feathering steps (the matchup is not exact due to doppler shift and correlator settings). If the values differ by more than about 1 MHz, however, you can use the casa task **imreframe** to change the rest frequency, and consequently, the velocity axis, of your total power cube to match your interferometric data.
#
# Regrid the TP image to match the shape of the 7m+12m image using the task `imregrid`.
# The TP image is resampled onto the same grid as that of the "template" 7m+12m image along the first two axes of the cube (i.e., RA and Dec; it is not necessary to regrid the velocity axis, since the axis is already common to the both images).

# %%
# In CASA
# --- Regrid Total Power cube to match combined image ---
_remove_products(['M100_TP_CO_cube.regrid'])
if HAS_CLEAN_CUBE:
    imregrid(
        imagename='M100_TP_CO_cube.spw3.image.bl',
        template='M100_combine_CO_cube.image',
        axes=[0, 1],
        output='M100_TP_CO_cube.regrid',
    )

# %% [markdown]
# Now we trim the 7m+12m and (regridded) TP images, in order to exclude the regions masked by the `tclean` task with minpb=0.2 and/or noisy edge regions in the TP image. Here we use (x, y) = (219, 148) and (612, 579) [pixels] as the bottom-left and top-right corners, respectively, and set these values to the "box" parameter of the `imsubimage` task.

# %%
# In CASA
# --- Create sub-images of TP and combined cubes ---
_remove_products(['M100_TP_CO_cube.regrid.subim', 'M100_combine_CO_cube.image.subim'])
if HAS_CLEAN_CUBE:
    imsubimage(
        imagename='M100_TP_CO_cube.regrid',
        outfile='M100_TP_CO_cube.regrid.subim',
        box='219,148,612,579',
    )

    imsubimage(
        imagename='M100_combine_CO_cube.image',
        outfile='M100_combine_CO_cube.image.subim',
        box='219,148,612,579',
    )

# %% [markdown]
# While the 7m+12m image (before the primary-beam correction) has non-uniform primary beam response (i.e., lower response in the outskirts of the mosaic field), the TP image does not have such non-uniformity.
# In order to feather the TP and 7m+12m images together, they should have the common response on the sky.
# Hence we need to multiply the TP image by the 7m+12m primary beam response before proceeding.
# To do this, create the subimage of the 7m+12m response,

# %%
# In CASA
# --- Create sub-image of combined cube primary beam ---
_remove_products(['M100_combine_CO_cube.pb.subim'])
if HAS_CLEAN_CUBE:
    imsubimage(
        imagename='M100_combine_CO_cube.pb',
        outfile='M100_combine_CO_cube.pb.subim',
        box='219,148,612,579',
    )

# %% [markdown]
# then multiply it and the TP image using the task `immath`.

# %%
# In CASA
# --- Apply primary beam to Total Power sub-image ---
_remove_products(['M100_TP_CO_cube.regrid.subim.depb'])
if HAS_CLEAN_CUBE:
    immath(
        imagename=[
            'M100_TP_CO_cube.regrid.subim',
            'M100_combine_CO_cube.pb.subim',
        ],
        expr='IM0 * IM1',
        outfile='M100_TP_CO_cube.regrid.subim.depb',
    )

# %% [markdown]
# Again, note the warning regarding the different units of the input images in `immath`.
#
# As a result, the feathered image will have the same response as that of the 7m+12m image.
# The primary-beam correction can be done after the feathering process as shown later in this tutorial.
#
# <gallery widths=200px heights=200px>
# File:M100_TP_CO_cube.regrid-image.png|Regrid of TP to match shape of 7m+12m image.
# File:7m+12m and tp subimg chan26.png|imsubimage results of TP and 7m+12m image cubes (Channel 26).
# File:M100 combine CO cube.pb.subim.png|imsubimage of the 7m+12m response (Channel 26).
# File:M100 TP CO cube.regrid.subim.depb.png|imsubimage of the 7m+12m response multiplied with the TP image(Channel 26).
# </gallery>
#
# ### Feather TP Cube with 7m+12m Cube
#
# Now we are ready to execute the `feather` task to combine the TP and 7m+12m images.
#
# *[Guide figure: M100 Feather CO chan26.png](https://casaguides.nrao.edu/index.php/File%3AM100%20Feather%20CO%20chan26.png)*

# %%
# In CASA
# --- Feather Total Power and Interferometric data ---
_remove_products(['M100_Feather_CO.image'])
HAS_FEATHER_CUBE = False
if Path('M100_TP_CO_cube.regrid.subim.depb').is_dir() and Path('M100_combine_CO_cube.image.subim').is_dir():
    try:
        feather(
            imagename='M100_Feather_CO.image',
            highres='M100_combine_CO_cube.image.subim',
            lowres='M100_TP_CO_cube.regrid.subim.depb',
        )
        HAS_FEATHER_CUBE = Path('M100_Feather_CO.image').is_dir()
    except Exception as exc:
        SUMMARY['task_gaps']['feather'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# The task produces the combined image in the following way:
# - Convert the input images specified by the "highres" and "lowres" parameters onto the spatial frequency plane.
# - Combine them on the spatial frequency plane.  The weighting is determined by the beam sizes/shapes of the input images.
# - Convert it back to the image plane.
# Please refer to the online help and documents for the details.
#
# ### Make Moment Maps of the Feathered Images
#
# We will use the same technique as the [7m+12m image analysis above](https://casaguides.nrao.edu/index.php/#Moment_Maps_for_7m.2B12m_CO_.281-0.29_Cube) to make moment maps.
#
# First (but optionally; this is solely for comparison to the feathered images and not needed to create the final feathered images), make moment maps for the (regridded) TP image.

# %%
# In CASA
# --- Measure RMS and Create Moment Maps for TP Cube ---
myimage = 'M100_TP_CO_cube.regrid.subim'
_remove_products(['M100_TP_CO_cube.regrid.subim.mom0', 'M100_TP_CO_cube.regrid.subim.mom1'])
if Path(myimage).is_dir():
    chanstat = imstat(imagename=myimage, chans='4')
    rms1 = chanstat['rms'][0]

    chanstat = imstat(imagename=myimage, chans='66')
    rms2 = chanstat['rms'][0]

    rms = 0.5 * (rms1 + rms2)

    immoments(
        imagename='M100_TP_CO_cube.regrid.subim',
        moments=[0],
        axis='spectral',
        chans='10~61',
        includepix=[rms * 2.0, 50.0],
        outfile='M100_TP_CO_cube.regrid.subim.mom0',
    )

    immoments(
        imagename='M100_TP_CO_cube.regrid.subim',
        moments=[1],
        axis='spectral',
        chans='10~61',
        includepix=[rms * 5.5, 50.0],
        outfile='M100_TP_CO_cube.regrid.subim.mom1',
    )

# %% [markdown]
# Then make moment maps for the feathered image.

# %%
# In CASA
# --- Measure RMS and Create Moment Maps for Feathered Cube ---
myimage = 'M100_Feather_CO.image'
_remove_products(['M100_Feather_CO.image.mom0', 'M100_Feather_CO.image.mom1'])
if HAS_FEATHER_CUBE:
    chanstat = imstat(imagename=myimage, chans='4')
    rms1 = chanstat['rms'][0]

    chanstat = imstat(imagename=myimage, chans='66')
    rms2 = chanstat['rms'][0]

    rms = 0.5 * (rms1 + rms2)

    immoments(
        imagename='M100_Feather_CO.image',
        moments=[0],
        axis='spectral',
        chans='10~61',
        includepix=[rms * 2.0, 50.0],
        outfile='M100_Feather_CO.image.mom0',
    )

    immoments(
        imagename='M100_Feather_CO.image',
        moments=[1],
        axis='spectral',
        chans='10~61',
        includepix=[rms * 5.5, 50.0],
        outfile='M100_Feather_CO.image.mom1',
    )

# %% [markdown]
# ### Correct the Primary Beam Response
#
# Apply the primary beam response to the feathered image using the task `immath`,

# %%
# In CASA
# --- Apply Primary Beam Correction to Feathered Cube ---
_remove_products(['M100_Feather_CO.image.pbcor'])
if HAS_FEATHER_CUBE:
    immath(
        imagename=[
            'M100_Feather_CO.image',
            'M100_combine_CO_cube.pb.subim',
        ],
        expr='IM0 / IM1',
        outfile='M100_Feather_CO.image.pbcor',
    )

# %% [markdown]
# and also to the moment 0 image.

# %%
# In CASA
# --- Extract single-channel PB subimage and apply PB correction to Feathered Moment 0 ---
_remove_products(['M100_combine_CO_cube.pb.1ch.subim', 'M100_Feather_CO.image.mom0.pbcor'])
if HAS_FEATHER_CUBE:
    imsubimage(
        imagename='M100_combine_CO_cube.pb.subim',
        outfile='M100_combine_CO_cube.pb.1ch.subim',
        chans='35',
    )

    immath(
        imagename=[
            'M100_Feather_CO.image.mom0',
            'M100_combine_CO_cube.pb.1ch.subim',
        ],
        expr='IM0 / IM1',
        outfile='M100_Feather_CO.image.mom0.pbcor',
    )

# %% [markdown]
# ```bash
# #Open the images in carta using
# carta --no_browser
# ```
#
# ### Compare the Various Images
#
# Now we compare all the images:
#
# <gallery perrow=3 widths=250px heights=200px>
# File:M100_12m_CO.image.pbcor.mom0_6.5.4.png | Primary beam corrected moment 0 for the 12m data.
# File:M100_7m_CO.image.pbcor.mom0_6.5.4.png | Primary beam corrected moment 0 for the 7m data.
# File:M100_TP_CO_cube.regrid.subim.mom0_6.5.4.png | Moment 0 for the TP data.
# File:M100_combine_CO_cube.image.mom0.pbcor_6.5.4.png | Primary beam corrected moment 0 for 7m+12m data.
# File:M100_Feather_CO.image.mom0.pbcor_6.5.4.png | Primary beam corrected moment 0 for TP+7m+12m data.
# </gallery>
#
# <gallery perrow=3 widths=250px heights=200px>
# File:M100_12m_CO.image.mom1_6.5.4.png | Moment 1 for 12m data.
# File:M100_7m_CO.image.mom1_6.5.4.png | Moment 1 for 7m data.
# File:M100_TP_CO_cube.regrid.subim.mom1_6.5.4.png | Moment 1 for the TP data.
# File:M100_combine_CO_cube.image.mom1_6.5.4.png | Moment 1 for 7m+12m data.
# File:M100_Feather_CO.image.mom1_6.5.4.png | Moment 1 for TP+7m+12m data.
# </gallery>
#
# You can see that more extended emission is recovered by adding the TP data to the interferometric data.
#
# For quantitative comparison, we measure the total line fluxes of the various images.
# The task `imstat` can be used to do this.
# For example, for the subimage of the 7m+12m image,

# %%
#In CASA
if Path('M100_combine_CO_cube.image.subim').is_dir():
    _s_sub = imstat(imagename='M100_combine_CO_cube.image.subim')
    SUMMARY['imstat']['M100_combine_CO_cube.image.subim'] = {'flux': [float(x) for x in _s_sub.get('flux', [])], 'max': [float(x) for x in _s_sub.get('max', [])]}

# %% [markdown]
# yields the following:
#
# ```text
# {'blc': array([0, 0, 0, 0]),
#  'blcf': '12:23:01.170, +15.47.08.994, I, 1.14733e+11Hz',
#  'flux': array([943.25069927]),
#  'max': array([0.78303194]),
#  'maxpos': array([171, 254,   0,  49]),
#  'maxposf': '12:22:55.246, +15.49.16.000, I, 1.14639e+11Hz',
#  'mean': array([0.00095774]),
#  'medabsdevmed': array([0.00862151]),
#  'median': array([-0.00022368]),
#  'min': array([-0.09852946]),
#  'minpos': array([260, 252,   0,  26]),
#  'minposf': '12:22:52.163, +15.49.14.999, I, 1.14683e+11Hz',
#  'npts': array([11914560.]),
#  'q1': array([-0.008851]),
#  'q3': array([0.00839204]),
#  'quartile': array([0.01724304]),
#  'rms': array([0.02089794]),
#  'sigma': array([0.02087599]),
#  'sum': array([11411.03060609]),
#  'sumsq': array([5203.3746137]),
#  'trc': array([393, 431,   0,  69]),
#  'trcf': '12:22:47.554, +15.50.44.492, I, 1.146e+11Hz'}
# ```
#
# The 'flux' value in the result is the total integrated line flux in Jy km/s, where the 5 km/s velocity channels are taken into account.
#
# Similarly, the total line fluxes of the TP image (after multiplying the
# 7m+12m primary beam response), feathered image, and feathered image after the
# primary-beam correction are

# %%
#In CASA
if Path('M100_TP_CO_cube.regrid.subim.depb').is_dir():
    _s_depb = imstat(imagename='M100_TP_CO_cube.regrid.subim.depb')
    SUMMARY['imstat']['M100_TP_CO_cube.regrid.subim.depb'] = {'flux': [float(x) for x in _s_depb.get('flux', [])]}
if HAS_FEATHER_CUBE:
    _s_f = imstat(imagename='M100_Feather_CO.image')
    _s_fp = imstat(imagename='M100_Feather_CO.image.pbcor')
    SUMMARY['imstat']['M100_Feather_CO.image'] = {'flux': [float(x) for x in _s_f.get('flux', [])]}
    SUMMARY['imstat']['M100_Feather_CO.image.pbcor'] = {'flux': [float(x) for x in _s_fp.get('flux', [])]}

# %% [markdown]
# ```text
# CASA <166>: imstat('M100_TP_CO_cube.regrid.subim.depb')['flux']
# Out[166]: array([2832.03288452])
#
# CASA <167>: imstat('M100_Feather_CO.image')['flux']
# Out[167]: array([2832.03096689])
#
# CASA <168>: imstat('M100_Feather_CO.image.pbcor')['flux']
# Out[168]: array([3052.49500026])
# ```
#
# We see the following from these values:
# - The flux recovered by the 7m+12m observations is little less than half of the total flux (949/2803 = 0.34).
# - The feathering process preserves the flux of the TP data.
# - The flux of the primary-beam corrected feathered image is consistent with the values from the literature (2972 +/- 319 Jy km/s from the BIMA SONG; Helfer et al. 2003).
#
# ## Using sdintimaging: Alternative to Feather
#
# In this section a new CASA task called `sdintimaging` is introduced to merge the combine and feather steps with the same results as above. Interferometer data are gridded into an image cube (and corresponding PSF). The single dish image and PSF cubes are combined with the interferometer cubes in a feathering step. The joint image and PSF cubes then form inputs to any deconvolution algorithm. Model Images from the deconvolution algorithm are translated back to model image cubes prior to subtraction from both the single dish image cube as well as the interferometer data to form a a new pair of residual image cubes to be feathered in the next iteration. In the case of mosaic imaging, primary beam corrections are performed per channel of the image cube, followed by a multiplication by a common primary beam, prior to deconvolution. Therefore, for mosaic imaging, this task always implements conjbeams=True and normtype=’flatnoise’.
#
# Both the sdimage and sdpsf image cubes must contain per plane restoringbeams that represent the effective SD beam. Per-plane restoring beams may be added to an existing image cube using [ia.setrestoringbeam()](https://casadocs.readthedocs.io/en/latest/api/tt/casatools.image.html#casatools.image.image.setrestoringbeam).

# %%
# In CASA
# --- Copy restoring beams from one image to another ---

if RUN_SDINTIMAGING and ia is not None:
    ia.open('M100_TP_CO_cube.spw3.image.bl')
    ib = iatool()
    ib.open('M100_TP_CO_cube.spw3.image.bl')
    ib.setrestoringbeam(remove=True)
    for c in range(nchan):
        beam = ia.restoringbeam(channel=c)
        ib.setrestoringbeam(beam=beam, channel=c)
    ia.done()
    ib.done()

# %% [markdown]
# The sdintimaging task shares a significant number of parameters with the tclean task. Therefore, the same parameters from the Define Parameters section may be used here.

# %%
# In CASA
# Optional alternatives you tested for `width`:
# width = '114732899312.0Hz'
# width = '-1922516.74324Hz'

if RUN_SDINTIMAGING and sdintimaging is not None:
    sdintimaging(
        usedata='sdint',
        sdimage='M100_TP_CO_cube.spw3.image.bl',
        sdpsf='',
        sdgain=3.0,
        dishdia=12.0,
        vis=['M100_12m_CO.ms', 'M100_7m_CO.ms'],
        imagename='try_sdint_niter5k',
        imsize=imsize,
        cell=cell,
        phasecenter=phasecenter,
        stokes='I',
        specmode='cube',
        reffreq='',
        nchan=nchan,
        start=start,
        width=width,
        outframe=outframe,
        veltype='radio',
        restfreq=restfreq,
        interpolation='linear',
        perchanweightdensity=True,
        gridder='mosaic',
        mosweight=True,
        pblimit=0.2,
        deconvolver='hogbom',
        scales=[0, 5, 10, 15, 20],
        smallscalebias=0.0,
        pbcor=False,
        weighting='briggs',
        robust=robust,
        niter=5000,
        gain=0.1,
        threshold=0.0,
        nsigma=3.0,
        interactive=False,
        usemask='user',
        mask='',
        pbmask=0.3,
    )
elif sdintimaging is None:
    SUMMARY['task_gaps']['sdintimaging'] = 'sdintimaging is deferred to 1.1 (#2750)'

# %% [markdown]
# Below are the compared moment 0 maps between `sdintimaging` and with `feather`.
#
# <gallery perrow=2 widths=250px heights=200px>
# File:M100 Feather CO.image.mom0.pbcor 6.5.4.png | Moment 0 for TP+7m+12m data.
# File:M100 sdintimaging joint cube mom0.png | Moment 0 for joint data using sdintimaging.
# </gallery>
#
# Below are the compared moment 1 maps:
#
# <gallery perrow=2 widths=250px heights=200px>
# File:M100_Feather_CO.image.mom1_6.5.4.png | Moment 1 for TP+7m+12m data.
# File:M100 sdintimaging joint cube mom1.png | Moment 1 for joint data using sdintimaging.
# </gallery>
#
# ## References
#
# The following references are mentioned in this guide:
# - [ALMA Science Verification Data](https://almascience.nrao.edu/alma-data/science-verification) — source of the M100 Band 3 12 m, 7 m, and Total Power data used in this combination guide. :contentReference[oaicite:0]{index=0}
# - [How can I analyze ACA & TP data and combine with 12-m data?](https://help.almascience.org/kb/articles/how-can-i-analyze-aca-and-tp-data-and-combine-with-12-m-data) — ALMA Science Knowledgebase summary of the overall process of combining ACA, TP, and 12 m data. :contentReference[oaicite:1]{index=1}
#
# Some additional resources that may be helpful:
# - [Plunkett et al. (2023), Data Combination: Interferometry and Single-dish Imaging in Radio Astronomy](https://arxiv.org/abs/2303.02177) — overview of methods for combining single-dish and interferometric observations applicable to CASA workflows. :contentReference[oaicite:2]{index=2}
# - [Total Power Map to Visibilities (TP2VIS): Joint Deconvolution of ALMA 12 m, 7 m, and TP Data](https://arxiv.org/abs/1903.07611) — description of an alternative approach to joint deconvolution and data combination techniques. :contentReference[oaicite:3]{index=3}
# - [Image Combination — CASA Docs](https://casadocs.readthedocs.io/en/stable/notebooks/image_combination.html) — higher-level CASA docs on single-dish + interferometer image combination and joint reconstruction algorithms. :contentReference[oaicite:4]{index=4}
# - [Single Dish Calibration — CASA Docs](https://casadocs.readthedocs.io/en/v6.4.3/notebooks/single_dish_calibration.html) — background on single-dish data calibration/conversion important for preparing TP data before combination. :contentReference[oaicite:5]{index=5}
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)

# %%
(WORK_DIR / 'summary.json').write_text(json.dumps(SUMMARY, indent=2, default=str), encoding='utf-8')
