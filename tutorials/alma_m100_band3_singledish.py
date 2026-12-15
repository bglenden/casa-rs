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
"""M100 Band3 SingleDish 6.6.6 (CASA Guide oldid=42088)."""
# %% [markdown]
# # M100 Band3 SingleDish 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [M100 Band3 SingleDish 6.6.6](https://casaguides.nrao.edu/index.php?title=M100_Band3_SingleDish_6.6.6&oldid=42088) (revision `oldid=42088`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`) or convert to a notebook via `jupytext --to ipynb`.

# %%
from __future__ import annotations

import json
import math
import os
import shutil
from pathlib import Path

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE == "casa":
    from casaplotms import plotms  # type: ignore[import-not-found]
    from casatasks import applycal, flagdata, gencal, immoments, importasdm, listobs, plotbandpass, sdbaseline, sdcal, split, tsdimaging  # type: ignore[import-not-found]
    try:
        from casatasks import imcontsub, imstat  # type: ignore[import-not-found]
    except ImportError:
        imcontsub = None  # type: ignore[assignment]
        from casatasks import imstat  # type: ignore[import-not-found]
    from casatools import msmetadata  # type: ignore[import-not-found]
elif ENGINE == "native":
    from casars.tasks import applycal, flagdata, gencal, immoments, importasdm, imstat, listobs, plotbandpass, plotms, sdbaseline, sdcal, split, tsdimaging  # type: ignore[import-not-found]
    from casars.tools import msmetadata  # type: ignore[import-not-found]
    imcontsub = None
else:
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}")

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
DATA_ROOT = Path(
    os.environ.get("CASA_RS_TUTORIAL_DATA_DIR")
    or os.environ.get("CASA_RS_TUTORIAL_DATA_ROOT", str(WORK_DIR))
).resolve()
RUN_INTERACTIVE_PLOTS = os.environ.get("CASA_RS_TUTORIAL_PLOTS", "0") == "1"
RUN_AMPCAL = os.environ.get("CASA_RS_TUTORIAL_RUN_AMPCAL", "0") == "1"
WORK_DIR.mkdir(parents=True, exist_ok=True)
os.chdir(WORK_DIR)

SUMMARY: dict[str, object] = {
    "engine": ENGINE,
    "plotms_errors": {},
    "task_gaps": {},
    "listobs": {},
    "imstat": {},
}

JY_PER_K = {
    "uid___A002_X85c183_X36f": [41.52, 42.47, 43.58, 42.98],
    "uid___A002_X85c183_X60b": [41.52, 42.47, 43.58, 42.98],
    "uid___A002_X8602fa_X2ab": [41.38, 42.59, 42.08, 42.53],
    "uid___A002_X8602fa_X577": [41.38, 42.59, 42.08, 42.53],
    "uid___A002_X864236_X2d4": [40.88, 42.48, 41.47, 41.94],
    "uid___A002_X864236_X693": [40.88, 42.48, 41.47, 41.94],
    "uid___A002_X86fcfa_X664": [41.71, 42.88, 41.69, 42.18],
    "uid___A002_X86fcfa_X96c": [41.71, 42.88, 41.69, 42.18],
    "uid___A002_X86fcfa_Xd9": [41.71, 42.88, 41.69, 42.18],
}

ALL_ASDMS = list(JY_PER_K.keys())


def _stage_asdm_symlink(name: str) -> None:
    dst = WORK_DIR / name
    if dst.exists() or dst.is_symlink():
        return
    for base in (
        DATA_ROOT,
        DATA_ROOT / "M100_Band3_TP_UncalibratedData",
        DATA_ROOT.parent / "m100_band3" / "M100_Band3_TP_UncalibratedData",
    ):
        src = base / name
        if src.is_dir():
            dst.symlink_to(src)
            return
    raise FileNotFoundError(f"Required ASDM directory {name} not found under {WORK_DIR} or {DATA_ROOT}")


def _remove_products(names: list[str]) -> None:
    for name in names:
        p = WORK_DIR / name
        if p.is_symlink() or p.is_file():
            p.unlink()
        elif p.is_dir():
            shutil.rmtree(p)


def _save_plotms(plotfile: str, **kwargs: object) -> None:
    target = Path(plotfile)
    for existing in WORK_DIR.glob(f"{target.stem}*{target.suffix}"):
        existing.unlink(missing_ok=True)
    try:
        plotms(plotfile=plotfile, showgui=RUN_INTERACTIVE_PLOTS, overwrite=True, **kwargs)
    except Exception as exc:
        SUMMARY["plotms_errors"][plotfile] = f"{type(exc).__name__}: {exc}"
        return
    if not target.is_file():
        matches = sorted(WORK_DIR.glob(f"{target.stem}_*{target.suffix}"))
        if matches:
            shutil.copy2(matches[0], target)


def _discover_tp_spws(ms_path: str) -> tuple[list[int], list[int]]:
    md = msmetadata()
    md.open(ms_path)
    try:
        spw_ids = list(range(int(md.nspw())))
        tsys = [s for s in spw_ids if int(md.nchan(s)) == 128]
        sci = [s for s in spw_ids if int(md.nchan(s)) == 4080]
        tsys_sorted = sorted(tsys, key=lambda s: float(md.meanfreq(s)))
        sci_sorted = sorted(sci, key=lambda s: float(md.meanfreq(s)))
    finally:
        md.done()
    return tsys_sorted, sci_sorted


def _calibrate_tp_eb_to_bl(uid: str) -> bool:
    ms_name = f"{uid}.ms"
    cal_split = f"{ms_name}.cal.split"
    nlc_tbl = f"{ms_name}.nlc"
    bl_ms = f"{ms_name}.bl"
    _remove_products([ms_name, f"{ms_name}.flagversions", cal_split, nlc_tbl, bl_ms])
    try:
        importasdm(
            asdm=uid,
            vis=ms_name,
            asis="Antenna Station Receiver Source CalAtmosphere CalWVR",
            bdfflags=True,
        )
    except Exception as exc:
        SUMMARY["task_gaps"][f"importasdm_{uid}"] = f"{type(exc).__name__}: {exc}"
        return False
    tsys_spws, sci_spws = _discover_tp_spws(ms_name)
    edge_spec = ",".join(f"{s}:0~119;3960~4079" for s in sci_spws)
    flagdata(vis=ms_name, mode="manual", spw=edge_spec, action="apply", flagbackup=True)
    spw_map = {t: [s] for t, s in zip(tsys_spws, sci_spws, strict=True)}
    sci_str = ",".join(str(s) for s in sci_spws)
    try:
        sdcal(infile=ms_name, calmode="ps,tsys,apply", spwmap=spw_map, spw=sci_str)
    except Exception as exc:
        SUMMARY["task_gaps"][f"sdcal_{uid}"] = f"{type(exc).__name__}: {exc}"
        return False
    split(vis=ms_name, outputvis=cal_split, datacolumn="corrected", spw=sci_str)
    gencal(vis=cal_split, caltable=nlc_tbl, caltype="amp", spw="", parameter=[1.0 / math.sqrt(1.25)])
    applycal(vis=cal_split, gaintable=nlc_tbl)
    try:
        sdbaseline(
            infile=cal_split,
            datacolumn="corrected",
            spw="",
            blfunc="poly",
            order=1,
            outfile=bl_ms,
            overwrite=True,
        )
    except Exception as exc:
        SUMMARY["task_gaps"][f"sdbaseline_{uid}"] = f"{type(exc).__name__}: {exc}"
        return False
    return True


for _uid in ALL_ASDMS:
    _stage_asdm_symlink(_uid)
_remove_products(
    [
        "uid___A002_X85c183_X36f.ms",
        "uid___A002_X85c183_X36f.ms.flagversions",
        "uid___A002_X85c183_X36f.ms.listobs",
        "uid___A002_X85c183_X36f.ms.tsys",
        "uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime",
        "uid___A002_X85c183_X36f.ms.cal.split",
        "uid___A002_X85c183_X36f.ms.nlc",
        "uid___A002_X85c183_X36f.ms.bl",
        "uid___A002_X85c183_X36f.ms.jy",
        "M100_TP_CO_cube.spw3.image",
        "M100_TP_CO_cube.spw3.image.image",
        "M100_TP_CO_cube.spw3.image.weight",
        "M100_TP_CO_cube.spw3.image.bl",
        "M100_TP_CO_cube.spw3.image.integ",
        "M100.residualbaseline.image",
        "vis.png",
        "vis_bl.png",
    ]
)

# %% [markdown]
# ## Overview
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python; see the source CASA Guide for GUI visualization details.*
#
# **This guide assumes that you have downloaded the Total Power data in M100_Band3_TP_UncalibratedData.tgz as described in [M100_Band3#Obtaining_the_Data](https://casaguides.nrao.edu/index.php/M100_Band3#Obtaining_the_Data)**
#
# This portion of CASA Guide will cover the raw data reduction of the Total Power (TP) array observations of M100. The objective is to generate from the TP dataset, a position-position-velocity cube suitable for merging with 7m and 12m datasets.
#
# The data consist of "amplitude calibrator" datasets (containing observational data of the quasar 3C279) and "science" datasets containing data for the science target M100. To be clear - the observations of 3C279 and M100 both follow the same general process - i.e. they are themselves calibrated with frequent observations of *blank sky* - the so-called 'OFF', which is used to determine the System temperature as a function of frequency, and form a *referenced* bandpass, in units of Antenna Temperature (Ta*) [K].
#
# Ultimately the quasar data are compared with recent flux measurements (in Jy/beam), obtained from archived 12m data, to determine the scaling factor between Ta* and Jy/beam, and that scaling factor is then applied to the science data, to bootstrap to Jy/beam.
#
# The combination of the resultant image with the interferometric (12-m array and 7-m array) data is explained in a separate page: [M100_Band3_Combine](https://casaguides.nrao.edu/index.php/M100_Band3_Combine).
#
# ## Summary of Datasets
#
# The observations were made on the 1st, 5th, 7th, and 17th July 2014, using two or three 12-m antennas and the ACA correlator.
# The table below indicates the ID's of the Execution Blocks, their start and end times, and the antennas in the array.
# There are nine science datasets (i.e., two or three per day).
#
#  Science
#  uid___A002_X85c183_X36f      Observed from 2014-07-01T21:51:26.2 to 2014-07-01T22:40:28.4 (UTC)      DA61, PM03, PM04
#  uid___A002_X85c183_X60b      Observed from 2014-07-01T22:43:50.0 to 2014-07-01T23:32:39.6 (UTC)      DA61, PM03, PM04
#  uid___A002_X8602fa_X2ab      Observed from 2014-07-05T23:58:03.6 to 2014-07-06T00:46:52.0 (UTC)      PM02, PM03, PM04
#  uid___A002_X8602fa_X577      Observed from 2014-07-06T00:55:17.8 to 2014-07-06T01:44:07.3 (UTC)      PM02, PM03, PM04
#  uid___A002_X864236_X2d4      Observed from 2014-07-07T23:03:48.1 to 2014-07-07T23:53:47.9 (UTC)      PM03, PM04
#  uid___A002_X864236_X693      Observed from 2014-07-07T23:56:09.6 to 2014-07-08T00:46:07.1 (UTC)      PM03, PM04
#  uid___A002_X86fcfa_Xd9       Observed from 2014-07-17T20:55:15.5 to 2014-07-17T21:44:06.1 (UTC)      DV10, PM03, PM04
#  uid___A002_X86fcfa_X664      Observed from 2014-07-17T22:24:17.3 to 2014-07-17T23:13:08.0 (UTC)      DV10, PM03, PM04
#  uid___A002_X86fcfa_X96c      Observed from 2014-07-17T23:23:37.0 to 2014-07-18T00:12:25.3 (UTC)      DV10, PM03, PM04
#
# Similarly, the concomitant *Calibration* datasets (used to convert from Antenna temperature units into Jy/beam units, for combination), are:
#
#  Amplitude Calibrator
#  uid___A002_X85c183_X895      Observed from 2014-07-01T23:35:23.1 to 2014-07-02T00:07:54.6 (UTC)      DA61, PM03, PM04
#  uid___A002_X8602fa_Xc3       Observed from 2014-07-05T23:21:25.6 to 2014-07-05T23:53:41.0 (UTC)      PM02, PM03, PM04
#  uid___A002_X864236_Xe1       Observed from 2014-07-07T22:27:35.4 to 2014-07-07T23:01:05.7 (UTC)      PM03, PM04
#  uid___A002_X86fcfa_X3ae      Observed from 2014-07-17T21:48:30.0 to 2014-07-17T22:20:52.2 (UTC)      DV10, PM03, PM04
#
# ## Script Calibration
# The scripts listed below process all the single-dish science and calibrator data, using a few loops.
#
# 1. (optional) The calibrator (i.e. quasar) data are processed (see the section [#Imaging_the_Amplitude_Calibrator_and_Measure_the_Value_of_Jy/K](https://casaguides.nrao.edu/index.php/#Imaging_the_Amplitude_Calibrator_and_Measure_the_Value_of_Jy/K) below)
# 1. The science data are processed with - [M100_SD_target_cal_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/M100_SD_target_cal_6.6.6.py)
# 1. and the (calibrated) science data are imaged with  - [M100_SD_imaging_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/M100_SD_imaging_6.6.6.py)
#
# Executing each of these scripts in order, will be sufficient to calibrate and image the science data (although the calibrator processing script can be omitted, as the relevant parameters are actually already explicitly written into the script).
#
# They can be invoked from the command line using the execfile command.

# %%
# In CASA
# Individual calibration steps for the 9 science ASDMs are executed explicitly below.

# %% [markdown]
# ## Manual Calibration
#
# By way of description, and as a means to introduce and demonstrate some of the interactive and diagnostic, tools here we describe in more detail the steps taken by the scripts - although in this case we demonstrate the process for only **one** of the ASDM datasets.  In the *Imaging* section, we assume **all** the ASDMs are appropriately reduced either by the manual process, or by using the script.
#
# The entire process takes less than 30 minutes.
#
# There are three basic steps to the Calibration of the Science data:
# 1. Import, inspection and flagging
# 1. Calibration
# #* Sky and bandpass calibration (i.e. Tsys and frequency sampling function)
# #* Adjustment for Correlator non-linearity (this step is necessary only for data taken in ALMA Cycle 3 and earlier)
# #* Conversion to Jy/beam
# 1. Imaging
#
# ### Import "Analysis Utilities"
#
# The [Analysis_Utilities](https://casaguides.nrao.edu/index.php/Analysis_Utilities) package will be used most critically for the imaging processes. While it is not necessary for completing the calibration stages, it is used to check data quality, and should be loaded.
#
# Import the package from https://casaguides.nrao.edu/index.php/Analysis_Utilities, and apply the class therein.

# %%
# In CASA
try:
    import analysisUtils as aU  # type: ignore[import-not-found]
except ImportError:
    aU = None

# %% [markdown]
# ## Import, inspection and flagging
#
# ### Import
# The first thing to do is to convert the dataset into the CASA Measurement Set (MS) format. The raw data have been provided to you in the ASDM (ALMA Science Data Model),  which is the native format of the data produced by the observatory but cannot be processed by CASA. The conversion from ASDM to MS is done with the task `importasdm`.

# %%
# In CASA
HAS_X36F_MS = False
try:
    importasdm(
        asdm='uid___A002_X85c183_X36f',
        vis='uid___A002_X85c183_X36f.ms',
        asis='Antenna Station Receiver Source CalAtmosphere CalWVR',
        bdfflags=True,
    )
    HAS_X36F_MS = Path('uid___A002_X85c183_X36f.ms').is_dir()
except Exception as exc:
    SUMMARY['task_gaps']['importasdm'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# The converted dataset (with a suffix ".ms") is created and then flags embedded in the ASDM dataset (so-called "BDF flags") are transferred to MS using the bdfflags parameter.
#
# **Note:** The above code should be used for Cycle 3 data or later. Cycle 2 data and earlier should use:

# %%
# In CASA
# Cycle 2 legacy fallback (handled by bdfflags=True in modern CASA / casa-rs):
if os.environ.get('CASA_RS_TUTORIAL_RUN_BDFLAGS2MS') == '1' and ENGINE == 'casa':
    importasdm(
        asdm='uid___A002_X85c183_X36f',
        vis='uid___A002_X85c183_X36f.ms',
        asis='Antenna Station Receiver Source CalAtmosphere CalWVR',
        bdfflags=False,
        overwrite=True,
    )
    os.system(
        os.path.join(os.environ['CASAPATH'].split()[0], 'bin', 'bdflags2MS')
        + ' -f "COR DELA INT MIS SIG SYN TFB WVR ZER" '
        + 'uid___A002_X85c183_X36f uid___A002_X85c183_X36f.ms'
    )

# %% [markdown]
# ### Inspection - listobs
# After import, the usual first step is then to get some basic information about the data.
# We do this using the task `listobs`, which will output a detailed summary of each dataset supplied.

# %%
# In CASA
if HAS_X36F_MS:
    _lobs = listobs(
        vis='uid___A002_X85c183_X36f.ms',
        listfile='uid___A002_X85c183_X36f.ms.listobs',
        overwrite=True,
    )
    SUMMARY['listobs']['uid___A002_X85c183_X36f.ms'] = {
        'num_fields': int(_lobs.get('num_fields', 0)) if isinstance(_lobs, dict) else 0,
        'nscans': int(_lobs.get('nscans', 0)) if isinstance(_lobs, dict) else 0,
    }

# %% [markdown]
# The output will be written in a file named uid___A002_X85c183_X36f.ms.listobs which you can (and should) view at your leisure.
# `listobs` displays information about the targets, dates, frequencies, etc. Below is an excerpt from listobs for uid___A002_X85c183_X36f:
#
# ```text
# Fields: 2
#   ID   Code Name                RA               Decl           Epoch   SrcId      nRows
#   0    none J1215+1654          12:15:03.979140 +16.54.37.95680 J2000   0          14652
#   1    none M100                12:22:54.360000 +15.48.50.60000 J2000   1          61509
#
# Spectral Windows:  (25 unique spectral windows and 2 unique polarization setups)
#   SpwID  Name                           #Chans   Frame   Ch0(MHz)  ChanWid(kHz)  TotBW(kHz) CtrFreq(MHz) BBC Num  Corrs  
#   0      WVR#NOMINAL                         4   TOPO  184550.000   1500000.000   7500000.0 187550.0000        0  XX
#   1      ALMA_RB_03#BB_1#SW-01#FULL_RES    124   TOPO   91955.512    -15625.000   1937500.0  90994.5750        1  XX  YY
#   2      ALMA_RB_03#BB_1#SW-01#CH_AVG        1   TOPO   90978.950   1734375.000   1734375.0  90978.9500        1  XX  YY
#   3      ALMA_RB_03#BB_2#SW-01#FULL_RES    124   TOPO   93893.012    -15625.000   1937500.0  92932.0750        2  XX  YY
#   4      ALMA_RB_03#BB_2#SW-01#CH_AVG        1   TOPO   92924.262   1937500.000   1937500.0  92924.2625        2  XX  YY
#   5      ALMA_RB_03#BB_3#SW-01#FULL_RES    124   TOPO  102033.637     15625.000   1937500.0 102994.5750        3  XX  YY
#   6      ALMA_RB_03#BB_3#SW-01#CH_AVG        1   TOPO  102986.762   1937500.000   1937500.0 102986.7625        3  XX  YY
#   7      ALMA_RB_03#BB_4#SW-01#FULL_RES    124   TOPO  104033.637     15625.000   1937500.0 104994.5750        4  XX  YY
#   8      ALMA_RB_03#BB_4#SW-01#CH_AVG        1   TOPO  104986.762   1937500.000   1937500.0 104986.7625        4  XX  YY
#   9      ALMA_RB_03#BB_1#SW-01#FULL_RES    128   TOPO  101942.187    -15625.000   2000000.0 100950.0000        1  XX  YY
#   10     ALMA_RB_03#BB_1#SW-01#CH_AVG        1   TOPO  100926.562   1781250.000   1781250.0 100926.5625        1  XX  YY
#   11     ALMA_RB_03#BB_2#SW-01#FULL_RES    128   TOPO  103757.337    -15625.000   2000000.0 102765.1500        2  XX  YY
#   12     ALMA_RB_03#BB_2#SW-01#CH_AVG        1   TOPO  102741.712   1781250.000   1781250.0 102741.7125        2  XX  YY
#   13     ALMA_RB_03#BB_3#SW-01#FULL_RES    128   TOPO  111814.962     15625.000   2000000.0 112807.1500        3  XX  YY
#   14     ALMA_RB_03#BB_3#SW-01#CH_AVG        1   TOPO  112783.712   1781250.000   1781250.0 112783.7125        3  XX  YY
#   15     ALMA_RB_03#BB_4#SW-01#FULL_RES    128   TOPO  113689.962     15625.000   2000000.0 114682.1500        4  XX  YY
#   16     ALMA_RB_03#BB_4#SW-01#CH_AVG        1   TOPO  114658.712   1781250.000   1781250.0 114658.7125        4  XX  YY
#   17     ALMA_RB_03#BB_1#SW-01#FULL_RES   4080   TOPO  101945.850      -488.281   1992187.5 100950.0000        1  XX  YY
#   18     ALMA_RB_03#BB_1#SW-01#CH_AVG        1   TOPO  100949.756   1992187.500   1992187.5 100949.7559        1  XX  YY
#   19     ALMA_RB_03#BB_2#SW-01#FULL_RES   4080   TOPO  103761.000      -488.281   1992187.5 102765.1500        2  XX  YY
#   20     ALMA_RB_03#BB_2#SW-01#CH_AVG        1   TOPO  102764.906   1992187.500   1992187.5 102764.9059        2  XX  YY
#   21     ALMA_RB_03#BB_3#SW-01#FULL_RES   4080   TOPO  111811.300       488.281   1992187.5 112807.1500        3  XX  YY
#   22     ALMA_RB_03#BB_3#SW-01#CH_AVG        1   TOPO  112806.906   1992187.500   1992187.5 112806.9059        3  XX  YY
#   23     ALMA_RB_03#BB_4#SW-01#FULL_RES   4080   TOPO  113686.300       488.281   1992187.5 114682.1500        4  XX  YY
#   24     ALMA_RB_03#BB_4#SW-01#CH_AVG        1   TOPO  114681.906   1992187.500   1992187.5 114681.9059        4  XX  YY
#
# Sources: 48
#   ID   Name                SpwId RestFreq(MHz)  SysVel(km/s) 
#   0    J1215+1654          0     -              -            
#   0    J1215+1654          25    -              -            
#   0    J1215+1654          26    -              -            
#   0    J1215+1654          27    -              -            
#   0    J1215+1654          1     -              -            
#   0    J1215+1654          2     -              -            
#   0    J1215+1654          3     -              -            
#   0    J1215+1654          4     -              -            
#   0    J1215+1654          5     -              -            
#   0    J1215+1654          6     -              -            
#   0    J1215+1654          7     -              -            
#   0    J1215+1654          8     -              -            
#   0    J1215+1654          9     -              -            
#   0    J1215+1654          10    -              -            
#   0    J1215+1654          11    -              -            
#   0    J1215+1654          12    -              -            
#   0    J1215+1654          13    -              -            
#   0    J1215+1654          14    -              -            
#   0    J1215+1654          15    -              -            
#   0    J1215+1654          16    -              -            
#   0    J1215+1654          17    100950         0            
#   0    J1215+1654          18    100950         0            
#   0    J1215+1654          19    102794.1       0            
#   0    J1215+1654          20    102794.1       0            
#   0    J1215+1654          21    112794.1       0            
#   0    J1215+1654          22    112794.1       0            
#   0    J1215+1654          23    114669.1       0            
#   0    J1215+1654          24    114669.1       0            
#   1    M100                0     -              -            
#   1    M100                25    -              -            
#   1    M100                26    -              -            
#   1    M100                27    -              -            
#   1    M100                9     -              -            
#   1    M100                10    -              -            
#   1    M100                11    -              -            
#   1    M100                12    -              -            
#   1    M100                13    -              -            
#   1    M100                14    -              -            
#   1    M100                15    -              -            
#   1    M100                16    -              -            
#   1    M100                17    100950         0            
#   1    M100                18    100950         0            
#   1    M100                19    102794.1       0            
#   1    M100                20    102794.1       0            
#   1    M100                21    112794.1       0            
#   1    M100                22    112794.1       0            
#   1    M100                23    114669.1       0            
#   1    M100                24    114669.1       0    
#         
# Antennas: 3:
#   ID   Name  Station   Diam.    Long.         Lat.                Offset from array center (m)                ITRF Geocentric coordinates (m)        
#                                                                      East         North     Elevation               x               y               z
#   0    DA61  A075      12.0 m   -067.45.17.9  -22.53.21.4         -4.5609     -499.7012       23.0322  2225072.419944 -5440148.858968 -2481499.171703
#   1    PM03  T701      12.0 m   -067.45.18.8  -22.53.22.2        -29.1265     -522.7875       22.2052  2225045.995589 -5440149.141967 -2481520.118569
#   2    PM04  T703      12.0 m   -067.45.16.2  -22.53.23.9         42.8797     -575.6910       21.7763  2225104.700870 -5440102.471978 -2481568.689518
# ```
#
# From this output you can for example see the followings.
#
# - From "Data records" section (not shown here): The execution consists of 15 scans with various scan intents.
#   - Scans 1 and 2 are pointing and sideband gain ratio calibrations (done interferometrically), which need to be done prior to observing the target, on the quasar J1215+1654.
#   - Scans 3 and 4 are interferometric delay and system noise temperature (Tsys) measurements also on J1215+1654 (they are in principle unnecessary; just a hack to make things happen on the telescope control software).
#   - Scans 6, 7, 9, 10, 12, 13, and 15, whose scan intents contain "OBSERVE_TARGET", are for raster mapping of the target M100.  The associated spectral window (SPW) ID's are 0 and 17-24.
#   - Scans 5, 8, 11, and 14 with scan intents "CALIBRATE_ATMOSPHERE" are Tsys measurements for M100.  The SPW ID's for Tsys scans are 0 and 9-16.
# - From "Spectral Windows" section:
#   - SPW 0 contains the Water Vapor Radiometer (WVR) data, which are taken for all scans, but which are not used here.
#   - SPW's 1, 3, 5, and 7 are placed on standard continuum frequencies and are used for the pointing scan only.
#   - SPW's 9, 11, 13, and 15 cover the same frequency range as the science SPW's (see the next bullet) and are used to measure the Tsys used for calibration.  They have 128 spectral channels (15.6 MHz spacing) in 2000 MHz bandwidth.
#   - SPW's 17, 19, 21, and 23 cover the frequency ranges used for the actual science observations.  They have 4080 spectral channels (488 kHz spacing) in 1992 MHz bandwidth. Hereafter these SPW's are referred to as "science" SPW's.  The target line, CO J=1-0, is placed in SPW 23, the corresponding Tsys is taken from SPW 15.
#   - The remaining, even-number SPW's contain channel-averages of the actually used SPW's (e.g., SPW 24 corresponds to SPW 23 averaged into one channel).
# - From "Antennas" section: Three 12-m antennas (DA61, PM03, and PM04) were used for the observations.
#
# ### Inspection - scanpattern
# The scan pattern of the raster mapping can be visualized by issuing the following command (after import of Analysis Utils - see the top of this page for information).
# A plot will be shown in a window and also saved as a PNG file uid___A002_X85c183_X36f.ms.sampling.png.
#
# *[Guide figure: X36f.TPSampling-6.1.png](https://casaguides.nrao.edu/index.php/File%3AX36f.TPSampling-6.1.png)*

# %%
# In CASA
if HAS_X36F_MS and aU is not None:
    aU.getTPSampling(
        vis='uid___A002_X85c183_X36f.ms',
        showplot=RUN_INTERACTIVE_PLOTS,
        plotfile='uid___A002_X85c183_X36f.ms.sampling.png',
    )

# %% [markdown]
# ### Inspection - System Noise Temperature
# Let's start by checking the Tsys.
# We use the task `gencal` to extract the Tsys into a CASA calibration table. This table is only used for inspection of Tsys quality, and not in further processing.

# %%
# In CASA
HAS_X36F_TSYS = False
if HAS_X36F_MS:
    try:
        gencal(
            vis='uid___A002_X85c183_X36f.ms',
            caltable='uid___A002_X85c183_X36f.ms.tsys',
            caltype='tsys',
        )
        HAS_X36F_TSYS = Path('uid___A002_X85c183_X36f.ms.tsys').is_dir()
    except Exception as exc:
        SUMMARY['task_gaps']['gencal_tsys'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# The generated Tsys calibration table can be plotted using the task `plotbandpass`. The generated plots are saved in the directory
# uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime.
#
# *[Guide figure: X36f.Tsys.overlayTime-6.1.png](https://casaguides.nrao.edu/index.php/File%3AX36f.Tsys.overlayTime-6.1.png)*
#
# *[Guide figure: X36f.Tsys.overlayAntenna-6.1.png](https://casaguides.nrao.edu/index.php/File%3AX36f.Tsys.overlayAntenna-6.1.png)*

# %%
# In CASA
if HAS_X36F_TSYS:
    Path('uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime').mkdir(parents=True, exist_ok=True)
    try:
        plotbandpass(
            caltable='uid___A002_X85c183_X36f.ms.tsys',
            overlay='time',
            xaxis='freq',
            yaxis='amp',
            subplot=22,
            buildpdf=False,
            interactive=False,
            showatm=True,
            pwv='auto',
            chanrange='5~123',
            showfdm=True,
            field='',
            figfile=(
                'uid___A002_X85c183_X36f.ms.tsys.plots.overlayTime/'
                'uid___A002_X85c183_X36f.ms.tsys'
            ),
        )
    except Exception as exc:
        SUMMARY['plotms_errors']['plotbandpass_tsys'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# ### Flagging
#
# Although the "science" SPW's have 1992 MHz bandwidths with 4080 spectral channels, their edge channels can be very noisy because each intermediate frequency signal path (baseband) is equipped with a bandpass filter of ~1.8 GHz width. Note that this is not necessarily always the case, it is in general, safest to flag out the edge channels, unless a spectral line of interest falls very close to the edge of the SPW band-edge.
# We flag 120 channels on each side of the "science" SPW's.

# %%
# In CASA
if HAS_X36F_MS:
    flagdata(
        vis='uid___A002_X85c183_X36f.ms',
        mode='manual',
        spw=(
            '17:0~119;3960~4079,'
            '19:0~119;3960~4079,'
            '21:0~119;3960~4079,'
            '23:0~119;3960~4079'
        ),
        action='apply',
        flagbackup=True,
    )

# %% [markdown]
# ## Calibration - sky, bandpass, nonlinearity and baseline
#
# ### Tsys Calibration
# We calibrate the data into Antenna temperature in units of K, using the equation Ta* = Tsys*(ON-OFF)/OFF, where ON and OFF are the data on-source (i.e., during the raster scanning) and off-source (on a reference position where only background emission exists), respectively.
# The calibration is done by the task `sdcal` which requires matching of list of the "science" and Tsys spectral windows.
# Tsys observations will always have 128 channels over 2GHz bandwidth, and as described in `listobs`, we already know which spectral windows match the science spectral windows most closely, in frequency.
# for example, spectral window 9, with 128 channels matches well with spectral window 17, 11 with 19, 13 with 21 and 15 with 2. Thus, we form the Tsys and Science spectral window mapping input parameters, with the syntax:  {9:[17], 11:[19], 13:[21],15:[23]}
#
# ```text
#   9      ALMA_RB_03#BB_1#SW-01#FULL_RES    128   TOPO  101942.187    -15625.000   2000000.0 100950.0000        1  XX  YY
#   .
#   .
#   17     ALMA_RB_03#BB_1#SW-01#FULL_RES   4080   TOPO  101945.850      -488.281   1992187.5 100950.0000        1  XX  YY
# ```
#
# ```text
#   11     ALMA_RB_03#BB_2#SW-01#FULL_RES    128   TOPO  103757.337    -15625.000   2000000.0 102765.1500        2  XX  YY
#   .
#   .
#   19     ALMA_RB_03#BB_2#SW-01#FULL_RES   4080   TOPO  103761.000      -488.281   1992187.5 102765.1500        2  XX  YY
# ```
#
# ```text
#   13     ALMA_RB_03#BB_3#SW-01#FULL_RES    128   TOPO  111814.962     15625.000   2000000.0 112807.1500        3  XX  YY
#   .
#   .
#   21     ALMA_RB_03#BB_3#SW-01#FULL_RES   4080   TOPO  111811.300       488.281   1992187.5 112807.1500        3  XX  YY
# ```
#
# ```text
#   15     ALMA_RB_03#BB_4#SW-01#FULL_RES    128   TOPO  113689.962     15625.000   2000000.0 114682.1500        4  XX  YY
#   .
#   .
#   23     ALMA_RB_03#BB_4#SW-01#FULL_RES   4080   TOPO  113686.300       488.281   1992187.5 114682.1500        4  XX  YY
# ```
#
# And the Tsys calibration command is formed like the following:

# %%
# In CASA
HAS_X36F_SDCAL = False
if HAS_X36F_MS:
    try:
        sdcal(
            infile='uid___A002_X85c183_X36f.ms',
            calmode='ps,tsys,apply',
            spwmap={9: [17], 11: [19], 13: [21], 15: [23]},
            spw='17,19,21,23',
        )
        HAS_X36F_SDCAL = True
    except Exception as exc:
        SUMMARY['task_gaps']['sdcal'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# **Note:** in this step, the calibrations are applied in situ. That is: the calibrated data are written into the original data - however it is written in such a way that any *additional* calls to sdcal will not apply any further calibrations. We will examine the quality of the bandpass and Tsys calibration after the correction for non-linearity, next.
#
# [[File:Vis_Scan6_7_9_10_12_13_15-6.1.png|200px|thumb|right|<caption>Output of plotms, showing spectra in Ta* [K]</caption>]]
#
# The calibrated bandpasses, averaged over each scan, can be plotted with:

# %%
# In CASA
if HAS_X36F_SDCAL:
    _save_plotms(
        'vis.png',
        vis='uid___A002_X85c183_X36f.ms',
        xaxis='freq',
        yaxis='amp',
        ydatacolumn='corrected',
        field='M100',
        spw='23',
        scan='6,7,9,10,12,13,15',
        averagedata=True,
        avgtime='9999',
        gridcols=3,
        gridrows=3,
        iteraxis='scan',
        plotrange=[113.5, 116, -0.01, 0.08],
    )

# %% [markdown]
# **Note:** For *amplitude calibrator datasets*, (as opposed to science target maps) the calmode option for sdcal should be 'otfraster,tsys,apply' ('otfraster' instead of 'ps').
# 'otfraster' tells the task to use both ends of each raster row as "OFF" data (as opposed to a dedicated "OFF" sky measurement).
# This is because temporal fluctuation of atmospheric emission is the dominant source of noise in radio continuum observations, and hence the "OFF" needs to be as close as possible to the "ON" in time (and spatial location).
#
# ### Application of Non-Linearity Correction Factor
#
# In Cycle 1 and 2, single-dish data taken with the ACA correlator suffer from non-linearity which originates in the digital signal processing.
# Its impact was thoroughly studied both experimentally and theoretically, and it was concluded that multiplication by a correction factor of 1.25 yields an amplitude accuracy of +/-5%.
#
# To preserve the data history, we use here the tasks `split` to split out the science *corrected* data columns - note that from here on, the spectral windows are **renumbered: [0,1,2,3]**. We then generate a calibration table, using a defined function *to_amp_factor*, with `gencal`. Finally, we apply the calibration with `applycal`.
# We apply the correction here using tasks gencal and applycal - this is different to the methods used in the past, and are available now because of the migration to MS-only format of Single-dish CASA.
#
# **Note:** The ACA online software has been equipped with this correction for data from cycle 3 and later (it should be applied for data from cycle 2 and earlier).
#
# Also note that we need to import the math module in order to use the sqrt command in Python 3.

# %%
# In CASA
def to_amp_factor(x):
    """Convert to amplitude correction factor."""
    return 1.0 / math.sqrt(x)


HAS_X36F_NLC = False
if HAS_X36F_SDCAL:
    split(
        vis='uid___A002_X85c183_X36f.ms',
        outputvis='uid___A002_X85c183_X36f.ms.cal.split',
        datacolumn='corrected',
        spw='17,19,21,23',
    )

    gencal(
        vis='uid___A002_X85c183_X36f.ms.cal.split',
        caltable='uid___A002_X85c183_X36f.ms.nlc',
        caltype='amp',
        spw='',
        parameter=[to_amp_factor(1.25)],
    )

    applycal(
        vis='uid___A002_X85c183_X36f.ms.cal.split',
        gaintable='uid___A002_X85c183_X36f.ms.nlc',
    )
    HAS_X36F_NLC = Path('uid___A002_X85c183_X36f.ms.cal.split').is_dir()

# %% [markdown]
# **Note:** the Python command *lambda* simply defines a function. Thus the line above : *to_amp_factor = lambda x: 1. / math.sqrt(x)* defines a function where the call: *to_amp_factor(4)* will return: *0.5*
#
# ### Baseline Subtraction (only for Science Datasets)
#
# **Note:** this step is appropriate for spectral line observations (science datasets) but *should not be done for the continuum observations (amplitude calibrator datasets) -- it would eliminate the continuum emission!*
# **Note:** this step is optional and need not be completed to produce an image - however it is recommended for the majority of cases (esp. where the bandpass is affected by low-order modulations, and where the line-emission does not completely dominate the bandpass.)
#
# We will subtract low-order spectral baselines using the task `sdbaseline`. Typically these manifest from structure in the distribution of water in the atmosphere: the ON and OFF positions are slightly different, and the difference manifests as - typically - a low frequency variation in the spectra. The situation is exacerbated for observations closer to water lines and also for higher frequencies.

# %%
# In CASA
HAS_X36F_BL = False
if HAS_X36F_NLC:
    try:
        sdbaseline(
            infile='uid___A002_X85c183_X36f.ms.cal.split',
            datacolumn='corrected',
            spw='',
            blfunc='poly',
            order=1,
            outfile='uid___A002_X85c183_X36f.ms.bl',
            overwrite=True,
        )
        HAS_X36F_BL = Path('uid___A002_X85c183_X36f.ms.bl').is_dir()
    except Exception as exc:
        SUMMARY['task_gaps']['sdbaseline'] = f'{type(exc).__name__}: {exc}'

# %% [markdown]
# [[File: vis_bl_Scan6_7_9_10_12_13_15-6.1.png |200px|thumb|right|<caption>Output of plotms, showing result of baseline step, units in Ta* [K]</caption>]]
#
# The spectra can be checked using `plotms`, which we have already used in a previous step.

# %%
# In CASA
if HAS_X36F_BL:
    _save_plotms(
        'vis_bl.png',
        vis='uid___A002_X85c183_X36f.ms.bl',
        xaxis='freq',
        yaxis='amp',
        ydatacolumn='corrected',
        field='M100',
        spw='3',
        scan='6,7,9,10,12,13,15',
        averagedata=True,
        avgtime='9999',
        gridcols=3,
        gridrows=3,
        iteraxis='scan',
        plotrange=[113.5, 116, -0.01, 0.08],
    )

# Repeat import, Tsys/sky cal, NLC, and baseline subtraction for the other 8 science ASDMs
CAL_OK_UIDS = ['uid___A002_X85c183_X36f'] if HAS_X36F_BL else []
if HAS_X36F_BL:
    for _uid in ALL_ASDMS[1:]:
        if _calibrate_tp_eb_to_bl(_uid):
            CAL_OK_UIDS.append(_uid)

# %% [markdown]
# We do not concatenate separate Execution Blocks, because we need to determine and apply day-by-day Jy/K conversion factor.
#
# At this point in the guide, we have finished the calibration for ASDM uid___A002_X85c183_X36f (except for the calculation of the Jy/K conversion factors). In order to finish the calibration for the entire M100 dataset, the above steps should be repeated with each of the ADSMs shown in [Summary of Datasets](https://casaguides.nrao.edu/index.php?title=M100_Band3_SingleDish_6.6.1#Summary_of_Datasets). Once each ASDM has been calibrated, the user can move on to the flagging, Jy/K conversion, and imaging processes below. Please recall the script in the above section [Script_Calibration](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish_6.6.1#Script_Calibration) can be used to calibrated the whole list.
#
# Note that one of the antennas, PM02, had a problem in the first baseband (SPW 17) on 2014-07-05, and its impact may not be specific to this one SPW (e.g., it may have resulted in poor pointing calibration).
# Therefore the PM02 data should be flagged from the affected datasets: uid___A002_X8602fa_X2ab (science), and uid___A002_X8602fa_X577 (science). The calibrator set uid___A002_X8602fa_Xc3 will also be affected, and will be flagged out in the subsequent processing of the calibrators. The script in the above section [Script_Calibration](https://casaguides.nrao.edu/index.php/M100_Band3_SingleDish_6.6.1#Script_Calibration) includes this step.

# %%
# In CASA
if 'uid___A002_X8602fa_X2ab' in CAL_OK_UIDS:
    flagdata(vis='uid___A002_X8602fa_X2ab.ms.bl', antenna='PM02&&&')

if 'uid___A002_X8602fa_X577' in CAL_OK_UIDS:
    flagdata(vis='uid___A002_X8602fa_X577.ms.bl', antenna='PM02&&&')

# %% [markdown]
# ### Convert science data  from Kelvin to Jansky
#
# At this stage the data have been calibrated into units of antenna temperature, in Kelvins.
#
# It now remains to convert the science data into Jy/beam units - the *Jy per K* factors. This is important for combination of the data, with 7m and 12m sets. Later in this guide we show how to determine the correct factors from the calibrator datasets,  for conversion (the process is essentially identical to processing the science datasets, with the exception that the baseline step is omitted from the calibration dataset processing). However to determine the factors, the calibration data must also be imaged and then interrogated to determine the appropriate values.
#
# Applying the calibration factors to the science data is the last step in the script [M100_SD_target_cal_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/M100_SD_target_cal_6.6.6.py) .
#
# We continue to use only one ASDM as an example;  uid___A002_X85c183_X36f. The script should be consulted for treatment of all the M100 Single-dish ASDMs (and the correct application of the Jy per K factors). Again, we apply the factors by making use of the  `gencal` and `applycal` tasks. Also as before, we make use of the python function defined earlier: *to_amp_factor*

# %%
# In CASA
factors = [41.52, 42.47, 43.58, 42.98]

if 'uid___A002_X85c183_X36f' in CAL_OK_UIDS:
    gencal(
        vis='uid___A002_X85c183_X36f.ms.bl',
        caltable='uid___A002_X85c183_X36f.ms.jy',
        caltype='amp',
        spw='0,1,2,3',
        parameter=[to_amp_factor(v) for v in factors],
    )

    applycal(
        vis='uid___A002_X85c183_X36f.ms.bl',
        gaintable='uid___A002_X85c183_X36f.ms.jy',
    )

for _uid in CAL_OK_UIDS:
    if _uid == 'uid___A002_X85c183_X36f':
        continue
    _jy_tbl = f'{_uid}.ms.jy'
    _remove_products([_jy_tbl])
    gencal(
        vis=f'{_uid}.ms.bl',
        caltable=_jy_tbl,
        caltype='amp',
        spw='0,1,2,3',
        parameter=[to_amp_factor(v) for v in JY_PER_K[_uid]],
    )
    applycal(vis=f'{_uid}.ms.bl', gaintable=_jy_tbl)

# %% [markdown]
# ## Image the Science Target
#
# The final stage is to image the science data. This step is done by the script [M100_SD_imaging_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/M100_SD_imaging_6.6.6.py) which is invoked with *execfile('M100_SD_imaging_6.6.6.py')* in CASA.
# This step uses a number of helper utilities to automatically determine the properties of the image data - the analysis Utilities library must be loaded (see the text above).
#
# ### Determining grid parameters, gridding and obtaining grid metadata
# Define the list of the calibrated science datasets, which the CASA task `tsdimaging` accepts. Note that this step is the same for science and calibrator data.
# This section is a little more python-heavy than the calibration step.
#
# In this section, we will simply process all the calibrated science data. The calibrator data should never be combined. There is no need to *concatenate* the calibrated data, as the imaging task can explicitly accept multiple datasets as input.

# %%
# In CASA
asdmlist = [
    'uid___A002_X85c183_X36f',
    'uid___A002_X85c183_X60b',
    'uid___A002_X8602fa_X2ab',
    'uid___A002_X8602fa_X577',
    'uid___A002_X864236_X2d4',
    'uid___A002_X864236_X693',
    'uid___A002_X86fcfa_X664',
    'uid___A002_X86fcfa_X96c',
    'uid___A002_X86fcfa_Xd9',
]

vislist = [f'{x}.ms.bl' for x in asdmlist]

# %% [markdown]
# We first have to define and obtain some basic parameters. As all the ASDMs are ostensibly of the same kinds of observations, we refer to the first science ASDM to determine the basic properties of the resulting data cube. The cube size, pixel size, theoretical beam size, central frequency and other basic parameters are extracted using some CASA-functions and the Analysis Utils library (see the top of this page for information on Analysis Utils).

# %%
# In CASA
spw = 3
imagename = f'M100_TP_CO_cube.spw{spw}.image'
blimagename = f'{imagename}.bl'
integimagename = f'{imagename}.integ'

fwhmfactor = 1.13
diameter = 12

HAS_ALL_BL = len(CAL_OK_UIDS) == len(asdmlist)
if HAS_ALL_BL:
    _md = msmetadata()
    _md.open(f'{asdmlist[0]}.ms.bl')
    freq = float(_md.meanfreq(spw))
    _md.done()
    print(f'SPW {spw}: {freq * 1e-9:.3f} GHz')
    if aU is not None:
        _x_s, _y_s, maxsize = aU.getTPSampling(vis='uid___A002_X85c183_X36f.ms', showplot=False)
        theorybeam = aU.primaryBeamArcsec(frequency=freq * 1e-9, fwhmfactor=fwhmfactor, diameter=diameter)
    else:
        maxsize = 253.0
        theorybeam = fwhmfactor * (299792458.0 / freq) / float(diameter) * (180.0 / math.pi) * 3600.0
    cell = theorybeam / 9.0
    imsize = int(round(maxsize / cell) * 2)

# %% [markdown]
# And now we learn the central frequency of spectral window 3, is 114.682 GHz.
# Our cube will have a total length of 253.0 arcsec (**maxsize**), and with a cell side of 5.64 arcsec (**cell**) -which samples the theoretical beam (*theory beam*) with 9x9 pixels, we will need 90 pixels along the image side (**imsize**).
#
# **Note:** The Jy/K value depends on the parameters of gridding convolution (i.e., "gridfunction", "cell", and function-specific parameters ["convsupport" for gridfunction='SF']).  That is, the same gridding parameters should be used for both amplitude calibrator and science images -- otherwise the calibration into Jy unit becomes invalid. Please refer to the CASA cookbook for information on the gridding kernels.
#
# Now the data are imaged.
# The velocity channel maps of the CO J=1-0 line (restfreq='115.271201800GHz') are created as a data cube which covers the velocity range of 1400-1700 km/s at a spacing of 5 km/s (start='1400km/s', width='5km/s', nchan=70).

# %%
# In CASA
HAS_TP_IMAGE = False
if HAS_ALL_BL:
    try:
        tsdimaging(
            infiles=vislist,
            field='M100',
            spw=str(spw),
            nchan=70,
            mode='velocity',
            start='1400km/s',
            width='5km/s',
            veltype='radio',
            outframe='lsrk',
            restfreq='115.271204GHz',
            gridfunction='SF',
            convsupport=6,
            stokes='I',
            phasecenter='J2000 12h22m54.9 +15d49m15',
            imsize=imsize,
            cell=f'{cell}arcsec',
            brightnessunit='Jy/beam',
            overwrite=True,
            outfile=imagename,
        )
        HAS_TP_IMAGE = Path(imagename).is_dir() or Path(f'{imagename}.image').is_dir()
    except Exception as exc:
        SUMMARY['task_gaps']['tsdimaging'] = f'{type(exc).__name__}: {exc}'
tp_image = imagename if Path(imagename).is_dir() else (f'{imagename}.image' if Path(f'{imagename}.image').is_dir() else '')

# %% [markdown]
# Now you can browse the data cube, M100_TP_CO_cube.spw3.image, using [CARTA](https://cartavis.org).
#
# ```bash
# # In Terminal outside CASA
# carta --no_browser
# ```
#
# ### Subtract a Residual Background from the Image
#
# If you plot the line profile using the viewer, you may notice that the background (i.e., line-free channels) level is slightly negative.
# To correct this, spectral baselines are subtracted from the image using the task `imcontsub`.

# %%
# In CASA
if HAS_TP_IMAGE and imcontsub is not None:
    imcontsub(
        imagename=tp_image,
        linefile=blimagename,
        contfile='M100.residualbaseline.image',
        fitorder=1,
        chans='0~7;62~69',
    )
    _remove_products(['M100.residualbaseline.image'])
elif HAS_TP_IMAGE and imcontsub is None:
    SUMMARY['task_gaps']['imcontsub'] = 'imcontsub is deferred to 1.1 (#2699)'

# %% [markdown]
# This task has two outputs - the baselined data is returned in the same input file (*image name - M100_TP_CO_cube.spw3.image.bl*), while the subtracted component is returned in ''M100.residual baseline.image"". We have no further need for the subtracted component, and it can be discarded.
#
# ## Basic Analysis - Moments
#
# Make a 0th moment (integrated intensity) map using the task `immoments` and browse it using CARTA
#
# *[Guide figure: M100 TP CO cube.spw3.image.integ.png](https://casaguides.nrao.edu/index.php/File%3AM100%20TP%20CO%20cube.spw3.image.integ.png)*

# %%
# In CASA
if Path(blimagename).is_dir():
    immoments(
        imagename=blimagename,
        moments=[0],
        axis='spectral',
        chans='8~61',
        outfile=integimagename,
    )

# %% [markdown]
# [You can also use CARTA to make moment maps.](https://carta.readthedocs.io/en/4.1/analysis_tools.html#moment-map-generator)
#
# ## Imaging the Amplitude Calibrator and Measure the Value of Jy/K
#
# Determination of the Jy/K conversion factor is achieved by imaging a source whose continuum flux is known and measuring the observed brightness temperature. One observation of this source - the amplitude calibrator - was made per day, giving a total of four datasets (see top).
#
# The true size of the beam (point spread function), on which the Jy/K value depends, in a map is determined by several ingredients.
# - The intrinsic beam size is determined by the antenna diameter and optics (and of course wavelength).  Here we assume the intrinsic beam size of 1.13*lambda/D, where D=12 [m] is the diameter of the antennas, and the factor 1.13 is derived from the optics design of the ALMA 12-m antennas.
# - The effective beam size is broadened by the following causes:
#   - The scanning pattern used to observe the map (i.e., sample spacing in both directions).
#   - The method used to grid the individual spectra into a map/cube.
# The Analysis Utilities provides several tools to get estimates of these.
#
# It is not necessary, but If you wish to try this out for yourself, you will first need to download the raw amplitude calibrator data file M100_Band3_TP_ampcal_UncalibratedData.tgz. How to obtain the data is described at [M100_Band3#Obtaining the Data](https://casaguides.nrao.edu/index.php/M100_Band3#Obtaining_the_Data). Once you have unpacked the data you will have a directory called M100_Band3_TP_ampcal_UncalibratedData. In this directory, execute the scripts for individual datasets:
#
# *[A002_X85c183_X895.ms.scriptForSDAmpCal_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/A002_X85c183_X895.ms.scriptForSDAmpCal_6.6.6.py)
# *[A002_X8602fa_Xc3.ms.scriptForSDAmpCal_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/A002_X8602fa_Xc3.ms.scriptForSDAmpCal_6.6.6.py)
# *[A002_X864236_Xe1.ms.scriptForSDAmpCal_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/A002_X864236_Xe1.ms.scriptForSDAmpCal_6.6.6.py)
# *[A002_X86fcfa_X3ae.ms.scriptForSDAmpCal_6.6.6.py](https://github.com/CasaGuides/M100/blob/main/A002_X86fcfa_X3ae.ms.scriptForSDAmpCal_6.6.6.py)
#
# to calibrate, image and derive Jy/K factors of all four calibrator datasets. The general approach is almost identical to that of calibrating the science target data, with the exception of the baselining step.  Then, Jy/K values are derived from the peak of temperature in images and stored in text files (with the suffix, '.jyperk.txt').

# %%
# In CASA
if RUN_AMPCAL and aU is not None and Path('A002_X85c183_X895.ms.scriptForSDAmpCal_6.6.6.py').is_file():
    es = aU.stuffForScienceDataReduction()
    exec(Path('A002_X85c183_X895.ms.scriptForSDAmpCal_6.6.6.py').read_text(encoding='utf-8'))

# %% [markdown]
# The Calibration Jy/K values are determined as follows.  Note that the values for individual antennas are averaged for each day, each SPW, because the antennas used for the Science observations were not necessarily available for the corresponding amplitude calibrator observations.
#
#  Date        Amp_Cal_Dataset           SPW17   SPW19   SPW21   SPW23
#  2014-07-01   uid___A002_X85c183_X895   41.52   42.47   43.58   42.98
#  2014-07-05   uid___A002_X8602fa_Xc3    41.38   42.59   42.08   42.53
#  2014-07-07   uid___A002_X864236_Xe1    40.88   42.48   41.47   41.94
#  2014-07-17   uid___A002_X86fcfa_X3ae   41.71   42.88   41.69   42.18
#
# ## References
#
# The following references are mentioned in this guide:
# - [Single Dish Calibration — CASAdocs](https://casadocs.readthedocs.io/en/v6.4.3/notebooks/single_dish_calibration.html) — background and motivation for calibrating ALMA single-dish (Total Power) data, including unit conversion and sky calibration. :contentReference[oaicite:0]{index=0}
# - [How can I analyze ACA & TP data and combine with 12-m data?](https://help.almascience.org/kb/articles/how-can-i-analyze-aca-and-tp-data-and-combine-with-12-m-data) — ALMA Science Knowledgebase overview of processing and combining ACA and TP data with 12 m interferometric data. :contentReference[oaicite:1]{index=1}
#
# Some additional resources that may be helpful:
# - [ALMA Science Verification Data](https://almascience.nrao.edu/alma-data/science-verification) — official source for the M100 Band 3 SV data used in this guide (including ACA & TP), with context on the science verification project. :contentReference[oaicite:2]{index=2}
# - [Plunkett et al. (2023), Data Combination: Interferometry and Single-dish Imaging in Radio Astronomy](https://arxiv.org/abs/2303.02177) — overview of methods for combining single-dish and interferometer data with CASA. :contentReference[oaicite:3]{index=3}
# - [Combination of single dish and interferometer data (Teuben 2018)](https://zenodo.org/records/1204986) — tutorial/review on single-dish + interferometer data combination techniques, compared across packages. :contentReference[oaicite:4]{index=4}
# - [CASA, the Common Astronomy Software Applications for Radio Astronomy](https://arxiv.org/abs/2210.02276) — high-level overview paper on CASA covering single-dish and interferometric data handling. :contentReference[oaicite:5]{index=5}
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
#
# ## Combination with 12m and 7m Array Data
#
# If you wish to learn how to combine the Total Power data with interferometric 12m and 7m data, see the guide for Data Combination [M100_Band3_Combine](https://casaguides.nrao.edu/index.php/M100_Band3_Combine)
# </div>


# %%
for _im in ('M100_TP_CO_cube.spw3.image', 'M100_TP_CO_cube.spw3.image.image', 'M100_TP_CO_cube.spw3.image.bl', 'M100_TP_CO_cube.spw3.image.integ'):
    if Path(_im).is_dir():
        _st = imstat(imagename=_im)
        SUMMARY['imstat'][_im] = {
            'max': [float(x) for x in _st.get('max', [])],
            'min': [float(x) for x in _st.get('min', [])],
            'flux': [float(x) for x in _st.get('flux', [])],
            'rms': [float(x) for x in _st.get('rms', [])],
        }
(WORK_DIR / 'summary.json').write_text(json.dumps(SUMMARY, indent=2, default=str), encoding='utf-8')
