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
"""VLA Radio galaxy 3C 129: P-band continuum tutorial-CASA6.7.2 (CASA Guide oldid=41952)."""



# %% [markdown]
# # VLA Radio galaxy 3C 129: P-band continuum tutorial-CASA6.7.2
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [VLA Radio galaxy 3C 129: P-band continuum tutorial-CASA6.7.2](https://casaguides.nrao.edu/index.php?title=VLA_Radio_galaxy_3C_129%3A_P-band_continuum_tutorial-CASA6.7.2&oldid=41952) (revision `oldid=41952`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`) or convert to a notebook via `jupytext --to ipynb`.

# %%
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE == "casa":
    from casaplotms import plotms  # type: ignore[import-not-found]
    from casatasks import (  # type: ignore[import-not-found]
        applycal,
        bandpass,
        clearcal,
        flagdata,
        gaincal,
        gencal,
        hanningsmooth,
        importasdm,
        listobs,
        setjy,
        smoothcal,
        split,
        statwt,
        tclean,
    )
    from casatasks.private import tec_maps  # type: ignore[import-not-found]

    try:
        from casatasks import plotants  # type: ignore[import-not-found]
    except ImportError:
        plotants = None  # type: ignore[assignment]
elif ENGINE == "native":
    from casars.tasks import (  # type: ignore[import-not-found]
        applycal,
        bandpass,
        clearcal,
        flagdata,
        gaincal,
        gencal,
        hanningsmooth,
        importasdm,
        listobs,
        plotms,
        setjy,
        smoothcal,
        split,
        statwt,
        tclean,
    )

    from casars.tasks.private import tec_maps  # type: ignore[import-not-found]
    from casars.tools import table as table_tool  # type: ignore[import-not-found]
    plotants = None
else:
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}")

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
DATA_ROOT = Path(
    os.environ.get("CASA_RS_TUTORIAL_DATA_DIR")
    or os.environ.get("CASA_RS_TUTORIAL_DATA_ROOT", str(WORK_DIR))
).resolve()
RUN_INTERACTIVE_PLOTS = os.environ.get("CASA_RS_TUTORIAL_PLOTS", "0") == "1"
WORK_DIR.mkdir(parents=True, exist_ok=True)
os.chdir(WORK_DIR)

SUMMARY: dict[str, Any] = {
    "engine": ENGINE,
    "listobs": {},
    "plotms_errors": {},
    "task_gaps": {},
    "deferred": {},
}

ASDM_NAME = "imag-test-copy.57080.956837025464"
IONEX_NAME = "igsg0580.15i"


def _stage_inputs() -> None:
    for name, is_dir in ((ASDM_NAME, True), (IONEX_NAME, False)):
        dst = WORK_DIR / name
        # Direct notebook execution may use the original ASDM and IONEX file.
        if (is_dir and dst.is_dir()) or (not is_dir and dst.is_file()):
            continue
        if dst.exists() or dst.is_symlink():
            raise FileExistsError(f"Unexpected input at {dst}")
        found = None
        for base in (DATA_ROOT, DATA_ROOT / "vla_3c129_pband_continuum", DATA_ROOT.parent):
            cand = base / name
            if cand.exists():
                found = cand
                break
        if found is None:
            raise FileNotFoundError(f"Required input {name} not found under {WORK_DIR} or {DATA_ROOT}")
        if is_dir:
            os.symlink(found, dst)
        else:
            shutil.copy2(found, dst)


def _remove_products(names: list[str]) -> None:
    for name in names:
        p = WORK_DIR / name
        if p.is_symlink() or p.is_file():
            p.unlink()
        elif p.is_dir():
            shutil.rmtree(p)


def _save_plotms(plotfile: str, **kwargs: Any) -> None:
    target = Path(plotfile)
    target.unlink(missing_ok=True)
    # Iterated exports can add a page suffix. A different figure may share
    # this prefix, so only consider pages written by the current call.
    pattern = f"{target.stem}_*{target.suffix}"
    previous = {p: p.stat().st_mtime_ns for p in WORK_DIR.glob(pattern) if p.is_file()}
    try:
        plotms(plotfile=plotfile, showgui=RUN_INTERACTIVE_PLOTS, overwrite=True, **kwargs)
    except Exception as exc:
        SUMMARY["plotms_errors"][plotfile] = f"{type(exc).__name__}: {exc}"
        return
    if not target.is_file() and kwargs.get("iteraxis"):
        matches = sorted(
            p for p in WORK_DIR.glob(pattern) if p.is_file() and p.stat().st_mtime_ns != previous.get(p)
        )
        if matches:
            shutil.copy2(matches[0], target)
    if not target.is_file():
        SUMMARY["plotms_errors"][plotfile] = "PlotMS did not write the requested figure"


def _existing_tables(tables: list[str]) -> list[str]:
    return [t for t in tables if (WORK_DIR / t).exists()]


def _existing_tables_and_aux(tables: list[str], aux: list[str]) -> tuple[list[str], list[str]]:
    pairs = [(t, a) for t, a in zip(tables, aux, strict=True) if (WORK_DIR / t).exists()]
    return [t for t, _ in pairs], [a for _, a in pairs]


def _record_or_raise(name: str, exc: Exception) -> None:
    if ENGINE == "casa":
        raise exc
    SUMMARY["task_gaps"][name] = f"{type(exc).__name__}: {exc}"


summary_1: dict[str, Any] = {}
summary_2: dict[str, Any] = {}
summary_3: dict[str, Any] = {}

_stage_inputs()
_remove_products(
    [
        "3C129.ms",
        "3C129.ms.flagversions",
        "3C129_pband.ms",
        "3C129_pband.ms.flagversions",
        "3C129_pband_target.ms",
        "3C129_pband_target.ms.flagversions",
        "importflags.txt",
        "3C129.listobs",
        "3C129_pband_plotants.png",
        "3C129_pband.antpos",
        "3C129_pband.tecim",
        "3C129_pband.rq",
        "3C129_pband.ms.IGS_TEC.im",
        "3C129_pband.ms.IGS_RMS_TEC.im",
        "3C129_pband.ms.IGS_TEC_at_site.png",
        "3C129_pband.G0",
        "3C129_pband.K0",
        "3C129_pband.B0",
        "3C129_pband.K1",
        "3C129_pband.B1",
        "3C129_pband.G1",
        "3C129_pband.Gs1",
        "3C129_pband_target.ScG0",
        "3C129_pband_target.ScB0",
    ]
    + [
        f"{p}.{s}"
        for p in ("3C129_initial_clean", "3C129_clean_sc0")
        for s in (
            "image.tt0",
            "image.tt1",
            "alpha",
            "alpha.error",
            "model.tt0",
            "model.tt1",
            "residual.tt0",
            "residual.tt1",
            "psf.tt0",
            "psf.tt1",
            "psf.tt2",
            "pb.tt0",
            "sumwt.tt0",
            "sumwt.tt1",
            "sumwt.tt2",
            "weight.tt0",
            "weight.tt1",
            "weight.tt2",
            "mask",
        )
    ]
)

# %% [markdown]
# **This CASA Guide is for Version 6.7.2 of CASA.**<p></p>
# ** Note: This guide may take up to 2 days to complete **<p></p>
# If you are using a later version of CASA and this is the most recent available guide, then you should be able to use most, if not all, of this casaguide, as we try to limit script breaking changes in CASA development.
#
# ## Overview
#
# This webpage provides a basic description on how to use CASA to reduce data from the upper part of the new VLA low-band system, also known as P-band, covering 200-500 MHz (the default setup and recommended usable band is 224-480 MHz). The goal is to make a wide-field continuum stokes I image of a typical blank field using the full effective bandwidth. The dataset that will be downloaded in this guide has a size of 26.46 GB and will require a total of ~140 GB of disk space if all generated files are kept.
#
# *Note: CASA 6.2.0 uses IPython 7.15.0 for interactive CASA sessions. This does not allow to readily paste and execute multiple lines of code like in previous versions of the interpreter. If this is needed at any point in this tutorial, we use "%cpaste" to allow the copy/paste of loops, conditions, etc.. Press "Enter" (or "Return") after "--" at the end, this stops (or exits) the copy/paste prompt and will return you to the CASA prompt.*
#
# ## Obtaining the raw data
#
# For this guide, we'll use some test data that was taken in B-configuration. To get a copy of the raw data, download [P_band_3C129.tgz](https://casa.nrao.edu/Data/EVLA/Pband/P_band_3C129.tgz) onto your computer running CASA and untar it (i.e. *tar -zxvf <filename>*).
#
# Alternatively, the raw data can also be obtained from the NRAO archive, go to the [NRAO advance archive query page](https://data.nrao.edu), and enter the following search parameter in the search field (leave the rest on default):
#
# <div style="text-align:justify;">
#
# ```text
# imag-test-copy.57080.956837025464
# ```
#
# </div>
#
# The search should return a single row for Archive File: imag-test-copy.57080.956837025464, taken on Feb. 27, 2015 (or "15-Feb-27 22:57:52"). Check the box next to it. Next, fill in your email and select the "SDM-BDF dataset (all files)" option. Note, you may find it easier to download a tar file, in which case, you'll want to check the box for Create MS or SDM tar file. Click "Get My Data" and follow the on-screen prompts to reach the next page, where you should click "Retrieve over internet". The next page should report that the data staging is in progress. Wait until you receive an e-mail reporting that your archive data is copied, which should take a few minutes. Download the data onto your computer running CASA and untar it (i.e. *tar -xvf <filename>*).
#
# ## Starting CASA
#
# Start CASA by typing
#
# ```bash
# casa -r 6.7.2-42-py3.12.el8
# ```
#
# on the (linux) command line. This should start a CASA 6.7.2 interactive python (iPython) session, and open a separate log window. The CASA version is reported at startup, both in the python session and the log window.
#
# ## Define useful variables
#
# Before starting, we will define several variables that we will use throughout this guide that will contain the ms and various field names.  Type (or copy/paste) the following into CASA

# %%
# In CASA
rawmsdata = '3C129.ms'  # the original ms, before Hanning smoothing
msdata = '3C129_pband.ms'  # the ms we'll calibrate, after Hanning smoothing
bpcal = '3C147'  # the primary calibrator
target = '3C129'  # the target source

# %% [markdown]
# ## Importing the raw data into CASA
#
# We will begin by importing our data into the measurement set format (CASA standard) from the binary format (SDM-BDF) as downloaded from the archive. We do this by means of the [importasdm](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.data.importasdm.html#casatasks.data.importasdm) task. It is important to note that the importevla task has been deprecated.

# %%
def _import_with_online_flags(vis: str, outfile: str) -> None:
    if ENGINE == "casa":
        importasdm(asdm=ASDM_NAME, vis=vis, savecmds=True, outfile=outfile)
        return

    # casa-rs 1.0 writes the unapplied VLA commands to FLAG_CMD but does
    # not support savecmds (#644). Export them for the same later list step.
    importasdm(asdm=ASDM_NAME, vis=vis, process_flags=True, applyflags=False, flagbackup=False)
    flags = table_tool()
    flags.open(str(Path(vis) / "FLAG_CMD"), nomodify=True)
    try:
        commands = flags.getcol("COMMAND")
        reasons = flags.getcol("REASON")
    finally:
        flags.close()

    lines = []
    for command, reason in zip(commands, reasons, strict=True):
        if not command or any(c in command + reason for c in "\r\n") or "'" in reason:
            raise ValueError("Invalid 3C129 online flag command or reason")
        lines.append(f"{command} reason='{reason}'\n")
    Path(outfile).write_text("".join(lines), encoding="utf-8")


_import_with_online_flags(rawmsdata, "importflags.txt")

# %% [markdown]
# CASA calls the external tool *asdm2MS* for the conversion. The native task reads the SDM directly. Together with the visibility data, also the flag commands from the VLA online system are imported. These flags are not directly applied, but stored in the *importflags.txt* file and applied later.
#
# ## Preliminary data inspection
#
# Inspect the observation setup with the [listobs](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.information.listobs.html#casatasks.information.listobs) task, which now returns a dictionary that contains some of the fundamental listobs output. Setting a variable when calling listobs prevents these dictionary values from printing to terminal. The following command will save the output to a file.

# %%
try:
    # In CASA
    listobs_file = listobs(vis=rawmsdata, verbose=True, listfile='3C129.listobs')
except Exception as exc:
    _record_or_raise('listobs_file', exc)

# %% [markdown]
# Alternatively, you can also output to the logger by running the command without the listfile argument. The sample listobs output shown has flag *verbose=False* for the sake of brevity.

# %%
try:
    listobs_logger = listobs(vis=rawmsdata, verbose=False)
    lobs_summary = listobs_file if isinstance(listobs_file, dict) and 'nfields' in listobs_file else listobs_logger
    SUMMARY['listobs'] = lobs_summary
except Exception as exc:
    _record_or_raise('listobs_logger', exc)

# %% [markdown]
# ```text
# ================================================================================
#            MeasurementSet Name:  /lustre/aoc/sciops/fschinze/P_band_tutorial/3C129.ms      MS Version 2
# ================================================================================
#    Observer:      Project: uid://evla/sdm/X2
# Observation: EVLA(27 antennas)
# Data records: 5077674       Total elapsed time = 1422 seconds
#    Observed from   27-Feb-2015/22:57:54.0   to   27-Feb-2015/23:21:36.0 (UTC)
#
# Fields: 2
#   ID   Code Name                RA               Decl           Epoch   SrcId      nRows
#   0    NONE 3C147               05:42:36.127300 +49.51.07.17800 J2000   0        1407672
#   1    NONE 3C129               04:48:58.200000 +45.02.01.00000 J2000   1        3670002
# Spectral Windows:  (19 unique spectral windows and 1 unique polarization setups)
#   SpwID  Name           #Chans   Frame   Ch0(MHz)  ChanWid(kHz)  TotBW(kHz) CtrFreq(MHz) BBC Num  Corrs
#   0      EVLA_P#A0C0#0     128   TOPO     224.000       125.000     16000.0    231.9375       12  XX  XY  YX  YY
#   1      EVLA_P#A0C0#1     128   TOPO     240.000       125.000     16000.0    247.9375       12  XX  XY  YX  YY
#   2      EVLA_P#A0C0#2     128   TOPO     256.000       125.000     16000.0    263.9375       12  XX  XY  YX  YY
#   3      EVLA_P#A0C0#3     128   TOPO     272.000       125.000     16000.0    279.9375       12  XX  XY  YX  YY
#   4      EVLA_P#A0C0#4     128   TOPO     288.000       125.000     16000.0    295.9375       12  XX  XY  YX  YY
#   5      EVLA_P#A0C0#5     128   TOPO     304.000       125.000     16000.0    311.9375       12  XX  XY  YX  YY
#   6      EVLA_P#A0C0#6     128   TOPO     320.000       125.000     16000.0    327.9375       12  XX  XY  YX  YY
#   7      EVLA_P#A0C0#7     128   TOPO     336.000       125.000     16000.0    343.9375       12  XX  XY  YX  YY
#   8      EVLA_P#A0C0#8     128   TOPO     352.000       125.000     16000.0    359.9375       12  XX  XY  YX  YY
#   9      EVLA_P#A0C0#9     128   TOPO     368.000       125.000     16000.0    375.9375       12  XX  XY  YX  YY
#   10     EVLA_P#A0C0#10    128   TOPO     384.000       125.000     16000.0    391.9375       12  XX  XY  YX  YY
#   11     EVLA_P#A0C0#11    128   TOPO     400.000       125.000     16000.0    407.9375       12  XX  XY  YX  YY
#   12     EVLA_P#A0C0#12    128   TOPO     416.000       125.000     16000.0    423.9375       12  XX  XY  YX  YY
#   13     EVLA_P#A0C0#13    128   TOPO     432.000       125.000     16000.0    439.9375       12  XX  XY  YX  YY
#   14     EVLA_P#A0C0#14    128   TOPO     448.000       125.000     16000.0    455.9375       12  XX  XY  YX  YY
#   15     EVLA_P#A0C0#15    128   TOPO     464.000       125.000     16000.0    471.9375       12  XX  XY  YX  YY
#   16     EVLA_P#B0D0#16     64   TOPO     310.000       500.000     32000.0    325.7500       15  XX  XY  YX  YY
#   17     EVLA_P#B0D0#17   1024   TOPO     310.000        62.500     64000.0    341.9688       15  XX  XY  YX  YY
#   18     EVLA_P#B0D0#18     64   TOPO     342.000       500.000     32000.0    357.7500       15  XX  XY  YX  YY
# Antennas: 27 'name'='station'
#    ID=   0-3: 'ea01'='N12', 'ea02'='N16', 'ea03'='W28', 'ea05'='E20',
#    ID=   4-7: 'ea06'='N20', 'ea07'='N32', 'ea08'='E28', 'ea09'='W08',
#    ID=  8-11: 'ea10'='E36', 'ea11'='W12', 'ea12'='N36', 'ea13'='W04',
#    ID= 12-15: 'ea14'='E08', 'ea15'='E24', 'ea16'='W24', 'ea17'='E04',
#    ID= 16-19: 'ea18'='W36', 'ea19'='MAS', 'ea20'='N04', 'ea21'='E32',
#    ID= 20-23: 'ea22'='N24', 'ea23'='E16', 'ea24'='W32', 'ea25'='W20',
#    ID= 24-26: 'ea26'='E12', 'ea27'='N08', 'ea28'='N28'
#
# ```
#
# You can inspect the output text file *3C129.listobs* in your favorite text editor (e.g., *gedit*). When taking some time to familiarize yourself with the output format, you will see that:
# - The observation consists of 5 scans, namely:
# 1. 3C147 (hardware setup)
# 1. 3C147 (setting requantizers)
# 1. 3C147 (primary calibrator)
# 1. 3C129 (target)
# 1. 3C129 (target)
# - The frequency coverage is 224 - 480 MHz, divided into 16 x 16 MHz spectral windows, each having 128 x 0.125 MHz channels. There are also two spectral windows with 64x0.5 MHz and one spectral window with 1024x0.0625 MHz.
# - Visibilities are recorded every 2 seconds in full polarization (4 polarization products labelled XX,XY,YX,YY).
# - Of the 28 VLA antennas labelled ea01 - ea28, antenna ea04 is not participating in this observation.
# - Source, antenna and spectral window IDs start at zero, but scan IDs start at one.
#
# *[Guide figure: 3C129_pband_plotants_6.7.2.png](https://casaguides.nrao.edu/index.php/File%3A3C129_pband_plotants_6.7.2.png)*
#
# The array configuration can be inspected using [plotants](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotants.html#casatasks.visualization.plotants):

# %%
if plotants is not None:
    try:
        plotants(vis=rawmsdata, figfile='3C129_pband_plotants.png')
    except Exception as exc:
        _record_or_raise('plotants', exc)
else:
    SUMMARY['deferred']['plotants'] = 'Deferred to Phase 1.1 (#2699)'

# %% [markdown]
# ## Initial processing steps - Hanning smoothing, Antenna Position, Requantizer Gain, Ionospheric Correction
#
# ### Initial data editing
#
# When importing the data, we saved the flags from the online system to an ASCII text file. This gives us the opportunity to review the flag commands before applying them. For our data set, the flag file is called *importflags.txt*. Open this file with your favorite text editor. The bulk of the flag commands refer to times when the VLA is slewing (*ANTENNA_NOT_ON_SOURCE*) or when the movable secondary reflector of the VLA's Cassegrain system is not in place (*SUBREFLECTOR_ERROR*). The latter can cause antenna gain variations (amplitude and phase), so it is safest to apply all the flags. In order to remove visibilities that are pure zero, and flag antennas that are partly blocked by other antennas (shadowing), which occurs mostly in compact configurations when observing at low elevation along a VLA arm, two lines need to be appended to *importflags.txt*. These are:
#
# ```text
# mode='clip' clipzeros=True
# mode='shadow' tolerance=0.0
# ```
#
# After this, execute [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata) in CASA:

# %%
try:
    # In CASA
    flagdata(vis=rawmsdata, mode='list', inpfile='importflags.txt', action='apply', reason='any', flagbackup=True)
except Exception as exc:
    _record_or_raise('flagdata_online', exc)

# %% [markdown]
# This call, before applying the new flags to the data, created a new flagbackup file called flagdata_1 which can be used by the task [flagmanager](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagmanager.html#casatasks.flagging.flagmanager) to restore the state of the measurement set prior to applying the flags from *importflags.txt*.
#
# ### Dead antennas
#
# It is important to identify dead antennas / polarizations early on, so we can exclude them from further data processing. A convenient way of doing this is through the [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) task on bright calibrator(s) (see the [listobs](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.information.listobs.html#casatasks.information.listobs) output), in our case 3C147 (see Fig. 2a).[[File:3C129_pband_3C147_prebp.png|200px|thumb|right|Figure 2a: [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) output before RFI flagging.]]

# %%
# In CASA
_save_plotms('3C129_pband_3C147_prebp.png', vis=rawmsdata,xaxis='freq',yaxis='amp',antenna='ea01',correlation='XX,YY', field=bpcal,
           plotrange=[0.2,0.5,0.0,100.0], coloraxis='spw',xlabel='Frequency',ylabel='Amplitude',iteraxis='baseline')

# %% [markdown]
# This will load the [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) window that will iterate over all the baselines to antenna ea01. (Note: when running plotms with both iteraxis and plotfile, casa will write the first iteration plotted by plotms to the .png, and append the file name to specify this. For example, the png file here will be named 3C129_pband_3C147_prebp_Baselineea01@N12_with_ea02@N16_559m.png). The plot will display amplitude vs frequency with the colors representing the different spectral windows. Note that we are only plotting the XX and YY correlation here. This is because we expect most of the power in the linear cross correlation products to be in these two correlations. Notice that some spectral windows in particular are badly affected due to radio frequency interference (RFI). We will deal with this issue after identifying dead antennas. If you page through the baselines using the green forward button in the [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) viewer, you will notice that the amplitude is particularly low when you encounter ea19. If we create a quick plot of the baselines to ea19 (put *ea19* in the antenna field), we can see that there is no power in any of the polarizations. This indicates that this antenna was dead and should be flagged. It is also good to check for high power levels in cross-hand correlations in comparison to the parallel-hand correlations, which would uncover swapped polarization labels and severely mis-aligned dipoles. At the end of this tutorial we provide some hints on solving for swapped or mislabeled dipole polarizations. In addition to the dead antenna, we also make sure that the first two scans are flagged, which were not labelled as setup scans but were used to set the attenuators and requantizers during the observation.

# %%
try:
    # In CASA
    flagdata(vis=rawmsdata,mode='manual',antenna='ea19')
    #
    flagdata(vis=rawmsdata,mode='manual',scan='1~2')
except Exception as exc:
    _record_or_raise('flagdata_ea19_scans', exc)

# %% [markdown]
# ### Hanning smoothing
#
# During the data inspection above, we also notice sharp RFI peaks. Often this is due to Gibbs ringing (Gibbs phenomenon), and to prevent this phenomenon it is best to Hanning smooth the data at this juncture. The default P-band setup contains 16x16 MHz spectral windows. For Hanning smoothing we will select the first 16 spectral windows. Note that the task [hanningsmooth](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.manipulation.hanningsmooth.html#casatasks.manipulation.hanningsmooth) will create a new MS. This will also make the Hanning smoothed dataset smaller and faster to process. Now is a good time to get a cup of coffee while the task is hanning smoothing the data. [[File:3C129_pband_3C147_prebp_hanning.png|200px|thumb|right|Figure 2b: [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) output after Hanning smooth and first flagging.]]

# %%
try:
    # In CASA
    hanningsmooth(vis=rawmsdata,outputvis=msdata,datacolumn='data',spw='0~15')
except Exception as exc:
    _record_or_raise('hanningsmooth', exc)

# %% [markdown]
# Once the task is finished we should replot the primary calibrator to see the effect of Hanning smoothing on the data and the RFI (Fig. 2b).

# %%
# In CASA
_save_plotms('3C129_pband_3C147_prebp_hanning.png', vis=msdata,xaxis='freq',yaxis='amp',antenna='ea01',correlation='XX,YY',
           field=bpcal, plotrange=[0.2,0.5,0.0,100.0], coloraxis='spw',xlabel='Frequency',ylabel='Amplitude',
           iteraxis='baseline')

# %% [markdown]
# ### Antenna Position Corrections
#
# It is always a good idea to check if the antenna position offsets need corrections. Antenna positional errors translate to an error in the measured visibilities and, if present, they need to be accounted for before we proceed with any of the other calibration steps. We use the task [gencal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.gencal.html#casatasks.calibration.gencal). Note that *caltype='antpos'* requires internet connection to access the VLA antenna position correction site.

# %%
try:
    # In CASA
    gencal(vis=msdata,caltable='3C129_pband.antpos',caltype='antpos')
except Exception as exc:
    _record_or_raise('gencal_antpos', exc)

# %% [markdown]
# The logger output shows that there are 17 antennas with positional offsets:
#
# ```text
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea02 :  0.00000   0.00000   0.00160
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea03 :  0.00290   0.00000   0.00000
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea08 :  0.00000   0.00390   0.00000
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea10 : -0.00170   0.00000   0.00400
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea11 :  0.00000   0.00160  -0.00170
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea13 :  0.00000   0.00050   0.00000
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea14 :  0.00000  -0.00090  -0.00180
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea15 :  0.00000   0.00000   0.00180
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea16 : -0.00180   0.00680   0.00230
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea18 :  0.00470   0.00350   0.00000
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea21 : -0.00160   0.00000   0.00210
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea22 :  0.00010   0.00000   0.00140
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea23 :  0.00140   0.00200  -0.00150
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea24 :  0.00380   0.00000  -0.00340
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea25 :  0.00330   0.00000  -0.00110
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea26 :  0.00000   0.00190   0.00000
# 2025-12-19 17:55:46 INFO gencal	offsets for antenna ea27 : -0.00120   0.00070   0.00000
# ```
#
# ### Ionospheric TEC Corrections
# *[Guide figure: Pband_vla_tecu_new.png](https://casaguides.nrao.edu/index.php/File%3APband_vla_tecu_new.png)*
#
# Low frequency observations are affected by the ionosphere. A delay in the signal path is introduced between the two polarizations of light that varies both as a function of time and line of sight (direction dependent). The delay is proportional to the Total Electron Content (TEC) along the line of sight (∝TEC), and is inversely proportional to the square of the frequency (∝1/ν^2). GPS measurements at two different frequencies provide us with an estimate of the TEC per square meter. This correction has been implemented in CASA which we shall apply as a calibration table with the [gencal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.gencal.html#casatasks.calibration.gencal) task. The task requires a TEC map that we will generate with CASA recipes and can be viewed with [CARTA](https://cartavis.org/). For more information, see the section on [ionospheric corrections](https://casadocs.readthedocs.io/en/v6.2.0/notebooks/synthesis_calibration.html#Ionospheric-corrections) in the CASA docs. For some versions of CASA, the first plot to the right (Figure 3) may not be generated if you have already run [plotants](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotants.html#casatasks.visualization.plotants): to generate this plot, you will need to restart CASA. If the IONEX data file was not downloaded, you might be missing the curl package in the environment you are running CASA in. In such a case you can provide the required file manually by downloading: ftp://cddis.gsfc.nasa.gov/gnss/products/ionex/2015/058/igsg0580.15i.Z (for the tutorial it is also also available in an unzipped version [here](http://casa.nrao.edu/Data/EVLA/Pband/igsg0580.15i)), unzipping it, and placing it in the directory from which you started CASA. The current implementation in CASA is in the development stage, however since the CASA 5.0 release both the Faraday rotation correction and dispersive delay corrections for the ionosphere are enabled. In previous releases only Faraday rotation corrections are enabled. In this example we will generate the calibration table and apply it throughout calibration.

# %%
tec_image, tec_rms_image, plotname = tec_maps.create(vis=msdata, doplot=True)
try:
    gencal(vis=msdata, caltable='3C129_pband.tecim', caltype='tecim', infile=tec_image)
except Exception as exc:
    _record_or_raise('gencal_tecim', exc)

# %% [markdown]
# *[Guide figure: 3C129 pband.ms.IGS TEC.im.png](https://casaguides.nrao.edu/index.php/File%3A3C129%20pband.ms.IGS%20TEC.im.png)*

# %% [markdown]
# ```bash
# # Spatial plots like shown in Figure 4 can be looked at using the CARTA viewer for the TEC values
# # Run the following at your terminal command line outside of CASA:
# carta 3C129_pband.ms.IGS_TEC.im
# #
# # and for TEC rms
# carta 3C129_pband.ms.IGS_RMS_TEC.im
# ```

# %% [markdown]
# A word of caution regarding the TEC map generation: the IGS website updates measurements only two weeks after the date of observation.
#
# ### Requantizer Gains
#
# The next step will correct the visibility amplitudes for the signal leveling (requantizer gains) that occurs at the inputs of the WIDAR correlator. These levels (per antenna, per polarization, per spectral window) are stored with the measurement set (in the *SYSPOWER* sub-table). This step is currently not essential, since the levels get set only once at the start of an observation and bandpass calibration will correct for this, but it will make your bandpass plots look better if you have multiple spectral windows. More importantly, it is possible to trigger the setting of requantizers throughout an observation. This is the case for new observations, when a P-band scan is preceded by a P-band setup scan, which itself is preceded by a scan with a different telescope configuration.
#
# The correction is done by means of the [gencal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.gencal.html#casatasks.calibration.gencal) task, where information in the *SYSPOWER* sub-table gets translated into a gain table.

# %%
try:
    # In CASA
    gencal(vis=msdata,caltype='rq',caltable='3C129_pband.rq')
except Exception as exc:
    _record_or_raise('gencal_rq', exc)

# %% [markdown]
# ## Automatic flagging
#
# It is worthwhile noting at this juncture that the standard P-band setup will ensure that the worst of the RFI is restricted to four of the spectral windows. This particular dataset is an example of higher than average levels of RFI across the band. Before throwing away bad spectral windows by hand, we'll let the automated flaggers in CASA have a go at it.  The main task for this is [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata). While working on your data, [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata) produces an abundance of output, not all of which is easy to understand. To help with this, we can get the flag status of our data before and after auto-flagging by running [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata) in the *summary* mode. This first call provides the flag statistics of the flagging up to now, before any auto-flagging:

# %%
try:
    summary_1 = flagdata(vis=msdata, mode='summary')
except Exception as exc:
    _record_or_raise('flagdata_summary1', exc)

# %% [markdown]
# This returns a python dictionary with flagged versus total visibilities along various axes (antenna, scan, spw, field, correlation, etc.). For example, if we want to know the percentage flagged per scan, run the following (note that the scans may not appear in sorted order):

# %%
try:
    # In CASA
    axis = 'scan'
    for id, stats in summary_1[ axis ].items():
      print('%s %s: %5.1f percent flagged' % ( axis, id, 100. * stats[ 'flagged' ] / stats[ 'total' ] ))
except Exception as exc:
    _record_or_raise('print_summary1', exc)

# %% [markdown]
# For this example, you will notice that scans 1 and 2 (the dummy scans on 3C147) are 100 percent flagged, which is what we did during the initial flagging.
#
# We will run [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata) in the *tfcrop* mode, which will (per scan, per baseline, per spectral window, per polarization) look for visibility amplitude outliers. It uses a 5-piece polynomial in an attempt to remove any intrinsic bandpass (amplitude) structure (we did not calibrate for bandpass yet). We run the task twice to allow for slightly deeper flagging and separate treatment of the parallel and cross-hand correlations. For the first run, we tell CASA to make a backup of our visibility flag status up to here, giving us an option to restore them if we choose over-aggressive flagging parameters and consequently over-flag our data. The flag backup file name is reported in the log window, and can be found in the *3C129_pband.ms.flagversions* directory.

# %%
try:
    # In CASA
    flagdata(vis=msdata, field='*', mode='tfcrop', datacolumn='data', timecutoff=4., freqcutoff=3., maxnpieces=5,
      action='apply', flagbackup=True, combinescans=True, ntime='3600s', correlation='ABS_XY,ABS_YX')
    #
    flagdata(vis=msdata, field='*', mode='tfcrop', datacolumn='data', timecutoff=3., freqcutoff=3., maxnpieces=2,
      action='apply', flagbackup=False, combinescans=True, ntime='3600s', correlation='ABS_XX,ABS_YY')
    #
    flagdata(vis=msdata, mode='extend')
except Exception as exc:
    _record_or_raise('flagdata_tfcrop_extend', exc)

# %% [markdown]
# As a note of caution: When executing [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata) with *mode='extend'*, all flags that were ever applied to the dataset will get extended. Repeat execution of this command will incrementally flag more and more around already flagged data.
#
# Let's get another flag summary to see how much extra data was flagged:

# %%
try:
    # In CASA
    summary_2 = flagdata(vis=msdata, mode='summary')
    #
    axis = 'scan'
    for value, stats in summary_2[ axis ].items():
      old_stats = summary_1[ axis ][ value ]
      print('%s %s: %5.1f percent flagged additionally' % ( axis, value, 100. * ( stats[ 'flagged' ] - old_stats[ 'flagged' ] ) / stats[ 'total' ] ))

    # In CASA
    _save_plotms('3C129_pband_3C147_prebp_hanning_automatic.png', vis=msdata,xaxis='freq',yaxis='amp',antenna='ea01',correlation='XX,YY',
               field=bpcal, plotrange=[0.2,0.5,0.0,100.0], coloraxis='spw',xlabel='Frequency',ylabel='Amplitude',
               iteraxis='baseline')
except Exception as exc:
    _record_or_raise('flagdata_summary2_and_plot', exc)

# %% [markdown]
# [[File:3C129_pband_3C147_prebp_hanning_automatic.png|200px|thumb|right|Figure 5a: [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) output after RFI flagging with *tfcrop*]]
# There is quite a bit of RFI that gets missed in RFI-rich spectral windows as can be seen in Fig. 5a. The solution to this is to provide the flagging routines with more contrast between healthy and affected data. For this, we will perform a preliminary bandpass calibration to take out the bandpass shape. We will do some coarse preliminary calibration and apply it to the calibrator before flagging for RFI once more. Tasks [gaincal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.gaincal.html#casatasks.calibration.gaincal), [bandpass](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.bandpass.html#casatasks.calibration.bandpass), and [applycal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.applycal.html#casatasks.calibration.applycal) are used.

# %%
try:
    # In CASA
    gaincal(vis=msdata, caltable='3C129_pband.G0', gaintype='G', calmode='p', solint='int', field=bpcal,refant='ea09',
      gaintable=_existing_tables(['3C129_pband.antpos','3C129_pband.rq','3C129_pband.tecim']))
    #
    gaincal(vis=msdata, caltable='3C129_pband.K0', gaintype='K', solint='inf', field=bpcal,refant='ea09',
      gaintable=_existing_tables(['3C129_pband.antpos','3C129_pband.rq','3C129_pband.tecim','3C129_pband.G0']))
    #
    bandpass(vis=msdata, caltable='3C129_pband.B0', solint='inf', field=bpcal,refant='ea09', minsnr=2.0,
      gaintable=_existing_tables(['3C129_pband.antpos','3C129_pband.rq','3C129_pband.tecim','3C129_pband.G0','3C129_pband.K0']))
    #
    applycal(vis=msdata, field=bpcal, applymode='calflagstrict',
      gaintable=_existing_tables(['3C129_pband.antpos','3C129_pband.rq','3C129_pband.tecim','3C129_pband.G0','3C129_pband.K0','3C129_pband.B0']) )
except Exception as exc:
    _record_or_raise('initial_cal', exc)

# %% [markdown]
# On the command line you should see a notification stating: "FJones (iononsphere) apply now provisionally includes disp. delay." which indicates that both Faraday rotation as well as dispersive delay corrections for the ionosphere are applied.
#
# [[File:3C147_postbandpass_rflag.png|200px|thumb|right|Figure 5b: [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) output after RFI flagging with *rflag*]]
#
# We will now flag the corrected data column that contains the coarsely calibrated visibilities which provide better contrast to the flagging algorithms to remove the RFI present.  We will begin by running the *rflag* algorithm in the task [flagdata](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.flagging.flagdata.html#casatasks.flagging.flagdata). We will again use *summary* mode to see how much more of the observed data was flagged.

# %%
# In CASA
try:
    flagdata(vis=msdata, field=bpcal, mode='rflag', datacolumn='corrected', timedevscale=4., freqdevscale=3.,
      action='apply',  flagbackup=True, combinescans=True, ntime='3600s')
    #
    summary_3 = flagdata(vis=msdata, mode='summary')
    #
    axis = 'scan'
    for value, stats in summary_3[ axis ].items():
      old_stats = summary_2[ axis ][ value ]
      print('%s %s: %5.1f percent flagged additionally' % ( axis, value, 100. * ( stats[ 'flagged' ] - old_stats[ 'flagged' ] ) / stats[ 'total' ] ))
except Exception as exc:
    _record_or_raise('flagdata_rflag_bpcal', exc)

#
_save_plotms('3C147_postbandpass_rflag.png', vis=msdata,xaxis='freq',yaxis='amp',antenna='ea01',correlation='XX,YY',
           field=bpcal, plotrange=[0.2,0.5,0.0,100.0], coloraxis='spw',xlabel='Frequency',ylabel='Amplitude',
           iteraxis='baseline', ydatacolumn='corrected')

# %% [markdown]
# Taking another visual look at the data using [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms), we examine the effect of the automated flagging on the calibrator (Fig. 5b). We find that most spectral windows are RFI free and that about 37% of the data was flagged. We typically expect between 40-60% of flagging due to interference in a significant fraction of the band. In this example, a more careful RFI flagging approach is likely to recover more usable spectrum.
#
# ## Absolute Flux Density Calibration
# Our flagging has cleaned up most of the stray RFI across the band. This allows us to proceed with the actual calibration of the data. Before we get to the calibration tables, it's essential to do the flux density calibration of our calibrator 3C147. This is done by the [setjy](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.setjy.html#casatasks.imaging.setjy) task. Before we run the task we first clear the preliminary calibration that was carried out to enable better flagging. We do that by running the [clearcal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.clearcal.html#casatasks.calibration.clearcal) task.

# %%
try:
    # In CASA
    clearcal(vis=msdata)
except Exception as exc:
    _record_or_raise('clearcal', exc)

# %%
try:
    # In CASA
    setjy(vis=msdata, field=bpcal, standard='Scaife-Heald 2012', usescratch=True)
except Exception as exc:
    _record_or_raise('setjy', exc)

# %% [markdown]
# The default Perley-Butler 2017 standard has a P band model for 3C147 as well.
#
# ## Delay and bandpass calibration
#
# First, we use the full bandwidth on a single scan on the primary calibrator to determine a single delay per antenna, per polarization. This will determine a single (approximate) phase slope across frequency, mainly caused by propagation effects in the (time-variable) ionosphere, cable length differences, and electronics in the signal paths from antenna feeds to correlator. Note that for a single short (5-10 minutes) scan on the calibrator, we can get away with solving for a time-invariant delay per antenna, per polarization. We will use scan 3 on 3C147.
#
# [[File:3C129_pband_delays.png|200px|thumb|right|Figure 6: Initial per antenna delays derived by [gaincal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.gaincal.html#casatasks.calibration.gaincal).]]

# %%
# In CASA
try:
    gaincal(vis=msdata, caltable='3C129_pband.K1', field=bpcal, solint='inf', refant='ea09', gaintype='K',
       gaintable=_existing_tables(['3C129_pband.antpos','3C129_pband.tecim','3C129_pband.rq']),parang=True)
except Exception as exc:
    _record_or_raise('gaincal_K1', exc)
#
_save_plotms('3C129_pband_K1_delay.png', vis='3C129_pband.K1',xaxis='antenna1',yaxis='delay',plotrange=[0,30,-50.,50.])

# %% [markdown]
# Since we picked ea09 as our reference antenna, the delays for this antenna ID are arbitrarily set to zero. All other delays should be within 30 nanosec or so (which they should be for this data set; Fig. 6). Larger values, which you can see if you do not force the plotrange, should be treated with suspicion, indicating a problem with the antenna or polarization. We will use the bandpass calibration to verify this in the next step.
#
# To determine the bandpass calibration, we use the same source and scan and apply the delay calibration before solving for the bandpass. Note that we request a minimum SNR of 3, which will make the solve fail for the worst, but not all, channels.

# %%
try:
    # In CASA
    _b1_tables, _b1_interp = _existing_tables_and_aux(
        ['3C129_pband.antpos','3C129_pband.tecim','3C129_pband.rq','3C129_pband.K1'],
        ['','','','nearest,nearestflag'],
    )
    bandpass(vis=msdata, caltable='3C129_pband.B1', field=bpcal, solint='inf', refant='ea09', minsnr=3.0,
                    parang = True, gaintable=_b1_tables,
                    interp=_b1_interp)
except Exception as exc:
    _record_or_raise('bandpass_B1', exc)

# %% [markdown]
# After solving, we inspect the bandpass calibration amplitudes and phase, and flag any obvious residual outliers. Outliers may be found above or below the average bandpass curves, and tend to arise in the same channel (frequency) ranges for all antennas.

# %%
# In CASA
_save_plotms('3C129_pband_B1_amp.png', vis='3C129_pband.B1', xaxis='freq', yaxis='amp', iteraxis='antenna', coloraxis='spw')
#
_save_plotms('3C129_pband_B1_phase.png', vis='3C129_pband.B1', xaxis='freq', yaxis='phase', iteraxis='antenna', plotrange=[0,0,-180.,180.], coloraxis='spw')

# %% [markdown]
# Note that the bandpass amplitudes (Fig. 7a) and phases (Fig. 7b) may differ between polarizations of the same antenna. The bandpass phases across frequency should not have an overall gradient (this should be removed by the delay calibration), but they may wrap around from +/-180 to -/+180 degrees. If that is problematic, re-run the phase [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms) with *plotrange = [ .2,.5,0.,360. ]*. Also note that there are no bandpass solutions for antennas ea19 and ea28, and only a few solutions for ea14.
#
# Don't spend more than 1 minute per antenna to find and flag the outliers in this tutorial and don't worry about missing some bad points; these bad channels will likely get flagged in a later stage anyway. We don't set the scale for plotting the bandpass amplitudes, which is convenient when flagging outliers as it will auto-rescale. While plotting the bandpass phases we do fix the scale, as it provides a better feeling for the relevant magnitude of phase outliers. Flagging of outliers is done using the *Mark Region* and *Flag* buttons. For more information on interactive flagging, see the topical guide [Flagging VLA Data in CASA](http://casaguides.nrao.edu/index.php/VLA_CASA_Flagging). We are using this mechanism to efficiently flag data manually, since it is done per antenna rather than per baseline. These 'flags' will not be permanent until we call [applycal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.applycal.html#casatasks.calibration.applycal) later on, but are effective while applying the calibration on the fly, as we will do in subsequent calibration steps.
#
# | [[File:3C129_initial_bp_amp.png|200px|thumb|right|Figure 7a: Initial bandpass amplitudes for antenna ea01 after manually flagging the outliers and bad data points (within [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms)).]] | *[Guide figure: 3C129_initial_bp_phase.png](https://casaguides.nrao.edu/index.php/File%3A3C129_initial_bp_phase.png)* |
# | --- | --- |
#
# ## Gain calibration
#
# With the delay and bandpass calibration in place, we will now look more closely at the time-variable behavior of the VLA. We use the same scan on our primary calibrator, 3C147, over the full effective bandwidth to determine gain calibrations: one complex value per antenna, per polarization, per integration time. The delay and bandpass tables are applied on the fly.

# %%
try:
    # In CASA
    _g1_tables, _g1_interp = _existing_tables_and_aux(
        ['3C129_pband.antpos','3C129_pband.rq','3C129_pband.tecim','3C129_pband.K1','3C129_pband.B1'],
        ['','','','nearest,nearestflag','nearest,nearestflag'],
    )
    gaincal(vis=msdata, caltable='3C129_pband.G1', field=bpcal, solint='int',
                 refant='ea09', minsnr=3.0, gaintype='G', calmode='ap',
                 gaintable=_g1_tables,
                 interp=_g1_interp, parang=True)
except Exception as exc:
    _record_or_raise('gaincal_G1', exc)

# %% [markdown]
# Again, the solutions should be inspected for any outliers.

# %%
# In CASA
_save_plotms('3C129_pband_G1_amp.png', vis='3C129_pband.G1', xaxis='time', yaxis='amp', iteraxis='antenna', coloraxis='spw')
#
_save_plotms('3C129_pband_G1_phase.png', vis='3C129_pband.G1', xaxis='time', yaxis='phase', plotrange=[0,0,-180.,180.], iteraxis='antenna', coloraxis='spw')

# %% [markdown]
# Similar to the bandpass flagging, we will flag outlier gain solutions in both amplitude and phase. For the amplitudes, the final scatter around an average close to one should be a few percent (see Fig. 8a,b). Note antennas ea08, ea09 have particularly noisy solutions. Remember that the gain solutions for both polarizations can be flagged together, as we will lose the equivalent data of the surviving polarization anyway.
#
# Note that when plotting gains against time, it is convenient to use auto-scaling of the time axis by putting *0* in the first two fields of *plotrange*.
#
# | [[File:3C129_gain_amp.png|200px|thumb|right|Figure 8a: Gain amplitude solutions for antenna ea01 after manually flagging the outlier solutions (within [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms)).]] | *[Guide figure: 3C129_gain_phase.png](https://casaguides.nrao.edu/index.php/File%3A3C129_gain_phase.png)* |
# | --- | --- |
#
# Next, we will prepare a smoothed and interpolated version of the gain calibration table using task [smoothcal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.smoothcal.html#casatasks.calibration.smoothcal), which will be applied later to the target field data. This prevents flagging of target field data when one of the edges of a calibrator scan is flagged for one or more antennas. The CalTable results from smoothing can be inspected with [plotms](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.visualization.plotms.html#casatasks.visualization.plotms).

# %%
# In CASA
try:
    smoothcal(vis=msdata, tablein='3C129_pband.G1', caltable='3C129_pband.Gs1', smoothtype='median', smoothtime=60.*60.)
except Exception as exc:
    _record_or_raise('smoothcal_Gs1', exc)
#
_save_plotms('3C129_pband_Gs1_amp.png', vis='3C129_pband.Gs1', xaxis='time', yaxis='amp', iteraxis='antenna', plotrange=[0,0,0.8,1.2], coloraxis='spw')
#
_save_plotms('3C129_pband_Gs1_phase.png', vis='3C129_pband.Gs1', xaxis='time', yaxis='phase', iteraxis='antenna', plotrange=[0,0,-10.,10.], coloraxis='spw')

# %% [markdown]
# ## Transfer of calibrations to the target field
#
# So far we have used one scan on the primary calibrator 3C147 to derive various calibration tables. These calibrations will now be applied to all scans of all sources in our measurement set, which includes 3C147 itself and our target field 3C129. As described above, the task [applycal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.applycal.html#casatasks.calibration.applycal) creates a *CORRECTED_DATA* column in which the calibrated visibilities get stored. This may take a while.

# %%
try:
    # In CASA
    _apply_tables, _apply_interp = _existing_tables_and_aux(
        ['3C129_pband.antpos','3C129_pband.rq','3C129_pband.tecim','3C129_pband.K1','3C129_pband.B1','3C129_pband.Gs1'],
        ['','','','nearest,nearestflag','nearest,nearestflag','nearest,nearestflag'],
    )
    applycal(vis=msdata, parang=True, applymode='calflagstrict', flagbackup=True, gaintable=_apply_tables,
             interp=_apply_interp)
except Exception as exc:
    _record_or_raise('applycal_all', exc)

# %% [markdown]
# Now we [split](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.manipulation.split.html) off the calibrated target field data, meaning that the visibilities of source 3C129 get copied from the *CORRECTED_DATA* column to the *DATA* column of a new measurement set. This is convenient for further processing.

# %%
try:
    # In CASA
    split(vis=msdata, outputvis='3C129_pband_target.ms', datacolumn='corrected', field=target)
except Exception as exc:
    _record_or_raise('split_target', exc)

# %% [markdown]
# It is also helpful to perform additional flagging for any residual RFI left behind in our target after all our calibration steps have been completed before we begin the imaging of our data.

# %%
try:
    flagdata(vis='3C129_pband_target.ms', mode='rflag')
    flagdata(vis='3C129_pband_target.ms', mode='extend')
except Exception as exc:
    _record_or_raise('flagdata_target', exc)

# %% [markdown]
# ## Statwt
# Before we go ahead and image our target field we should try to downweight any low level residual RFI. This is done using the task [statwt](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.manipulation.statwt.html#casatasks.manipulation.statwt). The task computes the rms of the data, weighting down outliers. This makes a big impact for imaging of a target in the presence of low level residual RFI. For our purposes we will bin the data in a time interval larger than the integration time as follows.

# %%
try:
    # In CASA
    statwt(vis='3C129_pband_target.ms', datacolumn='data', timebin=30)
except Exception as exc:
    _record_or_raise('statwt_target', exc)

# %% [markdown]
# With data weights for outliers being set we will now proceed with the imaging and self-calibration of our data.
#
# ## Imaging
#
# At this point, we're ready to make a first image of our target field. Imaging in CASA is done by means of the [tclean](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.tclean.html#casatasks.imaging.tclean) task. The task implements algorithms for wide field imaging, such as W-Projection (Cornwell et al. 2008 http://arxiv.org/abs/0807.4161) and Multi Term Multi Frequency Synthesis (Rau et al. 2011 http://arxiv.org/abs/1106.2745) both of which we will utilize to make our initial image, even though the radio galaxy lies in the center of our field. The observations were carried out in B configuration resulting in an effective maximum resolution of approximately 5x5 arcsecs. To effectively model the source spectral index in the sky, we will utilize the *mtmfs* algorithm and the *wproject* algorithm to make a wide field image (the full beam at P Band is about 3 degrees in diameter). So, going by these requirements, we can now compute the required cell and image sizes. Consulting the [NRAO science page on resolution](https://science.nrao.edu/facilities/vla/docs/manuals/oss/performance/resolution), we can see that the expected HPBW for B Configuration, P Band is 18.5 arcsec. So, we can sample it well by using a 5 arcsec cellsize. Having done that, if we decide to make a wide field image to account for all the point sources we will set the image size parameter to 4860 pixels. To enable the wide-field algorithm, we set *gridder='wproject'*: this invokes the W-Projection algorithm, upon which we set the number of W-Projection planes to be 128. We set the deconvolution mode as Multi Term Multi Scale Multi Frequency Synthesis using the *deconvolver='mtmfs'* parameter. We set the number of Taylor terms to be considered during imaging to be 2. This allows for the source spectral variation to be modeled by a second degree (first order) polynomial. We choose three different scales to model the point source and extended emission in our field well by setting *scales=[0,20,30]*. We launch the interactive [tclean](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.tclean.html#casatasks.imaging.tclean) process, but only for *spw='3~8'* to begin with. Note, running the first clean call will take at least ~10 min to process.

# %%
try:
    # In CASA
    tclean(vis='3C129_pband_target.ms', imagename='3C129_initial_clean', cell=['5.0arcsec','5.0arcsec'], imsize=[4860,4860], deconvolver='mtmfs',
             nterms=2, gridder='wproject', wprojplanes=128, stokes='I', niter=20000, spw='3~8', interactive=False, scales=[0,20,30],
             pblimit=0.01, savemodel='modelcolumn', weighting='briggs', robust=0.0)
except Exception as exc:
    _record_or_raise('tclean_initial_clean', exc)

# %% [markdown]
# The [tclean](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.tclean.html#casatasks.imaging.tclean) command launches an interactive session after 100 iterations of cleaning and produces a wide field map with two sources at the center and a lot of bright sources far out in the field (Fig. 9a). As it is a snapshot image, the bright sources have significant side lobes and so tight clean boxing can help. This can be done in the interactive viewer interface that pops up. If we proceed with interactive tclean with subsequent steps to keep boxing out the strong sources that pop up in the image, we finally see the extended emission from the target radio galaxy begin to emerge. Continue boxing and cleaning to ensure that the residuals of the boxed cleaning look noise like (~10000 iterations). We now stop the interactive task and look at the final image it produced (Fig. 9b).

# %% [markdown]
# ```bash
# # In another terminal outside CASA
# carta 3C129_initial_clean.image.tt0
# ```

# %% [markdown]
# | [[File:3C129_initial_clean.residual.tt0.png|200px|thumb|right|Figure 9a: Resulting residuals of 3C129 after after completing the first [tclean](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.tclean.html#casatasks.imaging.tclean).]] | [[File:3C129_initial_clean.image.tt0.png|200px|thumb|right|Figure 9b: Resulting image of 3C129 after completing the first [tclean](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.tclean.html#casatasks.imaging.tclean).]] |
# | --- | --- |
#
# The recovered structure at the center of the map should resemble what is shown in Fig. 9b. If the image looks worse, then boxing of bright features in the map needs to be done more carefully. Note the image has some sources still showing strong side lobes and imaging artifacts around them. We expected this as we have carried out phase calibration only on our flux calibrator and have just transferred the solutions over to our target field. Since we used *savemodel='modelcolumn'*, the MODEL_DATA column in the measurement set now contains the initial image model, which we will self calibrate against to produce a better image. Also notice that the spw's utilized are the cleanest spectral windows that are totally RFI free.
#
# ## Self Calibration
#
# We now proceed to compute gain phase solutions for our target field using the tasks [gaincal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.gaincal.html#casatasks.calibration.gaincal), [bandpass](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.bandpass.html#casatasks.calibration.bandpass), and [applycal](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.calibration.applycal.html#casatasks.calibration.applycal) as the first step in self-calibration. For a full guide on self-calibration process, please see the  [Self-calibration CASA tutorial.](https://casaguides.nrao.edu/index.php?title=VLA_Self-calibration_Tutorial-CASA6.4.1)

# %%
try:
    # In CASA
    gaincal(vis='3C129_pband_target.ms', caltable='3C129_pband_target.ScG0', field=target, solint='inf', refant='ea09',
               spw='3~8', minsnr=3.0, gaintype='G', parang=True, calmode='p')

    bandpass(vis='3C129_pband_target.ms', caltable='3C129_pband_target.ScB0', field=target, solint='inf', refant='ea09', minsnr=3.0, spw='3~8',
                    parang = True, gaintable=['3C129_pband_target.ScG0'], interp=['','','','nearest,nearestflag'])

    applycal(vis='3C129_pband_target.ms', gaintable=['3C129_pband_target.ScG0','3C129_pband_target.ScB0'], spw='3~8', applymode='calflagstrict')
except Exception as exc:
    _record_or_raise('selfcal_target', exc)

# %% [markdown]
# Having applied these gain and bandpass solutions, we will once again image the target measurement set which we now expect to have better gain solutions and consequently a better image. We do this by invoking the [tclean](https://casadocs.readthedocs.io/en/v6.2.0/api/tt/casatasks.imaging.tclean.html#casatasks.imaging.tclean) command once again.

# %%
try:
    # In CASA
    tclean(vis='3C129_pband_target.ms', imagename='3C129_clean_sc0', cell=['5.0arcsec','5.0arcsec'], imsize=[4860,4860], deconvolver='mtmfs',
             nterms=2, gridder='wproject', wprojplanes=128, stokes='I', niter=20000, spw='3~8', interactive=False, scales=[0,20,30],
             pblimit=0.01, savemodel='modelcolumn', weighting='briggs', robust=0.0)
except Exception as exc:
    _record_or_raise('tclean_clean_sc0', exc)

# %% [markdown]
# ```bash
# # In terminal
# carta 3C129_clean_sc0.image.tt0
# ```

# %% [markdown]
# On boxing and cleaning, we already notice that the imaging artifacts have reduced significantly. We also see that the target source appears to contain more structure and a greater amount of flux. Further self calibration iterations involving an amplitude & phase gain calibration, and target bandpass calibration, are all possible steps that can be explored. Example on the final improvements the self-calibration can provide is shown in Fig. 10.
#
# | *[Guide figure: 3C129_radio_gal_cselfcal0v2.png](https://casaguides.nrao.edu/index.php/File%3A3C129_radio_gal_cselfcal0v2.png)* |
# | --- |
#
# ## Appendix: Some P-band data issues you may want to know about
#
# Unfortunately, there are a few known issues with the upgraded VLA P-band observing. Most problems were discovered during the P-band commissioning period and have been fixed for newer data sets, but the archive keeps part of this history alive. Here we will go over some of those issues, and (if possible) provide ways of fixing them.
#
# ### Double data descriptor entries
#
# The data description table is part of the measurement set, and provides a link between the recorded visibilities, the spectral window information and the polarization information. For some data sets, the data description table contains two entries for each P-band spectral window, one pointing towards a circular (RL) polarization definition, and one pointing towards a linear (XY) polarization definition. A contributed task *fixlowband()* is available to recognize and fix this problem.
#
# ### Continuous Radio Frequency Interference (RFI)
#
# The wide bandwidth of the low-band receiver is (unfortunately) guaranteed to contain significant amounts of RFI. There are a few RFI sources that are active all the time, and are visible in all array configurations. The default P-band observing setup of 16 x 16 MHz tries to capture as much of the continuous RFI in as few spectral windows as possible, allowing for a simple RFI mitigation strategy in which these spectral windows (spws 1,2 and 9,10, but possibly more) can be immediately flagged.
#
# ### Two spectral window setup
#
# In the early commissioning period of the VLA upgrade, the default setup for P-band observing was to use 2 spectral windows of 1024 channels each to cover 256 MHz of bandwidth from 230 MHz to 486 MHz. However, it was noticed that strong, narrow-band RFI events were causing data to be lost for the whole spectral window in which they occurred. To make the system more robust against data loss from such events, the frequency range was divided into 16 x 16 MHz, and shifted downwards by 6 MHz to capture ever-present RFI into as few spectral windows as possible. If your data has only two P-band spectral windows, please be aware that a higher data loss due to RFI is possible. There is no way to repair this.
#
# ### Bandpass ripples
#
# Due to signal reflections in cables and within the VLA dish, sinusoidal amplitude and phase modulations are always present in P-band data. This is most easily seen in bandpass calibration plots of amplitude versus frequency. In some cases, mostly due to cable & connector problems, these modulations can be very strong (~up to 50 percent of the average amplitude level). These modulations tend not to vary over the duration of an observation and can therefore be removed through bandpass and polarization calibration. If they are found to be variable (e.g., by inspecting bandpass solutions for separate calibrator scans), the offending antenna / polarization should be flagged.
#
# ### High cross-polarization
#
# On each antenna, the P-band feed (dipole) is visually aligned with respect to the primary focus support legs. This is normally done within 5-10 degrees accuracy. On rare occasions the dipole on one antenna has accidentally rotated to much larger angles because the locking bolt on the back of the feed was not completely tightened. The result is a high cross-polarization in the baseline visibilities that include this antenna. If this is the case, it is safest to flag this data, since there is a possibility that the dipole has rotated during the observations.
#
# ### Instrumental Polarization Calibration
#
# While polarization leakage calibration has been highlighted in the past reports, it does not directly impact imaging in Stokes I and hence has been dropped from this casaguide.
#
# ## Useful links
#
# - [The EVLA Low-Band Receiver System Status & User Pages](http://www.aoc.nrao.edu/lbr)
# - [VLA Very Low Frequency Observing](https://science.nrao.edu/facilities/vla/docs/manuals/obsguide/topical-guides/vlofreq)
# - Here is a link to a script that will run this CASA guide automatically: [VLARadiogalaxy3C129P-bandcontinuumtutorial-CASA6.5.4](https://casa.nrao.edu/Data/EVLA/Pband/VLARadiogalaxy3C129P-bandcontinuumtutorial-CASA6.5.4.tar)
#
# *(Verified upstream for CASA 6.7.2)*

# %%
(WORK_DIR / 'summary.json').write_text(json.dumps(SUMMARY, indent=2, default=str), encoding='utf-8')
