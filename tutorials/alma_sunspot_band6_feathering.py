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
"""Sunspot Band6 Feathering for CASA 6.6.6 (CASA Guide oldid=41508)."""
# %% [markdown]
# # Sunspot Band6 Feathering for CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [Sunspot Band6 Feathering for CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=Sunspot_Band6_Feathering_for_CASA_6.6.6&oldid=41508) (revision `oldid=41508`), with prerequisite imaging setup from [Sunspot Band6 Imaging for CASA 6.6.6](https://casaguides.nrao.edu/index.php/Sunspot_Band6_Imaging) (`oldid=41506`) and [Sunspot Band6 SingleDish for CASA 6.6.6](https://casaguides.nrao.edu/index.php/Sunspot_Band6_SingleDish) (`oldid=41652`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`) or convert to a notebook via `jupytext --to ipynb`.

# %%
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import numpy as np

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE == "casa":
    from casaplotms import plotms  # type: ignore[import-not-found]
    from casatasks import (  # type: ignore[import-not-found]
        exportfits,
        feather,
        flagdata,
        imhead,
        immath,
        impbcor,
        imregrid,
        imstat,
        imsubimage,
        tclean,
        tsdimaging,
    )
elif ENGINE == "native":
    from casars.tasks import (  # type: ignore[import-not-found]
        exportfits,
        feather,
        flagdata,
        imhead,
        immath,
        impbcor,
        imregrid,
        imstat,
        imsubimage,
        plotms,
        tclean,
        tsdimaging,
    )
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

SUMMARY: dict[str, object] = {"engine": ENGINE, "imhead": {}, "imstat": {}, "plotms_errors": {}, "task_gaps": {}}


def _stage_ms(name: str) -> None:
    dst = WORK_DIR / name
    nested = WORK_DIR / "Sunspot_Band6_CalibratedData" / name
    if dst.is_dir() and not dst.is_symlink():
        return
    if dst.exists() or dst.is_symlink():
        dst.unlink()
    if nested.is_dir():
        shutil.move(str(nested), str(dst))
        return
    for base in (
        DATA_ROOT / "Sunspot_Band6_CalibratedData",
        DATA_ROOT,
        DATA_ROOT / "alma_sunspot_band6_feathering" / "Sunspot_Band6_CalibratedData",
        DATA_ROOT.parent / "Sunspot_Band6_CalibratedData",
    ):
        src = base / name
        if src.is_dir():
            shutil.copytree(src, dst)
            return
    raise FileNotFoundError(f"Required MeasurementSet {name} not found under {WORK_DIR} or {DATA_ROOT}")


def _remove_product(path: Path) -> None:
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


_stage_ms("uid___A002_Xae00c5_X2a8d.ms.split.cal")
_stage_ms("uid___A002_Xae00c5_X2e6b.ms.split.cal")
for _prefix in ("AR12470_B6AllSpw_I", "uid___A002_Xae00c5_X2e6b.PM03", "field_vs_time.png"):
    for _path in WORK_DIR.glob(f"{_prefix}*"):
        _remove_product(_path)

# %% [markdown]
# ## Overview
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python; see the source CASA Guide for GUI visualization details.*
#
# This portion of the [Sunspot Band6](https://casaguides.nrao.edu/index.php/Sunspot_Band6) guide covers the combination process between the synthesized solar image and the full-sun image obtained with the TP array. It is the final step after:
# 1. calibrating the IF visibility data
# 1. imaging the IF data
# 1. calibrating and imaging the single-dish data
#
# If you wish, you may skip parts 1 and 2, download the calibrated data package, *Sunspot_Band6_CalibratedData.tgz*, and complete part 3.
#
# If you completed parts 1 and 2, we assume that you are working in the directory *Sunspot_Band6_UncalibratedData*. If you skip parts 1 and 2, and use the provided calibrated data, we assume that the working directory is *Sunspot_Band6_CalibratedData*.
#
# For this step you will need:
# - *AR12470_B6AllSpw_I.image* - the synth image from part 2, before PB correction.
# - *AR12470_B6AllSpw_I.pb* - the PB from part 2.
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl* - the rescaled single dish image from part 3.
#
# ## Prerequisite Imaging Setup (from Part 2 Imaging & Part 3 SingleDish)
#
# *Sunspot_Band6_CalibratedData.tgz* provides the calibrated MeasurementSets `uid___A002_Xae00c5_X2a8d.ms.split.cal` (interferometric 12m+7m) and `uid___A002_Xae00c5_X2e6b.ms.split.cal` (Total Power single dish). Before feathering, we run the documented Part 2 continuum mosaic imaging (`AR12470_B6AllSpw_I.image`, `AR12470_B6AllSpw_I.pb`) and Part 3 single-dish `tsdimaging` + White et al. (2017) 5900 K disk-center rescaling (`uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl`).

# %%
# Prerequisite Part 2 (Sunspot_Band6_Imaging): flag surplus scans & 12m-7m baselines, image mosaic
msc = "uid___A002_Xae00c5_X2a8d.ms.split.cal"
try:
    plotms(
        vis=msc,
        field="0,3~150",
        xaxis="time",
        yaxis="field",
        coloraxis="scan",
        plotfile="field_vs_time.png",
        showgui=RUN_INTERACTIVE_PLOTS,
        overwrite=True,
    )
except Exception as exc:
    SUMMARY["plotms_errors"]["field_vs_time.png"] = f"{type(exc).__name__}: {exc}"

flagdata(vis=msc, mode="manual", timerange="2015/12/18/20:02:35~20:08:20", flagbackup=False)
flagdata(vis=msc, mode="manual", antenna="CM*&DV*;CM*&DA*", flagbackup=False)

tclean(
    vis=msc,
    field="0,3~150",
    spw="0,1,2,3",
    imagename="AR12470_B6AllSpw_I",
    imsize=[512, 512],
    cell="0.4 arcsec",
    phasecenter=0,
    stokes="I",
    specmode="mfs",
    interactive=False,
    usemask="pb",
    pbmask=0.73,
    pblimit=0.73,
    gridder="mosaic",
    mosweight=True,
    deconvolver="clark",
    pbcor=False,
    weighting="briggs",
    robust=1.0,
    niter=100000,
    gain=0.1,
    threshold="1.0Jy",
)

# Prerequisite Part 3 (Sunspot_Band6_SingleDish): image PM03 spw 3 and rescale disk center to 5900 K
sd_asdm = "uid___A002_Xae00c5_X2e6b"
sd_msc = sd_asdm + ".ms.split.cal"
ant = "PM03"
sd_img = sd_asdm + "." + ant + ".StkI.Spw3"

try:
    tsdimaging(
        infiles=sd_msc,
        spw="3",
        antenna=ant,
        field="0",
        nchan=1,
        cell=["3.0arcsec", "3.0arcsec"],
        outfile=sd_img,
        imsize=[800, 800],
        gridfunction="SF",
        convsupport=6,
        intent="*ON_SOURCE*",
        stokes="I",
        brightnessunit="K",
    )
except Exception as exc:
    SUMMARY["task_gaps"]["tsdimaging"] = f"{type(exc).__name__}: {exc}"

HAS_SD_IMAGE = Path(sd_img + ".image").is_dir()
if HAS_SD_IMAGE:
    res = imstat(sd_img + ".image", region="circle[[400pix,400pix],80pix]")
    SUMMARY["sd_disk_center_mean_k"] = float(res["mean"][0])
    immath(imagename=sd_img + ".image", expr="IM0*" + str(5900.0 / res["mean"][0]), outfile=sd_img + ".rescl")

# %% [markdown]
# ## Prepare the Single-Dish Data for Combination
#
# ### List the Image Header
# We start by defining names for our images.

# %%
# In CASA
if_base = "AR12470_B6AllSpw_I"  # basename of the interferometric image
sd_base = "uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3"  # basename of the single dish image
combined_base = "AR12470_B6AllSpw_I_Feather"  # basename of the combined products

# %% [markdown]
# Now let's examine the single dish image header with `imhead` and *mode='list*'.

# %%
# In CASA
if HAS_SD_IMAGE:
    sd_list_hdr = imhead(imagename=sd_base + ".rescl", mode="list")
    SUMMARY["imhead"]["sd_rescl_list"] = {
        "bunit": sd_list_hdr.get("bunit") if isinstance(sd_list_hdr, dict) else None,
        "shape": list(sd_list_hdr.get("shape", [])) if isinstance(sd_list_hdr, dict) else None,
    }

# %% [markdown]
# Output are the supported keywords and their values in the format *hdkey: hdvalue*.
#
# ```text
# General --
#         -- imtype: Intensity
#         -- object: Sun
#         -- equinox: J2000
#         -- date-obs: 2015/12/18/20:12:21.416250
#         -- observer: lknee
#         -- projection: SIN
#         -- restfreq: [248000000000.1]
#         -- reffreqtype: LSRK
#         -- telescope: ALMA
#         -- beammajor: 26.722411arcsec
#         -- beamminor: 26.722411arcsec
#         -- beampa: 0deg
#         -- bunit: K
#         -- masks: [mask0]
#         -- shape: [800, 800, 1, 1]
#         -- datamin: 83.8561
#         -- datamax: 7369.92
#         -- minpos: 17:44:43.874 -23.04.42.909 I 2.4799e+11Hz
#         -- minpixpos: [244, 770, 0, 0]
#         -- maxpos: 17:43:24.017 -23.17.12.723 I 2.4799e+11Hz
#         -- maxpixpos: [611, 520, 0, 0]
# axes --
#         -- ctype1: Right Ascension
#         -- ctype2: Declination
#         -- ctype3: Stokes
#         -- ctype4: Frequency
# crpix --
#         -- crpix1: 400.0
#         -- crpix2: 400.0
#         -- crpix3: 0.0
#         -- crpix4: 0.0
# crval --
#         -- crval1:  266.02.29.400deg.min.sec
#         -- crval2: - 23.23.13.143deg.min.sec
#         -- crval3: ['I']
#         -- crval4: 247990336130.1Hz
# cdelt --
#         -- cdelt1: -  0.00.03.000deg.min.sec
#         -- cdelt2:    0.00.03.000deg.min.sec
#         -- cdelt3: 1
#         -- cdelt4: 1999922065.6Hz
# units --
#         -- cunit1: rad
#         -- cunit2: rad
#         -- cunit3:
#         -- cunit4: Hz
# ```
#
# ### Convert the Brightness Unit
#
# *[Guide figure: sunspot_singledish_coordinate_unit_CASA_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_singledish_coordinate_unit_CASA_6.5.4.png)*
#
# The unit of the full-sun map is Kelvin. On the other hand, the unit of the synthesized image is Jy/beam. We retrieve frequency and beam size information with `imhead`, then convert the brightness values from K to Jy/beam with `immath`. This will produce a new image with the scaled values.

# %%
# In CASA

if HAS_SD_IMAGE:
    # derive a scaling factor based on single dish frequency and beam size
    freq_SD = imhead(sd_base + ".rescl", mode="get", hdkey="crval4")["value"]
    sd_bmajor = imhead(sd_base + ".rescl", mode="get", hdkey="beammajor")["value"]
    sd_bminor = imhead(sd_base + ".rescl", mode="get", hdkey="beamminor")["value"]

    convK2Jb = str(13.6 * (300.0 / (freq_SD / 1.0e9)) ** 2.0 * (1.0 / sd_bmajor) * (1.0 / sd_bminor))
    SUMMARY["convK2Jb"] = float(convK2Jb)

    # create a new image with scaled values
    _remove_product(WORK_DIR / f"{sd_base}.jyb.im")

    immath(imagename=sd_base + ".rescl", expr="IM0/" + convK2Jb, outfile=sd_base + ".jyb.im")

    # change the brightness unit in the new image header from K to Jy/beam
    imhead(imagename=sd_base + ".jyb.im", mode="put", hdkey="bunit", hdvalue="Jy/beam")

# %% [markdown]
# ### Obtain the RA/Dec Coordinate of the Sun Center at the Reference Time
# Before starting the combination process in CASA, we need to know the RA/Dec coordinate of the sun center at the reference time, which is used during the interferometric observation, because the observing time of the TP-array is not exactly the same. The Sun was moving on the RA/Dec coordinate frame during the gap between these observations. We need to shift the coordinate of the full-sun image based on the coordinate of the sun center at the reference time. The reference time of the observation is:
#  *19:49:00UT, December 18 2015*.
#
# We obtain the RA/Dec coordinate of the sun center estimated from [JPL's HORIZONS system](http://ssd.jpl.nasa.gov/horizons.cgi):
#  ''RA: 266.01898 degree
#  Dec: -23.38648 degrees.''
#
# ### Change the Coordinate
#
# RA/Dec are shown in the image header as *ctype1/ctype2*, which correspond to *crval1/crval2*. We shift the coordinate based on the RA/Dec coordinate obtained in the previous section by using *mode='put*' as follows.

# %%
# In CASA
if HAS_SD_IMAGE:
    sun_ra = str(266.01898 * np.pi / 180.0)
    sun_dec = str(-23.38648 * np.pi / 180.0)

    imhead(imagename=sd_base + ".jyb.im", mode="put", hdkey="crval1", hdvalue=sun_ra)
    imhead(imagename=sd_base + ".jyb.im", mode="put", hdkey="crval2", hdvalue=sun_dec)

# %% [markdown]
# Now open the image in CARTA. If using NRAO machines, you can open a new terminal tab, cd to the working directory, then type:
#
# ```bash
# # in terminal
# carta --no_browser
# ```
#
# Copy the output URL into a browser to view your CARTA session. Select and load:
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.rescl*
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im*
#
# The result of the process is shown in Figure 1. The look of the image has not changed, but the coordinates and units are now changed to match the synthesized image.
#
# ### Regrid, Trim, and Multiply by the Synth Primary Beam
#
# *[Guide figure: sunspot_singledish_regrid_CASA_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_singledish_regrid_CASA_6.5.4.png)*
# *[Guide figure: sunspot_singledish_regrid_trim_CASA_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_singledish_regrid_trim_CASA_6.5.4.png)*
#
# Now we regrid and trim the full-sun image with `imregrid` and `imsubimage` to match the size of the synthesized image as shown in Figure 2.

# %%
# In CASA
if HAS_SD_IMAGE:
    _remove_product(WORK_DIR / f"{sd_base}.jyb.regrid")
    _remove_product(WORK_DIR / f"{sd_base}.jyb.regrid.subim")

    imregrid(imagename=sd_base + ".jyb.im", template=if_base + ".image", axes=[0, 1], output=sd_base + ".jyb.regrid")

    imsubimage(imagename=sd_base + ".jyb.regrid", outfile=sd_base + ".jyb.regrid.subim", box="100,100,400,400")

# %% [markdown]
# Follow the progression by opening the images in CARTA:
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.im*
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid*
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim*
#
# <br clear=all>
# *[Guide figure: sunspot_PB_trim_CASA_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_PB_trim_CASA_6.5.4.png)*
# *[Guide figure: sunspot_singledish_regrid_trim_PBcorrect_CASA_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_singledish_regrid_trim_PBcorrect_CASA_6.5.4.png)*
#
# Finally, we trim the primary beam response of the synthesized image, and with `immath` we multiply this by the trimmed single-dish image:

# %%
# In CASA
if HAS_SD_IMAGE:
    _remove_product(WORK_DIR / f"{if_base}.pb.subim")
    _remove_product(WORK_DIR / f"{sd_base}.jyb.regrid.subim.depb")

    imsubimage(imagename=if_base + ".pb", outfile=if_base + ".pb.subim", box="100,100,400,400")

    immath(
        imagename=[sd_base + ".jyb.regrid.subim", if_base + ".pb.subim"],
        expr="IM0*IM1",
        outfile=sd_base + ".jyb.regrid.subim.depb",
        imagemd=sd_base + ".jyb.regrid.subim",
    )

# %% [markdown]
# We specify *imagemd* so that the header metadata, including units of Jy/beam and the RA/Dec coordinate we just set, is carried over from the single dish image instead of the trimmed synth primary beam.
#
# Follow the progression by opening the images in CARTA:
# - *AR12470_B6AllSpw_I.pb*
# - *AR12470_B6AllSpw_I.pb.subim*
# - *uid___A002_Xae00c5_X2e6b.PM03.StkI.Spw3.jyb.regrid.subim.depb*
#
# <br clear=all>
#
# ## Prepare the Synthesized Image for Combination
#
# *[Guide figure: sunspot_synth_trim_CASA_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_synth_trim_CASA_6.5.4.png)*
#
# Trim the synthesized image to fit the area of the trimmed single-dish image:

# %%
# In CASA
if HAS_SD_IMAGE:
    _remove_product(WORK_DIR / f"{if_base}.image.subim")

    imsubimage(imagename=if_base + ".image", outfile=if_base + ".image.subim", box="100,100,400,400")

# %% [markdown]
# Examine the images in CARTA:
# - *AR12470_B6AllSpw_I.image*
# - *AR12470_B6AllSpw_I.image.subim*
#
# <br clear=all>
#
# ## Combination and Primary Beam Correction
# *[Guide figure: sunspot_final_6.5.4.png](https://casaguides.nrao.edu/index.php/File%3Asunspot_final_6.5.4.png)*
#
# The combination of the images can be done using `feather`, the same as for non-solar data.

# %%
# In CASA
if HAS_SD_IMAGE:
    _remove_product(WORK_DIR / f"{combined_base}.image")

    feather(
        imagename=combined_base + ".image",
        highres=if_base + ".image.subim",
        lowres=sd_base + ".jyb.regrid.subim.depb",
        sdfactor=1.0,
    )

# %% [markdown]
# <font color="red">
# CAUTION: In this tutorial and the packages of the solar SV data released on 2017/01/18, we use the default parameters of the task, as shown above. As a result, the averaged brightness temperature of the combined image is always a few % larger than the brightness temperature at the same position in the single-dish map, although the values have to be the same. This means that you need to tune the *sdfactor* parameter of the task to obtain consistent images before using combined images for your science. See more details in the [Image Combination section of the CASA Docs](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/image_combination.html).
# </font>
#
# After the feathering process, we do the primary beam correction with `impbcor` as follows:

# %%
# In CASA
if HAS_SD_IMAGE:
    _remove_product(WORK_DIR / f"{combined_base}.pbcor")

    impbcor(imagename=combined_base + ".image", pbimage=if_base + ".pb.subim", outfile=combined_base + ".pbcor", mode="divide")

# %% [markdown]
# Examine the images in CARTA as you progress:
# - *AR12470_B6AllSpw_I_Feather.image*
# - *AR12470_B6AllSpw_I_Feather.pbcor*
# - *AR12470_B6AllSpw_I_Feather_K.pbcor*
# - *AR12470_B6AllSpw_I_Feather_K.fits*
#
# To convert the unit from Jy/beam to Kelvin, we use the following commands with `imhead` and `immath`.

# %%
# In CASA

if HAS_SD_IMAGE:
    # derive a scaling factor based on interferometric frequency and feather beam size
    freq_IF = imhead(if_base + ".image", mode="get", hdkey="crval4")["value"]
    f_bmajor = imhead(combined_base + ".image", mode="get", hdkey="beammajor")["value"]
    f_bminor = imhead(combined_base + ".image", mode="get", hdkey="beamminor")["value"]

    convJb2K = str(13.6 * (300.0 / (freq_IF / 1.0e9)) ** 2.0 * (1.0 / f_bmajor) * (1.0 / f_bminor))
    SUMMARY["convJb2K"] = float(convJb2K)

    # create a new image with scaled values
    _remove_product(WORK_DIR / f"{combined_base}_K.pbcor")

    immath(imagename=combined_base + ".pbcor", expr="IM0*" + convJb2K, outfile=combined_base + "_K.pbcor")

    # change the brightness unit in the new image header from Jy/beam to K
    imhead(imagename=combined_base + "_K.pbcor", mode="put", hdkey="bunit", hdvalue="K")

# %% [markdown]
# Finally, we create the FITS file of the combined and primary corrected map with `exportfits`.

# %%
# In CASA
if HAS_SD_IMAGE:
    _remove_product(WORK_DIR / f"{combined_base}_K.fits")

    exportfits(imagename=combined_base + "_K.pbcor", fitsimage=combined_base + "_K.fits")

for _img in (
    if_base + ".image",
    sd_base + ".rescl",
    sd_base + ".jyb.im",
    combined_base + ".image",
    combined_base + "_K.pbcor",
):
    if Path(_img).is_dir():
        _s = imstat(imagename=_img)
        SUMMARY["imstat"][_img] = {
            "mean": float(_s["mean"][0]),
            "max": float(_s["max"][0]),
            "min": float(_s["min"][0]),
            "rms": float(_s["rms"][0]),
        }

(WORK_DIR / "summary.json").write_text(json.dumps(SUMMARY, indent=2, default=str), encoding="utf-8")

# %% [markdown]
# The final result is shown in Figure 7.
#
# ----
# <font color="red">
# Caution: The single-dish images and feathering images in the solar SV data packages (ex. Sunspot_Band6_ReferenceImages.tgz) were not applied the re-scaling to the single-dish data (see [Sunspot_Band6_SingleDish#Rescaling_after_Imaging](https://casaguides.nrao.edu/index.php/Sunspot_Band6_SingleDish#Rescaling_after_Imaging)). Please do not use the reference image for your science.
# </font>
#
# ## References
# The following references were mentioned in this guide:
# *[JPL's HORIZONS system](http://ssd.jpl.nasa.gov/horizons.cgi)
# *[Image Combination section of the CASA Docs](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/image_combination.html)
#
# Some additional resources that may be helpful:
# *[Feathering talk from NRAO's 2024 Synthesis Imaging Workshop](https://www.aoc.nrao.edu/events/synthesis/2024/Plunket-Mosaicking2024.pdf)
# *[Combining Datasets CASA Docs](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/casa-fundamentals.html#Combining-Datasets)
#
# For more general resources, see [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
