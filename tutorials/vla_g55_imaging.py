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
"""VLA CASA Imaging-CASA6.5.4 (CASA Guide oldid=36701)."""
# %% [markdown]
# # VLA CASA Imaging-CASA6.5.4
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [VLA CASA Imaging-CASA6.5.4](https://casaguides.nrao.edu/index.php?title=VLA_CASA_Imaging-CASA6.5.4&oldid=36701) (revision `oldid=36701`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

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
    from casatasks import imhead, immath, impbcor, imstat, listobs, tclean, widebandpbcor  # type: ignore[import-not-found]
else:
    from casars.tasks import imhead, immath, impbcor, imstat, listobs, tclean, widebandpbcor

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)

MS_PATH = "SNR_G55_10s.calib.ms"
RUN_ASP = os.environ.get("CASA_RS_TUTORIAL_RUN_ASP") == "1"


def _rm_prefix(prefix: str) -> None:
    for match in glob.glob(f"{prefix}.*"):
        p = Path(match)
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        elif p.exists():
            p.unlink()


def _rm_dir(path: str) -> None:
    shutil.rmtree(path, ignore_errors=True)


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if hasattr(value, "tolist"):
        return _json_safe(value.tolist())
    return value


# %% [markdown]
# ## Imaging
# > *Note (original guide): CARTA interactive display commands are omitted in headless Python; see the source CASA Guide for GUI visualization details. `outliers.txt` is written directly from the guide's outlier specification because the upstream script tarball ships a corrupted archive in `outliers.txt`.*
#
# This tutorial provides guidance on imaging procedures in CASA. It covers basic continuum cleaning and the influence of image weights, as well as wide-band and wide-field imaging techniques, multi-scale clean, an outlier field setup, primary beam correction, ASP-Clean, and conversion from Jy/beam to main-beam brightness temperature (K).
#
# We utilize data taken with the Karl G. Jansky Very Large Array of the supernova remnant G055.7+3.4 in D-configuration across the 1–2 GHz L-band (`SNR_G55_10s.calib.ms`). First we inspect the calibrated MeasurementSet with `listobs`.

# %%
listobs_summary = listobs(vis=MS_PATH)

# %% [markdown]
# ## The CLEAN Algorithm and Dirty / Regular CLEAN Images
# The "dirty" image is formed by Fourier inversion of the sampled visibility data (`niter=0`). With an assumed synthesized beam ~46 arcsec in L-band D-configuration, we choose `cell='8arcsec'` and `imsize=1280` with `pblimit=-0.01` so that wide-field outlier sources outside the 28 arcmin primary beam FWHM are included.

# %%
_rm_prefix("SNR_G55_10s.dirty")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.dirty",
    imsize=1280,
    cell="8arcsec",
    pblimit=-0.01,
    niter=0,
    stokes="I",
    savemodel="modelcolumn",
    interactive=False,
)

# %% [markdown]
# Now we run standard HögboM CLEAN for `niter=1000`, `niter=10000`, and an explicit major-cycle cap (`nmajor=4`) to compare residual depth and dynamic range.

# %%
_rm_prefix("SNR_G55_10s.Reg.Clean.niter1K")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.Reg.Clean.niter1K",
    imsize=1280,
    cell="8arcsec",
    pblimit=-0.01,
    niter=1000,
    savemodel="modelcolumn",
    interactive=False,
)

_rm_prefix("SNR_G55_10s.Reg.Clean.niter10K")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.Reg.Clean.niter10K",
    imsize=1280,
    cell="8arcsec",
    pblimit=-0.01,
    niter=10000,
    savemodel="modelcolumn",
    interactive=False,
)

_rm_prefix("SNR_G55_10s.Reg.Clean.nmajor4")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.Reg.Clean.nmajor4",
    imsize=1280,
    cell="8arcsec",
    pblimit=-0.01,
    nmajor=4,
    niter=10000,
    savemodel="modelcolumn",
    interactive=False,
)

# %% [markdown]
# ## Visibility Weighting Schemes
# Weighting alters the synthesized beam shape, sidelobe structure, and point-source sensitivity. Here we compare `natural`, `uniform`, and `briggs` (`robust=0.0`) on `imsize=540`, `threshold='0.15mJy'`, and `niter=1000`.

# %%
_rm_prefix("SNR_G55_10s.natural")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.natural",
    weighting="natural",
    imsize=540,
    cell="8arcsec",
    pblimit=-0.01,
    niter=1000,
    interactive=False,
    threshold="0.15mJy",
    savemodel="modelcolumn",
)

_rm_prefix("SNR_G55_10s.uniform")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.uniform",
    weighting="uniform",
    imsize=540,
    cell="8arcsec",
    pblimit=-0.01,
    niter=1000,
    interactive=False,
    threshold="0.15mJy",
    savemodel="modelcolumn",
)

_rm_prefix("SNR_G55_10s.briggs")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.briggs",
    weighting="briggs",
    robust=0.0,
    imsize=540,
    cell="8arcsec",
    pblimit=-0.01,
    niter=1000,
    interactive=False,
    threshold="0.15mJy",
    savemodel="modelcolumn",
)

# %% [markdown]
# ## Extended Sources, W-Projection, and Multi-Term Multi-Frequency Synthesis
# Extended supernova remnant emission benefits from `deconvolver='multiscale'` (`scales=[0,6,10,30,60]`, `smallscalebias=0.9`), wide-field non-coplanar sky curvature benefits from `gridder='wproject'` (`wprojplanes=-1`), and wide 1 GHz L-band fractional bandwidth benefits from `deconvolver='mtmfs'` (`nterms=2`). We also test their combination (`ms.MTMFS.wProj`) and Adaptive Scale Pixel deconvolution (`deconvolver='asp'` and `wProj.ASP`).

# %%
_rm_prefix("SNR_G55_10s.MultiScale")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.MultiScale",
    deconvolver="multiscale",
    scales=[0, 6, 10, 30, 60],
    smallscalebias=0.9,
    imsize=1280,
    cell="8arcsec",
    pblimit=-0.01,
    niter=1000,
    weighting="briggs",
    stokes="I",
    robust=0.0,
    interactive=False,
    threshold="0.12mJy",
    savemodel="modelcolumn",
)

_rm_prefix("SNR_G55_10s.wProj")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.wProj",
    gridder="wproject",
    wprojplanes=-1,
    deconvolver="multiscale",
    scales=[0, 6, 10, 30, 60],
    smallscalebias=0.9,
    imsize=1280,
    cell="8arcsec",
    pblimit=-0.01,
    niter=1000,
    weighting="briggs",
    stokes="I",
    robust=0.0,
    interactive=False,
    threshold="0.15mJy",
    savemodel="modelcolumn",
)

_rm_prefix("SNR_G55_10s.ms.MTMFS")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.ms.MTMFS",
    gridder="standard",
    imsize=1280,
    cell="8arcsec",
    specmode="mfs",
    deconvolver="mtmfs",
    nterms=2,
    scales=[0, 6, 10, 30, 60],
    smallscalebias=0.9,
    interactive=False,
    niter=1000,
    weighting="briggs",
    pblimit=-0.01,
    stokes="I",
    threshold="0.15mJy",
    savemodel="modelcolumn",
)

_rm_prefix("SNR_G55_10s.ms.MTMFS.wProj")
tclean(
    vis=MS_PATH,
    imagename="SNR_G55_10s.ms.MTMFS.wProj",
    gridder="wproject",
    wprojplanes=-1,
    pblimit=-0.01,
    imsize=1280,
    cell="8arcsec",
    specmode="mfs",
    deconvolver="mtmfs",
    nterms=2,
    scales=[0, 6, 10, 30, 60],
    smallscalebias=0.9,
    interactive=False,
    niter=1000,
    weighting="briggs",
    stokes="I",
    threshold="0.15mJy",
    savemodel="modelcolumn",
)

# %% [markdown]
# ## Imaging Outlier Fields
# When strong sources lie outside a compact main image (`640x640`), we can supply `outlierfile='outliers.txt'` to image and deconvolve the outlier fields (`Outlier1`, `Outlier2`) jointly with the main field.

# %%
Path("outliers.txt").write_text(
    "\n".join(
        [
            "#content of outliers.txt",
            "#outlier field1",
            "imagename=Outlier1",
            "imsize=[320,320]",
            "phasecenter = J2000 19:23:27.693 22.37.37.180",
            "#outlier field2",
            "imagename=Outlier2",
            "imsize=[320,320]",
            "phasecenter = J2000 19:25:46.888 21.22.03.365",
            "",
        ]
    ),
    encoding="utf-8",
)
_rm_prefix("SNR.MS.MFS-Main")
_rm_prefix("Outlier1")
_rm_prefix("Outlier2")
tclean(
    vis=MS_PATH,
    imagename="SNR.MS.MFS-Main",
    outlierfile="outliers.txt",
    imsize=[640, 640],
    cell="8arcsec",
    deconvolver="multiscale",
    scales=[0, 6, 10, 30, 60],
    smallscalebias=0.9,
    interactive=False,
    niter=1000,
    weighting="briggs",
    robust=0,
    stokes="I",
    threshold="0.15mJy",
    savemodel="modelcolumn",
    pblimit=-0.01,
)

# %% [markdown]
# ## Primary Beam Correction and ASP-Clean
# We apply standard primary-beam correction to the Multi-Scale image using `impbcor` and wideband spectral primary-beam correction to the MT-MFS W-Projection Taylor-term maps using `widebandpbcor`.
#
# > *Note:* The guide's experimental `deconvolver='asp'` examples (`SNR_G55_10s.ASP` and `SNR_G55_10s.wProj.ASP`) are gated behind `CASA_RS_TUTORIAL_RUN_ASP=1` because native `tclean` intentionally rejects `deconvolver='asp'` as unimplemented (#223; see `docs/tutorial-parity/README.md`). Under `ENGINE == "native"`, we verify that expected refusal unless `CASA_RS_TUTORIAL_RUN_ASP=1` is explicitly set.

# %%
_rm_dir("SNR_G55_10s.MS.pbcorr.image")
impbcor(
    imagename="SNR_G55_10s.MultiScale.image",
    pbimage="SNR_G55_10s.MultiScale.pb",
    outfile="SNR_G55_10s.MS.pbcorr.image",
    overwrite=True,
)

_rm_prefix("SNR_G55_10s.ms.MTMFS.wProj.pbcor")
widebandpbcor(
    vis=MS_PATH,
    imagename="SNR_G55_10s.ms.MTMFS.wProj",
    nterms=2,
    action="pbcor",
    pbmin=0.2,
    spwlist=[0, 1, 2, 3],
    weightlist=[0.5, 1.0, 0, 1.0],
    chanlist=[25, 25, 25, 25],
    threshold="0.6mJy",
)

if RUN_ASP:
    _rm_prefix("SNR_G55_10s.ASP")
    tclean(
        vis=MS_PATH,
        imagename="SNR_G55_10s.ASP",
        deconvolver="asp",
        fusedthreshold=0.0001,
        largestscale=-1,
        imsize=1280,
        cell="8arcsec",
        pblimit=-0.01,
        niter=1000,
        weighting="briggs",
        stokes="I",
        robust=0.0,
        interactive=False,
        threshold="0.12mJy",
        savemodel="modelcolumn",
    )

    _rm_prefix("SNR_G55_10s.wProj.ASP")
    tclean(
        vis=MS_PATH,
        imagename="SNR_G55_10s.wProj.ASP",
        gridder="wproject",
        wprojplanes=-1,
        deconvolver="asp",
        fusedthreshold=0.0,
        largestscale=-1,
        imsize=1280,
        cell="8arcsec",
        pblimit=-0.01,
        niter=1000,
        weighting="briggs",
        stokes="I",
        robust=0.0,
        interactive=False,
        threshold="0.15mJy",
        savemodel="modelcolumn",
    )
elif ENGINE == "native":
    try:
        tclean(
            vis=MS_PATH,
            imagename="SNR_G55_10s.ASP",
            deconvolver="asp",
            fusedthreshold=0.0001,
            largestscale=-1,
            imsize=1280,
            cell="8arcsec",
            pblimit=-0.01,
            niter=1000,
            weighting="briggs",
            stokes="I",
            robust=0.0,
            interactive=False,
            threshold="0.12mJy",
            savemodel="modelcolumn",
        )
    except Exception as exc:
        if "#223" not in str(exc):
            raise
    else:
        raise AssertionError("Expected native tclean to reject deconvolver='asp' (#223)")

# %% [markdown]
# ## Image Header Inspection and Brightness Temperature Conversion
# Finally, we inspect the image header with `imhead` (`mode='summary'` and `mode='list'`), convert `SNR_G55_10s.ms.MTMFS.wProj.image.tt0` from Jy/beam to main-beam brightness temperature $T = 1.222 \times 10^6 \frac{S}{\nu^2 \theta_{\mathrm{maj}} \theta_{\mathrm{min}}}$ using `immath`, and update its `bunit` keyword to `'K'` via `imhead`.

# %%
head_summary = imhead(imagename="SNR_G55_10s.ms.MTMFS.wProj.image.tt0", mode="summary")
head_list = imhead(imagename="SNR_G55_10s.ms.MTMFS.wProj.image.tt0", mode="list")

_rm_dir("SNR_G55_10s.ms.MTMFS.wProj.image.tt0-Tb")
immath(
    imagename="SNR_G55_10s.ms.MTMFS.wProj.image.tt0",
    mode="evalexpr",
    expr="1.222e6*IM0/1.579^2/(29.30*29.03)",
    outfile="SNR_G55_10s.ms.MTMFS.wProj.image.tt0-Tb",
)
imhead(
    imagename="SNR_G55_10s.ms.MTMFS.wProj.image.tt0-Tb",
    mode="put",
    hdkey="bunit",
    hdvalue="K",
)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            _json_safe(
                {
                    "listobs": listobs_summary,
                    "imhead_summary": head_summary,
                    "imstat_tb": imstat("SNR_G55_10s.ms.MTMFS.wProj.image.tt0-Tb"),
                    "imstat_pbcorr": imstat("SNR_G55_10s.MS.pbcorr.image"),
                }
            ),
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
