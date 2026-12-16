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
"""3C286 Band 6 Polarization Imaging (CASA Guide: 3C286_Band6Pol_Imaging, oldid=41655)."""
# %% [markdown]
# # 3C286 Band6Pol Imaging for CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [3C286 Band6Pol Imaging for CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=3C286_Band6Pol_Imaging_for_CASA_6.6.6&oldid=41655) (revision `oldid=41655`), Copyright (c) Associated Universities, Inc. / NRAO, and cross-checked against [docs/tutorial-parity/alma-3c286.md](file:///Users/brianglendenning/SoftwareProjects/casa-rs/docs/tutorial-parity/alma-3c286.md). Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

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
        gaincal,
        imfit,
        imhead,
        immath,
        imstat,
        listobs,
        tclean,
    )
else:
    from casars.tasks import (
        applycal,
        exportfits,
        gaincal,
        imfit,
        imhead,
        immath,
        imstat,
        listobs,
        plotms,
        tclean,
    )

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)

MS_PATH = "3C286_Band6_CalibratedData/3c286_Band6.pol.cal.ms"


def _rm_prefix(prefix: str) -> None:
    for match in glob.glob(f"{prefix}.*"):
        p = Path(match)
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        elif p.exists():
            p.unlink()


def _rm_path(path: str) -> None:
    p = Path(path)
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
# ## Overview
# > *Note (original guide & parity baseline): Interactive CLEAN viewer steps and CARTA polarization vector overlays are omitted in headless Python (`interactive=False` with explicit circular/box CLEAN masks). Self-calibration uses the approved 248x248 pixel grid (`cell=['0.1arcsec']`) after verifying the 250x250 dirty check, and explicitly recovers CASA's `nmajor=2` `MODEL_DATA` prediction per [docs/tutorial-parity/alma-3c286.md](file:///Users/brianglendenning/SoftwareProjects/casa-rs/docs/tutorial-parity/alma-3c286.md).*
#
# This portion of the **[3C286 Polarization](https://casaguides.nrao.edu/index.php/3C286_Polarization)** CASA Guide covers the imaging of the total intensity and polarized emission. This guide picks up where the **[Calibration](https://casaguides.nrao.edu/index.php/3C286_Band6Pol_Calibration)** section left off: right after running `split` to split off the science target from the rest of the measurement set following calibration (*3c286_Band6.pol.cal.ms* from *3C286_Band6_CalibratedData.tgz*).
#
# ## Full polarization imaging of the target
#
# Before starting the cleaning, it makes sense to check if the emission is resolved or not by plotting amplitude as a function of uv-distance. From the `plotms` amplitude vs. `uvwave` plot we see that the longest baseline is ~500 kilo-wavelengths, implying an angular resolution of ~1/500000*206265 = 0.4 arcsec (`cellsize=0.1arcsec` oversamples the beam cleanly), while the ~25 arcsec Band 6 primary beam motivates `imsize=[250, 250]`.
#
# *[Guide figure: Target_uvplot_5.4.png](https://casaguides.nrao.edu/index.php/File%3ATarget_uvplot_5.4.png)*

# %%
listobs_summary = listobs(vis=MS_PATH)

plotms(
    vis=MS_PATH,
    xaxis="uvwave",
    yaxis="amp",
    correlation="XX, YY",
    avgchannel="1000",
    avgtime="1e8",
    coloraxis="baseline",
    plotfile="3c286_amp_uvwave.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)

# %% [markdown]
# ## Initial Dirty Stokes IQUV Control (`imsize=[250, 250]`)
# We first compute a dirty `stokes="IQUV"` Briggs (`robust=0.5`) MFS cube on the 250x250 grid with `pbcor=True` (`niter=0`) to establish baseline beam, PSF, and Stokes peak parity before starting iterative phase and amplitude self-calibration on the 248x248 grid. Since 3C286 is nearly a point source, `cycleniter=10` avoids over-cleaning within any major cycle.
#
# *[Guide figure: 3c286.StokesIQUV_interactive_tclean.png](https://casaguides.nrao.edu/index.php/File%3A3c286.StokesIQUV_interactive_tclean.png)*

# %%
_rm_prefix("3c286_IQUV_dirty250")
tclean(
    vis=MS_PATH,
    imagename="3c286_IQUV_dirty250",
    cell=["0.1arcsec"],
    imsize=[250, 250],
    deconvolver="clarkstokes",
    stokes="IQUV",
    weighting="briggs",
    robust=0.5,
    pbcor=True,
    cycleniter=10,
    niter=0,
    interactive=False,
)

# %% [markdown]
# ## Self-Calibration Prep and Round 1: Initial Model and Phase Solve (`solint="300s"`)
# For telescopes with linear feeds such as ALMA, I and Q are determined by parallel-hand correlations XX and YY, while U and V are determined by cross-hand correlations XY and YX. Calibrations in I also affect Q, so Q must have a reliable model before self-calibrating I. For self-cal, a shallow initial clean (`niter=90`) inside a tight central mask (`circle[[124pix,124pix],3pix]`) excluding surrounding negative sidelobes is preferred. We then use `tclean(niter=0, calcpsf=False, calcres=False, restoration=False, savemodel='modelcolumn')` to populate `MODEL_DATA`.
#
# Each round of self-calibration follows five steps: `gaincal` -> `plotms` -> `applycal` -> `tclean` -> `imstat`. In Round 1 we start with `calmode='p'`, `refantmode='strict'`, `refant='DV23'`, and `solint='300s'` (near a target scan length).
#
# *[Guide figure: 3c286_IQUV.G1p.png](https://casaguides.nrao.edu/index.php/File%3A3c286_IQUV.G1p.png)*

# %%
_rm_prefix("3c286_IQUV_p0")
tclean(
    vis=MS_PATH,
    imagename="3c286_IQUV_p0",
    cell=["0.1arcsec"],
    imsize=[248, 248],
    deconvolver="clarkstokes",
    stokes="IQUV",
    weighting="briggs",
    robust=0.5,
    pbcor=True,
    cycleniter=10,
    niter=90,
    mask="circle[[124pix,124pix],3pix]",
    savemodel="none",
    interactive=False,
)
tclean(
    vis=MS_PATH,
    imagename="3c286_IQUV_p0",
    cell=["0.1arcsec"],
    imsize=[248, 248],
    deconvolver="clarkstokes",
    stokes="IQUV",
    weighting="briggs",
    robust=0.5,
    pbcor=True,
    niter=0,
    calcpsf=False,
    calcres=False,
    restoration=False,
    savemodel="modelcolumn",
    interactive=False,
)

_rm_path("3c286_IQUV.G1p")
gaincal(
    vis=MS_PATH,
    caltable="3c286_IQUV.G1p",
    solint="300s",
    refantmode="strict",
    refant="DV23",
    minblperant=4,
    calmode="p",
    minsnr=4,
)
plotms(
    vis="3c286_IQUV.G1p",
    xaxis="time",
    yaxis="phase",
    coloraxis="spw",
    plotfile="3c286_G1p_phase.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)
applycal(vis=MS_PATH, gaintable=["3c286_IQUV.G1p"], calwt=[False], flagbackup=False)

# %% [markdown]
# ## Self-Calibration Round 2: Short-Interval Phase Solve (`solint="30s"`)
# We run a second phase-only self-calibration round after deepening CLEAN (`niter=1000`, `savemodel='modelcolumn'`), decreasing `solint` to `30s` (`3c286_IQUV.G2p`), inspecting the solutions in `plotms`, and applying `3c286_IQUV.G2p`.
#
# *[Guide figure: 3c286_IQUV.G2p.png](https://casaguides.nrao.edu/index.php/File%3A3c286_IQUV.G2p.png)*

# %%
_rm_prefix("3c286_IQUV_p1")
tclean(
    vis=MS_PATH,
    imagename="3c286_IQUV_p1",
    cell=["0.1arcsec"],
    imsize=[248, 248],
    deconvolver="clarkstokes",
    stokes="IQUV",
    weighting="briggs",
    robust=0.5,
    pbcor=True,
    cycleniter=10,
    niter=1000,
    mask="circle[[124pix,124pix],3pix]",
    savemodel="modelcolumn",
    interactive=False,
)

_rm_path("3c286_IQUV.G2p")
gaincal(
    vis=MS_PATH,
    caltable="3c286_IQUV.G2p",
    solint="30s",
    refantmode="strict",
    refant="DV23",
    minblperant=4,
    calmode="p",
    minsnr=4,
)
plotms(
    vis="3c286_IQUV.G2p",
    xaxis="time",
    yaxis="phase",
    coloraxis="spw",
    plotfile="3c286_G2p_phase.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)
applycal(vis=MS_PATH, gaintable=["3c286_IQUV.G2p"], calwt=[False], flagbackup=False)

# %% [markdown]
# ## Self-Calibration Round 3: Amplitude + Phase Solve (`calmode="ap"`)
# Because the second phase round reduces the RMS only slightly (~0.256 -> ~0.252 mJy/beam), we next solve for both amplitude and phase (`calmode="ap"`, `3c286_IQUV.Gap`) on top of `3c286_IQUV.G2p` (explicitly triggering CASA `MODEL_DATA` prediction recovery after `nmajor=2` when running under CASA), inspect amplitude and phase solutions, and apply both tables before final imaging.
#
# *[Guide figure: 3c286_IQUV.Gap.png](https://casaguides.nrao.edu/index.php/File%3A3c286_IQUV.Gap.png)*
# *[Guide figure: 3c286_IQUV_selfcal_comparison.png](https://casaguides.nrao.edu/index.php/File%3A3c286_IQUV_selfcal_comparison.png)*

# %%
_rm_prefix("3c286_IQUV_p2")
tclean(
    vis=MS_PATH,
    imagename="3c286_IQUV_p2",
    cell=["0.1arcsec"],
    imsize=[248, 248],
    deconvolver="clarkstokes",
    stokes="IQUV",
    weighting="briggs",
    robust=0.5,
    pbcor=True,
    cycleniter=10,
    nmajor=2,
    niter=1000,
    mask="circle[[124pix,124pix],3pix]",
    savemodel="modelcolumn",
    interactive=False,
)
if ENGINE == "casa":
    # CASA 6.7.6.14 does not populate MODEL_DATA on noninteractive nmajor-capped tclean (#164).
    tclean(
        vis=MS_PATH,
        imagename="3c286_IQUV_p2",
        cell=["0.1arcsec"],
        imsize=[248, 248],
        deconvolver="clarkstokes",
        stokes="IQUV",
        weighting="briggs",
        robust=0.5,
        pbcor=True,
        niter=0,
        calcpsf=False,
        calcres=False,
        restoration=False,
        savemodel="modelcolumn",
        interactive=False,
    )

_rm_path("3c286_IQUV.Gap")
gaincal(
    vis=MS_PATH,
    caltable="3c286_IQUV.Gap",
    solint="30s",
    refantmode="strict",
    refant="DV23",
    minblperant=4,
    calmode="ap",
    minsnr=4,
    gaintable=["3c286_IQUV.G2p"],
)
plotms(
    vis="3c286_IQUV.Gap",
    xaxis="time",
    yaxis="amp",
    coloraxis="spw",
    plotfile="3c286_Gap_amp.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)
plotms(
    vis="3c286_IQUV.Gap",
    xaxis="time",
    yaxis="phase",
    coloraxis="spw",
    plotfile="3c286_Gap_phase.png",
    expformat="png",
    overwrite=True,
    showgui=False,
)
applycal(
    vis=MS_PATH,
    gaintable=["3c286_IQUV.G2p", "3c286_IQUV.Gap"],
    calwt=[False, False],
    flagbackup=False,
)

# %% [markdown]
# ## Stokes Images, Polarization Intensity, Angle, Fraction, `imfit`, and FITS Export
# With amplitude and phase self-calibration applied, the residual map reveals a secondary extended component near `[141..153, 107..119]`, so we add that clean box alongside the central circular mask (`niter=1000`, reducing the noise RMS to ~0.13 mJy/beam). We then extract Stokes I, Q, U, and V with `immath` and compute:
# - **Linear polarization intensity** ($P = \sqrt{Q^2 + U^2}$) via `immath(mode='poli')`,
# - **Polarization position angle** ($\chi = \frac{1}{2}\arctan(U/Q)$) via `immath(mode='pola', polithresh='0.2mJy/beam')` to mask pure-noise pixels below ~5$\sigma$,
# - **Fractional linear polarization** ($P/I$) via `expr='sqrt((IM1^2+IM2^2)/IM0[IM0>5e-3]^2)'` with `bunit` cleared via `imhead`.
#
# In general, few celestial sources show circular polarization (Stokes V) outside masers, so V also serves as a diagnostic of unflagged RFI or calibration residuals. Finally, we measure off-source RMS (`imstat`), fit compact 2D Gaussian components (`imfit` in `box="110,110,145,145"`), and export FITS images (`exportfits`).
#
# *[Guide figure: 3c286.StokesI_Q_U_V.image.png](https://casaguides.nrao.edu/index.php/File%3A3c286.StokesI_Q_U_V.image.png)*
# *[Guide figure: 3c286.POLI.image_POLA_vector_overlay.png](https://casaguides.nrao.edu/index.php/File%3A3c286.POLI.image_POLA_vector_overlay.png)*

# %%
_rm_prefix("3c286_IQUV_final")
tclean(
    vis=MS_PATH,
    imagename="3c286_IQUV_final",
    cell=["0.1arcsec"],
    imsize=[248, 248],
    deconvolver="clarkstokes",
    stokes="IQUV",
    weighting="briggs",
    robust=0.5,
    pbcor=True,
    cycleniter=10,
    niter=1000,
    mask=["circle[[124pix,124pix],3pix]", "box[[141pix,107pix],[153pix,119pix]]"],
    savemodel="none",
    interactive=False,
)

for stokes_plane in ("I", "Q", "U", "V"):
    out_plane = f"3c286_{stokes_plane}.image"
    _rm_path(out_plane)
    immath(
        imagename="3c286_IQUV_final.image",
        expr="IM0",
        stokes=stokes_plane,
        outfile=out_plane,
    )

_rm_path("3c286_poli.image")
immath(
    imagename=["3c286_Q.image", "3c286_U.image"],
    mode="poli",
    sigma="0.0Jy/beam",
    outfile="3c286_poli.image",
)

_rm_path("3c286_pola.image")
immath(
    imagename=["3c286_Q.image", "3c286_U.image"],
    mode="pola",
    polithresh="0.2mJy/beam",
    outfile="3c286_pola.image",
)

_rm_path("3c286_pfrac.image")
immath(
    imagename=["3c286_I.image", "3c286_Q.image", "3c286_U.image"],
    expr="sqrt((IM1^2+IM2^2)/IM0[IM0>5e-3]^2)",
    outfile="3c286_pfrac.image",
)
imhead(imagename="3c286_pfrac.image", mode="put", hdkey="bunit", hdvalue="")

_rm_path("3c286_I.fits")
exportfits(imagename="3c286_I.image", fitsimage="3c286_I.fits", overwrite=True)
_rm_path("3c286_poli.fits")
exportfits(imagename="3c286_poli.image", fitsimage="3c286_poli.fits", overwrite=True)

imstat_results: dict[str, Any] = {}
imfit_results: dict[str, Any] = {}
for label in ("I", "Q", "U", "V", "poli"):
    imname = f"3c286_{label}.image"
    imstat_results[f"{label}_offsource"] = imstat(imname, box="45,45,95,95")
    imstat_results[f"{label}_full"] = imstat(imname)
    fit = imfit(imagename=imname, box="110,110,145,145")
    comp = fit.get("results", {}).get("component0", {}) if isinstance(fit, dict) else {}
    imfit_results[label] = {
        "converged": fit.get("converged") if isinstance(fit, dict) else None,
        "flux_value": comp.get("flux", {}).get("value"),
        "flux_error": comp.get("flux", {}).get("error"),
        "peak_value": comp.get("peak", {}).get("value"),
        "shape": comp.get("shape"),
    }

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            _json_safe(
                {
                    "listobs": listobs_summary,
                    "imstat": imstat_results,
                    "imfit": imfit_results,
                }
            ),
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
