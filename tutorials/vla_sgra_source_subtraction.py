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
"""VLA Source Subtraction Topical Guide-CASA6.7.2 (CASA Guide oldid=42447)."""
# %% [markdown]
# # VLA Source Subtraction Topical Guide-CASA6.7.2
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [VLA Source Subtraction Topical Guide-CASA6.7.2](https://casaguides.nrao.edu/index.php?title=VLA_Source_Subtraction_Topical_Guide-CASA6.7.2&oldid=42447) (revision `oldid=42447`), Copyright (c) Associated Universities, Inc. / NRAO, and cross-checked against [docs/tutorial-parity/vla-source-subtraction.md](file:///Users/brianglendenning/SoftwareProjects/casa-rs/docs/tutorial-parity/vla-source-subtraction.md). Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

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
    from casatasks import ft, imfit, imhead, listobs, tclean, uvsub  # type: ignore[import-not-found]
    from casatools import componentlist  # type: ignore[import-not-found]
else:
    from casars.tasks import ft, imfit, imhead, listobs, plotms, tclean, uvsub
    from casars.tools import componentlist

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)

CONFIGS = ("A", "B", "C")
SUBTRACT_FLUXES_JY = {"A": 0.713, "B": 0.691, "C": 1.314}
SUBTRACT_NITERS = {"A": 500, "B": 500, "C": 200}
SGRA_DIR = "J2000 17:45:40.039 -29.00.28.05"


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
# ## Introduction
# > *Note (original guide): CARTA interactive visualization steps are omitted in headless Python; see the source CASA Guide for GUI viewer details.*
#
# Observers may find on occasion that the emission of one source overlaps with that of nearby sources, or a source in the field dominates emission. This overlap can present analytical challenges if the nearby sources, which are the targets of interest, become obscured or limit the achievable dynamic range. These problems may arise when observing crowded fields or very bright objects. By modelling the emission of the obscuring source, or sources, one can then subtract it from the dataset and thus disentangle the emission.
#
# In this tutorial we will subtract the variable and unresolved point source of Sgr A*, the central supermassive black hole of our Milky Way. The dataset used was obtained in a monitoring campaign that includes observations from three different configurations of the VLA. In the final section we will show how to insert back into the dataset a model of the subtracted source.
#
# ## The Data
# We will be removing the point source from three different S-band datasets obtained in the A, B, and C configurations, from the [NRAO Monitoring of the Galactic Center/G2 Cloud Encounter](https://science.nrao.edu/science/service-observing). The calibrated MeasurementSets (`VLA-SgrA-Sband-Aconfig.ms`, `VLA-SgrA-Sband-Bconfig.ms`, `VLA-SgrA-Sband-Cconfig.ms`) have already been split out in `VLA-combination-SgrA-files.tar.gz`.
#
# ## Initial Imaging and Inspection
# As a first step, let's inspect each dataset with `listobs` and plot the UV coverage (`Vwave` vs `Uwave`) using `plotms`.
#
# *[Guide figures: UvAconfig_CASA6.7.2.png, UvBconfig_CASA6.7.2.png, UvCconfig_CASA6.7.2.png](https://casaguides.nrao.edu/index.php/File%3AUvAconfig_CASA6.7.2.png)*

# %%
listobs_summaries: dict[str, Any] = {}
for cfg in CONFIGS:
    ms_name = f"VLA-SgrA-Sband-{cfg}config.ms"
    listobs_summaries[cfg] = listobs(vis=ms_name)
    plotms(
        vis=ms_name,
        xaxis="Uwave",
        yaxis="Vwave",
        plotfile=f"SgrA_{cfg}_uvwave.png",
        expformat="png",
        overwrite=True,
        showgui=False,
    )

listobs_summary = listobs_summaries["A"]

# %% [markdown]
# Next we create initial `1280x1280` (`cell='0.1arcsec'`, `weighting='briggs'`, `robust=0`, `niter=1000`) MFS images for the A, B, and C configurations and inspect their headers with `imhead`.
#
# *[Guide figures: SgrA_AonlyCASA6.4.png, SgrA_BonlyCASA6.4.png, SgrA_ConlyCASA6.4.png](https://casaguides.nrao.edu/index.php/File%3ASgrA_AonlyCASA6.4.png)*

# %%
imheads: dict[str, Any] = {}
for cfg in CONFIGS:
    ms_name = f"VLA-SgrA-Sband-{cfg}config.ms"
    img_prefix = f"SgrA-{cfg}only"
    _rm_prefix(img_prefix)
    tclean(
        vis=ms_name,
        imagename=img_prefix,
        field="J1745-2900",
        specmode="mfs",
        cell="0.1arcsec",
        imsize=[1280, 1280],
        niter=1000,
        weighting="briggs",
        robust=0,
        interactive=False,
    )
    imheads[img_prefix] = imhead(f"{img_prefix}.image")

# %% [markdown]
# ## PART II: Removal of the Variable Sgr A* Point Source
# To start, we create a component list for each dataset that includes only a point source at the position of Sgr A*. First we find the position and peak flux of the central source by fitting a 2D Gaussian to the highest-resolution A-configuration image (`box='630,620,650,660'`) using `imfit`.

# %%
fit_sgra = imfit(imagename="SgrA-Aonly.image", box="630,620,650,660")
comp0 = fit_sgra["results"]["component0"]

# %% [markdown]
# Because Sgr A* is variable across epochs/configurations, we create a point-source component list at `J2000 17:45:40.039 -29.00.28.05` using the measured fluxes (`0.713` Jy for A-config, `0.691` Jy for B-config, `1.314` Jy for C-config), predict each model into working copies (`VLA-SgrA-Sband-{A,B,C}config-sub.ms`) with `ft(usescratch=True)`, subtract `MODEL_DATA` from the visibilities with `uvsub`, and re-image (`SgrA-Aonly-noPNT` with `niter=500`, `SgrA-Bonly-noPNT` with `niter=500`, and `SgrA-Conly-noPNT` with `niter=200`).
#
# *[Guide figures: SgrA_Aconfig_noPNTCASA6.4.png, SgrA_Bconfig_noPNTCASA6.4.png, SgrA_Cconfig_noPNTCASA6.4.png](https://casaguides.nrao.edu/index.php/File%3ASgrA_Aconfig_noPNTCASA6.4.png)*

# %%
for cfg in CONFIGS:
    src_ms = f"VLA-SgrA-Sband-{cfg}config.ms"
    sub_ms = f"VLA-SgrA-Sband-{cfg}config-sub.ms"
    cl_name = f"component-SgrA-{cfg}.cl"
    _rm_dir(sub_ms)
    _rm_dir(cl_name)
    shutil.copytree(src_ms, sub_ms)

    cl = componentlist()
    cl.addcomponent(flux=SUBTRACT_FLUXES_JY[cfg], fluxunit="Jy", shape="point", dir=SGRA_DIR)
    cl.rename(cl_name)
    cl.done()

    ft(vis=sub_ms, complist=cl_name, usescratch=True)
    uvsub(vis=sub_ms)

    no_pnt_prefix = f"SgrA-{cfg}only-noPNT"
    _rm_prefix(no_pnt_prefix)
    tclean(
        vis=sub_ms,
        imagename=no_pnt_prefix,
        field="J1745-2900",
        datacolumn="corrected",
        specmode="mfs",
        cell="0.1arcsec",
        imsize=[1280, 1280],
        niter=SUBTRACT_NITERS[cfg],
        weighting="briggs",
        robust=0,
        interactive=False,
    )

# %% [markdown]
# As expected, the images without the point sources look similar to the initial images, but with the central Sgr A* point source cleanly removed.
#
# ## PART III: Inserting an Artificial 1 Jy Point Source for Sgr A*
# We can add a point source with a canonical flux density of 1 Jy to bring back Sgr A* across epochs. We create a 1 Jy point-source component list (`component-SgrA.cl`) at the previously derived position, use `ft` to attach the model to copies (`VLA-SgrA-Sband-{A,B,C}config-addPNT.ms`), call `uvsub(reverse=True)` to add `MODEL_DATA` back to the corrected visibilities, and image down to `threshold='5mJy'` (`niter=5000`, `GC-addPNT-{A,B,C}`).
#
# *[Guide figure: GC-addPNT_CASA6.4.png](https://casaguides.nrao.edu/index.php/File%3AGC-addPNT_CASA6.4.png)*

# %%
_rm_dir("component-SgrA.cl")
cl = componentlist()
cl.addcomponent(flux=1, fluxunit="Jy", shape="point", dir=SGRA_DIR)
cl.rename("component-SgrA.cl")
cl.done()

for cfg in CONFIGS:
    sub_ms = f"VLA-SgrA-Sband-{cfg}config-sub.ms"
    add_ms = f"VLA-SgrA-Sband-{cfg}config-addPNT.ms"
    _rm_dir(add_ms)
    shutil.copytree(sub_ms, add_ms)
    ft(vis=add_ms, complist="component-SgrA.cl", usescratch=True)
    uvsub(vis=add_ms, reverse=True)

    add_prefix = f"GC-addPNT-{cfg}"
    _rm_prefix(add_prefix)
    tclean(
        vis=[add_ms],
        imagename=add_prefix,
        field="J1745-2900",
        datacolumn="corrected",
        specmode="mfs",
        cell="0.1arcsec",
        imsize=[1280, 1280],
        niter=5000,
        threshold="5mJy",
        weighting="briggs",
        robust=0,
        interactive=False,
    )

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps(
            _json_safe(
                {
                    "listobs": listobs_summary,
                    "listobs_configs": listobs_summaries,
                    "imfit_sgra": {
                        "converged": fit_sgra.get("converged"),
                        "flux_value": comp0.get("flux", {}).get("value"),
                        "flux_error": comp0.get("flux", {}).get("error"),
                        "peak_value": comp0.get("peak", {}).get("value"),
                        "shape": comp0.get("shape"),
                    },
                }
            ),
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
