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
"""Protoplanetary Disk Simulation CASA 6.6.6 (CASA Guide oldid=41893)."""

# %% [markdown]
# # Protoplanetary Disk Simulation CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [Protoplanetary Disk Simulation CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=Protoplanetary_Disk_Simulation_CASA_6.6.6&oldid=41893) (revision `oldid=41893`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

# %% [markdown]
# ## About
#
# This is an advanced simulation tutorial. New users are recommended to begin with reading the [CASA Docs pages on Simulations](https://casadocs.readthedocs.io/en/v6.6.6/notebooks/simulation.html).
#
# To create a script of the Python code on this page see [Extracting scripts from these tutorials](https://casaguides.nrao.edu/index.php/Extracting_scripts_from_these_tutorials). Since this guide is written using the default/inp/go methods of interactive casa, the extracted script must be executed interactively. It will not execute properly using execfile('myscript.py').
#
# > *Script note:* In Python/CASA 6 and `casa-rs`, each task is called directly with explicit keyword arguments rather than interactive `default()`/`inp`/`go` globals. Set `CASA_RS_TUTORIAL_ENGINE=casa` to execute the exact same calls under CASA's `casatasks`/`casatools` instead of `casars`.

# %%
import json
import os
from pathlib import Path

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE not in ("native", "casa"):
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}; expected 'native' or 'casa'")

if ENGINE == "casa":
    from casatasks import imhead, importfits, simanalyze, simobserve  # type: ignore[import-not-found]
    from casatools import image, quanta  # type: ignore[import-not-found]
else:
    from casars.tasks import imhead, importfits, simanalyze, simobserve
    from casars.tools import image, quanta

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)
ia = image()
qa = quanta()

# %% [markdown]
# ## Data
#
# For this CASA Guide we will use a protoplanetary disk model from S. Wolf.  Get the data [here](https://bulk.cv.nrao.edu/almadata/public/casaguides/sim_inputs/ppdisk672_GHz_50pc.fits). See the [Simulation Inputs](http://casaguides.nrao.edu/index.php?title=Sim_Inputs) page for this and other sample images.  *If you use this FITS data for anything more than learning CASA, please cite [Wolf & D'Angelo 2005](http://adsabs.harvard.edu/abs/2005ApJ...619.1114W).*
#
# ## Script with Explanation
#
# Set **`simobserve`** as the current task and reset all parameters.
#
# Review the image coordinate system using task `imhead`.

# %%
# This reports image header parameters in the summary dictionary / log
model_fits = "ppdisk672_GHz_50pc.fits"
header_summary = imhead(model_fits)

# %% [markdown]
# We now use the **ia** (image analysis) and **qa** (units and quantities) tools from the CASA Toolkit to find the image center.  In comparison to tasks, tools are a more advanced way of manipulating data in CASA.  You can learn more about tools using the [tool reference manual](https://casadocs.readthedocs.io/en/stable/api/casatools.html).
#
# When data are being manipulated with tools the data file must be explicitly opened and closed.

# %%
ia.open(model_fits)

# %% [markdown]
# Next, get the right ascension and declination of the image center.  We get the number of pixels along each axis using **ia.shape**.  Then, we get the RA and Dec values for the center pixel using **ia.toworld**.

# %%
axesLength = ia.shape()
# Divide the first two elements of axesLength by 2.
center_pixel = [x / 2.0 for x in axesLength[:2]]
# Feed center_pixel to ia.toworld and save the RA and Dec to ra_radians and dec_radians
(ra_radians, dec_radians) = ia.toworld(center_pixel)["numeric"][:2]
ia.close()

# %% [markdown]
# Use the **qa** tool to convert the image center from radians to sexagesimal coordinates.

# %%
ra_hms = qa.formxxx(str(ra_radians) + "rad", format="hms", prec=5)
dec_dms = qa.formxxx(str(dec_radians) + "rad", format="dms", prec=5)
print("Model center:", ra_hms, dec_dms)

# %% [markdown]
# Let's call our project "psim2".  This defines the root prefix for any output files from `simobserve`.
#
# We'll set **skymodel** to the FITS file downloaded, above, and leave all **skymodel** subparameters at their default values.  `simobserve` will create CASA image `psim2.skymodel`.
#
# We will specify the sky position for the center of the observation and set the map size to the size of the model image.  Since the model image is 2/3 arcseconds across, we should only need one pointing.  In this case, **pointingspacing** and **maptype** can be left at their default values.
#
# We do want to simulate an interferometric observation, so we set **obsmode** accordingly.  We'll set **totaltime** to a 20-minute snapshot observation.
#
# We want to use the appropriate antenna configuration for the desired angular resolution.  Configuration 20, `alma.out20.cfg`, is the largest "compact" configuration.  A list of configuration files available in CASA 6.6.6 is available [here](https://casaguides.nrao.edu/index.php/Antenna_Configurations_Models_in_CASA).
#
# We do not want to simulate observations with thermal noise in this example, so we set `thermalnoise = ''`.
#
# Now run `simobserve`.
#
# > *Headless & UTC note:* `graphics="file"` saves PNG figures without opening an interactive GUI window. When `CASA_RS_TUTORIAL_ALIGN_CASA_UTC=1` is set in `native` mode, `hourangle="35s"` compensates for CASA storing TAI under the UTC label at the 2014 reference epoch (`docs/CASA (C++) bugs.md`).

# %%
project = "psim2"
skymodel = model_fits
setpointings = True
direction = "J2000 18h00m00.031s -22d59m59.6s"
mapsize = "0.76arcsec"
obsmode = "int"
totaltime = "1200s"
antennalist = os.environ.get("CASA_RS_TUTORIAL_ANTENNALIST", "alma.out20.cfg")
thermalnoise = ""

observe_kwargs: dict[str, object] = dict(
    project=project,
    skymodel=skymodel,
    setpointings=setpointings,
    direction=direction,
    mapsize=mapsize,
    obsmode=obsmode,
    totaltime=totaltime,
    antennalist=antennalist,
    thermalnoise=thermalnoise,
    graphics="file",
    overwrite=True,
)
if ENGINE == "native" and os.environ.get("CASA_RS_TUTORIAL_ALIGN_CASA_UTC") == "1":
    observe_kwargs["hourangle"] = "35s"

simobserve(**observe_kwargs)

# %% [markdown]
# Now that we've simulated the visibility measurements, we want to generate an image from the simulated data.  **`simanalyze`** makes this easy.  We begin by setting **project** to the same prefix used in `simobserve` and setting **image** to True.
#
# We set **modelimage** to use the input FITS image when cleaning the simulated visibilities.  We set the image size to 192 pixels square.
#
# Specify the number of iterations for cleaning, with proper threshold and weighting.
#
# We'd like to calculate a difference and fidelity image, but we don't need to see the uv coverage.
#
# Plot to PNG files (`graphics="file"` for headless execution; the original guide uses `graphics="both"` interactively) with lots of messages.
#
# > *Compatibility note:* Literal `simanalyze(modelimage="ppdisk672_GHz_50pc.fits")` fails in CASA 6.7.6.14 (`Model image ... is not a readable Table`), so both engines import the FITS model via `importfits` first.
#
# Run `simanalyze`.

# %%
model_image_table = "ppdisk672_GHz_50pc.image"
importfits(fitsimage=model_fits, imagename=model_image_table, overwrite=True)

vis = project + ".alma.out20.ms"
imsize = [192, 192]
niter = 10000
threshold = "1e-7Jy"
weighting = "natural"
analyze = True
showuv = False
showresidual = True
showconvolved = True
graphics = "file"
verbose = True
overwrite = True

simanalyze(
    project=project,
    image=True,
    modelimage=model_image_table,
    vis=vis,
    imsize=imsize,
    niter=niter,
    threshold=threshold,
    weighting=weighting,
    analyze=analyze,
    showuv=showuv,
    showresidual=showresidual,
    showconvolved=showconvolved,
    graphics=graphics,
    verbose=verbose,
    overwrite=overwrite,
)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    Path(summary_path).write_text(
        json.dumps({"ra_hms": ra_hms, "dec_dms": dec_dms, "project": project}, indent=2) + "\n",
        encoding="utf-8",
    )

# %% [markdown]
# ## Simulation Output
#
# | Input:  *[Guide figure: psim2-5.4.alma.out20.skymodel.png](https://casaguides.nrao.edu/index.php/File%3Apsim2-5.4.alma.out20.skymodel.png)* | simobserve:  *[Guide figure: psim2-5.4.alma.out20.observe.png](https://casaguides.nrao.edu/index.php/File%3Apsim2-5.4.alma.out20.observe.png)* |
# | --- | --- |
# | simanalyze image:  *[Guide figure: psim2-5.4.alma.out20.image.png](https://casaguides.nrao.edu/index.php/File%3Apsim2-5.4.alma.out20.image.png)* | simanalyze output:  *[Guide figure: psim2-5.4.alma.out20.analysis.png](https://casaguides.nrao.edu/index.php/File%3Apsim2-5.4.alma.out20.analysis.png)* |
#
# ## References
#
# The following references are useful for this guide:
# - [Wolf & D'Angelo 2005](http://adsabs.harvard.edu/abs/2005ApJ...619.1114W)
# - [Tool reference manual](https://casadocs.readthedocs.io/en/v6.6.6/api/casatools.html)
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
#
# **[Return to the Main Page](https://casaguides.nrao.edu/index.php/Guide_NA_ImagingTemplate)**
