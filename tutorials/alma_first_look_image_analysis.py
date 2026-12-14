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
"""First Look at Image Analysis CASA 6.6.6 (CASA Guide oldid=41803)."""

# %% [markdown]
# # First Look at Image Analysis CASA 6.6.6
#
# > **Source attribution:** Explanatory prose and scientific workflow adapted from the NRAO CASA Guide [First Look at Image Analysis CASA 6.6.6](https://casaguides.nrao.edu/index.php?title=First_Look_at_Image_Analysis_CASA_6.6.6&oldid=41803) (revision `oldid=41803`), Copyright (c) Associated Universities, Inc. / NRAO. Run directly with `python` (defaults to `casars`; set `CASA_RS_TUTORIAL_ENGINE=casa` to run under CASA 6.7.6.14) or convert to a notebook via `jupytext --to ipynb`.

# %%
import json
import os
import shutil
from pathlib import Path
from typing import Any

ENGINE = os.environ.get("CASA_RS_TUTORIAL_ENGINE", "native").lower()
if ENGINE not in ("native", "casa"):
    raise ValueError(f"Unsupported CASA_RS_TUTORIAL_ENGINE={ENGINE!r}; expected 'native' or 'casa'")

if ENGINE == "casa":
    from casatasks import exportfits, imhead, immoments, imstat  # type: ignore[import-not-found]
else:
    from casars.tasks import exportfits, imhead, immoments, imstat

WORK_DIR = Path(os.environ.get("CASA_RS_TUTORIAL_WORK_DIR", ".")).resolve()
os.chdir(WORK_DIR)


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if hasattr(value, "tolist"):
        return _json_safe(value.tolist())
    return value


# %% [markdown]
# ## About this Guide
# > *Note (original guide): CARTA / interactive viewer setup omitted in headless Python; see the source CASA Guide for GUI visualization details.*
#
# The prior First Look tutorials provided us with a spectral line data cube and a continuum image, and we pick up here where [First Look at Line Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Line_Imaging) left off.  Next we'd like to
# understand some of the properties of the images that we have produced.
#
# In case you don't have the images from the first tutorials handy, let's start by copying the image files from the working directory in the full data package (download instructions are at [First Look at Imaging](https://casaguides.nrao.edu/index.php/First_Look_at_Imaging)) to our current directory:
#
# ```bash
# # In bash - ignore these out if you want to use your own images from completing the line imaging tutorial
# rm -rf twhya_cont.image
# cp -r ../working/twhya_cont.image .
# rm -rf twhya_n2hp.image
# cp -r ../working/twhya_n2hp.image .
# ```
#
# You can also simply download them with your browser at https://bulk.cv.nrao.edu/almadata/public/casaguides/FirstLook_TWHya_Band7_6.6.6/twhya_cont.image and https://bulk.cv.nrao.edu/almadata/public/casaguides/FirstLook_TWHya_Band7_6.6.6/twhya_n2hp.image .
#
# If you do have images from the prior tutorials, you'll want fifth_image.image (our best continuum image) from the self-cal tutorial, which you will substitute for twhya_cont.image in the commands here, and twhya_n2hp.image from the spectral line imaging tutorial.
#
# Recall that we orient ourselves with measurement sets (UV data) using the `listobs` task.
# For images, an analogous way to get basic header information is to use the `imhead` task.

# %%
imhead_cont = imhead("twhya_cont.image")
imhead_n2hp = imhead("twhya_n2hp.image")

# %% [markdown]
# CASA prints the image header information to the logger:
#
# ```text
# imhead::::casa  ##########################################
# imhead::::casa  ##### Begin Task: imhead             #####
# imhead::::casa  imhead( imagename='twhya_cont.image', mode='summary', hdkey='', hdvalue='', verbose=False )
# ImageMetaData::summary
# ImageMetaData::summary+ Image name       : twhya_cont.image
# ImageMetaData::summary+ Object name      : TW Hya
# ImageMetaData::summary+ Image type       : PagedImage
# ImageMetaData::summary+ Image quantity   : Intensity
# ImageMetaData::summary+ Pixel mask(s)    : mask0
# ImageMetaData::summary+ Region(s)        : None
# ImageMetaData::summary+ Image units      : Jy/beam
# ImageMetaData::summary+ Restoring Beam   : 0.609236 arcsec, 0.452453 arcsec, -51.5786 deg
# ImageMetaData::summary
# ImageMetaData::summary+ Direction reference : J2000
# ImageMetaData::summary+ Spectral  reference : LSRK
# ImageMetaData::summary+ Velocity  type      : RADIO
# ImageMetaData::summary+ Rest frequency      : 3.72637e+11 Hz
# ImageMetaData::summary+ Pointing center     :  11:01:51.796000  -34.42.17.366000
# ImageMetaData::summary+ Telescope           : ALMA
# ImageMetaData::summary+ Observer            : cqi
# ImageMetaData::summary+ Date observation    : 2012/11/19/07:56:26.544000
# ImageMetaData::summary+ Telescope position: [2.22514e+06m, -5.44031e+06m, -2.48103e+06m] (ITRF)
# ImageMetaData::summary+
# ImageMetaData::summary+ Axis Coord Type      Name             Proj Shape Tile   Coord value at pixel        Coord incr Units
# ImageMetaData::summary+ ----------------------------------------------------------------------------------------------------
# ImageMetaData::summary+ 0    0     Direction Right Ascension   SIN   250  250  11:01:51.796   125.00     -1.000000e-01 arcsec
# ImageMetaData::summary+ 1    0     Direction Declination       SIN   250  250 -34.42.17.366   125.00      1.000000e-01 arcsec
# ImageMetaData::summary+ 2    1     Stokes    Stokes                    1    1             I
# ImageMetaData::summary+ 3    2     Spectral  Frequency                 1    1   3.72637e+11     0.00 2.34445114878e+08 Hz
# ImageMetaData::summary+                      Velocity                                     0     0.00     -1.886149e+02 km/s
# imhead::::casa  Task imhead complete. Start time: 2023-10-06 14:07:35.341678 End time: 2023-10-06 14:07:38.267440
# imhead::::casa  ##### End Task: imhead               #####
# imhead::::casa  ##########################################
#
# imhead::::casa  ##########################################
# imhead::::casa  ##### Begin Task: imhead             #####
# imhead::::casa  imhead( imagename='twhya_n2hp.image', mode='summary', hdkey='', hdvalue='', verbose=False )
# ImageMetaData::summary
# ImageMetaData::summary+ Image name       : twhya_n2hp.image
# ImageMetaData::summary+ Object name      : TW Hya
# ImageMetaData::summary+ Image type       : PagedImage
# ImageMetaData::summary+ Image quantity   : Intensity
# ImageMetaData::summary+ Pixel mask(s)    : mask0
# ImageMetaData::summary+ Region(s)        : None
# ImageMetaData::summary+ Image units      : Jy/beam
# ImageMetaData::summary+ Restoring Beam   : 0.614894 arcsec, 0.453196 arcsec, -52.3802 deg
# ImageMetaData::summary
# ImageMetaData::summary+ Direction reference : J2000
# ImageMetaData::summary+ Spectral  reference : LSRK
# ImageMetaData::summary+ Velocity  type      : RADIO
# ImageMetaData::summary+ Rest frequency      : 3.72672e+11 Hz
# ImageMetaData::summary+ Pointing center     :  11:01:51.796000  -34.42.17.366000
# ImageMetaData::summary+ Telescope           : ALMA
# ImageMetaData::summary+ Observer            : cqi
# ImageMetaData::summary+ Date observation    : 2012/11/19/07:56:26.544000
# ImageMetaData::summary+ Telescope position: [2.22514e+06m, -5.44031e+06m, -2.48103e+06m] (ITRF)
# ImageMetaData::summary+
# ImageMetaData::summary+ Axis Coord Type      Name             Proj Shape Tile   Coord value at pixel      Coord incr Units
# ImageMetaData::summary+ --------------------------------------------------------------------------------------------------
# ImageMetaData::summary+ 0    0     Direction Right Ascension   SIN   250  125  11:01:51.796   125.00   -1.000000e-01 arcsec
# ImageMetaData::summary+ 1    0     Direction Declination       SIN   250   50 -34.42.17.366   125.00    1.000000e-01 arcsec
# ImageMetaData::summary+ 2    1     Stokes    Stokes                    1    1             I
# ImageMetaData::summary+ 3    2     Spectral  Frequency                15    5  3.726725e+11     0.00 -6.21550810e+05 Hz
# ImageMetaData::summary+                      Velocity                                     0     0.00    5.000000e-01 km/s
# imhead::::casa  Task imhead complete. Start time: 2023-10-06 14:07:38.461741 End time: 2023-10-06 14:07:38.501495
# imhead::::casa  ##### End Task: imhead               #####
# imhead::::casa  ##########################################
# ```
#
# ## Statistics
#
# Often we'd like to measure basic image
# statistics and fluxes. Recall you can do these operations pretty easily in CARTA. You can also get statistics using the `imstat` task.

# %%
my_stats = imstat("twhya_n2hp.image", chans="0~4")

# %% [markdown]
# The `imstat` task returns a python dictionary.  The imstat results are printed to the logger window, and you can examine the contents of the python dictionary as follows:

# %%
print(my_stats)
print(my_stats["rms"])

# %% [markdown]
# It's useful to see that the RMS is about 29 mJy/beam in the
# line cube.
#
# You can also just print the dictionary to the terminal screen:

# %%
imstat_n2hp_cube = imstat("twhya_n2hp.image", chans="0~4")

# %% [markdown]
# This task is useful for measuring basic source characteristics. For example,
# calculate the statistics for a box encompassing the disk - you see that the
# integrated flux is about 2.0 Jy.

# %%
imstat_cont_box = imstat("twhya_cont.image", box="100,100,150,150")
print(imstat_cont_box["flux"])

# %% [markdown]
# Alternatively, a box defined off the disk will give image noise statistics.

# %%
imstat_cont_off = imstat("twhya_cont.image", box="25,150,225,200")

# %% [markdown]
# This gives an RMS of 1.9 mJy, varying slightly from what we saw in the selfcal tutorial (2.0 mJy) because the region used to calculate it is different.   If you want your stats to be consistent, you can draw a region in CARTA, export the region as, say, "my_region_file", and then give imstat "region = 'my_region_file'" instead of defining a simple rectangle with the "box" parameter.  Just be careful not to use both parameters at once!
#
# ## Moments
#
# For the spectral line cube, it's very useful to "collapse" the cube in
# various ways to analyze the emission. The `immoments` task lets you do
# this.
#
# The first few "moments" are defined as follows:
#
# ```text
#  moments = -1 : mean value of the spectral coordinate
#  moments =  0 : integrated value of the spectral coordinate
#  moments =  1 : intensity weighted coordinate; traditionally used to get 'velocity fields'
#  moments =  2 : intensity weighted dispersion of the coordinate; traditionally used to get "velocity dispersion"
# ```
#
# A more complete description of image moments is given in the task documentation `immoments`.
#
# *[Guide figure: Imaging-tutorial-analysis-mom0_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-analysis-mom0_6.5.4.jpg)*
#
# Let's make a moment 0 image, clipped at ~1 sigma (~30 mJy) to limit the amount of noise that gets included.  We further restrict the channels to include the known line channels 5-7, with a buffer on either side.

# %%
shutil.rmtree("twhya_n2hp.mom0", ignore_errors=True)
immoments(
    "twhya_n2hp.image",
    outfile="twhya_n2hp.mom0",
    includepix=[30e-3, 100],
    chans="4~12",
    moments=0,
)

# %% [markdown]
# Make a moment 1 image clipped instead at ~2 sigma (~60 mJy):

# %%
shutil.rmtree("twhya_n2hp.mom1", ignore_errors=True)
immoments(
    "twhya_n2hp.image",
    outfile="twhya_n2hp.mom1",
    includepix=[60e-3, 100],
    chans="4~12",
    moments=1,
)

# %% [markdown]
# At this point we have a few really neat things to see: first the
# line shows a hole in the middle. Overlay it on the dust (continuum)
# disk using CARTA (Figure 2) and you can notice that they align but with the N2H+
# existing only outside a certain radius - in this case the "snow line".
# Also have a look at the velocity field to see the rotation of the
# disk (Figure 3).
#
# To open CARTA, if you are using NRAO machines, you can navigate to your working directory in a terminal, and then type:
#
# ```bash
# # In bash
# carta --no_browser
# ```
#
# Copy the URL it returns and paste into a browser window to view your CARTA session.  To overlay the N2H+ moment 0 contour in CARTA, open twhya_cont.image and twhya_n2hp.mom0 holding ctrl while clicking to select both, or open one and then use "append" to open the second file.  Use the animator tab to make the continuum image the "active" image.  On the "View" menu, select "Contours".  Make sure the lock next to the "Data source" drop-down menu is UNlocked, so that you can choose twhya_n2hp.mom0 as the data source.  You can either use the generator in this Contour Configuration pane to create the levels, or type them into the "levels" box directly.  Figure 2 shows twhya_n2hp.mom0 contours at levels, in Jy, of 0.08, 0.10, 0.12, 0.14, and 0.16.  You can also choose the smoothing algorithm and factor on the Configuration tab in the Contour Configuration pane, and you can choose the thickness, color, etc of the contours in the Styling tab.
#
# *[Guide figure: Imaging-tutorial-analysis-overlay_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-analysis-overlay_6.5.4.jpg)*
#
# *[Guide figure: Imaging-tutorial-analysis-velocityfield_6.5.4.jpg](https://casaguides.nrao.edu/index.php/File%3AImaging-tutorial-analysis-velocityfield_6.5.4.jpg)*
#
# Here, we are not using the primary beam corrected images and cubes when creating our moment maps. Remember that it's often very convenient to work in images before primary beam correction because the noise is the same across the field (e.g., this is a clean data set to search for signal) but it's very important to remember to apply this correction before calculating fluxes or intensities for science.
#
# ## Export FITS images
#
# CASA is great (of course) but you will ultimately want to export
# your data to a common format to analyze in other programs, share
# with other astronomers, or archive. It's easy to export images from
# CASA's image format to FITS images via the `exportfits` command.

# %%
exportfits(
    imagename="twhya_cont.image",
    fitsimage="twhya_cont.fits",
    overwrite=True,
)

# %% [markdown]
# For the cube we want to specify additionally that the frequency axis
# will be written out as velocity.

# %%
exportfits(
    imagename="twhya_n2hp.image",
    fitsimage="twhya_n2hp.fits",
    velocity=True,
    overwrite=True,
)

summary_path = os.environ.get("CASA_RS_TUTORIAL_SUMMARY_JSON")
if summary_path:
    summary = {
        "imhead_cont": imhead_cont,
        "imhead_n2hp": imhead_n2hp,
        "imstat_cont": imstat("twhya_cont.image"),
        "imstat_cont_box": imstat_cont_box,
        "imstat_n2hp_cube": imstat_n2hp_cube,
        "imstat_n2hp_chan12": imstat("twhya_n2hp.image", chans="12"),
        "imstat_mom0": imstat("twhya_n2hp.mom0"),
    }
    Path(summary_path).write_text(json.dumps(_json_safe(summary), indent=2) + "\n", encoding="utf-8")

# %% [markdown]
# ## References
#
# The following references are useful for this guide:
# - [Summer School Imaging Workshop](https://web.cvent.com/event/90ae72df-7675-41b5-b056-48af11e1aa7f/websitePage:6bbf1462-9f9f-4204-bd93-36032f793bc4)
#
# For more general resources, see: [ALMA_Tutorials#Resources](https://casaguides.nrao.edu/index.php/ALMA_Tutorials#Resources)
#
# **[Return to the Main Page](https://casaguides.nrao.edu/index.php/Guide_NA_ImagingTemplate)**
