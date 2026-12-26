# SPDX-License-Identifier: LGPL-3.0-or-later
"""Retrieve IGS IONEX files and generate 3D CASA vertical TEC images."""

from __future__ import annotations

import datetime
import ftplib
import gzip
import shutil
import subprocess
from pathlib import Path
from typing import Any

import numpy as np

from casars import _core

_VLA_LON_DEG = -107.6184
_VLA_LAT_DEG = 34.0790
_CDDIS_HOST = "gdc.cddis.eosdis.nasa.gov"


def _utc_day_parts(ymd_date: str) -> tuple[int, str, str, int]:
    dt = datetime.datetime.strptime(ymd_date, "%Y/%m/%d").date()
    doy = dt.timetuple().tm_yday
    mjd_midnight = (dt - datetime.date(1858, 11, 17)).days
    gpsweek = (mjd_midnight - 44244) // 7
    return dt.year, f"{doy:03d}", f"{dt.year % 100:02d}", gpsweek


def _ionex_candidates(year: int, doy: str, yy: str, gpsweek: int) -> list[tuple[str, str, str]]:
    if gpsweek < 2238:
        fin_names = [
            f"igsg{doy}0.{yy}i",
            f"IGS0OPSFIN_{year}{doy}0000_01D_02H_GIM.INX",
        ]
        rap_names = [
            f"igrg{doy}0.{yy}i",
            f"IGS0OPSRAP_{year}{doy}0000_01D_02H_GIM.INX",
        ]
    else:
        fin_names = [
            f"IGS0OPSFIN_{year}{doy}0000_01D_02H_GIM.INX",
            f"igsg{doy}0.{yy}i",
        ]
        rap_names = [
            f"IGS0OPSRAP_{year}{doy}0000_01D_02H_GIM.INX",
            f"igrg{doy}0.{yy}i",
        ]
    if gpsweek < 2274:
        jpl_names = [
            f"jprg{doy}0.{yy}i",
            f"JPL0OPSRAP_{year}{doy}0000_01D_02H_GIM.INX",
        ]
    else:
        jpl_names = [
            f"JPL0OPSRAP_{year}{doy}0000_01D_02H_GIM.INX",
            f"jprg{doy}0.{yy}i",
        ]

    candidates: list[tuple[str, str, str]] = []
    for name in fin_names:
        candidates.append((name, ".Z" if name.startswith("igs") else ".gz", "IGS_Final_Product"))
    for name in rap_names:
        candidates.append((name, ".Z" if name.startswith("igr") else ".gz", "IGS_Rapid_Product"))
    for name in jpl_names:
        candidates.append((name, ".Z" if name.startswith("jpr") else ".gz", "JPL_Rapid_Product"))
    return candidates


def _decompress_download(archive_path: Path, output_path: Path) -> None:
    if archive_path.suffix == ".gz":
        with gzip.open(archive_path, "rb") as src, output_path.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        archive_path.unlink(missing_ok=True)
    else:
        subprocess.run(["gunzip", "-f", str(archive_path)], check=True)


def _locate_or_fetch_ionex(ymd_date: str) -> tuple[Path | None, str]:
    year, doy, yy, gpsweek = _utc_day_parts(ymd_date)
    candidates = _ionex_candidates(year, doy, yy, gpsweek)
    cwd = Path.cwd()
    for name, _, tec_type in candidates:
        path = cwd / name
        if path.is_file():
            return path, tec_type

    remote_dir = f"/gps/products/ionex/{year}/{doy}/"
    try:
        ftps = ftplib.FTP_TLS(_CDDIS_HOST, timeout=30)
        ftps.login("anonymous", "casars@nrao.edu")
        ftps.prot_p()
        ftps.cwd(remote_dir)
        listing = set(ftps.nlst())
        try:
            for name, ext, tec_type in candidates:
                remote_file = f"{name}{ext}"
                if remote_file not in listing:
                    continue
                archive_path = cwd / remote_file
                with archive_path.open("wb") as handle:
                    ftps.retrbinary(f"RETR {remote_file}", handle.write)
                out_path = cwd / name
                _decompress_download(archive_path, out_path)
                if out_path.is_file():
                    return out_path, tec_type
        finally:
            try:
                ftps.quit()
            except ftplib.all_errors:
                pass
    except (*ftplib.all_errors, OSError, subprocess.SubprocessError):
        return None, ""
    return None, ""


def _render_site_plot(
    site_tec: list[float] | np.ndarray,
    site_rms: list[float] | np.ndarray,
    incr_time_min: float,
    ref_start_s: float,
    ref_end_s: float,
    site_lon: float,
    site_lat: float,
    plot_name: str,
) -> None:
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    num_maps = len(site_tec)
    plot_times = [x * incr_time_min for x in range(num_maps)]
    fig = Figure()
    FigureCanvasAgg(fig)
    ax = fig.subplots()
    ax.errorbar(plot_times, site_tec, yerr=site_rms)
    ax.axvspan(ref_start_s / 60.0, ref_end_s / 60.0, facecolor="r", alpha=0.5)
    ax.set_xlabel("Time (minutes)", fontsize=10)
    ax.set_ylabel("TEC (TECU)", fontsize=10)
    ax.set_title(f"TEC values for Long. = {site_lon} / Lat. = {site_lat}", fontsize=10)
    ymax = max(1.0, 1.1 * float(np.max(site_tec)) if num_maps else 1.0)
    ax.set_xlim(min(plot_times), max(plot_times))
    ax.set_ylim(0.0, ymax)
    ax.tick_params(labelsize=8)
    fig.savefig(plot_name)


def get_IGS_TEC(ymd_date: str) -> tuple[Any, ...]:
    """Retrieve (if needed) and parse a single day's IGS IONEX file."""
    path, tec_type = _locate_or_fetch_ionex(ymd_date)
    if path is None or not tec_type:
        return 0, 0, 0, 0, 0, 0, 0, 0, [0], ""
    parsed = _core._tec_maps_parse_ionex(path)
    tec_array = np.stack([parsed["tec"], parsed["rms"]], axis=0, dtype=np.float64)
    return (
        int(parsed["points_long"]),
        int(parsed["points_lat"]),
        float(parsed["ref_long"]),
        float(parsed["ref_lat"]),
        float(parsed["incr_long"]),
        float(parsed["incr_lat"]),
        float(parsed["incr_time"]),
        int(parsed["num_maps"]),
        tec_array,
        tec_type,
    )


def make_image(
    prefix: str,
    ref_long: float,
    ref_lat: float,
    ref_time: float,
    incr_long: float,
    incr_lat: float,
    incr_time: float,
    tec_array: np.ndarray,
    tec_type: str,
    appendix: str = "",
) -> str:
    """Write a 3D CASA image from a `[long, lat, time]` TEC or RMS array."""
    imname = f"{prefix}{appendix}.im"
    arr = np.asarray(tec_array, dtype=np.float32)
    _core._tec_maps_write_image(
        Path(imname),
        float(ref_long),
        float(ref_lat),
        float(ref_time),
        float(incr_long),
        float(incr_lat),
        float(incr_time),
        arr,
        str(tec_type),
    )
    return imname


def ztec_value(
    my_long: float,
    my_lat: float,
    points_long: int,
    points_lat: int,
    ref_long: float,
    ref_lat: float,
    incr_long: float,
    incr_lat: float,
    incr_time: float,
    ref_start: float,
    ref_end: float,
    num_maps: int,
    tec_array: np.ndarray,
    PLOT: bool = False,
    PLOTNAME: str = "",
) -> np.ndarray | None:
    """Interpolate zenith TEC and RMS at `(my_long, my_lat)` and optionally save a plot."""
    lon_f = (float(my_long) - float(ref_long)) / float(incr_long)
    lat_f = (float(my_lat) - float(ref_lat)) / float(incr_lat)
    lo_lon = max(0, min(int(points_long) - 2, int(np.floor(lon_f))))
    hi_lon = lo_lon + 1
    lo_lat = max(0, min(int(points_lat) - 2, int(np.floor(lat_f))))
    hi_lat = lo_lat + 1
    w_lon = lon_f - lo_lon
    w_lat = lat_f - lo_lat

    arr = np.asarray(tec_array, dtype=np.float64)
    site_tec = np.zeros((2, int(num_maps)), dtype=np.float64)
    for idx in range(2):
        for m in range(int(num_maps)):
            site_tec[idx, m] = (
                (1.0 - w_lat) * (1.0 - w_lon) * arr[idx, lo_lon, lo_lat, m]
                + w_lon * (1.0 - w_lat) * arr[idx, hi_lon, lo_lat, m]
                + (1.0 - w_lon) * w_lat * arr[idx, lo_lon, hi_lat, m]
                + w_lon * w_lat * arr[idx, hi_lon, hi_lat, m]
            )

    if PLOT:
        if PLOTNAME:
            _render_site_plot(
                site_tec[0],
                site_tec[1],
                float(incr_time),
                float(ref_start),
                float(ref_end),
                float(my_long),
                float(my_lat),
                PLOTNAME,
            )
        return None
    return site_tec


def create(vis: str, doplot: bool = False, imname: str = "") -> tuple[str, str, str]:
    """Generate 3D IGS TEC and RMS TEC CASA images covering `vis`."""
    return create0(ms_name=vis, plot_vla_tec=doplot, im_name=imname)


def create0(
    ms_name: str,
    tec_server: str = "IGS",
    plot_vla_tec: bool = False,
    im_name: str = "",
    username: str = "",
    user_email: str = "",
    affiliation: str = "",
) -> tuple[str, str, str]:
    """Generate 3D TEC and RMS TEC CASA images for `ms_name`."""
    del username, user_email, affiliation
    if tec_server != "IGS":
        return "", "", "none"

    window = _core._tec_maps_observation_window(Path(ms_name))
    ionex_paths: list[Path] = []
    tec_type = ""
    for year, month, day, _, _ in window["utc_days"]:
        ymd = f"{year:04d}/{month:02d}/{day:02d}"
        path, day_type = _locate_or_fetch_ionex(ymd)
        if path is None or not day_type:
            return "", "", "none"
        ionex_paths.append(path)
        tec_type = day_type

    prefix = im_name if im_name else ms_name
    created = _core._tec_maps_create_from_ionex(
        Path(ms_name),
        ionex_paths,
        tec_type,
        Path(prefix),
        _VLA_LON_DEG,
        _VLA_LAT_DEG,
    )
    plot_name = "none"
    if plot_vla_tec:
        plot_name = f"{prefix}.IGS_TEC_at_site.png"
        _render_site_plot(
            created["site_tec"],
            created["site_rms"],
            float(created["incr_time_min"]),
            float(created["ref_start_s"]),
            float(created["ref_end_s"]),
            _VLA_LON_DEG,
            _VLA_LAT_DEG,
            plot_name,
        )
    return str(created["tec_image"]), str(created["rms_image"]), plot_name
