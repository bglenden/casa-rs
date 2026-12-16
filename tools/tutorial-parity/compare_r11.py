#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Phase 1.1 tutorial parity comparators."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

from compare_helpers import (
    compare_deterministic_ms,
    compare_listobs_summary,
)
from compare_tranche3 import _compare_dict_numbers, _compare_fits, _compare_plots, _read_json
from compare_tranche5 import _compare_cal_if_present, _compare_ms_if_present, _compare_tclean_discovered

REPO_ROOT = Path(__file__).resolve().parents[2]
NRMS_LIMIT = 1e-3


def _load_tclean_compare() -> Any:
    import importlib.util

    path = REPO_ROOT / "tools" / "casa-compat" / "tclean_compare.py"
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location("tclean_compare", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def compare_alma_first_look_line_imaging(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    tc = _load_tclean_compare()
    reader = tc.load_reader()

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports = {
        "twhya_selfcal.ms.contsub": _compare_ms_if_present(
            casa_dir / "twhya_selfcal.ms.contsub",
            native_dir / "twhya_selfcal.ms.contsub",
            casatools,
            np,
            columns=("DATA", "WEIGHT", "SIGMA"),
        )
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    image_products: dict[str, Any] = {}
    targets = [
        ("twhya_n2hp_dirty", ("image", "pb", "psf", "residual", "sumwt")),
        ("twhya_n2hp", ("image", "mask", "model", "pb", "psf", "residual", "sumwt", "pbcor.image")),
    ]
    for stem, suffixes in targets:
        for suffix in suffixes:
            name = f"{stem}.{suffix}"
            c_path = casa_dir / name
            n_path = native_dir / name
            if c_path.is_dir() or n_path.is_dir():
                res = tc.compare_product(n_path, c_path, name, reader, casatools, np)
                image_products[name] = res
                all_passed &= bool(res["passed"])

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "alma_first_look_line_imaging",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "images": image_products,
        "pngs": pngs,
        "casa_summary": _read_json(casa_dir / "summary.json"),
        "native_summary": _read_json(native_dir / "summary.json"),
        "passed": bool(all_passed),
    }


def _stokes_plane_nrms(c_img: Path, n_img: Path, casatools: Any, np: Any) -> dict[str, float]:
    if not (c_img.is_dir() and n_img.is_dir()):
        return {}
    ia = casatools.image()
    try:
        ia.open(str(c_img))
        ca = np.asarray(ia.getchunk(), dtype=np.float64)
        ia.close()
        ia.open(str(n_img))
        na = np.asarray(ia.getchunk(), dtype=np.float64)
        ia.close()
    finally:
        try:
            ia.close()
        except Exception:
            pass
    out: dict[str, float] = {}
    if ca.shape == na.shape and ca.ndim >= 3 and ca.shape[2] == 4:
        for idx, label in enumerate(("I", "Q", "U", "V")):
            c_plane = ca[:, :, idx, ...]
            n_plane = na[:, :, idx, ...]
            denom = float(np.sqrt(np.sum(c_plane * c_plane)))
            num = float(np.sqrt(np.sum((n_plane - c_plane) ** 2)))
            out[label] = num / denom if denom > 0.0 else (0.0 if num == 0.0 else float("inf"))
    return out


def compare_alma_3c286_band6_polarization(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports = {
        "3c286_Band6.pol.cal.ms": _compare_ms_if_present(
            casa_dir / "3C286_Band6_CalibratedData" / "3c286_Band6.pol.cal.ms",
            native_dir / "3C286_Band6_CalibratedData" / "3c286_Band6.pol.cal.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        )
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    cal_names = ("3c286_IQUV.G1p", "3c286_IQUV.G2p", "3c286_IQUV.Gap")
    caltables = {name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np) for name in cal_names}
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=("3C286_Band6_CalibratedData/",),
    )
    for stem in ("3c286_IQUV_final.image", "3c286_IQUV_final.model", "3c286_IQUV_final.residual", "3c286_IQUV_final.pbcor"):
        if stem in images:
            images[stem]["stokes_nrms"] = _stokes_plane_nrms(casa_dir / stem, native_dir / stem, casatools, np)
    all_passed &= imgs_ok

    fits_reports: dict[str, Any] = {}
    for fname in ("3c286_I.fits", "3c286_poli.fits"):
        c_fits = casa_dir / fname
        n_fits = native_dir / fname
        res = _compare_fits(c_fits, n_fits, casatools, np)
        fits_reports[fname] = res
        all_passed &= bool(res["passed"])

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    imstat_diffs = _compare_dict_numbers(
        native_summary.get("imstat"),
        casa_summary.get("imstat"),
        rtol=1e-3,
        atol=1e-5,
    )
    imfit_diffs = _compare_dict_numbers(
        native_summary.get("imfit"),
        casa_summary.get("imfit"),
        rtol=1e-3,
        atol=1e-7,
    )
    summary_diffs = imstat_diffs + imfit_diffs
    all_passed &= not summary_diffs

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "alma_3c286_band6_polarization",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "fits": fits_reports,
        "summary_diffs": summary_diffs,
        "pngs": pngs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }


def compare_vla_sgra_source_subtraction(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports: dict[str, Any] = {}
    for cfg in ("A", "B", "C"):
        for kind in ("sub", "addPNT"):
            name = f"VLA-SgrA-Sband-{cfg}config-{kind}.ms"
            rep = _compare_ms_if_present(
                casa_dir / name,
                native_dir / name,
                casatools,
                np,
                columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT"),
            )
            ms_reports[name] = rep
            all_passed &= bool(rep["passed"])

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=(".cl",),
    )
    all_passed &= imgs_ok

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    imfit_diffs = _compare_dict_numbers(
        native_summary.get("imfit_sgra"),
        casa_summary.get("imfit_sgra"),
        rtol=1e-3,
        atol=1e-7,
    )
    all_passed &= not imfit_diffs

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_sgra_source_subtraction",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "images": images,
        "summary_diffs": imfit_diffs,
        "pngs": pngs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }


def compare_vla_g55_imaging(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    del plots_dir, rel_root
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports = {
        "SNR_G55_10s.calib.ms": _compare_ms_if_present(
            casa_dir / "SNR_G55_10s.calib.ms",
            native_dir / "SNR_G55_10s.calib.ms",
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "WEIGHT", "SIGMA"),
        )
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
    )
    all_passed &= imgs_ok

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    summary_diffs = _compare_dict_numbers(
        {
            "imstat_tb": native_summary.get("imstat_tb"),
            "imstat_pbcorr": native_summary.get("imstat_pbcorr"),
        },
        {
            "imstat_tb": casa_summary.get("imstat_tb"),
            "imstat_pbcorr": casa_summary.get("imstat_pbcorr"),
        },
        rtol=1e-3,
        atol=1e-5,
    )
    all_passed &= not summary_diffs

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_g55_imaging",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "images": images,
        "summary_diffs": summary_diffs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }


def compare_alma_antennae_band7_imaging(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports = {
        name: _compare_ms_if_present(
            casa_dir / name,
            native_dir / name,
            casatools,
            np,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        )
        for name in ("Antennae_North.cal.ms.contsub", "Antennae_South.cal.ms.contsub")
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    caltables = {
        name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np)
        for name in ("north_self_1.pcal", "south_self_1.pcal")
    }
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    images, imgs_ok = _compare_tclean_discovered(casa_dir, native_dir, casatools, np)
    all_passed &= imgs_ok

    fits_names = (
        "Antennae_North.Cont.Clean.image.fits",
        "Antennae_North.CO3_2Line.Clean.pcal1.image.fits",
        "Antennae_North.CO3_2Line.Clean.pcal1.image.mom0.fits",
        "Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_coord.fits",
        "Antennae_North.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord.fits",
        "Antennae_South.Cont.Clean.image.fits",
        "Antennae_South.CO3_2Line.Clean.pcal1.image.fits",
        "Antennae_South.CO3_2Line.Clean.pcal1.image.mom0.fits",
        "Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_coord.fits",
        "Antennae_South.CO3_2Line.Clean.pcal1.image.mom.weighted_dispersion_coord.fits",
    )
    fits_reports = {name: _compare_fits(casa_dir / name, native_dir / name, casatools, np) for name in fits_names}
    all_passed &= all(bool(r["passed"]) for r in fits_reports.values())

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    summary_diffs = _compare_dict_numbers(
        {
            k: native_summary.get(k)
            for k in ("imstat_north_cont", "imstat_south_cont", "imstat_north_mom0", "imstat_south_mom0")
        },
        {
            k: casa_summary.get(k)
            for k in ("imstat_north_cont", "imstat_south_cont", "imstat_north_mom0", "imstat_south_mom0")
        },
        rtol=1e-3,
        atol=1e-5,
    )
    all_passed &= not summary_diffs

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "alma_antennae_band7_imaging",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "fits": fits_reports,
        "pngs": pngs,
        "summary_diffs": summary_diffs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }


def compare_alma_iras16293_band9_imaging(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_reports = {
        "IRAS16293_Band9.calibrated.tavg.chavg.ms": compare_deterministic_ms(
            casa_dir / "IRAS16293_Band9.calibrated.tavg.chavg.ms",
            native_dir / "IRAS16293_Band9.calibrated.tavg.chavg.ms",
            casatools,
            np,
            align_by_key=True,
            columns=("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
        "IRAS16293_Band9.calibrated.tavg.ms.contsub": compare_deterministic_ms(
            casa_dir / "IRAS16293_Band9.calibrated.tavg.ms.contsub",
            native_dir / "IRAS16293_Band9.calibrated.tavg.ms.contsub",
            casatools,
            np,
            align_by_key=True,
            columns=("DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA"),
        ),
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    caltables = {
        name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np)
        for name in ("cont_pcal1", "cont_pcal2", "cont_apcal")
    }
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=("IRAS16293_Band9_masks/", ".ms/"),
    )
    all_passed &= imgs_ok

    fits_names = (
        "IRAS16293_Band9.calibrated.cont_ap.image.subim.pbcor.fits",
        "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.fits",
        "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.mom0.fits",
        "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_coord.fits",
        "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_coord.fits",
        "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Pos.weighted_dispersion_coord.fits",
        "IRAS16293_Band9.H13CN_8_7.image.subim.pbcor.Neg.weighted_dispersion_coord.fits",
    )
    fits_reports = {name: _compare_fits(casa_dir / name, native_dir / name, casatools, np) for name in fits_names}
    all_passed &= all(bool(r["passed"]) for r in fits_reports.values())

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    summary_diffs = _compare_dict_numbers(
        {k: native_summary.get(k) for k in ("imstat_cont_subim", "imstat_h13cn_mom0")},
        {k: casa_summary.get(k) for k in ("imstat_cont_subim", "imstat_h13cn_mom0")},
        rtol=1e-3,
        atol=1e-5,
    )
    all_passed &= not summary_diffs

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "alma_iras16293_band9_imaging",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "fits": fits_reports,
        "pngs": pngs,
        "summary_diffs": summary_diffs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }


def compare_vla_irc10216_spectral_line(
    casa_dir: Path,
    native_dir: Path,
    *,
    plots_dir: Path | None = None,
    rel_root: Path | None = None,
) -> dict[str, Any]:
    import casatools
    import numpy as np

    listobs_rep = compare_listobs_summary(casa_dir, native_dir)
    all_passed = bool(listobs_rep["passed"])

    ms_specs = [
        ("TDRW0001_10s.ms.prior", ("DATA", "MODEL_DATA", "CORRECTED_DATA", "WEIGHT", "SIGMA")),
        ("irc10216.ms", ("DATA", "WEIGHT", "SIGMA")),
        ("irc10216.ms.contsub", ("DATA", "WEIGHT", "SIGMA")),
        ("irc10216.ms.contsub.cvel", ("DATA", "WEIGHT", "SIGMA")),
    ]
    ms_reports = {
        name: compare_deterministic_ms(
            casa_dir / name,
            native_dir / name,
            casatools,
            np,
            align_by_key=True,
            columns=cols,
        )
        for name, cols in ms_specs
    }
    all_passed &= all(bool(r["passed"]) for r in ms_reports.values())

    cal_names = (
        "cal.ant",
        "cal.gc",
        "cal.tau",
        "cal.dly",
        "cal.pbp",
        "cal.bp",
        "cal.ign",
        "cal.sgn",
        "cal.gn",
        "cal.flx",
    )
    caltables = {name: _compare_cal_if_present(casa_dir / name, native_dir / name, casatools, np) for name in cal_names}
    all_passed &= all(bool(r["passed"]) for r in caltables.values())

    images, imgs_ok = _compare_tclean_discovered(
        casa_dir,
        native_dir,
        casatools,
        np,
        skip_suffixes=(".ms/", ".prior/", ".contsub/", ".cvel/"),
    )
    all_passed &= imgs_ok

    pngs = _compare_plots(casa_dir, native_dir, plots_dir=plots_dir, rel_root=rel_root)
    all_passed &= all(entry["passed"] for entry in pngs.values())

    casa_summary = _read_json(casa_dir / "summary.json")
    native_summary = _read_json(native_dir / "summary.json")
    summary_keys = (
        "zenith_opacities",
        "fluxscale_results",
        "statwt_results",
        "noise_stats",
        "imstat_cont",
        "imstat_mom0",
        "specfit_results",
    )
    summary_diffs = _compare_dict_numbers(
        {k: native_summary.get(k) for k in summary_keys},
        {k: casa_summary.get(k) for k in summary_keys},
        rtol=1e-3,
        atol=1e-5,
    )
    all_passed &= not summary_diffs

    return {
        "oracle": f"CASA {casatools.version_string()}",
        "tutorial": "vla_irc10216_spectral_line",
        "listobs": listobs_rep,
        "measurement_sets": ms_reports,
        "caltables": caltables,
        "images": images,
        "pngs": pngs,
        "summary_diffs": summary_diffs,
        "casa_summary": casa_summary,
        "native_summary": native_summary,
        "passed": bool(all_passed),
    }
