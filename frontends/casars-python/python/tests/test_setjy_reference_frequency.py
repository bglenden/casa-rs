# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check manual polarized setjy models against a known spectral law."""

import numpy as np
import pytest
from _ms_fixtures import opened, trial_store
from casars import tasks


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
@pytest.mark.parametrize("reference", ["40GHz", "LSRK 7.49481145mm", "25ps"])
def test_setjy_equivalent_reference_frequencies(tmp_path, store, reference):
    source = trial_store(tmp_path, store)
    result = tasks.setjy(
        vis=source,
        field="0",
        standard="manual",
        fluxdensity=[2.5, 0, 0, 0],
        reffreq=reference,
        spix=[-0.8864, -0.1432],
        polindex=[0.1, 0.3],
        polangle=[0.3, 0.04],
        scalebychan=True,
        usescratch=True,
    )

    # The trial spectrum is in LSRK with linear feeds. All references denote
    # 40 GHz via c / wavelength or 1 / period. CASA reports channel 0 in Stokes.
    ratio = (44 + 0.128 * np.arange(8)) / 40
    intensity = 2.5 * ratio ** (-0.8864 - 0.1432 * np.log10(ratio))
    polarized = intensity * (0.1 + 0.3 * (ratio - 1))
    angle = 2 * (0.3 + 0.04 * (ratio - 1))
    q, u = polarized * np.cos(angle), polarized * np.sin(angle)
    np.testing.assert_allclose(
        result["0"]["0"]["fluxd"], [intensity[0], q[0], u[0], 0], rtol=1e-10, atol=1e-12
    )

    if store.endswith(".zarr"):
        output = tmp_path / "model.ms"
        tasks.msconvert(vis=source, outputvis=output, outformat="msv2")
        source = output
    with opened(source) as table:
        model = table.getcol("MODEL_DATA")
    expected = np.array([intensity + q, u, u, intensity - q])
    np.testing.assert_allclose(model, np.broadcast_to(expected[..., None], (4, 8, 120)), rtol=1e-7)


def test_setjy_period_does_not_bypass_catalog_model(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    with opened(source / "FIELD", writable=True) as field:
        assert field.putcell("NAME", 0, "3C286")
        assert field.putcell("PHASE_DIR", 0, np.array([[3.5298], [0.5325]]))
    tasks.setjy(
        vis=source, field="0", standard="Perley-Butler 2010", reffreq="25ps", usescratch=True
    )
    # CASA 6.7.6.14 at the trial window's first and last frequencies.
    with opened(source) as table:
        model = table.getcol("MODEL_DATA")
    endpoints = np.array([1.53071725, 1.50660813])[:, None]
    np.testing.assert_allclose(
        model[0, [0, -1]], np.broadcast_to(endpoints, (2, 120)), rtol=1e-7
    )
