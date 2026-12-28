# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check VLBI fringe solutions and corrected visibilities against CASA."""

import json
from shutil import copytree

import numpy as np
import pytest

from casars import tasks, tools
from _ms_fixtures import opened, unpack_reference


@pytest.fixture(scope="module")
def fringe_reference(tmp_path_factory):
    return unpack_reference(tmp_path_factory.mktemp("casa-fringe"), "casa_fringefit.tar.xz")


def assert_fringe_table(caltable, reference, case):
    with opened(caltable) as actual:
        assert actual.getkeyword("VisCal") == str(reference["VisCal"])
        for column in (
            "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID", "SCAN_NUMBER",
            "OBSERVATION_ID", "INTERVAL", "FLAG", "PARAMERR",
        ):
            np.testing.assert_array_equal(actual.getcol(column), reference[column], err_msg=column)
        np.testing.assert_allclose(actual.getcol("TIME"), reference["TIME"], rtol=0, atol=2e-5)
        np.testing.assert_allclose(actual.getcol("SNR"), reference["SNR"], rtol=1e-3, atol=1e-3)
        params = actual.getcol("FPARAM")
        expected = reference["FPARAM"]
        phase_error = np.angle(np.exp(1j * (params[0::4] - expected[0::4])))
        # Separate-window phases can be unwrapped by hundreds of turns.
        # Include two float32 steps at the stored phase magnitude.
        phase_limit = 2e-4 + 2 * np.abs(np.spacing(expected[0::4].astype(np.float32)))
        np.testing.assert_array_less(np.abs(phase_error), phase_limit)
        np.testing.assert_allclose(params[1::4], expected[1::4], rtol=0, atol=1e-3)
        np.testing.assert_allclose(params[2::4], expected[2::4], rtol=0, atol=1e-17)
        np.testing.assert_allclose(params[3::4], expected[3::4], rtol=1e-3,
                                   atol=2. if case == "dispersion" else 1e-6)
    with opened(caltable / "SPECTRAL_WINDOW") as actual:
        for column in ("CHAN_FREQ", "REF_FREQUENCY", "CHAN_WIDTH", "NUM_CHAN"):
            np.testing.assert_allclose(actual.getcol(column), reference[column],
                                       rtol=0, atol=.01, err_msg=column)
    return params


def test_fringe_covariance_excludes_sub_epsilon_weights(tmp_path, fringe_reference):
    vis = tmp_path / "weighted.ms"
    copytree(fringe_reference / "source.ms", vis)
    with opened(vis, writable=True) as ms:
        sigma = ms.getcol("SIGMA")
        # Both hands can be fit. Only RR has weights above float32 epsilon,
        # and there the reference baseline to antenna 1 falls below it.
        sigma.fill(4096.)
        sigma[0, (ms.getcol("ANTENNA1") != 0) | (ms.getcol("ANTENNA2") != 1)] = 2048.
        assert ms.putcol("SIGMA", sigma)
        assert ms.putcol("WEIGHT", 1 / sigma**2)

    output = tmp_path / "fringe.cal"
    tasks.fringefit(vis, output, field="FLUX", refant="A0", minsnr=2.,
                    delaywindow=[-250., 250.], ratewindow=[-2e-12, 2e-12])
    with opened(output) as table:
        assert not table.getcol("FLAG").any()
        params = table.getcol("FPARAM")
        np.testing.assert_allclose(params[1::4, 0, 1], [23., 29.], rtol=0, atol=.00025)
        np.testing.assert_allclose(params[2::4, 0, 1] * 8.4e9, [.003, .004], rtol=0, atol=3e-8)
        # CASA 6.7.6.14 reports phase SNR for each active parameter.
        snr = table.getcol("SNR")[:, 0, 1:]
        expected = [130.49214, 155.79770, 155.71169, 156.04399]
        np.testing.assert_allclose(snr[:3], [expected] * 3, rtol=1e-3)
        np.testing.assert_array_equal(snr[4:], 0.)


@pytest.mark.parametrize("case", [
    "fft", "global", "zero-rates", "phase-only", "noncontiguous", "low-snr",
    "reference-switch", "stokes", "parallel", "multiband-True", "multiband-False",
    "dispersion", "msv4-fft", "msv4-global", "msv4-low-snr", "msv4-reference-switch",
])
def test_fringefit_and_application_match_casa(tmp_path, fringe_reference, case):
    msv4 = case.startswith("msv4-")
    case = case.removeprefix("msv4-")
    with np.load(fringe_reference / f"{case}.npz") as reference:
        options = json.loads(str(reference["options"]))
        vis = tmp_path / "input.ms"
        copytree(fringe_reference / options["vis"], vis)
        caltable = tmp_path / "solved.cal"
        defaults = dict(field="FLUX", refant="A0", solint="inf", minsnr=2.,
                        delaywindow=[-250., 250.], ratewindow=[-2e-12, 2e-12])
        solve_input = vis
        if msv4:
            # The model here is unity. Exercise the equivalent unmodeled input
            # and apply its table to the original science data.
            with opened(vis) as source:
                np.testing.assert_array_equal(source.getcol("MODEL_DATA"), 1.)
            observed = tmp_path / "observed.ms"
            tasks.split(vis=str(vis), outputvis=str(observed), datacolumn="data")
            solve_input = tmp_path / "observed.ps.zarr"
            tasks.msconvert(vis=str(observed), outputvis=str(solve_input), outformat="msv4",
                            withpointing=False)
            defaults.update(field="0", refant="0")
            if case == "reference-switch":
                options["solve"]["refant"] = "0,1"
        tasks.fringefit(str(solve_input), str(caltable), **(defaults | options["solve"]))
        params = assert_fringe_table(caltable, reference, case)

        if case == "global":
            planted_ns = [[0, 23, -40, 80, 42], [0, 29, -32, 95, 62]]
            planted_hz = np.array([[0, .003, -.006, .011, -.004], [0, .004, .005, .008, -.005]])
            np.testing.assert_allclose(params[1::4, 0], planted_ns, rtol=0, atol=.00025)
            np.testing.assert_allclose(params[2::4, 0] * 8.4e9, planted_hz, rtol=0, atol=3e-8)
        if case == "reference-switch":
            with opened(caltable) as actual:
                np.testing.assert_array_equal(actual.getcol("ANTENNA2")[::5], [0, 1, 1, 0])
                assert actual.getcol("FLAG").sum() == 8
        if options["apply"] is None:
            return
        tasks.applycal(str(vis), field="FLUX", gaintable=[str(caltable)], flagbackup=False,
                       **options["apply"])
        with opened(vis) as actual:
            selected = actual.getcol("FIELD_ID") == 0
            flags = actual.getcol("FLAG")[..., selected]
            np.testing.assert_array_equal(flags, reference["corrected_flags"])
            valid = ~flags
            expected = reference["CORRECTED_DATA"][valid]
            corrected = actual.getcol("CORRECTED_DATA")[..., selected][valid]
            rms = np.linalg.norm(corrected - expected) / np.linalg.norm(expected)
            assert rms < 1e-3, rms
            if case == "global":
                uncorrected = actual.getcol("DATA")[..., selected][valid]
                assert np.linalg.norm(uncorrected - expected) > .1 * np.linalg.norm(expected)
                # The planted rate is in cycles/s at the first channel.
                # Application propagates phase at the calibration band center.
                time = actual.getcol("TIME")
                a, b = (actual.getcol(key)[selected] for key in ("ANTENNA1", "ANTENNA2"))
                baseline_rate = planted_hz[:, a] - planted_hz[:, b]
                band_offset = (8.4155e9 - 8.4e9) / 8.4e9
                residual = np.exp(-2j * np.pi * band_offset * baseline_rate
                                  * (time[selected] - time.min()))
                np.testing.assert_allclose(actual.getcol("CORRECTED_DATA")[..., selected],
                                           np.broadcast_to(residual[:, None, :], flags.shape),
                                           rtol=0, atol=1e-3)


def _phase_array(root, name, dims, values, attrs):
    # One uncompressed Zarr v3 chunk in XRADIO's declared axis order.
    node = root / name
    dtype = str(values.dtype)
    metadata = dict(zarr_format=3, node_type="array", shape=values.shape, data_type=dtype,
                    chunk_grid=dict(name="regular", configuration=dict(chunk_shape=values.shape)),
                    chunk_key_encoding=dict(name="default", configuration=dict(separator="/")),
                    codecs=[dict(name="bytes", configuration=dict(endian="little"))],
                    dimension_names=dims, attributes=attrs,
                    fill_value=[0., 0.] if np.iscomplexobj(values) else 0.)
    chunk = node / "c" / "/".join(["0"] * values.ndim)
    chunk.parent.mkdir(parents=True)
    chunk.write_bytes(values.astype(values.dtype.newbyteorder("<")).tobytes())
    (node / "zarr.json").write_text(json.dumps(metadata))


def test_pccor_native_tones_match_msv2(tmp_path, fringe_reference):
    vis = tmp_path / "input.ms"
    tasks.split(vis=str(fringe_reference / "source.ms"), outputvis=str(vis), datacolumn="data")
    store = tmp_path / "input.ps.zarr"
    tasks.msconvert(vis=str(vis), outputvis=str(store), outformat="msv4", withpointing=False)
    fringe = tmp_path / "fringe.cal"
    tasks.fringefit(str(vis), str(fringe), field="0", refant="A0", globalsolve=False,
                    delaywindow=[-250., 250.], ratewindow=[-2e-12, 2e-12])
    with opened(vis) as ms:
        epochs = ms.getcol("TIME").min() + np.array([1., 21., 41.])
    ant, time, hand, tone = np.indices((5, 3, 2, 2))
    frequency = 8.4e9 + tone * 1.e6
    phasors = np.exp(1j * (.01 * time + .03 * hand + .02 * tone * (ant + 1) + .1 * ant))
    cable = np.arange(15).reshape(5, 3) * 1.e-11

    table = tools.table()
    desc = {"ANTENNA_ID": {"valueType": "int"}, "SPECTRAL_WINDOW_ID": {"valueType": "int"},
            "TIME": {"valueType": "double"}, "CABLE_CAL": {"valueType": "double"},
            "TONE_FREQUENCY": {"valueType": "double", "ndim": 2},
            "PHASE_CAL": {"valueType": "dcomplex", "ndim": 2}}
    assert table.create(str(vis / "PHASE_CAL"), desc, nrow=15)
    try:
        assert table.putcol("ANTENNA_ID", np.repeat(np.arange(5), 3))
        assert table.putcol("SPECTRAL_WINDOW_ID", np.zeros(15, dtype=np.int32))
        assert table.putcol("TIME", np.tile(epochs, 5))
        assert table.putcol("CABLE_CAL", cable.ravel())
        for name, values in (("PHASE_CAL", phasors), ("TONE_FREQUENCY", frequency)):
            assert table.putcol(name, values.reshape(15, 2, 2).transpose(1, 2, 0))
    finally:
        table.close()
    dataset, = store.glob("*_0")
    root = dataset / "phase_calibration_xds"
    root.mkdir()
    (root / "zarr.json").write_text(json.dumps(dict(zarr_format=3, node_type="group",
                                                   attributes=dict(type="phase_calibration"))))
    copytree(dataset / "antenna_xds/antenna_name", root / "antenna_name")
    axes = ["antenna_name", "time_phase_cal", "receptor_label", "tone_label"]
    _phase_array(root, "time_phase_cal", axes[1:2], epochs - 40587 * 86400.,
                 dict(type="time", units="s", format="unix", scale="utc"))
    _phase_array(root, "PHASE_CAL_CABLE_CAL", axes[:2], cable, dict(units="s"))
    _phase_array(root, "PHASE_CAL_TONE_FREQUENCY", axes, frequency, dict(units="Hz"))
    _phase_array(root, "PHASE_CAL", axes, phasors, {})
    outputs = []
    for path, ref in [(vis, "A0"), (store, "A0_P0")]:
        output = tmp_path / (ref + ".cal")
        report = tasks.pccor(vis=str(path), pccor_caltable=str(output), refant=ref, scan="1",
                             ff_table=str(fringe), cablecal_correction=True)
        reference = report[f"ant_{ref}"]["spw_0"]
        np.testing.assert_array_equal(reference["time"], epochs)
        expected = .02 / (2 * np.pi * 1.e6) + cable[0]
        np.testing.assert_allclose(reference["delay"], [expected, expected], rtol=0, atol=1e-18)
        with opened(output) as result:
            assert result.nrows() == 15
            assert result.getkeyword("MSName") == path.name
            outputs.append({key: result.getcol(key) for key in (
                "FPARAM", "TIME", "FLAG", "SCAN_NUMBER", "FIELD_ID", "ANTENNA1", "ANTENNA2")})
    for key, expected in outputs[0].items():
        np.testing.assert_array_equal(outputs[1][key], expected, err_msg=key)

    meta = root / "PHASE_CAL_TONE_FREQUENCY/zarr.json"
    document = json.loads(meta.read_text())
    document["attributes"]["units"] = "MHz"
    meta.write_text(json.dumps(document))
    refused = tmp_path / "refused.cal"
    with pytest.raises(RuntimeError, match="MHz"):
        tasks.pccor(vis=str(store), pccor_caltable=str(refused), refant="A0_P0", scan="1",
                    ff_table=str(fringe))
    assert not refused.exists()


def test_msv4_appendantab(tmp_path, fringe_reference):
    from datetime import datetime, timezone

    vis = tmp_path / "input.ms"
    tasks.split(vis=str(fringe_reference / "source.ms"), outputvis=str(vis), datacolumn="data")
    store = tmp_path / "input.ps.zarr"
    tasks.msconvert(vis=str(vis), outputvis=str(store), outformat="msv4", withpointing=False)
    with opened(vis) as ms:
        start = ms.getcol("TIME").min() - 40587 * 86400
    first, last = [datetime.fromtimestamp(start + dt, timezone.utc).strftime("%j %H:%M:%S")
                   for dt in (15, 45)]
    antab = tmp_path / "input.antab"
    records = [
        f"GAIN P{i} ELEV DPFU=0.{i+1},0.2 POLY=1.0,0.25 /\n"
        f"TSYS P{i} INDEX='R1','L1' /\n{first} {100+i} 110\n{last} 101 {111+i}\n/\n"
        for i in range(5)]
    antab.write_text("".join(records))
    reference = tmp_path / "out.ms"
    output = tmp_path / "out.ps.zarr"
    for src, dst in [(vis, reference), (store, output)]:
        tasks.appendantab(vis=str(src), outvis=str(dst), antab=str(antab))
    dataset, = output.glob("*_0")
    assert not list(store.glob("*/gain_curve_xds"))
    with opened(reference / "GAIN_CURVE") as table:
        gain = table.getcol("GAIN")
        sensitivity = table.getcol("SENSITIVITY")
    with opened(reference / "SYSCAL") as table:
        tsys = table.getcol("TSYS")
        epochs = table.getcol("TIME")
    assert tsys.shape == (2, 10)
    curve = dataset / "gain_curve_xds"
    system = dataset / "system_calibration_xds"
    assert json.loads((system / "time_system_cal/zarr.json").read_text())["shape"] == [2]
    try:
        import zarr
    except ImportError:
        pass  # The wheel test environment need not include a Zarr reader.
    else:
        times = zarr.open_array(str(system / "time_system_cal"), mode="r")
        np.testing.assert_array_equal(times[:], epochs[:2] - 40587 * 86400)
    for i in range(5):
        for chunk, expected in [
            (curve / f"GAIN_CURVE/c/{i}/0/0", gain[:, :, i].T),
            (curve / f"GAIN_CURVE_SENSITIVITY/c/{i}/0", sensitivity[:, i]),
            (system / f"TSYS/c/{i}/0/0", tsys[:, 2*i:2*i+2].T),
        ]:
            np.testing.assert_array_equal(np.fromfile(chunk, dtype="<f8"), expected.ravel())
    refused = tmp_path / "refused.ps.zarr"
    with pytest.raises(RuntimeError, match="Existing"):
        tasks.appendantab(vis=str(output), outvis=str(refused), antab=str(antab))
    assert not refused.exists()
    antab.write_text("".join(records[:-1]))
    with pytest.raises(RuntimeError, match="station"):
        tasks.appendantab(vis=str(store), outvis=str(refused), antab=str(antab))
    assert not refused.exists()
