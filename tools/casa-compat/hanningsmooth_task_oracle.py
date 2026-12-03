#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check native hanningsmooth against the installed CASA 6.7.6.14.

Run with CASA's Python and an importable native casars extension. Supply
the native mstransform and msconvert executables.
"""

import argparse
from contextlib import closing
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import casatasks
from casatools import table
import numpy as np

from casars import tasks, tools

from record_casa_returns import make_cal_ms


def fixture(root):
    inputs = []
    for window, frequency in enumerate(("100GHz", "110GHz")):
        path = root / f"window-{window}.ms"
        make_cal_ms(str(path), frequency=frequency)
        tool = table()
        tool.open(str(path), nomodify=False)
        try:
            corr, chan, row = np.ogrid[tuple(slice(n) for n in tool.getcol("DATA").shape)]
            data = 17 * window + chan**2 + corr + row + 1j * (chan**3 + 2 * corr - row)
            flags = (chan == 3) & (corr == 0) & (row % 2 == 0)
            tool.putcol("DATA", data.astype(np.complex64))
            tool.putcol("FLAG", flags)
            tool.putcol("FLAG_ROW", np.zeros(tool.nrows(), dtype=bool))
        finally:
            tool.close()
        inputs.append(str(path))
    path = root / "input.ms"
    casatasks.concat(vis=inputs, concatvis=str(path), copypointing=False)
    tool.open(str(path), nomodify=False)
    try:
        tool.removecols(["CORRECTED_DATA"])
    finally:
        tool.close()
    return path


def label(name):
    # For this fixture the MSv4 format adds field IDs and antenna stations.
    # These suffixes survive an explicit conversion back to MSv2.
    return name.split("_", 1)[0]


def records(path):
    def columns(part, names):
        tool = table()
        tool.open(str(path / part))
        try:
            return [tool.getcol(name) for name in names]
        finally:
            tool.close()

    (windows,) = columns("DATA_DESCRIPTION", ["SPECTRAL_WINDOW_ID"])
    (frequency,) = columns("SPECTRAL_WINDOW", ["CHAN_FREQ"])
    (fields,) = columns("FIELD", ["NAME"])
    (antennas,) = columns("ANTENNA", ["NAME"])
    time, field, a1, a2, ddi, data, flags = columns(
        "", ["TIME", "FIELD_ID", "ANTENNA1", "ANTENNA2", "DATA_DESC_ID", "DATA", "FLAG"]
    )
    result = {}
    for i, (t, f, a, b, d) in enumerate(zip(time, field, a1, a2, ddi)):
        key = round(float(t), 4), label(fields[f]), label(antennas[a]), label(antennas[b]), tuple(frequency[:, windows[d]])
        assert key not in result, key
        result[key] = data[:, :, i], flags[:, :, i]
    return result


def msv4_records(path):
    with closing(tools.msmetadata()) as metadata:
        assert metadata.open(str(path))
        fields = metadata.fieldnames()
        antennas = metadata.antennanames()
        frequencies = [tuple(metadata.chanfreqs(spw)) for spw in range(metadata.nspw())]

    result = {}
    for spw, frequency in enumerate(frequencies):
        with closing(tools.ms()) as reader:
            assert reader.open(str(path))
            assert reader.msselect({"spw": str(spw)})
            values = reader.getdata(["time", "field_id", "antenna1", "antenna2", "data", "flag"])
        for i, (t, f, a, b) in enumerate(zip(
            *(values[column] for column in ["time", "field_id", "antenna1", "antenna2"])
        )):
            key = round(float(t), 4), label(fields[f]), label(antennas[a]), label(antennas[b]), frequency
            assert key not in result, key
            result[key] = values["data"][:, :, i], values["flag"][:, :, i]
    return result


def compare(expected, actual):
    assert actual.keys() == expected.keys(), {
        "missing": expected.keys() - actual.keys(), "extra": actual.keys() - expected.keys()
    }
    for key, (values, flags) in expected.items():
        np.testing.assert_allclose(actual[key][0], values, rtol=3e-6, atol=5e-7, err_msg=str(key))
        np.testing.assert_array_equal(actual[key][1], flags, err_msg=str(key))


def check_noise_rules(root, source):
    with closing(table()) as writer:
        assert writer.open(str(source), nomodify=False)
        writer.putcol("WEIGHT", np.full_like(writer.getcol("WEIGHT"), 9.))
        writer.putcol("SIGMA", np.ones_like(writer.getcol("SIGMA")))

    for column in ("data", "model"):
        projection = dict(field="PHASE", antenna="0&1", spw="0:0~2", datacolumn=column)
        reference = root / f"noise-{column}.ms"
        native = root / f"noise-{column}.ps.zarr"
        casatasks.hanningsmooth(vis=str(source), outputvis=str(reference), **projection)
        with closing(table()) as reader:
            assert reader.open(str(reference))
            expected = reader.getcol("WEIGHT")
        # The observed-data weights come from SIGMA=1. The model starts with
        # unit weight, too. Only the center of each selected spectrum is valid.
        np.testing.assert_allclose(expected, 8. / 3., rtol=1e-7)
        tasks.hanningsmooth(vis=source, outputvis=native, outformat="msv4", **projection)
        with closing(tools.ms()) as reader:
            assert reader.open(str(native))
            actual = reader.getdata(["weight", "flag"])
        assert actual["weight"].shape == expected.shape
        np.testing.assert_allclose(actual["weight"], expected, rtol=1e-7)
        np.testing.assert_array_equal(actual["flag"][:, [0, 2], :], True)
        np.testing.assert_array_equal(actual["flag"][:, 1, :], False)
        print(f"CASA comparison passed for the {column.upper()} input weight rule", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("transform", type=Path)
    parser.add_argument("convert", type=Path)
    arguments = parser.parse_args()
    transform = arguments.transform.resolve()
    convert = arguments.convert.resolve()
    assert casatasks.version_string() == "6.7.6.14"

    def convert_to(source, target, outformat):
        command = [convert, "--vis", source, "--outputvis", target, "--outformat", outformat]
        if outformat == "msv2":
            command += ["--padding", "omitted"]
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL)

    with TemporaryDirectory(prefix="hanningsmooth-oracle-") as directory:
        root = Path(directory)
        source = fixture(root)
        reference = root / "reference.ms"
        projection = dict(
            field="PHASE", antenna="0&1", spw="0:1~6,1:1~6", smooth_spw="1", datacolumn="corrected"
        )
        assert casatasks.hanningsmooth(
            vis=str(source), outputvis=str(reference), **projection
        ) is None
        expected = records(reference)
        assert len(expected) > 2 and {key[1] for key in expected} == {"PHASE"}
        low = [flag for key, (_, flag) in expected.items() if max(key[-1]) < 105e9]
        high = [flag for key, (_, flag) in expected.items() if min(key[-1]) > 105e9]
        assert low and high
        assert all(not flags[:, [0, -1]].any() for flags in low)
        assert all(flags[:, [0, -1]].all() for flags in high)
        assert any(flags[0, 1:-1].any() and not flags[1, 1:-1].any() for flags in high)

        source_v4 = root / "input.ps.zarr"
        convert_to(source, source_v4, "msv4")
        for input_format, native_input in (("msv2", source), ("msv4", source_v4)):
            for output_format in ("msv2", "msv4"):
                extension = "ms" if output_format == "msv2" else "ps.zarr"
                result = root / f"native-{input_format}-{output_format}.{extension}"
                command = [transform, "hanningsmooth", "--vis", native_input, "--outputvis", result]
                for key, value in projection.items():
                    command += ["--" + key.replace("_", "-"), value]
                subprocess.run(
                    [*command, "--outformat", output_format, "--no-save-last"],
                    check=True, stdout=subprocess.DEVNULL,
                )
                reader = msv4_records if output_format == "msv4" else records
                compare(expected, reader(result))
                print(f"CASA comparison passed for {input_format} to {output_format}", flush=True)

        result = root / "native-python.ms"
        assert tasks.hanningsmooth(vis=source, outputvis=result, **projection) is None
        compare(expected, records(result))
        print("CASA comparison passed for the native Python task", flush=True)
        check_noise_rules(root, source)


if __name__ == "__main__":
    main()
