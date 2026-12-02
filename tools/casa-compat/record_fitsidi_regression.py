#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 reading synthetic FITS-IDI visibility and auxiliary rows."""

import argparse
from contextlib import chdir, closing
from pathlib import Path
import struct
import sys
import tarfile
import tempfile

import casatasks as casa
from casatools import ms
import numpy as np

from calibration_smoothcal_oracle import opened

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "frontends/casars-python/python/tests"))
from test_tools_ms_fits import fits_binary_header, fits_header
from test_tools_ms_fits_idi import narrow_idi


def extension(name, columns, wire, **keywords):
    cards = fits_binary_header(name, len(wire), 1, columns)
    cards.extend(keywords.items())
    return fits_header(cards) + wire.ljust(2880, b"\0")


def auxiliary_records():
    time = [("TIME", "1D"), ("TIME_INTERVAL", "1E"), ("ANTENNA_NO", "1J")]
    weather = extension(
        "WEATHER", time + [
            ("DEWPOINT", "1E"), ("TEMPERATURE", "1E"), ("PRESSURE", "1E"),
            ("WIND_VELOCITY", "1E"), ("WIND_DIRECTION", "1E"), ("WVR_H2O", "1E"),
            ("IONOS_ELECTRON", "1E"),
        ], struct.pack(">dfi7f", .5, 1 / 24, 2, 7, 13, 1013, 4, 90, 1.25, 2.5),
    )
    flags = extension(
        "FLAG", [
            ("SOURCE_ID", "1J"), ("ARRAY", "1J"), ("ANTS", "2J"), ("FREQID", "1J"),
            ("TIMERANG", "2E"), ("BANDS", "4J"), ("CHANS", "2J"), ("PFLAGS", "4J"),
            ("REASON", "16A"), ("SEVERITY", "1J"),
        ],
        struct.pack(">5i2f10i16si", 0, 0, 0, 0, 1, .4, .5, 1, 1, 1, 1, 2, 2,
                    1, 1, 1, 1, b"second channel  ", 3),
        NO_BAND=4, NO_STKD=1, STK_1=-1,
    )
    tones = time + [("ARRAY", "1J"), ("FREQID", "1J"), ("CABLE_CAL", "1D")]
    wire = struct.pack(">df3id", .5, 1 / 24, 2, 1, 1, 1e-6)
    for hand in (1, 2):
        tones.extend([(f"PC_FREQ_{hand}", "8D"), (f"PC_REAL_{hand}", "8E"),
                      (f"PC_IMAG_{hand}", "8E")])
        wire += struct.pack(">8d16f", *(np.arange(8) + hand * 100),
                            *(np.arange(8) + hand * 10), *(-np.arange(8) - hand * 5))
    return weather + flags + extension("PHASE-CAL", tones, wire, NO_BAND=4, NO_TONES=2)


def record_case(root, archive, name, raw):
    fits = root / f"{name}.fits"
    fits.write_bytes(raw)
    output = root / f"{name}.ms"
    with closing(ms()) as importer:
        assert importer.fromfitsidi(str(output), str(fits))
        assert importer.nrow() == 8
    columns = {
        "main": ("DATA", "FLAG", "WEIGHT", "SIGMA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM",
                 "ANTENNA1", "ANTENNA2", "DATA_DESC_ID", "TIME", "INTERVAL", "EXPOSURE",
                 "TIME_CENTROID", "UVW"),
        "SPECTRAL_WINDOW": ("CHAN_FREQ", "CHAN_WIDTH", "REF_FREQUENCY", "NUM_CHAN"),
        "POLARIZATION": ("CORR_TYPE", "CORR_PRODUCT"),
    }
    if name == "auxiliary":
        columns.update({
            "WEATHER": ("TIME", "INTERVAL", "ANTENNA_ID", "TEMPERATURE", "PRESSURE", "H2O"),
            "PHASE_CAL": ("TIME", "INTERVAL", "ANTENNA_ID", "FEED_ID", "SPECTRAL_WINDOW_ID",
                          "NUM_TONES", "TONE_FREQUENCY", "PHASE_CAL", "CABLE_CAL"),
        })
    values = {}
    for group, names in columns.items():
        path = output if group == "main" else output / group
        with opened(path) as table:
            for column in names:
                values[f"{group}.{column}"] = table.getcol(column)
    reference = root / f"{name}.npz"
    np.savez(reference, **values)
    for entry in (fits, reference):
        archive.add(entry, arcname=entry.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="CASA casatestdata unittest/importfitsidi/emerlin_multiuv.IDI1")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    raw = args.source.read_bytes()
    narrow = narrow_idi(raw, no_interval=False)
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record_case(Path(work), archive, "interval", narrow)
            record_case(Path(work), archive, "inferred", narrow_idi(raw, no_interval=True))
            record_case(Path(work), archive, "auxiliary", narrow + auxiliary_records())


if __name__ == "__main__":
    main()
