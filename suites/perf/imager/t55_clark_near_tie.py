#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Reproduce the second B9 Clark cycle on identical first-cycle images (#827).

Run with CASA Python and the native casars package. The input is the CASA
one-plane prefix described in evidence/issue827-b9.md. Only private copies
are modified. Record the unmodified results before perturbing one sample.
"""

import argparse
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

import casatasks
import casatools
import numpy as np
from casars import tasks

FIRST = (421, 489)
SECOND = (422, 490)
THRESHOLD = 0.013653187081217766


def plane(path, step=0):
    ia = casatools.image()
    try:
        assert ia.open(str(path))
        pixels = ia.getchunk()
        assert pixels.shape == (1024, 1024, 1, 1)
        values = pixels[:, :, 0, 0]
        if step:
            before = np.float32(values[FIRST])
            after = np.nextafter(before, np.float32(np.inf if step > 0 else -np.inf))
            values[FIRST] = after
            assert ia.putchunk(pixels)
            assert ia.getchunk()[FIRST + (0, 0)] == after
        return values.astype(np.float64)
    finally:
        ia.done()


def solve(seed, work, engine, limit, step=0):
    with tempfile.TemporaryDirectory(dir=work) as directory:
        prefix = str(Path(directory) / "trial")
        for suffix in (".psf", ".residual", ".pb", ".sumwt", ".mask"):
            shutil.copytree(seed + suffix, prefix + suffix)
        if step:
            plane(prefix + ".residual", step)
        result = engine.deconvolve(
            imagename=prefix,
            deconvolver="clark",
            niter=limit,
            threshold=f"{THRESHOLD:.17f}Jy",
            gain=0.1,
            restoration=False,
        )
        return int(result["iterdone"]), plane(prefix + ".model")


def replay(psf, residual, mask, model60, model83):
    """Refresh from 60 saved components and apply the measured 34-pixel patch."""
    dirty = residual.copy()
    for x, y in np.argwhere(model60):
        dx, dy = 512 - x, 512 - y
        x0, x1 = max(0, -dx), min(1024, 1024 - dx)
        y0, y1 = max(0, -dy), min(1024, 1024 - dy)
        dirty[x0:x1, y0:y1] -= model60[x, y] * psf[x0 + dx : x1 + dx, y0 + dy : y1 + dy]
    x, y = np.where((mask > 0) & (np.abs(dirty) >= THRESHOLD))
    values = dirty[x, y]
    model = model60.copy()
    for _ in range(61, 84):
        i = np.argmax(np.abs(values))
        flux = 0.1 * values[i]
        model[x[i], y[i]] += flux
        dx, dy = x - x[i], y - y[i]
        inside = (dx >= -17) & (dx < 17) & (dy >= -17) & (dy < 17)
        values[inside] -= flux * psf[512 + dx[inside], 512 + dy[inside]]
    np.testing.assert_array_equal(model != 0, model83 != 0)
    np.testing.assert_allclose(model, model83, rtol=0, atol=2e-9)
    order = np.argsort(-np.abs(values))[:3]
    return {
        "active_pixels": len(values),
        "peaks": [[int(x[i]), int(y[i]), float(values[i])] for i in order],
        "gap": float(abs(values[order[0]]) - abs(values[order[1]])),
        "input_spacing": float(np.spacing(np.float32(residual[FIRST]))),
    }


def compare(left, right):
    return {
        "relative_l2": float(np.linalg.norm(left - right) / np.linalg.norm(right)),
        "support_mismatches": int(np.count_nonzero((left != 0) != (right != 0))),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    seed = str(args.seed.resolve())
    args.out.mkdir(parents=True)
    casatasks.casalog.setlogfile(str((args.out / "casa.log").resolve()))
    inputs = [plane(seed + suffix) for suffix in (".psf", ".residual", ".mask")]
    report = {
        "input_sha256_f64_le": {
            key: hashlib.sha256(array.astype("<f8").tobytes()).hexdigest()
            for key, array in zip(("psf", "residual", "mask"), inputs, strict=True)
        }
    }
    _, model60 = solve(seed, args.out, casatasks, 60)
    for limit in (83, 84, 1000):
        rows = {}
        models = []
        for name, engine, step in [
            ("casa", casatasks, 0),
            ("native", tasks, 0),
            ("casa_up", casatasks, 1),
            ("native_down", tasks, -1),
        ]:
            if step and limit == 83:
                continue
            count, model = solve(seed, args.out, engine, limit, step)
            models.append(model)
            rows[name] = {
                "iterations": count,
                "support": int(np.count_nonzero(model)),
                "component_values": [float(model[FIRST]), float(model[SECOND])],
            }
        rows["native_vs_casa"] = compare(models[1], models[0])
        if limit == 83:
            report["independent_replay"] = replay(*inputs, model60, models[0])
        else:
            rows["casa_up_vs_native"] = compare(models[2], models[1])
            rows["native_down_vs_casa"] = compare(models[3], models[0])
        report[str(limit)] = rows
    output = args.out / "report.json"
    output.write_text(json.dumps(report, indent=2) + "\n")
    print(output)


if __name__ == "__main__":
    main()
