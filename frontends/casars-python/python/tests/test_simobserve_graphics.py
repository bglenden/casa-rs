"""Native plot payload, renderer and product completion."""

from pathlib import Path
import subprocess

import pytest

pytest.importorskip("matplotlib")
import matplotlib
matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.figure import Figure

from casars import tasks
from casars.parameters import _native


@pytest.fixture(scope="module")
def simulation_inputs(tmp_path_factory):
    root = tmp_path_factory.mktemp("simulation-inputs")
    repository = Path(__file__).resolve().parents[4]
    subprocess.run(["cargo", "run", "-q", "-p", "casars-python", "--example", "make_python_fixtures", "--", str(root)], cwd=repository, check=True)
    config = root / "small.cfg"
    config.write_text("# observatory=ALMA\n# coordsys=XYZ\n" + "\n".join([
        "2225021.163600 -5440082.369940 -2481681.150540 12 A00",
        "2225091.163600 -5440097.369940 -2481681.150540 12 A01",
        "2225121.163600 -5440047.369940 -2481681.150540 12 A02",
        "2225011.163600 -5440012.369940 -2481681.150540 12 A03",
        "2225071.163600 -5439997.369940 -2481681.150540 12 A04",
        "2225061.163600 -5440057.369940 -2481681.150540 12 A05",
        "2224981.163600 -5440127.369940 -2481681.150540 12 A06",
        "2225151.163600 -5439977.369940 -2481681.150540 12 A07",
    ]) + "\n")
    return root / "python_fixture.image", config


@pytest.mark.parametrize(
    ("graphics", "outformat"),
    [(mode, fmt) for fmt in ("msv2", "msv4") for mode in ("file", "screen", "both", "none")]
    + [(None, "msv4")],
)
def test_simobserve_renders_and_cleans_its_payload_before_completion(
    simulation_inputs, graphics, outformat, tmp_path, monkeypatch
):
    model, config = simulation_inputs
    payloads, shown = [], []
    run = _native().run_native_task

    def capture_payload(surface, workspace, values, originals, options):
        if payload := options["plot_payload"]:
            payloads.append(payload)
        return run(surface, workspace, values, originals, options)

    monkeypatch.setattr(_native(), "run_native_task", capture_payload)
    monkeypatch.setattr(Figure, "show", lambda figure, **kwargs: shown.append(figure))
    before = set(plt.get_fignums())
    try:
        project = f"p-{graphics or 'default'}"
        arguments = dict(
            skymodel=str(model), antennalist=str(config), mapsize="1arcsec",
            incell="1arcsec", indirection="J2000 10h00m00 -30d00m00",
            incenter="230GHz", inwidth="1GHz", integration="10s", totaltime="40s",
            thermalnoise="", outformat=outformat,
        )
        if graphics is None:
            monkeypatch.chdir(tmp_path)
            assert tasks.simobserve(project=project, **arguments) is None
            products = list((tmp_path / project).iterdir())
            graphics = "both"
        else:
            completion = tasks.run(
                "simobserve", workspace=tmp_path, project=project, graphics=graphics, **arguments,
            )
            assert completion.successful and completion.value is None
            assert all(product.exists for product in completion.products)
            products = [Path(product.path) for product in completion.products]
        pngs = [product for product in products if product.suffix == ".png"]
        assert len(pngs) == (2 if graphics in {"file", "both"} else 0)
        for product in pngs:
            assert product.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
        psfs = [product for product in products if product.name.endswith(".quick.psf")]
        assert len(psfs) == (0 if graphics == "none" else 1)
        if outformat == "msv4":
            stores = [product for product in products if product.name.endswith(".ps.zarr")]
            assert len(stores) == 1
            assert (stores[0] / "zarr.json").is_file()
        assert len(shown) == (2 if graphics in {"screen", "both"} else 0)
        assert all(figure.axes for figure in shown)
        assert len(payloads) == (0 if graphics == "none" else 1)
        assert all(not payload.parent.exists() for payload in payloads)
    finally:
        for number in set(plt.get_fignums()) - before:
            plt.close(number)
