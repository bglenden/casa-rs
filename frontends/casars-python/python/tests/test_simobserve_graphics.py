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


def visibility_chunks(path):
    return {file.relative_to(path): file.read_bytes()
            for file in path.glob("*/VISIBILITY/c/**/*") if file.is_file()}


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


@pytest.mark.parametrize("outformat", ["msv2", "msv4"])
@pytest.mark.parametrize("graphics", ["none", "file"])
def test_simobserve_total_power_creates_its_store_without_an_interferometric_psf(
    simulation_inputs, graphics, outformat, tmp_path,
):
    model, config = simulation_inputs
    result = tasks.run(
        "simobserve", workspace=tmp_path, project="total-power", obsmode="sd",
        skymodel=str(model.with_name("simulator_model.image")), sdantlist=str(config), sdant=1,
        mapsize="10arcsec", maptype="square", incell="4arcsec",
        indirection="J2000 10h00m00 -30d00m00", incenter="230GHz", inwidth="1GHz",
        integration="10s", totaltime="40s", thermalnoise="", graphics=graphics,
        outformat=outformat,
    )
    assert result.successful and result.value is None
    assert all(product.exists for product in result.products)
    paths = [Path(product.path) for product in result.products]
    assert not any(path.name.endswith(".quick.psf") for path in paths)
    suffix = ".sd.ms" if outformat == "msv2" else ".sd.ps.zarr"
    store, = [path for path in paths if path.name.endswith(suffix)]
    assert store.is_dir()
    pngs = [path for path in paths if path.suffix == ".png"]
    assert len(pngs) == (2 if graphics == "file" else 0)
    assert all(path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n") for path in pngs)


def test_simobserve_msv4_continuation_uses_the_stored_interferometer(
    simulation_inputs, tmp_path,
):
    model, config = simulation_inputs
    rows = config.read_text().splitlines()
    array_config = tmp_path / "compact" / config.name
    dish_config = tmp_path / "one-dish" / config.name
    array_config.parent.mkdir()
    dish_config.parent.mkdir()
    array_config.write_text("\n".join(rows[:6]) + "\n")
    dish_config.write_text("\n".join(rows[:3]) + "\n")
    arguments = dict(
        project="continuation", skymodel=str(model.with_name("simulator_model.image")),
        mapsize="1arcsec", incell="2.2arcsec", indirection="J2000 10h00m00 -30d00m00",
        incenter="230GHz", inwidth="1GHz", integration="10s", totaltime="40s",
        graphics="none", outformat="msv4",
    )
    tasks.run("simobserve", workspace=tmp_path, antennalist=str(array_config), thermalnoise="", **arguments)
    project = tmp_path / "continuation"
    clean = next(project.glob("*.ps.zarr"))

    original = visibility_chunks(clean)
    assert original
    for antenna_config in (array_config, dish_config):
        result = tasks.run(
            "simobserve", workspace=tmp_path, antennalist=str(antenna_config),
            obsmode="", sdantlist="", thermalnoise="tsys-manual", seed=617, **arguments,
        )
        assert result.successful
        noisy = next(project.glob("*.noisy.ps.zarr"))
        samples = visibility_chunks(noisy)
        assert samples.keys() == original.keys() and samples != original
        assert visibility_chunks(clean) == original
        if antenna_config == array_config:
            reference = samples
        else:
            assert samples == reference


@pytest.mark.parametrize("outformat", ["msv2", "msv4"])
@pytest.mark.parametrize("thermalnoise", [None, "tsys-manual"], ids=["defaults", "manual"])
def test_simobserve_fresh_tsys_writes_the_clean_and_noisy_products(
    simulation_inputs, outformat, thermalnoise, tmp_path, monkeypatch,
):
    model, config = simulation_inputs
    shown = []
    monkeypatch.setattr(Figure, "show", lambda figure, **kwargs: shown.append(figure))
    monkeypatch.chdir(tmp_path)
    options = {} if thermalnoise is None else dict(thermalnoise=thermalnoise, graphics="none")
    opened = set(plt.get_fignums())
    try:
        assert tasks.simobserve(
            project="fresh", outformat=outformat, skymodel=str(model), antennalist=str(config),
            mapsize="1arcsec", incell="1arcsec", indirection="J2000 10h00m00 -30d00m00",
            incenter="230GHz", inwidth="1GHz", integration="10s", totaltime="40s",
            seed=617, **options,
        ) is None
        project = tmp_path / "fresh"
        suffix = ".ms" if outformat == "msv2" else ".ps.zarr"
        clean, noisy = (project / f"fresh.small{tag}{suffix}" for tag in ("", ".noisy"))
        assert set(project.glob(f"*{suffix}")) == {clean, noisy}
        metadata = "table.dat" if outformat == "msv2" else "zarr.json"
        assert (clean / metadata).is_file() and (noisy / metadata).is_file()
        if outformat == "msv4":
            clean_chunks, noisy_chunks = visibility_chunks(clean), visibility_chunks(noisy)
            assert clean_chunks and clean_chunks.keys() == noisy_chunks.keys()
            assert clean_chunks != noisy_chunks
            for path in clean.rglob("zarr.json"):
                assert path.read_bytes() == (noisy / path.relative_to(clean)).read_bytes()
        pngs = list(project.glob("*.png"))
        display_count = 2 if thermalnoise is None else 0
        assert len(shown) == len(pngs) == display_count
        assert len(list(project.glob("*.quick.psf"))) == (1 if thermalnoise is None else 0)
        assert all(figure.axes for figure in shown)
        assert all(path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n") for path in pngs)
    finally:
        for number in set(plt.get_fignums()) - opened:
            plt.close(number)
