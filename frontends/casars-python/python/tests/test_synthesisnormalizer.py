"""Replay saved-image normalization against CASA."""

from pathlib import Path

import numpy as np
import pytest
from casars import tools


def write_store(api, root, weighted, factor=1):
    path = root / "im"
    root.mkdir()
    for kind in ("residual", "weight", "model", "pb", "psf", "sumwt", "gridwt"):
        image = api.image()
        csys = {}
        side = 16
        if kind == "sumwt":
            image.open(str(path) + ".psf")
            coords = image.coordsys()
            csys = coords.torecord()
            coords.done()
            image.done()
            side = 1
        grid = np.ones((side, side, 1, 1), dtype=np.float32)
        if kind == "weight":
            grid[:3, :, 0, 0] = np.array([0, 0.0625, 0.25])[:, None]
        elif kind == "sumwt":
            grid *= 4
        elif kind == "psf":
            x, y = np.indices((side, side))
            grid[:, :, 0, 0] = 4 * np.exp(-((x - 8) ** 2 + (y - 8) ** 2) / 5)
        elif kind == "pb":
            grid[:3, :, 0, 0] = np.array([0, 0.5, 1])[:, None]
            grid *= 2
        else:
            grid *= 8
        image.fromarray(outfile=f"{path}.{kind}", pixels=grid * factor, csys=csys)
        if kind == "sumwt":
            image.setmiscinfo({"useweightimage": weighted})
        image.done()
    return str(path)


def read(api, path):
    image = api.image()
    image.open(path)
    try:
        return image.getchunk(), image.getchunk(getmask=True)
    finally:
        image.done()


def stages(api, reader, root, weighted, mode):
    prefix = write_store(reader, root, weighted)
    tool = api.synthesisnormalizer()
    try:
        assert (
            tool.setupnormalizer(
                {"imagename": prefix, "pblimit": 0.25, "normtype": mode}
            )
            is False
        )
        for method, product in (
            ("gatherpsfweight", "weight"),
            ("divideweightbysumwt", "weight"),
            ("dividepsfbyweight", "psf"),
            ("normalizeprimarybeam", "pb"),
            ("gatherresidual", "residual"),
            ("divideresidualbyweight", "residual"),
            ("dividemodelbyweight", "model"),
            ("multiplymodelbyweight", "model"),
        ):
            assert getattr(tool, method)()
            assert tool.unlockimages()
            yield method, read(reader, f"{prefix}.{product}")
    finally:
        tool.done()


@pytest.mark.parametrize(
    "weighted,mode",
    [(False, "flatnoise"), (True, "flatnoise"), (True, "flatsky"), (True, "pbsquare")],
)
def test_normalize(tmp_path: Path, weighted, mode):
    casa = pytest.importorskip("casatools")
    expected = stages(casa, casa, tmp_path / "reference", weighted, mode)
    actual = stages(tools, casa, tmp_path / "native", weighted, mode)
    for (name, reference), (step, result) in zip(expected, actual, strict=True):
        assert name == step
        np.testing.assert_allclose(
            result[0], reference[0], rtol=2e-6, atol=1e-7, err_msg=name
        )
        np.testing.assert_array_equal(result[1], reference[1], err_msg=name)


@pytest.mark.parametrize("module", ["casatools", "casars.tools"])
def test_handles(module):
    api = pytest.importorskip(module)
    owner = api.synthesisnormalizer()
    empty = api.synthesisimstore()
    assert empty.done() is False
    assert empty.done() is False
    assert owner.setimstore(empty)
    assert owner.setimstore()
    with pytest.raises(TypeError):
        owner.setimstore("not an image store")
    with pytest.raises(RuntimeError):
        owner.setupnormalizer()
    handle = owner.getimstore()
    assert isinstance(handle, api.synthesisimstore)
    assert owner.done() is False
    assert handle.done() is False
    assert handle.done() is False


def test_store_survives_producer_and_handle(tmp_path):
    prefix = write_store(tools, tmp_path / "products", False)
    owner = tools.synthesisnormalizer()
    owner.setupnormalizer({"imagename": prefix})
    handle = owner.getimstore()
    owner.done()
    consumer = tools.synthesisnormalizer()
    assert consumer.setimstore(handle)
    handle.done()
    assert consumer.divideresidualbyweight()
    assert consumer.unlockimages()
    consumer.done()
    np.testing.assert_array_equal(read(tools, prefix + ".residual")[0], 2)
    with pytest.raises(RuntimeError):
        consumer.gatherresidual()


def partition(api, reader, root):
    root.mkdir()
    full = write_store(reader, root / "full", True)
    parts = [write_store(reader, root / f"part{i}", True, i) for i in (1, 2)]
    image = reader.image()
    image.open(full + ".weight")
    image.set(pixels="0")
    image.done()
    tool = api.synthesisnormalizer()
    tool.setupnormalizer({"imagename": full, "partimagenames": parts})
    try:
        for method, names in (
            ("gatherpsfweight", ["sumwt", "weight", "psf"]),
            ("gatherresidual", ["residual"]),
            ("gatherweightdensity", ["gridwt"]),
            ("scatterweightdensity", ["gridwt"]),
            ("scattermodel", ["model"]),
        ):
            result = getattr(tool, method)()
            tool.unlockimages()
            for prefix in parts if method.startswith("scatter") else [full]:
                for name in names:
                    yield method, result, name, read(reader, prefix + "." + name)
    finally:
        tool.done()


def test_partition(tmp_path):
    casa = pytest.importorskip("casatools")
    expected = partition(casa, casa, tmp_path / "reference")
    actual = partition(tools, casa, tmp_path / "native")
    for ref, result in zip(expected, actual, strict=True):
        assert (ref[0], ref[2]) == (result[0], result[2])
        if ref[0] == "scatterweightdensity":
            assert ref[1].endswith(".gridwt") and result[1].endswith(".gridwt")
        else:
            assert ref[1] == result[1]
        np.testing.assert_array_equal(ref[3], result[3], err_msg=ref[0])


@pytest.mark.parametrize("operation", ["gatherweightdensity", "scatterweightdensity"])
def test_density_checks_last_partition_before_writing(tmp_path, operation):
    full, first, last = [
        write_store(tools, tmp_path / f"p{i}", True, i) for i in (1, 2, 3)
    ]
    image = tools.image()
    assert image.open(last + ".gridwt")
    try:
        image.setmiscinfo({"multimapsize": 2})
    finally:
        image.done()
    before = [read(tools, p + ".gridwt") for p in (full, first, last)]
    normalizer = tools.synthesisnormalizer()
    try:
        normalizer.setupnormalizer({"imagename": full, "partimagenames": [first, last]})
        with pytest.raises(RuntimeError, match="one matching global field"):
            getattr(normalizer, operation)()
    finally:
        normalizer.done()
    for p, expected in zip((full, first, last), before, strict=True):
        np.testing.assert_array_equal(read(tools, p + ".gridwt"), expected)


def test_gather_replaces_existing_weight(tmp_path):
    full = write_store(tools, tmp_path / "full", False, 5)
    parts = [write_store(tools, tmp_path / f"part{i}", True, i) for i in (1, 2)]
    tool = tools.synthesisnormalizer()
    tool.setupnormalizer({"imagename": full, "partimagenames": parts})
    expected = sum(read(tools, p + ".weight")[0] for p in parts)
    for _ in range(2):
        assert tool.gatherpsfweight()
        np.testing.assert_array_equal(read(tools, full + ".weight")[0], expected)
    assert tool.divideweightbysumwt()
    np.testing.assert_allclose(read(tools, full + ".weight")[0], expected / 12)
    tool.done()


@pytest.mark.parametrize("factor", [0, 2])
def test_psf_beam(tmp_path, factor):
    casa = pytest.importorskip("casatools")
    beams = []
    for index, api in enumerate((casa, tools)):
        prefix = write_store(casa, tmp_path / str(index), True, factor)
        image = casa.image()
        if factor:
            image.open(prefix + ".psf")
            image.setrestoringbeam(major="20arcsec", minor="18arcsec", pa="40deg")
            image.done()
        sn = api.synthesisnormalizer()
        sn.setupnormalizer({"imagename": prefix, "nterms": 2})
        sn.gatherpsfweight()
        sn.dividepsfbyweight()
        sn.makepsfbeamset()
        sn.done()
        image.open(prefix + ".psf")
        beams.append(image.restoringbeam())
        image.done()
    assert beams[0] == beams[1]


@pytest.mark.parametrize("weighted", [False, True])
def test_singledish(tmp_path, weighted):
    casa = pytest.importorskip("casatools")
    results = []
    for index, api in enumerate((casa, tools)):
        prefix = write_store(casa, tmp_path / str(index), weighted)
        sn = api.synthesisnormalizer()
        sn.setupnormalizer({"imagename": prefix, "pblimit": 0.0})
        sn.gatherresidual()
        sn.divideresidualbyweight(singledish=True)
        sn.dividemodelbyweight()
        sn.done()
        results.append(
            [read(casa, prefix + suffix) for suffix in (".residual", ".model")]
        )
    np.testing.assert_allclose(*results, rtol=2e-6)


def test_first_pb_and_masked_scatter(tmp_path):
    casa = pytest.importorskip("casatools")
    results = []
    for index, api in enumerate((casa, tools)):
        full = write_store(casa, tmp_path / f"full{index}", False)
        part = write_store(casa, tmp_path / f"part{index}", False, 2)
        im = casa.image()
        im.open(full + ".model")
        data = im.getchunk()
        data[1] = 2
        im.putchunk(data)
        im.calcmask(mask=f'"{full}.model" > 4', name="science")
        im.done()
        im.open(part + ".pb")
        data = im.getchunk()
        data[2] = 0
        im.putchunk(data)
        im.done()
        sn = api.synthesisnormalizer()
        sn.setupnormalizer({"imagename": full, "partimagenames": [part]})
        sn.gatherresidual()
        sn.normalizeprimarybeam()
        sn.scattermodel()
        sn.done()
        results.append((read(casa, full + ".pb"), read(casa, part + ".model")))
    np.testing.assert_array_equal(*results)


def test_zero_weight_preserves_beam_pixels(tmp_path):
    casa = pytest.importorskip("casatools")
    results = []
    for index, api in enumerate((casa, tools)):
        prefix = write_store(casa, tmp_path / str(index), True)
        image = casa.image()
        image.open(prefix + ".weight")
        image.set(pixels="0")
        image.done()
        sn = api.synthesisnormalizer()
        sn.setupnormalizer({"imagename": prefix, "pblimit": 1.1})
        sn.gatherpsfweight()
        sn.normalizeprimarybeam()
        sn.done()
        results.append(read(casa, prefix + ".pb"))
    np.testing.assert_array_equal(*results)


def test_inconsistent_store(tmp_path):
    prefix = write_store(tools, tmp_path / "products", False)
    image = tools.image()
    image.fromarray(
        outfile=prefix + ".residual",
        pixels=np.ones((8, 8, 1, 1), dtype="f"),
        overwrite=True,
    )
    image.done()
    sn = tools.synthesisnormalizer()
    sn.setupnormalizer({"imagename": prefix})
    with pytest.raises(RuntimeError):
        sn.divideresidualbyweight()
    sn.done()
    np.testing.assert_array_equal(read(tools, prefix + ".residual")[0], 1)


def test_psf_without_gather(tmp_path):
    prefix = write_store(tools, tmp_path / "products", True, 0)
    sn = tools.synthesisnormalizer()
    sn.setupnormalizer({"imagename": prefix})
    assert sn.dividepsfbyweight()
    sn.done()
    np.testing.assert_array_equal(read(tools, prefix + ".psf")[0], 0)


def test_partition_equals_whole_store(tmp_path):
    """Split the same raw normal equations 1:2 and compare after gathering."""
    casa = pytest.importorskip("casatools")
    whole = write_store(casa, tmp_path / "whole", True, 3)
    joined = write_store(casa, tmp_path / "joined", True, 0)
    parts = [write_store(casa, tmp_path / str(i), True, i) for i in (1, 2)]
    for prefix, shards in [(whole, []), (joined, parts)]:
        tool = tools.synthesisnormalizer()
        try:
            args = {"imagename": prefix, "pblimit": 0.25}
            if shards:
                args["partimagenames"] = shards
            tool.setupnormalizer(args)
            tool.gatherpsfweight()
            tool.gatherresidual()
            tool.dividepsfbyweight()
            tool.divideresidualbyweight()
            tool.normalizeprimarybeam()
            tool.unlockimages()
        finally:
            tool.done()
    for suffix in (".sumwt", ".weight", ".psf", ".residual", ".pb"):
        expected, valid = read(casa, whole + suffix)
        pixels, mask = read(casa, joined + suffix)
        np.testing.assert_array_equal(mask, valid, err_msg=suffix)
        np.testing.assert_allclose(pixels, expected, rtol=2e-6, atol=1e-7, err_msg=suffix)


def test_store_transfer_preserves_metadata(tmp_path):
    casa = pytest.importorskip("casatools")
    prefix = write_store(casa, tmp_path / "products", False)

    def snapshot():
        image = casa.image()
        image.open(prefix + ".residual")
        coords = image.coordsys()
        try:
            return (
                image.getchunk(),
                image.getchunk(getmask=True),
                coords.referencepixel()["numeric"],
                coords.referencevalue()["numeric"],
                coords.increment()["numeric"],
                image.brightnessunit(),
                image.miscinfo(),
            )
        finally:
            coords.done()
            image.done()

    before = snapshot()
    source = tools.synthesisnormalizer()
    source.setupnormalizer({"imagename": prefix})
    handle = source.getimstore()
    source.done()
    target = tools.synthesisnormalizer()
    assert target.setimstore(handle)
    handle.done()
    target.divideresidualbyweight()
    target.unlockimages()
    target.done()
    after = snapshot()
    np.testing.assert_array_equal(after[0], before[0] / 4)
    for original, reopened in zip(before[1:5], after[1:5], strict=True):
        np.testing.assert_array_equal(original, reopened)
    assert before[5:] == after[5:]
