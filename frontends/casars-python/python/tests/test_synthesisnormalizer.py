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
        with pytest.raises(RuntimeError, match="Missing density coefficient"):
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


def _make_csys(api, stokes="I", linear=0):
    cs = api.coordsys()
    cs.newcoordsys(direction=True, spectral=True, stokes=stokes, linear=linear)
    cs.setunits(["rad", "rad"], type="direction")
    try:
        return cs.torecord()
    finally:
        cs.done()


def _write_img(api, path, pixels, csys, misc=None):
    im = api.image()
    im.fromarray(outfile=path, pixels=np.asarray(pixels, dtype=np.float32), csys=csys)
    try:
        if misc is not None:
            im.setmiscinfo(misc)
    finally:
        im.done()


def _write_mtmfs_store(api, root, nterms, weighted, factor=1.0, facets=1):
    root.mkdir(parents=True, exist_ok=True)
    prefix = str(root / "im")
    csys = _make_csys(api)
    side = 16
    moments = 2 * nterms - 1
    if facets == 1:
        x, y = np.indices((side, side))
        base_psf = 4.0 * np.exp(-((x - 8) ** 2 + (y - 8) ** 2) / 5.0)
    else:
        fs = side // facets
        fx, fy = np.indices((fs, fs))
        base_psf = np.zeros((side, side), dtype=np.float32)
        base_psf[:fs, :fs] = 4.0 * np.exp(-((fx - fs / 2) ** 2 + (fy - fs / 2) ** 2) / 3.0)
        base_psf[fs:, fs:] = 25.0

    for t in range(moments):
        scale = 0.5**t
        _write_img(
            api,
            f"{prefix}.psf.tt{t}",
            (base_psf * scale * factor).reshape(side, side, 1, 1),
            csys,
        )
        sw = (
            np.arange(1, facets * facets + 1, dtype=np.float32).reshape(facets, facets, 1, 1)
            * 2.0
            * (t + 1)
            * factor
        )
        _write_img(api, f"{prefix}.sumwt.tt{t}", sw, csys, {"useweightimage": weighted})
        wt = np.ones((side, side, 1, 1), dtype=np.float32) * 4.0
        wt[0, :, 0, 0] = 0.0
        wt[1, :, 0, 0] = 0.25  # pb = 0.25, pb^2 = 0.0625
        wt[2, :, 0, 0] = 0.96  # pb = 0.49, pb^2 = 0.24
        wt[3, :, 0, 0] = 1.44  # pb = 0.6, pb^2 = 0.36
        _write_img(api, f"{prefix}.weight.tt{t}", wt * (t + 1) * factor, csys)

    for t in range(nterms):
        _write_img(
            api,
            f"{prefix}.residual.tt{t}",
            np.full((side, side, 1, 1), (8.0 + 4.0 * t) * factor, dtype=np.float32),
            csys,
        )
        _write_img(
            api,
            f"{prefix}.model.tt{t}",
            np.full((side, side, 1, 1), (2.0 + t) * factor, dtype=np.float32),
            csys,
        )
    pb = np.full((side, side, 1, 1), 2.0 * factor, dtype=np.float32)
    pb[0, :, 0, 0] = 0.0
    pb[1, :, 0, 0] = 0.5 * factor
    _write_img(api, f"{prefix}.pb.tt0", pb, csys)
    return prefix


@pytest.mark.parametrize("nterms", [2, 3])
@pytest.mark.parametrize("mode", ["flatnoise", "flatsky", "pbsquare"])
def test_multiterm_paired_with_casa(tmp_path: Path, nterms: int, mode: str):
    casa = pytest.importorskip("casatools")
    moments = 2 * nterms - 1
    results = []
    for tag, api in (("casa", casa), ("native", tools)):
        root = tmp_path / tag
        full = _write_mtmfs_store(casa, root / "full", nterms, True, factor=0.0)
        parts = [
            _write_mtmfs_store(casa, root / f"p{i}", nterms, True, factor=float(i))
            for i in (1, 2)
        ]
        sn = api.synthesisnormalizer()
        try:
            sn.setupnormalizer(
                {
                    "imagename": full,
                    "partimagenames": parts,
                    "deconvolver": "mtmfs",
                    "nterms": nterms,
                    "pblimit": 0.25,
                    "normtype": mode,
                }
            )
            assert sn.gatherpsfweight()
            assert sn.divideweightbysumwt()
            assert sn.dividepsfbyweight()
            assert sn.makepsfbeamset()
            assert sn.normalizeprimarybeam()
            assert sn.gatherresidual()
            assert sn.divideresidualbyweight()
            assert sn.dividemodelbyweight()
            assert sn.scattermodel()
            assert sn.multiplymodelbyweight()
            assert sn.unlockimages()
        finally:
            sn.done()
        snap = {}
        for t in range(moments):
            snap[f"psf.tt{t}"] = read(casa, f"{full}.psf.tt{t}")
            snap[f"sumwt.tt{t}"] = read(casa, f"{full}.sumwt.tt{t}")
            snap[f"weight.tt{t}"] = read(casa, f"{full}.weight.tt{t}")
        for t in range(nterms):
            snap[f"residual.tt{t}"] = read(casa, f"{full}.residual.tt{t}")
            snap[f"model.tt{t}"] = read(casa, f"{full}.model.tt{t}")
            snap[f"part1.model.tt{t}"] = read(casa, f"{parts[1]}.model.tt{t}")
        snap["pb.tt0"] = read(casa, f"{full}.pb.tt0")
        ia = casa.image()
        ia.open(f"{full}.psf.tt0")
        beam0 = ia.restoringbeam()
        ia.done()
        ia.open(f"{full}.psf.tt1")
        beam1 = ia.restoringbeam()
        ia.done()
        results.append((snap, beam0, beam1))

    ref_snap, ref_b0, ref_b1 = results[0]
    nat_snap, nat_b0, nat_b1 = results[1]
    assert nat_b0 == ref_b0
    assert nat_b1 == ref_b1 == {}
    for key in ref_snap:
        np.testing.assert_allclose(
            nat_snap[key][0], ref_snap[key][0], rtol=2e-6, atol=1e-6, err_msg=key
        )
        np.testing.assert_array_equal(nat_snap[key][1], ref_snap[key][1], err_msg=key)


@pytest.mark.parametrize("weighted", [False, True])
@pytest.mark.parametrize("mode", ["flatnoise", "flatsky", "pbsquare"])
def test_facets_paired_with_casa(tmp_path: Path, weighted: bool, mode: str):
    casa = pytest.importorskip("casatools")
    results = []
    for tag, api in (("casa", casa), ("native", tools)):
        root = tmp_path / tag
        root.mkdir()
        prefix = str(root / "im")
        csys = _make_csys(casa)
        side = 16
        fx, fy = np.indices((8, 8))
        psf = np.zeros((side, side, 1, 1), dtype=np.float32)
        psf[:8, :8, 0, 0] = 4.0 * np.exp(-((fx - 4) ** 2 + (fy - 4) ** 2) / 3.0)
        psf[8:, 8:, 0, 0] = 50.0
        _write_img(casa, f"{prefix}.psf", psf, csys)
        sw = np.array([[2.0, 4.0], [8.0, 16.0]], dtype=np.float32).reshape(2, 2, 1, 1)
        _write_img(casa, f"{prefix}.sumwt", sw, csys, {"useweightimage": weighted})
        wt = np.ones((side, side, 1, 1), dtype=np.float32)
        wt[:8, :8, 0, 0] = 4.0
        wt[8:, :8, 0, 0] = 16.0
        wt[:8, 8:, 0, 0] = 1.0
        wt[8:, 8:, 0, 0] = 9.0
        wt[0, 0, 0, 0] = 0.0
        _write_img(casa, f"{prefix}.weight", wt, csys)
        _write_img(casa, f"{prefix}.residual", np.full((side, side, 1, 1), 32.0), csys)
        _write_img(casa, f"{prefix}.model", np.full((side, side, 1, 1), 4.0), csys)
        _write_img(casa, f"{prefix}.pb", np.full((side, side, 1, 1), 2.0), csys)

        sn = api.synthesisnormalizer()
        try:
            sn.setupnormalizer(
                {
                    "imagename": prefix,
                    "facets": 2,
                    "pblimit": 0.25,
                    "normtype": mode,
                }
            )
            assert sn.gatherpsfweight()
            assert sn.divideweightbysumwt()
            assert sn.dividepsfbyweight()
            assert sn.normalizeprimarybeam()
            assert sn.gatherresidual()
            assert sn.divideresidualbyweight()
            assert sn.dividemodelbyweight()
            assert sn.multiplymodelbyweight()
            assert sn.unlockimages()
        finally:
            sn.done()
        ia = casa.image()
        ia.open(f"{prefix}.psf")
        beam = ia.restoringbeam()
        ia.done()
        results.append(
            (
                {k: read(casa, f"{prefix}.{k}") for k in ("psf", "weight", "pb", "residual", "model")},
                beam,
            )
        )

    assert results[1][1] == results[0][1]
    for key in results[0][0]:
        np.testing.assert_allclose(
            results[1][0][key][0],
            results[0][0][key][0],
            rtol=2e-6,
            atol=1e-6,
            err_msg=key,
        )
        np.testing.assert_array_equal(
            results[1][0][key][1], results[0][0][key][1], err_msg=key
        )


def test_faceted_multiterm_unweighted_paired_with_casa(tmp_path: Path):
    casa = pytest.importorskip("casatools")
    results = []
    for tag, api in (("casa", casa), ("native", tools)):
        prefix = _write_mtmfs_store(casa, tmp_path / tag, 2, False, factor=1.0, facets=2)
        sn = api.synthesisnormalizer()
        try:
            sn.setupnormalizer(
                {
                    "imagename": prefix,
                    "facets": 2,
                    "deconvolver": "mtmfs",
                    "nterms": 2,
                    "pblimit": 0.25,
                }
            )
            assert sn.gatherpsfweight()
            assert sn.dividepsfbyweight()
            assert sn.normalizeprimarybeam()
            assert sn.gatherresidual()
            assert sn.divideresidualbyweight()
            assert sn.unlockimages()
        finally:
            sn.done()
        results.append(
            {
                suf: read(casa, prefix + suf)
                for suf in (".psf.tt0", ".psf.tt1", ".psf.tt2", ".residual.tt0", ".residual.tt1", ".pb.tt0")
            }
        )
    for suf in results[0]:
        np.testing.assert_allclose(
            results[1][suf][0], results[0][suf][0], rtol=2e-6, atol=1e-6, err_msg=suf
        )
        np.testing.assert_array_equal(results[1][suf][1], results[0][suf][1], err_msg=suf)


def test_cube_multipol_paired_with_casa_and_partition_parity(tmp_path: Path):
    casa = pytest.importorskip("casatools")

    def build_cube(root: Path, factor: float):
        root.mkdir(parents=True, exist_ok=True)
        prefix = str(root / "cube")
        csys = _make_csys(casa, stokes="I Q")
        side = 16
        x, y = np.indices((side, side))
        psf = np.zeros((side, side, 2, 3), dtype=np.float32)
        psf[:, :, 0, 0] = 4.0 * np.exp(-((x - 8) ** 2 + (y - 8) ** 2) / 5.0)
        psf[:, :, 1, 0] = 2.0 * np.exp(-((x - 8) ** 2 + (y - 8) ** 2) / 3.0)
        # Channel 1 intentionally blank (zero coverage).
        psf[:, :, 0, 2] = 6.0 * np.exp(-((x - 8) ** 2 + (y - 8) ** 2) / 8.0)
        psf[:, :, 1, 2] = 8.0 * np.exp(-((x - 8) ** 2 + (y - 8) ** 2) / 6.0)
        _write_img(casa, f"{prefix}.psf", psf * factor, csys)
        sw = np.array([[[[4.0, 0.0, 8.0], [2.0, 0.0, 16.0]]]], dtype=np.float32) * factor
        _write_img(casa, f"{prefix}.sumwt", sw, csys, {"useweightimage": True})
        wt = np.ones((side, side, 2, 3), dtype=np.float32) * factor
        wt[:, :, :, 1] = 0.0
        wt[0, :, :, :] = 0.0
        _write_img(casa, f"{prefix}.weight", wt, csys)
        _write_img(casa, f"{prefix}.residual", np.full((side, side, 2, 3), 16.0 * factor), csys)
        _write_img(casa, f"{prefix}.model", np.full((side, side, 2, 3), 4.0, dtype=np.float32), csys)
        _write_img(casa, f"{prefix}.pb", np.full((side, side, 2, 3), 1.0, dtype=np.float32), csys)
        return prefix

    def run_cube(api, root: Path, partitioned: bool):
        if partitioned:
            full = build_cube(root / "full", 0.0)
            parts = [build_cube(root / f"p{i}", float(i)) for i in (1, 2)]
        else:
            full = build_cube(root / "whole", 3.0)
            parts = []
        sn = api.synthesisnormalizer()
        try:
            args = {"imagename": full, "pblimit": 0.25, "normtype": "flatnoise"}
            if parts:
                args["partimagenames"] = parts
            sn.setupnormalizer(args)
            assert sn.gatherpsfweight()
            assert sn.divideweightbysumwt()
            assert sn.dividepsfbyweight()
            assert sn.normalizeprimarybeam()
            assert sn.gatherresidual()
            assert sn.divideresidualbyweight()
            assert sn.dividemodelbyweight()
            if parts:
                assert sn.scattermodel()
            assert sn.multiplymodelbyweight()
            assert sn.unlockimages()
        finally:
            sn.done()
        ia = casa.image()
        ia.open(f"{full}.psf")
        beams = ia.restoringbeam()
        ia.done()
        return {k: read(casa, f"{full}.{k}") for k in ("psf", "sumwt", "weight", "pb", "residual", "model")}, beams

    casa_whole, casa_beams = run_cube(casa, tmp_path / "casa_whole", False)
    nat_whole, nat_beams = run_cube(tools, tmp_path / "nat_whole", False)
    nat_part, nat_part_beams = run_cube(tools, tmp_path / "nat_part", True)

    assert nat_beams == casa_beams
    assert nat_part_beams == casa_beams
    for key in casa_whole:
        np.testing.assert_allclose(nat_whole[key][0], casa_whole[key][0], rtol=2e-6, atol=1e-6, err_msg=key)
        np.testing.assert_array_equal(nat_whole[key][1], casa_whole[key][1], err_msg=key)
        np.testing.assert_allclose(nat_part[key][0], casa_whole[key][0], rtol=2e-6, atol=1e-6, err_msg=f"part:{key}")
        np.testing.assert_array_equal(nat_part[key][1], casa_whole[key][1], err_msg=f"part:{key}")


@pytest.mark.parametrize(
    "case_name,field,wkw",
    [
        ("multifield_5d", "0,1", {"type": "briggs", "rmode": "norm", "robust": 0.5, "multifield": True}),
        ("tapered_briggs", "0", {"type": "briggs", "rmode": "norm", "robust": 0.0, "uvtaper": ["20arcsec", "10arcsec", "30deg"]}),
        ("briggsabs", "0", {"type": "briggs", "rmode": "abs", "robust": 0.5, "noise": "0.5Jy"}),
    ],
)
def test_density_multimap_taper_briggsabs_paired_with_casa(tmp_path: Path, case_name: str, field: str, wkw: dict):
    import os
    import shutil

    casa = pytest.importorskip("casatools")
    root = os.environ.get("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for ngc5921.ms")
    ms_src = Path(root) / "unittest/vishead/ngc5921.ms"
    vis = str(shutil.copytree(ms_src, tmp_path / "ngc5921.ms"))

    def make_gridwt(pref: str, uvdist: str):
        si = casa.synthesisimager()
        try:
            si.selectdata(
                {
                    "msname": vis,
                    "field": field,
                    "spw": "0:3~6",
                    "uvdist": uvdist,
                    "datacolumn": "data",
                    "readonly": True,
                }
            )
            si.defineimage(
                {
                    "imagename": pref,
                    "imsize": [16, 16],
                    "cell": ["10arcsec", "10arcsec"],
                    "phasecenter": "",
                    "specmode": "mfs",
                    "nchan": 1,
                },
                {"imagename": pref, "gridder": "standard"},
            )
            si.setweighting(**wkw)
            assert si.getweightdensity() == pref + ".gridwt"
        finally:
            si.done()

    ctrl = str(tmp_path / f"{case_name}_ctrl")
    make_gridwt(ctrl, "")

    gathered = []
    for tag, api in (("casa", casa), ("native", tools)):
        full = str(tmp_path / f"{case_name}_{tag}_full")
        parts = [str(tmp_path / f"{case_name}_{tag}_p{i}") for i in (0, 1)]
        make_gridwt(full, "<100m")
        make_gridwt(parts[0], "<100m")
        make_gridwt(parts[1], ">100m")
        sn = api.synthesisnormalizer()
        try:
            sn.setupnormalizer({"imagename": full, "partimagenames": parts})
            assert sn.gatherweightdensity()
            out = sn.scatterweightdensity()
            assert out == full + ".gridwt"
            assert sn.unlockimages()
        finally:
            sn.done()
        ia = casa.image()
        ia.open(out)
        arr = ia.getchunk()
        misc = ia.miscinfo()
        ia.done()
        ia.open(parts[1] + ".gridwt")
        part_arr = ia.getchunk()
        ia.done()
        np.testing.assert_array_equal(part_arr, arr)
        gathered.append((out, arr, misc))

    # Cross-read native-gathered .gridwt in CASA synthesisimager and verify PSF matches unpartitioned control.
    ia = casa.image()
    ia.open(ctrl + ".gridwt")
    ctrl_arr = ia.getchunk()
    ctrl_misc = ia.miscinfo()
    ia.done()

    np.testing.assert_array_equal(gathered[1][1], gathered[0][1])
    np.testing.assert_array_equal(gathered[1][1], ctrl_arr)
    np.testing.assert_allclose(gathered[1][2]["f2"], gathered[0][2]["f2"], rtol=1e-5)
    np.testing.assert_allclose(gathered[1][2]["f2"], ctrl_misc["f2"], rtol=1e-5)
    np.testing.assert_allclose(gathered[1][2]["d2"], ctrl_misc["d2"], rtol=1e-6)
    if wkw.get("uvtaper"):
        assert gathered[1][2]["dofilter"] is True
        for k in ("rbmaj", "rbmin", "cospa", "sinpa"):
            assert gathered[1][2][k] == pytest.approx(ctrl_misc[k], rel=1e-12)

    # Verify CASA synthesisimager consumes the native-gathered .gridwt and reproduces control PSF.
    def psf_with_density(pref: str, density_path: str | None):
        si = casa.synthesisimager()
        try:
            si.selectdata({"msname": vis, "field": field, "spw": "0:3~6", "datacolumn": "data", "readonly": True})
            si.defineimage(
                {
                    "imagename": pref,
                    "imsize": [16, 16],
                    "cell": ["10arcsec", "10arcsec"],
                    "phasecenter": "",
                    "specmode": "mfs",
                    "nchan": 1,
                },
                {"imagename": pref, "gridder": "standard"},
            )
            si.setweighting(**wkw)
            if density_path is not None:
                si.setweightdensity(density_path)
            si.makepsf()
        finally:
            si.done()
        return read(casa, pref + ".psf")[0], read(casa, pref + ".sumwt")[0]

    ref_psf, ref_sw = psf_with_density(str(tmp_path / f"{case_name}_refpsf"), None)
    nat_psf, nat_sw = psf_with_density(str(tmp_path / f"{case_name}_natpsf"), gathered[1][0])
    assert np.linalg.norm(nat_psf - ref_psf) / np.linalg.norm(ref_psf) < 1e-4
    np.testing.assert_allclose(nat_sw, ref_sw, rtol=1e-4)


def test_native_multiterm_facets_cube_and_invalid_cleanup(tmp_path: Path):
    """Pure native checks covering CASA bug fixes, missing-full creation, and error cleanup."""
    # 1. Zero-weight mtmfs model conversion stays finite (guards CASA NaN bug).
    mt = _write_mtmfs_store(tools, tmp_path / "mt_zero", 2, True, factor=1.0)
    im = tools.image()
    im.open(mt + ".weight.tt0")
    try:
        im.putchunk(np.zeros_like(im.getchunk()))
    finally:
        im.done()
    sn = tools.synthesisnormalizer()
    try:
        sn.setupnormalizer({"imagename": mt, "deconvolver": "mtmfs", "nterms": 2, "pblimit": 0.25, "normtype": "pbsquare"})
        assert sn.divideresidualbyweight()
        assert sn.dividemodelbyweight()
        assert sn.multiplymodelbyweight()
    finally:
        sn.done()
    for suf in (".residual.tt0", ".residual.tt1", ".model.tt0", ".model.tt1"):
        arr, _ = read(tools, mt + suf)
        assert np.isfinite(arr).all(), suf

    # 2. Faceted mtmfs with useweightimage=True preserves flag and applies weight normalization.
    fc = _write_mtmfs_store(tools, tmp_path / "fc_mt", 2, True, factor=1.0, facets=2)
    sn = tools.synthesisnormalizer()
    try:
        sn.setupnormalizer({"imagename": fc, "deconvolver": "mtmfs", "nterms": 2, "facets": 2, "pblimit": 0.25})
        assert sn.divideweightbysumwt()
        assert sn.divideresidualbyweight()
    finally:
        sn.done()
    im = tools.image()
    im.open(fc + ".sumwt.tt0")
    assert im.miscinfo()["useweightimage"] is True
    im.done()
    res0, _ = read(tools, fc + ".residual.tt0")
    assert res0[0, 0, 0, 0] == 0.0  # weight[0,0] == 0 -> zeroed by flatnoise weight normalization

    # 3. Missing full store created cleanly from parts on gather, with zero leftover staging dirs.
    parts = [write_store(tools, tmp_path / f"np{i}", True, i) for i in (1, 2)]
    full_missing = str(tmp_path / "created_full")
    sn = tools.synthesisnormalizer()
    try:
        sn.setupnormalizer({"imagename": full_missing, "partimagenames": parts})
        assert sn.gatherpsfweight()
        assert sn.gatherresidual()
    finally:
        sn.done()
    assert (tmp_path / "created_full.psf").is_dir()
    assert (tmp_path / "created_full.weight").is_dir()
    assert (tmp_path / "created_full.residual").is_dir()
    assert not list(tmp_path.glob(".normalizer-*"))

    # 4. Invalid setupnormalizer options and non-divisible facets fail cleanly.
    sn = tools.synthesisnormalizer()
    for bad in (
        {"imagename": full_missing, "facets": 0},
        {"imagename": full_missing, "deconvolver": "mtmfs", "nterms": 0},
        {"imagename": full_missing, "normtype": "bogus"},
        {"imagename": full_missing, "psfcutoff": 1.0},
        {"imagename": full_missing, "pblimit": float("nan")},
    ):
        with pytest.raises(RuntimeError):
            sn.setupnormalizer(bad)
    sn.setupnormalizer({"imagename": full_missing, "facets": 3})  # 16 not divisible by 3
    with pytest.raises(RuntimeError, match="not divisible"):
        sn.dividepsfbyweight()
    sn.done()
    assert not list(tmp_path.glob(".normalizer-*"))
