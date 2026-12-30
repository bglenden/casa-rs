"""Miscellaneous image records and history compared with native CASA products."""

import numpy as np
import pytest
from casars import tools
from test_image_workflow import _assert_value


@pytest.mark.parametrize("writer", ["casars", "casa"])
@pytest.mark.parametrize("reader", ["casars", "casa"])
def test_misc_info_and_history_on_disk(tmp_path, writer, reader):
    casa = pytest.importorskip("casatools") if "casa" in (writer, reader) else None
    backends = {"casars": tools, "casa": casa}
    path = str(tmp_path / "metadata.im")
    image = backends[writer].image()
    assert image.fromshape(path, [2, 3])
    assert image.setmiscinfo({"old": "remove"})
    assert image.dohistory(False)
    info = {
        "flags": np.array([[True, False]], dtype=np.bool_),
        "units": {"label": "test", "index": np.array([[1, 2], [3, 4]], dtype=np.int64)},
    }
    assert image.setmiscinfo(info)
    assert image.sethistory("probe", ["first", "", "second"])
    assert image.sethistory(history="default origin")
    assert image.sethistory("ignored", ("tuple", "items"))
    with pytest.raises(TypeError, match="list _history must contain strings"):
        image.sethistory("invalid", ["text", 3])
    expected = [
        f"Created Paged image '{path}' of shape [2, 3] with float valued pixels.",
        "Ran ia.fromshape",
        f'ia.fromshape(outfile="{path}", shape=[2,3], csys={{...}}, linear=false, overwrite=false, log=true, type="f")',
        "Ran ia.setmiscinfo",
        "ia.setmiscinfo(info={...})",
        "first",
        "second",
        "default origin",
    ]
    _assert_value(image.history(False), expected)
    assert image.done()

    reopened = backends[reader].image()
    assert reopened.open(path)
    _assert_value(reopened.miscinfo(), info)
    _assert_value(reopened.history(False), expected)
    assert reopened.done()

    table = backends[reader].table()
    assert table.open(path + "/logtable")
    _assert_value(table.getcol("LOCATION"), np.array([
        "::ImageFactory::createImage",
        "::image::fromshape",
        "::image::fromshape",
        "::image::setmiscinfo",
        "::image::setmiscinfo",
        "::probe",
        "::probe",
        "ImageHistory::addHistory",
    ]))
    assert table.done()


@pytest.mark.parametrize("backend", ["casars", "casa"])
def test_custom_history_preserves_nonblank_text_on_disk(tmp_path, backend):
    module = tools if backend == "casars" else pytest.importorskip("casatools")
    path = str(tmp_path / "history.im")
    image = module.image()
    try:
        assert image.fromshape(path, [2, 3])
        start = len(image.history(False))
        assert image.sethistory("probe", [" \t\r\n", "a\nb\n\n", "c\r\n", "  d  ", "\u00a0"])
        assert image.sethistory(history="last\n")
        expected = ["a\nb", "c\r", "  d  ", "\u00a0", "last"]
        assert list(image.history(False)[start:]) == expected
        assert image.close()
        assert image.open(path)
        assert list(image.history(False)[start:]) == expected
    finally:
        image.done()
    table = module.table()
    try:
        assert table.open(path + "/logtable")
        assert [table.getcell("MESSAGE", i) for i in range(start, table.nrows())] == expected
    finally:
        table.done()


def test_temporary_misc_info_and_history():
    ia = tools.image()
    assert ia.miscinfo() == {}
    assert not ia.setmiscinfo({})
    assert not ia.sethistory(history=["closed"])
    assert ia.fromshape(shape=[3, 4])
    assert ia.setmiscinfo({"key": "temporary"})
    assert ia.miscinfo() == {"key": "temporary"}
    assert ia.setmiscinfo({})
    assert ia.miscinfo() == {}
    assert ia.sethistory("temp", ["memory only"])
    assert ia.history(False)[-1] == "memory only"
    assert ia.done()
    assert ia.history(False) == []


@pytest.mark.parametrize(
    "control,attempted",
    [
        ("table.dat", {"refused": np.array([1.0, 2.5])}),
        ("logtable/table.dat", {"refused": True}),
        ("logtable/table.dat", {"source": {"id": 4}, "offset": -0.0}),
    ],
)
def test_failed_misc_info_does_not_leak_to_shared_readers_or_later_saves(
    tmp_path, control, attempted
):
    path = tmp_path / "metadata.im"
    image, peer = tools.image(), tools.image()
    assert image.fromshape(str(path), [2, 3])
    original = {"source": {"id": 4}, "offset": 0.0}
    assert image.setmiscinfo(original)
    assert peer.open(str(path))
    history = image.history(False)
    target = path / control
    hidden = target.with_suffix(".held")
    target.rename(hidden)
    try:
        with pytest.raises(RuntimeError):
            image.setmiscinfo(attempted)
    finally:
        hidden.rename(target)
    _assert_value(image.miscinfo(), original)
    _assert_value(peer.miscinfo(), original)
    _assert_value(image.history(False), history)
    assert peer.done()
    assert image.setbrightnessunit("Jy/beam")
    assert image.done()

    assert image.open(str(path))
    current = image.miscinfo()
    _assert_value(current, original)
    # An equal floating-point value can still be a different stored record.
    assert not np.signbit(current["offset"])
    assert image.brightnessunit() == "Jy/beam"
    assert image.setmiscinfo({"retried": True})
    assert image.done()
    table = tools.table()
    assert table.open(str(path))
    _assert_value(table.getkeyword("miscinfo"), {"retried": True})
    assert table.done()
