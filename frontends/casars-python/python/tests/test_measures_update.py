"""Offline tests for `casars.measures` and missing-measures diagnostics."""

from __future__ import annotations

import io
import json
import re
import tarfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import casars
import pytest
from casars import measures
from casars.tools import measures as measures_tool


def _make_tgz(entries: dict[str, bytes], *, root: str | None = None) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        if root is not None:
            directory = tarfile.TarInfo(name=root)
            directory.type = tarfile.DIRTYPE
            directory.mode = 0o755
            tf.addfile(directory)
        for name, data in entries.items():
            info = tarfile.TarInfo(name=f"{root}/{name}" if root is not None else name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


@contextmanager
def _mock_measures_mirror() -> Iterator[tuple[str, str, str, str]]:
    rundata_name = "casarundata-2026.10.27-1.tar.gz"
    measures_name = "WSRT_Measures_20261204-151505.ztar"
    rundata_bytes = _make_tgz(
        {
            "geodetic/Observatories/table.dat": b"rundata-obs",
            "geodetic/TAI_UTC/table.dat": b"old-tai",
            "geodetic/IERSeop97/table.dat": b"old-eop",
            "geodetic/IERSpredict/table.dat": b"old-predict",
            "geodetic/IERSeop2000/table.dat": b"old-eop2000",
            "geodetic/IERSpredict2000/table.dat": b"old-predict2000",
            "geodetic/IGRF/table.dat": b"igrf",
            "ephemerides/DE200/table.dat": b"de200",
            "ephemerides/DE405/table.dat": b"de405",
            "ephemerides/VGEO/table.dat": b"vgeo",
            "ephemerides/VTOP/table.dat": b"vtop",
            "ephemerides/Lines/table.dat": b"lines",
            "ephemerides/Sources/table.dat": b"sources",
            "ephemerides/JPL-Horizons/dummy.tab": b"horizons",
            "alma/simmos/alma.cycle10.1.cfg": b"# alma cfg\n",
        },
        root=rundata_name.removesuffix(".tar.gz"),
    )
    measures_bytes = _make_tgz(
        {
            "geodetic/Observatories/table.dat": b"stale-wsrt-obs",
            "geodetic/TAI_UTC/table.dat": b"fresh-tai",
            "geodetic/IERSeop97/table.dat": b"fresh-eop",
            "geodetic/IERSpredict/table.dat": b"fresh-predict",
        }
    )

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/short-rundata/":
                self.send_response(302)
                self.send_header("Location", "/download/data/")
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                return
            if self.path == "/short-measures/":
                self.send_response(302)
                self.send_header("Location", "/download/iers/")
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                return
            if self.path == "/download/data/":
                body = f'<a href="{rundata_name}">{rundata_name}</a>'.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == f"/download/data/{rundata_name}":
                self.send_response(200)
                self.send_header("Content-Type", "application/gzip")
                self.send_header("Content-Length", str(len(rundata_bytes)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(rundata_bytes)
                return
            if self.path == "/download/iers/":
                body = f'<a href="{measures_name}">{measures_name}</a>'.encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == f"/download/iers/{measures_name}":
                self.send_response(200)
                self.send_header("Content-Type", "application/gzip")
                self.send_header("Content-Length", str(len(measures_bytes)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(measures_bytes)
                return
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.send_header("Connection", "close")
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"
        yield (
            f"{base}/short-rundata/",
            f"{base}/missing-iers/",
            f"{base}/short-measures/",
            f"{base}/download/iers/",
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_default_measures_path_prefers_nonempty_env(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    configured = tmp_path / "custom-measures"
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("CASA_RS_MEASURESPATH", str(configured))
    assert measures.default_measures_path() == configured

    monkeypatch.setenv("CASA_RS_MEASURESPATH", "")
    assert measures.default_measures_path() == tmp_path / ".casa" / "data"

    monkeypatch.delenv("CASA_RS_MEASURESPATH", raising=False)
    assert measures.default_measures_path() == tmp_path / ".casa" / "data"


def test_update_measures_installs_versioned_archive_and_retains_previous_tree(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dest = tmp_path / "measures-root"
    monkeypatch.setenv("CASA_RS_MEASURESPATH", str(dest))

    with _mock_measures_mirror() as (
        rundata_site,
        broken_measures_site,
        measures_site,
        resolved_measures_site,
    ):
        result = casars.measures.update_measures(
            casarundata_site=rundata_site,
            measures_sites=[broken_measures_site, measures_site],
        )
        custom_path = Path("alma/simmos/custom.cfg")
        (dest / custom_path).write_bytes(b"locally configured array")
        (dest / "geodetic/Observatories/table.dat").write_bytes(b"local observatory edits")
        refreshed = casars.measures.update_measures(
            casarundata_site=rundata_site,
            measures_sites=[measures_site],
        )

    assert isinstance(result, measures.MeasuresUpdateResult)
    assert result.path == dest
    assert result.previous_path is None
    assert result.casarundata_version == "casarundata-2026.10.27-1.tar.gz"
    assert result.measures_version == "WSRT_Measures_20261204-151505.ztar"
    assert result.measures_site == resolved_measures_site

    assert refreshed.path == dest
    assert refreshed.previous_path is not None
    assert (refreshed.previous_path / custom_path).read_bytes() == b"locally configured array"
    assert (refreshed.previous_path / "geodetic/Observatories/table.dat").read_bytes() == b"local observatory edits"
    assert (dest / "geodetic/Observatories/table.dat").read_bytes() == b"rundata-obs"
    assert (dest / "geodetic/TAI_UTC/table.dat").read_bytes() == b"fresh-tai"
    assert (dest / "ephemerides/JPL-Horizons/dummy.tab").read_bytes() == b"horizons"
    assert (dest / "alma/simmos/alma.cycle10.1.cfg").read_bytes() == b"# alma cfg\n"

    public_text = (dest / "casa-rs-measures-provenance.json").read_text()
    installed_text = (dest / ".casa-rs-measures-provenance.json").read_text()
    assert public_text == installed_text
    provenance = json.loads(installed_text)
    assert provenance["casarundata_version"] == "casarundata-2026.10.27-1.tar.gz"
    assert provenance["measures_version"] == "WSRT_Measures_20261204-151505.ztar"
    assert "alma" in provenance["included_paths"]
    # The Rust formatter emits up to nine fractional digits. Python 3.10's
    # fromisoformat accepts only three or six, so validate the fraction separately.
    timestamp = re.fullmatch(
        r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.[0-9]{1,9})?Z",
        provenance["generated_at_utc"],
    )
    assert timestamp is not None
    datetime.fromisoformat(timestamp[1] + "+00:00")


def test_update_measures_validates_measures_sites(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="measures_sites"):
        measures.update_measures(tmp_path / "dest", measures_sites=[])
    with pytest.raises(TypeError, match="sequence of URL strings"):
        measures.update_measures(
            tmp_path / "dest", measures_sites="https://go.nrao.edu/iers/"
        )


def test_cli_main_installs_and_reports_errors(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dest = tmp_path / "cli-measures"
    with _mock_measures_mirror() as (
        rundata_site,
        broken_measures_site,
        measures_site,
        resolved_measures_site,
    ):
        rc = measures.main(
            [
                "--data-dir",
                str(dest),
                "--casarundata-site",
                rundata_site,
                "--measures-site",
                broken_measures_site,
                "--measures-site",
                measures_site,
            ]
        )
    captured = capsys.readouterr()
    assert rc == 0
    assert f"Installed: {dest}" in captured.out
    assert "casarundata: casarundata-2026.10.27-1.tar.gz" in captured.out
    assert "measures: WSRT_Measures_20261204-151505.ztar" in captured.out
    assert f"site: {resolved_measures_site}" in captured.out

    # Requesting a non-existent mirror returns exit code 1 with per-site detail on stderr.
    with _mock_measures_mirror() as (
        rundata_site,
        broken_measures_site,
        _site,
        _resolved,
    ):
        bad_rc = measures.main(
            [
                "--data-dir",
                str(tmp_path / "failed-measures"),
                "--casarundata-site",
                rundata_site,
                "--measures-site",
                broken_measures_site,
            ]
        )
    bad_captured = capsys.readouterr()
    assert bad_rc == 1
    assert "Error:" in bad_captured.err
    assert broken_measures_site in bad_captured.err


def test_missing_measures_error_mentions_updater(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    empty_home = tmp_path / "empty-home"
    empty_home.mkdir()
    monkeypatch.setenv("HOME", str(empty_home))
    monkeypatch.setenv("CASA_RS_MEASURESPATH", str(tmp_path / "missing-measures"))

    me = measures_tool()
    with pytest.raises(RuntimeError, match="casars-update-measures"):
        me.obslist()
