"""The login node's fetch script continues a cut range and honours FETCH_PARTS_MAX.

The server here declares the whole range and then writes only part of it before closing,
as EBI's did on 2026-12-16 (it refused four of five connections from the cluster's login
node and reset most of the transfers it accepted, and 33 of the 102 releases of the
release series failed to download). A part that is started again instead of continued
never finishes against such a server, so the first test fails if the script restarts one.
"""

from __future__ import annotations

import hashlib
import re
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Iterator

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "deploy" / "cluster" / "fetch_source.sh"
PAYLOAD = bytes(range(256)) * 8  # 2,048 bytes, every byte value, so a join is checked too


class _Handler(BaseHTTPRequestHandler):
    """Answers a HEAD with the whole size and a Range with at most `cut` bytes."""

    state: dict[str, Any]

    def do_HEAD(self) -> None:  # noqa: N802 (the base class names it)
        self.send_response(200)
        self.send_header("Content-Length", str(len(PAYLOAD)))
        self.send_header("Accept-Ranges", "bytes")
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802 (the base class names it)
        asked = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
        if asked is None:
            self.send_error(416)
            return
        start, end = int(asked.group(1)), int(asked.group(2))
        self.state["seen"].append((start, end))
        body = PAYLOAD[start : end + 1]
        cut = self.state["cut"]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(PAYLOAD)}")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body[:cut] if cut else body)

    def log_message(self, *args: object) -> None:
        return


@pytest.fixture
def server() -> Iterator[dict[str, Any]]:
    """A server on a port of its own, with the bytes it is asked for and its cut."""
    state: dict[str, Any] = {"seen": [], "cut": 0}
    handler = type("_Bound", (_Handler,), {"state": state})
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    state["url"] = f"http://127.0.0.1:{httpd.server_address[1]}/payload.bin"
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield state
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=10)


def _fetch(state: dict[str, Any], out: Path, parts: int, **env: str) -> str:
    """Runs the script for the whole payload and returns its log."""
    if shutil.which("curl") is None:
        pytest.skip("the script downloads with curl, which this machine has not")
    done = subprocess.run(
        ["bash", str(SCRIPT), state["url"], str(out), str(len(PAYLOAD)), str(parts)],
        capture_output=True,
        text=True,
        timeout=180,
        env={"PATH": "/usr/bin:/bin:/usr/local/bin", "FETCH_RETRY_SECONDS": "0", **env},
    )
    assert done.returncode == 0, f"exit {done.returncode}: {done.stdout}{done.stderr}"
    return done.stdout


def test_a_cut_range_is_continued_where_it_stopped(server: dict[str, Any], tmp_path: Path) -> None:
    server["cut"] = 700  # of 2,048 bytes, so three tries are needed
    out = tmp_path / "payload.bin"
    log = _fetch(server, out, 1)
    assert out.read_bytes() == PAYLOAD
    assert [start for start, _ in server["seen"]] == [0, 700, 1400]
    assert "RANGE RESUMED" in log
    assert hashlib.sha256(PAYLOAD).hexdigest() in log


def test_the_parts_of_one_file_are_lowered_to_the_most_a_server_is_asked_for(
    server: dict[str, Any], tmp_path: Path
) -> None:
    out = tmp_path / "payload.bin"
    log = _fetch(server, out, 4, FETCH_PARTS_MAX="1")
    assert out.read_bytes() == PAYLOAD
    assert server["seen"] == [(0, len(PAYLOAD) - 1)]
    assert "PARTS lowered from 4 to 1" in log


def test_four_parts_are_asked_for_at_once_when_nothing_lowers_them(
    server: dict[str, Any], tmp_path: Path
) -> None:
    out = tmp_path / "payload.bin"
    _fetch(server, out, 4)
    assert out.read_bytes() == PAYLOAD
    assert sorted(server["seen"]) == [(0, 511), (512, 1023), (1024, 1535), (1536, 2047)]


def test_a_part_longer_than_its_range_is_fetched_again(
    server: dict[str, Any], tmp_path: Path
) -> None:
    out = tmp_path / "payload.bin"
    (tmp_path / "payload.bin.part0").write_bytes(b"x" * (len(PAYLOAD) + 10))
    (tmp_path / "payload.bin.split").write_text(f"{len(PAYLOAD)} 1\n")
    log = _fetch(server, out, 1)
    assert out.read_bytes() == PAYLOAD
    assert "RANGE TOO LONG" in log


def test_a_part_of_another_split_is_removed_before_a_range_is_continued(
    server: dict[str, Any], tmp_path: Path
) -> None:
    """Part 1 of eight begins at another byte than part 1 of two: it is never continued."""
    out = tmp_path / "payload.bin"
    (tmp_path / "payload.bin.part1").write_bytes(PAYLOAD[256:512])
    (tmp_path / "payload.bin.split").write_text(f"{len(PAYLOAD)} 8\n")
    log = _fetch(server, out, 2)
    assert out.read_bytes() == PAYLOAD
    assert sorted(server["seen"]) == [(0, 1023), (1024, 2047)]
    assert "STALE PART removed" in log
    assert not (tmp_path / "payload.bin.split").exists()


def test_a_part_of_this_split_is_continued(server: dict[str, Any], tmp_path: Path) -> None:
    out = tmp_path / "payload.bin"
    (tmp_path / "payload.bin.part1").write_bytes(PAYLOAD[1024:1424])
    (tmp_path / "payload.bin.split").write_text(f"{len(PAYLOAD)} 2\n")
    log = _fetch(server, out, 2)
    assert out.read_bytes() == PAYLOAD
    assert sorted(server["seen"]) == [(0, 1023), (1424, 2047)]
    assert "RANGE RESUMED" in log
    assert "STALE PART removed" not in log
