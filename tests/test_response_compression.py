"""The API gzips what a client accepts it for, and leaves a byte range of a file as it is.

The window page read about 10.9 MB of JSON on every visit to the full 211 -> 227
window, uncompressed. These tests hold the three answers apart: a large JSON body
gzipped for a client that asks, a small one or one to a client that does not ask
sent as it is, and a range of a file served uncompressed so that its bytes keep
the offsets its ``Content-Range`` names.
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.testclient import TestClient

from protea.api.middleware import ResponseCompressionMiddleware
from protea.api.middleware.compression import MINIMUM_SIZE

#: A body of repetitive JSON well above the floor, as a window's summary is.
ROWS = [{"cell": "NK:MFO", "f": 0.4405, "tau": 0.57, "edge": None}] * 200


def _app(pdf: Path | None = None) -> FastAPI:
    app = FastAPI()
    app.add_middleware(ResponseCompressionMiddleware)

    @app.get("/large")
    def large() -> list[dict[str, object]]:
        return ROWS

    @app.get("/small")
    def small() -> dict[str, str]:
        return {"status": "ok"}

    if pdf is not None:

        @app.get("/thesis.pdf")
        def thesis() -> FileResponse:
            return FileResponse(pdf, media_type="application/pdf")

    return app


def test_a_large_json_body_is_gzipped_for_a_client_that_asks() -> None:
    client = TestClient(_app())

    response = client.get("/large", headers={"Accept-Encoding": "gzip"})

    assert response.headers["content-encoding"] == "gzip"
    assert "accept-encoding" in response.headers["vary"].lower()
    # The client decodes it back to the very rows the route returned.
    assert response.json() == ROWS
    assert int(response.headers["content-length"]) < len(json.dumps(ROWS)) / 10


def test_a_body_under_the_floor_or_to_a_client_that_does_not_ask_is_sent_as_it_is() -> None:
    client = TestClient(_app())

    assert len(json.dumps({"status": "ok"})) < MINIMUM_SIZE
    small = client.get("/small", headers={"Accept-Encoding": "gzip"})
    assert "content-encoding" not in small.headers
    plain = client.get("/large", headers={"Accept-Encoding": "identity"})
    assert "content-encoding" not in plain.headers
    assert plain.json() == ROWS


def test_a_byte_range_of_a_file_keeps_the_offsets_it_names(tmp_path: Path) -> None:
    """A PDF viewer reads the thesis in ranges; a gzipped range would not be the bytes asked for."""
    pdf = tmp_path / "thesis.pdf"
    body = b"%PDF-1.7\n" + bytes(range(256)) * 40
    pdf.write_bytes(body)
    client = TestClient(_app(pdf))

    ranged = client.get(
        "/thesis.pdf", headers={"Accept-Encoding": "gzip", "Range": "bytes=100-2099"}
    )

    assert ranged.status_code == 206
    assert "content-encoding" not in ranged.headers
    assert ranged.headers["content-range"] == f"bytes 100-2099/{len(body)}"
    assert ranged.content == body[100:2100]
    # The whole file, asked for without a range, may travel compressed: the client
    # decodes it to the same bytes.
    whole = client.get("/thesis.pdf", headers={"Accept-Encoding": "gzip"})
    assert whole.headers["content-encoding"] == "gzip"
    assert whole.content == body


def test_the_platform_api_compresses_its_responses() -> None:
    """Wired into the app the platform runs, not only into the tests' own."""
    settings = MagicMock()
    settings.db_url = "sqlite:///:memory:"
    settings.amqp_url = "amqp://guest:guest@localhost/"
    settings.allowed_origins = ()
    with (
        patch("protea.api.app.load_settings", return_value=settings),
        patch("protea.api.app.build_session_factory", return_value=MagicMock()),
    ):
        from protea.api.app import create_app

        app = create_app(Path("/fake/root"))

    response = TestClient(app).get("/openapi.json", headers={"Accept-Encoding": "gzip"})

    assert response.status_code == 200
    assert response.headers["content-encoding"] == "gzip"
    assert "paths" in response.json()
