"""Gzip for the responses a client accepts it for, but a byte range of a file.

**Why.** The research pages read JSON by the megabyte: a full window's summary
is 3.2 MB and its paired comparisons 0.4 MB, and the API sent them as they
were. JSON this repetitive gzips to about a third (the summary to 1.0 MB) or
less (the comparisons to 65 KB), and every browser asks for it.

**What is left alone.** Starlette's ``GZipMiddleware`` compresses whatever the
request accepts, from ``minimum_size`` bytes up, and passes an event stream
through as it is. It would also compress the answer to a ``Range`` request: a
browser's PDF viewer reads the thesis in ranges (``FileResponse`` answers them
with 206), and a range whose bytes are gzipped no longer matches the offsets of
its ``Content-Range``. A request that names a range is therefore served
uncompressed, and every other one goes through the stock middleware.
"""

from __future__ import annotations

from starlette.datastructures import Headers
from starlette.middleware.gzip import GZipMiddleware
from starlette.types import ASGIApp, Receive, Scope, Send

#: Responses under this many bytes go out as they are: their headers outweigh
#: what gzip would save.
MINIMUM_SIZE = 1000


class ResponseCompressionMiddleware:
    """Gzip every response from ``minimum_size`` bytes the client accepts it for, but a range."""

    def __init__(self, app: ASGIApp, minimum_size: int = MINIMUM_SIZE) -> None:
        self.app = app
        self.gzip = GZipMiddleware(app, minimum_size=minimum_size)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and "range" not in Headers(scope=scope):
            await self.gzip(scope, receive, send)
            return
        await self.app(scope, receive, send)
