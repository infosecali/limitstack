"""Local fixture and HTTP policy shared by the two client examples."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from time import monotonic

from limitstack import Limiter


class Throttled(Exception):
    """An idempotent request may be retried after its scope is unblocked."""


def retry_after(value: str | None) -> float | None:
    """Read delay seconds or an HTTP date. Invalid/missing means use backoff."""
    if not value:
        return None
    value = value.strip()
    try:
        if value.isascii() and value.isdigit():
            return float(int(value))
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            date = date.replace(tzinfo=timezone.utc)
        return max(0.0, (date - datetime.now(timezone.utc)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return None


def throttle(scope: Limiter, header: str | None) -> None:
    """The fixture explicitly throttles a single operation, never the entire app."""
    delay = retry_after(header)
    if delay is not None:
        scope.pause(delay)
    raise Throttled("HTTP 429")


@asynccontextmanager
async def local_api() -> AsyncIterator[tuple[str, list[tuple[str, float]]]]:
    """Serve only loopback GET requests. The first /books/1 returns 429."""
    hits: list[tuple[str, float]] = []
    first = True

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal first
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5)
            path = head.split(b" ", 2)[1].decode("ascii")
            hits.append((path, monotonic()))
            if path == "/books/1" and first:
                first = False
                status = b"429 Too Many Requests\r\nRetry-After: 1"
                body = b"retry"
            else:
                status = b"200 OK"
                body = path.encode()
            writer.write(
                b"HTTP/1.1 "
                + status
                + b"\r\nConnection: close\r\nContent-Length: "
                + str(len(body)).encode()
                + b"\r\n\r\n"
                + body
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async with await asyncio.start_server(handle, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        yield f"http://127.0.0.1:{port}", hits
