from __future__ import annotations

from collections.abc import Awaitable, Callable

import pytest
from examples import aiohttp_example, httpx_example
from examples._demo import local_api, retry_after


@pytest.mark.parametrize("collect", [httpx_example.collect, aiohttp_example.collect])
async def test_requests(collect: Callable[[str], Awaitable[list[str]]]) -> None:
    async with local_api() as (base, hits):
        assert await collect(base) == [
            f"/{op}/{i}" for op in ("books", "reviews") for i in range(1, 4)
        ]
    assert len(hits) == 7
    attempts = [t for p, t in hits if p == "/books/1"]
    assert len(attempts) == 2 and attempts[1] - attempts[0] >= 0.99
    assert any(p.startswith("/reviews/") and t < attempts[0] + 0.90 for p, t in hits)
    assert all(t >= attempts[0] + 0.99 for p, t in hits if p in ("/books/2", "/books/3"))


def test_retry_header() -> None:
    assert retry_after(None) is None
    assert retry_after("bogus") is None
    assert retry_after(" 5 ") == 5
    assert retry_after("0") == 0
    assert retry_after("Wed, 21 Oct 2015 07:28:00 GMT") == 0
