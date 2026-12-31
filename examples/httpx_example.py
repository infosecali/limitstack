"""Run with uv run --locked python -m examples.httpx_example."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from contextlib import aclosing

import httpx

from examples._demo import Throttled, local_api, throttle
from limitstack import Backoff, Lane, Limiter


async def collect(base: str) -> list[str]:
    # Create these once and reuse the same objects across calls.
    app = Limiter(max_calls=8, period=1, concurrency=4)
    group = Limiter(max_calls=6, period=1, concurrency=3)
    books = Limiter(max_calls=2, period=1, concurrency=1)
    reviews = Limiter(max_calls=4, period=1, concurrency=2)
    common = Lane(
        limit=3,
        global_limiter=app,
        group_limiter=group,
        retries=2,
        retry_on=Throttled,
        backoff=Backoff.exponential(0.1),
    )
    async with httpx.AsyncClient(
        base_url=base, timeout=5, trust_env=False, follow_redirects=False
    ) as client:

        async def operation(name: str, quota: Limiter) -> list[str]:
            lane = common.replace(call_limiter=quota)

            async def fetch(i: int) -> str:
                # One callback is one HTTP attempt. Task retries re-enter all limits.
                response = await client.get(f"/{name}/{i}")
                if response.status_code == 429:
                    throttle(quota, response.headers.get("Retry-After"))
                response.raise_for_status()
                return response.text

            async with aclosing(lane.stream(fetch, range(1, 4))) as rows:
                return [row async for row in rows]  # small demo only

        # Wait for both operations before closing the shared HTTP connection pool.
        results = await asyncio.gather(
            operation("books", books), operation("reviews", reviews), return_exceptions=True
        )
        return merge(results)


def merge(results: Iterable[list[str] | BaseException]) -> list[str]:
    rows = []
    for result in results:
        if isinstance(result, BaseException):
            raise result
        rows.extend(result)
    return sorted(rows)


async def main() -> None:
    async with local_api() as (base, hits):
        print(await collect(base))
        print(f"{len(hits)} HTTP attempts including one retry")


if __name__ == "__main__":
    asyncio.run(main())
