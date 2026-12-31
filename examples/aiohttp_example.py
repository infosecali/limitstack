"""Run with uv run --locked python -m examples.aiohttp_example."""

from __future__ import annotations

import asyncio
from contextlib import aclosing

import aiohttp

from examples._demo import Throttled, local_api, throttle
from limitstack import Backoff, Limiter, admit, stream


async def collect(base: str) -> list[str]:
    app = Limiter(max_calls=8, period=1, concurrency=4)
    group = Limiter(max_calls=6, period=1, concurrency=3)
    operations = {
        "books": Limiter(max_calls=2, period=1, concurrency=1),
        "reviews": Limiter(max_calls=4, period=1, concurrency=2),
    }
    jobs = ((name, i) for i in range(1, 4) for name in operations)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session:

        async def fetch(job: tuple[str, int]) -> str:
            name, i = job
            quota = operations[name]
            # Bind dynamic scopes at the actual request boundary. Do not also
            # pass those same scopes to stream() or the attempt is counted twice.
            async with (
                admit(app, group, quota),
                session.get(f"{base}/{name}/{i}", allow_redirects=False) as response,
            ):
                body = await response.text()
                if response.status == 429:
                    throttle(quota, response.headers.get("Retry-After"))
                response.raise_for_status()
                return body

        results = stream(
            fetch, jobs, limit=6, retries=2, retry_on=Throttled, backoff=Backoff.exponential(0.1)
        )
        async with aclosing(results) as rows:
            return sorted([row async for row in rows])  # small demo only


async def main() -> None:
    async with local_api() as (base, hits):
        print(await collect(base))
        print(f"{len(hits)} HTTP attempts including one retry")


if __name__ == "__main__":
    asyncio.run(main())
