# LimitStack

Control request rates, concurrency, and backpressure in Python with one asyncio library. Stack global, group, and per-operation limits on each request, including retries. Bounded queues slow producers when consumers fall behind.

Python 3.10+ · asyncio · typed · no required runtime dependencies · MIT

## Install

Install the core library with `python -m pip install limitstack` or `uv add limitstack`.
The core uses only the standard library. To include an HTTP client, install
`limitstack[httpx]` or `limitstack[aiohttp]`.

## Limit one request

Use `admit` to check several limits together before an operation starts.
Here, a request with a cost of five consumes five units of the shared budget
and one concurrency slot. Waiting for a slot spends no units.

```python
import asyncio

from limitstack import Limiter, admit


async def main() -> None:
    budget = Limiter(max_calls=20, period=1)
    operation = Limiter(concurrency=2)

    async def request(cost: int) -> None:
        async with admit((budget, cost), operation):
            await asyncio.sleep(0.01)  # replace with one HTTP attempt

    await asyncio.gather(request(5), request(1), request(5))


asyncio.run(main())
```

## One shared global limit and one limit per operation

This example is runnable. The numbers illustrate API behavior and are independent of any service's actual quotas.

```python
import asyncio
from limitstack import Lane, Limiter


async def fetch(item: int) -> int:
    await asyncio.sleep(0.01)  # replace with one HTTP attempt
    return item


async def main() -> None:
    app = Limiter(max_calls=10, period=1, concurrency=4)
    group = Limiter(max_calls=8, period=1, concurrency=3)
    books = Limiter(max_calls=3, period=1, concurrency=2)
    reviews = Limiter(max_calls=5, period=1, concurrency=2)

    base = Lane(limit=4, global_limiter=app, group_limiter=group)
    book_lane = base.replace(call_limiter=books)
    review_lane = base.replace(call_limiter=reviews)

    book_ids, review_ids = await asyncio.gather(
        book_lane.map(fetch, range(6)),
        review_lane.map(fetch, range(10, 16)),
    )
    print(book_ids, review_ids)


asyncio.run(main())
```

The two lanes can each create four workers. Across both, at most three callbacks can hold the group quota and each operation can have at most two active calls. Other groups can use any remaining global capacity. Each attempt spends one start in every applicable rolling window. Duplicate references within a single admission count once.

**Reuse the limiter instances.** Building a new `Limiter` for every page resets its history. A shared limiter works across overlapping and sequential calls on one event loop. It cannot coordinate processes, hosts, or independent event loops.

## Choose the interface

| Need | Start with | Result |
| --- | --- | --- |
| Apply limits around an existing HTTP request | `async with admit(app, group, operation)` | One admitted attempt, automatic slot release |
| Process a large async source | `async for item in stream(fetch, source, ...)` | Bounded results in completion order |
| Collect a finite batch | `await amap(fetch, items, ...)` | List in input order |
| Limit a handful of unstarted coroutines | `await gather(a(), b(), ...)` | Ordered results without automatic retries |
| Reuse settings across jobs | `Lane(...).replace(call_limiter=...)` | New configuration sharing the same unchanged quota objects |

Use `admit` **or** bind quotas to the lane for a particular attempt. Nesting both around one request with the same objects can double charge or deadlock at concurrency one. For a callback that fetches multiple pages, put `admit` around each individual HTTP attempt.

## What the controls mean

| Setting | Lifetime and behavior |
| --- | --- |
| `limit=16` | Workers per invocation. Also bounds each internal queue by item count. |
| `rate_limit=10` | Smooth pacing of callback attempt starts within one invocation. |
| `Limiter(10, 1)` | Up to ten admissions in a rolling second. An initial burst of ten is possible. |
| `Limiter(1, 0.1)` | Share minimum spacing of 100 ms across calls. |
| `Limiter(concurrency=8)` | At most eight attempts at once across every user of this object. |
| `admit((scope, 5))` | One attempt that uses five units of `max_calls`. |
| `scope.pause(seconds)` | Defer new starts for that scope, keeping the longest requested deadline. |
| `retries=2` | At most three total attempts per item. Set `retry_on` narrowly. |

## Run the local HTTP examples

From the project root, use [uv](https://docs.astral.sh/uv/) to install the development environment and run both local HTTP examples.

```bash
uv sync --locked --python 3.15
uv run --locked python -m examples.httpx_example
uv run --locked python -m examples.aiohttp_example
```

Both examples start an HTTP server on a random loopback port. Each makes seven attempts to fetch six items. One request receives a 429 with a one-second cooldown. Both examples run locally without credentials or a separate server.

## Documentation

- [API and execution semantics](https://github.com/infosecali/limitstack/blob/main/docs/API.md) covers signatures, timeouts, retry policies, progress, cleanup and memory.
- [HTTP integration](https://github.com/infosecali/limitstack/blob/main/docs/HTTP.md) covers shared quotas, pagination, HTTP 429 responses, and slow consumers.
- [Code review and design](https://github.com/infosecali/limitstack/blob/main/docs/DESIGN.md) traces the original implementation, reproduced failure modes, changes, and tradeoffs.
- [Verification and development](https://github.com/infosecali/limitstack/blob/main/docs/TESTING.md) covers local tests, coverage, wheel checks, and troubleshooting.
- [HTTPX example](https://github.com/infosecali/limitstack/blob/main/examples/httpx_example.py) assigns the operation limit through a lane.
- [aiohttp example](https://github.com/infosecali/limitstack/blob/main/examples/aiohttp_example.py) selects a limit dynamically for each request.

## Origin and license

Derived from [Tasklane v0.1.0](https://github.com/jpwm2/tasklane/tree/3256ac0490e10f6fecceaf04f70c00247f2018ed). The upstream copyright notice and [MIT license](https://github.com/infosecali/limitstack/blob/main/LICENSE) are retained. This fork uses an independent package name and version sequence. See [the change history](https://github.com/infosecali/limitstack/blob/main/CHANGELOG.md).
