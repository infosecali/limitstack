# HTTP clients and shared quotas

[Overview](../README.md) · [API reference](API.md) · [HTTPX example](../examples/httpx_example.py) · [aiohttp example](../examples/aiohttp_example.py)

## A small book catalog

Suppose a client reads books and reviews from a catalog service. Both endpoints count against the same global budget. A second quota covers all catalog requests, and a third applies separately to each endpoint. If the books endpoint asks for a pause, the client should still be able to fetch reviews.

| Budget | Object | Scope |
| --- | --- | --- |
| Global | `Limiter(8, 1, concurrency=4)` | All requests using this object |
| Group | `Limiter(6, 1, concurrency=3)` | All catalog requests |
| Books | `Limiter(2, 1, concurrency=1)` | Calls to `/books/<id>`, including retries |
| Reviews | `Limiter(4, 1, concurrency=2)` | Calls to `/reviews/<id>`, including retries |

These are example values. Each rolling window allows a burst up to its full size if enough concurrency slots are free. Use `Limiter(1, 0.25)` when the server requires starts at least 250 milliseconds apart.

Reuse each limiter object across every caller that shares the same rule. Creating a new limiter inside the function that sends a request gives each attempt a fresh allowance. A different book ID or page number does not need a new quota. Limiter state belongs to one event loop.

## Option 1 · One request per callback

The [HTTPX example](../examples/httpx_example.py) sets global and group limits once. Each operation uses a copy of the lane with its own `call_limiter`. The client connection pool stays open until both operations have finished. This pattern works when each callback performs one HTTP attempt.

```python
from limitstack import Lane, Limiter

shared = Limiter(8, 1, concurrency=4)
catalog = Limiter(6, 1, concurrency=3)
base = Lane(limit=3, global_limiter=shared, group_limiter=catalog)
books = base.replace(call_limiter=Limiter(2, 1, concurrency=1))
reviews = base.replace(call_limiter=Limiter(4, 1, concurrency=2))
```

Pass a callable and unstarted inputs to `books.map` or `books.stream`. The lane controls admission before the callback runs. A callback that sends three HTTP requests consumes one start per scope, so use the next pattern when a callback needs multiple requests.

## Option 2 · Select the operation inside the worker

The [aiohttp example](../examples/aiohttp_example.py) reads jobs from a mixed stream and selects a limiter by operation. Use one `admit` context around each network attempt. Release the slots before doing work that does not require them.

```python
from limitstack import admit


async def get_page(session, url, shared, catalog, operation):
    async with (
        admit(shared, catalog, operation),
        session.get(url, allow_redirects=False) as response,
    ):
        response.raise_for_status()
        return await response.json()
```

For pagination, call `get_page` once per page. Wait for the response body to be read before releasing the slots. Pass only trusted URLs to an authenticated HTTP client and validate continuation URLs before following them. The snippet propagates HTTP errors directly. The runnable examples also demonstrate retry handling.

Avoid attaching a limiter to the outer lane and then reacquiring the same limiter inside `admit`. That can charge one request twice or leave it waiting for a slot it already holds. Limiter objects passed together to a single `admit` are deduplicated.

## Rate-limit responses and retries

Both examples start a loopback server that returns HTTP 429 on the first request for `/books/1`. It supplies a one-second `Retry-After` value. The examples make six successful requests and one failed attempt.

1. Read the status and relevant headers. The library treats a normally returned integer status as a successful callback value.
2. Select the scope affected by the server policy. The sample server throttles only books. A global cooldown would also delay reviews.
3. Use `scope.pause(seconds)` before releasing the request. The [shared helper](../examples/_demo.py) accepts delay seconds or an HTTP date. Later pauses can extend the deadline. Already running requests continue.
4. Raise the narrow exception configured for retries. Both examples use `Throttled` with a bounded number of retries for GET requests. A malformed or absent delay falls back to the configured backoff.
5. The next attempt must have capacity in every applicable scope. Sleeping during backoff holds a worker but releases the active HTTP slots. If every worker is waiting on one operation, use separate bounded pools for independent operations while sharing the global limit.

Choose one retry owner. Retries performed entirely inside a transport are invisible to an outer callback limiter. Disable implicit redirects or retries when you need an exact attempt count. A request containing several logical operations also consumes one start, unless you pass a cost to `admit`. The library does not estimate per-operation billing or enforce remote quotas across processes.

## Slow consumers and cancellation

Use a bounded writer queue and await the handoff. For large response bodies, perform the handoff after releasing the HTTP slots but before returning from the worker. Return a small result such as a book ID. This keeps large bodies out of the stream's result queue. Queue sizes count items, so use a separate byte budget when payload sizes vary significantly.

Use `contextlib.aclosing` when a consumer can stop early. Close the stream before closing its client. A timeout on an automatically admitted callback excludes quota wait. A manual `admit` inside a callback counts toward that callback's timeout. Use an outer deadline to cover the entire operation.

## Run the demonstration

```bash
uv run --locked python -m examples.httpx_example
uv run --locked python -m examples.aiohttp_example
uv run --locked python -m pytest tests/test_http.py -q
```

The integration tests check the retry interval, the returned IDs, the total attempt count, and progress on the unaffected endpoint during the pause. No network service outside the local machine is involved.
