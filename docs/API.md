# API and execution semantics

[Overview](../README.md) · [HTTP integration](HTTP.md) · [Design](DESIGN.md) · [Tests](TESTING.md)

All public symbols are exported from `limitstack`. The modules prefixed with an underscore are implementation details. Times are in seconds. Calls suspend the current asyncio task when capacity is unavailable.

## Limiter

```text
Limiter(max_calls=None, period=1.0, *, concurrency=None)
```

A limiter holds live state. Create one per budget and keep it until every operation using that budget has finished. A limit can represent a service, endpoint group, individual route, or any other scope your service enforces.

| Argument | Type | Meaning |
| --- | --- | --- |
| `max_calls` | positive integer or `None` | Units allowed during a rolling period. A start uses one unit unless `admit` is given a cost. Omitting it removes the time quota. |
| `period` | positive finite number | Duration of the rolling window. Has no effect for concurrency-only limits. |
| `concurrency` | positive integer or `None` | Maximum simultaneous reservations. Omitting it removes the slot cap. |

At least one of `max_calls` and `concurrency` is required. Invalid numeric bounds raise `ValueError`. Configuration is fixed after construction. There is no automatic replacement or reset. The limiter binds to the running loop on first admission or pause. Reusing a bound limiter on a different loop raises `RuntimeError`.

### Window behavior

For `Limiter(3, 5)` three starts at times 0, 1, and 2 occupy the rolling window. A fourth may start at time 5 when the oldest expires. If all three start together, the next three may start together five seconds later. There is no background refill task. Expired records are discarded on demand using a monotonic clock.

Choose `Limiter(1, 1 / rps)` for shared, evenly spaced starts. To apply both sustained and short-window controls, supply separate budgets to `admit`. Always keep the units explicit. `Limiter(3, 1)` and `Limiter(15, 5)` have equal long-term averages but permit different bursts.

### Pause and inspect

```python
scope.pause(2.5)
active = scope.in_flight
```

`pause` is synchronous and must be called on the owning event loop. It extends the block deadline to the later of the existing value and now plus the specified delay. A zero delay cannot undo a longer cooldown. Negative, infinite and NaN values raise `ValueError`. Already admitted requests continue. Waiting calls recheck the deadlines after waking.

`in_flight` counts live admissions in this scope, including work done inside the protected callback after its HTTP response arrives. It excludes workers waiting to enter. For exact socket-level metrics, measure the network client itself.

## admit

```python
from limitstack import admit


async def fetch(client, url, app, group, operation):
    async with admit(app, group, operation):
        response = await client.get(url)
        response.raise_for_status()
        return response.content
```

Accepts any number of positional limiter instances or `(limiter, cost)` pairs. Repeated references inside one acquisition count once, at the highest cost given. All scopes are checked, then charged together in a single event-loop turn. No partial reservation is held while a different scope is blocked. A waiting task can be cancelled without spending a rate permit. After admission, every exit returns concurrency slots. The recorded start remains until its window expires, including on exceptions, timeouts, and cancellations.

### Requests with different costs

Some services charge a request more than one unit. Set `max_calls` to the number of units in the period and pass the cost with the limiter.

```python
requests = Limiter(100, 1)  # 100 requests per second
units = Limiter(500, 1)  # 500 units per second


async def send_batch(client, url, items):
    async with admit(requests, (units, 2 * len(items))):
        return await client.post(url, json=items)
```

The whole cost is reserved in one step, so waiting batches do not hold parts of the budget. A cost applies only to that limiter's `max_calls`. An attempt always takes one concurrency slot. Costs must be positive integers no higher than `max_calls`, and a cost above 1 needs a limiter with `max_calls`. Anything else raises `ValueError`. The limiters of a lane, `amap`, `stream` and `gather` charge one unit per attempt. Use `admit` inside the callback for other costs.

Do not nest admissions of the same budget. With one slot, an outer context would wait for its own release. Always combine related budgets in one `admit(...)` call. For a deadline that includes quota waits, wrap the entire context in `asyncio.timeout` on Python 3.11+, or wrap a coroutine containing it with `asyncio.wait_for`.

## amap and stream

These two functions have the same parameters.

```text
amap(func, items, *, limit=16, retries=0, backoff=None, retry_on=Exception,
     timeout=None, return_exceptions=False, rate_limit=None,
     global_limiter=None, group_limiter=None, call_limiter=None,
     on_progress=None)

stream(func, items, *, limit=16, retries=0, backoff=None, retry_on=Exception,
       timeout=None, return_exceptions=False, rate_limit=None,
       global_limiter=None, group_limiter=None, call_limiter=None,
       on_progress=None)
```

`func` is an async callable taking one item. `items` can be an iterable or an async iterable. Generators avoid materializing very large sources. A blocking synchronous generator still blocks the event loop.

| Option | Default | Detailed behavior |
| --- | --- | --- |
| `limit` | 16 | Positive worker count per invocation. Sets both internal queue capacities separately. |
| `global_limiter` | `None` | Shared global limiter. Pass the same object to every relevant job. |
| `group_limiter` | `None` | Optional intermediate limit shared across operations for the same group. |
| `call_limiter` | `None` | Optional operation-specific limiter. Applies to every attempt in this invocation. Use `admit` inside a callback for variable scopes. |
| `rate_limit` | `None` | Positive finite starts per second. First attempt can start immediately. Smooth pacing is local to this run. Shared quotas apply at the same time. |
| `retries` | 0 | Number of additional attempts after the first failure. Nonnegative integer. |
| `retry_on` | `Exception` | Exception type, tuple of types, or synchronous predicate taking the exception. Narrow this before enabling retries. |
| `backoff` | `None` | Default exponential backoff with full jitter. See below. |
| `timeout` | `None` | Per-attempt timeout in seconds for the callback. Does not cover automatic quota admission or retry sleep. A manual `admit` inside the callback is part of its runtime. |
| `return_exceptions` | `False` | Turn exhausted item failures into result values. Infrastructure failures and cancellations still propagate. |
| `on_progress` | `None` | Synchronous callback receiving one `Progress` snapshot per consumed item, including final failures. |

### Ordered results

`await amap(...)` returns a list in input order. A sized input gets a preallocated result list. An unsized source uses an index mapping until the final list can be produced. Both retain all results. Use finite inputs and ensure a custom `__len__` is accurate. `return_exceptions=True` preserves the corresponding input index on failures.

### Completion-order streaming

```python
from contextlib import aclosing
from limitstack import stream


async def consume(fetch, jobs, writer, app, operation):
    results = stream(fetch, jobs, limit=8, global_limiter=app, call_limiter=operation)
    async with aclosing(results) as rows:
        async for row in rows:
            await writer.put(row)
```

`stream` returns an async generator. The pool starts on the first iteration. Use `aclosing` when a loop might stop early, especially when retaining a reference. Awaiting `writer.put` propagates pressure only if that writer queue is bounded. The stream yields values without their input indexes. Return a small record containing the group, operation and item ID when you need attribution. Returning an exception alone might not identify its source.

### Failure and cleanup

An unhandled item error reaches the consumer in completion order. On failure the pool cancels remaining tasks and awaits cleanup. Earlier side effects are not rolled back. Failed source iterators, including cancelled input operations, propagate after already accepted items have drained. A callback's `CancelledError` or a broken retry predicate terminates the pool instead of leaving a missing worker exit marker. A progress callback exception terminates that invocation. Use separate supervised invocations for independent jobs.

A task that deliberately suppresses cancellation or performs blocking work can delay shutdown. Async context managers for client sessions, files, and source iterators belong to the caller. Close the stream before its dependencies.

## Lane

`Lane` is an immutable configuration. Its constructor accepts the same options as `amap` except `return_exceptions`, with these positional fields in order.

```text
Lane(
    limit=16,
    retries=0,
    backoff=None,
    retry_on=Exception,
    timeout=None,
    rate_limit=None,
    on_progress=None,
    global_limiter=None,
    group_limiter=None,
    call_limiter=None,
)
```

- `await lane.map(func, items)` returns an ordered list.
- `lane.stream(func, items)` yields results in completion order.
- `await lane.gather(*coros)` uses the concurrency, pacing, shared limits, timeout and progress settings. Retry settings are ignored.
- `lane.replace(**changes)` returns a new lane. Unchanged limiter objects retain their identity and current usage.

Each invocation starts a separate pool. Reusing a lane alone does not combine its per-run worker counts or smooth rate settings. Explicit shared limiters carry those constraints across pools. Use the top-level functions to collect exceptions as results.

## gather

```text
gather(
    *coros,
    limit=16,
    timeout=None,
    rate_limit=None,
    global_limiter=None,
    group_limiter=None,
    call_limiter=None,
    return_exceptions=False,
    on_progress=None,
)
```

Pass fresh coroutine objects such as `fetch(1)`. Pre-scheduled tasks and futures may already be running before this function sees them. It cannot retroactively throttle them. The entire argument tuple and result list remain resident, so use `stream` for large inputs. A coroutine cannot be replayed. For retryable work, pass a callable and items to `amap` or `stream`.

## Backoff

| Constructor | Delay before jitter, with `n=0` for the first retry |
| --- | --- |
| `Backoff.exponential(base=0.1, factor=2.0, max_delay=30.0, jitter=True)` | `min(max_delay, base * factor**n)` |
| `Backoff.linear(step=0.1, max_delay=30.0, jitter=True)` | `min(max_delay, step * (n + 1))` |
| `Backoff.constant(delay=0.1, jitter=False)` | `delay` |

`delay_for(n)` returns seconds. Full jitter chooses a value from zero through the computed delay. A server's required minimum delay should go into `scope.pause`. A jittered delay alone may be shorter than the server requires. Automatic admission repeats after backoff and rechecks any remaining cooldown.

A worker remains occupied during backoff, but automatic shared concurrency slots have already been released. Retry only safe, repeatable work. If two nested retry policies allow three attempts each, a single item can generate nine physical attempts. Keep one retry owner.

## Progress

The callback runs on the event loop. Put expensive logging or persistence behind a bounded handoff. Each immutable snapshot includes `completed`, `succeeded`, `failed`, `total`, `in_flight`, and monotonic `elapsed` seconds. `completed` counts consumed final outcomes, never individual retries. `in_flight` counts workers processing items, including workers waiting on admission and retry sleep. It excludes completed results waiting in the output queue.

`remaining` and `fraction` are `None` for unknown totals. `fraction` is also `None` for a zero total. `rate` is average consumed outcomes per elapsed second. With slow writers it may lag actual request completions. None of these fields establishes durable completion.
