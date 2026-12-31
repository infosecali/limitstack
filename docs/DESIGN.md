# Implementation review and design decisions

[Overview](../README.md) · [API](API.md) · [HTTP](HTTP.md) · [Verification](TESTING.md)

## Why fork Tasklane

[Tasklane 0.1.0](https://github.com/jpwm2/tasklane/tree/3256ac0490e10f6fecceaf04f70c00247f2018ed) offers a small asyncio worker pool, support for lazy sources, a typed API, per-attempt timeouts and retry policies. Its release contains six Python modules with 820 physical lines including docstrings and overloads. Preserving that design kept the fork independent of HTTP clients and external infrastructure. This fork changes the package name and adds explicit shared state for quotas.

The review compared the release source to the installed package. The 55 original tests passed on CPython 3.15.3 with both asyncio and zuvloop 0.0.22. The additional cases below exercise behaviors that successful finite batches do not cover.

## Follow a request

```mermaid
flowchart TD
    Source["Sync or async source"] --> Feed["Feeder"]
    Feed --> Input["Bounded input queue"]
    Input --> Worker["One worker per slot"]
    Worker --> Check{"All scopes ready?"}
    Check -->|No| Wait["Wait on one blocked scope"]
    Wait --> Check
    Check -->|Yes| Run["Reserve all scopes and run one attempt"]
    Run --> Release["Release active slots"]
    Release --> Retry{"Retryable failure?"}
    Retry -->|Yes| Delay["Backoff inside worker"]
    Delay --> Check
    Retry -->|No| Output["Bounded result queue"]
    Output --> Consumer["Stream consumer or ordered collector"]
```

1. [`_lane.py`](../src/limitstack/_lane.py) forwards immutable configuration. `replace` preserves the identities of unchanged limiters.
2. [`_core.py`](../src/limitstack/_core.py) builds invocation settings. A feeder enumerates inputs lazily, assigning an index. Each worker takes one item, attempts it and hands a completion to the output queue.
3. [`_limits.py`](../src/limitstack/_limits.py) checks cooldowns, rolling timestamps and concurrency. It checks the narrowest supplied scope first. If blocked, the caller waits on that scope only. After waking it checks every scope again. The successful check and reservations have no intervening `await` on the owning event loop.
4. [`_ratelimit.py`](../src/limitstack/_ratelimit.py) provides the original smooth token-bucket pacing for a run with only `rate_limit`. When combining smooth pacing and shared scopes, the equivalent one-start local interval participates in the same admission decision.
5. [`_retry.py`](../src/limitstack/_retry.py) computes delay and optional jitter. The admission context exits before retry eligibility and backoff. A new attempt must requalify.
6. [`_progress.py`](../src/limitstack/_progress.py) exposes consumption counters and active worker count. A stream yields in completion order. The ordered collector places results by index.

## What changed and why

| Original behavior | Reproduction or source | Fork behavior |
| --- | --- | --- |
| A `Lane` carried settings only | Two overlapping maps with `limit=2` reached four active callbacks. Twenty sequential single-item maps with `rate_limit=20` could all take their first permit in under a millisecond in one local trial. | Per-run settings still have their original meaning. An explicit shared `Limiter` persists across calls and lanes. |
| Output queue had no upper bound | [Original queue construction](https://github.com/jpwm2/tasklane/blob/v0.1.0/src/tasklane/_core.py#L169-L205). A stopped writer allowed every synthetic page to finish. | Input and output queues each hold at most `limit` items. Workers block on a full output queue. |
| A worker could disappear without notifying its parent | An independently cancelled child or an exception in `retry_on` left the caller waiting for an exit marker that could never arrive. The other nine jobs completed. | A supervised worker sends the underlying failure to the consumer. The consumer cancels and joins the other tasks. |
| Cancelled input could look complete | A source yielded two records then raised `CancelledError`. The original map returned both records normally. | The feeder records cancellation and propagates it after accepted work drains. A stream may already have yielded rows. |
| Progress could report impossible concurrency | After 100 callbacks finished and two results were consumed, four workers reported 98 jobs in flight. | A counter brackets actual worker processing. Results waiting for consumption are excluded. |
| An invalid worker count could fail after creating tasks | A nonintegral `limit` cannot construct a worker range. | Validate pool settings before launching the feeder. Non-item control-flow exceptions bypass item retries and result collection. |

The [lifecycle tests](../tests/test_contracts.py) cover the first set of failure and buffering cases. The [quota tests](../tests/test_limits.py) cover shared and local ceilings, paused scopes, deduplication, retries, timeouts, cancellation, sequential calls and event-loop affinity.

## Stopped-writer experiment

The [backpressure benchmark](../benchmarks/backpressure.py) generates 2,048 distinct 32 KiB pages from an async iterator. Eight workers feed an eight-item writer queue. The writer is initially stopped. The benchmark waits for fetches to plateau, samples Python allocations with `tracemalloc`, then resumes the writer and checks the count and checksum.

Measured on Linux x86-64, CPython 3.15.3 and zuvloop 0.0.22. Both runs used the same benchmark and fixture. The memory numbers are traced live Python allocations at the pause, excluding other process and host memory.

| Handoff location | Tasklane 0.1.0 fetched | limitstack fetched | Original live MiB | Fork live MiB |
| --- | ---: | ---: | ---: | ---: |
| Consumer enqueues page | 2,048 | 25 | 64.255 | 0.825 |
| Worker enqueues page and returns ID | 16 | 16 | 0.529 | 0.534 |

The fork's 25 pages consist of eight queued for the writer, one held by the blocked consumer, eight buffered results and up to eight worker-held results. Moving the handoff into each worker reduced the corresponding count to eight queued plus eight worker-held pages. All 2,048 pages drained in each case. These counts depend on the fixture. The queues limit item counts and do not impose a byte ceiling.

## Rate limiting observations

A local HTTP experiment with an illustrative target of 500 starts per second compared the original `tasklane.amap` with `asynciolimiter` 1.2.0 plus an asyncio semaphore. The loopback aiohttp server waited 10 ms and returned 8 KiB. Each configuration ran three batches of 750 requests with a concurrency cap of 20. The table shows median observed callback starts per second. This baseline used the original smooth pacing path. It does not measure shared rolling-window throughput.

| Event loop | Tasklane | StrictLimiter | Limiter with catch-up |
| --- | ---: | ---: | ---: |
| asyncio | 386.47 | 384.29 | 499.72 |
| zuvloop | 306.81 | 321.55 | 499.23 |

Catch-up scheduling can produce closely spaced requests after delays. Strict spacing can underuse capacity at short intervals because event-loop wakeups run late. Use rolling budgets where bursts are allowed and minimum spacing where they are unsafe. Remeasure with the actual host, transport and request mix. These measurements provide no production throughput guarantee.

A separate loopback probe returned a 429 with `Retry-After: 1`. Returning an integer status produced no retry. Raising a client response error with a fixed 20 ms backoff produced a second request about 22 ms later. Explicitly respecting the header delayed the retry to about 1,002 ms. The fork exposes a scope-level `pause` and the HTTP examples classify the response. The scheduler never guesses an HTTP policy.

## Resource costs and limits

- **Queues.** With worker count `W`, each run has one feeder, `W` workers, two queues of capacity `W` and consumer state. A feeder may hold a pending input. A worker may hold a completed result. Network clients, user-owned buffers and retained results have separate memory costs.
- **Quota state.** Each rolling limiter stores one monotonic timestamp and cost per admitted start until expiration, bounded by `max_calls`. A concurrency-only limiter retains no timestamps. Removing expired entries has amortized constant cost per recorded start. A first check after a long idle interval can remove an entire window.
- **Waiters.** A lock serializes waiting on each blocked scope so one waiter at a time sleeps for its deadline or waits on a release event. New callers queue behind it, which keeps low costs from overtaking a high one on that limiter. A caller that needs several limiters, each kept full by other callers, loses its place in one while it waits for another and has no progress guarantee. No lock spans the HTTP request. No background polling task or disk index is required. The algorithm provides no strict FIFO fairness across scopes.
- **Isolation.** All shared admission depends on cooperative execution in one loop. Use objects owned by that loop. A process restart resets all state. No distributed coordinator, persistence, fair scheduler or durable retry queue is included.
- **Context.** Workers run multiple items. Bind and reset per-item context variables in `try/finally`. An upstream one-worker probe retained the previous item's value without a reset. The fork deliberately avoids allocating a new task per ordinary item for isolation.
- **Early exit.** A retained async generator can remain live after `break`. In an original 32-item run, all callbacks finished after an unclosed break. Using `contextlib.aclosing` stopped work after the first result. The bounded fork still needs deterministic close to release resources.
- **Prestarted tasks.** Passing 24 already scheduled tasks to `gather(limit=2)` let all 24 begin in the original test. Passing unstarted coroutines held the peak at two. Always control creation when a strict limit matters.

## Review references

- [Original worker engine](https://github.com/jpwm2/tasklane/blob/v0.1.0/src/tasklane/_core.py)
- [Original Lane settings](https://github.com/jpwm2/tasklane/blob/v0.1.0/src/tasklane/_lane.py)
- [Original rate limiter](https://github.com/jpwm2/tasklane/blob/v0.1.0/src/tasklane/_ratelimit.py)
- [Python queue semantics](https://docs.python.org/3/library/asyncio-queue.html)
- [Explicit async-generator cleanup](https://docs.python.org/3/library/contextlib.html#contextlib.aclosing)
