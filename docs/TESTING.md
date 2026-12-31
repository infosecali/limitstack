# Verification and development

[Overview](../README.md) · [Design review](DESIGN.md) · [API](API.md)

## Reproduce the checks

Run these commands from the repository root. The development group installs the test runner, both optional HTTP clients, coverage, Ruff and mypy. The runtime package needs only the standard library.

```bash
uv sync --locked --python 3.15
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
uv run --locked coverage run -m pytest -q
uv run --locked coverage report
uv run --locked python -m examples.httpx_example
uv run --locked python -m examples.aiohttp_example
uv build
```

For Linux with Python 3.15, the optional zuvloop check selects the loop factory through a pytest plugin.

```bash
uv run --locked --with zuvloop==0.0.22 python -m pytest -p tests.zuvloop_plugin -q
```

For the supported interpreter matrix in separate temporary environments, run the following in Bash. uv can install missing interpreters and dependencies.

```bash
set -e
for version in 3.10 3.11 3.12 3.13 3.14 3.15
do
    uv run --isolated --locked --python "$version" python -m pytest -q
done
```

## Verification record for 0.2.0

Local verification used Linux x86-64. The integration tests use a loopback server bound to an ephemeral port. The examples require no accounts, API keys, or external servers.

| CPython | Event loop | Tests passed |
| --- | --- | ---: |
| 3.10.22 | asyncio | 102 |
| 3.11.18 | asyncio | 102 |
| 3.12.16 | asyncio | 102 |
| 3.13.5 | asyncio | 102 |
| 3.14.11 | asyncio | 102 |
| 3.15.3 | asyncio | 102 |
| 3.15.3 | zuvloop 0.0.22 | 102 |

Coverage with branch tracking on Python 3.15.3 reported 99% across the runtime package and 100% for the shared limiter module. Python 3.10 may omit a child cancellation message when propagating it through a task. The test checks the actual cancellation state on all versions and checks message preservation on Python 3.11 and later.

| Test file | What a failure suggests |
| --- | --- |
| [Shared limits](../tests/test_limits.py) | Broken shared state, incorrect window accounting, an early permit, unwanted cross-scope blocking or an unreleased slot |
| [Worker lifecycle](../tests/test_contracts.py) | A stalled consumer is failing to slow the source, cancellation is lost, or a worker can strand its parent |
| [HTTP integration](../tests/test_http.py) | The operation resumed before its retry deadline, an unrelated operation stalled, or a client made extra attempts |
| [Cancellation](../tests/test_cancellation.py) | Timeout or outer cancellation behavior changed |
| [Streams](../tests/test_stream.py) and [maps](../tests/test_amap.py) | Ordering, lazy input, result collection or error propagation changed |
| [Retries](../tests/test_retry.py) and [pacing](../tests/test_ratelimit.py) | Retry selection, delay calculation or minimum spacing changed |

## Reproduce the workload probes

The two benchmark scripts use Python 3.11+ for an outer timeout. The upstream comparison installs Tasklane only for that command. The optional event-loop package is likewise isolated from the core.

```bash
uv run --locked python benchmarks/stress.py
uv run --locked --with zuvloop==0.0.22 python benchmarks/stress.py --zuvloop
uv run --locked python benchmarks/backpressure.py
uv run --locked --with zuvloop==0.0.22 python benchmarks/backpressure.py --zuvloop
uv run --locked --with zuvloop==0.0.22 --with tasklane==0.1.0 python benchmarks/backpressure.py --upstream --zuvloop
```

[Stress](../benchmarks/stress.py) drives 100,000 synthetic items through 128 workers, 37 group scopes and 111 operation scopes with intermittent cooldowns. It checks for duplicate or missing IDs, verifies per-scope peak bounds and checks that all slots are returned. In the initial run the global peak reached exactly 23 on both loops. The script holds a set of IDs for verification. Its memory footprint includes that set.

[Backpressure](../benchmarks/backpressure.py) compares a paused consumer against a handoff inside the worker. Read the number of pages fetched before the writer starts and the final drained count. Traced Python allocations vary between environments. See [the measurement details](DESIGN.md) for the reference run.

## Check the distribution

From a clean checkout, build and import the wheel in a disposable environment. Use a new working directory for the environment if `.wheel-check` already exists.

```bash
uv build
uv venv .wheel-check --python 3.15
uv pip install --python .wheel-check/bin/python --no-deps dist/limitstack-0.2.0-py3-none-any.whl
.wheel-check/bin/python -c "import limitstack as a; print(a.__version__, a.__file__)"
```

The wheel includes the typed runtime and license. The examples and tests live in the source checkout. Install the optional extras only if a consuming application wants the corresponding HTTP client.

## Publishing releases

Set `__version__` in `src/limitstack/__init__.py`, update the change history and
run the checks above. Publish a GitHub release with a matching tag, such as
`v0.2.0` for version `0.2.0`. The release workflow checks the tag against the
built wheel, runs the tests and passes the wheel and source archive to a
separate publishing job. The `pypi` environment uses PyPI Trusted Publishing.
Keep the workflow filename `publish.yml` and environment name aligned with
the PyPI project settings. No long-lived PyPI token is needed.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Aggregate rate exceeds the configured value | Look for newly created limiters on each page, multiple event loops or replicas, hidden retries and callbacks that make several calls. |
| A long 429 blocks unrelated jobs | Check which object received `pause` and whether every worker is occupied waiting for the same operation. Separate pools still need a common app limiter. |
| A call stalls at concurrency one | Look for the same scope on the lane and inside the callback. Acquire all relevant scopes together once. |
| Resident memory keeps increasing | Check ordered result lists, preconstructed input lists, writer queue capacity, response size, retained exceptions, and the number of distinct limiter keys. |
| The response count is lower than expected | Distinguish a failed input iterator, cancellation, retries, discarded batch subresponses and actual durable writes. A progress counter alone cannot prove completeness. |
| Starts run below the configured target | Measure client pool wait, response time, writer stalls, retry sleep, cooldowns and event-loop timer resolution. A rate is an upper bound. |
| The CLI imports a different module | Print `limitstack.__file__` and inspect the locked dependency source. Always use this checkout or a pinned Git revision. |

## Changing behavior

Keep service-specific policy in examples or client adapters. Before changing admission logic add a test that overlaps at least two distinct scopes, cancels a waiting attempt, and verifies that no unrelated capacity was lost. Run tests with a stopped downstream consumer as well as a fast one. Record changes to public signatures and defaults in the [change history](../CHANGELOG.md).
