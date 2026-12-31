"""Shared admission, per-operation isolation and permit accounting."""

from __future__ import annotations

import asyncio
from time import monotonic

import pytest

from limitstack import Backoff, Lane, Limiter, admit, amap, gather, stream


@pytest.mark.parametrize("value", [0, -1])
def test_invalid_counts(value: int) -> None:
    with pytest.raises(ValueError):
        Limiter(value)
    with pytest.raises(ValueError):
        Limiter(concurrency=value)


def test_empty_limiter() -> None:
    with pytest.raises(ValueError):
        Limiter()


@pytest.mark.parametrize("period", [0.0, -1.0, float("nan"), float("inf")])
def test_invalid_window(period: float) -> None:
    with pytest.raises(ValueError):
        Limiter(1, period)
    with pytest.raises(ValueError):
        Lane(rate_limit=period)


async def test_rolling_window_across_runs_and_operations() -> None:
    app = Limiter(3, 0.035)
    books = Limiter(2, 0.035)
    first = Lane(limit=6, global_limiter=app, call_limiter=books)
    second = first.replace(call_limiter=Limiter(4, 0.035))
    stamps: list[tuple[str, float]] = []

    async def work(key: str) -> str:
        stamps.append((key, monotonic()))
        await asyncio.sleep(0)
        return key

    await asyncio.gather(
        first.map(work, ["A"] * 4), first.map(work, ["A"] * 3), second.map(work, ["B"] * 5)
    )
    assert len(stamps) == 12
    for group, n in (([t for _, t in stamps], 3), ([t for k, t in stamps if k == "A"], 2)):
        assert all(group[i] - group[i - n] >= 0.033 for i in range(n, len(group)))
    assert app.in_flight == books.in_flight == 0


async def test_global_concurrency_and_group_scope() -> None:
    app = Limiter(concurrency=3)
    group = Limiter(concurrency=2)
    op = Limiter(concurrency=1)
    a = Lane(global_limiter=app, group_limiter=group, call_limiter=op)
    b = a.replace(call_limiter=Limiter(concurrency=2))
    c = Lane(global_limiter=app, group_limiter=Limiter(concurrency=2))
    peaks = [0, 0, 0]

    async def work(x: int) -> int:
        for i, scope in enumerate([app, group, op]):
            peaks[i] = max(peaks[i], scope.in_flight)
        await asyncio.sleep(0.002)
        return x

    result = await asyncio.gather(*(lane.map(work, range(8)) for lane in (a, a, b, c)))
    assert peaks == [3, 2, 1]
    assert result == [list(range(8))] * 4
    assert app.in_flight == group.in_flight == op.in_flight == 0


async def test_one_quota_across_sequential_api_calls() -> None:
    app = Limiter(1, 0.02)
    stamps: list[float] = []

    async def work(x: int) -> int:
        stamps.append(monotonic())
        return x

    lane = Lane(global_limiter=app)
    assert await lane.map(work, [1]) == [1]
    assert [x async for x in lane.stream(work, [2])] == [2]
    assert await lane.gather(work(3)) == [3]
    assert await amap(work, [4], global_limiter=app) == [4]
    assert [x async for x in stream(work, [5], global_limiter=app)] == [5]
    assert await gather(work(6), global_limiter=app, return_exceptions=True) == [6]
    assert all(stamps[i] - stamps[i - 1] >= 0.018 for i in range(1, 6))


async def test_local_pause_does_not_reserve_global_capacity() -> None:
    app = Limiter(1, 30, concurrency=1)
    paused = Limiter(5)
    paused.pause(20)
    paused.pause(0)

    async def work(x: int) -> int:
        return x

    waiting = asyncio.create_task(amap(work, [1], global_limiter=app, call_limiter=paused))
    try:
        await asyncio.sleep(0.01)
        assert not waiting.done() and app.in_flight == 0
        assert await asyncio.wait_for(amap(work, [2], global_limiter=app), 0.5) == [2]
    finally:
        waiting.cancel()
        await asyncio.gather(waiting, return_exceptions=True)
    assert app.in_flight == paused.in_flight == 0


async def test_cancelled_waiter_does_not_charge_operation() -> None:
    app, op = Limiter(concurrency=1), Limiter(1, 30)

    async def request() -> None:
        async with admit(app, op):
            assert op.in_flight == app.in_flight == 1

    async with admit(app):
        task = asyncio.create_task(request())
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    await asyncio.wait_for(request(), 0.5)
    assert app.in_flight == op.in_flight == 0


async def test_cancel_active_releases_slots_but_keeps_rate_charge() -> None:
    app = Limiter(1, 0.045, concurrency=1)
    entered = asyncio.Event()

    async def work(i: int) -> None:
        entered.set()
        await asyncio.Event().wait()

    t = asyncio.create_task(amap(work, [1], global_limiter=app))
    await asyncio.wait_for(entered.wait(), 1)
    t.cancel()
    with pytest.raises(asyncio.CancelledError):
        await t
    assert app.in_flight == 0
    before = monotonic()
    async with admit(app):
        assert monotonic() - before > 0.025


async def test_retries_count_against_both_and_release_before_backoff() -> None:
    app, op = Limiter(1, 0.02, concurrency=1), Limiter(1, 0.04, concurrency=1)
    starts: list[float] = []

    def retry(exc: BaseException) -> bool:
        assert app.in_flight == op.in_flight == 0
        return isinstance(exc, OSError)

    async def send(x: int) -> int:
        assert app.in_flight == op.in_flight == 1
        starts.append(monotonic())
        if len(starts) == 1:
            raise OSError
        return x

    assert await amap(
        send,
        [42],
        global_limiter=app,
        call_limiter=op,
        retry_on=retry,
        retries=1,
        backoff=Backoff.constant(0),
    ) == [42]
    assert starts[1] - starts[0] >= 0.038
    async with admit(app):
        assert monotonic() - starts[1] >= 0.018
    assert app.in_flight == op.in_flight == 0


async def test_pause_extension_rechecked_after_wake() -> None:
    q = Limiter(2)
    with pytest.raises(ValueError):
        q.pause(-1)
    q.pause(0.02)

    async def enter() -> float:
        async with admit(q, q):
            assert q.in_flight == 1
            return monotonic()

    task = asyncio.create_task(enter())
    await asyncio.sleep(0)
    now = monotonic()
    q.pause(0.05)
    assert await task - now >= 0.049


async def test_timeout_excludes_admission_and_releases() -> None:
    app = Limiter(5, 1, concurrency=1)
    app.pause(0.04)

    async def work(i: int) -> int:
        await asyncio.sleep(i)
        return i

    result = await amap(work, [0, 1], global_limiter=app, timeout=0.02, return_exceptions=True)
    assert result[0] == 0 and isinstance(result[1], TimeoutError)
    assert app.in_flight == 0


async def test_smooth_local_rate_alongside_shared_budget() -> None:
    starts: list[float] = []

    async def callback(i: int) -> None:
        starts.append(monotonic())

    await amap(callback, range(3), global_limiter=Limiter(10), rate_limit=50)
    assert starts[-1] - starts[0] >= 0.038


def test_cross_loop_use_is_rejected() -> None:
    scope = Limiter(10)

    async def once() -> None:
        async with admit(scope):
            pass

    asyncio.run(once())
    with pytest.raises(RuntimeError, match="event loop"):
        asyncio.run(once())


async def test_bad_pool_settings_rejected_before_starting_tasks() -> None:
    before = asyncio.all_tasks()

    async def work(item: int) -> int:
        return item

    with pytest.raises(ValueError, match="limit"):
        await amap(work, [1], limit=1.5)  # type: ignore[call-overload]
    with pytest.raises(ValueError, match="timeout"):
        await amap(work, [1], timeout=float("nan"))
    with pytest.raises(TypeError, match="Limiter"):
        await amap(work, [1], call_limiter=object())  # type: ignore[call-overload]
    assert asyncio.all_tasks() == before


async def test_non_item_control_flow_is_not_a_result() -> None:
    class Shutdown(BaseException):
        pass

    async def work(item: int) -> int:
        raise Shutdown

    with pytest.raises(Shutdown):
        await amap(work, [1], return_exceptions=True)


async def test_cost_charges_the_rolling_window() -> None:
    budget = Limiter(10, 0.05)
    starts: list[tuple[float, int]] = []

    async def spend(cost: int) -> None:
        async with admit((budget, cost)):
            starts.append((monotonic(), cost))

    await asyncio.gather(*(spend(cost) for cost in (4, 4, 4, 1, 7, 10)))
    assert len(starts) == 6
    for begin, _ in starts:
        assert sum(cost for t, cost in starts if begin <= t < begin + 0.048) <= 10


async def test_cost_is_separate_for_each_scope() -> None:
    calls, budget = Limiter(2, 30), Limiter(100, 30, concurrency=1)
    async with admit(calls, (budget, 60)):
        assert calls.in_flight == budget.in_flight == 1
    async with admit((calls, 1), (budget, 40)):
        pass
    for scope in (calls, budget):
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(_enter(scope), 0.02)


async def _enter(*limits: Limiter | tuple[Limiter, int]) -> None:
    async with admit(*limits):
        pass


async def test_repeated_scope_is_charged_once_at_its_highest_cost() -> None:
    budget = Limiter(5, 30)
    async with admit(budget, (budget, 3), (budget, 2)):
        assert budget.in_flight == 1
    await asyncio.wait_for(_enter((budget, 2)), 0.5)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(_enter(budget), 0.02)


async def test_low_costs_do_not_overtake_a_waiting_high_cost() -> None:
    budget = Limiter(4, 0.04)
    order: list[int] = []

    async def low() -> None:
        while 4 not in order:
            async with admit(budget):
                order.append(1)

    async def high() -> None:
        async with admit((budget, 4)):
            order.append(4)

    async with admit((budget, 3)):
        pass
    await asyncio.wait_for(asyncio.gather(low(), low(), low(), high()), 5)
    assert order.index(4) == 4


async def test_callers_between_two_busy_scopes_all_finish() -> None:
    first, second = Limiter(50, 0.01, concurrency=2), Limiter(40, 0.01, concurrency=2)
    done = 0

    async def work(i: int) -> None:
        nonlocal done
        scopes = ((first, 1 + i % 3), (second, 1 + i % 5))
        async with admit(*(scopes if i % 2 else reversed(scopes))):
            await asyncio.sleep(0)
            done += 1

    await asyncio.wait_for(asyncio.gather(*(work(i) for i in range(300))), 20)
    assert done == 300
    assert first.in_flight == second.in_flight == first._waiting == second._waiting == 0


async def test_cancelled_high_cost_waiter_charges_nothing() -> None:
    budget = Limiter(4, 30)
    async with admit((budget, 2)):
        pass
    waiting = asyncio.create_task(_enter((budget, 3)))
    await asyncio.sleep(0.01)
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert budget._waiting == budget._active == 0
    assert budget._used == 2
    await asyncio.wait_for(_enter((budget, 2)), 0.5)


@pytest.mark.parametrize("cost", [0, -1, 6, 1.5, True])
async def test_invalid_cost_is_rejected_without_charging(cost: int) -> None:
    budget = Limiter(5, 30)
    with pytest.raises(ValueError, match="cost"):
        await _enter((budget, cost))
    await asyncio.wait_for(_enter((budget, 5)), 0.5)


async def test_cost_needs_a_rolling_quota() -> None:
    slots = Limiter(concurrency=2)
    with pytest.raises(ValueError, match="max_calls"):
        await _enter((slots, 2))
    await asyncio.wait_for(_enter((slots, 1)), 0.5)
