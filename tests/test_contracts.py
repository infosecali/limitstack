"""Regression tests for worker lifecycle and bounded streams."""

import asyncio
import sys
from collections.abc import AsyncIterator
from contextlib import aclosing, asynccontextmanager

import pytest

import limitstack as tl

pytestmark = pytest.mark.asyncio


@asynccontextmanager
async def deadline(seconds: float) -> AsyncIterator[None]:
    """Cancel a stuck test on all supported versions, including Python 3.10."""
    task = asyncio.current_task()
    assert task is not None
    timer = asyncio.get_running_loop().call_later(seconds, task.cancel, "test timed out")
    try:
        yield
    finally:
        timer.cancel()


async def cancelled_source() -> AsyncIterator[int]:
    yield 1
    yield 2
    raise asyncio.CancelledError("lost page")


async def echo(i):
    await asyncio.sleep(0)
    return i


@pytest.mark.parametrize("api", ["amap", "stream"])
async def test_source_cancellation_is_visible(api):
    async with deadline(2):
        with pytest.raises(asyncio.CancelledError, match="lost page"):
            if api == "amap":
                await tl.amap(echo, cancelled_source(), limit=2)
            else:
                async for _ in tl.stream(echo, cancelled_source(), limit=2):
                    pass


@pytest.mark.parametrize("return_exceptions", [True, False])
async def test_cancelled_child_does_not_strand_parent(return_exceptions):
    async def work(i):
        if not i:
            f = asyncio.get_running_loop().create_future()
            f.cancel("child cancelled")
            await f
        return i

    task = asyncio.create_task(
        tl.amap(work, range(10), limit=2, return_exceptions=return_exceptions)
    )
    try:
        done, _ = await asyncio.wait({task}, timeout=0.50)
        assert done, "Parent still waiting after a child was cancelled"
        # Python 3.10 can discard a cancellation message across Task boundaries.
        assert task.cancelled()
        message = "child cancelled" if sys.version_info >= (3, 11) else None
        with pytest.raises(asyncio.CancelledError, match=message):
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize("return_exceptions", [True, False])
async def test_bad_retry_callback_reaches_parent(return_exceptions):
    def classify(exc):
        raise LookupError("classifier bug")

    async def work(i):
        if not i:
            raise OSError("network error")
        return i

    async with deadline(0.50):
        with pytest.raises(LookupError, match="classifier bug"):
            await tl.amap(
                work,
                range(10),
                limit=2,
                retries=1,
                retry_on=classify,
                return_exceptions=return_exceptions,
            )


async def test_paused_stream_stops_its_producers_and_closes():
    finished = 0

    async def work(_):
        nonlocal finished
        await asyncio.sleep(0)
        finished += 1
        return bytes(1024)

    # One result removed, at most width queued plus one per worker.
    async with deadline(2), aclosing(tl.stream(work, range(500), limit=4)) as data:
        await anext(data)
        for _ in range(150):
            await asyncio.sleep(0)
        assert 1 < finished <= 1 + 4 + 4


async def test_progress_cannot_exceed_width():
    samples: list[tl.Progress] = []
    async with (
        deadline(2),
        aclosing(tl.stream(echo, range(100), limit=4, on_progress=samples.append)) as rows,
    ):
        await anext(rows)
        for _ in range(160):
            await asyncio.sleep(0)
        await anext(rows)
        assert 0 <= samples[-1].in_flight <= 4


async def test_close_while_backed_up_does_not_leave_tasks():
    before = asyncio.all_tasks()
    async with deadline(2), aclosing(tl.stream(echo, range(10000), limit=3)) as rows:
        await anext(rows)
        for _ in range(50):
            await asyncio.sleep(0)
    assert not [t for t in asyncio.all_tasks() - before if not t.done()]


async def test_consumer_callback_failure_aborts_with_backlog():
    def progress(info):
        if info.completed == 2:
            raise ValueError("stop")

    async with deadline(2):
        with pytest.raises(ValueError, match="stop"):
            async with aclosing(tl.stream(echo, range(500), limit=2, on_progress=progress)) as rows:
                await anext(rows)
                for _ in range(50):
                    await asyncio.sleep(0)
                await anext(rows)


async def test_outer_cancellation_while_source_is_blocked():
    start = asyncio.Event()
    closed = asyncio.Event()

    async def pages() -> AsyncIterator[int]:
        yield 1
        try:
            start.set()
            await asyncio.Event().wait()
        finally:
            closed.set()

    async with deadline(2):
        t = asyncio.create_task(tl.amap(echo, pages(), limit=2))
        await start.wait()
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t
        assert closed.is_set()


async def test_slow_consumer_receives_all_ids():
    async with deadline(3):
        seen = []
        async for item in tl.stream(echo, range(2000), limit=8):
            await asyncio.sleep(0)
            seen.append(item)
        assert sorted(seen) == list(range(2000))
