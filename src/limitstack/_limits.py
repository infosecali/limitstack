"""Shared rolling quotas. All state is private to one running event loop."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from math import isfinite
from time import monotonic

__all__ = ["Limiter", "admit"]


class Limiter:
    """Cap starts per rolling period, simultaneous attempts, or both.

    Reuse one instance for every caller spending the same budget. A start uses
    one unit of max_calls unless admit() is given a higher cost. A period
    is in seconds. A full initial window is available immediately. For smooth
    starts use max_calls=1 and period=1/rate. Construct and use in one loop.
    """

    __slots__ = (
        "_active",
        "_concurrency",
        "_deadline",
        "_gate",
        "_loop",
        "_max_calls",
        "_period",
        "_released",
        "_starts",
        "_used",
        "_waiting",
    )

    def __init__(
        self, max_calls: int | None = None, period: float = 1.0, *, concurrency: int | None = None
    ) -> None:
        if max_calls is None and concurrency is None:
            raise ValueError("set max_calls or concurrency")
        for name, value in (("max_calls", max_calls), ("concurrency", concurrency)):
            if value is not None and (type(value) is not int or value < 1):
                raise ValueError(f"{name} must be a positive integer")
        if not isfinite(period) or period <= 0:
            raise ValueError("period must be positive and finite")
        self._max_calls = max_calls
        self._period = period
        self._concurrency = concurrency
        self._active = 0
        self._deadline = 0.0
        self._starts: deque[tuple[float, int]] = deque()
        self._used = 0
        self._waiting = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._gate = asyncio.Lock()
        self._released = asyncio.Event()

    @property
    def in_flight(self) -> int:
        """Attempts holding a concurrency slot or executing inside admit()."""
        return self._active

    def _bind(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("a Limiter can only be used on its original event loop")

    def pause(self, seconds: float) -> None:
        """Extend this scope's cooldown. Requests already running continue."""
        if not isfinite(seconds) or seconds < 0:
            raise ValueError("seconds must be finite and non-negative")
        self._bind(asyncio.get_running_loop())
        self._deadline = max(self._deadline, monotonic() + seconds)

    def _check_cost(self, cost: int) -> None:
        if type(cost) is not int or cost < 1:
            raise ValueError("cost must be a positive integer")
        if cost > 1 and self._max_calls is None:
            raise ValueError("a cost needs a limiter with max_calls")
        if self._max_calls is not None and cost > self._max_calls:
            raise ValueError("cost is above max_calls and could never be admitted")

    def _delay(self, now: float, cost: int) -> float:
        if self._concurrency is not None and self._active >= self._concurrency:
            return float("inf")
        until = self._deadline
        if self._max_calls is not None:
            while self._starts and self._starts[0][0] + self._period <= now:
                self._used -= self._starts.popleft()[1]
            excess = self._used + cost - self._max_calls
            for start, spent in self._starts:
                if excess <= 0:
                    break
                excess -= spent
                until = max(until, start + self._period)
        return until - now

    async def _wait(self, cost: int) -> None:
        # One timer or capacity waiter per blocked scope. No quota held here.
        self._waiting += 1
        try:
            async with self._gate:
                while (delay := self._delay(monotonic(), cost)) > 0:
                    if delay == float("inf"):
                        self._released.clear()
                        await self._released.wait()
                    else:
                        await asyncio.sleep(delay)
        finally:
            self._waiting -= 1


@asynccontextmanager
async def admit(*limits: Limiter | tuple[Limiter, int]) -> AsyncIterator[None]:
    """Admit one attempt against every scope together, or wait without charging.

    A (limiter, cost) pair charges that many units of the limiter's max_calls.
    The whole cost is reserved at once. An attempt always uses one concurrency slot.
    """
    loop = asyncio.get_running_loop()
    # Deduplicate shared references by identity. Check narrowest scope first.
    scopes: dict[Limiter, int] = {}
    for item in reversed(limits):
        scope, cost = item if isinstance(item, tuple) else (item, 1)
        scope._check_cost(cost)
        scopes[scope] = max(cost, scopes.get(scope, 1))
    for scope in scopes:
        scope._bind(loop)
    queued: set[Limiter] = set()
    while True:
        now = monotonic()
        for scope, cost in scopes.items():
            # Queue behind earlier waiters, or low costs could keep overtaking a high one.
            # Only once per scope, so that waiters alone cannot send a caller back and forth.
            if (scope._waiting and scope not in queued) or scope._delay(now, cost) > 0:
                queued.add(scope)
                await scope._wait(cost)
                break
        else:
            # No await between the final checks and every reservation.
            for scope, cost in scopes.items():
                scope._active += 1
                if scope._max_calls is not None:
                    scope._starts.append((now, cost))
                    scope._used += cost
            break
    try:
        yield
    finally:
        for scope in scopes:
            scope._active -= 1
            if scope._concurrency is not None:
                scope._released.set()
