"""Exercise 100,000 local jobs across 37 groups and 111 operation scopes."""

import asyncio
import random
import sys
from collections import defaultdict

import limitstack as al


async def main():
    app = al.Limiter(5000, 0.05, concurrency=23)
    groups = defaultdict(lambda: al.Limiter(concurrency=5))
    kinds = defaultdict(lambda: al.Limiter(concurrency=2))
    seen = set()
    peak = 0
    rnd = random.Random(2026)

    async def invoke(idx):
        nonlocal peak
        group_id = idx % 37
        key = (group_id, (idx // 37) % 3)
        async with al.admit(app, groups[group_id], kinds[key]):
            peak = max(peak, app.in_flight)
            assert (
                app.in_flight <= 23
                and groups[group_id].in_flight <= 5
                and kinds[key].in_flight <= 2
            )
            await asyncio.sleep(0)
            if rnd.random() < 0.003:
                kinds[key].pause(0.001)
            return idx

    async for i in al.stream(invoke, range(100000), limit=128):
        assert i not in seen
        seen.add(i)
    assert len(seen) == 100000
    assert all(x.in_flight == 0 for x in [app, *groups.values(), *kinds.values()])
    print(
        al.__version__,
        type(asyncio.get_running_loop()).__name__,
        len(seen),
        peak,
        len(groups),
        len(kinds),
    )


async def test():
    async with asyncio.timeout(45):
        await main()


if __name__ == "__main__":
    if "--zuvloop" in sys.argv:
        import zuvloop

        zuvloop.run(test())
    else:
        asyncio.run(test())
