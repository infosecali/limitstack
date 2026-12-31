"""Compare retained page payloads during a deliberately stalled writer."""

import argparse
import asyncio
import gc
import importlib
import json
import tracemalloc
from contextlib import aclosing

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument(
    "--upstream", action="store_true", help="Use separately installed tasklane 0.1.0"
)
parser.add_argument("--zuvloop", action="store_true")
options = parser.parse_args()
tl = importlib.import_module("tasklane" if options.upstream else "limitstack")


async def sink(inside, n=2048, size=32768, width=8, capacity=8):
    """Block the writer until producers have had the chance to run ahead."""
    queue = asyncio.Queue(maxsize=capacity)
    fetched = received = written = produced = 0
    reports = []
    checksum = 0

    async def source():
        nonlocal produced
        for x in range(n):
            produced += 1
            yield x

    async def fetch(x):
        nonlocal fetched
        await asyncio.sleep(0)  # let other requests run
        data = x.to_bytes(4, "big") + bytes(size - 4)
        fetched += 1
        if inside:
            await queue.put(data)
            return x
        return data

    async def produce():
        nonlocal received
        async with aclosing(
            tl.stream(fetch, source(), limit=width, on_progress=reports.append)
        ) as stream:
            async for data in stream:
                received += 1
                if not inside:
                    await queue.put(data)

    async def writer():
        nonlocal written, checksum
        while written < n:
            data = await queue.get()
            checksum += int.from_bytes(data[:4], "big")
            written += 1

    gc.collect()
    tracemalloc.start()
    task = asyncio.create_task(produce())
    try:
        # These synthetic workers only yield with sleep(0). Wait for a plateau
        # or exhaustion before measuring, with an independent timeout in main.
        while True:
            before = fetched
            for _ in range(20):
                await asyncio.sleep(0)
            if fetched == before:
                break
        current, peak = tracemalloc.get_traced_memory()
        snapshot = {
            "fetched": fetched,
            "source_items": produced,
            "stream_yields": received,
            "queued_for_writer": queue.qsize(),
            "writer_committed": written,
            "traced_live_MiB": round(current / 2**20, 3),
            "traced_peak_MiB": round(peak / 2**20, 3),
        }
        await asyncio.wait_for(asyncio.gather(task, writer()), 10)
        assert written == received == fetched == n and checksum == n * (n - 1) // 2
        return {
            "total": n,
            "page_bytes": size,
            "workers": width,
            "queue_capacity": capacity,
            "while_writer_stopped": snapshot,
            "after_drain": written,
            "max_progress_in_flight": max(p.in_flight for p in reports),
        }
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        tracemalloc.stop()


async def main():
    async with asyncio.timeout(35):
        result = {
            "package": tl.__name__,
            "version": tl.__version__,
            "loop": type(asyncio.get_running_loop()).__name__,
            "consumer_put": await sink(False),
            "worker_put": await sink(True),
        }
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    if options.zuvloop:
        import zuvloop

        zuvloop.run(main())
    else:
        asyncio.run(main())
