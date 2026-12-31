"""Opt in with pytest -p tests.zuvloop_plugin and zuvloop installed."""

from importlib import import_module
from typing import Any


def pytest_asyncio_loop_factories() -> dict[str, Any]:
    return {"zuvloop": import_module("zuvloop").new_event_loop}
