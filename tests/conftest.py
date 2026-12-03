"""Shared pytest fixtures: deterministic clock and fixture-transport wiring."""

from __future__ import annotations

from pathlib import Path
from typing import Callable

import pytest

FIXTURES_DIR = Path(__file__).parent / "fixtures"


class DeterministicClock:
    """A settable fake clock, monkeypatched over `time.time()`/`time.monotonic()`.

    Starts at a fixed epoch so tests are reproducible across machines/runs.
    Call `.advance(seconds)` to move it forward explicitly — it never
    advances on its own.
    """

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self._now = start

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


@pytest.fixture
def deterministic_clock(monkeypatch: pytest.MonkeyPatch) -> DeterministicClock:
    """Install a controllable clock over every module that imports `time`.

    Usage: `deterministic_clock.advance(200)` between two scrapes to cross
    a cache/lane TTL boundary deterministically, with no real sleeping.
    """
    clock = DeterministicClock()
    import time as _time_module

    monkeypatch.setattr(_time_module, "time", clock)
    monkeypatch.setattr(_time_module, "monotonic", clock)
    return clock


@pytest.fixture
def fixtures_dir() -> Path:
    return FIXTURES_DIR


@pytest.fixture
def anyio_backend() -> str:
    """Pin every `@pytest.mark.anyio` test to asyncio (no trio dependency)."""
    return "asyncio"
