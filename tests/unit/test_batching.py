"""`research.md` Group 5 (item 2): `Tuning.Crawl.BatchSize`-bounded
incremental dispatch — replacing a list-sized `asyncio.gather` with bounded
batches for `rawCollector.fetch_all` and `schema/legacy.py`'s
`collect_legacy_lane`, proven by observed peak concurrency never exceeding
the configured batch size even as the input list grows well past it.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.batching import bounded_gather
from redfish_collector.core.schema.legacy import collect_legacy_lane


class _FakeSemaphore:
    async def __aenter__(self) -> "_FakeSemaphore":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None


class TestBoundedGatherPrimitive:
    @pytest.mark.anyio
    async def test_peak_concurrency_never_exceeds_batch_size(self) -> None:
        concurrent = 0
        peak = 0
        gate = asyncio.Event()

        async def job(i: int) -> int:
            nonlocal concurrent, peak
            concurrent += 1
            peak = max(peak, concurrent)
            await asyncio.sleep(0)
            concurrent -= 1
            return i

        coros = [job(i) for i in range(37)]
        results = await bounded_gather(coros, batch_size=4)

        assert results == list(range(37))  # order preserved
        assert peak <= 4

    @pytest.mark.anyio
    async def test_empty_input_returns_empty_list(self) -> None:
        assert await bounded_gather([], batch_size=4) == []

    def test_rejects_non_positive_batch_size(self) -> None:
        with pytest.raises(ValueError):
            asyncio.run(bounded_gather([], batch_size=0))

    @pytest.mark.anyio
    async def test_failure_in_an_early_batch_closes_later_unscheduled_coroutines(
        self, recwarn: pytest.WarningsRecorder,
    ) -> None:
        """Round 9 code-review finding: a failure in an early batch must
        not leave later batches' coroutine objects un-awaited — `asyncio.
        gather` only ever schedules the ONE batch it was given, so a plain
        re-raise would abandon every later-batch coroutine, and Python logs
        a "coroutine ... was never awaited" `RuntimeWarning` for each one
        at GC time. Proven here by explicitly forcing garbage collection
        after the call and asserting no such warning was ever recorded —
        `bounded_gather` must `.close()` those coroutines itself."""
        import gc

        ran: list[int] = []

        async def ok(i: int) -> int:
            ran.append(i)
            return i

        async def boom() -> int:
            raise RuntimeError("boom")

        # Batch 0 = [ok(0), ok(1)] succeeds; batch 1 = [boom(), ok(2)] fails
        # partway; batch 2 = [ok(3), ok(4)] must never be scheduled AND must
        # never trigger the GC-time warning.
        coros = [ok(0), ok(1), boom(), ok(2), ok(3), ok(4)]

        with pytest.raises(RuntimeError, match="boom"):
            await bounded_gather(coros, batch_size=2)

        # `asyncio.gather` (without `return_exceptions=True`) does not
        # cancel sibling tasks in the SAME batch just because one raised —
        # `ok(2)` (batch 1's other member, already wrapped into a real Task
        # by `gather` itself) still runs to completion. Only the THIRD
        # batch (`ok(3)`, `ok(4)`) — never even passed to `gather` — must
        # never run.
        assert ran == [0, 1, 2]
        assert 3 not in ran and 4 not in ran
        gc.collect()
        never_awaited = [
            w for w in recwarn.list
            if issubclass(w.category, RuntimeWarning) and "was never awaited" in str(w.message)
        ]
        assert never_awaited == [], f"unexpected never-awaited warnings: {never_awaited}"

    @pytest.mark.anyio
    async def test_failure_in_a_batch_cancels_still_running_siblings(self) -> None:
        """Code-review fix: `asyncio.gather` (without `return_exceptions=
        True`) propagates the first sibling's failure WITHOUT cancelling
        the rest of the same batch — a sibling that is still in-flight (an
        unresolved await point, e.g. an active target request) at the
        moment of failure would keep running in the background, entirely
        untracked, outliving the failed lane. `bounded_gather` must now
        cancel and drain every such sibling before returning control to its
        caller. Proven by a sibling parked on an `Event` that never gets
        set — it can only ever unblock via `CancelledError`, never by
        completing normally."""
        cancelled_siblings: list[int] = []

        async def boom() -> None:
            raise RuntimeError("boom")

        async def hangs_until_cancelled(i: int) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled_siblings.append(i)
                raise

        with pytest.raises(RuntimeError, match="boom"):
            await bounded_gather([boom(), hangs_until_cancelled(1), hangs_until_cancelled(2)], batch_size=3)

        # Both still-in-flight siblings must have been cancelled (and that
        # cancellation fully drained) by the time bounded_gather raises —
        # not merely eventually, on some later, un-awaited timeout.
        assert sorted(cancelled_siblings) == [1, 2]


class TestFetchAllUsesBoundedDispatch(object):
    @pytest.mark.anyio
    async def test_fetch_all_never_exceeds_configured_batch_size(self, monkeypatch: pytest.MonkeyPatch) -> None:
        concurrent = 0
        peak = 0

        async def fake_fetch(url, token, serverAddress, session, semaphore, **kwargs: Any):
            nonlocal concurrent, peak
            concurrent += 1
            peak = max(peak, concurrent)
            await asyncio.sleep(0)
            concurrent -= 1
            return {"url": url}

        monkeypatch.setattr(rawCollector, "fetch", fake_fetch)

        urls = [f"https://bmc/redfish/v1/x/{i}" for i in range(25)]
        results = await rawCollector.fetch_all(
            urls, "TOKEN", "bmc", object(), _FakeSemaphore(), dispatcher=object(), batch_size=3,
        )

        assert len(results) == 25
        assert peak <= 3


class TestCollectLegacyLaneUsesBoundedDispatch:
    @pytest.mark.anyio
    async def test_collect_legacy_lane_never_exceeds_configured_batch_size(self, monkeypatch: pytest.MonkeyPatch) -> None:
        concurrent = 0
        peak = 0

        async def fake_raw_data_collector(server_address, node, key_dict, token, log_level, session, semaphore, **kwargs: Any):
            nonlocal concurrent, peak
            concurrent += 1
            peak = max(peak, concurrent)
            await asyncio.sleep(0)
            concurrent -= 1
            return {"Id": "ok"}

        monkeypatch.setattr(
            "redfish_collector.core.schema.legacy.rawDataCollector", fake_raw_data_collector,
        )

        # A schema with many Slow-lane components (everything but "Common").
        schema_metadata = {"Common": {"$inituri": "/x"}}
        for i in range(20):
            schema_metadata[f"Component{i}"] = {"$inituri": f"/y/{i}"}

        result = await collect_legacy_lane(
            schema_metadata, {}, "TOKEN", "info", object(), _FakeSemaphore(), "bmc",
            lane="slow", batch_size=3,
        )

        assert len(result) == 20  # every non-Common component collected
        assert peak <= 3
