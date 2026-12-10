"""T039: registry LRU/idle eviction, open-cycle protection, MaxTargets, admission tests (SC-011/SC-016)."""

from __future__ import annotations

import pytest

from redfish_collector.core.targets.registry import RegistryFull, TargetRegistry


def _registry(max_targets: int = 3, idle_ttl: float = 3600) -> TargetRegistry:
    return TargetRegistry(
        max_targets=max_targets, idle_ttl_seconds=idle_ttl, max_parallel_targets=50, max_concurrent_refreshes=16
    )


class TestGetOrCreate:
    @pytest.mark.anyio
    async def test_creates_new_target(self) -> None:
        registry = _registry()
        target = await registry.get_or_create(("192.0.2.10", "sample"))
        assert target.key == ("192.0.2.10", "sample")
        assert len(registry.targets) == 1

    @pytest.mark.anyio
    async def test_new_target_uses_configured_fast_slow_ttl_and_deadline(self) -> None:
        """`research.md` §3: `Tuning.Fast/Slow.TTLSeconds`/`DeadlineSeconds`
        must be applied when constructing target lane state, not silently
        fall back to `FastLaneState`/`SlowLaneState`'s own hard-coded
        constructor defaults (30/15, 900/90) regardless of what a profile
        actually configures. Timing is per target (per profile), supplied at
        creation — never a registry-wide value."""
        registry = _registry()
        target = await registry.get_or_create(
            ("192.0.2.10", "sample"),
            fast_ttl_seconds=45, fast_deadline_seconds=7, slow_ttl_seconds=1234, slow_deadline_seconds=321,
        )
        assert target.fast.ttl_seconds == 45
        assert target.fast.deadline_seconds == 7
        assert target.slow.ttl_seconds == 1234
        assert target.slow.deadline_seconds == 321

    @pytest.mark.anyio
    async def test_returns_existing_target_not_a_new_one(self) -> None:
        registry = _registry()
        first = await registry.get_or_create(("192.0.2.10", "sample"))
        second = await registry.get_or_create(("192.0.2.10", "sample"))
        assert first is second


class TestLRUEviction:
    @pytest.mark.anyio
    async def test_least_recently_scraped_idle_target_evicted_when_full(self) -> None:
        registry = _registry(max_targets=2)
        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.touch(now=1000)
        t2 = await registry.get_or_create(("192.0.2.2", "s"))
        t2.touch(now=2000)
        # Registry full (2/2); creating a third evicts the least-recently-scraped (t1).
        t3 = await registry.get_or_create(("192.0.2.3", "s"))
        assert ("192.0.2.1", "s") not in registry.targets
        assert ("192.0.2.2", "s") in registry.targets
        assert ("192.0.2.3", "s") in registry.targets


class TestOpenCycleProtection:
    @pytest.mark.anyio
    async def test_target_with_open_cycle_never_evicted(self) -> None:
        registry = _registry(max_targets=2)
        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.touch(now=1000)
        t1.active_cycle_task = object()  # simulate an open cycle
        t2 = await registry.get_or_create(("192.0.2.2", "s"))
        t2.touch(now=2000)
        t2.active_cycle_task = object()  # both candidates protected -> no eviction possible
        with pytest.raises(RegistryFull):
            await registry.get_or_create(("192.0.2.3", "s"))
        # Registry still has exactly the original 2, neither evicted.
        assert len(registry.targets) == 2
        assert ("192.0.2.1", "s") in registry.targets

    @pytest.mark.anyio
    async def test_registry_full_does_not_exceed_max_targets(self) -> None:
        registry = _registry(max_targets=1)
        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.active_cycle_task = object()
        with pytest.raises(RegistryFull):
            await registry.get_or_create(("192.0.2.2", "s"))
        assert len(registry.targets) == 1


class TestIdleSweep:
    @pytest.mark.anyio
    async def test_sweep_evicts_only_idle_past_ttl_with_no_open_cycle(self) -> None:
        registry = _registry(idle_ttl=100)
        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.touch(now=1000)
        t2 = await registry.get_or_create(("192.0.2.2", "s"))
        t2.touch(now=1000)
        t2.active_cycle_task = object()  # protected even though also "idle" by time
        evicted = await registry.sweep_idle(now=1000 + 101)
        assert evicted == [("192.0.2.1", "s")]
        assert ("192.0.2.2", "s") in registry.targets

    @pytest.mark.anyio
    async def test_sweep_leaves_fresh_targets_alone(self) -> None:
        registry = _registry(idle_ttl=100)
        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.touch(now=1000)
        evicted = await registry.sweep_idle(now=1050)
        assert evicted == []


class TestEvictionRemovesResponseCacheEntryAtomically:
    @pytest.mark.anyio
    async def test_evicted_target_response_cache_entry_removed(self) -> None:
        registry = _registry(max_targets=1, idle_ttl=100)
        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.touch(now=1000)
        registry.response_cache.put(("192.0.2.1", "s"), b"cached-body", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1000)
        assert registry.response_cache.get(("192.0.2.1", "s"), now=1000) == b"cached-body"
        await registry.sweep_idle(now=1000 + 101)
        assert registry.response_cache.get(("192.0.2.1", "s"), now=1000 + 101) is None


class TestAdmissionGates:
    def test_admission_limiter_rejects_at_max_parallel(self) -> None:
        registry = _registry()
        registry.admission.max_parallel_targets = 1
        assert registry.admission.try_admit() is True
        assert registry.admission.try_admit() is False

    def test_refresh_admission_rejects_at_max_concurrent_refreshes(self) -> None:
        registry = _registry()
        registry.refresh_admission.max_concurrent_refreshes = 1
        assert registry.refresh_admission.try_acquire() is True
        assert registry.refresh_admission.try_acquire() is False


class TestBmcCoordinatorSharing:
    def test_same_ip_shares_one_coordinator_across_configs(self) -> None:
        registry = _registry()
        c1 = registry.get_or_create_coordinator("192.0.2.10", capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=8)
        c2 = registry.get_or_create_coordinator("192.0.2.10", capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=8)
        assert c1 is c2


class TestShutdownDrain:
    @pytest.mark.anyio
    async def test_shutdown_drain_cancels_open_cycle_tasks_and_awaits_cleanup(self) -> None:
        """`shutdown_drain` must cancel the real `active_cycle_task` (not
        call a substitute `close_cycle(target)` — the real `close_cycle`
        takes a `TargetRefreshContext`, not a `Target`, so no genuine
        production call site could ever have matched the prior contract)
        and await the task's own cancellation-triggered cleanup."""
        import asyncio

        registry = _registry()
        cleaned_up: list[str] = []

        async def fake_cycle(key: str) -> None:
            try:
                await asyncio.Event().wait()  # blocks until cancelled
            finally:
                cleaned_up.append(key)

        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.active_cycle_task = asyncio.create_task(fake_cycle("192.0.2.1"))
        await registry.get_or_create(("192.0.2.2", "s"))  # no open cycle
        await asyncio.sleep(0)  # let the task actually start running

        await registry.shutdown_drain(grace_seconds=5)
        assert cleaned_up == ["192.0.2.1"]
        assert t1.active_cycle_task.cancelled()

    @pytest.mark.anyio
    async def test_shutdown_drain_does_not_block_past_grace_period(self) -> None:
        """A task that ignores cancellation (or takes longer than the grace
        period to unwind) must not hang shutdown indefinitely."""
        import asyncio

        registry = _registry()

        # Swallows exactly one cancellation, then genuinely terminates on a
        # second — a truly immortal task (unconditional `continue` forever)
        # cannot safely be used here: this test's own async-framework
        # teardown awaits every task it created before completing, so an
        # immortal orphan would hang the TEST's teardown even though
        # `shutdown_drain` itself correctly stopped waiting at
        # `grace_seconds` (see the sibling test
        # `TestShutdownDrain::test_shutdown_drain_warns_about_non_cooperative_leftovers`
        # for the same pattern).
        cancellations_seen = 0

        async def stubborn_cycle() -> None:
            nonlocal cancellations_seen
            while True:
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    cancellations_seen += 1
                    if cancellations_seen >= 2:
                        raise
                    continue  # deliberately swallows the first cancellation

        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        t1.active_cycle_task = asyncio.create_task(stubborn_cycle())
        # Without this, `task.cancel()` on a not-yet-scheduled task causes
        # `Task.__step` to throw `CancelledError` into the coroutine before
        # any of its own code — including its `try/except CancelledError:
        # continue` — ever runs, so this test's "resistant cancellation"
        # logic would be dead code and `elapsed < 2.0` would pass trivially
        # regardless of whether the implementation actually survives a
        # genuinely-running non-cooperative task (a test-architect finding
        # from a later repair round's independent audit).
        await asyncio.sleep(0)  # let the task actually start running

        started = asyncio.get_event_loop().time()
        await registry.shutdown_drain(grace_seconds=0.2)
        elapsed = asyncio.get_event_loop().time() - started
        assert elapsed < 2.0
        # `shutdown_drain` must have returned WITHOUT waiting for the
        # re-issued (second) cancellation to land.
        assert not t1.active_cycle_task.done()

        # Clean up: let the second (already-requested) cancellation land so
        # this test doesn't leave a permanently-running task behind.
        try:
            await asyncio.wait_for(t1.active_cycle_task, timeout=2.0)
        except asyncio.CancelledError:
            pass

    @pytest.mark.anyio
    async def test_shutdown_drain_warns_about_non_cooperative_leftovers(self, caplog) -> None:
        """Production defect: a task still running past the shared grace
        window was silently abandoned with no further mitigation attempt
        and no observability. Now `shutdown_drain` re-issues cancel() once
        more on any leftover task and logs a warning naming how many were
        abandoned, rather than leaving it silent. Uses `asyncio.wait`
        (never `asyncio.wait_for(asyncio.gather(...))`, which awaits the
        cancelled task's own cleanup and would hang here) so the shared
        window genuinely elapses regardless of the task's cooperation."""
        import asyncio
        import logging

        registry = _registry()

        # Swallows exactly one cancellation (the one shutdown_drain issues
        # up front), then genuinely terminates on the second (the one
        # shutdown_drain's own leftover-mitigation re-issues) — this keeps
        # the test itself boundedly awaitable while still proving
        # shutdown_drain doesn't wait for that second cancellation to land
        # before returning.
        cancellations_seen = 0

        async def swallows_first_cancellation_only() -> None:
            nonlocal cancellations_seen
            while True:
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    cancellations_seen += 1
                    if cancellations_seen >= 2:
                        raise
                    continue

        t1 = await registry.get_or_create(("192.0.2.1", "s"))
        task = asyncio.create_task(swallows_first_cancellation_only())
        t1.active_cycle_task = task
        await asyncio.sleep(0)  # let the task actually start running

        with caplog.at_level(logging.WARNING):
            await registry.shutdown_drain(grace_seconds=0.2)

        messages = [r.getMessage() for r in caplog.records]
        assert any("non-cooperative" in m or "abandoned" in m for m in messages), messages

        # shutdown_drain itself must have returned WITHOUT waiting for the
        # re-issued cancellation to land (proving it doesn't hang on a
        # non-cooperative task) — confirmed by the task still being pending
        # right after shutdown_drain returns.
        assert not task.done()

        # Clean up: let the second (already-requested) cancellation land so
        # this test doesn't leave a permanently-running task behind.
        try:
            await asyncio.wait_for(task, timeout=2.0)
        except asyncio.CancelledError:
            pass

    @pytest.mark.anyio
    async def test_multiple_open_cycles_drain_concurrently_within_one_shared_window(self) -> None:
        """`Shutdown.GraceSeconds` is ONE process-wide wall-clock window for
        ALL active cycles, not one full window per target — awaiting three
        slow-to-unwind cycles one at a time, each with its own full grace
        period, would take up to 3x as long as awaiting them concurrently."""
        import asyncio

        registry = _registry()

        async def slow_cleanup_cycle(delay: float) -> None:
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(delay)  # simulates a slow-but-bounded cleanup step

        tasks = []
        for i in range(3):
            t = await registry.get_or_create((f"192.0.2.{i}", "s"))
            t.active_cycle_task = asyncio.create_task(slow_cleanup_cycle(0.3))
            tasks.append(t.active_cycle_task)
        await asyncio.sleep(0)

        started = asyncio.get_event_loop().time()
        await registry.shutdown_drain(grace_seconds=5)
        elapsed = asyncio.get_event_loop().time() - started
        # Concurrent: ~0.3s total. Sequential (the bug): ~0.9s (3 x 0.3s).
        assert elapsed < 0.6
        assert all(t.done() for t in tasks)

    @pytest.mark.anyio
    async def test_shutdown_drain_tracks_cleanup_task_not_only_cycle_task(self) -> None:
        """Round 5A.3 regression for defect #1: `close_cycle()` runs the
        actual cleanup work in a SEPARATE, shielded `cleanup_task`
        (`asyncio.shield` deliberately prevents a caller's own cancellation
        of `close_cycle()` from ever reaching cleanup). A `shutdown_drain`
        that only tracks `active_cycle_task` (the round 5A.2 version)
        cancels that OUTER task — but if it is already suspended awaiting
        `asyncio.shield(context.cleanup_task)` at that exact moment (i.e.
        this cycle was already closing, e.g. its lane work had already
        finished, when shutdown fired), that cancellation only resolves the
        OUTER wait immediately; the shielded `cleanup_task` keeps running,
        completely untracked, and the old implementation's `pending` set
        would be EMPTY (the outer task is already "done"), so it would
        return with zero warning and zero emergency abandonment even though
        the token/session/connector/permits were still genuinely held by
        the still-running `cleanup_task`. This test drives a real cycle to
        the point where its outer task is genuinely inside that shield-wait
        and its `cleanup_task` is genuinely blocked inside `session.close()`
        on a controlled gate, then proves `shutdown_drain` recognizes and
        (since the gate is never released within the grace window)
        emergency-abandons the real `cleanup_task` — not merely the outer
        task — leaving no live token/session/connector/permit ownership."""
        import asyncio

        import redfish_collector.core.rawCollector as rawCollector
        from redfish_collector.core.targets.refresh_context import CycleState, Lane, ensure_cycle

        close_gate = asyncio.Event()

        class _BlockingCloseResponse:
            async def __aenter__(self2):
                return self2

            async def __aexit__(self2, *exc):
                return None

        class _BlockingCloseSession:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            def delete(self, url, **kw):
                return _BlockingCloseResponse()

            async def close(self) -> None:
                await close_gate.wait()
                self.closed = True

        class _FakeConnector:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        orig_session, orig_connector = rawCollector.ClientSession, rawCollector.TCPConnector
        rawCollector.ClientSession = lambda *a, **kw: _BlockingCloseSession(*a, **kw)
        rawCollector.TCPConnector = _FakeConnector
        try:
            async def noop_login(context) -> None:
                context.token = "FIXTURE-TOKEN"
                context.logout_uri = "https://192.0.2.90/logout"

            async def instant_job(context, lane) -> None:
                return None

            registry = _registry(max_targets=5)
            target = await registry.get_or_create(("192.0.2.90", "s"))
            coord = registry.get_or_create_coordinator(
                "192.0.2.90", capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4,
            )
            ctx, task, _ = await ensure_cycle(
                target, coordinator=coord, cycle_deadline_seconds=30, target_concurrency=4,
                lanes_due={Lane.FAST}, login=noop_login, run_lane=instant_job, on_close=None,
                refresh_admission=registry.refresh_admission,
            )

            # Let the cycle's lane work finish and cleanup genuinely reach
            # (and block inside) its session-close step — by this point the
            # OUTER `task` is suspended in `close_cycle`'s `await
            # asyncio.shield(context.cleanup_task)`, and `cleanup_task`
            # itself is genuinely blocked in `session.close()` on
            # `close_gate` — exactly the race defect #1 describes.
            await asyncio.wait_for(ctx.cleanup_entered_session_close.wait(), timeout=2.0)
            assert not task.done()
            assert ctx.cleanup_task is not None
            assert not ctx.cleanup_task.done()

            started = asyncio.get_event_loop().time()
            await registry.shutdown_drain(grace_seconds=0.2)
            elapsed = asyncio.get_event_loop().time() - started
            assert elapsed < 1.0

            # The old bug: the outer task alone would already be "done"
            # (cancelled) here, so a `pending`-only check would see nothing
            # left to abandon — token/session/connector/permits would still
            # be live even though `shutdown_drain` had already returned.
            assert ctx.cycle_state == CycleState.ABANDONED
            assert ctx.token is None
            assert ctx.logout_uri is None
            assert ctx.session is None
            assert ctx.connector is None
            assert ctx.local_semaphore is None
            assert coord.lease_count == 0
            assert target.active_cycle is None
            assert target.active_cycle_task is None

            # Release the gate and let the real (cancelled) `cleanup_task`,
            # and `emergency_abandon`'s own detached best-effort close
            # helper, both genuinely finish — proving the late-finishing
            # normal cleanup path is idempotent against the emergency
            # abandonment that already ran, and that every helper task this
            # process fired off is tracked and eventually retired.
            close_gate.set()
            for _ in range(200):
                if ctx.cleanup_task.done() and not ctx.finalizer_tasks:
                    break
                await asyncio.sleep(0)
            assert ctx.cleanup_task.done()
            try:
                await asyncio.wait_for(task, timeout=2.0)
            except asyncio.CancelledError:
                pass
            assert ctx.cycle_state == CycleState.ABANDONED  # never reversed back to CLOSED
            assert coord.lease_count == 0  # late cleanup did not double-release
            assert ctx.finalizer_tasks == set()  # every tracked helper task retired
        finally:
            rawCollector.ClientSession = orig_session
            rawCollector.TCPConnector = orig_connector

    @pytest.mark.anyio
    async def test_shutdown_drain_waits_for_lingering_finalizer_task_before_declaring_drained(self) -> None:
        """Round 9 (Group A item 3) regression: `shutdown_drain` previously
        only tracked each context's outer `active_cycle_task` and its
        `cleanup_task` — a helper task tracked only in `context.
        finalizer_tasks` (e.g. `_commit_to_closing`'s/`_clear_target_
        reference`'s own locked-path task, or `emergency_abandon`'s
        best-effort session/connector close) was entirely invisible to both
        its pending-task poll and its "fully drained" determination. That
        let `shutdown_drain` declare a cycle fully drained — and log zero
        non-cooperative-leftover warnings — while a real owned finalizer
        task was still genuinely in flight, unobserved and unwaited-for."""
        import asyncio

        registry = _registry()

        class _FakeContext:
            def __init__(self) -> None:
                self.cleanup_task: object = None
                self.owned_tasks: set = set()
                self.active_requests: dict = {}
                self.finalizer_tasks: set = set()
                self.cycle_deadline = asyncio.get_event_loop().time() + 100
                self._cleanup_deadline = None

        async def _instant() -> None:
            return None

        async def _slow_finalizer(delay: float) -> None:
            await asyncio.sleep(delay)

        t1 = await registry.get_or_create(("192.0.2.50", "s"))
        ctx = _FakeContext()
        ctx.cleanup_task = asyncio.create_task(_instant())
        cycle_task = asyncio.create_task(_instant())
        t1.active_cycle = ctx
        t1.active_cycle_task = cycle_task
        await asyncio.sleep(0)  # let the trivially-done cycle/cleanup tasks actually finish
        assert cycle_task.done() and ctx.cleanup_task.done()

        lingering = asyncio.create_task(_slow_finalizer(0.15))
        ctx.finalizer_tasks.add(lingering)

        started = asyncio.get_event_loop().time()
        await registry.shutdown_drain(grace_seconds=1.0)
        elapsed = asyncio.get_event_loop().time() - started

        # Must have genuinely waited for the lingering finalizer task to
        # finish (not returned the instant cycle_task/cleanup_task were
        # already done, which the old "fully_drained" check would have
        # done), but also not waited the FULL grace window once it did.
        assert lingering.done()
        assert not lingering.cancelled()
        assert 0.1 <= elapsed < 1.0

    @pytest.mark.anyio
    async def test_combined_shutdown_one_cooperative_and_one_resistant_real_cycle(self, caplog) -> None:
        """Round 5A.2: the required combined shutdown test — at least two
        REAL `TargetRefreshContext`s (not fake stand-in coroutines): one
        target's lane job blocks until cancelled and unwinds immediately
        (cooperative, deliberately delayed via an explicit gate so its
        cleanup only proceeds once released — never an instantly-resolved
        no-op), the other's swallows its first cancellation and only
        terminates on a second (resistant) WHILE genuinely holding a real
        dispatcher admission plus a real queued waiter under its own
        cycle_id. A third, unrelated "control" admission on the SAME shared
        dispatcher (a different cycle_id, standing in for another `config`
        sharing that canonical IP's coordinator) proves cycle-scoped
        isolation: `abandon_cycle` must never touch it.

        Asserts ONE shared grace window (not one-per-target), the
        cooperative cycle's cleanup genuinely completing within it,
        cycle-scoped emergency abandonment reclaiming the resistant cycle's
        ownership (dispatcher admission AND queued waiter, session/
        connector/local-semaphore/token/logout references, target
        references, terminal lane futures) without waiting for it to
        actually finish, a terminal `ABANDONED` cycle_state, zero leaked
        registry/dispatcher/admission ownership for either real cycle, the
        control admission completely untouched, and exactly one safe
        aggregate warning naming neither target's address. Ends by
        releasing the resistant coroutine deterministically and proving its
        own late-finishing cleanup is idempotent.

        Round 5A.3 (defect D): the resistant lane's bounded request now
        genuinely goes through `run_as_cycle_owned_request()` -- the same
        production entry point every redesigned bounded fetch uses -- so
        `context.active_requests` is a real, non-vacuous assertion here,
        not merely the dispatcher's own admission bookkeeping. A second,
        QUEUED control-cycle pair (in addition to the existing admitted
        one) proves the control cycle's own queued work is preserved and
        correctly promoted to admitted exactly as B's abandonment frees
        its capacity -- never dropped, never double-admitted. The
        cooperative delay and grace window are sized so a
        sequential-per-cycle implementation could not pass the timing
        assertion below."""
        import asyncio
        import logging

        from redfish_collector.core.targets.refresh_context import (
            CycleState, Lane, ensure_cycle, run_as_cycle_owned_request,
        )

        class _FakeDeleteResponse:
            async def __aenter__(self2):
                return self2

            async def __aexit__(self2, *exc):
                return None

        class _FakeSession:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            def delete(self, url, **kw):
                return _FakeDeleteResponse()

            async def close(self) -> None:
                self.closed = True

        class _FakeConnector:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        import redfish_collector.core.rawCollector as rawCollector

        orig_session, orig_connector = rawCollector.ClientSession, rawCollector.TCPConnector
        rawCollector.ClientSession = lambda *a, **kw: _FakeSession(*a, **kw)
        rawCollector.TCPConnector = _FakeConnector
        try:
            async def noop_login(context) -> None:
                context.token = "FIXTURE-TOKEN"
                context.logout_uri = "https://192.0.2.50/logout"

            # Deliberately delayed but cooperative: does NOT resolve the
            # instant it's cancelled — it does one bounded, awaited unit of
            # real cleanup work of its own first (simulating, e.g., an
            # in-progress lane step unwinding) before genuinely finishing,
            # still comfortably within the shared grace window.
            async def cooperative_job(context, lane) -> None:
                try:
                    await asyncio.Event().wait()  # blocks until cancelled
                finally:
                    # Bounded, deliberate unwind delay, sized close to (but
                    # comfortably under) the shared grace window below: a
                    # sequential-per-cycle implementation would need this
                    # PLUS however long B's own resistant unwind additionally
                    # takes, clearly exceeding one shared window; a genuinely
                    # concurrent one only needs max(this, B's own wait).
                    await asyncio.sleep(0.2)

            cancellations_seen = 0

            async def resistant_job(context, lane) -> None:
                async def _bounded_fetch() -> None:
                    nonlocal cancellations_seen
                    # A real, held dispatcher admission via the normal
                    # `lease()` context manager (exactly like a real bounded
                    # fetch) — the FIRST cancellation is swallowed entirely
                    # inside the `async with` block (so the lease is never
                    # released while `abandon_cycle` reclaims it directly),
                    # but the SECOND (real) cancellation propagates out
                    # through `__aexit__`, which calls `release()` for a
                    # pair `abandon_cycle` already stripped out of
                    # `_admitted` — the exact "late lease exit after
                    # emergency abandonment" case defect C's dispatcher
                    # warning-suppression fix must recognize as expected.
                    async with context.coordinator.dispatcher.lease("fast", context.cycle_id, "req-b-admitted"):
                        while True:
                            try:
                                await asyncio.sleep(60)
                            except asyncio.CancelledError:
                                cancellations_seen += 1
                                if cancellations_seen >= 2:
                                    raise
                                continue

                # Round 5A.3 (defect D): routed through the SAME production
                # entry point every redesigned bounded fetch uses, so
                # `context.active_requests` reflects a real, cycle-owned
                # request — not a bare direct dispatcher-lease call this
                # accounting layer would never actually see in production.
                await run_as_cycle_owned_request(context, target_b, "req-b-admitted", _bounded_fetch())

            registry = _registry(max_targets=5)

            target_a = await registry.get_or_create(("192.0.2.50", "s"))
            coord_a = registry.get_or_create_coordinator(
                "192.0.2.50", capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4,
            )
            ctx_a, task_a, _ = await ensure_cycle(
                target_a, coordinator=coord_a, cycle_deadline_seconds=30, target_concurrency=4,
                lanes_due={Lane.FAST}, login=noop_login, run_lane=cooperative_job, on_close=None,
                refresh_admission=registry.refresh_admission,
            )

            target_b = await registry.get_or_create(("192.0.2.51", "s"))
            # Capacity 2: one slot for the unrelated "control" admission
            # below, one for cycle B's own admitted request — so B's second
            # request below is genuinely forced into the queue, not also
            # admitted.
            coord_b = registry.get_or_create_coordinator(
                "192.0.2.51", capacity=2, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4,
            )

            # Control admission: a different cycle_id on the SAME shared
            # dispatcher, standing in for another `config` targeting the
            # same canonical IP with its own in-flight request. Must be
            # completely unaffected by cycle B's abandonment.
            await coord_b.dispatcher.acquire("slow", "control-cycle", "control-req")

            ctx_b, task_b, _ = await ensure_cycle(
                target_b, coordinator=coord_b, cycle_deadline_seconds=30, target_concurrency=4,
                lanes_due={Lane.FAST}, login=noop_login, run_lane=resistant_job, on_close=None,
                refresh_admission=registry.refresh_admission,
            )
            # Wait until B's own admitted request has genuinely acquired its
            # dispatcher slot (deterministic: poll the dispatcher's own
            # accounting, not a fixed sleep count).
            for _ in range(50):
                if (ctx_b.cycle_id, "req-b-admitted") in coord_b.dispatcher._admitted:
                    break
                await asyncio.sleep(0)
            assert (ctx_b.cycle_id, "req-b-admitted") in coord_b.dispatcher._admitted

            # `run_as_cycle_owned_request` registers B's bounded fetch as a
            # real cycle-owned request under the AMBIENT task — since Fast
            # and Slow now run as their own independent concurrent tasks
            # (`research.md` §B), that ambient task is `ctx_b.fast_task`
            # (Lane.FAST is what's due here), not the outer `_run_cycle`
            # task (`task_b`) — the redesigned executor never wraps a
            # sequential fetch in its own SEPARATE task on top of that; see
            # that function's own docstring. This still proves
            # `active_requests` reflects genuine production accounting, not
            # merely the dispatcher's own bookkeeping.
            for _ in range(50):
                if "req-b-admitted" in ctx_b.active_requests:
                    break
                await asyncio.sleep(0)
            assert ctx_b.active_requests.get("req-b-admitted") is ctx_b.fast_task

            # A second request under B's own cycle_id, forced to queue
            # (capacity 2 already fully consumed by control + B's admitted
            # request above) — "queued work owned by that same cycle".
            queued_waiter = asyncio.create_task(
                coord_b.dispatcher.acquire("fast", ctx_b.cycle_id, "req-b-queued")
            )
            for _ in range(50):
                if coord_b.dispatcher.queue_depth == 1:
                    break
                await asyncio.sleep(0)
            assert coord_b.dispatcher.queue_depth == 1

            # A SECOND control-cycle request, also forced to queue (capacity
            # already fully consumed) — "queued work belonging to a
            # different cycle sharing the same dispatcher" (round 5A.3,
            # defect D). Must be preserved untouched by B's abandonment and
            # promoted to admitted once B's capacity frees, never dropped.
            control_queued_waiter = asyncio.create_task(
                coord_b.dispatcher.acquire("fast", "control-cycle", "control-req-queued")
            )
            for _ in range(50):
                if coord_b.dispatcher.queue_depth == 2:
                    break
                await asyncio.sleep(0)
            assert coord_b.dispatcher.queue_depth == 2

            started = asyncio.get_event_loop().time()
            with caplog.at_level(logging.WARNING):
                await registry.shutdown_drain(grace_seconds=0.3)
            elapsed = asyncio.get_event_loop().time() - started
            # ONE shared grace window: concurrently, this should take about
            # as long as the slower of A's ~0.2s cooperative unwind and B's
            # ~0.3s grace-then-abandon — comfortably under 0.45s. A
            # sequential-per-cycle implementation (A's ~0.2s THEN B's own
            # ~0.3s grace window) would need ~0.5s, clearly over this bound
            # — a defensible margin against exactly that regression.
            assert elapsed < 0.45

            # Cooperative cycle A: genuinely completed its OWN normal
            # cleanup within the window (not merely abandoned).
            assert task_a.done()
            assert ctx_a.cycle_state == CycleState.CLOSED
            assert target_a.active_cycle is None
            assert target_a.active_cycle_task is None
            assert ctx_a.token is None
            assert ctx_a.logout_uri is None
            assert ctx_a.session is None
            assert ctx_a.connector is None
            assert ctx_a.owned_tasks == set()
            assert ctx_a.active_requests == {}
            assert all(f.done() for f in ctx_a.lane_futures.values())
            assert coord_a.lease_count == 0
            assert coord_a.dispatcher.in_flight == 0
            assert coord_a.dispatcher.queue_depth == 0

            # Resistant cycle B: terminally ABANDONED — ownership reclaimed
            # even though the underlying task has NOT actually finished.
            assert not task_b.done()
            assert ctx_b.cycle_state == CycleState.ABANDONED
            assert target_b.active_cycle is None
            assert target_b.active_cycle_task is None
            assert ctx_b.token is None
            assert ctx_b.logout_uri is None
            assert ctx_b.session is None
            assert ctx_b.connector is None
            assert ctx_b.local_semaphore is None
            assert ctx_b.owned_tasks == set()
            assert ctx_b.active_requests == {}
            assert all(f.done() for f in ctx_b.lane_futures.values())
            assert coord_b.lease_count == 0

            # B's own admitted request AND its queued waiter are both
            # reclaimed — dispatcher-level, cycle-scoped emergency
            # abandonment, not merely cancelling the lane task.
            assert (ctx_b.cycle_id, "req-b-admitted") not in coord_b.dispatcher._admitted
            assert coord_b.dispatcher.queue_depth == 0

            # Cross-cycle isolation: the unrelated control cycle's own
            # ADMITTED entry is completely untouched, AND its own QUEUED
            # entry has been correctly PROMOTED to admitted exactly as B's
            # abandonment freed capacity — proving abandonment removes only
            # its own membership while the control cycle's queued work
            # keeps making forward progress, never merely "left alone
            # while stuck in queue" and never dropped.
            assert coord_b.dispatcher.in_flight == 2
            assert coord_b.dispatcher.queue_depth == 0
            assert ("control-cycle", "control-req") in coord_b.dispatcher._admitted
            assert ("control-cycle", "control-req-queued") in coord_b.dispatcher._admitted
            await control_queued_waiter  # already admitted; must not hang or raise

            # Exactly one safe aggregate warning — no target address in it.
            warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
            assert len(warnings) == 1
            assert "192.0.2.50" not in warnings[0]
            assert "192.0.2.51" not in warnings[0]

            # Release the queued waiter's now-cancelled task and B's second
            # (already-requested) cancellation deterministically, proving
            # the late-finishing normal cleanup path is harmless/idempotent
            # (no double release, no capacity change, no state reversal).
            with pytest.raises(asyncio.CancelledError):
                await queued_waiter
            try:
                await asyncio.wait_for(task_b, timeout=2.0)  # 2nd cancellation now lets it finish
            except asyncio.CancelledError:
                pass
            assert ctx_b.cycle_state == CycleState.ABANDONED  # never reversed back to CLOSED
            assert coord_b.dispatcher.in_flight == 2  # both control pairs, still nothing from B
            assert coord_b.lease_count == 0  # late cleanup did not double-release

            # The resistant job's own lease `__aexit__` has now run (its
            # second, real cancellation propagated out of the `async with
            # lease(...)` block), calling `release()` for "req-b-admitted" —
            # a pair `abandon_cycle` already reclaimed above. This LATE
            # lease exit must still be silent, not add a second warning —
            # the aggregate warning count must remain exactly one, not two.
            warnings_after_late_release = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
            assert len(warnings_after_late_release) == 1

            assert registry.refresh_admission.active_cycles == 0
            coord_b.dispatcher.release("control-cycle", "control-req")
            coord_b.dispatcher.release("control-cycle", "control-req-queued")
            assert coord_b.dispatcher.in_flight == 0
        finally:
            rawCollector.ClientSession = orig_session
            rawCollector.TCPConnector = orig_connector
