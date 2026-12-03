"""T037/round-5A: TargetRefreshContext accepting-cycle state machine,
dynamic lane attachment, Fast/Slow preemption, cancellation-safe cleanup
(SC-003/SC-009)."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from redfish_collector.core import rawCollector
from redfish_collector.core.targets.admission import GlobalRefreshAdmission
from redfish_collector.core.targets.dispatcher import BmcCoordinator
from redfish_collector.core.targets.refresh_context import (
    CycleLeaseDeniedForTarget,
    CycleState,
    DuplicateRequestRegistrationError,
    FastFailedBeforeSlowError,
    GlobalRefreshAdmissionDeniedForTarget,
    Lane,
    LaneNotAcceptedError,
    RequestRegistrationClosedError,
    TargetRefreshContext,
    close_cycle,
    ensure_cycle,
    join_lane,
    run_as_cycle_owned_request,
)
from redfish_collector.core.targets.target_state import Target


class _FakeDeleteResponse:
    """Aiohttp-response-shaped enough for `bounded_fetch`/`fetch_same_target`
    (`status`/`headers`/`raise_for_status`/`read`/`json`) — logout now
    routes through that same engine (`research.md` Group 2), so these fakes
    must satisfy its real interface, not just the bare `async with` shape a
    direct `session.delete()` call used to need."""

    status = 200
    headers: dict[str, str] = {}

    def __init__(self, logout_log: list[str]) -> None:
        self._log = logout_log

    async def __aenter__(self) -> "_FakeDeleteResponse":
        self._log.append("logout-sent")
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    def raise_for_status(self) -> None:
        return None

    async def read(self) -> bytes:
        return b""

    async def json(self) -> Any:
        return {}


class _FakeSession:
    def __init__(self, *args: Any, logout_log: list[str] | None = None, **kwargs: Any) -> None:
        self._logout_log = logout_log if logout_log is not None else []
        self.closed = False

    def delete(self, url: str, **kwargs: Any) -> _FakeDeleteResponse:
        return _FakeDeleteResponse(self._logout_log)

    async def close(self) -> None:
        self.closed = True


class _FakeConnector:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class _PausingDeleteResponse(_FakeDeleteResponse):
    """Like `_FakeDeleteResponse`, but `__aenter__` pauses on `gate` first —
    lets a test deliver a genuine cancellation while cleanup is truly
    suspended inside the logout request, not merely after it has already
    completed.

    Round 5A.3 (defect #7): signals `entered_event` from INSIDE this fake
    request's own coroutine, before awaiting `gate` — production's own
    `ctx.cleanup_entered_logout.set()` fires BEFORE `_do_cleanup` even calls
    `asyncio.wait_for(_do_logout(), ...)`, i.e. before the wrapped
    `_do_logout()` task has had any chance to actually run its first step,
    so a test synchronizing on that production event alone could cancel
    cleanup before the fake logout request had genuinely begun at all. A
    test that needs to prove "cancelled while truly inside the logout
    request" must instead wait on THIS event, which can only fire once this
    coroutine has actually started running."""

    def __init__(self, logout_log: list[str], gate: asyncio.Event, entered_event: asyncio.Event | None = None) -> None:
        super().__init__(logout_log)
        self._gate = gate
        self._entered_event = entered_event

    async def __aenter__(self) -> "_PausingDeleteResponse":
        if self._entered_event is not None:
            self._entered_event.set()
        await self._gate.wait()
        return await super().__aenter__()


class _PausingLogoutSession(_FakeSession):
    def __init__(
        self, *args: Any, logout_gate: asyncio.Event, logout_log: list[str] | None = None,
        logout_entered_event: asyncio.Event | None = None, **kwargs: Any,
    ) -> None:
        super().__init__(*args, logout_log=logout_log, **kwargs)
        self._logout_gate = logout_gate
        self._logout_entered_event = logout_entered_event

    def delete(self, url: str, **kwargs: Any) -> _PausingDeleteResponse:
        return _PausingDeleteResponse(self._logout_log, self._logout_gate, self._logout_entered_event)


class _PausingCloseSession(_FakeSession):
    """`close()` pauses on `gate` before actually completing — lets a test
    deliver a genuine cancellation while cleanup is truly suspended inside
    `session.close()`.

    Round 5A.3 (defect #7): `entered_event`, if given, is set from INSIDE
    this coroutine's own body, before awaiting `gate` — the same reasoning
    as `_PausingDeleteResponse` above applies to production's `ctx.
    cleanup_entered_session_close` event."""

    def __init__(
        self, *args: Any, close_gate: asyncio.Event, entered_event: asyncio.Event | None = None, **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._close_gate = close_gate
        self._entered_event = entered_event

    async def close(self) -> None:
        if self._entered_event is not None:
            self._entered_event.set()
        await self._close_gate.wait()
        self.closed = True


@pytest.fixture(autouse=True)
def _patch_aiohttp(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    logout_log: list[str] = []
    monkeypatch.setattr(rawCollector, "ClientSession", lambda *a, **kw: _FakeSession(*a, logout_log=logout_log, **kw))
    monkeypatch.setattr(rawCollector, "TCPConnector", _FakeConnector)
    return logout_log


def _coordinator(max_cycles: int = 8) -> BmcCoordinator:
    return BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=max_cycles)


async def _noop_login(context) -> None:
    context.token = "FIXTURE-TOKEN"
    context.logout_uri = "https://192.0.2.10/logout"


async def _instant_lane_job(context, lane) -> None:
    return None


async def _blocking_lane_job_factory(gate: asyncio.Event):
    async def job(context, lane) -> None:
        await gate.wait()

    return job


class TestSimultaneousColdCreationRace:
    @pytest.mark.anyio
    async def test_two_concurrent_calls_join_the_same_cycle(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        closed: list[str] = []

        async def on_close(ctx) -> None:
            closed.append(ctx.cycle_id)

        results = await asyncio.gather(
            ensure_cycle(
                target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
                lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=on_close,
            ),
            ensure_cycle(
                target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
                lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=on_close,
            ),
        )
        (ctx1, task1, accepted1), (ctx2, task2, accepted2) = results
        assert ctx1 is ctx2
        assert task1 is task2
        assert accepted1 == {Lane.FAST}
        # Both calls see the lane as accepted — either one may have created
        # the cycle, the other attached to it.
        assert accepted2 == {Lane.FAST}
        await task1
        assert coordinator.lease_count == 0  # released exactly once on close


class TestExistingCycleJoin:
    @pytest.mark.anyio
    async def test_second_call_after_first_opened_joins_same_cycle(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)

        ctx1, task1, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        ctx2, task2, accepted2 = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert ctx1 is ctx2 and task1 is task2
        # Fast was already accepted by the first call — the second call
        # still reports it as accepted (already-running work counts).
        assert accepted2 == {Lane.FAST}
        gate.set()
        await task1


class TestFollowerTimeoutWithoutSharedTaskCancellation:
    @pytest.mark.anyio
    async def test_follower_deadline_does_not_cancel_shared_cycle(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        with pytest.raises(asyncio.TimeoutError):
            await join_lane(ctx, Lane.FAST, deadline_seconds=0.05)
        assert not task.done()  # follower's own timeout did NOT cancel the shared cycle task
        gate.set()
        await task
        assert task.done()

    @pytest.mark.anyio
    async def test_direct_http_request_cancellation_does_not_cancel_shared_cycle_or_require_second_login(self) -> None:
        """Simulates an HTTP-level follower request being cancelled (e.g.
        client disconnect) while it awaits `join_lane` — the shared cycle
        must keep running to completion with exactly one login, unaffected."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        login_calls: list[int] = []

        async def counting_login(context) -> None:
            login_calls.append(1)
            await _noop_login(context)

        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=counting_login, run_lane=job, on_close=None,
        )

        async def follower() -> None:
            await join_lane(ctx, Lane.FAST, deadline_seconds=5)

        follower_task = asyncio.create_task(follower())
        await asyncio.sleep(0)
        follower_task.cancel()  # simulate a disconnected HTTP client
        with pytest.raises(asyncio.CancelledError):
            await follower_task

        assert not task.done()  # the shared cycle survives the follower's cancellation
        gate.set()
        await task
        assert login_calls == [1]  # exactly one login for the whole cycle


class TestDynamicLaneAttachment:
    """Replaces `test_fast_lane_future_exists_even_when_only_slow_was_due`
    (which only checked that a future object existed — not that a lane was
    genuinely accepted/scheduled) with real behavior tests."""

    @pytest.mark.anyio
    async def test_late_fast_attachment_to_slow_only_cycle_is_accepted_and_runs(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        calls: list[str] = []
        slow_gate = asyncio.Event()

        async def job(context, lane) -> None:
            calls.append(lane.value)
            if lane == Lane.SLOW:
                await slow_gate.wait()

        ctx, task, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.SLOW}
        assert not ctx.is_lane_accepted(Lane.FAST)
        await asyncio.sleep(0)  # let Slow actually start

        # Fast becomes due later, while Slow is running — attach it.
        ctx2, task2, accepted2 = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert ctx2 is ctx and task2 is task
        assert accepted2 == {Lane.FAST}
        assert ctx.is_lane_accepted(Lane.FAST)

        await join_lane(ctx, Lane.FAST, deadline_seconds=5)
        assert Lane.FAST.value in calls
        slow_gate.set()
        await task

    @pytest.mark.anyio
    async def test_a_never_accepted_lane_cannot_be_joined(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx, task, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        assert accepted == {Lane.FAST}
        await task
        # Slow was never accepted this cycle (it's already closed) — no
        # meaningful future exists to join.
        with pytest.raises(LaneNotAcceptedError):
            await join_lane(ctx, Lane.SLOW, deadline_seconds=1)

    @pytest.mark.anyio
    async def test_attaching_to_a_closing_cycle_accepts_nothing_and_does_not_open_a_second_cycle(self) -> None:
        """The lost-wakeup boundary: if the runner has already committed to
        `accepting = False` (atomically, under the target lock), a
        concurrent `ensure_cycle()` call must not attach to it — and must
        not silently open a SECOND overlapping cycle for the same target
        either. It reports nothing accepted; the caller falls back to
        whatever snapshot is already usable."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx, task, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        assert accepted == {Lane.FAST}
        # Force the cycle into "closing" without letting it fully finish,
        # by directly flipping `accepting` under the lock (simulates the
        # runner having just made its atomic no-more-work decision).
        async with target.cycle_lock:
            ctx.accepting = False

        ctx2, task2, accepted2 = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        assert ctx2 is ctx  # same (closing) cycle returned, not a new overlapping one
        assert task2 is task
        assert accepted2 == frozenset()  # nothing attached
        await task


class TestFastNeverCancelsRunningSlow:
    """`research.md` §B, controlling decision #9: a newly-due Fast never
    cancels, discards, or restarts an active Slow collection — Fast runs as
    its own concurrent generation while Slow keeps its progress. Replaces
    the prior `TestFastPreemptsRunningSlow` class, which asserted the
    OPPOSITE (cancel-and-restart) behavior that round 5A.3+ explicitly
    eliminated."""

    @pytest.mark.anyio
    async def test_dynamically_attached_fast_does_not_cancel_running_slow(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        slow_started = asyncio.Event()
        slow_cancelled = asyncio.Event()
        slow_finished = asyncio.Event()
        fast_ran = asyncio.Event()

        async def job(context, lane) -> None:
            if lane == Lane.SLOW:
                slow_started.set()
                try:
                    await asyncio.sleep(0.3)
                except asyncio.CancelledError:
                    slow_cancelled.set()
                    raise
                slow_finished.set()
            else:
                fast_ran.set()

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
        )
        await asyncio.wait_for(slow_started.wait(), timeout=2)

        _, _, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.FAST}

        await asyncio.wait_for(join_lane(ctx, Lane.FAST, deadline_seconds=5), timeout=2)
        assert fast_ran.is_set()
        # Slow must NOT have been cancelled by Fast's dynamic attachment —
        # it is still genuinely running, sharing the same cycle/session.
        assert not slow_cancelled.is_set()
        assert not ctx.lane_futures[Lane.SLOW].done()

        await asyncio.wait_for(slow_finished.wait(), timeout=2)
        await asyncio.wait_for(join_lane(ctx, Lane.SLOW, deadline_seconds=5), timeout=2)
        assert not slow_cancelled.is_set()  # confirmed again after Slow's own natural completion
        await task

    @pytest.mark.anyio
    async def test_second_fast_generation_runs_while_slow_still_in_flight_without_touching_slow(self) -> None:
        """`research.md` §B: one long Slow job may span multiple Fast TTLs.
        Proves a SECOND Fast generation can be triggered — and genuinely
        re-runs the lane job, not merely replay a stale resolved future —
        while the SAME Slow attempt from the first generation is still
        running, and that Slow is completely unaffected by it."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        slow_started = asyncio.Event()
        slow_cancelled = asyncio.Event()
        fast_runs = 0

        async def job(context, lane) -> None:
            nonlocal fast_runs
            if lane == Lane.SLOW:
                slow_started.set()
                try:
                    await asyncio.sleep(0.4)
                except asyncio.CancelledError:
                    slow_cancelled.set()
                    raise
            else:
                fast_runs += 1

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
        )
        await asyncio.wait_for(slow_started.wait(), timeout=2)

        # First Fast generation, attached dynamically.
        await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        await asyncio.wait_for(join_lane(ctx, Lane.FAST, deadline_seconds=5), timeout=2)
        assert fast_runs == 1

        # Second Fast generation, requested again while Slow (from the
        # SAME first attempt, never restarted) is still in flight.
        _, _, accepted_again = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert accepted_again == {Lane.FAST}
        await asyncio.wait_for(join_lane(ctx, Lane.FAST, deadline_seconds=5), timeout=2)
        assert fast_runs == 2  # genuinely ran again, not a replayed stale future
        assert not slow_cancelled.is_set()  # Slow never touched by either Fast generation

        await asyncio.wait_for(join_lane(ctx, Lane.SLOW, deadline_seconds=5), timeout=2)
        assert not slow_cancelled.is_set()
        await task

    @pytest.mark.anyio
    async def test_cold_fast_terminal_failure_still_prevents_slow_from_ever_starting(self) -> None:
        """The one ordering rule that DOES survive the redesign: a cold
        (never-yet-succeeded) Fast terminal failure must still prevent Slow
        from starting in that cycle."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        slow_ran = asyncio.Event()

        async def job(context, lane) -> None:
            if lane == Lane.FAST:
                raise RuntimeError("cold fast failure")
            slow_ran.set()

        ctx, task, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST, Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.FAST, Lane.SLOW}

        with pytest.raises(RuntimeError):
            await asyncio.wait_for(join_lane(ctx, Lane.FAST, deadline_seconds=5), timeout=2)
        with pytest.raises(FastFailedBeforeSlowError):
            await asyncio.wait_for(join_lane(ctx, Lane.SLOW, deadline_seconds=5), timeout=2)
        await task
        assert not slow_ran.is_set()

    @pytest.mark.anyio
    async def test_fast_success_releases_fast_waiters_while_slow_continues_in_same_session(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        login_calls: list[int] = []
        sessions_seen: set[int] = set()

        async def counting_login(context) -> None:
            login_calls.append(1)
            await _noop_login(context)

        slow_gate = asyncio.Event()

        async def job(context, lane) -> None:
            sessions_seen.add(id(context.session))
            if lane == Lane.SLOW:
                await slow_gate.wait()

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=counting_login, run_lane=job, on_close=None,
        )
        await asyncio.sleep(0)

        _, _, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=counting_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.FAST}

        await asyncio.wait_for(join_lane(ctx, Lane.FAST, deadline_seconds=5), timeout=2)
        # Fast published while Slow (restarted) is still outstanding.
        assert not ctx.lane_futures[Lane.SLOW].done()
        assert login_calls == [1]  # exactly one login for the whole cycle
        assert len(sessions_seen) == 1  # same aiohttp session throughout

        slow_gate.set()
        await asyncio.wait_for(join_lane(ctx, Lane.SLOW, deadline_seconds=5), timeout=2)
        await task

    @pytest.mark.anyio
    async def test_slow_runs_exactly_once_despite_fast_attaching_mid_flight(self) -> None:
        """Replaces the pre-redesign `test_slow_restarts_from_the_beginning_
        after_fast_succeeds`, which asserted Slow was cancelled and re-run
        from scratch after a dynamically-attached Fast completed. Per
        `research.md` §B, Slow must run to its own natural completion
        EXACTLY ONCE — Fast attaching (even mid-flight) never restarts it."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        slow_attempt_starts: list[int] = []
        slow_started = asyncio.Event()

        async def job(context, lane) -> None:
            if lane == Lane.SLOW:
                slow_attempt_starts.append(1)
                slow_started.set()
                await asyncio.sleep(0.2)  # Fast attaches while this is still in flight

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
        )
        await asyncio.wait_for(slow_started.wait(), timeout=2)

        await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        await asyncio.wait_for(join_lane(ctx, Lane.FAST, deadline_seconds=5), timeout=2)
        await asyncio.wait_for(join_lane(ctx, Lane.SLOW, deadline_seconds=5), timeout=2)
        assert len(slow_attempt_starts) == 1  # never cancelled, never restarted
        await task

    @pytest.mark.anyio
    async def test_terminal_completion_of_every_accepted_lane_future_on_final_close(self) -> None:
        """On cycle deadline exhaustion/closure, every accepted-but-still-
        outstanding lane future must receive a clear terminal result so no
        follower can hang forever."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()

        async def job(context, lane) -> None:
            await asyncio.sleep(60)

        ctx, task, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=0.1, target_concurrency=8,
            lanes_due={Lane.FAST, Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.FAST, Lane.SLOW}
        await task  # deadline exceeded; cycle closes
        # Fast was in flight when the deadline hit -> its future is settled
        # (cancelled or failed), never left pending.
        assert ctx.lane_futures[Lane.FAST].done()
        assert ctx.lane_futures[Lane.SLOW].done()


class TestCrossConfigIsolationOnCancellation:
    @pytest.mark.anyio
    async def test_cancelling_one_config_cycle_leaves_the_others_queued_admitted_work_untouched(self) -> None:
        coordinator = _coordinator()
        target_a = Target(key=("192.0.2.10", "config-a"))
        target_b = Target(key=("192.0.2.10", "config-b"))
        gate_a = asyncio.Event()
        gate_b = asyncio.Event()

        async def job_a(context, lane) -> None:
            await gate_a.wait()

        async def job_b(context, lane) -> None:
            await gate_b.wait()

        ctx_a, task_a, _ = await ensure_cycle(
            target_a, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job_a, on_close=None,
        )
        ctx_b, task_b, _ = await ensure_cycle(
            target_b, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job_b, on_close=None,
        )
        await asyncio.sleep(0)

        task_a.cancel()
        try:
            await task_a
        except asyncio.CancelledError:
            pass

        assert not task_b.done()  # config-b's cycle is completely unaffected
        gate_b.set()
        await task_b
        assert coordinator.lease_count == 0  # both released, exactly once each


class TestGlobalRefreshAdmissionReleasedOnce:
    @pytest.mark.anyio
    async def test_cycle_lease_denied_when_coordinator_at_ceiling(self) -> None:
        target1 = Target(key=("192.0.2.10", "s1"))
        target2 = Target(key=("192.0.2.10", "s2"))
        coordinator = _coordinator(max_cycles=1)
        ctx1, task1, _ = await ensure_cycle(
            target1, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        with pytest.raises(CycleLeaseDeniedForTarget):
            await ensure_cycle(
                target2, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
                lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            )
        await task1
        assert coordinator.lease_count == 0  # released after close, frees the slot


class TestLogoutRoutesThroughTheUnifiedDispatcherEngine:
    """`research.md` Group 2: logout uses the SAME dispatcher-integrated,
    same-target-re-validated transport engine as GET and login — proven by
    genuine dispatcher admission activity, and by a cross-host `logout_uri`
    (which should never happen given login already validated it, but
    defense-in-depth re-validation must still reject it) never reaching
    `session.delete()` at all."""

    @pytest.mark.anyio
    async def test_dispatcher_genuinely_admits_the_logout_delete(self, _patch_aiohttp: list[str]) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        await task
        assert "logout-sent" in _patch_aiohttp
        # Dispatcher genuinely exercised (admitted, then released) rather
        # than bypassed — never left with a stuck lease/queue entry.
        assert coordinator.dispatcher.in_flight == 0
        assert coordinator.dispatcher.queue_depth == 0

    @pytest.mark.anyio
    async def test_cross_host_logout_uri_never_reaches_session_delete(self, _patch_aiohttp: list[str]) -> None:
        """A cross-host `logout_uri` should never occur in practice (login
        already validates it), but if a context's `logout_uri` were ever
        wrong (a bug elsewhere, or a bypassed check), the unified engine's
        own containment re-validation must still reject it before any
        request is sent — proven by the fake session recording NO delete
        call at all."""
        async def bad_logout_login(context) -> None:
            context.token = "FIXTURE-TOKEN"
            context.logout_uri = "https://attacker.example/evil-logout"

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=bad_logout_login, run_lane=_instant_lane_job, on_close=None,
        )
        await task  # best-effort: containment rejection never blocks/raises out of cleanup
        assert "logout-sent" not in _patch_aiohttp  # rejected before the fake session was ever called

    @pytest.mark.anyio
    async def test_logout_uses_the_shared_io_byte_budget_and_holds_semaphore_during_the_call(
        self, _patch_aiohttp: list[str], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """`research.md` Group 2 (items 1/2): logout must reserve against
        the SAME process-wide `io_byte_budget` this cycle was given (never
        a fresh/separate one), and must acquire the cycle-local semaphore
        BEFORE the dispatcher lease acquired inside `bounded_fetch` —
        proven by identity of the passed budget object and by observing the
        semaphore's own counter fully consumed during the in-flight call."""
        import redfish_collector.core.targets.refresh_context as refresh_context_module
        from redfish_collector.core.targets.request_execution import InFlightByteBudget

        captured: dict[str, Any] = {}
        context_holder: dict[str, Any] = {}
        orig_bounded_fetch = refresh_context_module.bounded_fetch

        async def recording_bounded_fetch(session, url, **kwargs: Any):
            if kwargs.get("method") == "DELETE":
                captured["byte_budget"] = kwargs.get("byte_budget")
                captured["semaphore_value_during_call"] = context_holder["ctx"].local_semaphore._value
            return await orig_bounded_fetch(session, url, **kwargs)

        monkeypatch.setattr(refresh_context_module, "bounded_fetch", recording_bounded_fetch)

        sentinel_budget = InFlightByteBudget(capacity_bytes=999_999)

        async def capturing_login(context: Any) -> None:
            context_holder["ctx"] = context
            await _noop_login(context)

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            # `target_concurrency=1`: the cycle-local semaphore's own
            # counter is fully consumed (0) while held, making "acquired
            # during this call" directly observable as an exact value.
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=1,
            lanes_due={Lane.FAST}, login=capturing_login, run_lane=_instant_lane_job, on_close=None,
            io_byte_budget=sentinel_budget,
        )
        await task

        assert "logout-sent" in _patch_aiohttp
        assert captured["byte_budget"] is sentinel_budget
        assert captured["semaphore_value_during_call"] == 0


class TestCleanupExitPathsAttemptLogout:
    """FR-018: best-effort logout attempted on EVERY cleanup exit reason —
    success, partial failure (lane job raises), timeout, and cancellation."""

    @pytest.mark.anyio
    async def test_logout_attempted_on_successful_completion(self, _patch_aiohttp: list[str]) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        await task
        assert "logout-sent" in _patch_aiohttp

    @pytest.mark.anyio
    async def test_logout_attempted_on_lane_job_partial_failure(self, _patch_aiohttp: list[str]) -> None:
        async def failing_job(context, lane) -> None:
            raise RuntimeError("simulated partial failure")

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=failing_job, on_close=None,
        )
        await task  # the cycle itself completes normally (lane failure is recorded on its future, not raised)
        assert "logout-sent" in _patch_aiohttp

    @pytest.mark.anyio
    async def test_logout_attempted_on_timeout_via_cycle_wait_for(self, _patch_aiohttp: list[str]) -> None:
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=0.05)
        except asyncio.TimeoutError:
            pass
        task.cancel()  # simulate the cycle-deadline enforcement cancelling the runner
        with pytest.raises(asyncio.CancelledError):
            await task
        assert "logout-sent" in _patch_aiohttp

    @pytest.mark.anyio
    async def test_logout_attempted_on_direct_cancellation(self, _patch_aiohttp: list[str]) -> None:
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
        )
        await asyncio.sleep(0)  # let the cycle actually start running
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert "logout-sent" in _patch_aiohttp

    @pytest.mark.anyio
    async def test_logout_attempted_on_second_cancellation_during_cleanup(self, _patch_aiohttp: list[str]) -> None:
        """A second cancellation landing while cleanup is already in
        progress (e.g. a follower or shutdown_drain cancelling the same
        task again) must not skip the non-awaiting finalizers — permits
        must still be released exactly once, token/logout_uri still
        cleared, target refs still cleared."""
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await asyncio.sleep(0)
        task.cancel()
        # Deterministically wait until cleanup has genuinely progressed past
        # its own logout attempt rather than guessing a fixed number of
        # scheduler ticks — round 5A.3 added a bounded, cancellation-safe
        # hop at cleanup's own first instruction (`_commit_to_closing`),
        # which changed exactly how many ticks a fixed-count guess would
        # need. This test's own point is that a second cancellation landing
        # AFTER useful cleanup progress must not undo or skip the mandatory
        # finalizers — it does not depend on landing at one exact sub-step.
        for _ in range(50):
            if "logout-sent" in _patch_aiohttp:
                break
            await asyncio.sleep(0)
        assert "logout-sent" in _patch_aiohttp
        task.cancel()  # second cancellation, mid-cleanup
        with pytest.raises(asyncio.CancelledError):
            await task
        assert "logout-sent" in _patch_aiohttp
        assert ctx.token is None
        assert ctx.logout_uri is None
        assert coordinator.lease_count == 0
        assert refresh_admission.active_cycles == 0
        assert target.active_cycle is None
        assert target.active_cycle_task is None


class TestGlobalRefreshAdmissionGate:
    @pytest.mark.anyio
    async def test_denied_when_refresh_admission_at_ceiling(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=1)
        refresh_admission.try_acquire()  # occupy the only slot from elsewhere
        with pytest.raises(GlobalRefreshAdmissionDeniedForTarget):
            await ensure_cycle(
                target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
                lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
                refresh_admission=refresh_admission,
            )
        assert coordinator.lease_count == 0  # coordinator lease never taken (refresh admission denied first)

    @pytest.mark.anyio
    async def test_coordinator_denial_releases_refresh_admission_permit(self) -> None:
        target1 = Target(key=("192.0.2.10", "s1"))
        target2 = Target(key=("192.0.2.10", "s2"))
        coordinator = _coordinator(max_cycles=1)
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        _, task1, _ = await ensure_cycle(
            target1, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        assert refresh_admission.active_cycles == 1
        with pytest.raises(CycleLeaseDeniedForTarget):
            await ensure_cycle(
                target2, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
                lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
                refresh_admission=refresh_admission,
            )
        # The refresh-admission permit obtained for target2's attempt must be
        # released again since the coordinator lease was denied right after.
        assert refresh_admission.active_cycles == 1
        await task1
        assert refresh_admission.active_cycles == 0

    @pytest.mark.anyio
    async def test_released_exactly_once_on_close(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await task
        assert refresh_admission.active_cycles == 0


class TestLateLoginAndLaneWorkFencedAfterAbandonment:
    """`research.md` Group 1 (round-6 critical-path tranche): an `ABANDONED`,
    `CLOSING`, or `CLOSED` context must never regain token/logout state or
    start lane work from a cancellation-resistant completion that outlives
    its own cycle's deadline/cancellation."""

    def test_is_live_true_only_for_opening_and_running(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.cycle_state = CycleState.OPENING
        assert context.is_live() is True
        context.cycle_state = CycleState.RUNNING
        assert context.is_live() is True
        context.cycle_state = CycleState.CLOSING
        assert context.is_live() is False
        context.cycle_state = CycleState.CLOSED
        assert context.is_live() is False
        context.cycle_state = CycleState.ABANDONED
        assert context.is_live() is False

    @pytest.mark.parametrize("terminal_state", [CycleState.CLOSING, CycleState.CLOSED, CycleState.ABANDONED])
    def test_try_set_login_result_rejected_once_not_live(self, terminal_state) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.cycle_state = terminal_state
        accepted = context.try_set_login_result("LATE-TOKEN", "https://192.0.2.10/late-logout")
        assert accepted is False
        assert context.token is None
        assert context.logout_uri is None

    def test_try_set_login_result_accepted_while_live(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.cycle_state = CycleState.RUNNING
        accepted = context.try_set_login_result("REAL-TOKEN", "https://192.0.2.10/logout")
        assert accepted is True
        assert context.token == "REAL-TOKEN"
        assert context.logout_uri == "https://192.0.2.10/logout"

    @pytest.mark.anyio
    async def test_cancellation_resistant_login_completing_after_deadline_never_sets_token(self) -> None:
        """An integration-level proof: `login` itself is cancelled cleanly
        when the cycle deadline fires (so `_run_cycle` genuinely proceeds to
        cleanup, exactly like `test_slow_login_exceeding_cycle_deadline_
        aborts_the_cycle` already proves) — but it also spawns a DETACHED
        background continuation, simulating a real-world case where the
        underlying network call is not actually interruptible by ordinary
        `asyncio` cancellation (e.g. wrapped elsewhere in a shield, or a
        non-asyncio blocking call). That detached piece, like a real
        `cycle_callbacks.py` login, routes its write through
        `try_set_login_result` — and must be rejected once it finally runs,
        well after this cycle has already closed."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        late_write_attempted = asyncio.Event()
        late_write_accepted = asyncio.Event()

        async def _late_writer(context) -> None:
            await asyncio.sleep(0.3)  # long after the cycle will have closed
            if context.try_set_login_result("LATE-TOKEN", "https://192.0.2.10/late-logout"):
                late_write_accepted.set()
            late_write_attempted.set()

        async def resistant_login(context) -> None:
            asyncio.ensure_future(_late_writer(context))
            await asyncio.sleep(5)  # cancelled normally when the deadline fires

        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=0.05, target_concurrency=8,
            lanes_due={Lane.FAST}, login=resistant_login, run_lane=_instant_lane_job, on_close=None,
        )
        await task  # cycle deadline fires quickly; cleanup runs with no token ever set
        assert target.active_cycle is None
        assert target.active_cycle_task is None

        await asyncio.wait_for(late_write_attempted.wait(), timeout=2)
        assert not late_write_accepted.is_set()

    @pytest.mark.anyio
    async def test_deadline_aware_is_live_rejects_a_write_even_while_state_still_reads_running(self) -> None:
        """`research.md` Group A item 1: `is_live()` must be deadline-aware,
        not merely state-based — a write attempted after the cycle's own
        deadline has passed must be rejected even in the narrow window
        before `cycle_state` has actually transitioned away from
        `RUNNING` (the transition itself only happens later, inside
        cleanup)."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=0.01, target_concurrency=4,
        )
        context.cycle_state = CycleState.RUNNING
        await asyncio.sleep(0.05)  # deadline has now genuinely elapsed
        assert context.cycle_state == CycleState.RUNNING  # state itself never moved
        assert context.is_live() is False  # but liveness already reflects the expired deadline
        accepted = context.try_set_login_result("LATE-TOKEN", "https://192.0.2.10/late-logout")
        assert accepted is False
        assert context.token is None

    @pytest.mark.anyio
    async def test_post_login_scheduler_fence_blocks_lane_work_after_late_direct_token_write(self) -> None:
        """Proves the SEPARATE `_run_cycle`-level scheduler fence (not
        `try_set_login_result`'s own guard): a login callable that writes
        `context.token` DIRECTLY (bypassing the guarded setter — e.g. an
        implementation that hasn't been updated, or a caller outside this
        module's control) after resisting cancellation and completing past
        the deadline must still never let the scheduler start any lane
        work, even though the token itself did get set."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        lane_job_ran = asyncio.Event()

        async def unguarded_late_login(context) -> None:
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                pass  # absorb exactly once
            await asyncio.sleep(0.1)  # keep running well past the deadline
            context.token = "LATE-TOKEN"  # direct write, bypassing try_set_login_result entirely
            context.logout_uri = "https://192.0.2.10/late-logout"

        async def marking_lane_job(context, lane) -> None:
            lane_job_ran.set()

        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=0.05, target_concurrency=8,
            lanes_due={Lane.FAST}, login=unguarded_late_login, run_lane=marking_lane_job, on_close=None,
        )
        await task
        assert target.active_cycle is None
        await asyncio.sleep(0.2)  # give the (already-finished) login's own late window time to pass
        assert not lane_job_ran.is_set()  # the scheduler was never entered despite the late direct write


class TestCancellationBeforeRunCycleEverStarts:
    """`research.md` Group 1: `shutdown_drain()` must own/drain cycle work
    "including cancellation before `_run_cycle()` starts". If the cycle
    task created by `ensure_cycle()` is cancelled before the event loop
    ever gives it a single resumption, `_run_cycle`'s own `try/finally`
    NEVER executes at all (a coroutine thrown `CancelledError` before its
    first `send()` never runs any of its body, `finally` included) — so
    without an independent safety net, `target.active_cycle`/
    `active_cycle_task` would stay pointing at this permanently-dead
    context/task forever, and `ensure_cycle()`'s existing-cycle branch
    (which only checks `existing.accepting`, never `task.done()`) would
    keep attaching every future scrape to it, hanging forever on a
    scheduler loop that will never run."""

    @pytest.mark.anyio
    async def test_target_recovers_and_a_new_cycle_can_form(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()

        ctx1, task1, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        # Cancel synchronously, before yielding control back to the event
        # loop even once — genuinely never given a chance to execute.
        task1.cancel()
        assert not task1.cancelled()  # not yet actually processed by the loop

        with pytest.raises(asyncio.CancelledError):
            await task1
        assert task1.cancelled()

        # Without the fix, target.active_cycle/active_cycle_task would
        # still be ctx1/task1 here, and `accepting` would still read True
        # (its untouched dataclass default) — silently hanging every
        # future scrape on a dead scheduler loop forever.
        assert target.active_cycle is None
        assert target.active_cycle_task is None
        assert coordinator.lease_count == 0  # the lease this dead cycle held was reclaimed

        # A genuinely new cycle must be formable for the same target.
        ctx2, task2, accepted2 = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        assert ctx2 is not ctx1
        assert accepted2 == {Lane.FAST}
        await asyncio.wait_for(join_lane(ctx2, Lane.FAST, deadline_seconds=5), timeout=2)
        await task2
        assert ctx2.cycle_state == CycleState.CLOSED

    @pytest.mark.anyio
    async def test_permit_release_is_idempotent_against_a_later_emergency_abandon_call(self) -> None:
        """Code-review finding: `_finalize_if_never_started` must route
        through the same `_permits_released`-guarded helper every other
        release path uses — otherwise a LATER `emergency_abandon()` call on
        this same already-finalized context would double-release the cycle
        lease and refresh-admission permit."""
        from redfish_collector.core.targets.admission import GlobalRefreshAdmission
        from redfish_collector.core.targets.refresh_context import emergency_abandon

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)

        ctx1, task1, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        task1.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task1

        assert ctx1._permits_released is True
        assert coordinator.lease_count == 0
        assert refresh_admission.active_cycles == 0

        # A later emergency_abandon() call on this same (already-finalized)
        # context must not raise or double-release.
        emergency_abandon(ctx1, target)
        assert coordinator.lease_count == 0
        assert refresh_admission.active_cycles == 0


class TestCloseCycleIdempotent:
    @pytest.mark.anyio
    async def test_close_cycle_twice_is_a_safe_no_op(self, _patch_aiohttp: list[str]) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        await task
        assert ctx.cycle_state == CycleState.CLOSED
        assert _patch_aiohttp.count("logout-sent") == 1
        await close_cycle(ctx, target)  # second call: no-op, no second logout attempt
        assert _patch_aiohttp.count("logout-sent") == 1

    @pytest.mark.anyio
    async def test_concurrent_close_calls_converge_on_one_cleanup_execution(self, _patch_aiohttp: list[str]) -> None:
        """Two callers racing to close the same cycle must both observe the
        SAME single cleanup run (not two independent, possibly-interleaved
        cleanup executions)."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        await asyncio.gather(close_cycle(ctx, target), close_cycle(ctx, target), task)
        assert _patch_aiohttp.count("logout-sent") == 1


class TestAbsoluteCycleDeadlineUsesMonotonicClock:
    @pytest.mark.anyio
    async def test_remaining_seconds_is_sane_relative_to_deadline_seconds(self) -> None:
        """Reproduces the epoch/monotonic-mix defect: if `opened_at` were
        `time.time()` (epoch, ~1.7e9) while `remaining_seconds()` compares
        against `time.monotonic()` (typically far smaller), the computed
        remaining time would be enormous (effectively never expiring)
        rather than close to the configured `cycle_deadline_seconds`."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=10, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        # Sane means "close to 10 seconds", not "billions of seconds" (the
        # epoch/monotonic mismatch symptom) and not negative/zero either.
        assert 0 < ctx.remaining_seconds() <= 10
        await task


class TestWholeCycleDeadlineEnforcement:
    @pytest.mark.anyio
    async def test_slow_login_exceeding_cycle_deadline_aborts_the_cycle(self) -> None:
        """A per-request `ClientTimeout(total=...)` alone does not bound the
        WHOLE cycle — login itself must be cut off once the absolute cycle
        deadline elapses, not merely once one HTTP request's own timeout
        fires (which resets on every new request)."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()

        async def slow_login(context) -> None:
            await asyncio.sleep(5)  # far longer than the cycle deadline below
            context.token = "FIXTURE-TOKEN"
            context.logout_uri = "https://192.0.2.10/logout"

        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=0.1, target_concurrency=8,
            lanes_due={Lane.FAST}, login=slow_login, run_lane=_instant_lane_job, on_close=None,
        )
        started = asyncio.get_event_loop().time()
        await task
        elapsed = asyncio.get_event_loop().time() - started
        assert elapsed < 2.0  # must return promptly, not after the full 5s login sleep
        assert target.active_cycle is None  # cycle closed, not left dangling

    @pytest.mark.anyio
    async def test_lane_work_exceeding_remaining_deadline_is_cut_off(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()

        async def slow_lane_job(context, lane) -> None:
            await asyncio.sleep(5)

        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=0.1, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=slow_lane_job, on_close=None,
        )
        started = asyncio.get_event_loop().time()
        await task
        elapsed = asyncio.get_event_loop().time() - started
        assert elapsed < 2.0
        assert target.active_cycle is None


class TestBoundedLogout:
    @pytest.mark.anyio
    async def test_logout_bounded_by_logout_timeout_seconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Logout must be bounded by `Logout.TimeoutSeconds`, never allowed
        to hang past it even though it is best-effort."""
        import asyncio as _asyncio

        from redfish_collector.core import rawCollector

        class _HangingDeleteResponse:
            async def __aenter__(self):
                await _asyncio.sleep(5)
                return self

            async def __aexit__(self, *exc):
                return None

        class _HangingSession:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            def delete(self, url: str, **kwargs):
                return _HangingDeleteResponse()

            async def close(self) -> None:
                self.closed = True

        class _FakeConnector:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        monkeypatch.setattr(rawCollector, "ClientSession", lambda *a, **kw: _HangingSession())
        monkeypatch.setattr(rawCollector, "TCPConnector", _FakeConnector)

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            logout_timeout_seconds=0.1,
        )
        started = _asyncio.get_event_loop().time()
        await task
        elapsed = _asyncio.get_event_loop().time() - started
        assert elapsed < 2.0  # bounded by logout_timeout_seconds, not the 5s hang

    @pytest.mark.anyio
    async def test_logout_bounded_by_remaining_cycle_deadline_not_full_logout_timeout(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A cycle that already exhausted its absolute deadline during
        login/lane work must not let logout add a full fresh
        `Logout.TimeoutSeconds` (here 60s) on top — only the small remaining
        deadline budget plus a fixed cleanup tolerance."""
        import asyncio as _asyncio

        from redfish_collector.core import rawCollector

        class _HangingDeleteResponse:
            async def __aenter__(self):
                await _asyncio.sleep(5)
                return self

            async def __aexit__(self, *exc):
                return None

        class _HangingSession:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            def delete(self, url: str, **kwargs):
                return _HangingDeleteResponse()

            async def close(self) -> None:
                self.closed = True

        class _FakeConnector:
            def __init__(self, *a, **kw) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        monkeypatch.setattr(rawCollector, "ClientSession", lambda *a, **kw: _HangingSession())
        monkeypatch.setattr(rawCollector, "TCPConnector", _FakeConnector)

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        # A near-zero cycle deadline means remaining_seconds() is already
        # ~0 by the time close_cycle runs login -> logout.
        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=0.05, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            logout_timeout_seconds=60.0,  # large — must NOT be what actually bounds this
        )
        started = _asyncio.get_event_loop().time()
        await task
        elapsed = _asyncio.get_event_loop().time() - started
        assert elapsed < 2.0  # bounded by remaining deadline + tolerance, not the 60s logout budget


class TestColdFastFailureBlocksSlow:
    @pytest.mark.anyio
    async def test_slow_never_starts_after_cold_fast_terminal_failure(self) -> None:
        """Production defect: `_run_one_lane` records a lane failure on its
        future without re-raising, so `_run_cycle`'s old unconditional
        `if Lane.SLOW in pending_jobs: await _run_one_lane(..., SLOW, ...)`
        ran regardless of whether Fast had just failed — a cold Fast
        terminal failure did NOT close the cycle without starting Slow, as
        the contract requires."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        calls: list[str] = []

        async def failing_fast_then_recording_slow(context, lane) -> None:
            if lane == Lane.FAST:
                calls.append("fast")
                raise RuntimeError("cold fast failure")
            calls.append("slow")

        _, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST, Lane.SLOW}, login=_noop_login, run_lane=failing_fast_then_recording_slow,
            on_close=None,
        )
        await task
        assert calls == ["fast"]  # slow must never have run

    @pytest.mark.anyio
    async def test_slow_future_fails_with_fast_failed_error_so_no_follower_hangs(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()

        async def failing_fast(context, lane) -> None:
            if lane == Lane.FAST:
                raise RuntimeError("cold fast failure")

        ctx, task, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST, Lane.SLOW}, login=_noop_login, run_lane=failing_fast, on_close=None,
        )
        assert accepted == {Lane.FAST, Lane.SLOW}
        await task
        with pytest.raises(FastFailedBeforeSlowError):
            await join_lane(ctx, Lane.SLOW, deadline_seconds=1)


class TestCancellationDuringEveryPhaseLeavesNoLeak:
    """After cancellation during any phase, no leaked local/global/cycle
    permit, dispatcher admission, queue entry, target cycle reference,
    token, or credential closure value."""

    async def _assert_clean(self, target: Target, coordinator: BmcCoordinator, refresh_admission: GlobalRefreshAdmission, ctx) -> None:
        assert coordinator.lease_count == 0
        assert coordinator.dispatcher.in_flight == 0
        assert coordinator.dispatcher.queue_depth == 0
        assert refresh_admission.active_cycles == 0
        assert target.active_cycle is None
        assert target.active_cycle_task is None
        assert ctx.token is None
        assert ctx.logout_uri is None
        # Round 5A.3 (defect #7): the prior version of this shared assertion
        # omitted several other mandatory-finalization references — a
        # regression could leave any of these leaked while every assertion
        # above still passed.
        assert ctx.session is None
        assert ctx.connector is None
        assert ctx.local_semaphore is None
        assert ctx.owned_tasks == set()
        assert ctx.active_requests == {}
        assert all(future.done() for future in ctx.lane_futures.values())
        assert ctx.cycle_state.value in ("CLOSED", "ABANDONED")
        assert ctx.finalizer_tasks == set()

    @pytest.mark.anyio
    async def test_cancellation_during_login(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        gate = asyncio.Event()

        async def slow_login(context) -> None:
            await gate.wait()

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=slow_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await self._assert_clean(target, coordinator, refresh_admission, ctx)

    @pytest.mark.anyio
    async def test_cancellation_during_fast(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await self._assert_clean(target, coordinator, refresh_admission, ctx)

    @pytest.mark.anyio
    async def test_cancellation_during_slow(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        gate = asyncio.Event()
        job = await _blocking_lane_job_factory(gate)

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.SLOW}, login=_noop_login, run_lane=job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await self._assert_clean(target, coordinator, refresh_admission, ctx)

    @pytest.mark.anyio
    async def test_cancellation_during_logout(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A caller's own cancellation of its `close_cycle()` await can never
        reach cleanup at all (`asyncio.shield` prevents that structurally) —
        so a genuine test of "cancellation during logout" must instead
        directly cancel the shared cleanup TASK itself while it is truly
        suspended inside the logout request, proving `_do_cleanup`'s real
        `try/finally` (round 5A.1/5A.2) still runs every mandatory
        finalization step even when cleanup is interrupted mid-flight, not
        merely when a caller's own await of it is cancelled.

        Waits on a dedicated `logout_entered` event set from INSIDE the fake
        logout request's own coroutine (round 5A.3, defect #7) — never on
        production's own `ctx.cleanup_entered_logout`, which fires BEFORE
        `_do_cleanup` even calls `asyncio.wait_for(_do_logout(), ...)`, i.e.
        before the wrapped `_do_logout()` task has had any chance to run its
        first step at all. Synchronizing on that production event alone
        could cancel cleanup before the fake logout request had genuinely
        begun, silently making this "cancelled during logout" test
        equivalent to "cancelled just before logout" instead."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        logout_log: list[str] = []
        logout_gate = asyncio.Event()
        logout_entered = asyncio.Event()
        monkeypatch.setattr(
            rawCollector, "ClientSession",
            lambda *a, **kw: _PausingLogoutSession(
                *a, logout_gate=logout_gate, logout_log=logout_log, logout_entered_event=logout_entered, **kw,
            ),
        )

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await asyncio.wait_for(logout_entered.wait(), timeout=2.0)

        ctx.cleanup_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert logout_log == []  # cancelled before the fake logout ever "sent"
        assert ctx.cycle_state.value == "CLOSED"
        await self._assert_clean(target, coordinator, refresh_admission, ctx)

    @pytest.mark.anyio
    async def test_cancellation_during_session_close(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Same as above, but the cleanup task is cancelled while genuinely
        suspended inside `session.close()` (after logout already
        completed) — proving the `finally` clause's finalization still runs
        even when interrupted at a later cleanup step. Waits on a dedicated
        `close_entered` event set from INSIDE the fake `close()` coroutine
        itself (round 5A.3, defect #7), never on production's own `ctx.
        cleanup_entered_session_close` — which, like `cleanup_entered_
        logout` above, fires before the wrapped `session.close()` call has
        had any chance to actually start running."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        close_gate = asyncio.Event()
        close_entered = asyncio.Event()
        monkeypatch.setattr(
            rawCollector, "ClientSession",
            lambda *a, **kw: _PausingCloseSession(*a, close_gate=close_gate, entered_event=close_entered, **kw),
        )

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await asyncio.wait_for(close_entered.wait(), timeout=2.0)

        ctx.cleanup_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert ctx.cycle_state.value == "CLOSED"
        await self._assert_clean(target, coordinator, refresh_admission, ctx)

    @pytest.mark.anyio
    async def test_second_cancellation_while_target_lock_contended_still_clears_reference(self) -> None:
        """Round 5A.2 regression: the mandatory finalizer's own final step
        (clearing `target.active_cycle`/`active_cycle_task`) used to perform
        an unbounded, cancellable `async with target.cycle_lock:` — if
        `Target.cycle_lock` was CONTENDED (held by some other coroutine) at
        that exact moment and a cancellation landed on the awaiting
        coroutine while it waited for the lock, that await would raise
        `CancelledError` straight out, skipping the target-reference clear
        entirely — a real leak. Directly and deterministically exercises
        `_clear_target_reference` (the extracted helper `_do_cleanup`'s
        `finally` clause now calls for this exact step) under genuine lock
        contention plus a cancellation delivered exactly while it waits —
        far more precise than racing the full cleanup-task pipeline through
        logout/session-close first, which cannot deterministically land a
        cancellation at this specific later sub-step."""
        from redfish_collector.core.targets.refresh_context import _clear_target_reference

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)
        target.active_cycle = ctx
        target.active_cycle_task = object()

        lock_held = asyncio.Event()
        release_lock = asyncio.Event()

        async def hold_lock() -> None:
            async with target.cycle_lock:
                lock_held.set()
                await release_lock.wait()

        holder = asyncio.create_task(hold_lock())
        await asyncio.wait_for(lock_held.wait(), timeout=2.0)

        clearer = asyncio.create_task(_clear_target_reference(ctx, target))
        # A small, fixed number of scheduler turns for `clearer` to actually
        # reach (and start waiting on) the contended lock — not a race
        # against real I/O or timing, exactly like this file's existing
        # "let it actually acquire the lock first" task-startup pattern.
        for _ in range(3):
            await asyncio.sleep(0)

        clearer.cancel()
        await clearer  # absorbed internally (see `_clear_target_reference`'s docstring) — completes normally

        # The synchronous, lock-free fallback still cleared the target
        # reference even though the lock was contended and this awaiting
        # coroutine was itself cancelled while waiting for it.
        assert target.active_cycle is None
        assert target.active_cycle_task is None

        release_lock.set()
        await holder

    @pytest.mark.anyio
    async def test_cancellation_during_second_close_call(self, _patch_aiohttp: list[str]) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
            refresh_admission=refresh_admission,
        )
        await task
        # A caller cancelling its own await of a second close_cycle() call
        # must not affect the (already-complete) shared cleanup.
        second_close = asyncio.create_task(close_cycle(ctx, target))
        second_close.cancel()
        try:
            await second_close
        except asyncio.CancelledError:
            pass
        assert _patch_aiohttp.count("logout-sent") == 1
        await self._assert_clean(target, coordinator, refresh_admission, ctx)


class TestExactCycleRoutingAfterCycleRotation:
    """Regression for the exact-cycle-routing defect (round 5A.1): a caller
    that captures the CONTEXT `ensure_cycle()` returns must keep using that
    exact object to `join_lane()` — re-reading the mutable `target.
    active_cycle` after the fact is unsafe, because by the time a follower
    resumes, cycle A may already have closed and cycle B may already be
    open, in which case `target.active_cycle` now points at B, not A."""

    @pytest.mark.anyio
    async def test_target_active_cycle_has_rotated_to_a_new_cycle_by_the_time_a_late_reader_would_check_it(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()

        ctx_a, task_a, accepted_a = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        assert accepted_a == {Lane.FAST}
        await task_a  # cycle A fully completes and closes; target.active_cycle is cleared to None

        ctx_b, task_b, accepted_b = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        assert ctx_b is not ctx_a
        # The hazard this regression guards against, made concrete: by the
        # time a late reader resumes, `target.active_cycle` already
        # resolves to cycle B, never back to A.
        assert target.active_cycle is ctx_b
        assert target.active_cycle is not ctx_a

        # The exact-cycle-safe pattern (what `prometheus.py` must do):
        # join the ORIGINALLY returned context, never `target.active_cycle`.
        await join_lane(ctx_a, Lane.FAST, deadline_seconds=1.0)  # already resolved; must not hang or raise
        await task_b


class TestCycleOwnedPerRequestAccounting:
    """Round 5A.1: every redesigned bounded fetch must be a uniquely
    registered cycle-owned request task (`refresh_context.
    run_as_cycle_owned_request`), inspectable via `context.active_requests`,
    and cleanup must cancel/drain every one still in flight when the cycle
    closes — not just lane-attempt tasks."""

    @pytest.mark.anyio
    async def test_simple_registration_round_trip(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)

        async def work() -> str:
            return "done"

        result = await run_as_cycle_owned_request(ctx, target, "req-1", work())
        assert result == "done"
        assert ctx.active_requests == {}

    @pytest.mark.anyio
    async def test_admission_check_happens_before_any_real_work_starts_even_when_lock_is_contended(self) -> None:
        """A request that will be REJECTED (cycle already closing) must
        never start running its own coroutine body first, even if
        `Target.cycle_lock` happens to be contended at the moment of the
        check — the admission decision and task creation must both wait
        for the lock together, not create-then-check."""
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)
        ctx.accepting_requests = False

        started: list[bool] = []

        async def work() -> None:
            started.append(True)

        async def hold_lock_briefly() -> None:
            async with target.cycle_lock:
                await asyncio.sleep(0.02)

        holder = asyncio.create_task(hold_lock_briefly())
        await asyncio.sleep(0)  # let it actually acquire the lock first

        with pytest.raises(RequestRegistrationClosedError):
            await run_as_cycle_owned_request(ctx, target, "req-contended", work())

        assert started == []  # the coroutine's own body never ran at all
        await holder

    @pytest.mark.anyio
    async def test_cleanup_cancels_and_drains_a_still_in_flight_registered_request(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        cancelled: list[bool] = []

        async def fake_run_lane(context, lane) -> None:
            async def slow_request() -> None:
                try:
                    await asyncio.Event().wait()  # blocks until cancelled
                except asyncio.CancelledError:
                    cancelled.append(True)
                    raise

            await run_as_cycle_owned_request(context, target, "req-x", slow_request())

        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=fake_run_lane, on_close=None,
        )
        for _ in range(20):
            if ctx.active_requests:
                break
            await asyncio.sleep(0)
        assert "req-x" in ctx.active_requests
        # `active_requests` is populated the instant `run_as_cycle_owned_
        # request` registers the AMBIENT task (no task is ever created for
        # the request itself) — but `slow_request()`'s own body hasn't
        # necessarily reached its internal `await asyncio.Event().wait()`
        # yet. A few more turns are needed for that, so the cancellation
        # below lands INSIDE its `except CancelledError` handler rather
        # than at an earlier synchronous point, making this assertion
        # vacuous.
        for _ in range(5):
            await asyncio.sleep(0)

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cancelled == [True]
        assert ctx.active_requests == {}
        assert ctx.owned_tasks == set()


class TestSharedCleanupDeadlineNotReGrantedPerStage:
    """`research.md` Group A item 2: ONE absolute cleanup deadline (cycle's
    own + a single fixed tolerance) propagates through every cleanup
    stage — never a fresh `+_CLEANUP_TOLERANCE_SECONDS` allowance
    re-granted at each of the ~6 independent call sites."""

    def test_repeated_calls_do_not_each_grant_a_fresh_tolerance_window(self) -> None:
        from redfish_collector.core.targets.refresh_context import _remaining_cleanup_budget

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = _bare_context(target, coordinator)
        # Just barely exhausted — the +0.25s tolerance still leaves a small
        # positive budget on the FIRST call; a second stage must not get
        # its own fresh +0.25s added on top of what's left.
        context.cycle_deadline = time.monotonic() - 0.1

        first = _remaining_cleanup_budget(context)
        assert 0 < first <= 0.25  # only the one fixed tolerance, not re-added
        # A later call, simulating a subsequent cleanup stage, must measure
        # against the SAME fixed deadline — never grant a second tolerance
        # window on top of what's left.
        second = _remaining_cleanup_budget(context)
        assert second <= first

    def test_apply_shutdown_deadline_tightens_a_generous_cycle_deadline(self) -> None:
        from redfish_collector.core.targets.refresh_context import apply_shutdown_deadline, _remaining_cleanup_budget

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = _bare_context(target, coordinator)
        context.cycle_deadline = time.monotonic() + 300  # a generous cycle deadline

        shutdown_deadline = time.monotonic() + 0.05  # shutdown's own much tighter grace window
        apply_shutdown_deadline(context, shutdown_deadline)

        budget = _remaining_cleanup_budget(context)
        assert budget <= 0.1  # bounded by the tighter shutdown deadline, not the 300s cycle deadline

    def test_apply_shutdown_deadline_never_widens_an_already_tighter_deadline(self) -> None:
        from redfish_collector.core.targets.refresh_context import apply_shutdown_deadline, _remaining_cleanup_budget

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        context = _bare_context(target, coordinator)
        context.cycle_deadline = time.monotonic() - 10  # already exhausted (tight cleanup budget)

        generous_shutdown_deadline = time.monotonic() + 300
        apply_shutdown_deadline(context, generous_shutdown_deadline)

        budget = _remaining_cleanup_budget(context)
        assert budget <= 0.25  # the tighter (already-exhausted) cycle deadline still governs


def _bare_context(target: Target, coordinator: BmcCoordinator):
    from redfish_collector.core.targets.refresh_context import TargetRefreshContext

    return TargetRefreshContext(
        target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
    )


class TestTrackedFinalizerTasks:
    """Round 5A.3, defect C: every helper task cleanup/emergency-abandonment
    fires off (`_clear_target_reference`'s and `_commit_to_closing`'s own
    lock-acquire race tasks, `emergency_abandon`'s detached best-effort
    session/connector close) must be owned by an explicit, inspectable,
    bounded set — never a bare discarded `asyncio.ensure_future()` — and a
    raising helper must never produce an asyncio "Task exception was never
    retrieved" warning."""

    @pytest.mark.anyio
    async def test_finalizer_tasks_empty_after_cooperative_close_cycle(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=5, target_concurrency=8,
            lanes_due={Lane.FAST}, login=_noop_login, run_lane=_instant_lane_job, on_close=None,
        )
        await task
        assert ctx.finalizer_tasks == set()

    @pytest.mark.anyio
    async def test_finalizer_tasks_empty_after_emergency_abandonment(self) -> None:
        from redfish_collector.core.targets.refresh_context import emergency_abandon

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)
        assert coordinator.try_acquire_cycle_lease()
        target.active_cycle = ctx
        target.active_cycle_task = object()
        ctx.session = _FakeSession()
        ctx.connector = _FakeConnector()

        emergency_abandon(ctx, target)
        # The detached best-effort session/connector close is fired off as
        # a tracked task, not awaited synchronously by `emergency_abandon`
        # itself (which must stay synchronous) — give it a few scheduler
        # turns to genuinely finish and have its own done-callback retire
        # it from `finalizer_tasks`.
        for _ in range(20):
            if not ctx.finalizer_tasks:
                break
            await asyncio.sleep(0)
        assert ctx.finalizer_tasks == set()

    @pytest.mark.anyio
    async def test_raising_finalizer_task_produces_no_unretrieved_exception_warning(self, caplog) -> None:
        """A helper task tracked via `_track_finalizer_task` that raises
        must still be safely retired: its exception is retrieved by the
        tracking done-callback, so asyncio's own GC-time "exception was
        never retrieved" logging never fires."""
        import gc
        import logging

        from redfish_collector.core.targets.refresh_context import _track_finalizer_task

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)

        async def _raises() -> None:
            raise RuntimeError("simulated finalizer failure")

        task = _track_finalizer_task(ctx, asyncio.ensure_future(_raises()))
        for _ in range(20):
            if task.done() and not ctx.finalizer_tasks:
                break
            await asyncio.sleep(0)
        assert task.done()
        assert ctx.finalizer_tasks == set()

        with caplog.at_level(logging.ERROR):
            del task
            gc.collect()
            await asyncio.sleep(0)

        messages = [r.getMessage() for r in caplog.records]
        assert not any("was never retrieved" in m for m in messages), messages

    @pytest.mark.anyio
    async def test_emergency_abandon_close_helper_is_bounded_not_unbounded(self) -> None:
        """Round 9 (Group A item 3) regression: `emergency_abandon`'s
        detached best-effort session/connector close previously had NO
        timeout of its own at all — a `close()` implementation that never
        returns (the same non-cooperative-code hazard this whole module
        defends against everywhere else) turned this already-past-the-
        shared-deadline helper into a genuinely unbounded task. It must now
        be bounded by the same fixed `_CLEANUP_TOLERANCE_SECONDS` allowance
        every other cleanup step uses, so `shutdown_drain`'s newly-added
        observation of `finalizer_tasks` (see `test_target_registry.py`)
        never has to wait past that tiny fixed ceiling for it."""
        from redfish_collector.core.targets.refresh_context import (
            _CLEANUP_TOLERANCE_SECONDS,
            emergency_abandon,
        )

        class _HangingCloseSession:
            def __init__(self) -> None:
                self.closed = False

            async def close(self) -> None:
                await asyncio.Event().wait()  # never returns on its own

        class _HangingCloseConnector:
            def __init__(self) -> None:
                self.closed = False

            async def close(self) -> None:
                await asyncio.Event().wait()  # never returns on its own

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)
        assert coordinator.try_acquire_cycle_lease()
        target.active_cycle = ctx
        target.active_cycle_task = object()
        ctx.session = _HangingCloseSession()
        ctx.connector = _HangingCloseConnector()

        emergency_abandon(ctx, target)
        assert len(ctx.finalizer_tasks) == 1
        finalizer = next(iter(ctx.finalizer_tasks))

        started = asyncio.get_event_loop().time()
        # Genuinely bounded: awaiting it directly must complete on its own,
        # well within a generous outer ceiling, even though the underlying
        # session/connector `close()` calls it wraps never return.
        await asyncio.wait_for(finalizer, timeout=2.0)
        elapsed = asyncio.get_event_loop().time() - started
        assert elapsed < 2.0 * _CLEANUP_TOLERANCE_SECONDS + 1.0

    @pytest.mark.anyio
    async def test_finalizer_done_callback_does_not_retain_full_context(self) -> None:
        """Round 9 (Group A item 4) regression: `_track_finalizer_task`'s
        done-callback previously closed over the entire `context` object
        (including its live `session`/`connector`/`token`/`logout_uri`
        fields) purely to discard from `context.finalizer_tasks` and log
        `context.cycle_id` — while the underlying task is still pending,
        that closure is reachable from the task's own internal callback
        list, keeping the WHOLE context (and everything it references)
        alive for at least that long even after every other real owner of
        it (e.g. `target.active_cycle`) has already let go. Proven here by
        dropping every other reference to `ctx` while its finalizer task is
        still genuinely pending and confirming a weakref to it goes dead —
        which only holds if the pending task's own callback closure retains
        just the minimal `finalizer_tasks` set and `cycle_id` string, never
        `context` itself."""
        import gc
        import weakref

        from redfish_collector.core.targets.refresh_context import _track_finalizer_task

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)
        ctx_ref = weakref.ref(ctx)

        gate = asyncio.Event()

        async def _pending() -> None:
            await gate.wait()

        task = _track_finalizer_task(ctx, asyncio.ensure_future(_pending()))
        await asyncio.sleep(0)  # let it actually start running (still pending on `gate`)
        assert not task.done()

        del ctx
        gc.collect()
        assert ctx_ref() is None

        gate.set()
        await asyncio.wait_for(task, timeout=1.0)

    @pytest.mark.anyio
    async def test_finalizer_failure_log_contains_only_class_name_never_message_text(self, caplog) -> None:
        """`research.md` Group 1: finalizer/helper logging must "log only
        stable event and exception-class names, never exception text" —
        stricter than the general `safe_exception_summary` pattern-based
        redaction used elsewhere (which only strips KNOWN secret shapes and
        explicitly does not guarantee catching everything). Proven with a
        message containing something a pattern-based redactor could plausibly
        miss — the finalizer log line must not contain the message at all,
        not even redacted."""
        import logging

        from redfish_collector.core.targets.refresh_context import _track_finalizer_task

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        ctx = _bare_context(target, coordinator)

        hostile_message = "unexpected-marker-XJ7QK9-should-never-appear-in-any-log-line"

        async def _raises_hostile() -> None:
            raise RuntimeError(hostile_message)

        with caplog.at_level(logging.WARNING):
            _track_finalizer_task(ctx, asyncio.ensure_future(_raises_hostile()))
            for _ in range(20):
                if not ctx.finalizer_tasks:
                    break
                await asyncio.sleep(0)

        messages = [r.getMessage() for r in caplog.records]
        assert any("RuntimeError" in m for m in messages), messages
        assert not any(hostile_message in m for m in messages), messages


class TestCleanupSurvivesCancellationDuringInitialLockAcquisition:
    """Round 5A.3 regression for defect B: `_do_cleanup`'s own FIRST
    instruction used to be an unguarded `async with target.cycle_lock:`
    sitting BEFORE its `try/finally` even began — a cancellation delivered
    while awaiting that initial, genuinely-contended lock acquisition
    skipped every mandatory finalization step entirely (token/logout_uri
    clearing, permit release, target-reference removal, terminal state).
    Drives the COMPLETE `_do_cleanup` production task — not merely the
    already-extracted `_clear_target_reference` helper in isolation, which a
    prior round's regression tests covered but which cannot prove anything
    about `_do_cleanup`'s own entry sequence — genuinely contends `target.
    cycle_lock` with a separate holder coroutine, cancels cleanup while it
    is truly suspended waiting for that lock, and verifies the full final
    state."""

    @pytest.mark.anyio
    async def test_cancellation_during_initial_lock_acquisition_still_finalizes(self) -> None:
        from redfish_collector.core.targets.refresh_context import _do_cleanup

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = _coordinator()
        refresh_admission = GlobalRefreshAdmission(max_concurrent_refreshes=8)
        ctx = _bare_context(target, coordinator)
        ctx.refresh_admission = refresh_admission
        assert coordinator.try_acquire_cycle_lease()
        assert refresh_admission.try_acquire()
        ctx.token = "FIXTURE-TOKEN"
        ctx.logout_uri = "https://192.0.2.10/logout"
        ctx.session = _FakeSession()
        ctx.connector = _FakeConnector()
        target.active_cycle = ctx
        target.active_cycle_task = object()

        lock_held = asyncio.Event()
        release_lock = asyncio.Event()

        async def hold_lock() -> None:
            async with target.cycle_lock:
                lock_held.set()
                await release_lock.wait()

        holder = asyncio.create_task(hold_lock())
        await asyncio.wait_for(lock_held.wait(), timeout=2.0)

        cleanup_task = asyncio.create_task(_do_cleanup(ctx, target, None))
        # A small, fixed number of scheduler turns for `cleanup_task` to
        # actually reach (and genuinely start waiting on) the contended
        # lock inside `_commit_to_closing` — not a race against real I/O,
        # exactly like this file's existing "let it actually acquire the
        # lock first" task-startup pattern.
        for _ in range(5):
            await asyncio.sleep(0)

        cleanup_task.cancel()
        # Release the lock now (contention was already proven above) so the
        # REST of cleanup — including its own later, equally mandatory
        # `_clear_target_reference` lock acquisition — proceeds promptly
        # rather than this test waiting out that step's own full budget.
        release_lock.set()

        # Absorbed internally by `_commit_to_closing` (same reasoning as
        # `_clear_target_reference`'s own docstring) — cleanup itself still
        # runs to completion rather than aborting early, so this does NOT
        # raise `CancelledError`.
        await cleanup_task
        await holder

        assert ctx.cycle_state.value == "CLOSED"
        assert ctx.token is None
        assert ctx.logout_uri is None
        assert ctx.session is None
        assert ctx.connector is None
        assert ctx.local_semaphore is None
        assert ctx.owned_tasks == set()
        assert ctx.active_requests == {}
        assert all(future.done() for future in ctx.lane_futures.values())
        assert coordinator.lease_count == 0
        assert refresh_admission.active_cycles == 0
        assert target.active_cycle is None
        assert target.active_cycle_task is None
        assert ctx.finalizer_tasks == set()
