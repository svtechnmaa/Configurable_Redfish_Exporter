"""T030: BmcCoordinator + PriorityRequestDispatcher tests (research.md §4)."""

from __future__ import annotations

import asyncio

import pytest

from redfish_collector.core.targets.dispatcher import (
    BmcCoordinator,
    CycleLeaseDeniedError,
    DispatcherQueueFullError,
    PriorityRequestDispatcher,
)


def _dispatcher(capacity: int, *, max_queued: int = 64, fast_batch_limit: int = 4) -> PriorityRequestDispatcher:
    return PriorityRequestDispatcher(capacity=capacity, max_queued_per_lane=max_queued, fast_batch_limit=fast_batch_limit)


class TestBoundedJointConcurrency:
    @pytest.mark.anyio
    async def test_in_flight_never_exceeds_capacity(self) -> None:
        d = _dispatcher(capacity=2)
        events: list[str] = []

        async def worker(priority: str, name: str) -> None:
            async with d.lease(priority, f"cycle-{name}", name):
                events.append(f"start-{name}")
                assert d.in_flight <= d.capacity
                await asyncio.sleep(0.01)
                events.append(f"end-{name}")

        await asyncio.gather(*[worker("fast", f"f{i}") for i in range(3)], *[worker("slow", f"s{i}") for i in range(3)])
        assert d.in_flight == 0
        assert d.queue_depth == 0


class TestFastImmediateAdmission:
    @pytest.mark.anyio
    async def test_fast_admitted_immediately_when_capacity_available(self) -> None:
        d = _dispatcher(capacity=4)
        await d.acquire("fast", "cycle-1", "r1")
        assert d.in_flight == 1
        d.release("cycle-1", "r1")


class TestFastBatchLimitAntiStarvation:
    @pytest.mark.anyio
    async def test_slow_forced_after_fast_batch_limit_consecutive_admissions(self) -> None:
        d = _dispatcher(capacity=1, fast_batch_limit=2)
        # Saturate the single slot with one long-running Slow request.
        await d.acquire("slow", "cycle-slow", "s0")

        order: list[str] = []

        async def enqueue(priority: str, name: str) -> None:
            await d.acquire(priority, f"cycle-{name}", name)
            order.append(name)
            d.release(f"cycle-{name}", name)

        # Queue: 2 Fast waiters then 1 Slow waiter, all behind the in-flight Slow.
        tasks = [asyncio.create_task(enqueue("fast", "f1")), asyncio.create_task(enqueue("fast", "f2"))]
        slow_task = asyncio.create_task(enqueue("slow", "s1"))
        await asyncio.sleep(0)  # let them all enqueue

        d.release("cycle-slow", "s0")  # admits f1 (consecutive=1)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        # After f1 finishes and releases, admits f2 (consecutive=2, hits fast_batch_limit)
        await asyncio.gather(*tasks)
        await slow_task
        assert order == ["f1", "f2", "s1"]

    @pytest.mark.anyio
    async def test_no_slow_waiting_fast_keeps_going(self) -> None:
        """Rule 3: fast admitted anyway when nothing else is waiting, even
        past FastBatchLimit — the limit only matters when Slow is actually
        queued and would otherwise starve."""
        d = _dispatcher(capacity=1, fast_batch_limit=1)
        await d.acquire("fast", "c0", "r0")
        order: list[str] = []

        async def enqueue(name: str) -> None:
            await d.acquire("fast", f"c-{name}", name)
            order.append(name)
            d.release(f"c-{name}", name)

        tasks = [asyncio.create_task(enqueue(f"f{i}")) for i in range(3)]
        await asyncio.sleep(0)
        d.release("c0", "r0")
        await asyncio.gather(*tasks)
        assert order == ["f0", "f1", "f2"]


class TestTargetConcurrencyOne:
    @pytest.mark.anyio
    async def test_capacity_one_fast_waits_exactly_one_slow_duration(self) -> None:
        d = _dispatcher(capacity=1, fast_batch_limit=4)
        await d.acquire("slow", "c-slow", "s0")

        fast_admitted = asyncio.Event()

        async def fast_worker() -> None:
            await d.acquire("fast", "c-fast", "f0")
            fast_admitted.set()
            d.release("c-fast", "f0")

        task = asyncio.create_task(fast_worker())
        await asyncio.sleep(0)
        assert not fast_admitted.is_set()  # still queued behind the in-flight Slow
        d.release("c-slow", "s0")
        await task
        assert fast_admitted.is_set()


class TestReservedFastSlot:
    """Code-review fix: `fast_batch_limit` only ever decided who won a slot
    that had ALREADY freed up — it did nothing while Slow was busy
    saturating every slot of this target's own concurrency budget, so a
    newly-due Fast request still had to queue and wait for an in-flight
    Slow request to finish before being admitted at all. One slot of
    `capacity` (`PriorityRequestDispatcher.RESERVED_FAST_SLOTS`) is now
    never given to Slow, so Fast is always admitted immediately as long as
    `capacity >= 2`."""

    @pytest.mark.anyio
    async def test_fast_admitted_immediately_even_with_slow_saturating_the_rest(self) -> None:
        d = _dispatcher(capacity=4)
        for i in range(3):
            await d.acquire("slow", f"cycle-slow-{i}", f"s{i}")
        assert d.in_flight == 3
        assert d.slow_in_flight == 3

        # A 4th Slow request must queue — Slow's own ceiling is capacity-1.
        fourth_slow = asyncio.create_task(d.acquire("slow", "cycle-slow-3", "s3"))
        await asyncio.sleep(0)
        assert d.queue_depth == 1
        assert d.in_flight == 3  # the reserved slot stays idle, not given to Slow

        # A Fast request arriving NOW must still be admitted instantly,
        # using the reserved slot, never queueing behind Slow.
        await d.acquire("fast", "cycle-fast", "f0")
        assert d.in_flight == 4
        assert ("cycle-fast", "f0") in d._admitted

        d.release("cycle-fast", "f0")
        for i in range(3):
            d.release(f"cycle-slow-{i}", f"s{i}")
        await fourth_slow
        d.release("cycle-slow-3", "s3")
        assert d.in_flight == 0

    def test_slow_capacity_degrades_to_no_reservation_when_capacity_is_one(self) -> None:
        """Slow must never be starved entirely just to satisfy a
        reservation `capacity` has no room for."""
        d = _dispatcher(capacity=1)
        assert d._slow_capacity == 1

    def test_slow_capacity_reserves_exactly_one_slot_otherwise(self) -> None:
        d = _dispatcher(capacity=8)
        assert d._slow_capacity == 7


class TestQueueInvariants:
    @pytest.mark.anyio
    async def test_queue_full_fails_immediately_not_retried_by_caller(self) -> None:
        d = _dispatcher(capacity=1, max_queued=1)
        await d.acquire("slow", "c0", "r0")  # occupies the only slot
        queued_task = asyncio.create_task(d.acquire("fast", "c1", "r1"))
        await asyncio.sleep(0)  # let it enqueue (fills the fast queue, bound=1) without admitting
        assert d.queue_depth == 1
        with pytest.raises(DispatcherQueueFullError):
            await d.acquire("fast", "c2", "r2")  # queue already at bound -> fails immediately, no blocking
        d.release("c0", "r0")  # admits the queued c1 request
        await queued_task
        d.release("c1", "r1")


class TestCycleScopedCancellation:
    @pytest.mark.anyio
    async def test_cancel_cycle_removes_only_its_own_queued_waiters(self) -> None:
        d = _dispatcher(capacity=1)
        await d.acquire("slow", "c-occupant", "r0")  # saturate

        task_a = asyncio.create_task(d.acquire("fast", "cycle-A", "a1"))
        task_b = asyncio.create_task(d.acquire("fast", "cycle-B", "b1"))
        await asyncio.sleep(0)
        assert d.queue_depth == 2

        d.cancel_cycle("cycle-A")
        assert d.queue_depth == 1
        with pytest.raises(asyncio.CancelledError):
            await task_a

        d.release("c-occupant", "r0")  # admits cycle-B's waiter
        await task_b
        assert d.queue_depth == 0

    @pytest.mark.anyio
    async def test_same_ip_different_config_cycles_share_one_dispatcher(self) -> None:
        """Same-IP requests for two different `config`s share one aggregate
        capacity — this is the whole point of BmcCoordinator."""
        coordinator = BmcCoordinator(capacity=1, max_queued_per_lane=8, fast_batch_limit=4, max_concurrent_cycles=8)
        await coordinator.dispatcher.acquire("fast", "cycle-config-A", "r0")
        assert coordinator.dispatcher.in_flight == 1
        task = asyncio.create_task(coordinator.dispatcher.acquire("fast", "cycle-config-B", "r1"))
        await asyncio.sleep(0)
        assert coordinator.dispatcher.queue_depth == 1  # config B's request queued behind config A's
        coordinator.dispatcher.release("cycle-config-A", "r0")
        await task
        coordinator.dispatcher.release("cycle-config-B", "r1")


class TestCycleLeaseCeiling:
    def test_lease_denied_once_ceiling_reached(self) -> None:
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=8, fast_batch_limit=4, max_concurrent_cycles=2)
        assert coordinator.try_acquire_cycle_lease() is True
        assert coordinator.try_acquire_cycle_lease() is True
        assert coordinator.try_acquire_cycle_lease() is False  # ceiling reached, non-blocking

    def test_lease_released_frees_a_slot(self) -> None:
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=8, fast_batch_limit=4, max_concurrent_cycles=1)
        assert coordinator.try_acquire_cycle_lease() is True
        assert coordinator.try_acquire_cycle_lease() is False
        coordinator.release_cycle_lease()
        assert coordinator.try_acquire_cycle_lease() is True

    def test_is_idle_true_only_when_fully_quiescent(self) -> None:
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=8, fast_batch_limit=4, max_concurrent_cycles=2)
        assert coordinator.is_idle() is True
        coordinator.try_acquire_cycle_lease()
        assert coordinator.is_idle() is False
        coordinator.release_cycle_lease()
        assert coordinator.is_idle() is True


class TestReleaseCorrectness:
    """The production defect: `release(cycle_id, request_id)` used to
    ignore both arguments and unconditionally decrement `in_flight` —
    a wrong, duplicate, or cross-cycle release call would silently free a
    capacity slot no request actually held, letting more concurrent
    requests through than `TargetConcurrency` configures."""

    @pytest.mark.anyio
    async def test_duplicate_release_of_same_lease_does_not_double_free_capacity(self) -> None:
        d = _dispatcher(capacity=1)
        await d.acquire("fast", "cycle-1", "r0")
        assert d.in_flight == 1
        d.release("cycle-1", "r0")
        assert d.in_flight == 0
        d.release("cycle-1", "r0")  # duplicate — must be a no-op
        assert d.in_flight == 0

    @pytest.mark.anyio
    async def test_release_of_never_admitted_lease_is_a_no_op(self) -> None:
        d = _dispatcher(capacity=1)
        await d.acquire("fast", "cycle-1", "r0")
        assert d.in_flight == 1
        d.release("cycle-999", "r999")  # never admitted — must not affect capacity
        assert d.in_flight == 1

    @pytest.mark.anyio
    async def test_release_only_affects_the_matching_admitted_pair(self) -> None:
        d = _dispatcher(capacity=2)
        await d.acquire("fast", "cycle-A", "rA")
        await d.acquire("fast", "cycle-B", "rB")
        assert d.in_flight == 2
        d.release("cycle-A", "rA")
        assert d.in_flight == 1
        d.release("cycle-A", "rA")  # already released — no-op, cycle-B's lease untouched
        assert d.in_flight == 1
        d.release("cycle-B", "rB")
        assert d.in_flight == 0

    @pytest.mark.anyio
    async def test_cancellation_after_admission_but_before_aenter_returns_still_releases(self) -> None:
        """A waiter selected by `_admit_next` (moved into `_admitted`,
        future resolved) can still receive a `CancelledError` if the
        awaiting task is cancelled in the same event-loop tick, before the
        caller's `await future` actually returns control. The capacity slot
        that waiter was just granted must not be leaked."""
        d = _dispatcher(capacity=1)
        await d.acquire("fast", "holder", "r0")  # fills capacity

        task = asyncio.create_task(d.acquire("fast", "cycle-1", "r1"))
        await asyncio.sleep(0)  # task now queued
        d.release("holder", "r0")  # admits cycle-1's waiter (future resolved)
        task.cancel()  # cancel lands before the task resumes past `await future`
        with pytest.raises(asyncio.CancelledError):
            await task
        # The just-granted slot must have been released, not leaked.
        assert d.in_flight == 0
        assert ("cycle-1", "r1") not in d._admitted
