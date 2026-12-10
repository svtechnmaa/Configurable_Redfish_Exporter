"""Fast -> Slow dependency and failure handling inside one refresh cycle.

A failed Fast attempt may only let NEW Slow work start when a usable Fast
snapshot containing Common still exists and no shared dependency (login,
bootstrap discovery, schema selection, Redfish session) is known to have
failed in this cycle. Historical Fast success alone is never sufficient.
Slow work that never started is reported as `slow_collection_skipped`,
never as `slow_collection_failed`.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from types import SimpleNamespace

import pytest
from aiohttp import ClientResponseError
from prometheus_client import CollectorRegistry

from redfish_collector.core.config.profile import Auth, CacheTuning, DeploymentProfile, Tuning
from redfish_collector.core.lanes.fast import FastLaneError
from redfish_collector.core.schema.executor import ExecutorError
from redfish_collector.core.schema.pipeline import TargetSelectionError
from redfish_collector.core.schema.selection import SchemaSelectionError
from redfish_collector.core.security.redaction import RedactingFilter
from redfish_collector.core.targets import cycle_callbacks
from redfish_collector.core.targets.admission import GlobalRefreshAdmission
from redfish_collector.core.targets.dispatcher import BmcCoordinator
from redfish_collector.core.targets.login import LoginFailedError
from redfish_collector.core.targets.refresh_context import (
    FastFailedBeforeSlowError, Lane, SlowLaneDeadlineExceededError, ensure_cycle, join_lane,
)
from redfish_collector.core.targets.registry import TargetRegistry
from redfish_collector.core.targets.request_execution import RequestExecutionError
from redfish_collector.core.targets.target_state import FastLaneState, LaneState, SlowLaneState, Target
from redfish_collector.routers import prometheus as router

IP = "192.0.2.10"
COMMON = {"Common": [{"Id": "1", "HostName": "fixture-host"}]}
SLOW_DATA = {"Storage": [{"Id": "disk", "Value": 5}]}


# --------------------------------------------------------------------- helpers

def _coordinator() -> BmcCoordinator:
    return BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=2)


async def _login(context) -> None:
    context.token = "FIXTURE-TOKEN"


def _target(config: str = "profile1", *, fast_ttl: float = 30, slow_deadline: float = 90) -> Target:
    target = Target(key=(IP, config))
    target.fast = FastLaneState(deadline_seconds=15, ttl_seconds=fast_ttl)
    target.slow = SlowLaneState(deadline_seconds=slow_deadline, ttl_seconds=900)
    return target


def _warm(target: Target, *, common_age: float, slow_age: float | None = None) -> Target:
    """Publishes Fast (and optionally Slow) as of `age` seconds ago."""
    now = time.time()
    target.fast = target.fast.published(COMMON, now=now - common_age)
    if slow_age is not None:
        target.slow = target.slow.published(SLOW_DATA, now=now - slow_age)
    return target


async def _run(target: Target, job, *, lanes=frozenset({Lane.FAST, Lane.SLOW}), login=_login,
               coordinator=None, admission=None, deadline: float = 10):
    ctx, task, accepted = await ensure_cycle(
        target, coordinator=coordinator or _coordinator(), cycle_deadline_seconds=deadline, target_concurrency=4,
        lanes_due=set(lanes), login=login, run_lane=job, on_close=None, refresh_admission=admission,
    )
    assert accepted == set(lanes)
    await task
    return ctx


def _events(caplog, event: str) -> list[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == event]


def _skipped(caplog) -> list[tuple]:
    return [(r.profile, r.lane, r.reason) for r in _events(caplog, "slow_collection_skipped")]


def _retrieve(ctx) -> None:
    for future in ctx.lane_futures.values():
        if future.done() and not future.cancelled():
            future.exception()


def _profile(name: str = "profile1") -> DeploymentProfile:
    return DeploymentProfile(
        auth=Auth(username="fixture-user", password="fixture-pass-not-real"), metrics=[], name=name,
        tuning=Tuning(cache=CacheTuning(max_snapshot_bytes_per_lane=10_000_000)),
    )


class _Recorder:
    """A real `cycle_callbacks.make_run_lane` job with bootstrap and the lane
    collectors replaced by counting fakes (no network)."""

    def __init__(self, monkeypatch, *, bootstrap_error=None, fast_error=None, fast_gate=None):
        self.calls: list[str] = []
        self.slow_started = asyncio.Event()
        self.slow_release = asyncio.Event()
        self.slow_release.set()

        async def bootstrap(common, fetch):
            self.calls.append("bootstrap")
            if bootstrap_error is not None:
                raise bootstrap_error
            return {}, None, object()

        async def fast_lane(common, *, fetch, **kwargs):
            self.calls.append("fast")
            if fast_gate is not None:
                await fast_gate.wait()
            if fast_error is not None:
                raise fast_error
            return dict(COMMON)

        async def slow_lane(common, *, fetch, **kwargs):
            self.calls.append("slow")
            self.slow_started.set()
            await self.slow_release.wait()
            return dict(SLOW_DATA)

        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", bootstrap)
        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fast_lane)
        monkeypatch.setattr(cycle_callbacks, "run_slow_lane", slow_lane)

    def job(self, target: Target, registry: TargetRegistry | None = None):
        return cycle_callbacks.make_run_lane(_profile(target.key[1]), target, common_schema=object(),
                                             target_registry=registry)


def _fast_resource_failure() -> FastLaneError:
    try:
        raise ExecutorError("no strategy succeeded (last: Common GET 500)")
    except ExecutorError as inner:
        try:
            raise FastLaneError("ExecutorError: Common resource failed") from inner
        except FastLaneError as outer:
            return outer


def _session_failure() -> FastLaneError:
    response = ClientResponseError(request_info=None, history=(), status=401, message="Unauthorized")
    try:
        raise response
    except ClientResponseError as http:
        try:
            raise RequestExecutionError("ClientResponseError: 401") from http
        except RequestExecutionError as req:
            try:
                raise FastLaneError("RequestExecutionError: 401") from req
            except FastLaneError as outer:
                return outer


# ------------------------------------------------------------------- 1, 2, 3

class TestFastFailureGatesNewSlowWork:
    @pytest.mark.anyio
    async def test_1_cold_fast_failure_skips_slow(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.DEBUG)
        rec = _Recorder(monkeypatch, fast_error=_fast_resource_failure())
        target = _target()
        ctx = await _run(target, rec.job(target))
        assert rec.calls == ["bootstrap", "fast"]  # Slow issued no request at all
        assert isinstance(ctx.lane_futures[Lane.SLOW].exception(), FastFailedBeforeSlowError)
        with pytest.raises(FastFailedBeforeSlowError):  # a follower resolves, never hangs
            await join_lane(ctx, Lane.SLOW, deadline_seconds=1)
        assert _skipped(caplog) == [("profile1", "slow", "fast_snapshot_unavailable")]
        assert _events(caplog, "slow_collection_failed") == []
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_2_warm_target_with_expired_common_skips_slow(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_error=_fast_resource_failure())
        target = _warm(_target(fast_ttl=30), common_age=45, slow_age=700)  # Common expired, Slow still valid
        assert target.fast.last_success_at is not None and not target.fast.is_usable()
        slow_before = target.slow
        ctx = await _run(target, rec.job(target))
        assert "slow" not in rec.calls
        assert _skipped(caplog) == [("profile1", "slow", "fast_snapshot_unavailable")]
        assert target.slow is slow_before  # generation, last_success_at, snapshot untouched
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_3_warm_target_with_usable_common_runs_slow(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_error=_fast_resource_failure())
        target = _warm(_target(fast_ttl=30), common_age=5)
        fast_before = target.fast
        registry = TargetRegistry(max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10,
                                  max_concurrent_refreshes=10, max_in_flight_candidate_bytes=10_000_000,
                                  max_total_snapshot_bytes=10_000_000)
        ctx = await _run(target, rec.job(target, registry))
        assert rec.calls == ["bootstrap", "fast", "slow"]  # bootstrap shared, not repeated
        assert ctx.lane_futures[Lane.SLOW].exception() is None
        assert target.slow.snapshot == SLOW_DATA
        # Common stays served until its own TTL; the failure did not refresh it.
        assert target.fast.snapshot == fast_before.snapshot
        assert target.fast.last_success_at == fast_before.last_success_at and target.fast.is_usable()
        # Global budgets still enforced/accounted through the shared registry.
        assert registry.in_flight_candidate_bytes_used == 0
        assert registry.total_snapshot_bytes_used == target.slow.serialized_size
        assert _skipped(caplog) == [] and _events(caplog, "slow_collection_failed") == []
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_usable_snapshot_without_common_does_not_count(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_error=_fast_resource_failure())
        target = _target()
        target.fast = target.fast.published({"Common": []})
        assert target.fast.is_usable()
        ctx = await _run(target, rec.job(target))
        assert "slow" not in rec.calls
        assert _skipped(caplog) == [("profile1", "slow", "fast_snapshot_unavailable")]
        _retrieve(ctx)


# ----------------------------------------------------------------------- 4, 5

class TestSharedDependencyFailures:
    @pytest.mark.anyio
    @pytest.mark.parametrize("cause, reason", [
        (ExecutorError("Bootstrap.System: no System resource found"), "bootstrap_failed"),
        (SchemaSelectionError("no model rule matched"), "schema_selection_failed"),
    ])
    async def test_4_bootstrap_failure_skips_slow_without_rediscovery(self, monkeypatch, caplog, cause, reason) -> None:
        caplog.set_level(logging.WARNING)
        try:
            raise TargetSelectionError("bootstrap failed") from cause
        except TargetSelectionError as exc:
            error = exc
        rec = _Recorder(monkeypatch, bootstrap_error=error)
        # Even with usable Common, a failed shared bootstrap blocks new Slow work.
        target = _warm(_target(), common_age=5)
        ctx = await _run(target, rec.job(target))
        assert rec.calls == ["bootstrap"]  # discovery attempted exactly once
        assert _skipped(caplog) == [("profile1", "slow", reason)]
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_4_slow_never_repeats_a_failed_bootstrap_in_the_same_cycle(self, monkeypatch) -> None:
        """Slow-only cycle with a later-attached Fast: whichever lane fails
        bootstrap first, the other must not run discovery again."""
        try:
            raise TargetSelectionError("bootstrap failed") from ExecutorError("Service Root unreachable")
        except TargetSelectionError as exc:
            error = exc
        rec = _Recorder(monkeypatch, bootstrap_error=error)
        target = _warm(_target(), common_age=5)
        ctx = await _run(target, rec.job(target), lanes={Lane.SLOW})
        assert rec.calls == ["bootstrap"]
        ensure_slow = rec.job(target)
        ctx.selected_schema = None
        with pytest.raises(Exception):
            await ensure_slow(ctx, Lane.SLOW)
        assert rec.calls == ["bootstrap"]  # Slow refused to rediscover
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_5_login_failure_skips_slow_and_releases_permits(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch)
        target = _warm(_target(), common_age=5)
        coordinator, admission = _coordinator(), GlobalRefreshAdmission(max_concurrent_refreshes=1)

        async def failing_login(context) -> None:
            raise LoginFailedError("login rejected: password=fixture-pass-not-real")

        ctx = await _run(target, rec.job(target), lanes={Lane.SLOW}, login=failing_login,
                         coordinator=coordinator, admission=admission)
        assert rec.calls == []  # no crawl with an invalid session
        assert isinstance(ctx.lane_futures[Lane.SLOW].exception(), LoginFailedError)
        assert _skipped(caplog) == [("profile1", "slow", "shared_session_unavailable")]
        assert _events(caplog, "slow_collection_failed") == []
        assert coordinator.lease_count == 0 and admission.active_cycles == 0
        assert target.active_cycle is None and ctx.token is None
        assert "fixture-pass-not-real" not in "\n".join(r.getMessage() for r in caplog.records)
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_5_confirmed_session_rejection_skips_slow_even_with_usable_common(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_error=_session_failure())
        target = _warm(_target(), common_age=5)
        ctx = await _run(target, rec.job(target))
        assert "slow" not in rec.calls
        assert _skipped(caplog) == [("profile1", "slow", "shared_session_unavailable")]
        _retrieve(ctx)


# ------------------------------------------------------------------ 6, 7, 8

class TestSchedulingThatMustNotChange:
    @pytest.mark.anyio
    async def test_6_slow_only_refresh_does_not_force_fast(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch)
        target = _warm(_target(), common_age=5)
        fast_before = target.fast
        ctx = await _run(target, rec.job(target), lanes={Lane.SLOW})
        assert rec.calls == ["bootstrap", "slow"]
        assert target.fast is fast_before and target.slow.snapshot == SLOW_DATA
        assert _skipped(caplog) == []

    @pytest.mark.anyio
    async def test_7_scrape_wait_timeout_is_not_a_fast_failure(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        gate = asyncio.Event()
        rec = _Recorder(monkeypatch, fast_gate=gate)
        target = _target()
        ctx, task, _ = await ensure_cycle(
            target, coordinator=_coordinator(), cycle_deadline_seconds=10, target_concurrency=4,
            lanes_due={Lane.FAST, Lane.SLOW}, login=_login, run_lane=rec.job(target), on_close=None,
        )
        with pytest.raises(asyncio.TimeoutError):
            await join_lane(ctx, Lane.FAST, deadline_seconds=0.01)  # the scrape gives up waiting
        assert not ctx.lane_futures[Lane.FAST].done()
        gate.set()  # Fast completes later
        await task
        assert target.fast.snapshot == COMMON
        assert rec.calls == ["bootstrap", "fast", "slow"]
        assert target.slow.snapshot == SLOW_DATA and _skipped(caplog) == []

    @pytest.mark.anyio
    async def test_8_running_slow_survives_a_later_fast_failure(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_error=_fast_resource_failure())
        rec.slow_release.clear()
        target = _warm(_target(), common_age=5, slow_age=700)
        fast_before = target.fast
        job = rec.job(target)
        coordinator = _coordinator()
        ctx, task, _ = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=10, target_concurrency=4,
            lanes_due={Lane.SLOW}, login=_login, run_lane=job, on_close=None,
        )
        await rec.slow_started.wait()
        _, _, accepted = await ensure_cycle(
            target, coordinator=coordinator, cycle_deadline_seconds=10, target_concurrency=4,
            lanes_due={Lane.FAST}, login=_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.FAST}
        with pytest.raises(FastLaneError):
            await join_lane(ctx, Lane.FAST, deadline_seconds=2)
        rec.slow_release.set()
        await task
        assert ctx.lane_futures[Lane.SLOW].exception() is None
        assert target.slow.snapshot == SLOW_DATA and target.slow.generation == 2
        assert target.fast.snapshot == fast_before.snapshot  # failure did not wipe Common
        assert _skipped(caplog) == []


# ------------------------------------------------------------------------- 9

class TestSnapshotRecovery:
    def test_9_valid_slow_snapshot_reappears_when_fast_recovers(self) -> None:
        t0 = 1_000_000.0
        fast = FastLaneState(ttl_seconds=30).published(COMMON, now=t0)
        slow = SlowLaneState(ttl_seconds=900).published(SLOW_DATA, now=t0)
        target = Target(key=(IP, "profile1"), fast=fast, slow=slow)

        target.fast = target.fast.failed("FastLaneError", now=t0 + 40)  # Fast down, Common expired
        assert "Common" not in target.canonical_snapshot(now=t0 + 40)
        assert target.slow is slow

        target.fast = target.fast.published(COMMON, now=t0 + 60)  # Fast recovers
        merged = target.canonical_snapshot(now=t0 + 60)
        assert merged["Common"] == COMMON["Common"] and merged["Storage"] == SLOW_DATA["Storage"]
        assert target.slow is slow and target.slow.last_success_at == t0  # freshness not extended
        assert "Storage" not in target.canonical_snapshot(now=t0 + 901)  # still expires on schedule


# ------------------------------------------------------------------------ 10

class TestPerProfileDecisions:
    @pytest.mark.anyio
    @pytest.mark.parametrize("order", [("profile1", "profile2"), ("profile2", "profile1")])
    async def test_10_each_target_uses_its_own_fast_ttl(self, monkeypatch, caplog, order) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_error=_fast_resource_failure())
        ttl = {"profile1": 30, "profile2": 60}
        coordinator = _coordinator()  # same BMC: one shared coordinator
        for config in order:
            target = _warm(_target(config, fast_ttl=ttl[config]), common_age=45)
            ctx = await _run(target, rec.job(target), coordinator=coordinator)
            _retrieve(ctx)
        # 45s-old Common: expired for profile1 (30s), still usable for profile2 (60s).
        assert _skipped(caplog) == [("profile1", "slow", "fast_snapshot_unavailable")]
        assert rec.calls.count("slow") == 1
        assert coordinator.lease_count == 0


# -------------------------------------------------------------------- 11, 12

class TestDeadlineCancellationAndDiagnostics:
    @pytest.mark.anyio
    async def test_11_slow_deadline_is_a_failure_not_a_skip(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch)
        rec.slow_release.clear()  # Slow never finishes on its own
        target = _warm(_target(slow_deadline=0.1), common_age=5)
        ctx = await _run(target, rec.job(target), lanes={Lane.SLOW})
        assert isinstance(ctx.lane_futures[Lane.SLOW].exception(), SlowLaneDeadlineExceededError)
        assert [r.error_type for r in _events(caplog, "slow_collection_failed")] == ["SlowLaneDeadlineExceededError"]
        assert _skipped(caplog) == []

    @pytest.mark.anyio
    async def test_11_cycle_deadline_before_slow_starts_is_a_skip(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch, fast_gate=asyncio.Event())  # Fast never finishes
        target = _target()
        ctx = await _run(target, rec.job(target), deadline=0.3)
        assert "slow" not in rec.calls
        assert _skipped(caplog) == [("profile1", "slow", "cycle_deadline_exceeded")]
        assert _events(caplog, "slow_collection_failed") == []
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_12_skip_logged_once_valid_json_after_redacting_filter(self, monkeypatch, caplog) -> None:
        caplog.set_level(logging.WARNING)
        rec = _Recorder(monkeypatch)
        target = _warm(_target("profile2"), common_age=5)

        async def failing_login(context) -> None:
            raise LoginFailedError("POST https://fixture-user:fixture-pass-not-real@192.0.2.10/x#tok?a=b")

        ctx = await _run(target, rec.job(target), lanes={Lane.SLOW}, login=failing_login)
        records = _events(caplog, "slow_collection_skipped")
        assert len(records) == 1
        record = records[0]
        assert (record.target, record.profile, record.lane, record.cycle_id) == (IP, "profile2", "slow", ctx.cycle_id)
        RedactingFilter().filter(record)
        message = record.getMessage()
        payload = json.loads(message[message.index("{"):])
        assert payload["event"] == "slow_collection_skipped" and payload["reason"] == "shared_session_unavailable"
        assert "fixture-pass-not-real" not in message
        _retrieve(ctx)

    @pytest.mark.anyio
    async def test_12_component_diagnostic_says_skipped_not_failed(self, caplog) -> None:
        caplog.set_level(logging.DEBUG)
        target = _warm(Target(key=(IP, "profile1"), component_lanes={"Storage": "slow"}), common_age=1)
        future = asyncio.get_running_loop().create_future()
        future.set_exception(FastFailedBeforeSlowError())
        target.active_cycle = SimpleNamespace(
            cycle_id="c1", lane_futures={Lane.SLOW: future}, accepted_lanes={Lane.SLOW},
            emission_log_keys=set(), slow_skip_reason="shared_session_unavailable",
        )
        metrics = [dict(Name="test_value", Description="t", Type="Gauge", Label=["Id"],
                        Datapoint="Storage", Result="Value")]
        router._emit_metrics(CollectorRegistry(), {}, target.canonical_snapshot(), IP, metrics,
                             target=target, cycle_context=target.active_cycle)
        router._emit_metrics(CollectorRegistry(), {}, target.canonical_snapshot(), IP, metrics,
                             target=target, cycle_context=target.active_cycle)
        reasons = [r.reason for r in _events(caplog, "metric_component_unavailable")]
        assert reasons == ["collection_skipped"]
