"""Per-profile Fast/Slow lane timing isolation inside ONE shared TargetRegistry.

Targets are keyed `(canonical, config)`; each must carry its own profile's
Fast/Slow TTL/deadline — never the first-loaded profile's — while every
global budget and the per-BMC coordinator stay shared.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import pytest
import yaml

from redfish_collector.core.config.profile import validate_profiles_directory
from redfish_collector.core.targets.registry import RegistryFull, TargetRegistry
from redfish_collector.core.targets.refresh_context import (
    FastFailedBeforeSlowError, Lane, SlowLaneDeadlineExceededError, TargetRefreshContext,
    _fail_all_outstanding_lanes, _fail_lane_future, _new_lane_future, _run_one_lane, ensure_cycle, join_lane,
)
from redfish_collector.core.targets.dispatcher import BmcCoordinator
from redfish_collector.core.targets.target_state import FastLaneState, SlowLaneState, Target

SAMPLE = Path(__file__).parents[2] / "src" / "redfish_collector" / "core" / "templates" / "configs" / "sample.yml"
IP = "192.0.2.10"

TIMING_1 = {"Fast": {"TTLSeconds": 30, "DeadlineSeconds": 15},
            "Slow": {"RefreshIntervalSeconds": 600, "TTLSeconds": 900, "DeadlineSeconds": 90},
            "Cycle": {"MaxDurationSeconds": 180}}
TIMING_2 = {"Fast": {"TTLSeconds": 60, "DeadlineSeconds": 30},
            "Slow": {"RefreshIntervalSeconds": 600, "TTLSeconds": 1200, "DeadlineSeconds": 180},
            "Cycle": {"MaxDurationSeconds": 300}}


def write_profiles(directory: Path, timings: dict[str, dict]) -> None:
    """Writes one synthetic profile per name, derived from the shipped
    sample (so every process-wide key matches) with only lane/cycle timing
    and synthetic credentials overridden."""
    base = yaml.safe_load(SAMPLE.read_text(encoding="utf-8"))
    for name, timing in timings.items():
        raw = yaml.safe_load(yaml.safe_dump(base))
        raw["Auth"] = {"Username": f"fixture-user-{name}", "Password": f"fixture-pass-{name}"}
        for section, values in timing.items():
            raw["Tuning"].setdefault(section, {}).update(values)
        (directory / f"{name}.yml").write_text(yaml.safe_dump(raw), encoding="utf-8")


def lane_timing(profile) -> dict[str, float]:
    """Exactly the kwargs the metrics router passes to `get_or_create`."""
    t = profile.tuning
    return dict(fast_ttl_seconds=t.fast.ttl_seconds, fast_deadline_seconds=t.fast.deadline_seconds,
                slow_ttl_seconds=t.slow.ttl_seconds, slow_deadline_seconds=t.slow.deadline_seconds)


def observed(target) -> tuple:
    return (target.fast.ttl_seconds, target.fast.deadline_seconds, target.slow.ttl_seconds, target.slow.deadline_seconds)


def _registry(**overrides) -> TargetRegistry:
    kwargs = dict(max_targets=10, idle_ttl_seconds=3600, max_parallel_targets=50, max_concurrent_refreshes=16)
    kwargs.update(overrides)
    return TargetRegistry(**kwargs)


@pytest.fixture
def profiles(tmp_path):
    write_profiles(tmp_path, {"profile1": TIMING_1, "profile2": TIMING_2})
    return validate_profiles_directory(tmp_path)


class TestPerProfileTargetTiming:
    @pytest.mark.anyio
    async def test_a_each_target_gets_its_own_profile_timing(self, profiles) -> None:
        assert list(profiles) == ["profile1", "profile2"]  # profile1 loads first
        registry = _registry()
        t1 = await registry.get_or_create(("192.0.2.1", "profile1"), **lane_timing(profiles["profile1"]))
        t2 = await registry.get_or_create(("192.0.2.2", "profile2"), **lane_timing(profiles["profile2"]))
        assert observed(t1) == (30, 15, 900, 90)
        assert observed(t2) == (60, 30, 1200, 180)

    @pytest.mark.anyio
    async def test_b_timing_independent_of_load_and_creation_order(self, tmp_path) -> None:
        # Swap which file name carries which timing: the first-loaded
        # profile ("aaa") now holds the LONGER timing.
        write_profiles(tmp_path, {"aaa": TIMING_2, "zzz": TIMING_1})
        loaded = validate_profiles_directory(tmp_path)
        assert list(loaded) == ["aaa", "zzz"]
        registry = _registry()
        # Create the later-loaded profile's target first.
        tz = await registry.get_or_create(("192.0.2.1", "zzz"), **lane_timing(loaded["zzz"]))
        ta = await registry.get_or_create(("192.0.2.2", "aaa"), **lane_timing(loaded["aaa"]))
        assert observed(tz) == (30, 15, 900, 90)
        assert observed(ta) == (60, 30, 1200, 180)

    def test_lane_timing_differences_pass_process_wide_validation(self, profiles) -> None:
        # Lane TTL/deadline and cycle duration are per-profile keys: two
        # profiles differing only there must load together.
        assert profiles["profile1"].tuning.slow.ttl_seconds != profiles["profile2"].tuning.slow.ttl_seconds


class TestSameBmcTwoProfiles:
    @pytest.mark.anyio
    async def test_c_separate_targets_state_and_cache_shared_coordinator(self, profiles) -> None:
        registry = _registry()
        t1 = await registry.get_or_create((IP, "profile1"), **lane_timing(profiles["profile1"]))
        t2 = await registry.get_or_create((IP, "profile2"), **lane_timing(profiles["profile2"]))
        assert t1 is not t2
        assert observed(t1) == (30, 15, 900, 90) and observed(t2) == (60, 30, 1200, 180)

        t1.fast = t1.fast.published({"Common": {"a": 1}}, now=1000.0)
        t1.slow = t1.slow.published({"MemoryDIMM": {"x": 1}}, now=1000.0)
        assert t2.fast.snapshot is None and t2.slow.snapshot is None
        assert t2.fast.generation == 0 and t2.slow.generation == 0

        cache = registry.response_cache
        cache.put(t1.key, b"p1", fast_generation=1, slow_generation=1, lane_freshness_deadline=10**12)
        cache.put(t2.key, b"p2", fast_generation=0, slow_generation=None, lane_freshness_deadline=10**12)
        assert cache.get(t1.key) == b"p1" and cache.get(t2.key) == b"p2"
        cache.invalidate(t1.key)
        assert cache.get(t1.key) is None and cache.get(t2.key) == b"p2"

        coordinator_kwargs = dict(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=1)
        c1 = registry.get_or_create_coordinator(IP, **coordinator_kwargs)
        c2 = registry.get_or_create_coordinator(IP, **coordinator_kwargs)
        assert c1 is c2  # one per-BMC coordinator shared by both profiles
        assert c1.try_acquire_cycle_lease()
        assert not c2.try_acquire_cycle_lease()  # per-BMC cycle cap still enforced across profiles


class TestExistingTargetReuse:
    @pytest.mark.anyio
    async def test_d_reuse_never_resets_state_or_timing(self, profiles) -> None:
        registry = _registry()
        key = (IP, "profile2")
        target = await registry.get_or_create(key, **lane_timing(profiles["profile2"]))
        target.fast = target.fast.published({"Common": {}}, now=1000.0)
        target.slow = target.slow.published({"Storage": {}}, now=1000.0).failed("SlowLaneError: x", now=1100.0)
        fast_before, slow_before = target.fast, target.slow

        # Even a caller passing different timing must get the untouched target.
        again = await registry.get_or_create(key, **lane_timing(profiles["profile1"]))
        assert again is target
        assert target.fast is fast_before and target.slow is slow_before
        assert target.slow.generation == 1 and target.slow.last_success_at == 1000.0
        assert target.slow.last_error == "SlowLaneError: x"
        assert observed(target) == (60, 30, 1200, 180)


class TestSnapshotTtlPerProfile:
    @pytest.mark.anyio
    @pytest.mark.parametrize("lane,ttl1,ttl2", [("fast", 30, 60), ("slow", 900, 1200)])
    async def test_e_snapshot_expires_by_its_own_profile_ttl(self, profiles, lane, ttl1, ttl2) -> None:
        registry = _registry()
        t1 = await registry.get_or_create((IP, "profile1"), **lane_timing(profiles["profile1"]))
        t2 = await registry.get_or_create((IP, "profile2"), **lane_timing(profiles["profile2"]))
        start = 1_700_000_000.0
        for target in (t1, t2):
            setattr(target, lane, getattr(target, lane).published({"Common" if lane == "fast" else "Power": {}}, now=start))
        s1, s2 = getattr(t1, lane), getattr(t2, lane)
        assert s1.is_usable(now=start + ttl1) and not s1.is_usable(now=start + ttl1 + 1)
        assert s2.is_usable(now=start + ttl1 + 1)  # profile2 must not inherit profile1's TTL
        assert s2.is_usable(now=start + ttl2) and not s2.is_usable(now=start + ttl2 + 1)
        # The merged canonical snapshot honors each target's own TTL too.
        assert t1.canonical_snapshot(now=start + ttl1 + 1) == {}
        assert t2.canonical_snapshot(now=start + ttl1 + 1) != {}


class TestLanePublicationAndFailure:
    @pytest.mark.parametrize("lane_kind", ["fast", "slow"])
    @pytest.mark.anyio
    async def test_g_published_and_failed_preserve_timing_and_freshness(self, profiles, lane_kind) -> None:
        registry = _registry()
        target = await registry.get_or_create((IP, "profile2"), **lane_timing(profiles["profile2"]))
        state = getattr(target, lane_kind)
        timing = (state.ttl_seconds, state.deadline_seconds)
        published = state.published({"Common": {}}, now=1000.0)
        failed = published.failed("SlowLaneError: boom", now=1000.0 + timing[0] - 1)
        refailed = failed.failed("SlowLaneError: again", now=1000.0 + timing[0])
        for s in (published, failed, refailed):
            assert (s.ttl_seconds, s.deadline_seconds) == timing
        # A failed refresh never extends freshness: same last_success_at,
        # same expiry instant as the original publication.
        assert refailed.last_success_at == 1000.0
        assert refailed.is_usable(now=1000.0 + timing[0])
        assert not refailed.is_usable(now=1000.0 + timing[0] + 1)
        assert refailed.generation == published.generation


class TestGlobalResourcesStayShared:
    @pytest.mark.anyio
    async def test_h_max_targets_shared_across_profiles(self, profiles) -> None:
        registry = _registry(max_targets=2)
        t1 = await registry.get_or_create((IP, "profile1"), **lane_timing(profiles["profile1"]))
        t2 = await registry.get_or_create((IP, "profile2"), **lane_timing(profiles["profile2"]))
        loop = asyncio.get_running_loop()
        t1.active_cycle_task = t2.active_cycle_task = loop.create_future()  # both busy, not evictable
        try:
            with pytest.raises(RegistryFull):
                await registry.get_or_create(("192.0.2.99", "profile1"), **lane_timing(profiles["profile1"]))
        finally:
            t1.active_cycle_task.cancel()

    def test_h_refresh_snapshot_and_io_budgets_are_single_instances(self) -> None:
        registry = _registry(max_concurrent_refreshes=1, max_total_snapshot_bytes=1000, max_in_flight_candidate_bytes=500)
        # Refresh admission: one process-wide limiter for every profile.
        assert registry.refresh_admission.try_acquire()
        assert not registry.refresh_admission.try_acquire()
        # Snapshot / candidate byte totals are one shared counter.
        assert registry.try_reserve_snapshot_bytes_delta(800)  # e.g. a profile1 target
        assert not registry.try_reserve_snapshot_bytes_delta(300)  # a profile2 target cannot bypass it
        assert registry.try_reserve_candidate_bytes(400)
        assert not registry.try_reserve_candidate_bytes(200)
        assert not hasattr(registry, "fast_ttl_seconds") and not hasattr(registry, "slow_deadline_seconds")


def _context(config: str = "profile2") -> TargetRefreshContext:
    context = TargetRefreshContext(
        target_key=(IP, config), coordinator=None, cycle_deadline_seconds=300, target_concurrency=8,
    )
    for lane in (Lane.FAST, Lane.SLOW):
        context.accepted_lanes.add(lane)
        context.lane_futures[lane] = _new_lane_future()
    return context


def _slow_failure_records(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if getattr(r, "event", None) == "slow_collection_failed"]


def _drain(context: TargetRefreshContext) -> None:
    for future in context.lane_futures.values():
        if future.done() and not future.cancelled():
            future.exception()  # retrieve so asyncio does not warn


class TestSlowFailureDiagnostics:
    @pytest.mark.anyio
    async def test_j_lane_job_failure_logged_once_sanitized(self, caplog) -> None:
        from redfish_collector.core.lanes.slow import SlowLaneError

        context = _context()

        async def failing(ctx, lane):
            try:
                raise ConnectionResetError("Authorization: Bearer fixture-session-token password=fixture-pass")
            except ConnectionResetError as inner:
                # The LOGGED exception's own message carries the secrets.
                raise SlowLaneError(
                    "Authorization: Bearer fixture-session-token password=fixture-pass "
                    "https://fixture-user:fixture-pass@192.0.2.10/redfish"
                ) from inner

        caplog.set_level(logging.WARNING)
        assert await _run_one_lane(context, Target(key=context.target_key), Lane.SLOW, failing) is False
        # Subsequent cycle-level fail-all must not log the same failure again.
        _fail_all_outstanding_lanes(context, TimeoutError("cycle deadline exceeded"))
        records = _slow_failure_records(caplog)
        assert len(records) == 1
        record = records[0]
        assert (record.target, record.profile, record.lane, record.cycle_id) == (IP, "profile2", "slow", context.cycle_id)
        assert record.error_type == "SlowLaneError" and record.root_error_type == "ConnectionResetError"
        assert record.cycle_deadline_seconds == 300
        assert "collection_duration_seconds" in record.getMessage()
        assert isinstance(context.lane_futures[Lane.SLOW].exception(), SlowLaneError)  # behavior unchanged
        text = "\n".join(r.getMessage() for r in caplog.records)
        assert "fixture-session-token" not in text and "fixture-pass" not in text
        _drain(context)

    @pytest.mark.anyio
    async def test_j_scheduler_level_slow_outcomes_are_logged_fast_is_not(self, caplog) -> None:
        """A Slow request that never started is `slow_collection_skipped`
        (once, with a reason); one whose attempt started is
        `slow_collection_failed`. Fast failures log neither."""
        caplog.set_level(logging.WARNING)

        def skipped():
            return [(r.profile, r.reason, r.error_type) for r in caplog.records
                    if getattr(r, "event", None) == "slow_collection_skipped"]

        context = _context("profile1")
        _fail_lane_future(context, Lane.SLOW, FastFailedBeforeSlowError())
        _fail_lane_future(context, Lane.SLOW, TimeoutError("again"))  # already failed: no-op, no log
        _fail_lane_future(context, Lane.FAST, TimeoutError("fast"))
        assert skipped() == [("profile1", "fast_snapshot_unavailable", "FastFailedBeforeSlowError")]
        assert _slow_failure_records(caplog) == []
        _drain(context)

        caplog.clear()
        context = _context("profile1")
        _fail_all_outstanding_lanes(context, TimeoutError("cycle deadline exceeded"), skip_reason="cycle_deadline_exceeded")
        assert skipped() == [("profile1", "cycle_deadline_exceeded", "TimeoutError")]
        _drain(context)

        caplog.clear()
        context = _context("profile1")
        context.slow_started_future = context.lane_futures[Lane.SLOW]  # Slow attempt was running
        _fail_all_outstanding_lanes(context, TimeoutError("cycle deadline exceeded"), skip_reason="cycle_deadline_exceeded")
        assert [r.error_type for r in _slow_failure_records(caplog)] == ["TimeoutError"] and skipped() == []
        _drain(context)


def _coordinator() -> BmcCoordinator:
    return BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=8)


async def _login(context) -> None:
    context.token = "FIXTURE-TOKEN"


class TestSlowDeadlineSecondsEnforced:
    """`Slow.DeadlineSeconds` (`LaneState.deadline_seconds`) bounds each Slow
    job per target/profile; it was previously stored but never read."""

    @staticmethod
    def _target(config: str, slow_deadline: float) -> Target:
        target = Target(key=(IP, config))
        target.slow = SlowLaneState(deadline_seconds=slow_deadline, ttl_seconds=900)
        return target

    @pytest.mark.anyio
    async def test_f_slow_job_cut_at_its_own_profile_deadline(self, caplog) -> None:
        caplog.set_level(logging.WARNING)
        job_seconds = 0.4
        short = self._target("profile1", slow_deadline=0.15)
        long = self._target("profile2", slow_deadline=5.0)

        async def slow_job(context, lane) -> None:
            await asyncio.sleep(job_seconds)
            target = short if context.target_key == short.key else long
            target.slow = target.slow.published({"Slow": [{"Id": "1"}]})

        results = {}
        for target in (short, long):
            ctx, task, accepted = await ensure_cycle(
                target, coordinator=_coordinator(), cycle_deadline_seconds=10, target_concurrency=4,
                lanes_due={Lane.SLOW}, login=_login, run_lane=slow_job, on_close=None,
            )
            assert accepted == {Lane.SLOW}
            started = asyncio.get_running_loop().time()
            await task
            results[target.key[1]] = (ctx, asyncio.get_running_loop().time() - started)

        short_ctx, short_elapsed = results["profile1"]
        assert isinstance(short_ctx.lane_futures[Lane.SLOW].exception(), SlowLaneDeadlineExceededError)
        assert short_elapsed < job_seconds  # cut at 0.15s, well before the job's 0.4s
        assert short.slow.snapshot is None and "DeadlineSeconds" in short.slow.last_error
        assert short.slow.deadline_seconds == 0.15  # failure keeps the target's own timing

        long_ctx, _ = results["profile2"]
        assert long_ctx.lane_futures[Lane.SLOW].exception() is None
        assert long.slow.snapshot is not None and long.slow.last_error is None

        records = _slow_failure_records(caplog)
        assert [(r.profile, r.error_type, r.root_error_type) for r in records] == [
            ("profile1", "SlowLaneDeadlineExceededError", "SlowLaneDeadlineExceededError")]

    @pytest.mark.anyio
    async def test_f_external_cancellation_is_not_a_deadline_failure(self, caplog) -> None:
        """Cycle cleanup/shutdown cancelling a Slow job inside its deadline
        window stays a cancellation: no deadline error, no failed() publish."""
        caplog.set_level(logging.WARNING)
        target = self._target("profile1", slow_deadline=5.0)
        context = _context("profile1")
        started = asyncio.Event()

        async def job(ctx, lane) -> None:
            started.set()
            await asyncio.sleep(10)

        task = asyncio.ensure_future(_run_one_lane(context, target, Lane.SLOW, job))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert target.slow.last_error is None
        assert not context.lane_futures[Lane.SLOW].done()
        assert _slow_failure_records(caplog) == []

    @pytest.mark.anyio
    async def test_f_inner_timeout_is_not_reported_as_lane_deadline(self) -> None:
        target = self._target("profile1", slow_deadline=5.0)

        async def job(context, lane) -> None:
            raise TimeoutError("request timed out")

        ctx, task, _ = await ensure_cycle(
            target, coordinator=_coordinator(), cycle_deadline_seconds=10, target_concurrency=4,
            lanes_due={Lane.SLOW}, login=_login, run_lane=job, on_close=None,
        )
        await task
        error = ctx.lane_futures[Lane.SLOW].exception()
        assert type(error) is TimeoutError and "request timed out" in str(error)

    @pytest.mark.anyio
    async def test_f_fast_job_is_not_bounded_by_fast_deadline(self) -> None:
        """`Fast.DeadlineSeconds` bounds the scrape's wait only; a late Fast
        still publishes for the next scrape (unchanged behavior)."""
        target = Target(key=(IP, "profile1"))
        target.fast = FastLaneState(deadline_seconds=0.05, ttl_seconds=30)

        async def job(context, lane) -> None:
            await asyncio.sleep(0.2)
            target.fast = target.fast.published({"Common": [{"Id": "1"}]})

        ctx, task, _ = await ensure_cycle(
            target, coordinator=_coordinator(), cycle_deadline_seconds=10, target_concurrency=4,
            lanes_due={Lane.FAST}, login=_login, run_lane=job, on_close=None,
        )
        with pytest.raises(asyncio.TimeoutError):
            await join_lane(ctx, Lane.FAST, deadline_seconds=target.fast.deadline_seconds)
        await task
        assert ctx.lane_futures[Lane.FAST].exception() is None and target.fast.snapshot is not None


class TestFastFailureGatesSlowOnlyWhenCold:
    @staticmethod
    async def _cycle(target: Target, calls: list[str]):
        async def job(context, lane) -> None:
            calls.append(lane.value)
            if lane == Lane.FAST:
                raise RuntimeError("transient fast failure")

        ctx, task, accepted = await ensure_cycle(
            target, coordinator=_coordinator(), cycle_deadline_seconds=10, target_concurrency=4,
            lanes_due={Lane.FAST, Lane.SLOW}, login=_login, run_lane=job, on_close=None,
        )
        assert accepted == {Lane.FAST, Lane.SLOW}
        await task
        return ctx

    @pytest.mark.anyio
    async def test_warm_fast_failure_does_not_block_slow(self, caplog) -> None:
        caplog.set_level(logging.WARNING)
        target = Target(key=(IP, "profile1"))
        target.fast = target.fast.published({"Common": [{"Id": "1"}]})  # Fast succeeded before
        calls: list[str] = []
        ctx = await self._cycle(target, calls)
        assert calls == [Lane.FAST.value, Lane.SLOW.value]  # Slow still ran after Fast resolved
        assert ctx.lane_futures[Lane.SLOW].exception() is None
        assert ctx.slow_block_reason is None
        assert _slow_failure_records(caplog) == []
        _drain(ctx)

    @pytest.mark.anyio
    async def test_cold_fast_failure_still_blocks_slow(self) -> None:
        target = Target(key=(IP, "profile1"))  # Fast never succeeded
        calls: list[str] = []
        ctx = await self._cycle(target, calls)
        assert calls == [Lane.FAST.value]
        assert isinstance(ctx.lane_futures[Lane.SLOW].exception(), FastFailedBeforeSlowError)
        _drain(ctx)


class TestSlowSizeRejectionIsLogged:
    """A size-bound rejection returns normally (no lane-future failure), yet
    Slow stays unpublished -> `collection_failure`; it must still produce
    one `slow_collection_failed` line with target and profile."""

    @pytest.mark.anyio
    @pytest.mark.parametrize("lane, expected", [(Lane.SLOW, 1), (Lane.FAST, 0)])
    async def test_snapshot_bound_rejection(self, monkeypatch, caplog, lane, expected) -> None:
        from redfish_collector.core.config.profile import Auth, CacheTuning, DeploymentProfile, Tuning
        from redfish_collector.core.targets import cycle_callbacks

        async def big_lane(common, *, fetch, **kwargs):
            return {"Slow": [{"Id": "1", "padding": "x" * 5000}]}

        async def fake_bootstrap(common, fetch):
            return {}, None, object()

        monkeypatch.setattr(cycle_callbacks, "run_slow_lane", big_lane)
        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", big_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", fake_bootstrap)
        profile = DeploymentProfile(
            auth=Auth(username="fixture-user", password="fixture-pass-not-real"), metrics=[], name="profile2",
            tuning=Tuning(cache=CacheTuning(max_snapshot_bytes_per_lane=1000)),
        )
        target = Target(key=(IP, "profile2"))
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=_coordinator(), cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"
        caplog.set_level(logging.WARNING)

        await run_lane(context, lane)

        records = _slow_failure_records(caplog)
        assert len(records) == expected
        if expected:
            r = records[0]
            assert (r.target, r.profile, r.cycle_id, r.lane) == (IP, "profile2", context.cycle_id, "slow")
            assert r.error_type == "SnapshotSizeBoundRejected" and "MaxSnapshotBytesPerLane" in r.error_message
        text = "\n".join(r.getMessage() for r in caplog.records)
        assert "FIXTURE-TOKEN" not in text and "fixture-pass-not-real" not in text
