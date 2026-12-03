"""T041/T042: Fast/Slow lane job facade tests (`core/lanes/fast.py`,
`core/lanes/slow.py`) and their wiring into the refresh-cycle callbacks.

Cycle-level sequencing (Fast-first at open with Slow deferred until Fast
reaches a terminal result, cooperative Fast-attachment to an already-open
Slow-only cycle, and no-partial-publication cleanup on every exit path) is
covered end-to-end in `tests/unit/test_refresh_cycle.py` — those properties
live in `refresh_context._run_cycle`/`close_cycle`, not in the lane facade
itself. This file's scope is the facade's own declared contract: each lane
job owns exactly one lane's dispatch/error-wrapping, and the refresh-cycle
callback (`cycle_callbacks.make_run_lane`) genuinely delegates to it rather
than reimplementing the dispatch inline (the duplication a prior review pass
flagged and this rewiring fixes)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from redfish_collector.core.targets import cycle_callbacks

from redfish_collector.core.lanes import fast as fast_module
from redfish_collector.core.lanes import slow as slow_module
from redfish_collector.core.lanes.fast import FAST_LANE, FastLaneError, run_fast_lane
from redfish_collector.core.lanes.slow import SLOW_LANE, SlowLaneError, run_slow_lane


async def _fake_bootstrap_and_select(common: Any, fetch: Any) -> tuple[dict, Any, Any]:
    """Stand-in for `cycle_callbacks.bootstrap_and_select` — these tests
    exercise `make_run_lane`'s own wiring (fetch registration, cache
    invalidation, facade delegation), not real bootstrap discovery against
    a `common_schema=object()` sentinel, so bootstrap/selection is faked
    out exactly once here rather than hitting the real
    `schema.pipeline.bootstrap_and_select` (which would need a genuine
    `CommonSchemaV2`)."""
    return {}, None, object()


class TestLaneOwnershipIsDeclaredNotInferred:
    def test_fast_lane_constant_is_fast(self) -> None:
        assert FAST_LANE == "fast"

    def test_slow_lane_constant_is_slow(self) -> None:
        assert SLOW_LANE == "slow"


class TestRunFastLane:
    @pytest.mark.anyio
    async def test_dispatches_with_fast_lane_and_forwards_kwargs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        captured: dict[str, Any] = {}

        async def fake_collect_v2_target(common, *, fetch, lane, legacy_lane_collector=None, **legacy_kwargs):
            captured["common"] = common
            captured["fetch"] = fetch
            captured["lane"] = lane
            captured["legacy_lane_collector"] = legacy_lane_collector
            captured["legacy_kwargs"] = legacy_kwargs
            return {"Common": [{"Id": "1"}]}

        monkeypatch.setattr(fast_module, "collect_v2_target", fake_collect_v2_target)

        async def fetch(url: str) -> Any:
            return {}

        sentinel_schema = object()
        sentinel_legacy = object()
        result = await run_fast_lane(
            sentinel_schema, fetch=fetch, legacy_lane_collector=sentinel_legacy, server_address="192.0.2.10",
        )
        assert result == {"Common": [{"Id": "1"}]}
        assert captured["common"] is sentinel_schema
        assert captured["fetch"] is fetch
        assert captured["lane"] == "fast"
        assert captured["legacy_lane_collector"] is sentinel_legacy
        assert captured["legacy_kwargs"] == {
            "server_address": "192.0.2.10", "bootstrap_ctx": None, "selected_schema": None,
            "system_obj_for_reuse": None,
        }

    @pytest.mark.anyio
    async def test_wraps_failure_in_fast_lane_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def failing(common, *, fetch, lane, legacy_lane_collector=None, **legacy_kwargs):
            raise ValueError("schema selection failed")

        monkeypatch.setattr(fast_module, "collect_v2_target", failing)

        async def fetch(url: str) -> Any:
            return {}

        with pytest.raises(FastLaneError):
            await run_fast_lane(object(), fetch=fetch)

    @pytest.mark.anyio
    async def test_same_target_violation_never_leaks_query_secret_through_fast_lane_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-of-repair regression, exercised through the real lane
        error-wrapping path (`FastLaneError(safe_exception_summary(exc))`),
        not just the redaction helper in isolation: a `SameTargetViolation`
        raised deep in collection (e.g. from a rejected discovered link
        carrying an unrecognized secret-bearing query key) must never
        surface that value in the lane's own error message."""
        from redfish_collector.core.security.same_target import SameTargetViolation

        secret = "LEAKME-session-secret-value"

        async def failing(common, *, fetch, lane, legacy_lane_collector=None, **legacy_kwargs):
            raise SameTargetViolation(f"rejected discovered link: ?session_secret={secret}")

        monkeypatch.setattr(fast_module, "collect_v2_target", failing)

        async def fetch(url: str) -> Any:
            return {}

        with pytest.raises(FastLaneError) as excinfo:
            await run_fast_lane(object(), fetch=fetch)
        assert secret not in str(excinfo.value)


class TestRunSlowLane:
    @pytest.mark.anyio
    async def test_dispatches_with_slow_lane_and_forwards_kwargs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        captured: dict[str, Any] = {}

        async def fake_collect_v2_target(common, *, fetch, lane, legacy_lane_collector=None, **legacy_kwargs):
            captured["lane"] = lane
            captured["legacy_kwargs"] = legacy_kwargs
            return {"MemoryDIMM": [{"Id": "1"}]}

        monkeypatch.setattr(slow_module, "collect_v2_target", fake_collect_v2_target)

        async def fetch(url: str) -> Any:
            return {}

        result = await run_slow_lane(object(), fetch=fetch, server_address="192.0.2.10")
        assert result == {"MemoryDIMM": [{"Id": "1"}]}
        assert captured["lane"] == "slow"
        assert captured["legacy_kwargs"] == {
            "server_address": "192.0.2.10", "bootstrap_ctx": None, "selected_schema": None,
        }

    @pytest.mark.anyio
    async def test_wraps_failure_in_slow_lane_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async def failing(common, *, fetch, lane, legacy_lane_collector=None, **legacy_kwargs):
            raise ValueError("collection failed")

        monkeypatch.setattr(slow_module, "collect_v2_target", failing)

        async def fetch(url: str) -> Any:
            return {}

        with pytest.raises(SlowLaneError):
            await run_slow_lane(object(), fetch=fetch)


class TestCycleCallbacksDelegateToLaneFacade:
    """The refresh-cycle `run_lane` callback (`cycle_callbacks.make_run_lane`)
    must genuinely call through `run_fast_lane`/`run_slow_lane` for its
    respective lane — not reimplement the dispatch inline, which would let
    the facade's own error type/behavior silently drift from what actually
    runs in production."""

    @pytest.mark.anyio
    async def test_fast_lane_goes_through_run_fast_lane(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        calls: list[str] = []

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            calls.append("fast")
            return {}

        async def fake_run_slow_lane(common, *, fetch, **kwargs):
            calls.append("slow")
            return {}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)
        monkeypatch.setattr(cycle_callbacks, "run_slow_lane", fake_run_slow_lane)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())

        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)
        await run_lane(context, Lane.SLOW)
        assert calls == ["fast", "slow"]


class TestCacheInvalidatedOnLanePublication:
    """Production defect: `ResponseCache.invalidate()` was implemented and
    unit-tested in isolation, but no production call site ever invoked it
    on a successful lane publication — only on target eviction. A cached
    whole-response body could keep being served past a newer generation's
    availability until its own previously-recorded TTL/freshness deadline
    happened to elapse."""

    @pytest.mark.anyio
    async def test_successful_fast_publication_invalidates_the_response_cache_entry(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.targets.response_cache import ResponseCache
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return {}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        cache = ResponseCache(max_entries=10, max_total_bytes=1_000_000)
        cache.put(
            target.key, b"stale-body", fast_generation=0, slow_generation=None,
            lane_freshness_deadline=1e18, ttl_seconds=3600,
        )
        assert cache.get(target.key) == b"stale-body"

        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object(), response_cache=cache)
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)
        assert cache.get(target.key) is None

    @pytest.mark.anyio
    async def test_failed_lane_does_not_invalidate_cache(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A failed lane attempt never changes the published generation, so
        an existing cached (still-valid) success body must survive it."""
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.lanes.fast import FastLaneError
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.targets.response_cache import ResponseCache
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        async def failing_run_fast_lane(common, *, fetch, **kwargs):
            raise FastLaneError("boom")

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", failing_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        cache = ResponseCache(max_entries=10, max_total_bytes=1_000_000)
        cache.put(
            target.key, b"still-good-body", fast_generation=0, slow_generation=None,
            lane_freshness_deadline=1e18, ttl_seconds=3600,
        )

        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object(), response_cache=cache)
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        with pytest.raises(FastLaneError):
            await run_lane(context, Lane.FAST)
        assert cache.get(target.key) == b"still-good-body"


class TestCredentialMinimizationInClosures:
    """`make_login`/`make_run_lane` must never retain the complete
    `DeploymentProfile` (which carries `Auth.Password` in plaintext) in
    their returned closures — only the minimal secret values `login` needs
    for its single attempt, and only the non-secret `Tuning` sub-object for
    `run_lane`. Inspects actual closure cells rather than trusting the
    source's own comments."""

    SECRET_PASSWORD = "fixture-not-a-real-secret-CLOSURE-CHECK"

    def _profile(self) -> "DeploymentProfile":
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        return DeploymentProfile(
            auth=Auth(username="readonly", password=self.SECRET_PASSWORD),
            metrics=[], name="fixture", tuning=Tuning(),
        )

    def _closure_values(self, func) -> list:
        if func.__closure__ is None:
            return []
        return [cell.cell_contents for cell in func.__closure__ if _cell_has_contents(cell)]

    def test_make_login_closure_never_holds_the_deployment_profile(self) -> None:
        from redfish_collector.core.config.profile import DeploymentProfile
        from redfish_collector.core.schema.models import CommonSchemaV2

        common_schema = _fake_common_schema()
        login = cycle_callbacks.make_login(self._profile(), common_schema)
        values = self._closure_values(login)
        assert not any(isinstance(v, DeploymentProfile) for v in values)

    @pytest.mark.anyio
    async def test_password_cleared_from_login_closure_after_success(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import login as login_module
        from redfish_collector.core.targets.refresh_context import TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator

        async def fake_login_and_get_token(session, url, *, username, password, canonical_address, max_attempts, timeout_seconds, **kwargs):
            assert password == self.SECRET_PASSWORD  # sanity: it WAS used
            return "FIXTURE-TOKEN", None

        monkeypatch.setattr(login_module, "login_and_get_token", fake_login_and_get_token)
        monkeypatch.setattr(cycle_callbacks, "login_and_get_token", fake_login_and_get_token)

        common_schema = _fake_common_schema()
        login = cycle_callbacks.make_login(self._profile(), common_schema)
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=("192.0.2.10", "sample"), coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.session = object()

        await login(context)

        values = self._closure_values(login)
        assert self.SECRET_PASSWORD not in values

    @pytest.mark.anyio
    async def test_password_cleared_from_login_closure_after_failure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import login as login_module
        from redfish_collector.core.targets.login import LoginFailedError
        from redfish_collector.core.targets.refresh_context import TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator

        async def failing_login(session, url, *, username, password, canonical_address, max_attempts, timeout_seconds, **kwargs):
            raise LoginFailedError("boom")

        monkeypatch.setattr(login_module, "login_and_get_token", failing_login)
        monkeypatch.setattr(cycle_callbacks, "login_and_get_token", failing_login)

        common_schema = _fake_common_schema()
        login = cycle_callbacks.make_login(self._profile(), common_schema)
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=("192.0.2.10", "sample"), coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.session = object()

        with pytest.raises(LoginFailedError):
            await login(context)

        values = self._closure_values(login)
        assert self.SECRET_PASSWORD not in values

    def test_make_run_lane_closure_never_holds_profile_auth_or_password(self) -> None:
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning
        from redfish_collector.core.targets.target_state import Target

        target = Target(key=("192.0.2.10", "sample"))
        run_lane = cycle_callbacks.make_run_lane(self._profile(), target, common_schema=object())
        values = self._closure_values(run_lane)
        assert not any(isinstance(v, DeploymentProfile) for v in values)
        assert not any(isinstance(v, Auth) for v in values)
        assert self.SECRET_PASSWORD not in values
        # The non-secret Tuning object IS expected to be present.
        assert any(isinstance(v, Tuning) for v in values)

    @pytest.mark.anyio
    async def test_make_login_constructs_bracketed_ipv6_url(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Production defect: `make_login`'s `login` closure built
        `f"https://{canonical}{token_uri}"` directly — for an IPv6 target,
        `canonical` is the unbracketed form (`canonicalize_address`'s own
        contract), producing an invalid URL like `https://2001:db8::1/...`
        instead of `https://[2001:db8::1]/...`."""
        from redfish_collector.core.targets.refresh_context import TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator

        captured_urls: list[str] = []

        async def fake_login_and_get_token(session, url, *, username, password, canonical_address, max_attempts, timeout_seconds, **kwargs):
            captured_urls.append(url)
            return "FIXTURE-TOKEN", None

        monkeypatch.setattr(cycle_callbacks, "login_and_get_token", fake_login_and_get_token)

        common_schema = _fake_common_schema()
        login = cycle_callbacks.make_login(self._profile(), common_schema)
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=("2001:db8::1", "sample"), coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.session = object()

        await login(context)

        assert len(captured_urls) == 1
        assert captured_urls[0].startswith("https://[2001:db8::1]")

    @pytest.mark.anyio
    async def test_make_login_threads_configured_cap_and_backoff_into_login_and_get_token(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-of-repair regression: `make_login`'s `login` closure
        previously called `login_and_get_token()` without
        `max_response_bytes`/`backoff_base_seconds`/`backoff_cap_seconds`,
        silently falling back to that function's own hardcoded defaults
        (10 MiB, 0.5s/30s) regardless of `profile.tuning` — the exact
        values `make_run_lane`'s GET path already threads through. Uses
        values deliberately different from both the login and GET hardcoded
        defaults so a still-hardcoded call site would fail this test."""
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, RequestTuning, Tuning
        from redfish_collector.core.targets.refresh_context import TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator

        captured: dict = {}

        async def fake_login_and_get_token(session, url, *, username, password, canonical_address, max_attempts, timeout_seconds, **kwargs):
            captured.update(kwargs)
            return "FIXTURE-TOKEN", None

        monkeypatch.setattr(cycle_callbacks, "login_and_get_token", fake_login_and_get_token)

        common_schema = _fake_common_schema()
        profile = DeploymentProfile(
            auth=Auth(username="readonly", password=self.SECRET_PASSWORD),
            metrics=[], name="fixture",
            tuning=Tuning(
                max_response_bytes=131072,
                request=RequestTuning(backoff_base_seconds=2.5, backoff_cap_seconds=99.0),
            ),
        )
        login = cycle_callbacks.make_login(profile, common_schema)
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=("192.0.2.10", "sample"), coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.session = object()

        await login(context)

        assert captured["max_response_bytes"] == 131072
        assert captured["backoff_base_seconds"] == 2.5
        assert captured["backoff_cap_seconds"] == 99.0

    @pytest.mark.anyio
    async def test_make_login_threads_configured_follow_redirects_from_schema_safety(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-of-repair regression: `Safety.FollowRedirects.Enabled`/
        `MaxRedirects` (parsed onto `CommonSchemaV2.safety`) were never
        actually consumed at the transport layer — every call site silently
        used `fetch_same_target`'s own hardcoded "enabled, 3 hops" default
        regardless of the schema's configured value. Uses a non-default
        `SafetyConfig` so a still-hardcoded call site fails this test."""
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning
        from redfish_collector.core.schema.models import BootstrapBlock, CommonSchemaV2, SafetyConfig
        from redfish_collector.core.targets.refresh_context import TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator

        captured: dict = {}

        async def fake_login_and_get_token(session, url, *, username, password, canonical_address, max_attempts, timeout_seconds, **kwargs):
            captured.update(kwargs)
            return "FIXTURE-TOKEN", None

        monkeypatch.setattr(cycle_callbacks, "login_and_get_token", fake_login_and_get_token)

        common_schema = CommonSchemaV2(
            path="fake",
            safety=SafetyConfig(follow_redirects_enabled=False, max_redirects=7),
            bootstrap=BootstrapBlock(), model_schemas=(),
            require_unique_best_match=True, on_no_match="unsupported-model",
        )
        profile = DeploymentProfile(
            auth=Auth(username="readonly", password=self.SECRET_PASSWORD),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        login = cycle_callbacks.make_login(profile, common_schema)
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=("192.0.2.10", "sample"), coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.session = object()

        await login(context)

        assert captured["follow_redirects"] is False
        assert captured["max_redirects"] == 7

    def test_target_state_never_persists_the_password(self) -> None:
        from redfish_collector.core.targets.target_state import Target, LaneState

        target = Target(key=("192.0.2.10", "sample"))
        published = LaneState().published({"Common": [{"Id": "1"}]})
        target.fast = published
        # No field anywhere on Target/LaneState is credential-shaped; a
        # dump of every attribute must never contain the secret string.
        dumped = repr(vars(target)) + repr(vars(target.fast))
        assert self.SECRET_PASSWORD not in dumped


class TestFetchIsCycleOwnedRegisteredRequest:
    """Round 5A.1: `make_run_lane`'s `fetch()` closure must register every
    real bounded fetch as a cycle-owned request task (`refresh_context.
    run_as_cycle_owned_request`), not merely `await raw_fetch(...)` directly
    — otherwise cleanup's task drain never sees it and a fetch in flight
    when the cycle closes could be silently left running."""

    @pytest.mark.anyio
    async def test_fetch_registers_then_cleanly_unregisters_on_completion(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        captured: dict[str, Any] = {}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            captured["fetch"] = fetch
            return {}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        seen_request_ids: list[str] = []

        async def fake_raw_fetch(url, token, session, server_address, semaphore, *, request_id=None, **kwargs):
            seen_request_ids.append(request_id)
            return {"ok": True}

        monkeypatch.setattr(cycle_callbacks, "raw_fetch", fake_raw_fetch)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)
        fetch = captured["fetch"]
        assert context.active_requests == {}  # nothing registered yet

        result = await fetch("https://192.0.2.10/redfish/v1/Foo")
        assert result == {"ok": True}
        assert seen_request_ids and seen_request_ids[0]  # a real, non-empty request_id was passed through
        assert context.active_requests == {}  # registered, then cleanly removed on completion

    @pytest.mark.anyio
    async def test_two_fetches_of_the_same_url_get_distinct_request_ids_and_can_overlap(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        captured: dict[str, Any] = {}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            captured["fetch"] = fetch
            return {}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        gate = asyncio.Event()

        async def fake_raw_fetch(url, token, session, server_address, semaphore, *, request_id=None, **kwargs):
            await gate.wait()
            return {"request_id": request_id}

        monkeypatch.setattr(cycle_callbacks, "raw_fetch", fake_raw_fetch)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)
        fetch = captured["fetch"]

        url = "https://192.0.2.10/redfish/v1/Same"
        first = asyncio.ensure_future(fetch(url))
        second = asyncio.ensure_future(fetch(url))
        await asyncio.sleep(0)
        # Both are genuinely in flight at once, under two distinct
        # accounting keys — never collapsed onto one.
        assert len(context.active_requests) == 2

        gate.set()
        result1 = await first
        result2 = await second
        assert result1["request_id"] != result2["request_id"]
        assert context.active_requests == {}


class TestCycleClosingRejectsNewRequestRegistration:
    """Round 5A.1: `run_as_cycle_owned_request` must reject registration
    once the cycle has committed to closing (`accepting_requests=False`),
    and must reject a duplicate `request_id`."""

    @pytest.mark.anyio
    async def test_registration_rejected_once_cycle_is_no_longer_accepting_requests(self) -> None:
        from redfish_collector.core.targets.refresh_context import (
            RequestRegistrationClosedError, TargetRefreshContext, run_as_cycle_owned_request,
        )
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.accepting_requests = False

        async def work() -> str:
            return "should never run"

        with pytest.raises(RequestRegistrationClosedError):
            await run_as_cycle_owned_request(context, target, "late-request", work())
        assert "late-request" not in context.active_requests

    @pytest.mark.anyio
    async def test_duplicate_request_id_is_rejected(self) -> None:
        from redfish_collector.core.targets.refresh_context import (
            DuplicateRequestRegistrationError, TargetRefreshContext, run_as_cycle_owned_request,
        )
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        gate = asyncio.Event()

        async def blocking() -> None:
            await gate.wait()

        first = asyncio.ensure_future(run_as_cycle_owned_request(context, target, "dup", blocking()))
        await asyncio.sleep(0)
        assert "dup" in context.active_requests

        async def noop() -> None:
            return None

        with pytest.raises(DuplicateRequestRegistrationError):
            await run_as_cycle_owned_request(context, target, "dup", noop())

        gate.set()
        await first
        assert context.active_requests == {}


def _cell_has_contents(cell) -> bool:
    try:
        cell.cell_contents
        return True
    except ValueError:
        return False  # an empty cell (not yet assigned) — never holds anything


class TestRunLaneFetchThreadsFollowRedirectsFromSchemaSafety:
    @pytest.mark.anyio
    async def test_fetch_closure_threads_configured_max_redirects_and_follow_redirects(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-of-repair regression, GET side: `make_run_lane`'s `fetch()`
        closure must thread `common_schema.safety.max_redirects`/
        `.follow_redirects_enabled` into every `raw_fetch()` call — not
        `fetch()`'s own separate "enabled, 3 hops" default."""
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        captured_fetch: dict[str, Any] = {}
        captured_raw_fetch_kwargs: dict[str, Any] = {}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            captured_fetch["fetch"] = fetch
            return {}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        async def fake_raw_fetch(url, token, session, server_address, semaphore, *, request_id=None, **kwargs):
            captured_raw_fetch_kwargs.update(kwargs)
            return {"ok": True}

        monkeypatch.setattr(cycle_callbacks, "raw_fetch", fake_raw_fetch)

        common_schema = _fake_common_schema_with_safety(follow_redirects_enabled=False, max_redirects=9)
        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=common_schema)
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)
        await captured_fetch["fetch"]("https://192.0.2.10/redfish/v1/Foo")

        assert captured_raw_fetch_kwargs["follow_redirects"] is False
        assert captured_raw_fetch_kwargs["max_redirects"] == 9


class TestEmptySlowDisablesPermanently:
    """`research.md` §3: `Slow.Resources: []` is valid, marks Slow disabled,
    and must not remain perpetually due — once the selected schema is known
    to declare zero Slow resources, `target.slow_disabled` is set so no
    future scrape ever re-adds `Lane.SLOW` to `lanes_due` again, rather than
    resolving only until the next TTL elapses and becoming due again
    forever."""

    @pytest.mark.anyio
    async def test_empty_slow_resources_sets_slow_disabled(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        class _EmptySlowSchema:
            slow_resources: tuple[str, ...] = ()

        async def fake_bootstrap_and_select(common, fetch):
            return {}, None, _EmptySlowSchema()

        async def fake_run_slow_lane(common, *, fetch, **kwargs):
            return {}

        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", fake_bootstrap_and_select)
        monkeypatch.setattr(cycle_callbacks, "run_slow_lane", fake_run_slow_lane)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        assert target.slow_disabled is False
        await run_lane(context, Lane.SLOW)
        assert target.slow_disabled is True

    @pytest.mark.anyio
    async def test_non_empty_slow_resources_does_not_disable(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        class _NonEmptySlowSchema:
            slow_resources: tuple[str, ...] = ("Processor",)

        async def fake_bootstrap_and_select(common, fetch):
            return {}, None, _NonEmptySlowSchema()

        async def fake_run_slow_lane(common, *, fetch, **kwargs):
            return {"Processor": [{"Id": "1"}]}

        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", fake_bootstrap_and_select)
        monkeypatch.setattr(cycle_callbacks, "run_slow_lane", fake_run_slow_lane)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.11", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.SLOW)
        assert target.slow_disabled is False

    @pytest.mark.anyio
    async def test_empty_slow_resources_from_a_genuinely_loaded_real_schema_sets_slow_disabled(
        self, tmp_path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Round 9 (Group C item 1) regression: the two tests above prove
        the RUNTIME consumer logic using a hand-built fake stand-in class —
        `research.md` explicitly requires this NOT be the only proof.  This
        test drives the exact same `target.slow_disabled` outcome from a
        schema object produced by the REAL YAML loader
        (`schema.loader.load_schema_file`) — proving `Collection.Slow.
        Resources: []` is genuinely accepted at load time (previously
        rejected there with `SchemaValidationError`, making this whole path
        unreachable regardless of the consumer logic's own correctness)."""
        import yaml

        from redfish_collector.core.schema.loader import load_schema_file
        from redfish_collector.core.schema.models import VendorModelSchemaV2
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        vendor_yaml = {
            "Version": 2, "Kind": "VendorModelSchema", "Model": "Empty Slow Test Model",
            "Collection": {"Fast": {"Resources": ["Common"]}, "Slow": {"Resources": []}},
            "Resources": {
                "Common": {
                    "Strategies": [{"Id": "main", "Kind": "object", "URI": "/redfish/v1/Systems/{{ system_id }}"}]
                },
            },
            "Components": {
                "Common": {
                    "Records": {"Resource": "Common", "Select": "object"},
                    "Identity": {"Select": [{"Path": "$.Id"}]},
                    "Fields": {"Name": {"Type": "string", "Select": [{"Path": "$.Name"}]}},
                }
            },
        }
        vendor_path = tmp_path / "EmptySlowVendor.yml"
        vendor_path.write_text(yaml.safe_dump(vendor_yaml), encoding="utf-8")

        schema = load_schema_file(vendor_path)
        assert isinstance(schema, VendorModelSchemaV2)
        assert schema.slow_resources == ()
        assert schema.fast_resources == ("Common",)

        async def fake_bootstrap_and_select(common, fetch):
            return {}, None, schema

        async def fake_run_slow_lane(common, *, fetch, **kwargs):
            return {}

        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", fake_bootstrap_and_select)
        monkeypatch.setattr(cycle_callbacks, "run_slow_lane", fake_run_slow_lane)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.12", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        assert target.slow_disabled is False
        await run_lane(context, Lane.SLOW)
        assert target.slow_disabled is True


def _fake_common_schema():
    from redfish_collector.core.schema.models import BootstrapBlock, CommonSchemaV2, SafetyConfig

    return CommonSchemaV2(
        path="fake", safety=SafetyConfig(), bootstrap=BootstrapBlock(), model_schemas=(),
        require_unique_best_match=True, on_no_match="unsupported-model",
    )


def _fake_common_schema_with_safety(**safety_kwargs):
    from redfish_collector.core.schema.models import BootstrapBlock, CommonSchemaV2, SafetyConfig

    return CommonSchemaV2(
        path="fake", safety=SafetyConfig(**safety_kwargs), bootstrap=BootstrapBlock(), model_schemas=(),
        require_unique_best_match=True, on_no_match="unsupported-model",
    )


class TestLateLanePublicationFencedAfterCycleCloses:
    """`research.md` Group 1: a lane job that completes (success OR
    failure) after its own cycle has already committed to closing must
    never write to `target.fast`/`target.slow` — those are SHARED mutable
    fields a NEWER cycle for the same target may already be using."""

    @pytest.mark.anyio
    async def test_late_successful_publication_is_discarded(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import CycleState, Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return {"Common": [{"Id": "SHOULD-NEVER-PUBLISH"}]}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.12", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"
        context.cycle_state = CycleState.CLOSED  # simulates the cycle already having closed

        original_fast = target.fast
        await run_lane(context, Lane.FAST)
        assert target.fast is original_fast  # unchanged — the late publication never landed

    @pytest.mark.anyio
    async def test_late_failure_is_discarded_too(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.lanes.fast import FastLaneError
        from redfish_collector.core.targets.refresh_context import CycleState, Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.config.profile import Auth, DeploymentProfile, Tuning

        async def failing_run_fast_lane(common, *, fetch, **kwargs):
            raise FastLaneError("boom")

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", failing_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        profile = DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture", tuning=Tuning(),
        )
        target = Target(key=("192.0.2.13", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"
        context.cycle_state = CycleState.ABANDONED

        original_fast = target.fast
        with pytest.raises(FastLaneError):
            await run_lane(context, Lane.FAST)
        assert target.fast is original_fast  # unchanged — no late "failed" state landed either


class TestSnapshotByteBoundsEnforcement:
    """`research.md` Group 5 (item 3): `Tuning.Cache.MaxSnapshotBytesPerLane`
    (one lane) and the process-wide `Tuning.Cache.MaxTotalSnapshotBytes`
    (`TargetRegistry.try_reserve_snapshot_bytes_delta`) are both genuinely
    enforced at publish time — an oversized snapshot is REJECTED (the prior
    snapshot is kept, recorded as a lane failure), never truncated or
    silently accepted past the configured bound."""

    @staticmethod
    def _profile(*, max_snapshot_bytes_per_lane: int = 10_485_760) -> Any:
        from redfish_collector.core.config.profile import Auth, CacheTuning, DeploymentProfile, Tuning

        return DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture",
            tuning=Tuning(cache=CacheTuning(max_snapshot_bytes_per_lane=max_snapshot_bytes_per_lane)),
        )

    @pytest.mark.anyio
    async def test_oversized_lane_snapshot_rejected_keeps_prior_snapshot(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target

        big_snapshot = {"Common": [{"Id": "1", "Blob": "x" * 1000}]}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return big_snapshot

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        profile = self._profile(max_snapshot_bytes_per_lane=100)  # far smaller than the snapshot above
        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        original_fast = target.fast
        await run_lane(context, Lane.FAST)

        assert target.fast.snapshot is None  # the oversized snapshot never got published
        assert target.fast.generation == original_fast.generation  # no generation bump
        assert target.fast.last_error is not None and "MaxSnapshotBytesPerLane" in target.fast.last_error

    @pytest.mark.anyio
    async def test_within_bound_snapshot_still_publishes_normally(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target

        small_snapshot = {"Common": [{"Id": "1"}]}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return small_snapshot

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        profile = self._profile()  # generous default bound
        target = Target(key=("192.0.2.11", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        run_lane = cycle_callbacks.make_run_lane(profile, target, common_schema=object())
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)
        assert target.fast.snapshot == small_snapshot
        assert target.fast.generation == 1

    @pytest.mark.anyio
    async def test_process_wide_total_bound_rejects_once_exhausted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Two targets sharing one `TargetRegistry`'s process-wide
        `MaxTotalSnapshotBytes` budget — the first publish fits, the
        second (which would push the running total over budget) is
        rejected, and releasing the first target (eviction) frees its
        share back to the total."""
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.targets.registry import TargetRegistry

        snapshot = {"Common": [{"Id": "1", "Blob": "x" * 200}]}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return snapshot

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        import json
        snapshot_size = len(json.dumps(snapshot, separators=(",", ":")))

        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=3600, max_parallel_targets=50, max_concurrent_refreshes=16,
            max_total_snapshot_bytes=snapshot_size + 10,  # room for barely more than ONE snapshot
        )
        profile = self._profile()
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)

        target_a = await registry.get_or_create(("192.0.2.20", "sample"))
        run_lane_a = cycle_callbacks.make_run_lane(profile, target_a, common_schema=object(), target_registry=registry)
        context_a = TargetRefreshContext(
            target_key=target_a.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context_a.token = "FIXTURE-TOKEN"
        await run_lane_a(context_a, Lane.FAST)
        assert target_a.fast.snapshot == snapshot  # first publish fits

        target_b = await registry.get_or_create(("192.0.2.21", "sample"))
        run_lane_b = cycle_callbacks.make_run_lane(profile, target_b, common_schema=object(), target_registry=registry)
        context_b = TargetRefreshContext(
            target_key=target_b.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context_b.token = "FIXTURE-TOKEN"
        await run_lane_b(context_b, Lane.FAST)
        # Second publish would push the total over budget — rejected.
        assert target_b.fast.snapshot is None
        assert target_b.fast.last_error is not None and "MaxTotalSnapshotBytes" in target_b.fast.last_error

        # Evicting target_a releases its share back to the total, letting
        # target_b's retry succeed afterward.
        await registry.sweep_idle(now=0)  # not idle yet (recent activity) — no-op, just confirms API shape
        async with registry.registry_lock:
            registry._remove_locked(target_a.key)
        await run_lane_b(context_b, Lane.FAST)
        assert target_b.fast.snapshot == snapshot
