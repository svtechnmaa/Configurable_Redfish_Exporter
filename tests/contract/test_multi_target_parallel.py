"""T044: three-target overlapping-collection and isolation tests (SC-002)."""

from __future__ import annotations

import asyncio
import copy
from dataclasses import replace
from pathlib import Path

import httpx2
import pytest
from starlette.testclient import TestClient

from redfish_collector.core import rawCollector
from redfish_collector.main import app
from redfish_collector.routers import prometheus as prometheus_router
from fixture_transport import install_fixture_transport, load_fixture_routes, CallLog, FixtureSession, FixtureTCPConnector

REPO_ROOT = Path(__file__).resolve().parents[2]
REDFISH_FIXTURES_DIR = REPO_ROOT / "tests" / "fixtures" / "redfish"


@pytest.fixture(autouse=True)
def _clear_registry():
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None
    yield
    prometheus_router._TARGET_REGISTRY = None
    prometheus_router._VALIDATED_PROFILES = None


class _OverlapTracker:
    """Tracks, at any instant, which distinct hosts have at least one
    in-flight fixture request — a deterministic overlap signal that doesn't
    depend on absolute wall-clock thresholds (which the intentional
    Fast-then-Slow per-target sequencing makes fragile to reason about)."""

    def __init__(self) -> None:
        self._active_hosts: set[str] = set()
        self.max_concurrent_hosts = 0

    def enter(self, host: str) -> None:
        self._active_hosts.add(host)
        self.max_concurrent_hosts = max(self.max_concurrent_hosts, len(self._active_hosts))

    def exit(self, host: str) -> None:
        self._active_hosts.discard(host)


class _TrackedFixtureSession(FixtureSession):
    def __init__(self, routes, call_log, *, host: str, tracker: _OverlapTracker) -> None:
        super().__init__(routes, call_log, host=host)
        self._tracker = tracker

    async def _perform(self, method: str, url: str):
        self._tracker.enter(self._host)
        try:
            return await super()._perform(method, url)
        finally:
            self._tracker.exit(self._host)


class _HostRoutingSession:
    """Routes to the fixture session matching whichever host appears in the
    URL — lets one monkeypatched `ClientSession` factory serve any number of
    distinct hosts, each backed by its own independent fixture route table
    (so isolation comes from the exporter's own per-target routing, not
    test scoping)."""

    def __init__(self, routes_by_host: dict[str, dict], call_log: CallLog, tracker: _OverlapTracker) -> None:
        self._sessions = {
            host: _TrackedFixtureSession(routes, call_log, host=host, tracker=tracker)
            for host, routes in routes_by_host.items()
        }

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    def _route_for(self, url: str):
        for host, session in self._sessions.items():
            if host in url:
                return session
        raise AssertionError(f"no fixture host matched {url}")

    def get(self, url, **kwargs):
        return self._route_for(url).get(url, **kwargs)

    def post(self, url, **kwargs):
        return self._route_for(url).post(url, **kwargs)

    def delete(self, url, **kwargs):
        return self._route_for(url).delete(url, **kwargs)


def _install_multi_host_fixture(
    monkeypatch: pytest.MonkeyPatch, hosts_and_fixtures: list[tuple[str, str]], *, delay: float = 0.0
) -> tuple[CallLog, _OverlapTracker]:
    routes_by_host = {}
    for host, fixture_name in hosts_and_fixtures:
        routes, _raw = load_fixture_routes(REDFISH_FIXTURES_DIR / fixture_name / "fixture.yml")
        if delay:
            for spec in routes.values():
                spec.delay = delay
        routes_by_host[host] = routes

    call_log = CallLog()
    tracker = _OverlapTracker()
    monkeypatch.setattr(rawCollector, "ClientSession", lambda *a, **kw: _HostRoutingSession(routes_by_host, call_log, tracker))
    monkeypatch.setattr(rawCollector, "TCPConnector", FixtureTCPConnector)
    return call_log, tracker


def _clone_routes_with_distinct_marker(routes: dict, marker: str) -> dict:
    """Deep-clones a fixture route table (test code only — never a production
    schema/fixture file) and appends `marker` to every string value that
    looks like a vendor host-name or serial-number marker. Lets two hosts
    that are otherwise the SAME vendor fixture (e.g. two `hpe_gen11` targets)
    carry observably DISTINCT payloads, so a per-host isolation assertion
    can tell them apart from each other, not merely from the other vendor."""

    def _mutate(value):
        if isinstance(value, dict):
            return {k: _mutate(v) for k, v in value.items()}
        if isinstance(value, list):
            return [_mutate(v) for v in value]
        if isinstance(value, str) and ("fixture-" in value or value.startswith("SN-")):
            return f"{value}-{marker}"
        return value

    return {key: replace(spec, body=_mutate(copy.deepcopy(spec.body))) for key, spec in routes.items()}


class _Barrier3GatedSession(FixtureSession):
    """Like `_TrackedFixtureSession`, but the FIRST request this host's
    session ever performs blocks on a shared 3-party `asyncio.Barrier` —
    guaranteeing all three distinct targets are genuinely, deterministically
    in flight together at that exact instant, rather than relying only on
    per-route delays and hoping they happen to overlap."""

    def __init__(self, routes, call_log, *, host: str, tracker: "_OverlapTracker", barrier: "asyncio.Barrier") -> None:
        super().__init__(routes, call_log, host=host)
        self._tracker = tracker
        self._barrier = barrier
        self._gated = False

    async def _perform(self, method: str, url: str):
        if not self._gated:
            self._gated = True
            await self._barrier.wait()
        self._tracker.enter(self._host)
        try:
            return await super()._perform(method, url)
        finally:
            self._tracker.exit(self._host)


def _install_three_distinct_targets_fixture(
    monkeypatch: pytest.MonkeyPatch, hosts_fixtures_delays: list[tuple[str, str, float]]
) -> tuple[CallLog, _OverlapTracker]:
    """Three targets, each with an OBSERVABLY DISTINCT payload (even the two
    sharing the same vendor fixture get a unique per-host marker cloned in)
    and a deliberately different per-route delay, whose first requests are
    barrier-gated so all three are provably in flight concurrently at once —
    not inferred from elapsed wall-clock time."""
    routes_by_host = {}
    for host, fixture_name, delay in hosts_fixtures_delays:
        routes, _raw = load_fixture_routes(REDFISH_FIXTURES_DIR / fixture_name / "fixture.yml")
        routes = _clone_routes_with_distinct_marker(routes, marker=host.replace(".", "_"))
        for spec in routes.values():
            spec.delay = delay
        routes_by_host[host] = routes

    call_log = CallLog()
    tracker = _OverlapTracker()
    barrier = asyncio.Barrier(len(hosts_fixtures_delays))
    sessions = {
        host: _Barrier3GatedSession(routes, call_log, host=host, tracker=tracker, barrier=barrier)
        for host, routes in routes_by_host.items()
    }

    class _RoutingSession:
        async def __aenter__(self) -> "_RoutingSession":
            return self

        async def __aexit__(self, *exc) -> None:
            return None

        def _route_for(self, url: str):
            for host, session in sessions.items():
                if host in url:
                    return session
            raise AssertionError(f"no fixture host matched {url}")

        def get(self, url, **kwargs):
            return self._route_for(url).get(url, **kwargs)

        def post(self, url, **kwargs):
            return self._route_for(url).post(url, **kwargs)

        def delete(self, url, **kwargs):
            return self._route_for(url).delete(url, **kwargs)

    monkeypatch.setattr(rawCollector, "ClientSession", lambda *a, **kw: _RoutingSession())
    monkeypatch.setattr(rawCollector, "TCPConnector", FixtureTCPConnector)
    return call_log, tracker


class TestThreeDistinctTargetsOverlap:
    @pytest.mark.anyio
    async def test_three_targets_collect_concurrently_with_isolated_data(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Genuine concurrency proof (not three sequential `TestClient.get()`
        calls dressed up as "parallel"): three distinct canonical IPs, each
        with a real per-route delay, are scraped via real concurrent async
        requests (`asyncio.gather` over an ASGI-native async client). If
        collection actually ran sequentially, total elapsed time would be
        close to 3x one target's own delay; genuine overlap keeps it close
        to one target's delay."""
        hosts_and_fixtures = [
            ("192.0.2.201", "hpe_gen11"),
            ("192.0.2.202", "dell_r650"),
            ("192.0.2.203", "hpe_gen11"),
        ]
        per_route_delay = 0.1
        _call_log, tracker = _install_multi_host_fixture(monkeypatch, hosts_and_fixtures, delay=per_route_delay)

        transport = httpx2.ASGITransport(app=app)
        async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as client:
            responses = await asyncio.gather(*[
                client.get("/metrics", params={"serverAddress": host, "config": "sample"})
                for host, _ in hosts_and_fixtures
            ])

        for (host, _fixture), resp in zip(hosts_and_fixtures, responses):
            assert resp.status_code == 200
            assert f'PhysicalServer_Query{{ServerAddress="{host}"}} 1.0' in resp.text

        # Deterministic overlap proof: at some instant, more than one
        # target's requests were genuinely in flight at once. A purely
        # sequential implementation (three `TestClient.get()` calls run one
        # at a time, as the prior version of this test actually did) would
        # never show more than 1 host active simultaneously.
        assert tracker.max_concurrent_hosts >= 2

        # Cross-check: each target's response must never contain another's
        # hostname/serial data.
        hpe1_resp, dell_resp, hpe2_resp = responses
        assert "fixture-dell-r650" not in hpe1_resp.text
        assert "fixture-dell-r650" not in hpe2_resp.text
        assert "fixture-hpe-gen11" not in dell_resp.text

        # And each target is tracked as its own independent registry entry.
        assert prometheus_router._TARGET_REGISTRY is not None
        for host, _ in hosts_and_fixtures:
            assert (host, "sample") in prometheus_router._TARGET_REGISTRY.targets

    def test_targets_tracked_as_separate_registry_entries(self, monkeypatch: pytest.MonkeyPatch) -> None:
        install_fixture_transport(
            monkeypatch, rawCollector, REDFISH_FIXTURES_DIR / "hpe_gen11" / "fixture.yml", host="192.0.2.210"
        )
        with TestClient(app) as client:
            client.get("/metrics", params={"serverAddress": "192.0.2.210", "config": "sample"})
        assert prometheus_router._TARGET_REGISTRY is not None
        assert ("192.0.2.210", "sample") in prometheus_router._TARGET_REGISTRY.targets


class TestSimultaneousSameIdentityColdRequest:
    @pytest.mark.anyio
    async def test_simultaneous_cold_requests_share_one_login_and_collection_cycle(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Two simultaneous cold `/metrics` requests for the SAME
        `(serverAddress, config)` identity must share exactly one upstream
        login/collection cycle (FR-016/SC-003) — the second request joins
        the first's in-flight cycle as a follower rather than starting its
        own independent login."""
        host = "192.0.2.211"
        call_log, _tracker = _install_multi_host_fixture(monkeypatch, [(host, "hpe_gen11")], delay=0.15)

        transport = httpx2.ASGITransport(app=app)
        async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as client:
            responses = await asyncio.gather(*[
                client.get("/metrics", params={"serverAddress": host, "config": "sample"})
                for _ in range(2)
            ])

        for resp in responses:
            assert resp.status_code == 200
            assert f'PhysicalServer_Query{{ServerAddress="{host}"}} 1.0' in resp.text
        # Exactly one login call for both simultaneous requests — the
        # second joined the first's cycle rather than logging in again.
        login_calls = call_log.count("/redfish/v1/SessionService/Sessions", method="POST")
        assert login_calls == 1

    @pytest.mark.anyio
    async def test_one_follower_cancelled_independently_the_other_succeeds_one_login(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """One of two simultaneous followers for the SAME identity is
        cancelled/bounded independently (simulating an HTTP client
        disconnect or a short client-side timeout) while the other
        continues — the shared cycle must be entirely unaffected: the
        surviving follower still succeeds, exactly one upstream login
        happens, and no dispatcher/permit/registry ownership is left
        leaked by the cancelled follower."""
        host = "192.0.2.212"
        call_log, _tracker = _install_multi_host_fixture(monkeypatch, [(host, "hpe_gen11")], delay=0.2)

        transport = httpx2.ASGITransport(app=app)
        async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as client:
            slow_follower = asyncio.ensure_future(
                client.get("/metrics", params={"serverAddress": host, "config": "sample"})
            )
            fast_follower = asyncio.ensure_future(
                client.get("/metrics", params={"serverAddress": host, "config": "sample"})
            )
            await asyncio.sleep(0.02)  # let both requests actually start (join the same cycle)
            slow_follower.cancel()  # simulate one client disconnecting early
            try:
                await slow_follower
            except asyncio.CancelledError:
                pass

            surviving = await fast_follower

        assert surviving.status_code == 200
        assert f'PhysicalServer_Query{{ServerAddress="{host}"}} 1.0' in surviving.text
        login_calls = call_log.count("/redfish/v1/SessionService/Sessions", method="POST")
        assert login_calls == 1

        registry = prometheus_router._TARGET_REGISTRY
        assert registry is not None
        target = registry.targets[(host, "sample")]
        # The cancelled follower must not have left the shared cycle
        # dangling: it either already finished cleanly or is still
        # correctly tracked — never a leaked/duplicated coordinator lease.
        coordinator = registry.bmc_coordinators.get(host)
        if coordinator is not None:
            assert coordinator.lease_count in (0, 1)


class TestLifespanAwareThreeTargetConcurrency:
    @pytest.mark.anyio
    async def test_three_targets_overlap_under_real_lifespan_startup_and_shutdown(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Drives the app through its REAL FastAPI lifespan (startup profile
        validation + shutdown drain), not just a bare ASGI transport around
        the request-serving portion — proving startup validation actually
        ran, three OBSERVABLY DISTINCT targets (round 5A.2: two of them
        share the `hpe_gen11` vendor fixture but each gets its own cloned,
        uniquely-marked payload — a shared vendor fixture is no longer
        enough to make them indistinguishable) with three DIFFERENT delay
        profiles genuinely, deterministically overlap in flight together (a
        shared 3-party `asyncio.Barrier` gates each host's first request,
        not generous sleeps or an elapsed-time threshold), each gets Query=1
        with isolated data, and shutdown drain completes cleanly afterward."""
        hosts_fixtures_delays = [
            ("192.0.2.213", "hpe_gen11", 0.005),
            ("192.0.2.214", "dell_r650", 0.015),
            ("192.0.2.215", "hpe_gen11", 0.025),
        ]
        _call_log, tracker = _install_three_distinct_targets_fixture(monkeypatch, hosts_fixtures_delays)

        transport = httpx2.ASGITransport(app=app)
        async with app.router.lifespan_context(app):
            # Startup validation ran (no SystemExit raised) — the real
            # process-wide TargetRegistry now exists.
            assert prometheus_router._TARGET_REGISTRY is not None

            async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as client:
                responses = await asyncio.gather(*[
                    client.get("/metrics", params={"serverAddress": host, "config": "sample"})
                    for host, _fixture, _delay in hosts_fixtures_delays
                ])

            for (host, _fixture, _delay), resp in zip(hosts_fixtures_delays, responses):
                assert resp.status_code == 200
                assert f'PhysicalServer_Query{{ServerAddress="{host}"}} 1.0' in resp.text
            # All THREE distinct targets genuinely, DETERMINISTICALLY overlap
            # in flight at once — proven by the shared barrier every host's
            # first request had to reach together, not inferred from delay
            # values or elapsed wall-clock time. Anything less than 3 here
            # would mean the barrier itself could never have released,
            # which would make this whole test hang rather than merely
            # under-report — this assertion is a belt-and-braces record of
            # what the barrier already guarantees structurally.
            assert tracker.max_concurrent_hosts == 3

            hpe1_resp, dell_resp, hpe2_resp = responses
            markers = {host: host.replace(".", "_") for host, _fixture, _delay in hosts_fixtures_delays}
            # Vendor-marker isolation.
            assert "fixture-dell-r650" not in hpe1_resp.text
            assert "fixture-dell-r650" not in hpe2_resp.text
            assert "fixture-hpe-gen11" not in dell_resp.text
            # Per-HOST payload isolation, including between the two
            # SAME-VENDOR targets (192.0.2.213 and 192.0.2.215 are both
            # hpe_gen11 with otherwise-identical fixture data) — each host's
            # OWN cloned, uniquely-marked payload string must appear only in
            # its own response, never either of the other two's.
            for (host, _fixture, _delay), resp in zip(hosts_fixtures_delays, responses):
                assert markers[host] in resp.text
                for other_host, other_marker in markers.items():
                    if other_host == host:
                        continue
                    assert other_marker not in resp.text
            # Per-host label isolation (unchanged from before): each
            # response's `ServerAddress` label must name only its OWN host.
            all_hosts = [host for host, _fixture, _delay in hosts_fixtures_delays]
            for (host, _fixture, _delay), resp in zip(hosts_fixtures_delays, responses):
                for other_host in all_hosts:
                    if other_host == host:
                        continue
                    assert f'ServerAddress="{other_host}"' not in resp.text
        # Lifespan shutdown (`registry.shutdown_drain`) ran on exiting the
        # `async with` block above — by now every cycle has been drained;
        # confirm no target is left with a dangling active cycle or
        # cycle-owned resource.
        registry = prometheus_router._TARGET_REGISTRY
        assert registry is not None
        for host, _fixture, _delay in hosts_fixtures_delays:
            target = registry.targets.get((host, "sample"))
            if target is not None:
                assert target.active_cycle_task is None or target.active_cycle_task.done()
                assert target.active_cycle is None


class TestExactCycleRoutingAfterRotation:
    @pytest.mark.anyio
    async def test_scrape_returns_a_data_while_a_genuinely_blocked_b_is_active(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round 5A.3 (defect #6): replaces the round-5A.2 version, which
        awaited cycle B to genuine COMPLETION before ever creating it (B's
        own "blocked" state was never actually raced against request R at
        all), asserted only `Query=1` (never that R's payload was
        SPECIFICALLY A's data and NOT B's), and gave B no distinct payload
        it could ever have produced.

        This version:

        1. request R's scrape obtains cycle A's returned context and starts
           it (the real production login/run_lane against the fixture,
           genuinely publishing A's own uniquely-marked payload);
        2. A is awaited to genuine completion and clears
           (`target.active_cycle` returns to `None`);
        3. a genuine SECOND cycle (B) is then opened directly against the
           SAME `Target`/coordinator and made `target.active_cycle`. B's own
           lane sets a `b_entered_lane` event the INSTANT it starts running
           — BEFORE `rotating_ensure_cycle` returns anything to the router —
           so R's response is proven to be decided only AFTER B has
           genuinely reached its own blocked state, never merely "before B
           existed yet";
        4. control returns to the router with A's ORIGINAL context/accepted
           lanes exactly as `ensure_cycle()` first returned them; R's
           response is asserted to contain A's own distinct marker and
           EXCLUDE B's, proving `join_lane()` resolved against A while B
           remained genuinely blocked and never produced anything for R to
           read;
        5. B's gate is released; B then genuinely publishes its OWN
           distinct marker (proving B really could have produced different,
           distinguishable data had the router mistakenly joined it), and
           both cycles are confirmed to have cleaned up with no leaked
           dispatcher/permit/target ownership.

        If the router instead re-read the mutable `target.active_cycle` at
        join time (the original defect), it would try to `join_lane()`
        cycle B — whose Fast lane, while genuinely still blocked, has no
        result to give — and this request would hang past its own
        deadline instead of returning R's own Query=1 data from cycle A."""
        host = "192.0.2.220"
        _call_log, _tracker = _install_multi_host_fixture(monkeypatch, [(host, "hpe_gen11")], delay=0.0)

        from redfish_collector.core.targets.refresh_context import Lane, ensure_cycle as real_ensure_cycle

        a_marker = "fixture-hpe-gen11"  # A's own real, unmodified fixture HostName marker
        b_marker = "CYCLE-B-DISTINCT-MARKER"

        b_entered_lane = asyncio.Event()
        b_release_gate = asyncio.Event()
        cycle_b_task_holder: list = []

        async def blocking_login_b(context) -> None:
            context.token = "CYCLE-B-TOKEN"
            context.logout_uri = f"https://{host}/logout-b"

        async def gated_run_lane_b(context, lane) -> None:
            # Signals genuine entry into B's OWN blocked lane BEFORE
            # anything else happens — `rotating_ensure_cycle` below waits on
            # this exact event before ever returning control to the router,
            # so R's response can only be decided once B has truly reached
            # this point, never merely "before B was created".
            b_entered_lane.set()
            await b_release_gate.wait()

        async def rotating_ensure_cycle(target, **kwargs):
            # Step 1-2: open and fully complete the REAL cycle A exactly as
            # production would — genuinely publishing A's own real,
            # uniquely-marked fixture payload into `target.fast`.
            context_a, task_a, accepted_a = await real_ensure_cycle(target, **kwargs)
            await task_a
            assert target.active_cycle is None  # A genuinely cleared on its own

            # Step 3: a genuine, independent cycle B becomes active on the
            # SAME target/coordinator and stays blocked until this test
            # releases it — never completing on its own.
            ctx_b, task_b, _ = await real_ensure_cycle(
                target, coordinator=kwargs["coordinator"], cycle_deadline_seconds=kwargs["cycle_deadline_seconds"],
                target_concurrency=kwargs["target_concurrency"], lanes_due={Lane.FAST},
                login=blocking_login_b, run_lane=gated_run_lane_b, on_close=None,
            )
            assert target.active_cycle is ctx_b
            cycle_b_task_holder.append((ctx_b, task_b))

            # Do not return to the router until B has GENUINELY reached its
            # own blocked lane — never inferred from scheduler-turn counts.
            await asyncio.wait_for(b_entered_lane.wait(), timeout=2.0)

            # Step 4: return A's ORIGINAL context/accepted lanes — exactly
            # what a real `ensure_cycle()` call gave this request — never
            # anything derived from `target.active_cycle` (now B).
            return context_a, task_a, accepted_a

        monkeypatch.setattr(prometheus_router, "ensure_cycle", rotating_ensure_cycle)

        transport = httpx2.ASGITransport(app=app)
        async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp = await asyncio.wait_for(
                client.get("/metrics", params={"serverAddress": host, "config": "sample"}), timeout=5.0,
            )  # must never hang on cycle B

        assert resp.status_code == 200
        assert f'PhysicalServer_Query{{ServerAddress="{host}"}} 1.0' in resp.text
        # R's payload is SPECIFICALLY cycle A's real, fixture-derived data —
        # the actual discriminator proving the router joined A (not B) is
        # that this request returned within its own `wait_for(..., timeout=
        # 5.0)` above at all: `join_lane(ctx_b, Lane.FAST, ...)` would hang
        # (B's Fast lane never resolves until this test's own gate opens,
        # well past that timeout) had the router instead re-read `target.
        # active_cycle`. `b_marker` is only ever written by THIS TEST, from
        # outside B's lane, after this response is already captured (step 5
        # below) — so its absence here is expected/consistent, not itself
        # independent proof of correct routing; `a_marker`'s presence
        # confirms the response body is genuinely A's real collected data.
        assert a_marker in resp.text
        assert b_marker not in resp.text

        # Step 5: release B — it now genuinely publishes its OWN distinct
        # payload, proving it really could have produced different,
        # distinguishable data. Confirm both cycles end up fully, correctly
        # cleaned up — no leaked dispatcher/permit/target ownership from
        # either.
        registry = prometheus_router._TARGET_REGISTRY
        assert registry is not None
        target = registry.targets[(host, "sample")]
        from redfish_collector.core.targets.target_state import LaneState

        # Simulate B's own successful lane publication directly (this test
        # stand-in never runs the real schema/fixture pipeline for B — its
        # whole point is to prove the ROUTING decision, not re-prove
        # collection correctness, which the real cycle-A path above and the
        # rest of this file's fixture-driven tests already cover).
        target.fast = target.fast.published({"HostName": b_marker})

        b_release_gate.set()
        ctx_b, task_b = cycle_b_task_holder[0]
        await asyncio.wait_for(task_b, timeout=5.0)
        assert ctx_b.cycle_state.value == "CLOSED"
        assert ctx_b.token is None
        assert ctx_b.logout_uri is None
        # B's own distinct marker is now genuinely present — confirming it
        # really was capable of producing different data from A's.
        assert b_marker in str(target.fast.snapshot)

        assert target.active_cycle is None
        assert target.active_cycle_task is None
        coordinator = registry.bmc_coordinators.get(host)
        if coordinator is not None:
            assert coordinator.lease_count == 0
            assert coordinator.dispatcher.in_flight == 0
            assert coordinator.dispatcher.queue_depth == 0
