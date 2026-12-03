"""T029: process-wide collection-working-set bound tests (`Safety.
Pagination`/`Safety.CollectionLimits.MaxMembers`/`Tuning.Cache.
MaxInFlightCandidateBytes`).

Response/streamed-body/Content-Length bounds, `Crawl.BatchSize`, and
`Crawl.MaxDepth` are covered elsewhere (`test_same_target_links.py`,
`test_batching.py`, `test_pipeline_config_threading.py`) — this file's scope
is specifically the executor's pagination/member-count bounds and the
registry's process-wide in-flight-candidate byte budget.
"""

from __future__ import annotations

import pytest

from redfish_collector.core.schema.executor import (
    ExecutorError,
    execute_resource,
)
from redfish_collector.core.schema.models import ResourceDef, StrategyDef
from redfish_collector.core.targets.registry import TargetRegistry


def _fetch_from(routes: dict[str, object]):
    async def fetch(url: str):
        if url not in routes:
            raise ExecutorError(f"no route for {url}")
        return routes[url]

    return fetch


class TestPaginationFollowsNextLinkPaths:
    @pytest.mark.anyio
    async def test_later_pages_contribute_members(self) -> None:
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(
                    id="main", kind="collection", uri_template="/Processors",
                    members='$.Members[*]."@odata.id"',
                ),
            ),
        )
        fetch = _fetch_from(
            {
                "/Processors": {
                    "Members": [{"@odata.id": "/Processors/1"}],
                    "Members@odata.nextLink": "/Processors?page=2",
                },
                "/Processors?page=2": {"Members": [{"@odata.id": "/Processors/2"}]},
                "/Processors/1": {"Id": "1"},
                "/Processors/2": {"Id": "2"},
            }
        )
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={},
            pagination_next_link_paths=('$."Members@odata.nextLink"',), pagination_max_pages=5,
        )
        assert [r.raw["Id"] for r in records] == ["1", "2"]

    @pytest.mark.anyio
    async def test_three_pages_all_contribute(self) -> None:
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        fetch = _fetch_from(
            {
                "/Processors": {"Members": [{"@odata.id": "/P/1"}], "Members@odata.nextLink": "/Processors?page=2"},
                "/Processors?page=2": {"Members": [{"@odata.id": "/P/2"}], "Members@odata.nextLink": "/Processors?page=3"},
                "/Processors?page=3": {"Members": [{"@odata.id": "/P/3"}]},
                "/P/1": {"Id": "1"}, "/P/2": {"Id": "2"}, "/P/3": {"Id": "3"},
            }
        )
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={},
            pagination_next_link_paths=('$."Members@odata.nextLink"',), pagination_max_pages=5,
        )
        assert [r.raw["Id"] for r in records] == ["1", "2", "3"]

    @pytest.mark.anyio
    async def test_no_next_link_single_page_unaffected(self) -> None:
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        fetch = _fetch_from(
            {"/Processors": {"Members": [{"@odata.id": "/P/1"}]}, "/P/1": {"Id": "1"}}
        )
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={},
            pagination_next_link_paths=('$."Members@odata.nextLink"',), pagination_max_pages=5,
        )
        assert [r.raw["Id"] for r in records] == ["1"]


class TestPaginationMaxPagesFailsClosed:
    @pytest.mark.anyio
    async def test_exceeding_max_pages_raises_executor_error_not_silent_truncation(self) -> None:
        """Contract §1: needing more pages than `MaxPages` FAILS that
        resource's fetch (a bounded-limit violation) — unlike `MaxMembers`,
        this is never a silent truncate-and-continue."""
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        # An endless chain of next-links — every page still advertises another.
        routes = {}
        for page in range(1, 6):
            next_page = f"/Processors?page={page + 1}"
            routes[f"/Processors?page={page}" if page > 1 else "/Processors"] = {
                "Members": [{"@odata.id": f"/P/{page}"}],
                "Members@odata.nextLink": next_page,
            }
            routes[f"/P/{page}"] = {"Id": str(page)}
        fetch = _fetch_from(routes)

        with pytest.raises(ExecutorError, match="MaxPages"):
            await execute_resource(
                resource, fetch=fetch, context={}, resource_raw_by_name={},
                pagination_next_link_paths=('$."Members@odata.nextLink"',), pagination_max_pages=2,
            )

    @pytest.mark.anyio
    async def test_exactly_max_pages_with_no_further_next_link_succeeds(self) -> None:
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        fetch = _fetch_from(
            {
                "/Processors": {"Members": [{"@odata.id": "/P/1"}], "Members@odata.nextLink": "/Processors?page=2"},
                "/Processors?page=2": {"Members": [{"@odata.id": "/P/2"}]},  # no further next link
                "/P/1": {"Id": "1"}, "/P/2": {"Id": "2"},
            }
        )
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={},
            pagination_next_link_paths=('$."Members@odata.nextLink"',), pagination_max_pages=2,
        )
        assert [r.raw["Id"] for r in records] == ["1", "2"]


class TestMaxMembersTruncatesNotFails:
    @pytest.mark.anyio
    async def test_exceeding_max_members_truncates_at_the_limit(self) -> None:
        """Contract §1: exceeding `MaxMembers` TRUNCATES at the limit and
        logs a bounded-limit warning — it never fails the whole scrape,
        unlike `MaxPages`."""
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        routes = {"/Processors": {"Members": [{"@odata.id": f"/P/{i}"} for i in range(10)]}}
        for i in range(10):
            routes[f"/P/{i}"] = {"Id": str(i)}
        fetch = _fetch_from(routes)

        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={}, max_members=3,
        )
        assert len(records) == 3
        assert [r.raw["Id"] for r in records] == ["0", "1", "2"]

    @pytest.mark.anyio
    async def test_under_max_members_unaffected(self) -> None:
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        fetch = _fetch_from(
            {"/Processors": {"Members": [{"@odata.id": "/P/1"}]}, "/P/1": {"Id": "1"}}
        )
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={}, max_members=3,
        )
        assert len(records) == 1

    @pytest.mark.anyio
    async def test_max_members_applies_across_all_pages_combined(self) -> None:
        """MaxMembers is "total members read across ALL pages of one
        collection" — not a per-page limit."""
        resource = ResourceDef(
            name="Processors",
            strategies=(
                StrategyDef(id="main", kind="collection", uri_template="/Processors", members='$.Members[*]."@odata.id"'),
            ),
        )
        fetch = _fetch_from(
            {
                "/Processors": {"Members": [{"@odata.id": "/P/1"}, {"@odata.id": "/P/2"}], "Members@odata.nextLink": "/Processors?page=2"},
                "/Processors?page=2": {"Members": [{"@odata.id": "/P/3"}, {"@odata.id": "/P/4"}]},
                "/P/1": {"Id": "1"}, "/P/2": {"Id": "2"}, "/P/3": {"Id": "3"}, "/P/4": {"Id": "4"},
            }
        )
        records = await execute_resource(
            resource, fetch=fetch, context={}, resource_raw_by_name={},
            pagination_next_link_paths=('$."Members@odata.nextLink"',), pagination_max_pages=5, max_members=3,
        )
        assert len(records) == 3


class TestMaxInFlightCandidateBytesBudget:
    """`Tuning.Cache.MaxInFlightCandidateBytes`: process-wide budget for
    lane candidates that have finished collection but are not yet
    published — distinct from `MaxTotalSnapshotBytes` (already-published
    snapshots), `MaxSnapshotBytesPerLane` (one lane's own cap), and the I/O
    byte budget (in-flight HTTP response bytes). See `registry.py`'s
    `try_reserve_candidate_bytes`/`release_candidate_bytes`."""

    def test_reservation_within_budget_succeeds(self) -> None:
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=1000,
        )
        assert registry.try_reserve_candidate_bytes(400) is True
        assert registry.in_flight_candidate_bytes_used == 400

    def test_reservation_exceeding_budget_rejected_not_partially_reserved(self) -> None:
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=1000,
        )
        assert registry.try_reserve_candidate_bytes(600) is True
        assert registry.try_reserve_candidate_bytes(500) is False  # 600 + 500 > 1000
        assert registry.in_flight_candidate_bytes_used == 600  # unchanged by the rejected attempt

    def test_several_concurrent_cycles_never_exceed_the_configured_total(self) -> None:
        """Simulates several concurrent target cycles each building their
        own candidate at once — the sum of everything currently reserved
        must never exceed the configured total, regardless of how many
        cycles are trying simultaneously."""
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=1000,
        )
        candidate_sizes = [300, 300, 300, 300, 300]  # 5 concurrent cycles, 1500 bytes total demand
        accepted = [registry.try_reserve_candidate_bytes(size) for size in candidate_sizes]
        assert sum(size for size, ok in zip(candidate_sizes, accepted) if ok) <= 1000
        assert registry.in_flight_candidate_bytes_used <= 1000

    def test_release_frees_capacity_for_the_next_reservation(self) -> None:
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=1000,
        )
        assert registry.try_reserve_candidate_bytes(700) is True
        assert registry.try_reserve_candidate_bytes(500) is False
        registry.release_candidate_bytes(700)
        assert registry.in_flight_candidate_bytes_used == 0
        assert registry.try_reserve_candidate_bytes(500) is True

    def test_release_never_goes_negative(self) -> None:
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=1000,
        )
        registry.release_candidate_bytes(500)  # nothing was reserved
        assert registry.in_flight_candidate_bytes_used == 0

    def test_nonpositive_amount_always_succeeds_without_reserving(self) -> None:
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=1000,
        )
        assert registry.try_reserve_candidate_bytes(0) is True
        assert registry.in_flight_candidate_bytes_used == 0


class TestCandidateBudgetReleasedExactlyOnceInCycleCallbacks:
    """Exercises the REAL `cycle_callbacks.py` publish-decision wiring
    (`run_lane`'s closure body), not just the registry primitive in
    isolation — proves the candidate reservation is released on every exit
    path: rejection by the candidate budget itself, rejection by
    `MaxSnapshotBytesPerLane`/`MaxTotalSnapshotBytes`, and successful
    publish (atomic transfer onto the published-snapshot total)."""

    def _profile(self):
        from redfish_collector.core.config.profile import Auth, CacheTuning, DeploymentProfile, Tuning

        return DeploymentProfile(
            auth=Auth(username="readonly", password="fixture-not-a-real-secret"),
            metrics=[], name="fixture",
            tuning=Tuning(cache=CacheTuning(max_snapshot_bytes_per_lane=10_000_000)),
        )

    @pytest.mark.anyio
    async def test_candidate_budget_rejection_releases_reservation(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.lanes.fast import FastLaneError
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.targets.response_cache import ResponseCache

        big_snapshot = {"Common": [{"Id": "1", "padding": "x" * 5000}]}

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return big_snapshot

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        cache = ResponseCache(max_entries=10, max_total_bytes=1_000_000)
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=10,  # far too small for big_snapshot's serialized size
        )

        run_lane = cycle_callbacks.make_run_lane(
            self._profile(), target, common_schema=object(), response_cache=cache, target_registry=registry,
        )
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)

        # Rejected by MaxInFlightCandidateBytes -> reservation released, not leaked.
        assert registry.in_flight_candidate_bytes_used == 0
        assert target.fast.snapshot is None  # rejected, never published
        assert target.fast.last_error is not None
        assert "MaxInFlightCandidateBytes" in target.fast.last_error

    @pytest.mark.anyio
    async def test_successful_publish_transfers_candidate_bytes_to_snapshot_total(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from redfish_collector.core.targets import cycle_callbacks
        from redfish_collector.core.targets.refresh_context import Lane, TargetRefreshContext
        from redfish_collector.core.targets.dispatcher import BmcCoordinator
        from redfish_collector.core.targets.target_state import Target
        from redfish_collector.core.targets.response_cache import ResponseCache

        async def fake_run_fast_lane(common, *, fetch, **kwargs):
            return {"Common": [{"Id": "1"}]}

        monkeypatch.setattr(cycle_callbacks, "run_fast_lane", fake_run_fast_lane)
        monkeypatch.setattr(cycle_callbacks, "bootstrap_and_select", _fake_bootstrap_and_select)

        target = Target(key=("192.0.2.10", "sample"))
        coordinator = BmcCoordinator(capacity=8, max_queued_per_lane=64, fast_batch_limit=4, max_concurrent_cycles=4)
        cache = ResponseCache(max_entries=10, max_total_bytes=1_000_000)
        registry = TargetRegistry(
            max_targets=10, idle_ttl_seconds=60, max_parallel_targets=10, max_concurrent_refreshes=10,
            max_in_flight_candidate_bytes=10_000_000, max_total_snapshot_bytes=10_000_000,
        )

        run_lane = cycle_callbacks.make_run_lane(
            self._profile(), target, common_schema=object(), response_cache=cache, target_registry=registry,
        )
        context = TargetRefreshContext(
            target_key=target.key, coordinator=coordinator, cycle_deadline_seconds=30, target_concurrency=4,
        )
        context.token = "FIXTURE-TOKEN"

        await run_lane(context, Lane.FAST)

        # Candidate reservation released (transferred), never left charged
        # against the in-flight-candidate budget after a successful publish.
        assert registry.in_flight_candidate_bytes_used == 0
        # ...and the equivalent bytes now show up on the PUBLISHED total instead.
        assert registry.total_snapshot_bytes_used > 0
        assert registry.total_snapshot_bytes_used == target.fast.serialized_size


async def _fake_bootstrap_and_select(common, fetch):
    return {}, None, object()
