"""T033: lane-state TTL/generation/publication + Target lifecycle tests (SC-005)."""

from __future__ import annotations

import time

from redfish_collector.core.targets.target_state import (
    FastLaneState,
    SlowLaneState,
    Target,
    TargetLifecycleState,
    merge_canonical_snapshot,
)


class TestLaneStateImmutability:
    def test_published_returns_new_object_original_unchanged(self) -> None:
        original = FastLaneState()
        published = original.published({"Common": [{"Id": "1"}]})
        assert original.snapshot is None  # original untouched (reference replace, not mutation)
        assert published.snapshot == {"Common": [{"Id": "1"}]}
        assert published is not original

    def test_generation_increments_on_each_publish(self) -> None:
        lane = FastLaneState()
        lane = lane.published({"Common": [{"Id": "1"}]})
        assert lane.generation == 1
        lane = lane.published({"Common": [{"Id": "2"}]})
        assert lane.generation == 2

    def test_serialized_size_reflects_published_snapshot(self) -> None:
        lane = FastLaneState().published({"Common": [{"Id": "1"}]})
        assert lane.serialized_size > 0

    def test_serialized_size_matches_true_utf8_byte_length_including_non_ascii(self) -> None:
        """`research.md` Group 5 (item 5): `compact_json_size` no longer
        `.encode("utf-8")`s a second full copy of the serialized string —
        it relies on `json.dumps`'s default `ensure_ascii=True` escaping
        every non-ASCII character, making the string's own `len()` exactly
        equal to its true UTF-8 byte length. Proven with a snapshot
        containing real non-ASCII content (a naive `len(str)` without
        `ensure_ascii` would undercount this)."""
        import json

        snapshot = {"Common": [{"Id": "1", "Name": "Sérvéur Ünïcödé 服务器"}]}
        lane = FastLaneState().published(snapshot)
        true_byte_length = len(json.dumps(snapshot, separators=(",", ":")).encode("utf-8"))
        assert lane.serialized_size == true_byte_length


class TestIsUsable:
    def test_never_published_is_not_usable(self) -> None:
        assert FastLaneState().is_usable() is False

    def test_fresh_publication_is_usable(self) -> None:
        lane = FastLaneState(ttl_seconds=30).published({"Common": []}, now=1000.0)
        assert lane.is_usable(now=1010.0) is True

    def test_expired_publication_is_not_usable(self) -> None:
        lane = FastLaneState(ttl_seconds=30).published({"Common": []}, now=1000.0)
        assert lane.is_usable(now=1031.0) is False

    def test_exactly_at_ttl_boundary_is_usable(self) -> None:
        lane = FastLaneState(ttl_seconds=30).published({"Common": []}, now=1000.0)
        assert lane.is_usable(now=1030.0) is True


class TestNoStaleOnErrorChange:
    def test_failed_preserves_prior_snapshot_and_generation(self) -> None:
        lane = FastLaneState().published({"Common": [{"Id": "1"}]}, now=1000.0)
        failed = lane.failed("ConnectionError: transient")
        assert failed.snapshot == lane.snapshot
        assert failed.generation == lane.generation
        assert failed.last_success_at == lane.last_success_at
        assert failed.last_error == "ConnectionError: transient"

    def test_failed_does_not_mutate_original(self) -> None:
        lane = FastLaneState().published({"Common": [{"Id": "1"}]})
        lane.failed("boom")
        assert lane.last_error is None  # original untouched


class TestFastSlowOwnershipNoOverlap:
    """Fast/Slow component ownership is derived from the selected schema
    and validated for overlap at schema-load time
    (`schema/loader.py`'s `Collection.Fast`/`Collection.Slow` check) — NOT
    from a hard-coded Python component-name constant (removed; see
    `research.md` §B). This class only proves the read-time merge itself is
    a plain union with no ownership logic of its own."""

    def test_merge_is_plain_union_fast_and_slow(self) -> None:
        fast = FastLaneState().published({"Common": [{"Id": "1"}], "Thermal": [{"Id": "T"}]})
        slow = SlowLaneState().published({"Processor": [{"Id": "P"}]})
        merged = merge_canonical_snapshot(fast, slow)
        assert set(merged) == {"Common", "Thermal", "Processor"}

    def test_merge_omits_slow_keys_when_slow_never_published(self) -> None:
        fast = FastLaneState().published({"Common": [{"Id": "1"}]})
        slow = SlowLaneState()  # never published
        merged = merge_canonical_snapshot(fast, slow)
        assert set(merged) == {"Common"}
        assert "ArrayController" not in merged


class TestMergeExcludesExpiredLanes:
    """`research.md` §3: "Failed/expired Fast cannot emit
    `PhysicalServer_Query=1`"; "expired failed Slow is not emitted." A
    published snapshot past its OWN TTL must never be merged in as if
    still usable — `merge_canonical_snapshot` previously merged any
    non-None snapshot unconditionally, regardless of freshness, which
    would let a target that had succeeded once long ago and then gone
    unreachable keep reporting Query=1 with arbitrarily stale data
    forever."""

    def test_expired_fast_snapshot_is_excluded(self) -> None:
        fast = FastLaneState(ttl_seconds=30).published({"Common": [{"Id": "1"}]}, now=1000.0)
        slow = SlowLaneState()
        merged = merge_canonical_snapshot(fast, slow, now=1000.0 + 31)  # past Fast's own TTL
        assert "Common" not in merged
        assert merged == {}

    def test_unexpired_fast_snapshot_is_included(self) -> None:
        fast = FastLaneState(ttl_seconds=30).published({"Common": [{"Id": "1"}]}, now=1000.0)
        slow = SlowLaneState()
        merged = merge_canonical_snapshot(fast, slow, now=1000.0 + 10)
        assert merged == {"Common": [{"Id": "1"}]}

    def test_expired_slow_snapshot_is_excluded_while_fast_still_included(self) -> None:
        fast = FastLaneState(ttl_seconds=2000).published({"Common": [{"Id": "1"}]}, now=1000.0)
        slow = SlowLaneState(ttl_seconds=900).published({"Processor": [{"Id": "P"}]}, now=1000.0)
        merged = merge_canonical_snapshot(fast, slow, now=1000.0 + 901)  # past Slow's own TTL only
        assert merged == {"Common": [{"Id": "1"}]}
        assert "Processor" not in merged

    def test_a_failed_refresh_after_success_does_not_immediately_expire_the_prior_snapshot(self) -> None:
        """A failed refresh attempt preserves the prior snapshot/generation
        (`LaneState.failed()`) — this must still be served as long as it
        remains within its own TTL window (ordinary transient-failure
        tolerance), only excluded once genuinely stale."""
        fast = FastLaneState(ttl_seconds=30).published({"Common": [{"Id": "1"}]}, now=1000.0)
        fast = fast.failed("ConnectionError: transient")
        slow = SlowLaneState()
        merged = merge_canonical_snapshot(fast, slow, now=1000.0 + 5)
        assert merged == {"Common": [{"Id": "1"}]}


class TestTargetLifecycle:
    def test_new_to_fast_warming_to_fast_ready(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        assert target.state == TargetLifecycleState.NEW
        target.begin_fast_warming()
        assert target.state == TargetLifecycleState.FAST_WARMING
        target.advance_state_on_fast_success()
        assert target.state == TargetLifecycleState.FAST_READY

    def test_fast_warming_failure_regresses_to_new(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        target.begin_fast_warming()
        target.advance_state_on_fast_failure()
        assert target.state == TargetLifecycleState.NEW

    def test_fast_ready_to_warm_on_slow_success(self) -> None:
        target = Target(key=("192.0.2.10", "sample"))
        target.begin_fast_warming()
        target.advance_state_on_fast_success()
        target.advance_state_on_slow_success()
        assert target.state == TargetLifecycleState.WARM

    def test_warm_never_regresses_to_new_on_single_failed_refresh(self) -> None:
        """A Target never regresses from WARM to NEW on one failed refresh
        (resolved decision #4/#5) — only lane-level failed() marks the error;
        Target.state itself has no WARM->NEW transition at all."""
        target = Target(key=("192.0.2.10", "sample"))
        target.begin_fast_warming()
        target.advance_state_on_fast_success()
        target.advance_state_on_slow_success()
        assert target.state == TargetLifecycleState.WARM
        target.fast = target.fast.failed("boom")  # a failed Fast refresh while WARM
        assert target.state == TargetLifecycleState.WARM  # unchanged

    def test_idle_with_no_open_cycle_is_idle(self) -> None:
        target = Target(key=("192.0.2.10", "sample"), last_activity=1000.0)
        assert target.is_idle(idle_ttl_seconds=3600, now=1000.0 + 3601) is True

    def test_idle_with_open_cycle_is_never_idle(self) -> None:
        import asyncio

        target = Target(key=("192.0.2.10", "sample"), last_activity=1000.0)
        target.active_cycle_task = object()  # any non-None sentinel
        assert target.is_idle(idle_ttl_seconds=3600, now=1000.0 + 999999) is False

    def test_touch_updates_last_activity(self) -> None:
        target = Target(key=("192.0.2.10", "sample"), last_activity=0.0)
        target.touch(now=12345.0)
        assert target.last_activity == 12345.0


class TestRefreshEligibility:
    def test_refresh_ahead_preserves_snapshot_until_expiration(self):
        lane = SlowLaneState().published({"MemoryDIMM": [{"Id": "DIMM1"}]}, now=1000)
        assert not lane.is_refresh_due(600, now=1599)
        assert lane.is_refresh_due(600, now=1600)
        assert lane.is_usable(now=1600)
        failed = lane.failed("refresh failed")
        assert failed.snapshot is lane.snapshot
        assert failed.generation == lane.generation
        assert failed.is_usable(now=1900)
        assert not failed.is_usable(now=1901)
        assert failed.is_refresh_due(600, now=1901)

    def test_cold_and_short_ttl_are_due_without_waiting_for_interval(self):
        assert SlowLaneState().is_refresh_due(600, now=0)
        lane = SlowLaneState(ttl_seconds=30).published({}, now=1000)
        assert lane.is_refresh_due(600, now=1031)


class TestRefreshFailureRetryDelay:
    def test_delay_boundary_and_failure_preserves_freshness(self):
        lane = SlowLaneState().published({"MemoryDIMM": []}, now=1000)
        failed = lane.failed("fixture failure", now=1120)
        assert failed.last_failure_at == 1120
        assert lane.last_failure_at is None
        assert failed.snapshot is lane.snapshot
        assert failed.last_success_at == 1000
        assert failed.generation == lane.generation
        assert not failed.is_refresh_due(120, now=1120)
        assert not failed.is_refresh_due(120, now=1239)
        assert failed.is_refresh_due(120, now=1240)
        assert failed.is_usable(now=1240)

    def test_expiration_overrides_retry_delay_without_extending_ttl(self):
        failed = SlowLaneState().published({}, now=1000).failed("failure", now=1899)
        assert not failed.is_refresh_due(600, now=1900)
        assert failed.is_refresh_due(600, now=1901)
        assert not failed.is_usable(now=1901)
        assert SlowLaneState().failed("cold failure", now=1000).is_refresh_due(600, now=1001)

    def test_success_clears_failure_delay(self):
        recovered = SlowLaneState().published({}, now=1000).failed("failure", now=1120).published({}, now=1130)
        assert recovered.last_failure_at is None
        assert recovered.last_error is None
        assert not recovered.is_refresh_due(120, now=1249)
        assert recovered.is_refresh_due(120, now=1250)
