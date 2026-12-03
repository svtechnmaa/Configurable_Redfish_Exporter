"""T035: response-cache TTL/isolation/replacement/eviction tests (SC-001/SC-011/SC-016)."""

from __future__ import annotations

from redfish_collector.core.targets.response_cache import ResponseCache


def _cache(max_entries: int = 500, max_total_bytes: int = 52_428_800) -> ResponseCache:
    return ResponseCache(max_entries=max_entries, max_total_bytes=max_total_bytes, default_ttl_seconds=180)


class TestTTLExpiry:
    def test_fresh_entry_served(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"body", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1000.0)
        assert cache.get(("192.0.2.10", "sample"), now=1010.0) == b"body"

    def test_expired_entry_is_plain_miss(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"body", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1000.0)
        assert cache.get(("192.0.2.10", "sample"), now=1000.0 + 181) is None

    def test_expiry_never_outlives_contributed_lane_freshness_deadline(self) -> None:
        cache = _cache()
        # TTL default is 180s but the lane's own freshness deadline is sooner (30s) -> min() wins.
        cache.put(("192.0.2.10", "sample"), b"body", fast_generation=1, slow_generation=None, lane_freshness_deadline=1030.0, now=1000.0)
        assert cache.get(("192.0.2.10", "sample"), now=1029.0) == b"body"
        assert cache.get(("192.0.2.10", "sample"), now=1031.0) is None


class TestTupleKeyIsolation:
    def test_different_config_same_address_isolated(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"body-a", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        cache.put(("192.0.2.10", "other"), b"body-b", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        assert cache.get(("192.0.2.10", "sample")) == b"body-a"
        assert cache.get(("192.0.2.10", "other")) == b"body-b"

    def test_equivalent_ipv6_spellings_must_be_pre_canonicalized_by_caller(self) -> None:
        """The cache itself is a plain tuple key — canonicalization is the
        caller's job (security.containment.canonicalize_address); this test
        documents that two un-canonicalized spellings are NOT unified here."""
        cache = _cache()
        cache.put(("2001:db8::1", "sample"), b"a", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        assert cache.get(("2001:0db8:0000:0000:0000:0000:0000:0001", "sample")) is None
        assert cache.get(("2001:db8::1", "sample")) == b"a"


class TestReplacement:
    def test_qualifying_response_replaces_existing_entry(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"old", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        cache.put(("192.0.2.10", "sample"), b"new", fast_generation=2, slow_generation=None, lane_freshness_deadline=1e18)
        assert cache.get(("192.0.2.10", "sample")) == b"new"
        assert len(cache) == 1

    def test_replacement_subtracts_prior_bytes_before_accounting(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"x" * 100, fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        cache.put(("192.0.2.10", "sample"), b"y" * 50, fast_generation=2, slow_generation=None, lane_freshness_deadline=1e18)
        assert cache.total_bytes == 50


class TestMaxEntriesAndMaxTotalBytes:
    def test_oldest_evicted_when_max_entries_exceeded(self) -> None:
        cache = _cache(max_entries=2)
        cache.put(("192.0.2.1", "s"), b"a", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1000)
        cache.put(("192.0.2.2", "s"), b"b", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1001)
        cache.put(("192.0.2.3", "s"), b"c", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1002)
        assert len(cache) == 2
        assert cache.get(("192.0.2.1", "s"), now=1002) is None  # oldest evicted
        assert cache.get(("192.0.2.3", "s"), now=1002) == b"c"

    def test_body_larger_than_max_total_bytes_returned_but_not_cached(self) -> None:
        cache = _cache(max_total_bytes=10)
        stored = cache.put(("192.0.2.10", "sample"), b"x" * 100, fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        assert stored is False
        assert cache.get(("192.0.2.10", "sample")) is None

    def test_oldest_evicted_until_max_total_bytes_satisfied(self) -> None:
        cache = _cache(max_entries=100, max_total_bytes=15)
        cache.put(("192.0.2.1", "s"), b"x" * 10, fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1000)
        cache.put(("192.0.2.2", "s"), b"y" * 10, fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18, now=1001)
        assert cache.get(("192.0.2.1", "s"), now=1001) is None  # evicted to make room
        assert cache.total_bytes <= 15


class TestInvalidation:
    def test_invalidate_removes_exact_entry(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"body", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        cache.invalidate(("192.0.2.10", "sample"))
        assert cache.get(("192.0.2.10", "sample")) is None

    def test_invalidate_does_not_affect_other_keys(self) -> None:
        cache = _cache()
        cache.put(("192.0.2.10", "sample"), b"body-a", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        cache.put(("192.0.2.20", "sample"), b"body-b", fast_generation=1, slow_generation=None, lane_freshness_deadline=1e18)
        cache.invalidate(("192.0.2.10", "sample"))
        assert cache.get(("192.0.2.20", "sample")) == b"body-b"
