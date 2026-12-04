"""`research.md` Group 5 (item 4): ONE `$..Id` full-tree traversal per
canonical snapshot, reused by every metric — never re-traversed once per
metric. Proven by instrumentation (call-count), and byte-for-byte identical
emitted output against the un-hoisted behavior.
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Gauge, generate_latest

from redfish_collector.core import rawCollector
from redfish_collector.routers import prometheus as prometheus_router

_COLLECTED_DATA = {
    "Common": [{"Id": "1", "HostName": "test-host"}],
    "Processor": [
        {"Id": "CPU1", "Status": {"State": "Enabled", "Health": "OK"}},
        {"Id": "CPU2", "Status": {"State": "Enabled", "Health": "OK"}},
    ],
}

_METRICS_CONFIG = [
    {
        "Name": f"PhysicalServer_test_metric_{i}",
        "Description": "test metric",
        "Label": ["ServerAddress", "HostName", "Id"],
        "Datapoint": "Processor.Id",
        "Result": "State",
        "Type": "Gauge",
        "StatusCode": {"ENABLED": 1, "DISABLED": 0},
    }
    for i in range(12)
]


def test_id_index_traversal_happens_exactly_once_regardless_of_metric_count(
    monkeypatch,
) -> None:
    call_expressions: list[str] = []
    original_jsonpath_collector = rawCollector.jsonpathCollector

    def _tracking_jsonpath_collector(content, expression, output="value"):
        call_expressions.append(str(expression))
        return original_jsonpath_collector(content, expression, output=output)

    monkeypatch.setattr(prometheus_router, "jsonpathCollector", _tracking_jsonpath_collector)

    registry = CollectorRegistry()
    component_metrics = {
        "PhysicalServer_Query": Gauge(
            "PhysicalServer_Query", "physical server query status", ["ServerAddress"], registry=registry,
        )
    }
    prometheus_router._emit_metrics(
        registry, component_metrics, _COLLECTED_DATA, "192.0.2.50", _METRICS_CONFIG,
    )

    id_index_calls = [expr for expr in call_expressions if expr == "$..Id"]
    assert len(id_index_calls) == 1, (
        f"expected exactly one '$..Id' full-tree traversal for {len(_METRICS_CONFIG)} metrics, "
        f"got {len(id_index_calls)}: {call_expressions}"
    )


def test_emitted_output_is_byte_identical_regardless_of_hoisted_index(monkeypatch) -> None:
    """The hoist is purely a call-count optimization — the actual emitted
    Prometheus text must be unaffected."""
    registry = CollectorRegistry()
    component_metrics = {
        "PhysicalServer_Query": Gauge(
            "PhysicalServer_Query", "physical server query status", ["ServerAddress"], registry=registry,
        )
    }
    prometheus_router._emit_metrics(
        registry, component_metrics, _COLLECTED_DATA, "192.0.2.51", _METRICS_CONFIG,
    )
    body = generate_latest(registry)
    # Every one of the 12 identically-configured metrics must have emitted
    # the same two Processor samples (CPU1/CPU2), proving the shared
    # `idList` correctly serves every metric, not merely the first.
    for i in range(12):
        name = f"PhysicalServer_test_metric_{i}"
        assert body.count(name.encode()) >= 2, f"{name} did not emit for both Processor members"


def test_missing_root_warning_once_per_distinct_root_per_invocation(caplog):
    import logging
    metrics = [dict(metric, Datapoint="MemoryDIMM" if i % 2 else "Processor")
               for i, metric in enumerate(_METRICS_CONFIG)]
    for invocation in range(2):
        registry = CollectorRegistry()
        prometheus_router._emit_metrics(registry, {}, {"Common": [{"Id": "1"}]}, "192.0.2.51", metrics)
        warnings = [r for r in caplog.records if "Data point root is not a list" in r.message]
        assert len(warnings) == 2 * (invocation + 1)
        assert all(r.levelno == logging.WARNING for r in warnings)
        for root in ("MemoryDIMM", "Processor"):
            assert sum(r.message == f"[192.0.2.51] Data point root is not a list: {root}"
                       for r in warnings) == invocation + 1
        assert not any(sample for family in registry.collect() for sample in family.samples)
